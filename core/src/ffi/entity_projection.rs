//! D-517: the publications of live entity projections, one per database and key. The index holds them weakly and only leases hold them strongly; no foreign code, effect or foreign drop runs under its lock.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use super::database::Database;
use super::read::{ReadFetch, ReadRequest, ReadStream};

/// The platform mirror of one publication: the core hands the same object to every reader of its key and never calls it.
#[uniffi::export(with_foreign)]
pub trait EntityMirror: Send + Sync {}

#[derive(Clone, PartialEq, Eq, Hash)]
struct EntityKey {
    epoch: u64,
    model: String,
    id: String,
    fetch: ReadFetch,
    decoder: String,
}

/// The publication of a key and the token its source holds in `Deliveries` while it delivers.
type EntitySlot = (Weak<EntityPublication>, Weak<()>);

#[derive(Default)]
pub(super) struct EntityIndex {
    live: Mutex<HashMap<EntityKey, EntitySlot>>,
}

impl EntityIndex {
    fn elect(&self, fresh: &Arc<EntityPublication>, token: &Arc<()>) -> Arc<EntityPublication> {
        let mut live = crate::lock::lock(&self.live);
        if let Some(current) = live.get(&fresh.key).filter(|(_, source)| source.strong_count() > 0).and_then(|(publication, _)| publication.upgrade()) { return current; }
        live.insert(fresh.key.clone(), (Arc::downgrade(fresh), Arc::downgrade(token)));
        fresh.clone()
    }
}

/// One generation of a key: its identity is the identity of this object.
pub(super) struct EntityPublication {
    mirror: Arc<dyn EntityMirror>,
    index: Arc<EntityIndex>,
    key: EntityKey,
    source: OnceLock<Weak<ReadStream>>,
}

impl Drop for EntityPublication {
    /// Removes the entry of the key only while it names this generation, then releases the source.
    fn drop(&mut self) {
        crate::lock::assert_no_library_lock("entity publication");
        {
            let mut live = crate::lock::lock(&self.index.live);
            if live.get(&self.key).is_some_and(|(current, _)| std::ptr::eq(current.as_ptr(), self)) { live.remove(&self.key); }
        }
        if let Some(source) = self.source.get().and_then(Weak::upgrade) { source.release(); }
    }
}

/// The interest of one reader in a publication; `release` or the last handle gone ends it.
#[derive(uniffi::Object)]
pub struct EntityLease {
    publication: Mutex<Option<Arc<EntityPublication>>>,
}

#[uniffi::export]
impl EntityLease {
    pub fn release(&self) {
        let released = crate::lock::lock(&self.publication).take();
        drop(released);
    }
}

/// `source` comes only with the acquisition that opened the publication: its holder delivers into `mirror` and holds no lease.
#[derive(uniffi::Record)]
pub struct EntityBinding {
    pub mirror: Arc<dyn EntityMirror>,
    pub lease: Arc<EntityLease>,
    pub source: Option<Arc<ReadStream>>,
}

#[uniffi::export]
impl Database {
    /// The publication of the key for one more reader, without waiting. A stale epoch or a closed database shares nothing: its own stream ends with the cause.
    pub fn projected_entity(&self, epoch: u64, model: String, id: String, fetch: ReadFetch, decoder: String, candidate: Arc<dyn EntityMirror>) -> EntityBinding {
        let published = self.life.published();
        let current = published.epoch == epoch && !published.closed && !self.life.is_shut();
        let fresh = Arc::new(EntityPublication { mirror: candidate, index: self.entities.clone(), key: EntityKey { epoch, model, id, fetch, decoder }, source: OnceLock::new() });
        let token = Arc::new(());
        let publication = if current { self.entities.elect(&fresh, &token) } else { fresh.clone() };
        let source = Arc::ptr_eq(&publication, &fresh).then(|| {
            let EntityKey { model, id, .. } = publication.key.clone();
            let source = self.subscribe(epoch, ReadRequest::Entity { model, id, fetch }, Some(token));
            let _ = publication.source.set(Arc::downgrade(&source));
            source
        });
        drop(fresh);
        EntityBinding { mirror: publication.mirror.clone(), lease: Arc::new(EntityLease { publication: Mutex::new(Some(publication)) }), source }
    }
}
