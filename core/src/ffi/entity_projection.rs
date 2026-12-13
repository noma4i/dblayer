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

/// The publication of a key, the token its source holds in `Deliveries` while it delivers, and the mirror for a lookup that must not hold the publication.
type EntitySlot = (Weak<EntityPublication>, Weak<()>, Weak<dyn EntityMirror>);

#[derive(Default)]
pub(super) struct EntityIndex {
    live: Mutex<HashMap<EntityKey, EntitySlot>>,
}

impl EntityIndex {
    fn elect(&self, fresh: &Arc<EntityPublication>, token: &Arc<()>) -> Arc<EntityPublication> {
        let mut live = crate::lock::lock(&self.live);
        if let Some(current) = live.get(&fresh.key).filter(|(_, source, _)| source.strong_count() > 0).and_then(|(publication, ..)| publication.upgrade()) { return current; }
        live.insert(fresh.key.clone(), (Arc::downgrade(fresh), Arc::downgrade(token), Arc::downgrade(&fresh.mirror)));
        fresh.clone()
    }

    /// The mirrors of the live publications of `ids`, in their order. The publication is never upgraded, so a lookup cannot keep it or drop it.
    fn peek(&self, mut key: EntityKey, ids: Vec<String>) -> Vec<Arc<dyn EntityMirror>> {
        let live = crate::lock::lock(&self.live);
        ids.into_iter()
            .filter_map(|id| {
                key.id = id;
                let (_, _, mirror) = live.get(&key).filter(|(publication, source, _)| source.strong_count() > 0 && publication.strong_count() > 0)?;
                mirror.upgrade()
            })
            .collect()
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
            if live.get(&self.key).is_some_and(|(current, ..)| std::ptr::eq(current.as_ptr(), self)) { live.remove(&self.key); }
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

impl Database {
    /// Whether a reader of `epoch` can share publications: the session is current and the database is open.
    fn shares_entities(&self, epoch: u64) -> bool {
        let published = self.life.published();
        published.epoch == epoch && !published.closed && !self.life.is_shut()
    }
}

#[uniffi::export]
impl Database {
    /// The publication of the key for one more reader, without waiting. A stale epoch or a closed database shares nothing: its own stream ends with the cause.
    pub fn projected_entity(&self, epoch: u64, model: String, id: String, fetch: ReadFetch, decoder: String, candidate: Arc<dyn EntityMirror>) -> EntityBinding {
        let current = self.shares_entities(epoch);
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

    /// The mirrors that live readers of `ids` already share, without a lease, a load or a wait. An id without one is skipped.
    pub fn peek_projected_entities(&self, epoch: u64, model: String, ids: Vec<String>, fetch: ReadFetch, decoder: String) -> Vec<Arc<dyn EntityMirror>> {
        if !self.shares_entities(epoch) { return Vec::new(); }
        self.entities.peek(EntityKey { epoch, model, id: String::new(), fetch, decoder }, ids)
    }
}
