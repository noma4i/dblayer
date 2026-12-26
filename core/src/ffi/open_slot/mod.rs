use std::sync::Arc;

use super::DbError;
use crate::runtime::Occupied;

pub(super) use crate::runtime::OpenLease;

pub(super) struct OpenSlot(crate::runtime::OpenSlot);

impl OpenSlot {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self(crate::runtime::OpenSlot::new()))
    }

    pub(super) fn acquire(self: &Arc<Self>) -> Result<Arc<OpenLease>, DbError> {
        self.0.admit().map(Arc::new).map_err(|occupied| match occupied {
            Occupied::Closing => super::command::closed(),
            Occupied::Held => DbError::Invalid { detail: "database is already open; open it once at app start".into() },
        })
    }
}
