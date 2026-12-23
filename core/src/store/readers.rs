use std::path::Path;
use std::sync::{Condvar, Mutex, MutexGuard};

use rusqlite::{Connection, OpenFlags, OptionalExtension};

use super::StoreError;

impl super::Store {
    pub(crate) fn resolve(&self, model: &str, row: &crate::identity::RowId) -> Result<crate::identity::RowId, StoreError> {
        if !row.is_temp() { return Ok(row.clone()); }
        self.read(&[model], |reader| resolve_in(reader, model, row))
    }

    /// Closes the readers, then the writer. A concurrent caller returns only after every connection is closed.
    pub(crate) fn retire(&self) {
        if let Some(readers) = &self.readers {
            for connection in &readers.connections { crate::lock::acquire(connection).retire(); }
        }
        self.lock().connection.retire();
    }
}

/// A SQLite connection until the store retires it: a later access gets `Refused`.
pub(crate) struct Slot(Option<Connection>);

impl Slot {
    pub(super) fn new(connection: Connection) -> Self { Self(Some(connection)) }

    pub(crate) fn live(&self) -> Result<&Connection, StoreError> { self.0.as_ref().ok_or(StoreError::Refused) }

    fn retire(&mut self) { drop(self.0.take()); }
}

/// The id a row has in the snapshot of `reader`: a temporary id whose `create` landed gives the real one.
pub(crate) fn resolve_in(reader: &super::Reader<'_>, model: &str, row: &crate::identity::RowId) -> Result<crate::identity::RowId, StoreError> {
    let real = stored_alias(reader.connection(), model, row.as_str())?;
    real.map(|real| crate::identity::RowId::new(&real).map_err(|error| StoreError::Constraint(error.to_string()))).unwrap_or_else(|| Ok(row.clone()))
}

/// The stored real id of an issued temporary id whose `create` landed; `None` for any other text or an id without a real one.
pub(super) fn stored_alias(connection: &Connection, model: &str, text: &str) -> rusqlite::Result<Option<String>> {
    if !crate::identity::is_temp_id(text) { return Ok(None); }
    connection.prepare_cached(include_str!("sql/ddl/read_row_alias.sql"))?.query_row(rusqlite::params![model, text], |entry| entry.get(0)).optional()
}

#[cfg(test)]
impl super::Store {
    pub(crate) fn hold_readers(&self, held: &crate::test_wait::Flag, release: &crate::test_wait::Flag) {
        let leases: Vec<_> = self.readers.iter().flat_map(|pool| (0..pool.connections.len()).map(|_| pool.lease())).collect();
        held.set();
        release.wait_blocking("release the readers of the pool");
        drop(leases);
    }
}

pub(super) struct Readers {
    connections: Vec<Mutex<Slot>>,
    idle: Mutex<Vec<usize>>,
    available: Condvar,
}

impl Readers {
    pub(super) fn open(path: &Path) -> Result<Self, StoreError> {
        let mut connections = Vec::with_capacity(2);
        for _ in 0..2 {
            let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
            connection.pragma_update(None, "query_only", true)?;
            connection.busy_timeout(super::ddl::LOCK_WAIT)?;
            connections.push(Mutex::new(Slot::new(connection)));
        }
        let idle = Mutex::new((0..connections.len()).collect());
        Ok(Self { connections, idle, available: Condvar::new() })
    }

    pub(super) fn lease(&self) -> Lease<'_> {
        let mut idle = crate::lock::acquire(&self.idle);
        loop {
            if let Some(index) = idle.pop() {
                drop(idle);
                let connection = crate::lock::acquire(&self.connections[index]);
                return Lease { pool: self, connection, index };
            }
            idle = crate::blocking::blocking_unit(|| self.available.wait(idle).unwrap_or_else(|error| error.into_inner()));
        }
    }
}

pub(super) struct Lease<'a> {
    pool: &'a Readers,
    connection: MutexGuard<'a, Slot>,
    index: usize,
}

impl std::ops::Deref for Lease<'_> {
    type Target = Slot;

    fn deref(&self) -> &Slot {
        &self.connection
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut idle = self.pool.idle.lock().unwrap_or_else(|error| error.into_inner());
        idle.push(self.index);
        self.pool.available.notify_one(); // lock-ok: condvar schedules an OS thread
    }
}
