use super::{Store, StoreError};

impl Store {

    pub(crate) fn read_locked<T>(&self, read: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> Result<T, StoreError> {
        Ok(read(self.lock().connection.live()?)?)
    }
}
