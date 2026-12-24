use std::fs;
use std::io::{Error, ErrorKind};
use std::path::{Component, Path, PathBuf};

use rusqlite::Connection;

use crate::store::ddl::{create_core_tables, prepare_connection, sql_ident, CARRIED_TABLES};

use super::{Store, StoreError};

const SMALLEST_PAGE: u64 = 512;

/// The entry `path` with `suffix` appended, a link reported as itself. Only `NotFound` proves absence.
fn entry(path: &Path, suffix: &str) -> std::io::Result<Option<fs::Metadata>> {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    match fs::symlink_metadata(name) {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// The file a selection leads to, with links and `..` followed as the file system does and nothing created.
fn resolve(path: &Path) -> std::io::Result<PathBuf> {
    let ambiguous = || Error::new(ErrorKind::InvalidInput, "the database path is ambiguous");
    if !path.file_name().is_some_and(|name| path.as_os_str().as_encoded_bytes().ends_with(name.as_encoded_bytes())) {
        return Err(ambiguous());
    }
    let mut target = if path.is_absolute() { PathBuf::new() } else { std::env::current_dir()? };
    let mut missing = false;
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                if missing || !fs::metadata(&target)?.is_dir() {
                    return Err(ambiguous());
                }
                target.pop();
            }
            Component::Normal(name) => {
                target.push(name);
                if !missing {
                    match entry(&target, "")? {
                        // A broken link fails here: it is unresolved, not absent.
                        Some(found) if found.is_symlink() => target = fs::canonicalize(&target)?,
                        Some(_) => {}
                        None => missing = true,
                    }
                }
            }
            root => target.push(root),
        }
    }
    Ok(target)
}

/// A structural check of metadata alone before any SQLite access: closing any descriptor drops the POSIX locks of the process on that file.
/// An absent or empty main is fresh only with nothing to recover beside it; a shorter than one page main needs a journal with content.
fn admit(path: &Path) -> std::io::Result<()> {
    if path.as_os_str().is_empty() || path.as_os_str() == ":memory:" {
        return Ok(());
    }
    let target = resolve(path)?;
    let size = match entry(&target, "")? {
        Some(found) if !found.is_file() => return Err(Error::new(ErrorKind::InvalidInput, "the database path is not a regular file")),
        Some(found) => found.len(),
        None => 0,
    };
    if size >= SMALLEST_PAGE {
        return Ok(());
    }
    if size == 0 {
        // A link keeps the attachments of its own name too.
        let mut kept = entry(path, ".files")?.is_some();
        for suffix in [".files", "-journal", "-wal", "-shm"] {
            kept |= entry(&target, suffix)?.is_some();
        }
        return if kept { Err(Error::other("the database file is missing or empty beside its attachments or recovery files")) } else { Ok(()) };
    }
    for suffix in ["-journal", "-wal"] {
        if entry(&target, suffix)?.is_some_and(|found| found.is_file() && found.len() > 0) {
            return Ok(());
        }
    }
    Err(Error::new(ErrorKind::InvalidData, "the file is smaller than one SQLite page"))
}

fn probe(path: &Path, clock: std::sync::Arc<dyn crate::runtime::Clock>) -> Result<Store, StoreError> {
    let connection = Connection::open(path)?;
    prepare_connection(&connection)?;
    let mut store = Store::from_connection(connection, clock);
    store.readers = Some(super::readers::Readers::open(path)?);
    Ok(store)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DroppedRow {
    pub table: String,
    pub key: String,
    pub reason: &'static str,
    pub columns: String,
}

pub(super) struct Recreated {
    pub dropped: Vec<DroppedRow>,
    /// The kept tables set aside for `carry_back`.
    pub aside: Vec<String>,
}

/// `kept` = the tables of the `storage: local` models with their old fingerprint: they wait aside until `carry_back` after the model tables exist.
pub(super) fn recreate(connection: &Connection, kept: &[String]) -> Result<Recreated, StoreError> {
    let tables: Vec<String> = connection
        .prepare(include_str!("sql/open/recreate_select_sqlite_master.sql"))?
        .query_map([], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    let carried: Vec<&str> = CARRIED_TABLES.iter().copied().filter(|table| tables.iter().any(|found| found == table)).collect();
    let manifest = carried_manifest(connection, &tables)?;
    let aside: Vec<String> = kept.iter().filter(|table| tables.contains(table)).cloned().collect();
    for table in carried.iter().copied().chain(aside.iter().map(String::as_str)) {
        connection.execute_batch(&format!(include_str!("sql/open/recreate_create_table.sql"), sql_ident(&carry_name(table)), sql_ident(table), filter = ""))?;
    }
    for table in &tables {
        connection.execute_batch(&format!(include_str!("sql/open/recreate_drop_table.sql"), sql_ident(table)))?;
    }
    create_core_tables(connection)?;
    for (key, value) in &manifest {
        crate::store::ddl::manifest_write(connection, key, value)?;
    }
    let mut dropped = Vec::new();
    for table in &carried {
        dropped.extend(carry_rows(connection, table)?);
        connection.execute_batch(&format!(include_str!("sql/open/recreate_drop_table_2.sql"), sql_ident(&carry_name(table))))?;
    }
    if carried.contains(&"op_value") {
        connection.execute_batch(include_str!("sql/open/recreate_delete_op_value.sql"))?;
    }
    keep_refused(connection, &dropped)?;
    Ok(Recreated { dropped, aside })
}

/// The rows a layout change could not carry keep their values in `restore_failed` (D-32).
fn keep_refused(connection: &Connection, dropped: &[DroppedRow]) -> Result<(), StoreError> {
    for row in dropped {
        connection.execute(include_str!("sql/open/recreate_insert_restore_failed.sql"), rusqlite::params![row.table, row.key, row.reason, row.columns])?;
    }
    Ok(())
}

/// Moves the tables `recreate` kept aside into the model tables of the new layout, by the same plan as the carried tables.
pub(super) fn carry_back(connection: &Connection, aside: &[String]) -> Result<Vec<DroppedRow>, StoreError> {
    let mut dropped = Vec::new();
    for table in aside {
        dropped.extend(carry_rows(connection, table)?);
        connection.execute_batch(&format!(include_str!("sql/open/recreate_drop_table_2.sql"), sql_ident(&carry_name(table))))?;
    }
    keep_refused(connection, &dropped)?;
    Ok(dropped)
}

fn carried_manifest(connection: &Connection, tables: &[String]) -> Result<Vec<(String, String)>, StoreError> {
    if !tables.iter().any(|table| table == "manifest") {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    for key in crate::store::ddl::CARRIED_MANIFEST_KEYS {
        if let Some(value) = crate::store::ddl::manifest_read(connection, key)? {
            found.push((key.to_string(), value));
        }
    }
    Ok(found)
}

fn carry_name(table: &str) -> String { format!("carry_{table}") }

fn columns_of(connection: &Connection, table: &str) -> Result<Vec<(String, bool)>, StoreError> {
    Ok(connection
        .prepare(include_str!("sql/open/columns_of.sql"))?
        .query_map([table], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?)
}

fn value_json(value: &rusqlite::types::Value) -> serde_json::Value {
    use rusqlite::types::Value;
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Integer(number) => serde_json::Value::from(*number),
        Value::Real(number) => serde_json::Number::from_f64(*number).map_or(serde_json::Value::Null, serde_json::Value::Number),
        Value::Text(text) => serde_json::Value::String(text.clone()),
        Value::Blob(bytes) => serde_json::json!({ "blob": bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>() }),
    }
}

fn refusal(error: &rusqlite::Error) -> Option<&'static str> {
    const CONSTRAINT_DATATYPE: i32 = 3091;
    match error {
        rusqlite::Error::SqliteFailure(failure, _) if failure.extended_code == CONSTRAINT_DATATYPE => Some("type"),
        rusqlite::Error::SqliteFailure(failure, _) if failure.code == rusqlite::ErrorCode::ConstraintViolation => Some("constraint"),
        _ => None,
    }
}

fn carry_rows(connection: &Connection, table: &str) -> Result<Vec<DroppedRow>, StoreError> {
    use sha2::{Digest, Sha256};
    let source = carry_name(table);
    let old: Vec<String> = columns_of(connection, &source)?.into_iter().map(|(name, _)| name).collect();
    let new = columns_of(connection, table)?;
    let required_missing = new.iter().any(|(name, required)| *required && !old.contains(name));
    let shared: Vec<String> = new.into_iter().map(|(name, _)| name).filter(|name| old.contains(name)).collect();
    let select = old.iter().map(|name| sql_ident(name)).collect::<Vec<_>>().join(", ");
    let insert = format!(include_str!("sql/open/carry_rows_insert.sql"), sql_ident(table), shared.iter().map(|name| sql_ident(name)).collect::<Vec<_>>().join(", "), (1..=shared.len()).map(|at| format!("?{at}")).collect::<Vec<_>>().join(", "));
    let positions: Vec<usize> = shared.iter().filter_map(|name| old.iter().position(|found| found == name)).collect();
    let rows: Vec<Vec<rusqlite::types::Value>> = connection
        .prepare(&format!(include_str!("sql/open/carry_rows_select.sql"), sql_ident(&source), select = select))?
        .query_map([], |row| (0..old.len()).map(|at| row.get(at)).collect())?
        .collect::<Result<_, _>>()?;
    let mut dropped = Vec::new();
    for row in rows {
        let refuse = |reason: &'static str| {
            let columns = serde_json::Value::Object(old.iter().cloned().zip(row.iter().map(value_json)).collect()).to_string();
            let key: String = Sha256::digest(format!("{table}\0{columns}").as_bytes()).iter().take(16).map(|byte| format!("{byte:02x}")).collect();
            DroppedRow { table: table.to_string(), key, reason, columns }
        };
        if required_missing || shared.is_empty() {
            dropped.push(refuse("missing_column"));
            continue;
        }
        connection.execute_batch(include_str!("sql/open/carry_rows_savepoint_carry_row.sql"))?;
        let params = rusqlite::params_from_iter(positions.iter().map(|at| row[*at].clone()));
        match connection.execute(&insert, params) {
            Ok(_) => connection.execute_batch(include_str!("sql/open/carry_rows_release_carry_row.sql"))?,
            Err(error) => {
                let Some(reason) = refusal(&error) else { return Err(error.into()) };
                connection.execute_batch(include_str!("sql/open/carry_rows_rollback_to.sql"))?;
                dropped.push(refuse(reason));
            }
        }
    }
    Ok(dropped)
}

impl Store {
    pub fn open(path: &Path, clock: std::sync::Arc<dyn crate::runtime::Clock>) -> Result<Store, StoreError> {
        admit(path)?;
        if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        probe(path, clock)
    }

    pub fn open_in_memory(clock: std::sync::Arc<dyn crate::runtime::Clock>) -> Result<Store, StoreError> {
        let connection = Connection::open_in_memory()?;
        prepare_connection(&connection)?;
        Ok(Store::from_connection(connection, clock))
    }


}
