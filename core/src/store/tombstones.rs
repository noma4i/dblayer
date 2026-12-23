
use rusqlite::{params, Connection};

use super::StoreError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TombstoneRetention {
    pub ttl_ms: i64,
    pub min_age_ms: i64,
    pub cap: i64,
    pub overflow_cap: i64,
}

impl TombstoneRetention {
    pub const DEFAULT: TombstoneRetention =
        TombstoneRetention { ttl_ms: 86_400_000, min_age_ms: 600_000, cap: 10_000, overflow_cap: 20_000 };

    pub fn eviction_count(&self, total: i64) -> i64 {
        if total > self.cap {
            total - self.cap
        } else {
            0
        }
    }

    pub fn ignores_minimum_age(&self, total: i64) -> bool {
        total > self.overflow_cap
    }
}

pub(crate) fn write_tombstone(
    connection: &Connection,
    model: &str,
    id: &str,
    seq: i64,
    deleted_at: i64,
) -> Result<(), StoreError> {
    connection.execute(
        include_str!("sql/tombstones/write_tombstone.sql"),
        params![model, id, seq, deleted_at],
    )?;
    Ok(())
}

pub(crate) fn prune_tombstones(
    connection: &Connection,
    now: i64,
    retention: &TombstoneRetention,
    min_pin_revision: Option<u64>,
) -> Result<usize, StoreError> {
    let mut removed =
        connection.execute(include_str!("sql/tombstones/prune_tombstones_delete_tombstone.sql"), params![now - retention.ttl_ms, min_pin_revision.map(|value| i64::try_from(value).unwrap_or(i64::MAX))])?;
    let total: i64 = connection.query_row(include_str!("sql/tombstones/prune_tombstones_select_tombstone.sql"), [], |row| row.get(0))?;
    let excess = retention.eviction_count(total);
    if excess > 0 {
        let age_clause = if retention.ignores_minimum_age(total) { 1 } else { 0 };
        removed += connection.execute(
            include_str!("sql/tombstones/prune_tombstones_delete_tombstone_2.sql"),
            params![age_clause, now - retention.min_age_ms, excess, min_pin_revision.map(|value| i64::try_from(value).unwrap_or(i64::MAX))],
        )?;
    }
    Ok(removed)
}
