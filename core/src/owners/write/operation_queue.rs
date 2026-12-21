//! The queue of operations the platform reads: the open rows of the table `op` in `seq` order, each with the failed or unconfirmed operation of its row that it waits behind.

use crate::owners::write::operation_status::{Operation, OperationStatus};
use crate::value::sync::OperationFailure;

#[cfg(test)]
thread_local! { static COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
pub(crate) fn take_comparisons() -> usize { COMPARISONS.with(|count| count.replace(0)) }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueueStatus {
    Pending,
    Sending,
    Failed,
    Unconfirmed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct QueuedOperation {
    pub seq: i64,
    pub model: String,
    pub row_id: String,
    pub action: String,
    pub status: QueueStatus,
    pub attempts: u32,
    pub error: Option<OperationFailure>,
    pub created_at: i64,
    pub blocked_by: Option<i64>,
    pub key: String,
}

fn status_of(status: OperationStatus) -> Option<QueueStatus> {
    match status {
        OperationStatus::Pending => Some(QueueStatus::Pending),
        OperationStatus::Sending => Some(QueueStatus::Sending),
        OperationStatus::Failed => Some(QueueStatus::Failed),
        OperationStatus::Unconfirmed => Some(QueueStatus::Unconfirmed),
        OperationStatus::Committed | OperationStatus::RolledBack => None,
    }
}

fn opened(operation: &Operation) -> Result<Option<QueuedOperation>, String> {
    let Some(status) = status_of(operation.status) else { return Ok(None) };
    let (model, action) = Operation::split_action_key(&operation.action_key).ok_or_else(|| format!("operation {} has the malformed key {}", operation.id.0, operation.action_key))?;
    let row_id = operation.row_ids.first().or(operation.temp_id.as_ref()).map(|row| row.as_str().to_string()).ok_or_else(|| format!("operation {} names no row", operation.id.0))?;
    Ok(Some(QueuedOperation { seq: operation.id.0, model, row_id, action, status, attempts: operation.attempts, error: operation.error.clone(), created_at: operation.created_at, blocked_by: None, key: operation.client_mutation_id.clone() }))
}

/// The open operations in `seq` order. A row of the table that the queue cannot show is an error of the read.
pub(crate) fn queue_of(operations: &[Operation]) -> Result<Vec<QueuedOperation>, String> {
    let mut open = operations.iter().filter_map(|operation| opened(operation).transpose()).collect::<Result<Vec<_>, _>>()?;
    let mut blocking = std::collections::HashMap::new();
    for item in &mut open {
        #[cfg(test)] COMPARISONS.with(|count| count.set(count.get() + 1));
        let key = (item.model.clone(), item.row_id.clone());
        item.blocked_by = blocking.get(&key).copied();
        if matches!(item.status, QueueStatus::Failed | QueueStatus::Unconfirmed) { blocking.insert(key, item.seq); }
    }
    Ok(open)
}
