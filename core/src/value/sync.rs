use serde::{Deserialize, Serialize};

use crate::owners::write::operation_status::OperationStatus;
use crate::transport::SessionCode;
use crate::owners::write::upload::{UploadInfo, UploadStatus, WaitReason};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    #[default]
    Synced,
    Pending,
    Sending,
    Failed,
    Unconfirmed,
}

impl SyncState {
    pub const ALL: [SyncState; 5] = [SyncState::Synced, SyncState::Pending, SyncState::Sending, SyncState::Failed, SyncState::Unconfirmed];

    pub fn as_sql(self) -> &'static str {
        match self {
            SyncState::Synced => "synced",
            SyncState::Pending => "pending",
            SyncState::Sending => "sending",
            SyncState::Failed => "failed",
            SyncState::Unconfirmed => "unconfirmed",
        }
    }

    pub fn from_sql(text: &str) -> rusqlite::Result<Self> {
        Self::ALL.into_iter().find(|state| state.as_sql() == text).ok_or_else(|| rusqlite::Error::FromSqlConversionFailure(
            0, rusqlite::types::Type::Text, Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("unknown stored sync state {text}")))
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    Network,
    Server,
    Rejected,
    MissingFile,
    SourceFailed,
    Session(SessionCode),
    /// The sealed request was above the limit of the transport: the size and the limit in bytes.
    RequestTooLarge { size: u64, limit: u64 },
    /// The answer of the server was above the limit of the transport: the limit in bytes.
    ResponseTooLarge { limit: u64 },
    Unrecognized,
    /// The answer of the server breaks the contract of the action: a batch answer lacks the row of an element.
    Protocol,
    Refused,
    /// A queued operation waited longer than its `expires_after`.
    Expired,
    /// The prepare step of an upload source failed: the reason says whether the device cannot decode the source.
    PrepareFailed { reason: PrepareReason },
    /// The file that goes to the network is larger than the `max_bytes` of its source.
    TooLarge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareReason {
    Failed,
    DeviceCannotDecode,
}

impl PrepareReason {
    pub fn name(self) -> &'static str {
        match self { Self::Failed => "failed", Self::DeviceCannotDecode => "device_cannot_decode" }
    }
}

const SESSION_PREFIX: &str = "session:";
const TOO_LARGE_PREFIX: &str = "request_too_large:";
const RESPONSE_TOO_LARGE_PREFIX: &str = "response_too_large:";
const PREPARE_FAILED_PREFIX: &str = "prepare_failed:";

impl FailureKind {
    /// The cause of a failed attempt as the columns of the operation: its kind and its number.
    pub(crate) fn cause_columns(self) -> Option<(&'static str, i64)> {
        match self { FailureKind::ResponseTooLarge { limit } => Some(("response_too_large", i64::try_from(limit).unwrap_or(i64::MAX))), _ => None }
    }

    pub(crate) fn from_cause_columns(kind: &str, limit: i64) -> Option<Self> {
        match kind { "response_too_large" => u64::try_from(limit).ok().map(|limit| FailureKind::ResponseTooLarge { limit }), _ => None }
    }

    fn text(self) -> String {
        match self {
            FailureKind::Network => "network".into(),
            FailureKind::Server => "server".into(),
            FailureKind::Rejected => "rejected".into(),
            FailureKind::MissingFile => "missing_file".into(),
            FailureKind::SourceFailed => "source_failed".into(),
            FailureKind::Session(code) => format!("{SESSION_PREFIX}{}", code.name()),
            FailureKind::RequestTooLarge { size, limit } => format!("{TOO_LARGE_PREFIX}{size}:{limit}"),
            FailureKind::ResponseTooLarge { limit } => format!("{RESPONSE_TOO_LARGE_PREFIX}{limit}"),
            FailureKind::Unrecognized => "unrecognized".into(),
            FailureKind::Protocol => "protocol".into(),
            FailureKind::Refused => "refused".into(),
            FailureKind::Expired => "expired".into(),
            FailureKind::TooLarge => "too_large".into(),
            FailureKind::PrepareFailed { reason } => format!("{PREPARE_FAILED_PREFIX}{}", reason.name()),
        }
    }

    fn from_text(text: &str) -> Option<Self> {
        match text {
            "network" => Some(FailureKind::Network),
            "server" => Some(FailureKind::Server),
            "rejected" => Some(FailureKind::Rejected),
            "missing_file" => Some(FailureKind::MissingFile),
            "source_failed" => Some(FailureKind::SourceFailed),
            "unrecognized" => Some(FailureKind::Unrecognized),
            "protocol" => Some(FailureKind::Protocol),
            "refused" => Some(FailureKind::Refused),
            "expired" => Some(FailureKind::Expired),
            "too_large" => Some(FailureKind::TooLarge),
            _ => text.strip_prefix(TOO_LARGE_PREFIX).and_then(|numbers| numbers.split_once(':')).and_then(|(size, limit)| Some(FailureKind::RequestTooLarge { size: size.parse().ok()?, limit: limit.parse().ok()? })).or_else(|| text.strip_prefix(RESPONSE_TOO_LARGE_PREFIX).and_then(|limit| limit.parse().ok()).map(|limit| FailureKind::ResponseTooLarge { limit })).or_else(|| text.strip_prefix(PREPARE_FAILED_PREFIX).and_then(|reason| match reason { "failed" => Some(PrepareReason::Failed), "device_cannot_decode" => Some(PrepareReason::DeviceCannotDecode), _ => None }).map(|reason| FailureKind::PrepareFailed { reason })).or_else(|| text.strip_prefix(SESSION_PREFIX).and_then(SessionCode::named).map(FailureKind::Session)),
        }
    }
}

impl Serialize for FailureKind {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text())
    }
}

impl<'de> Deserialize<'de> for FailureKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::from_text(&text).ok_or_else(|| serde::de::Error::custom(format!("unknown failure kind {text}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationFailure {
    pub kind: FailureKind,
    pub message: String,
    pub extensions: Option<crate::transport::GraphqlExtensions>,
}

impl OperationFailure {
    pub fn new(kind: FailureKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into(), extensions: None }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SyncInfo {
    pub state: SyncState,
    pub actions: Vec<String>,
    pub dirty_fields: Vec<String>,
    pub error: Option<OperationFailure>,
    pub attempts: u32,
    pub since: i64,
    pub uploads: std::collections::BTreeMap<String, UploadInfo>,
}

impl SyncInfo {
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncEntry {
    pub action: String,
    pub status: OperationStatus,
    pub attempts: u32,
    pub error: Option<OperationFailure>,
    pub since: i64,
    pub fields: Vec<String>,
}

impl SyncEntry {
    fn state(&self) -> SyncState {
        match self.status {
            OperationStatus::Unconfirmed => SyncState::Unconfirmed,
            OperationStatus::Failed => SyncState::Failed,
            OperationStatus::Sending => SyncState::Sending,
            _ => SyncState::Pending,
        }
    }
}

fn rank(state: SyncState) -> u8 {
    match state {
        SyncState::Unconfirmed => 4,
        SyncState::Failed => 3,
        SyncState::Sending => 2,
        SyncState::Pending => 1,
        SyncState::Synced => 0,
    }
}

impl SyncInfo {
    pub fn fold_transfers(&mut self, batched: &std::collections::BTreeSet<String>) {
        let behind_create = self.actions.iter().any(|action| action == "create") && self.state != SyncState::Synced;
        let shown = self.uploads.iter_mut().map(|(action, upload)| {
            if behind_create && upload.status == UploadStatus::Queued {
                upload.status = UploadStatus::Waiting;
                upload.wait_reason = Some(WaitReason::CreateUnconfirmed);
            }
            match upload.status {
                UploadStatus::Unconfirmed => SyncState::Unconfirmed,
                UploadStatus::Failed => SyncState::Failed,
                UploadStatus::Uploading | UploadStatus::Sending => SyncState::Sending,
                UploadStatus::Waiting => SyncState::Pending,
                _ if batched.contains(action) => SyncState::Sending,
                _ => SyncState::Pending,
            }
        }).max_by_key(|state| rank(*state));
        let Some(shown) = shown.filter(|shown| rank(*shown) > rank(self.state)) else { return };
        self.state = shown;
        if shown == SyncState::Unconfirmed { self.error = None; }
        if shown == SyncState::Failed && self.error.is_none() {
            self.error = self.uploads.values().find(|upload| upload.status == UploadStatus::Failed).and_then(|upload| upload.error.clone());
        }
    }
}

const PRECEDENCE: [SyncState; 4] = [SyncState::Unconfirmed, SyncState::Failed, SyncState::Sending, SyncState::Pending];

pub fn fold_entries(entries: &[SyncEntry]) -> Option<SyncInfo> {
    let decisive = PRECEDENCE.iter().find_map(|state| entries.iter().find(|entry| entry.state() == *state))?;
    let mut dirty_fields: Vec<String> = Vec::new();
    for field in entries.iter().flat_map(|entry| &entry.fields) {
        if !dirty_fields.contains(field) {
            dirty_fields.push(field.clone());
        }
    }
    Some(SyncInfo {
        state: decisive.state(),
        actions: entries.iter().map(|entry| entry.action.clone()).collect(),
        dirty_fields,
        error: decisive.error.clone(),
        attempts: decisive.attempts,
        since: decisive.since,
        uploads: std::collections::BTreeMap::new(),
    })
}
