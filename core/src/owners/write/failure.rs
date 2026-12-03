//! The error of a refused operation as the text Outbox keeps: the JSON of `OperationFailure`, so the kind, the session code and the extensions reach the outcome and the row.

use crate::owners::contract::ErrorClass;
use crate::owners::session::SessionError;
use crate::value::sync::{FailureKind, OperationFailure};
use crate::transport::{GraphqlExtensions, SessionCode, TransportError};

fn text(failure: &OperationFailure) -> String { serde_json::to_string(failure).unwrap_or_else(|_| failure.message.clone()) }

/// The answer is above the limit: the message is the text of `TransportError::ResponseTooLarge`.
fn response_too_large(limit: u64) -> String { text(&OperationFailure::new(FailureKind::ResponseTooLarge { limit }, TransportError::ResponseTooLarge { limit }.to_string())) }

/// A refusal of Session: its code when it has one, the class of the error otherwise.
pub fn of_session(error: &SessionError, class: ErrorClass) -> String {
    if let SessionError::Session { code, body } = error {
        return text(&OperationFailure::new(FailureKind::Session(*code), body.clone()));
    }
    if let SessionError::Revoked { body } = error {
        return text(&OperationFailure::new(FailureKind::Session(SessionCode::SessionEnded), body.clone()));
    }
    if let SessionError::ResponseTooLarge { limit } = error {
        return response_too_large(*limit);
    }
    if let SessionError::TooLarge { size, limit } = error {
        return text(&OperationFailure::new(FailureKind::RequestTooLarge { size: *size, limit: *limit }, format!("the request is {size} bytes, the limit is {limit} bytes")));
    }
    let code = match error {
        SessionError::SequenceConflict => Some(SessionCode::SequenceConflict),
        SessionError::Unauthorized => Some(SessionCode::Unauthenticated),
        SessionError::StateLost => Some(SessionCode::StateLost),
        SessionError::Revoked { .. } => Some(SessionCode::SessionEnded),
        SessionError::NoCredential => Some(SessionCode::NoCredential),
        _ => None,
    };
    let kind = match (code, class) {
        (Some(code), _) => FailureKind::Session(code),
        (None, ErrorClass::Network) => FailureKind::Network,
        (None, ErrorClass::Server) => FailureKind::Server,
        (None, _) => FailureKind::Rejected,
    };
    text(&OperationFailure::new(kind, code.map_or_else(|| format!("{error:?}"), |code| code.name().to_string())))
}

/// The prepare step failed: the reason is typed, the message is the text of the platform.
pub fn of_prepare(reason: crate::value::sync::PrepareReason, message: String) -> String { text(&OperationFailure::new(FailureKind::PrepareFailed { reason }, message)) }

/// The file that goes to the network is larger than the `max_bytes` of its source.
pub fn of_too_large(message: String) -> String { text(&OperationFailure::new(FailureKind::TooLarge, message)) }

/// The server refused with GraphQL errors.
pub fn of_graphql(message: String, extensions: Option<GraphqlExtensions>) -> String {
    text(&OperationFailure { kind: FailureKind::Rejected, message, extensions })
}

/// The server removed the row a pending write targets: the one outcome error of that removal.
pub fn target_not_found() -> String {
    let fields = std::collections::HashMap::from([("reasonCode".to_string(), "\"NOT_FOUND\"".to_string())]);
    of_graphql("the server removed the row of the operation".into(), Some(GraphqlExtensions { code: Some("NOT_FOUND".into()), transaction_disposition: None, fields }))
}

/// The error of a step of a transfer: the refusal of the server keeps its message and extensions, a failure of the connection keeps its class.
pub fn of_transport(error: &TransportError) -> String {
    match error {
        TransportError::Graphql { messages, extensions } => of_graphql(messages.join("; "), extensions.clone()),
        TransportError::GraphqlAnswer { response } => of_graphql(response.errors.iter().map(|error| error.message.as_str()).collect::<Vec<_>>().join("; "), response.extensions()),
        TransportError::Session { code, detail } => text(&OperationFailure::new(FailureKind::Session(*code), if detail.is_empty() { code.name().to_string() } else { detail.clone() })),
        TransportError::RequestTooLarge { size, limit } => text(&OperationFailure::new(FailureKind::RequestTooLarge { size: *size, limit: *limit }, error.to_string())),
        TransportError::ResponseTooLarge { limit } | TransportError::SentAnswerTooLarge { limit } => response_too_large(*limit),
        TransportError::Network(_) | TransportError::Interrupted(_) => text(&OperationFailure::new(FailureKind::Network, error.to_string())),
        TransportError::Http { status, .. } if *status >= 500 => text(&OperationFailure::new(FailureKind::Server, error.to_string())),
        _ => text(&OperationFailure::new(FailureKind::Rejected, error.to_string())),
    }
}

/// The kept cause of a failed attempt as the text of its failure.
pub fn of_cause(kind: FailureKind) -> String {
    match kind {
        FailureKind::ResponseTooLarge { limit } => response_too_large(limit),
        _ => text(&OperationFailure::new(kind, "refused")),
    }
}

/// The task of an effect panicked: the effect failed for good.
pub fn task_panicked(effect: &str) -> String { text(&OperationFailure::new(FailureKind::Rejected, format!("the {effect} task failed"))) }

/// The step had no live connection to run on.
pub fn no_link() -> String { text(&OperationFailure::new(FailureKind::Network, "the transfer has no connection")) }

/// The kept text as a failure; a plain text is a refusal with that message.
pub fn parse(error: &str) -> OperationFailure {
    if error == "missing_file" { return OperationFailure::new(FailureKind::MissingFile, error); }
    if let Some(message) = error.strip_prefix("source_failed:") { return OperationFailure::new(FailureKind::SourceFailed, message); }
    serde_json::from_str(error).unwrap_or_else(|_| OperationFailure::new(FailureKind::Rejected, error))
}

/// The answer lacks what the action promised.
pub fn protocol(message: &str) -> String { text(&OperationFailure::new(FailureKind::Protocol, message)) }

/// The operation waited in the queue longer than its `expires_after`.
pub fn expired() -> String { text(&OperationFailure::new(FailureKind::Expired, "expired")) }

/// The registration of the app is complete and does not declare the operation of a saved write: the library refuses it locally.
pub fn undeclared(model: &str, action: &str) -> String { text(&OperationFailure::new(FailureKind::Refused, &undeclared_message(model, action))) }

/// The text of the refusal of `undeclared` and of the `retry` that meets it.
pub fn undeclared_message(model: &str, action: &str) -> String { format!("the operation {model}.{action} is not declared") }

/// The same for a saved upload.
pub fn undeclared_upload(model: &str, action: &str) -> String { text(&OperationFailure::new(FailureKind::Refused, &undeclared_upload_message(model, action))) }

/// The text of the refusal of `undeclared_upload` and of the `retry` that meets it.
pub fn undeclared_upload_message(model: &str, action: &str) -> String { format!("the upload operation {model}.{action} is not declared") }

const ROW_NEVER_CREATED: &str = "the row of the operation was never created";

/// The row the operation acts on never reached the server: its `create` ended.
pub fn row_never_created() -> String { text(&OperationFailure::new(FailureKind::Refused, ROW_NEVER_CREATED)) }
