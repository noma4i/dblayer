//! The one reader of a server answer: what the answer means for the owner of the call (the wire table of the machine spec).

use serde_json::Value;

use super::SessionCode;

/// What came back from one send of a pair.
#[derive(Debug, Clone, PartialEq)]
pub enum WireOutcome {
    /// The send failed before the request left (DNS, connect, TLS).
    Unsent(String),
    /// The request left and no answer came (cut, read timeout).
    Lost,
    /// HTTP 2xx with a body nobody can read.
    Unreadable,
    /// An HTTP status other than 2xx.
    Status(u16),
    /// HTTP 2xx with an opened answer: its `sequence` and body.
    Answer { sequence: Option<i64>, body: Value },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnswerKind {
    Transient { reason: String },
    Unknown,
    Revoked,
    Refused { code: SessionCode },
    DocumentMissing,
    Answered { sequence: Option<i64> },
    NotConsumed { code: SessionCode },
    PermanentSession { code: SessionCode },
    PermanentGraphql,
    Permanent { status: Option<u16> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Session(SessionCode),
    Graphql(String),
}

pub(crate) enum SessionRefusalInput<'a> {
    Answer(&'a Value),
    Error(&'a super::TransportError),
    Close(Option<u16>, Option<&'a str>),
}

pub(crate) fn session_refusal(input: SessionRefusalInput<'_>) -> Option<crate::ffi::SessionRefusalReason> {
    use crate::ffi::SessionRefusalReason as Reason;
    let code = match input {
        SessionRefusalInput::Answer(body) => {
            if body.get("revoked") == Some(&Value::Bool(true)) { return Some(Reason::SessionEnded); }
            refusal_name(body)
        }
        SessionRefusalInput::Error(super::TransportError::Http { status: 401, .. }) => return Some(Reason::Http401),
        SessionRefusalInput::Error(super::TransportError::Http { status: 403, .. }) => return Some(Reason::Http403),
        SessionRefusalInput::Error(super::TransportError::Session { code, .. }) => Some(code.name().to_string()),
        SessionRefusalInput::Close(Some(4401), _) => return Some(Reason::SessionEnded),
        SessionRefusalInput::Close(_, reason) => reason.map(str::to_string),
        _ => None,
    };
    match code.as_deref() {
        Some("UNAUTHENTICATED") => Some(Reason::Unauthenticated),
        Some("ACCOUNT_UNAVAILABLE") => Some(Reason::AccountUnavailable),
        Some("SESSION_ENDED" | "LOGGED_OUT") => Some(Reason::SessionEnded),
        _ => None,
    }
}

/// The refusal a request reports: a request admitted while the authentication is pending keeps `UNAUTHENTICATED` as its call error and reports no account refusal.
pub(crate) fn request_refusal(input: SessionRefusalInput<'_>, admitted_pending: bool) -> Option<crate::ffi::SessionRefusalReason> {
    session_refusal(input).filter(|reason| !(admitted_pending && *reason == crate::ffi::SessionRefusalReason::Unauthenticated))
}

/// The name of the refusal code of a body: `error` first, then `errors[].extensions.code`, the first wins.
pub fn refusal_name(body: &Value) -> Option<String> {
    body.get("error").and_then(Value::as_str).into_iter()
        .chain(body.get("errors").and_then(Value::as_array).into_iter().flatten().filter_map(|error| error.get("extensions")?.get("code")?.as_str()))
        .next()
        .map(str::to_string)
}

/// The pause of a `RATE_LIMITED` answer: its `retryAfter` seconds, at least 1.
pub fn rate_limit_pause(body: &Value) -> Option<u64> {
    (refusal(body) == Some(Refusal::Session(SessionCode::RateLimited))).then(|| body.get("retryAfter").and_then(Value::as_u64)).flatten().filter(|after| *after >= 1)
}

pub fn refusal(body: &Value) -> Option<Refusal> {
    refusal_name(body).map(refusal_code)
}

pub(crate) fn refusal_code(name: String) -> Refusal { SessionCode::from_wire(&name).map_or(Refusal::Graphql(name), Refusal::Session) }

const DOCUMENT_MISSING: &str = "PERSISTED_QUERY_NOT_FOUND";
pub(crate) const RETRYABLE_CODES: [&str; 4] = ["INTERNAL_SERVER_ERROR", "TIMEOUT", "SERVICE_UNAVAILABLE", "DATABASE_ERROR"];

fn answered(sequence: Option<i64>, body: &Value, sequenced: bool, has_document: bool) -> AnswerKind {
    let name = refusal_name(body);
    let name = name.as_deref();
    if body.get("revoked") == Some(&Value::Bool(true)) || name == Some("SESSION_ENDED") {
        return AnswerKind::Revoked;
    }
    match name {
        Some(DOCUMENT_MISSING) if sequence.is_none() && !has_document => return AnswerKind::DocumentMissing,
        Some(DOCUMENT_MISSING) if sequence.is_none() => return AnswerKind::PermanentGraphql,
        Some("UNAUTHENTICATED") => return AnswerKind::Refused { code: SessionCode::Unauthenticated },
        Some("REPLAYED_REQUEST") => return if sequenced { AnswerKind::Refused { code: SessionCode::ReplayedRequest } } else { AnswerKind::Transient { reason: "REPLAYED_REQUEST".into() } },
        Some("SEQUENCE_CONFLICT") if sequenced => return AnswerKind::Refused { code: SessionCode::SequenceConflict },
        Some("SEQUENCE_CONFLICT") => return AnswerKind::PermanentSession { code: SessionCode::SequenceConflict },
        _ => {}
    }
    if let Some(code) = name.and_then(SessionCode::from_wire).filter(|_| !sequenced || sequence.is_some()) {
        return AnswerKind::Refused { code };
    }
    if let Some(name) = name.filter(|name| sequence.is_none() && RETRYABLE_CODES.contains(name)) {
        return AnswerKind::Transient { reason: name.into() };
    }
    if sequenced {
        return match (sequence, refusal(body)) {
            (None, Some(Refusal::Session(code))) => AnswerKind::NotConsumed { code },
            _ => AnswerKind::Answered { sequence },
        };
    }
    AnswerKind::Answered { sequence }
}

pub fn classify(outcome: &WireOutcome, sequenced: bool, has_document: bool) -> AnswerKind {
    match outcome {
        WireOutcome::Unsent(_) if sequenced => AnswerKind::Unknown,
        WireOutcome::Unsent(reason) => AnswerKind::Transient { reason: reason.clone() },
        WireOutcome::Lost if sequenced => AnswerKind::Unknown,
        WireOutcome::Lost => AnswerKind::Transient { reason: "no answer".into() },
        WireOutcome::Unreadable if sequenced => AnswerKind::Unknown,
        WireOutcome::Unreadable => AnswerKind::Permanent { status: None },
        WireOutcome::Status(401) => AnswerKind::Refused { code: SessionCode::Unauthenticated },
        WireOutcome::Status(408 | 425 | 429 | 500..=599) if sequenced => AnswerKind::Unknown,
        WireOutcome::Status(408 | 425 | 429 | 500..=599) => AnswerKind::Transient { reason: "http status".into() },
        WireOutcome::Status(status) => AnswerKind::Permanent { status: Some(*status) },
        WireOutcome::Answer { sequence, body } => answered(*sequence, body, sequenced, has_document),
    }
}

/// The failure of a body the server answered with a retryable code on a pair without a `sequence`; `None` when the answer is final.
pub fn transient_failure(body: &Value) -> Option<super::TransportError> {
    match classify(&WireOutcome::Answer { sequence: None, body: body.clone() }, false, true) {
        AnswerKind::Transient { reason } => Some(super::TransportError::Graphql { messages: vec![reason], extensions: None }),
        _ => None,
    }
}
