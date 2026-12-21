use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use graphql_parser::query::{self, Definition, OperationDefinition, Selection};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::jwe::{open_response, seal_request, RequestPlain, RequestSession};
use super::key::ServerKey;
use super::HttpExchange;
use crate::runtime::Clock;
use crate::owners::session::AuthenticationAction;
use crate::transport::{SessionCode, TransportError};

const MAX_REQUEST_BYTES: usize = 256 * 1024;
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct EncryptedConfig {
    pub origin: String,
    pub server_key: String,
    pub pin: String,
    pub endpoints: EncryptedEndpoints,
    pub protocol_label: String,
    pub cable_purpose: String,
    pub cable_channel: String,
}

#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct EncryptedEndpoints {
    pub graphql: String,
    pub cable: String,
    pub logout: String,
    pub bootstrap: String,
    pub session_operations: std::collections::HashMap<String, EncryptedSessionOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct EncryptedSessionOperation {
    pub path: String,
    pub class: EncryptedOperationClass,
}

/// How the core treats a declared session operation: `Login` creates the credential, `Authenticated` signs with it, `Sessionless` sends no credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum EncryptedOperationClass {
    Login,
    Authenticated,
    Sessionless,
    AuthenticationChallenge,
    AuthenticationConfirmation,
}

impl EncryptedOperationClass {
    fn action(self) -> Option<AuthenticationAction> {
        match self { Self::AuthenticationChallenge => Some(AuthenticationAction::Challenge), Self::AuthenticationConfirmation => Some(AuthenticationAction::Confirmation), Self::Login | Self::Authenticated | Self::Sessionless => None }
    }
}

impl EncryptedConfig {
    /// The WebSocket address of the cable: the origin with `ws` or `wss` and the cable path. The platform only opens it.
    pub fn cable_url(&self) -> Result<String, TransportError> {
        let origin = self.origin.trim_end_matches('/');
        let rest = if let Some(rest) = origin.strip_prefix("https://") { format!("wss://{rest}") } else if let Some(rest) = origin.strip_prefix("http://") { format!("ws://{rest}") } else { return Err(TransportError::Decode("cable requires an HTTP origin".into())) };
        checked_path(&self.endpoints.cable)?;
        Ok(format!("{rest}{}", self.endpoints.cable))
    }

    /// The authentication step of each path: a path shared by operations of different steps, or with logout, is refused.
    fn authentication_paths(&self) -> Result<std::collections::HashMap<&str, Option<AuthenticationAction>>, TransportError> {
        let mut paths = std::collections::HashMap::from([(self.endpoints.logout.as_str(), None)]);
        for operation in self.endpoints.session_operations.values() {
            let action = operation.class.action();
            if paths.insert(operation.path.as_str(), action).is_some_and(|seen| seen != action) {
                return Err(TransportError::Decode("one session path cannot serve different authentication actions or logout".into()));
            }
        }
        Ok(paths)
    }

    pub fn validate(&self) -> Result<(), TransportError> {
        for path in [&self.endpoints.graphql, &self.endpoints.cable, &self.endpoints.logout, &self.endpoints.bootstrap].into_iter().chain(self.endpoints.session_operations.values().map(|operation| &operation.path)) {
            checked_path(path)?;
        }
        if [&self.protocol_label, &self.cable_purpose, &self.cable_channel].into_iter().any(|value| value.trim().is_empty() || value.chars().any(char::is_control)) {
            return Err(TransportError::Decode("encrypted protocol labels must be nonempty and contain no control characters".into()));
        }
        self.authentication_paths()?;
        if self.endpoints.session_operations.keys().any(|name| name.trim().is_empty() || name == "logout") {
            return Err(TransportError::Decode("session operation names must be nonempty and exclude logout".into()));
        }
        Ok(())
    }
}


#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub sequence: Option<i64>,
    pub body: Value,
}

/// The exchange of the executor of Session: it seals a request and posts it once. It keeps no state and no retry, the owner Session keeps both.
pub struct Exchange {
    config: EncryptedConfig,
    audience: String,
    key: ServerKey,
    http: Arc<dyn HttpExchange>,
    clock: Arc<dyn Clock>,
    time: Arc<super::origin_time::OriginTime>,
}

pub(crate) fn digest_of(credential: &str) -> String {
    Sha256::digest(credential.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The root field names of the operation `body` runs, without aliases; `None` when any of them cannot be established.
fn root_fields(body: &Value) -> Option<Vec<String>> {
    let document = query::parse_query::<&str>(body["query"].as_str()?).ok()?;
    let wanted = body["operationName"].as_str();
    let mut fragments = HashMap::new();
    let mut operations = Vec::new();
    for definition in &document.definitions {
        let (name, selection) = match definition {
            Definition::Fragment(fragment) => {
                fragments.insert(fragment.name, &fragment.selection_set);
                continue;
            }
            Definition::Operation(OperationDefinition::SelectionSet(selection)) => (None, selection),
            Definition::Operation(OperationDefinition::Query(operation)) => (operation.name, &operation.selection_set),
            Definition::Operation(OperationDefinition::Mutation(operation)) => (operation.name, &operation.selection_set),
            Definition::Operation(OperationDefinition::Subscription(operation)) => (operation.name, &operation.selection_set),
        };
        if wanted.is_none() || name == wanted { operations.push(selection); }
    }
    let [operation] = operations[..] else { return None };
    let (mut open, mut spread, mut fields) = (vec![operation], HashSet::new(), Vec::new());
    while let Some(set) = open.pop() {
        for selection in &set.items {
            match selection {
                Selection::Field(field) => fields.push(field.name.to_string()),
                Selection::InlineFragment(fragment) => open.push(&fragment.selection_set),
                Selection::FragmentSpread(fragment) => {
                    if spread.insert(fragment.fragment_name) { open.push(*fragments.get(fragment.fragment_name)?); }
                }
            }
        }
    }
    Some(fields)
}

pub(crate) fn checked_path(path: &str) -> Result<(), TransportError> {
    if !path.starts_with('/') || path.starts_with("//") || !path.is_ascii() || path.contains(['?', '#', '\\']) || path.bytes().any(|byte| byte <= 32 || byte == 127) {
        return Err(TransportError::Decode("encrypted endpoints require encoded absolute paths without query or fragment".into()));
    }
    let bytes = path.as_bytes();
    if bytes.iter().enumerate().any(|(index, byte)| *byte == b'%' && !bytes.get(index + 1..index + 3).is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))) {
        return Err(TransportError::Decode("encrypted endpoints require valid percent encoding".into()));
    }
    if path.to_ascii_lowercase().replace("%2e", ".").split('/').any(|part| matches!(part, "." | "..")) {
        return Err(TransportError::Decode("encrypted endpoints cannot contain dot segments".into()));
    }
    Ok(())
}

pub(crate) fn session_failure(error: crate::owners::session::SessionError) -> TransportError {
    use crate::owners::session::SessionError as Failed;
    match error {
        Failed::StateLost => TransportError::Session { code: SessionCode::StateLost, detail: "the stored credential does not match the stored session state".into() },
        Failed::Revoked { body } => TransportError::Session { code: SessionCode::SessionEnded, detail: body },
        Failed::NoCredential => TransportError::Session { code: SessionCode::NoCredential, detail: "the call needs a session and the database has none".into() },
        Failed::SequenceConflict => TransportError::Session { code: SessionCode::SequenceConflict, detail: "the sequence of the request conflicts with the server".into() },
        Failed::Invalid => TransportError::Decode("the answer does not confirm the sequence".into()),
        Failed::Unconfirmed => TransportError::Decode("the server cannot confirm the write".into()),
        Failed::CompletedWithoutData { .. } => TransportError::Decode("the write completed without data".into()),
        Failed::Unauthorized => TransportError::Http { status: 401, body: String::new() },
        Failed::Security { code, detail } => TransportError::Security { code, detail },
        Failed::Http { status } => TransportError::Http { status, body: "the request was refused".into() },
        Failed::Network => TransportError::Network("the request did not reach the server".into()),
        Failed::NotSent => TransportError::Network("the request was not sent".into()),
        Failed::TooLarge { size, limit } => TransportError::RequestTooLarge { size, limit },
        Failed::ResponseTooLarge { limit } => TransportError::ResponseTooLarge { limit },
        Failed::Rejected(crate::owners::contract::RejectReason::Storage(detail)) => TransportError::Storage(detail),
        Failed::Rejected(crate::owners::contract::RejectReason::NoSession | crate::owners::contract::RejectReason::Closed) => TransportError::Interrupted("the session ended while its answer was pending".into()),
        Failed::Rejected(crate::owners::contract::RejectReason::Invalid(detail)) => TransportError::Internal(format!("the request was refused by the store: {detail}")),
        Failed::Session { code: SessionCode::Unauthenticated, body } => TransportError::Http { status: 401, body },
        Failed::Session { code, body } => TransportError::Session { code, detail: body },
        Failed::Graphql { code, body } => TransportError::graphql_answer(code, body),
        Failed::SessionExists => TransportError::Session { code: SessionCode::AlreadyAuthenticated, detail: "the database has a session".into() },
        Failed::Storage(detail) => TransportError::Storage(detail),
        Failed::Interrupted | Failed::NoSession | Failed::Closed => TransportError::Interrupted("the session ended while its answer was pending".into()),
    }
}

/// The result of one `send_once`: the answer, or a marked refusal that the caller may resend once with a corrected `issuedAt`.
pub(crate) enum Sent {
    Answer(Answer),
    Marked(super::ClockSample),
}

impl Sent {
    /// The answer of a send that is not allowed to be marked again: a marked result there is the original HTTP 400.
    pub(crate) fn settled(self) -> Result<Answer, TransportError> {
        match self { Sent::Answer(answer) => Ok(answer), Sent::Marked(_) => Err(TransportError::Http { status: 400, body: String::new() }) }
    }
}

/// One request of `send_once`.
pub(crate) struct SendOnce<'a> {
    pub credential: Option<&'a str>,
    pub request_id: &'a str,
    pub response_key: &'a str,
    pub sequence: Option<i64>,
    pub path: &'a str,
    pub body: &'a Value,
    pub purpose: crate::transport::NetworkPurpose,
    pub wire: crate::transport::WireIds,
    /// `Some` on the corrected resend: it seals `issuedAt` from the refusal and its response is never marked again.
    pub correction: Option<super::ClockSample>,
}

impl Exchange {
    /// D-492: the next request of the exchange uses a new connection.
    pub(crate) fn rotate_connections(&self) { self.http.rotate_connections(); }

    pub fn new(config: &EncryptedConfig, http: Arc<dyn HttpExchange>, clock: Arc<dyn Clock>) -> Result<Self, TransportError> {
        Self::with_times(config, http, clock, &super::OriginTimes::default())
    }

    /// The exchange that learns and reuses server time in `times`.
    pub(crate) fn with_times(config: &EncryptedConfig, http: Arc<dyn HttpExchange>, clock: Arc<dyn Clock>, times: &super::OriginTimes) -> Result<Self, TransportError> {
        config.validate()?;
        let audience = config.origin.trim_end_matches('/').to_string();
        if !super::origin::allowed(&audience) {
            return Err(TransportError::Decode(format!("the origin must be https, or http on a development host, without a path: {}", config.origin)));
        }
        let key = ServerKey::parse(&config.server_key, &config.pin).map_err(|error| TransportError::Decode(error.to_string()))?;
        let time = times.of(&audience);
        Ok(Self { config: config.clone(), audience, key, http, clock, time })
    }

    pub(crate) fn time(&self) -> &Arc<super::origin_time::OriginTime> { &self.time }

    pub(crate) fn config(&self) -> &EncryptedConfig { &self.config }

    /// Adds its receipt to the body of a new write while the origin announces receipts for all its root fields; `id` runs only then. `false`: the body is unchanged.
    pub(crate) fn receipted<E>(&self, body: &mut Value, id: impl FnOnce() -> Result<String, E>) -> Result<bool, E> {
        let Some(terms) = self.time.receipt_terms() else { return Ok(false) };
        let eligible = terms.excluded.is_empty() || root_fields(body).is_some_and(|fields| !fields.iter().any(|field| terms.excluded.contains(field)));
        if !eligible { return Ok(false); }
        body["receipt"] = serde_json::json!({ "id": id()?, "epoch": terms.epoch, "repeat": false });
        Ok(true)
    }

    /// Asks for the config once more with the last accepted release; without one it does nothing and a failure changes nothing.
    pub(crate) async fn refresh_config(&self) {
        let Some((stamp, accepted)) = self.time.refresh_started() else { return };
        let release = super::bootstrap::AppRelease { platform: accepted.platform, version: &accepted.version, build: accepted.build.as_deref() };
        let answer = super::bootstrap::attempt(&self.config, &self.key, &release, self.http.as_ref(), (self.clock.as_ref(), &self.time), None).await;
        if let Ok(Ok((_, terms))) = answer { self.time.publish_receipts(stamp, &release, terms); }
    }

    pub(crate) fn graphql_path(&self) -> &str { &self.config.endpoints.graphql }

    pub(crate) fn logout_path(&self) -> &str { &self.config.endpoints.logout }

    /// One request of the executor of Session: seals `body` for `path` and posts it once. No retry and no state: the owner Session keeps both.
    pub(crate) async fn send_once(&self, request: SendOnce<'_>) -> Result<Sent, TransportError> {
        let SendOnce { credential, request_id, response_key, sequence, path, body, purpose, wire, correction } = request;
        checked_path(path)?;
        let session = credential.map(|credential| RequestSession { credential: credential.into(), sequence });
        let issued_at = match correction {
            Some(sample) => sample.issued_at().ok_or_else(|| TransportError::Http { status: 400, body: String::new() })?,
            None => self.time.issued_at(self.clock.as_ref()),
        };
        let token = self.request_token(session, request_id, response_key, path, body, issued_at)?;
        let wire = wire.labelled(body["operationName"].as_str().unwrap_or_default(), sequence.and_then(|sequence| u64::try_from(sequence).ok()));
        self.post(path, token, request_id, response_key, (purpose, wire), correction.is_none()).await
    }

    pub(crate) fn authentication_actions(&self) -> std::collections::HashMap<String, AuthenticationAction> {
        self.config.endpoints.session_operations.values().filter_map(|operation| operation.class.action().map(|action| (operation.path.clone(), action))).collect()
    }

    pub(crate) fn authentication_action(&self, path: &str) -> Option<AuthenticationAction> {
        self.config.endpoints.session_operations.values().find(|operation| operation.path == path).and_then(|operation| operation.class.action())
    }

    /// The declared session operations and `logout`, as the owner Session takes them.
    pub(crate) fn session_operations(&self) -> Vec<crate::owners::session::SessionOperation> {
        use crate::owners::session::OperationClass;
        let declared = self.config.endpoints.session_operations.iter().map(|(name, operation)| crate::owners::session::SessionOperation { name: name.clone(), path: operation.path.clone(), class: match operation.class { EncryptedOperationClass::Login => OperationClass::Login, EncryptedOperationClass::Authenticated | EncryptedOperationClass::AuthenticationChallenge | EncryptedOperationClass::AuthenticationConfirmation => OperationClass::Authenticated, EncryptedOperationClass::Sessionless => OperationClass::Sessionless } });
        declared.chain(std::iter::once(crate::owners::session::SessionOperation { name: "logout".into(), path: self.config.endpoints.logout.clone(), class: OperationClass::Logout })).collect()
    }


    fn request_token(&self, session: Option<RequestSession>, request_id: &str, response_key: &str, path: &str, body: &Value, issued_at: i64) -> Result<String, TransportError> {
        let plain = RequestPlain {
            audience: self.audience.clone(),
            kid: self.key.pin().to_string(),
            path: path.to_string(),
            request_id: request_id.to_string(),
            issued_at,
            response_key: response_key.to_string(),
            session,
            body: body.clone(),
        };
        let token = seal_request(&self.key, &plain).map_err(|error| TransportError::Decode(error.to_string()))?;
        if token.len() > MAX_REQUEST_BYTES {
            return Err(TransportError::RequestTooLarge { size: token.len() as u64, limit: MAX_REQUEST_BYTES as u64 });
        }
        Ok(token)
    }


    async fn post(&self, path: &str, token: String, request_id: &str, response_key: &str, (purpose, wire): (crate::transport::NetworkPurpose, crate::transport::WireIds), may_correct: bool) -> Result<Sent, TransportError> {
        crate::lock::assert_no_library_lock("HttpExchange::post");
        let reply = self.http.post(path, token, purpose, wire).await?;
        let sample = self.time.observe(&reply, self.clock.as_ref());
        if let Some(sample) = sample.filter(|_| may_correct) {
            return Ok(Sent::Marked(sample));
        }
        if reply.status != 200 {
            return Err(TransportError::Http { status: reply.status, body: reply.body });
        }
        let opened = open_response(&reply.body, response_key).map_err(|error| TransportError::Decode(error.to_string()))?;
        if opened.request_id != request_id {
            return Err(TransportError::Decode("the response belongs to another request".into()));
        }
        Ok(Sent::Answer(Answer { sequence: opened.sequence, body: opened.body }))
    }
}
