// The session tables live in the project database: the credential stays with the app and never enters SQLite.
use async_trait::async_trait;

use super::error::TransportError;

pub mod cable;
pub(crate) mod credential;
pub(crate) mod exchange;
mod config;
pub(crate) mod bootstrap;
#[cfg(test)]
pub(crate) mod tests;
mod graphql;
pub(crate) mod jwe;
pub(crate) mod key;
mod origin;
pub(crate) mod origin_time;

pub(crate) use exchange::{SendOnce, Sent};
pub(crate) use origin_time::OriginTimes;
pub(crate) use exchange::checked_path;
pub use exchange::{Answer, EncryptedConfig, EncryptedEndpoints, EncryptedOperationClass, EncryptedSessionOperation, Exchange};
pub use config::{AppPlatform, ConfigCode, Country, SecurityCode, ServerConfig};
pub use graphql::{graphql_body, hash_only, repeats, response_from_answer, EncryptedTransport};
pub(crate) use graphql::response_from_answer_with_kind;
#[cfg(test)]
use {jwe::{open_response, seal_request, RequestPlain, ResponsePlain}, key::ServerKey};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpReply {
    pub status: u16,
    pub body: String,
    pub server_time: Option<String>,
}

/// The server Unix seconds of a marked HTTP 400 and the monotonic mark of its receipt.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ClockSample {
    server_seconds: i64,
    pub(super) mark: crate::runtime::MonotonicMark,
}

impl ClockSample {
    /// The server seconds plus the whole seconds elapsed since receipt, `None` on overflow.
    pub(crate) fn issued_at(&self) -> Option<i64> {
        i64::try_from(self.mark.elapsed().as_secs()).ok().and_then(|elapsed| self.server_seconds.checked_add(elapsed))
    }
}

impl HttpReply {
    /// The sample of an empty HTTP 400 that carries exactly one ASCII-decimal `X-Server-Time` value.
    pub(crate) fn clock_correction(&self, clock: &dyn crate::runtime::Clock) -> Option<ClockSample> {
        let value = self.server_time.as_deref()?;
        if self.status != 400 || !self.body.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) { return None; }
        let server_seconds = value.parse::<i64>().ok().filter(|seconds| *seconds >= 1)?;
        Some(ClockSample { server_seconds, mark: clock.monotonic_mark() })
    }
}

#[async_trait]
pub trait HttpExchange: Send + Sync {
    async fn post(&self, path: &str, body: String, purpose: crate::transport::NetworkPurpose, wire: crate::transport::WireIds) -> Result<HttpReply, TransportError>;
    /// D-492: the next POST uses a new connection.
    fn rotate_connections(&self) {}
}

pub trait CredentialSlot: Send + Sync {
    fn get(&self) -> Result<Option<String>, TransportError>;
    fn set(&self, credential: &str) -> Result<(), TransportError>;
    fn clear(&self) -> Result<(), TransportError>;
}


