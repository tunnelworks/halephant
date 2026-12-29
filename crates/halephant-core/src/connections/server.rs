//! Upstream PostgreSQL connection establishment.
//!
//! Owns the TCP dial + startup handshake that produces a fully
//! authenticated [`ServerConn`]. Used by every path that opens a
//! connection to an upstream PostgreSQL node — pool checkout, pool
//! refill, topology probing, LISTEN/NOTIFY multiplex.
//!
//! The [`ServerConn`] data type and the statements that it holds live
//! here because they're "what `connect_server` returns" and travel
//! together through every subsystem that holds an upstream connection.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use crate::auth;
use crate::config::cluster::pool::user::UserParameters;
use crate::errors::ProtocolError;
use crate::o11y;
use crate::proto::backend::{self, Authentication, Fields};
use crate::proto::frame::{Codec, Frame};
use crate::proto::frontend;

use super::options::escape;
use super::owed::Owed;
use super::sock;

// ---------------------------------------------------------------------------
// ServerConn — a fully initialized upstream connection
// ---------------------------------------------------------------------------

/// A server connection that has completed the PostgreSQL startup sequence and
/// is ready for query forwarding.
pub struct ServerConn {
    framed: Framed<TcpStream, Codec>,
    /// The last `ParameterStatus` of the server for each setting. A loan shares the map that it
    /// started with, so only a change copies it.
    pub params: Arc<BTreeMap<Bytes, Frame>>,
    /// The `BackendKeyData` message of the login.
    pub backend_key: Option<Frame>,
    pub created_at: Instant,
    statements: PreparedStatements,
    /// Whether a `PREPARE` statement ran since the last reset.
    pub(super) ran_prepare: bool,
    pub(crate) owed: Owed,
}

impl ServerConn {
    /// Sends a message, and `next` returns its replies.
    pub async fn send(&mut self, frame: Frame) -> Result<(), ProtocolError> {
        self.write(frame, false, None).await
    }

    /// Prepares a statement under its canonical name. If `hidden`, the reply stays inside, because
    /// the client did not ask for it.
    pub(crate) async fn prepare(
        &mut self,
        canon: &str,
        parse: Frame,
        hidden: bool,
    ) -> Result<(), ProtocolError> {
        self.make_room(1).await?;
        self.write(parse, hidden, Some(canon.to_owned())).await
    }

    /// Closes the least recently used statements until `more` of them fit below the limit.
    pub(super) async fn make_room(&mut self, more: usize) -> Result<(), ProtocolError> {
        while let Some(evicted) = self.statements.evict(more) {
            let close = frontend::close(frontend::STATEMENT, evicted.as_bytes());
            self.write(close, true, None).await?;
        }
        Ok(())
    }

    async fn write(
        &mut self,
        frame: Frame,
        hidden: bool,
        canon: Option<String>,
    ) -> Result<(), ProtocolError> {
        // Ahead of the write, because a dropped future leaves half a message behind.
        self.owed.sent(&frame, hidden, canon);
        self.framed.send(frame).await
    }

    /// Whether the server has the statement, or has it before it reads the next message.
    pub(crate) fn holds(&mut self, canon: &str) -> bool {
        self.statements.touch(canon) || self.owed.prepares(canon)
    }

    /// Receives the next message of the server, or `None` at the end of the stream.
    pub async fn next(&mut self) -> Result<Option<Frame>, ProtocolError> {
        loop {
            let Some(frame) = self.framed.next().await.transpose()? else {
                return Ok(None);
            };
            match frame.tag {
                backend::COMMAND_COMPLETE => match &frame.body[..] {
                    b"PREPARE\0" => self.ran_prepare = true,
                    b"DISCARD ALL\0" | b"DEALLOCATE ALL\0" => self.statements.clear(),
                    _ => {}
                },
                backend::PARAMETER_STATUS => note_setting(Arc::make_mut(&mut self.params), &frame)?,
                _ => {}
            }
            let Some(answered) = self.owed.received(&frame)? else {
                return Ok(Some(frame));
            };
            if let Some(canon) = answered.canon {
                self.statements.insert(canon);
            }
            if !answered.hidden {
                return Ok(Some(frame));
            }
        }
    }

    /// Whether another client can take the connection.
    pub fn at_rest(&self) -> bool {
        self.owed.at_rest()
    }

    /// Whether no unread byte waits. On an idle connection, a byte is the farewell of the server or
    /// a reply that would reach the wrong client.
    pub fn is_silent(&self) -> bool {
        sock::is_silent(&self.framed)
    }
}

/// Keeps the last report of the server about a setting.
fn note_setting(params: &mut BTreeMap<Bytes, Frame>, report: &Frame) -> Result<(), ProtocolError> {
    let report = report.detached();
    params.insert(backend::setting(&report)?, report);
    Ok(())
}

// ---------------------------------------------------------------------------
// PreparedStatements — the statements that a connection holds
// ---------------------------------------------------------------------------

/// The canonical names of the statements that a server connection holds.
struct PreparedStatements {
    names: HashSet<String>,
    /// The names from the least to the most recently used one.
    order: VecDeque<String>,
    /// The limit, or 0 for none.
    max: u32,
}

impl PreparedStatements {
    fn new(max: u32) -> Self {
        Self {
            names: HashSet::new(),
            order: VecDeque::new(),
            max,
        }
    }

    /// Marks a statement as used. Returns whether the connection holds it.
    fn touch(&mut self, canon: &str) -> bool {
        let held = self.names.contains(canon);
        if held {
            self.order.retain(|name| name != canon);
            self.order.push_back(canon.to_owned());
        }
        held
    }

    fn insert(&mut self, canon: String) {
        if self.names.insert(canon.clone()) {
            self.order.push_back(canon);
        }
    }

    /// Takes out the least recently used statement, unless there is room for `more` of them.
    fn evict(&mut self, more: usize) -> Option<String> {
        if self.max == 0 || self.names.len() + more <= self.max as usize {
            return None;
        }
        let name = self.order.pop_front()?;
        self.names.remove(&name);
        Some(name)
    }

    fn clear(&mut self) {
        self.names.clear();
        self.order.clear();
    }
}

// ---------------------------------------------------------------------------
// TCP + startup handshake
// ---------------------------------------------------------------------------

/// Connect to a TCP address with a timeout, TCP_NODELAY, and TCP keepalive.
/// Used for all upstream connections (pooled, listener, auth).
pub(crate) async fn connect_tcp(addr: &str, timeout: Duration) -> anyhow::Result<TcpStream> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
        .await
        .with_context(|| format!("connection to {addr} timed out"))?
        .with_context(|| format!("failed to connect to {addr}"))?;
    stream.set_nodelay(true)?;
    let sock = socket2::SockRef::from(&stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(30))
        .with_interval(Duration::from_secs(10));
    if let Err(e) = sock.set_tcp_keepalive(&keepalive) {
        tracing::debug!(%e, "failed to set TCP keepalive (dead-peer detection degraded)");
    }
    Ok(stream)
}

/// Read the next startup message, logging each notice ahead of it.
pub(crate) async fn next_startup_message(
    framed: &mut Framed<TcpStream, Codec>,
    upstream_addr: &str,
) -> Result<Option<Frame>, ProtocolError> {
    loop {
        match framed.next().await.transpose()? {
            Some(frame) if frame.tag == backend::NOTICE_RESPONSE => tracing::debug!(
                upstream = %upstream_addr,
                "notice during upstream startup: {}",
                Fields::read(&frame).message()
            ),
            other => return Ok(other),
        }
    }
}

/// Open a new TCP connection to `upstream_addr` and complete the PostgreSQL
/// startup handshake, including password authentication if the server requests
/// it.
#[tracing::instrument(name = "pool.connect", skip_all, err(Display), fields(
    otel.kind = "client",
    db.system.name = "postgresql",
    db.namespace = %database,
    server.address = %upstream_addr,
    user = %user,
    otel.status_code,
    otel.status_description,
))]
pub(crate) async fn connect_server(
    upstream_addr: &str,
    database: &str,
    user: &str,
    password: Option<&str>,
    params: &UserParameters,
    max_prepared: u32,
    connect_timeout: Duration,
) -> anyhow::Result<ServerConn> {
    let connect_start = Instant::now();
    async {
        let stream = connect_tcp(upstream_addr, connect_timeout).await?;
        let mut framed = Framed::new(stream, Codec::STARTUP);

        // Build startup parameters: user and database are required, then append
        // application_name and GUC options from the config.
        let mut startup_params = vec![("user", user), ("database", database)];
        if let Some(ref app_name) = params.application_name {
            startup_params.push(("application_name", app_name));
        }
        let options = params
            .options
            .iter()
            .map(|(k, v)| format!("-c {}={}", escape(k), escape(v)))
            .collect::<Vec<_>>()
            .join(" ");
        if !options.is_empty() {
            startup_params.push(("options", &options));
        }

        // Send startup message.
        framed.send(frontend::startup(&startup_params)).await?;
        *framed.codec_mut() = Codec::REGULAR;

        // Collect startup responses. Named `server_params` to avoid
        // shadowing the `params: &UserParameters` function argument
        // — these are the `ParameterStatus` values the server reports
        // back, not the GUC settings the client sent in the startup
        // message.
        let mut server_params = BTreeMap::new();
        let mut backend_key = None;

        loop {
            let frame = next_startup_message(&mut framed, upstream_addr)
                .await
                .context("reading startup response")?
                .context("upstream closed during startup")?;
            match frame.tag {
                backend::AUTHENTICATION => {
                    let step = Authentication::read(&frame)?;
                    match step.code {
                        Authentication::OK => {}
                        Authentication::CLEARTEXT_PASSWORD => {
                            let pw = password.context(
                                "upstream requires password auth but no password found in .pgpass",
                            )?;
                            framed.send(frontend::password(pw.as_bytes())).await?;
                        }
                        Authentication::MD5_PASSWORD => {
                            anyhow::bail!(
                                "upstream {upstream_addr} requested MD5 auth — \
                                 use SCRAM-SHA-256 or trust instead"
                            );
                        }
                        Authentication::SASL => {
                            if !step.offers("SCRAM-SHA-256") {
                                anyhow::bail!(
                                    "upstream {upstream_addr} requires unsupported SASL mechanism: {:?}",
                                    step.data
                                );
                            }
                            let pw = password.context(
                                "upstream requires SCRAM auth but no password found in .pgpass",
                            )?;
                            auth::scram::client::authenticate(&mut framed, pw)
                                .await
                                .map_err(|e| anyhow::anyhow!("{e}"))?;
                        }
                        code => anyhow::bail!(
                            "upstream {upstream_addr} requires unsupported auth type {code}"
                        ),
                    }
                }
                backend::PARAMETER_STATUS => note_setting(&mut server_params, &frame)?,
                backend::BACKEND_KEY_DATA => backend_key = Some(frame.detached()),
                backend::READY_FOR_QUERY => break,
                backend::ERROR_RESPONSE => {
                    anyhow::bail!("upstream startup error: {}", Fields::read(&frame).message());
                }
                other => anyhow::bail!(
                    "unexpected message of type {:?} during upstream startup",
                    char::from(other)
                ),
            }
        }

        Ok(ServerConn {
            framed,
            params: Arc::new(server_params),
            backend_key,
            created_at: Instant::now(),
            statements: PreparedStatements::new(max_prepared),
            ran_prepare: false,
            owed: Owed::nothing(),
        })
    }
    .await
    .inspect(|_| {
        o11y::metrics::record_connect(connect_start, upstream_addr, database);
        tracing::Span::current().record("otel.status_code", "OK");
    })
    .inspect_err(|_| {
        o11y::metrics::record_error("connect_failed", upstream_addr);
        let span = tracing::Span::current();
        span.record("otel.status_code", "ERROR");
        span.record("otel.status_description", "connect failed");
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_least_recently_used_statement_leaves_a_full_cache() {
        let mut statements = PreparedStatements::new(2);
        statements.insert("a".into());
        assert_eq!(statements.evict(1), None);
        statements.insert("b".into());
        assert!(statements.touch("a"));

        assert_eq!(statements.evict(1).as_deref(), Some("b"));
        assert_eq!(statements.evict(1), None);
        assert!(!statements.touch("b"));
    }

    #[test]
    fn a_cache_without_a_limit_keeps_every_statement() {
        let mut statements = PreparedStatements::new(0);
        statements.insert("a".into());
        assert_eq!(statements.evict(1), None);
        assert!(statements.touch("a"));
    }
}
