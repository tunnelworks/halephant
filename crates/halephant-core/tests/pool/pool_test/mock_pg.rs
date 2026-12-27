//! Minimal mock PostgreSQL server for integration tests.
//!
//! Speaks enough of the wire protocol to test halephant's proxy behavior:
//! startup handshake (trust auth), simple query responses, and extended query
//! protocol. Configurable to return canned responses or simulate failures.
//!
//! The text of a query steers its reply: `SELECT 'x'` returns the row `x`,
//! `SET client_encoding = 'x'` reports the value `x`, and the replies to a text
//! with `held` in it wait for the next other text.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_util::codec::Framed;

use halephant_core::auth::scram::ScramVerifier;
use halephant_core::proto::backend::{BackendMessage, NoticeFields};
use halephant_core::proto::codec::FrontendCodec;
use halephant_core::proto::frontend::{FrontendMessage, TargetKind};
use halephant_core::proto::types::TransactionStatus;
use tinyscram::ServerSession;

/// A mock PostgreSQL server that accepts connections and responds to queries.
pub(crate) struct MockPg {
    addr: SocketAddr,
    shutdown: Arc<Notify>,
    handle: tokio::task::JoinHandle<()>,
    connection_count: Arc<AtomicU32>,
    /// Simple-query protocol strings the mock has received.
    received_queries: Arc<Mutex<Vec<String>>>,
    /// Statement names from Parse messages the mock has received.
    received_parses: Arc<Mutex<Vec<String>>>,
    /// Statement names from Close messages the mock has received.
    received_closes: Arc<Mutex<Vec<String>>>,
    /// The `user` startup parameter of every connection, in accept order.
    received_startup_users: Arc<Mutex<Vec<String>>>,
}

/// Controls how the mock responds to queries.
#[derive(Clone)]
pub(crate) enum MockBehavior {
    /// Respond to all queries with CommandComplete + ReadyForQuery.
    Ok,
    /// Require SCRAM-SHA-256 authentication with the given verifier.
    ScramAuth(ScramVerifier),
    /// Close the connection after the startup handshake (simulates server crash).
    CloseAfterStartup,
    /// Close the connection mid-query (after receiving Query but before responding).
    CloseOnQuery,
    /// Refuse the startup message with a FATAL ErrorResponse, like
    /// PostgreSQL during shutdown (`57P03 the database system is
    /// shutting down`) or recovery.
    ErrorOnStartup { code: String, message: String },
    /// Send the message right before the `ReadyForQuery` that ends startup.
    BeforeReady(BackendMessage),
    /// Send the message together with the `ReadyForQuery` that ends startup, right behind it.
    AfterReady(BackendMessage),
    /// Answer the reset between two clients without its row.
    ResetWithoutValue,
    /// Never answer the reset between two clients.
    SilentReset,
}

/// Build a SCRAM verifier from a plaintext password for testing.
pub(crate) fn test_verifier(password: &str) -> ScramVerifier {
    use hmac::Mac;
    use sha2::{Digest, Sha256};

    let salt = b"testsalt";
    let iterations = 4096;

    let mut salted_password = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut salted_password);

    let client_key = {
        let mut mac = hmac::Hmac::<Sha256>::new_from_slice(&salted_password)
            .expect("HMAC accepts any key size");
        mac.update(b"Client Key");
        let result: [u8; 32] = mac.finalize().into_bytes().into();
        result
    };
    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let server_key = {
        let mut mac = hmac::Hmac::<Sha256>::new_from_slice(&salted_password)
            .expect("HMAC accepts any key size");
        mac.update(b"Server Key");
        let result: [u8; 32] = mac.finalize().into_bytes().into();
        result
    };

    ScramVerifier {
        iterations,
        salt: salt.to_vec(),
        stored_key,
        server_key,
    }
}

impl MockPg {
    /// Start a mock PostgreSQL server on a random port.
    pub(crate) async fn start(behavior: MockBehavior) -> Self {
        Self::start_with_opts(behavior, false, Duration::ZERO).await
    }

    /// Start a mock that advertises itself as a replica (for topology discovery).
    pub(crate) async fn start_replica(behavior: MockBehavior) -> Self {
        Self::start_with_opts(behavior, true, Duration::ZERO).await
    }

    /// Start a mock that sleeps `delay` before answering each message in the
    /// main loop. A slow backend lets a pipelining client's buffered
    /// follow-on messages be read by the proxy before any reply arrives,
    /// which deterministically exposes read-ahead-across-`Sync` bugs.
    pub(crate) async fn start_slow(behavior: MockBehavior, delay: Duration) -> Self {
        Self::start_with_opts(behavior, false, delay).await
    }

    async fn start_with_opts(
        behavior: MockBehavior,
        is_replica: bool,
        response_delay: Duration,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(Notify::new());
        let shutdown_rx = Arc::clone(&shutdown);
        let connection_count = Arc::new(AtomicU32::new(0));
        let count = Arc::clone(&connection_count);
        let received_queries: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let received_parses: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let received_closes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let received_startup_users: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let queries_for_task = Arc::clone(&received_queries);
        let parses_for_task = Arc::clone(&received_parses);
        let closes_for_task = Arc::clone(&received_closes);
        let users_for_task = Arc::clone(&received_startup_users);

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let (stream, _) = result.unwrap();
                        stream.set_nodelay(true).unwrap();
                        let process_id = count.fetch_add(1, Ordering::Relaxed) + 1;
                        let behavior = behavior.clone();
                        let queries = Arc::clone(&queries_for_task);
                        let parses = Arc::clone(&parses_for_task);
                        let closes = Arc::clone(&closes_for_task);
                        let users = Arc::clone(&users_for_task);
                        tokio::spawn(async move {
                            if let Err(e) = handle_connection(stream, process_id, behavior, is_replica, response_delay, queries, parses, closes, users).await {
                                let _ = e;
                            }
                        });
                    }
                    () = shutdown_rx.notified() => break,
                }
            }
        });

        MockPg {
            addr,
            shutdown,
            handle,
            connection_count,
            received_queries,
            received_parses,
            received_closes,
            received_startup_users,
        }
    }

    pub(crate) fn addr(&self) -> String {
        self.addr.to_string()
    }

    pub(crate) fn connections(&self) -> u32 {
        self.connection_count.load(Ordering::Relaxed)
    }

    /// Snapshot of simple-query protocol strings the mock has
    /// received across all connections since it started. Ordered by
    /// receipt time (within a single connection; concurrent
    /// connections may interleave).
    #[allow(dead_code)]
    pub(crate) fn received_queries(&self) -> Vec<String> {
        self.received_queries.lock().clone()
    }

    #[allow(dead_code)]
    pub(crate) fn received_parses(&self) -> Vec<String> {
        self.received_parses.lock().clone()
    }

    #[allow(dead_code)]
    pub(crate) fn received_closes(&self) -> Vec<String> {
        self.received_closes.lock().clone()
    }

    /// Snapshot of the `user` startup parameter of every accepted
    /// connection, in accept order. Lets tests assert which upstream
    /// role halephant authenticated as.
    #[allow(dead_code)]
    pub(crate) fn received_startup_users(&self) -> Vec<String> {
        self.received_startup_users.lock().clone()
    }

    pub(crate) async fn stop(self) {
        self.shutdown.notify_one();
        let _ = self.handle.await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    stream: TcpStream,
    process_id: u32,
    behavior: MockBehavior,
    is_replica: bool,
    response_delay: Duration,
    received_queries: Arc<Mutex<Vec<String>>>,
    received_parses: Arc<Mutex<Vec<String>>>,
    received_closes: Arc<Mutex<Vec<String>>>,
    received_startup_users: Arc<Mutex<Vec<String>>>,
) -> anyhow::Result<()> {
    let mut conn = Framed::new(stream, FrontendCodec::new());

    // Read startup message (may be preceded by SSLRequest).
    loop {
        match conn.next().await.transpose()? {
            Some(FrontendMessage::SslRequest) => {
                // Respond 'N' (no SSL).
                use tokio::io::AsyncWriteExt;
                conn.get_mut().write_all(b"N").await?;
            }
            Some(FrontendMessage::Startup(startup)) => {
                if let Some((_, user)) = startup.parameters.iter().find(|(k, _)| k == "user") {
                    received_startup_users.lock().push(user.clone());
                }
                break;
            }
            _ => return Ok(()),
        }
    }

    // Authenticate.
    match &behavior {
        MockBehavior::ScramAuth(verifier) => {
            scram_server_auth(&mut conn, verifier.clone()).await?;
        }
        MockBehavior::ErrorOnStartup { code, message } => {
            conn.send(BackendMessage::ErrorResponse(fatal_error(code, message)))
                .await?;
            return Ok(());
        }
        _ => {
            conn.feed(BackendMessage::AuthenticationOk).await?;
        }
    }

    conn.feed(BackendMessage::ParameterStatus {
        name: "server_version".into(),
        value: "17.0".into(),
    })
    .await?;
    conn.feed(BackendMessage::ParameterStatus {
        name: "server_encoding".into(),
        value: "UTF8".into(),
    })
    .await?;
    conn.feed(client_encoding("UTF8")).await?;
    conn.feed(BackendMessage::BackendKeyData {
        process_id: process_id as i32,
        secret_key: 1,
    })
    .await?;
    if let MockBehavior::BeforeReady(msg) = &behavior {
        conn.feed(msg.clone()).await?;
    }
    conn.feed(BackendMessage::ReadyForQuery(TransactionStatus::Idle))
        .await?;
    if let MockBehavior::AfterReady(msg) = &behavior {
        conn.feed(msg.clone()).await?;
    }
    conn.flush().await?;

    if matches!(behavior, MockBehavior::CloseAfterStartup) {
        return Ok(());
    }

    // Main loop: respond to messages.
    let mut in_transaction = false;
    // Statement names currently prepared on this backend connection,
    // mirroring real PostgreSQL: a non-empty name can only be prepared
    // once until closed or deallocated.
    let mut prepared_names: HashSet<String> = HashSet::new();
    let mut held = false;

    loop {
        let Some(msg) = conn.next().await.transpose()? else {
            return Ok(());
        };

        // Optional slow backend: lets a pipelining client's buffered
        // follow-on messages reach the proxy before any reply does.
        if !response_delay.is_zero() {
            tokio::time::sleep(response_delay).await;
        }

        match &msg {
            FrontendMessage::Query(text) => held = text.contains("held"),
            FrontendMessage::Parse(parse) => held = parse.query.contains("held"),
            _ => {}
        }

        match msg {
            FrontendMessage::Terminate => return Ok(()),

            FrontendMessage::Query(q) => {
                // Record before early-returning so the `CloseOnQuery`
                // behavior is still observable in `received_queries`.
                received_queries.lock().push(q.clone());

                if matches!(behavior, MockBehavior::CloseOnQuery) {
                    return Ok(());
                }

                let q_upper = q.to_ascii_uppercase();
                let reset = q_upper.starts_with("CLOSE ALL");
                if reset && matches!(behavior, MockBehavior::SilentReset) {
                    continue;
                }

                // Handle transaction control.
                if q_upper.starts_with("BEGIN") || q_upper.starts_with("START") {
                    in_transaction = true;
                    conn.feed(BackendMessage::CommandComplete("BEGIN".into()))
                        .await?;
                    conn.feed(BackendMessage::ReadyForQuery(
                        TransactionStatus::InTransaction,
                    ))
                    .await?;
                } else if q_upper.starts_with("COMMIT") || q_upper.starts_with("END") {
                    in_transaction = false;
                    conn.feed(BackendMessage::CommandComplete("COMMIT".into()))
                        .await?;
                    conn.feed(BackendMessage::ReadyForQuery(TransactionStatus::Idle))
                        .await?;
                } else if q_upper.starts_with("ROLLBACK") || q_upper.starts_with("ABORT") {
                    in_transaction = false;
                    conn.feed(BackendMessage::CommandComplete("ROLLBACK".into()))
                        .await?;
                    conn.feed(BackendMessage::ReadyForQuery(TransactionStatus::Idle))
                        .await?;
                } else {
                    // Handle multi-statement reset queries (CLOSE ALL; UNLISTEN *; etc.)
                    let stmts: Vec<&str> = q.split(';').filter(|s| !s.trim().is_empty()).collect();
                    for stmt in &stmts {
                        let trimmed = stmt.trim().to_ascii_uppercase();
                        if trimmed.starts_with("SELECT") {
                            conn.feed(BackendMessage::RowDescription(vec![])).await?;
                            if trimmed.contains("PG_IS_IN_RECOVERY") {
                                let row = if is_replica {
                                    vec![Some(b"t".to_vec()), None]
                                } else {
                                    let wal_file = b"000000010000000000000001".to_vec();
                                    vec![Some(b"f".to_vec()), Some(wal_file)]
                                };
                                conn.feed(BackendMessage::DataRow(row)).await?;
                            } else if let Some(literal) = stmt.split('\'').nth(1)
                                && !(reset && matches!(behavior, MockBehavior::ResetWithoutValue))
                            {
                                conn.feed(BackendMessage::DataRow(vec![Some(literal.into())]))
                                    .await?;
                            }
                            conn.feed(BackendMessage::CommandComplete("SELECT 1".into()))
                                .await?;
                        } else {
                            if trimmed == "DEALLOCATE ALL" {
                                prepared_names.clear();
                            }
                            let tag = trimmed.split_whitespace().next().unwrap_or("OK").to_owned();
                            conn.feed(BackendMessage::CommandComplete(tag)).await?;
                            if matches!(trimmed.as_str(), "RESET ALL" | "RESET CLIENT_ENCODING") {
                                conn.feed(client_encoding("UTF8")).await?;
                            } else if trimmed.starts_with("SET CLIENT_ENCODING")
                                && let Some(value) = stmt.split('\'').nth(1)
                            {
                                conn.feed(client_encoding(value)).await?;
                            }
                        }
                    }
                    let status = if in_transaction {
                        TransactionStatus::InTransaction
                    } else {
                        TransactionStatus::Idle
                    };
                    conn.feed(BackendMessage::ReadyForQuery(status)).await?;
                }
            }

            FrontendMessage::Parse(ref parse) => {
                received_parses.lock().push(parse.name.clone());
                // A query containing "INVALID" fails at Parse time, like a
                // syntax/type error, and is NOT recorded as prepared.
                if parse.query.to_ascii_uppercase().contains("INVALID") {
                    conn.feed(BackendMessage::ErrorResponse(parse_failed(&parse.query)))
                        .await?;
                } else if !parse.name.is_empty() && !prepared_names.insert(parse.name.clone()) {
                    // A non-empty name already prepared on this connection
                    // draws 42P05, exactly as PostgreSQL does. This is what
                    // makes session-mode backend reuse (Issue 2) observable.
                    conn.feed(BackendMessage::ErrorResponse(duplicate_prepared(
                        &parse.name,
                    )))
                    .await?;
                } else {
                    conn.feed(BackendMessage::ParseComplete).await?;
                }
            }
            FrontendMessage::Bind(_) => {
                conn.feed(BackendMessage::BindComplete).await?;
            }
            FrontendMessage::Describe(_) => {
                conn.feed(BackendMessage::RowDescription(vec![])).await?;
            }
            FrontendMessage::Execute(_) => {
                conn.feed(BackendMessage::CommandComplete("SELECT 0".into()))
                    .await?;
            }
            FrontendMessage::Sync => {
                let status = if in_transaction {
                    TransactionStatus::InTransaction
                } else {
                    TransactionStatus::Idle
                };
                conn.feed(BackendMessage::ReadyForQuery(status)).await?;
            }
            FrontendMessage::Close(ref close) => {
                received_closes.lock().push(close.name.clone());
                // Closing a prepared statement frees its name for reuse.
                // Portal closes don't touch the statement namespace.
                if close.kind == TargetKind::Statement {
                    prepared_names.remove(&close.name);
                }
                conn.feed(BackendMessage::CloseComplete).await?;
            }
            _ => {}
        }

        if !held {
            SinkExt::<BackendMessage>::flush(&mut conn).await?;
        }
    }
}

fn client_encoding(value: &str) -> BackendMessage {
    BackendMessage::ParameterStatus {
        name: "client_encoding".into(),
        value: value.into(),
    }
}

/// Build a `42P05 duplicate_prepared_statement` error matching what
/// PostgreSQL returns when a statement name is already prepared.
fn duplicate_prepared(name: &str) -> NoticeFields {
    NoticeFields {
        fields: vec![
            (b'S', "ERROR".to_owned()),
            (b'C', "42P05".to_owned()),
            (
                b'M',
                format!("prepared statement \"{name}\" already exists"),
            ),
        ],
    }
}

/// Build a FATAL ErrorResponse like PostgreSQL sends when it refuses a
/// startup attempt outright (for example `57P03` during shutdown).
fn fatal_error(code: &str, message: &str) -> NoticeFields {
    NoticeFields {
        fields: vec![
            (b'S', "FATAL".to_owned()),
            (b'C', code.to_owned()),
            (b'M', message.to_owned()),
        ],
    }
}

/// Build a `42601 syntax_error` for a `Parse` that fails on the backend.
fn parse_failed(query: &str) -> NoticeFields {
    NoticeFields {
        fields: vec![
            (b'S', "ERROR".to_owned()),
            (b'C', "42601".to_owned()),
            (b'M', format!("syntax error in query: {query}")),
        ],
    }
}

/// Perform server-side SCRAM-SHA-256 authentication on a mock connection.
async fn scram_server_auth(
    conn: &mut Framed<TcpStream, FrontendCodec>,
    verifier: ScramVerifier,
) -> anyhow::Result<()> {
    use halephant_core::auth::scram::server::parse_sasl_initial_response;

    // Send AuthenticationSASL.
    conn.send(BackendMessage::AuthenticationSasl {
        mechanisms: vec!["SCRAM-SHA-256".into()],
    })
    .await?;

    // Read SASLInitialResponse (sent as PasswordMessage).
    let initial = match conn.next().await.transpose()? {
        Some(FrontendMessage::PasswordMessage(data)) => data,
        other => anyhow::bail!("expected SASLInitialResponse, got {other:?}"),
    };
    let (_mechanism, client_first) = parse_sasl_initial_response(&initial)?;

    // Process client-first, send server-first.
    let mut server = ServerSession::new(verifier);
    let server_first = server
        .handle_client_first(client_first)
        .map_err(|e| anyhow::anyhow!("scram: {e}"))?;
    conn.send(BackendMessage::AuthenticationSaslContinue { data: server_first })
        .await?;

    // Read SASLResponse (client-final).
    let client_final = match conn.next().await.transpose()? {
        Some(FrontendMessage::PasswordMessage(data)) => data,
        other => anyhow::bail!("expected SASLResponse, got {other:?}"),
    };

    // Verify and send server-final.
    let server_final = server
        .handle_client_final(&client_final)
        .map_err(|e| anyhow::anyhow!("scram: {e}"))?;
    conn.feed(BackendMessage::AuthenticationSaslFinal { data: server_final })
        .await?;
    conn.send(BackendMessage::AuthenticationOk).await?;

    Ok(())
}
