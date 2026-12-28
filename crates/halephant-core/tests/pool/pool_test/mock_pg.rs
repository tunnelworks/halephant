//! Minimal mock PostgreSQL server for integration tests.
//!
//! Speaks enough of the wire protocol to test halephant's proxy behavior:
//! startup handshake (trust auth), simple query responses, and extended query
//! protocol. Configurable to return canned responses or simulate failures.
//!
//! The text of a query steers its reply: `SELECT 'x'` returns the row `x`, and
//! the replies to a text with `held` in it wait for the next other text.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_util::codec::Framed;

use halephant_core::auth::scram::ScramVerifier;
use halephant_core::proto::backend::{
    self, Authentication, BACKEND_KEY_DATA, BIND_COMPLETE, DATA_ROW, PARAMETER_STATUS,
    ROW_DESCRIPTION, Status, authentication, command_complete, ready_for_query,
};
use halephant_core::proto::frame::{Codec, Frame};
use halephant_core::proto::frontend::{self, Parse, Startup};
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
    BeforeReady(Frame),
    /// Send the message together with the `ReadyForQuery` that ends startup, right behind it.
    AfterReady(Frame),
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
        Self::start_with_role(behavior, false).await
    }

    /// Start a mock that advertises itself as a replica (for topology discovery).
    pub(crate) async fn start_replica(behavior: MockBehavior) -> Self {
        Self::start_with_role(behavior, true).await
    }

    async fn start_with_role(behavior: MockBehavior, is_replica: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(Notify::new());
        let shutdown_rx = Arc::clone(&shutdown);
        let connection_count = Arc::new(AtomicU32::new(0));
        let count = Arc::clone(&connection_count);
        let received_queries: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let received_parses: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let received_startup_users: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let queries_for_task = Arc::clone(&received_queries);
        let parses_for_task = Arc::clone(&received_parses);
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
                        let users = Arc::clone(&users_for_task);
                        tokio::spawn(async move {
                            if let Err(e) = handle_connection(stream, process_id, behavior, is_replica, queries, parses, users).await {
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

async fn handle_connection(
    stream: TcpStream,
    process_id: u32,
    behavior: MockBehavior,
    is_replica: bool,
    received_queries: Arc<Mutex<Vec<String>>>,
    received_parses: Arc<Mutex<Vec<String>>>,
    received_startup_users: Arc<Mutex<Vec<String>>>,
) -> anyhow::Result<()> {
    let mut conn = Framed::new(stream, Codec::STARTUP);

    let Some(packet) = conn.next().await.transpose()? else {
        return Ok(());
    };
    for (name, value) in Startup::read(&packet)?.parameters {
        if name == "user" {
            received_startup_users.lock().push(text(&value));
        }
    }
    *conn.codec_mut() = Codec::REGULAR;

    // Authenticate.
    match &behavior {
        MockBehavior::ScramAuth(verifier) => {
            scram_server_auth(&mut conn, verifier.clone()).await?;
        }
        MockBehavior::ErrorOnStartup { code, message } => {
            conn.send(backend::error("FATAL", code, message)).await?;
            return Ok(());
        }
        _ => {
            conn.feed(authentication(Authentication::OK, b"")).await?;
        }
    }

    for parameter in [&b"server_version\x0017.0\0"[..], b"server_encoding\0UTF8\0"] {
        conn.feed(Frame::new(PARAMETER_STATUS, &[parameter]))
            .await?;
    }
    conn.feed(Frame::new(
        BACKEND_KEY_DATA,
        &[&process_id.to_be_bytes(), &[0, 0, 0, 1]],
    ))
    .await?;
    if let MockBehavior::BeforeReady(msg) = &behavior {
        conn.feed(msg.clone()).await?;
    }
    conn.feed(ready_for_query(Status::Idle)).await?;
    if let MockBehavior::AfterReady(msg) = &behavior {
        conn.feed(msg.clone()).await?;
    }
    conn.flush().await?;

    if matches!(behavior, MockBehavior::CloseAfterStartup) {
        return Ok(());
    }

    // Main loop: respond to messages.
    let mut held = false;

    loop {
        let Some(msg) = conn.next().await.transpose()? else {
            return Ok(());
        };

        match msg.tag {
            frontend::TERMINATE => return Ok(()),

            frontend::QUERY => {
                let q = text(&frontend::text(&msg)?);
                // Record before early-returning so the `CloseOnQuery`
                // behavior is still observable in `received_queries`.
                received_queries.lock().push(q.clone());
                held = q.contains("held");

                if matches!(behavior, MockBehavior::CloseOnQuery) {
                    return Ok(());
                }

                let q_upper = q.to_ascii_uppercase();
                let reset = q_upper.starts_with("CLOSE ALL");
                if reset && matches!(behavior, MockBehavior::SilentReset) {
                    continue;
                }

                // Handle multi-statement reset queries (CLOSE ALL; UNLISTEN *; etc.)
                let stmts: Vec<&str> = q.split(';').filter(|s| !s.trim().is_empty()).collect();
                for stmt in &stmts {
                    let trimmed = stmt.trim().to_ascii_uppercase();
                    if trimmed.starts_with("SELECT") {
                        conn.feed(no_columns()).await?;
                        if trimmed.contains("PG_IS_IN_RECOVERY") {
                            conn.feed(if is_replica {
                                row(&[Some("t"), None])
                            } else {
                                row(&[Some("f"), Some("000000010000000000000001")])
                            })
                            .await?;
                        } else if let Some(literal) = stmt.split('\'').nth(1)
                            && !(reset && matches!(behavior, MockBehavior::ResetWithoutValue))
                        {
                            conn.feed(row(&[Some(literal)])).await?;
                        }
                        conn.feed(command_complete("SELECT 1")).await?;
                    } else {
                        let tag = trimmed.split_whitespace().next().unwrap_or("OK");
                        conn.feed(command_complete(tag)).await?;
                    }
                }
                conn.feed(ready_for_query(Status::Idle)).await?;
            }

            frontend::PARSE => {
                let parse = Parse::read(&msg)?;
                received_parses.lock().push(text(&parse.name));
                conn.feed(backend::parse_complete()).await?;
            }
            frontend::BIND => {
                conn.feed(Frame::new(BIND_COMPLETE, &[])).await?;
            }
            frontend::DESCRIBE => {
                conn.feed(no_columns()).await?;
            }
            frontend::EXECUTE => {
                conn.feed(command_complete("SELECT 0")).await?;
            }
            frontend::SYNC => {
                conn.feed(ready_for_query(Status::Idle)).await?;
            }
            frontend::CLOSE => {
                conn.feed(backend::close_complete()).await?;
            }
            _ => {}
        }

        if !held {
            SinkExt::flush(&mut conn).await?;
        }
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The description of a result without columns.
fn no_columns() -> Frame {
    Frame::new(ROW_DESCRIPTION, &[&[0; 2]])
}

fn row(values: &[Option<&str>]) -> Frame {
    let mut body = (values.len() as u16).to_be_bytes().to_vec();
    for value in values {
        let length = value.map_or(-1, |value| value.len() as i32);
        body.extend(length.to_be_bytes());
        body.extend(value.unwrap_or_default().as_bytes());
    }
    Frame::new(DATA_ROW, &[&body])
}

/// Perform server-side SCRAM-SHA-256 authentication on a mock connection.
async fn scram_server_auth(
    conn: &mut Framed<TcpStream, Codec>,
    verifier: ScramVerifier,
) -> anyhow::Result<()> {
    use halephant_core::auth::scram::server::parse_sasl_initial_response;

    // Send AuthenticationSASL.
    conn.send(authentication(Authentication::SASL, b"SCRAM-SHA-256\0\0"))
        .await?;

    // Read SASLInitialResponse (sent as PasswordMessage).
    let initial = conn.next().await.unwrap()?.body;
    let (_mechanism, client_first) = parse_sasl_initial_response(&initial)?;

    // Process client-first, send server-first.
    let mut server = ServerSession::new(verifier);
    let server_first = server
        .handle_client_first(client_first)
        .map_err(|e| anyhow::anyhow!("scram: {e}"))?;
    conn.send(authentication(Authentication::SASL_CONTINUE, &server_first))
        .await?;

    // Read SASLResponse (client-final).
    let client_final = conn.next().await.unwrap()?.body;

    // Verify and send server-final.
    let server_final = server
        .handle_client_final(&client_final)
        .map_err(|e| anyhow::anyhow!("scram: {e}"))?;
    conn.feed(authentication(Authentication::SASL_FINAL, &server_final))
        .await?;
    conn.send(authentication(Authentication::OK, b"")).await?;

    Ok(())
}
