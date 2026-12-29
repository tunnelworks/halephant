//! Transaction-mode proxy: the outer loop cycles between an idle
//! state (no server connection) and an active state (holding a
//! checked-out [`crate::connections::server::ServerConn`] for the
//! duration of a single transaction). On `ReadyForQuery(Idle)` the
//! connection is returned to the pool; on `Terminate` or disconnect
//! the loop exits.

use std::sync::Arc;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::{Instrument, debug, field, info_span, trace, warn};

use crate::clients::{ClientGuard, ClientState};
use crate::config::cluster::pool::ListenMode;
use crate::config::otel::QueryText;
use crate::connections::server::ServerConn;
use crate::errors::ProtocolError;
use crate::listener::ClientNotifications;
use crate::o11y;
use crate::pool::PoolManager;
use crate::proto::backend::{self, Fields, Status};
use crate::proto::frame::{Codec, Frame};
use crate::proto::frontend::{self, Parse};
use crate::proxy::intercept::{
    handle_close_intercept, handle_deallocate_intercept, handle_listen_intercept,
};
use crate::proxy::prepared::{self, ClientPrepared, PreparedGuard};
use crate::sql;

/// Why we returned from the active forwarding state.
enum Release {
    /// Server sent ReadyForQuery(Idle) — transaction complete. The client
    /// remains connected and may start another transaction.
    Idle,
    /// Client sent Terminate or disconnected.
    ClientDone,
}

/// Outer loop: alternate between idle (no server connection) and active
/// (forwarding a transaction).
#[allow(clippy::too_many_arguments)]
pub async fn forward(
    client: &mut Framed<TcpStream, Codec>,
    pools: &Arc<PoolManager>,
    client_guard: &ClientGuard,
    notifications: &mut Option<ClientNotifications>,
    listen_mode: ListenMode,
    database: &str,
    user: &str,
    read_only: bool,
    query_text: QueryText,
) -> anyhow::Result<()> {
    let mut client_prepared = PreparedGuard {
        inner: ClientPrepared::new(),
        pools: Arc::clone(pools),
    };
    forward_loop(
        client,
        pools,
        client_guard,
        notifications,
        listen_mode,
        database,
        user,
        read_only,
        &mut client_prepared.inner,
        query_text,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn forward_loop(
    client: &mut Framed<TcpStream, Codec>,
    pools: &Arc<PoolManager>,
    client_guard: &ClientGuard,
    notifications: &mut Option<ClientNotifications>,
    listen_mode: ListenMode,
    database: &str,
    user: &str,
    read_only: bool,
    client_prepared: &mut ClientPrepared,
    query_text: QueryText,
) -> anyhow::Result<()> {
    loop {
        // Idle — wait for the client to send something (or a notification).
        let (first_msg, first_stmt) = loop {
            tokio::select! {
                msg = client.next() => match msg.transpose()? {
                    Some(msg) if msg.tag == frontend::TERMINATE => {
                        trace!("client sent Terminate (idle)");
                        return Ok(());
                    }
                    // PostgreSQL drops what is left of a copy that failed.
                    Some(msg) if matches!(
                        msg.tag,
                        frontend::FLUSH
                            | frontend::COPY_DATA
                            | frontend::COPY_DONE
                            | frontend::COPY_FAIL
                    ) => {}
                    Some(msg) if msg.tag == frontend::SYNC => {
                        client.send(backend::ready_for_query(Status::Idle)).await?;
                    }
                    Some(msg) => {
                        // Classify the SQL body once — every intercept and
                        // routing decision on this message reads this
                        // single classification.
                        let stmt = classify(&msg)?;
                        // Interceptors act only on simple-protocol Query
                        // statements: a Parse-carried statement is being
                        // prepared, not executed, and a synthetic
                        // simple-query response would desynchronize the
                        // extended-protocol reply stream.
                        let simple_query = msg.tag == frontend::QUERY;

                        // We're in the outer idle loop with no server
                        // connection checked out — by definition the
                        // session has no active transaction, so any
                        // synthetic intercept response advertises
                        // `Idle` to the client.
                        let idle = Status::Idle;

                        // In multiplex mode, intercept LISTEN/UNLISTEN in idle state
                        // (no server connection needed).
                        if simple_query
                            && listen_mode == ListenMode::Multiplex
                            && handle_listen_intercept(&stmt, notifications, client, idle).await?
                        {
                            continue; // stay idle
                        }

                        // Intercept Close for named statements — return synthetic
                        // CloseComplete without needing a server connection.
                        if handle_close_intercept(&msg, client_prepared, client, pools).await? {
                            continue; // stay idle
                        }

                        // Intercept DEALLOCATE queries for the same
                        // reason — halephant renames client Parse names
                        // to canonical hashes, so a raw DEALLOCATE
                        // would not find the statement on the server.
                        if simple_query
                            && handle_deallocate_intercept(&stmt, client_prepared, client, pools, idle).await?
                        {
                            continue; // stay idle
                        }

                        break (msg, stmt);
                    }
                    None => return Ok(()),
                },
                Some(notif) = recv_notification(notifications) => {
                    client.send(notif).await?;
                }
            }
        };

        // Reject read-write overrides on read-only sessions.
        if read_only && first_stmt.is_read_write_override() {
            reject_read_write(client, Status::Idle).await?;
            continue;
        }

        // Determine routing for this transaction. If the first message is
        // BEGIN READ ONLY (or START TRANSACTION READ ONLY), route to a replica
        // even if the session isn't globally read-only.
        let txn_read_only = read_only || is_read_only_begin(&first_stmt);

        let txn_span = info_span!(
            "proxy.transaction",
            db.namespace = database,
            user,
            server.address = field::Empty,
            otel.status_code = field::Empty,
            otel.status_description = field::Empty,
        );

        let release = async {
            let result: anyhow::Result<Release> = async {
                let mut guard = pools
                    .checkout(client_guard, database, user, txn_read_only)
                    .await?;
                client_guard.set_state(ClientState::InTransaction);
                tracing::Span::current().record("server.address", guard.node());

                // In pin mode, check if the first message is LISTEN — pin immediately.
                let mut pinned = false;
                if matches!(first_stmt, sql::Statement::Listen { .. }) {
                    pinned = listen_mode == ListenMode::Pin;
                }
                if pinned {
                    warn!("LISTEN detected, pinning connection to session mode");
                }

                let mut tracker = o11y::spans::StatementTracker::new(query_text);

                tracker.on_client_msg(&first_msg, |name| {
                    resolve_stmt_query(name, client_prepared, pools)
                })?;
                prepared::forward(first_msg, client_prepared, guard.conn(), pools).await?;
                debug!("transaction started");

                // Forward until the transaction completes (ReadyForQuery Idle).
                forward_until_idle(
                    client,
                    guard.conn(),
                    notifications,
                    listen_mode,
                    &mut pinned,
                    client_prepared,
                    pools,
                    txn_read_only,
                    &mut tracker,
                )
                .await
            }
            .await;

            // Back to Idle regardless of result — InTransaction is only
            // set while we're actively holding a backend.
            client_guard.set_state(ClientState::Idle);

            let span = tracing::Span::current();
            match &result {
                Ok(_) => {
                    span.record("otel.status_code", "OK");
                }
                Err(e) => {
                    span.record("otel.status_code", "ERROR");
                    span.record("otel.status_description", e.to_string().as_str());
                }
            }
            result
        }
        .instrument(txn_span)
        .await;

        match release {
            Ok(Release::Idle) => debug!("transaction complete"),
            Ok(Release::ClientDone) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

/// Inner loop: forward bidirectionally until ReadyForQuery(Idle) or the client
/// goes away.
#[allow(clippy::too_many_arguments)]
async fn forward_until_idle(
    client: &mut Framed<TcpStream, Codec>,
    server: &mut ServerConn,
    notifications: &mut Option<ClientNotifications>,
    listen_mode: ListenMode,
    pinned: &mut bool,
    client_prepared: &mut ClientPrepared,
    pools: &Arc<PoolManager>,
    txn_read_only: bool,
    tracker: &mut o11y::spans::StatementTracker,
) -> anyhow::Result<Release> {
    let params_at_start = Arc::clone(&server.params);

    loop {
        tokio::select! {
            msg = client.next(), if server.owed.gate_open() => match msg.transpose()? {
                Some(msg) if msg.tag == frontend::TERMINATE => {
                    trace!("client sent Terminate (in transaction)");
                    return Ok(Release::ClientDone);
                }
                Some(msg) => {
                    // Classify the SQL body once — every intercept, routing,
                    // pinning, and tracking decision on this message reads
                    // this single classification.
                    let stmt = classify(&msg)?;
                    // Interceptors act only on simple-protocol Query
                    // statements: a Parse-carried statement is being
                    // prepared, not executed, so it must reach the backend
                    // verbatim.
                    let simple_query = msg.tag == frontend::QUERY;

                    // Ahead of a reply that the server owes, a made-up one would be out of order.
                    if simple_query && server.owed.between_cycles() {
                        let status = server.owed.status();

                        // Multiplex: intercept LISTEN/UNLISTEN even mid-transaction.
                        if listen_mode == ListenMode::Multiplex
                            && handle_listen_intercept(&stmt, notifications, client, status).await?
                        {
                            continue;
                        }

                        // Reject read-write overrides on read-only transactions.
                        if txn_read_only && stmt.is_read_write_override() {
                            reject_read_write(client, status).await?;
                            continue;
                        }

                        // Intercept DEALLOCATE queries.
                        if handle_deallocate_intercept(&stmt, client_prepared, client, pools, status)
                            .await?
                        {
                            continue;
                        }
                    }

                    // Pin mode: detect LISTEN/UNLISTEN for pinning.
                    if listen_mode == ListenMode::Pin {
                        match &stmt {
                            sql::Statement::Listen { .. } if !*pinned => {
                                warn!("LISTEN detected, pinning connection to session mode");
                                *pinned = true;
                            }
                            sql::Statement::Unlisten {
                                target: sql::UnlistenTarget::Star,
                            } if *pinned => {
                                debug!("UNLISTEN * detected, unpinning connection");
                                *pinned = false;
                            }
                            _ => {}
                        }
                    }

                    // Record statement span before rewriting.
                    tracker.on_client_msg(&msg, |name| resolve_stmt_query(name, client_prepared, pools))?;

                    prepared::forward(msg, client_prepared, server, pools).await?;
                }
                None => return Ok(Release::ClientDone),
            },
            msg = server.next() => match msg? {
                Some(msg) if msg.tag == backend::READY_FOR_QUERY => {
                    tracker.drain();
                    let idle = server.owed.between_cycles() && server.owed.status() == Status::Idle;
                    let ends = idle && !*pinned;
                    if ends {
                        // The reset takes back what the client set, and its reports stay inside.
                        for (name, report) in params_at_start.iter() {
                            if server.params.get(name) != Some(report) {
                                client.feed(report.clone()).await?;
                            }
                        }
                    }
                    client.send(msg).await?;
                    if ends {
                        return Ok(Release::Idle);
                    }
                }
                Some(msg)
                    if matches!(msg.tag, backend::COMMAND_COMPLETE | backend::EMPTY_QUERY_RESPONSE) =>
                {
                    tracker.on_command_complete();
                    client.send(msg).await?;
                }
                Some(msg) if msg.tag == backend::ERROR_RESPONSE => {
                    tracker.on_error(&Fields::read(&msg).message());
                    client.send(msg).await?;
                }
                Some(msg) => {
                    trace!(?msg, "server -> client");
                    client.send(msg).await?;
                }
                None => {
                    tracker.drain();
                    // Send a synthesized FATAL ErrorResponse so the
                    // client knows the transaction was lost, rather
                    // than just seeing EOF.
                    crate::messages::error::send_fatal(
                        client,
                        "08006",
                        "upstream server closed unexpectedly",
                    )
                    .await;
                    anyhow::bail!("upstream server closed unexpectedly");
                }
            },
            Some(notif) = recv_notification(notifications) => {
                client.send(notif).await?;
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Receive a notification from the client's subscription, or pend forever if
/// multiplexing is not active for this client.
async fn recv_notification(notifs: &mut Option<ClientNotifications>) -> Option<Frame> {
    match notifs {
        Some(n) => n.recv().await,
        None => std::future::pending().await,
    }
}

/// Look up the query text for a named prepared statement via the client's
/// name mapping and the global statement store. Used as the fallback for
/// cross-transaction statement reuse.
fn resolve_stmt_query(
    client_name: &[u8],
    client_prepared: &ClientPrepared,
    pools: &PoolManager,
) -> Option<Bytes> {
    let canon = client_prepared.resolve(client_name)?;
    let store = pools.stmt_store.lock();
    Some(Parse::read(store.get(canon)?).ok()?.query)
}

/// Parse the SQL body of a client message, if any.
fn classify(msg: &Frame) -> Result<sql::Statement, ProtocolError> {
    let text = match msg.tag {
        frontend::QUERY => frontend::text(msg)?,
        frontend::PARSE => Parse::read(msg)?.query,
        _ => return Ok(sql::Statement::Other),
    };
    Ok(sql::parse(&String::from_utf8_lossy(&text)))
}

/// Check if a statement is a `BEGIN READ ONLY` (or `START TRANSACTION READ ONLY`).
fn is_read_only_begin(stmt: &sql::Statement) -> bool {
    matches!(
        stmt,
        sql::Statement::Begin {
            options: sql::TransactionOptions {
                read_only: Some(true),
            },
        }
    )
}

/// Send an error to the client rejecting a read-write override on a
/// replica-routed connection. Thin wrapper around
/// [`crate::messages::error::send_error`] that hardcodes the
/// SQLSTATE and message for this specific rejection.
async fn reject_read_write(
    client: &mut Framed<TcpStream, Codec>,
    status: Status,
) -> anyhow::Result<()> {
    crate::messages::error::send_error(
        client,
        "25006",
        "cannot switch to read-write mode: connection is routed to a read replica",
        status,
    )
    .await
}
