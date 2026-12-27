//! Transaction-mode proxy: the outer loop cycles between an idle
//! state (no server connection) and an active state (holding a
//! checked-out [`crate::connections::server::ServerConn`] for the
//! duration of a single transaction). On `ReadyForQuery(Idle)` the
//! connection is returned to the pool; on `Terminate` or disconnect
//! the loop exits.

use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::{Instrument, debug, field, info_span, trace, warn};

use crate::clients::{ClientGuard, ClientState};
use crate::config::cluster::pool::ListenMode;
use crate::config::otel::QueryText;
use crate::connections::server::{Reply, ServerConn};
use crate::listener::ClientNotifications;
use crate::o11y;
use crate::pool::PoolManager;
use crate::proto;
use crate::proxy::intercept::{
    handle_close_intercept, handle_deallocate_intercept, handle_listen_intercept,
};
use crate::proxy::prepared::{ClientPrepared, PreparedGuard, rewrite_outbound};
use crate::sql;

/// Forgets the prepared statements of the backend that a `DISCARD ALL` ends.
fn track_discard_all(stmt: &sql::Statement, server: &mut ServerConn) {
    if let sql::Statement::Discard {
        target: sql::DiscardTarget::All,
    } = stmt
    {
        server.statements.discard_all();
    }
}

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
    client: &mut Framed<TcpStream, proto::codec::FrontendCodec>,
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
    client: &mut Framed<TcpStream, proto::codec::FrontendCodec>,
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
                    Some(proto::frontend::FrontendMessage::Terminate) => {
                        trace!("client sent Terminate (idle)");
                        return Ok(());
                    }
                    Some(msg) => {
                        // Classify the SQL body once — every intercept and
                        // routing decision on this message reads this
                        // single classification.
                        let stmt = classify(&msg);
                        // Interceptors act only on simple-protocol Query
                        // statements: a Parse-carried statement is being
                        // prepared, not executed, and a synthetic
                        // simple-query response would desynchronize the
                        // extended-protocol reply stream.
                        let simple_query =
                            matches!(msg, proto::frontend::FrontendMessage::Query(_));

                        // We're in the outer idle loop with no server
                        // connection checked out — by definition the
                        // session has no active transaction, so any
                        // synthetic intercept response advertises
                        // `Idle` to the client.
                        let idle = proto::types::TransactionStatus::Idle;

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
            reject_read_write(client, proto::types::TransactionStatus::Idle).await?;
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

                // Track DISCARD ALL and rewrite/send the first message.
                // A first message that is itself a `Sync` ends its
                // (empty) batch immediately, so the inner loop must wait
                // for that `Sync`'s `ReadyForQuery` before reading any
                // pipelined follow-on messages (which belong to the next
                // transaction and need a fresh checkout).
                tracker.on_client_msg(&first_msg, |name| {
                    resolve_stmt_query(name, client_prepared, pools)
                });
                // Only a simple-protocol Query executes immediately.
                if matches!(first_msg, proto::frontend::FrontendMessage::Query(_)) {
                    track_discard_all(&first_stmt, guard.conn());
                }
                // Derive the batch boundary from what actually reaches the
                // backend, not the raw message: if `rewrite_outbound`
                // suppresses the `Sync` (returns `None`), no `ReadyForQuery`
                // is owed and the gate must stay open. Mirrors the inner-loop
                // check below and eliminates the coupling to the raw message.
                let mut first_ends_batch = false;
                if let Some(first_msg) =
                    rewrite_outbound(first_msg, client_prepared, guard.conn(), pools, client)
                        .await?
                {
                    first_ends_batch = matches!(first_msg, proto::frontend::FrontendMessage::Sync);
                    guard.conn().send(first_msg).await?;
                }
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
                    first_ends_batch,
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
    client: &mut Framed<TcpStream, proto::codec::FrontendCodec>,
    server: &mut ServerConn,
    notifications: &mut Option<ClientNotifications>,
    listen_mode: ListenMode,
    pinned: &mut bool,
    client_prepared: &mut ClientPrepared,
    pools: &Arc<PoolManager>,
    txn_read_only: bool,
    tracker: &mut o11y::spans::StatementTracker,
    awaiting_ready: bool,
) -> anyhow::Result<Release> {
    // While `awaiting_ready` is set, a `Sync` has been forwarded and the
    // backend owes a `ReadyForQuery`; we must NOT read further client
    // messages, because a client that pipelines batches has the *next*
    // transaction's messages already buffered, and forwarding them onto
    // this (about-to-be-checked-in) backend would strand their responses
    // when this batch's `ReadyForQuery(Idle)` returns us to the pool.
    let mut awaiting_ready = awaiting_ready;
    // The transaction status carried by the most recent `ReadyForQuery`
    // from this backend, or `None` before the first one arrives this
    // checkout. Both transaction-scoped decisions below derive from it:
    //
    // - The `Sync` gate stays engaged unless `is_some_and(|s| s != Idle)`:
    //   a real `ReadyForQuery(InTransaction | Failed)` confirms an explicit
    //   `BEGIN`…`COMMIT` holds this backend until the transaction ends, so
    //   cross-`Sync` read-ahead is safe and the gate is skipped to keep
    //   intra-transaction pipelining. `None` must not relax the gate:
    //   before any `ReadyForQuery` the session may be autocommit, and
    //   reading past the first batch's `Sync` would strand the next
    //   batch's responses.
    // - Synthetic responses for intercepted client messages advertise
    //   `unwrap_or(InTransaction)`: we entered this function after sending
    //   the first message of a new transaction — even if no server
    //   response has arrived yet (the client may have pipelined a
    //   BEGIN + LISTEN), the expected post-first-message state is
    //   in-transaction. The server's eventual `ReadyForQuery` replaces
    //   the default with the real status, including `Failed`.
    let mut last_rfq: Option<proto::types::TransactionStatus> = None;
    let params_at_start = Arc::clone(&server.params);

    loop {
        tokio::select! {
            msg = client.next(), if !awaiting_ready => match msg.transpose()? {
                Some(proto::frontend::FrontendMessage::Terminate) => {
                    trace!("client sent Terminate (in transaction)");
                    return Ok(Release::ClientDone);
                }
                Some(msg) => {
                    // Classify the SQL body once — every intercept, routing,
                    // pinning, and tracking decision on this message reads
                    // this single classification.
                    let stmt = classify(&msg);
                    // Interceptors act only on simple-protocol Query
                    // statements: a Parse-carried statement is being
                    // prepared, not executed, so it must reach the backend
                    // verbatim.
                    let simple_query = matches!(msg, proto::frontend::FrontendMessage::Query(_));

                    // Multiplex: intercept LISTEN/UNLISTEN even mid-transaction.
                    if simple_query
                        && listen_mode == ListenMode::Multiplex
                        && handle_listen_intercept(
                            &stmt,
                            notifications,
                            client,
                            last_rfq.unwrap_or(proto::types::TransactionStatus::InTransaction),
                        )
                        .await?
                    {
                        continue;
                    }

                    // Reject read-write overrides on read-only transactions.
                    if txn_read_only && stmt.is_read_write_override() {
                        reject_read_write(client, proto::types::TransactionStatus::InTransaction).await?;
                        continue;
                    }

                    // Intercept Close for named statements.
                    if handle_close_intercept(&msg, client_prepared, client, pools).await? {
                        continue;
                    }

                    // Intercept DEALLOCATE queries.
                    if simple_query
                        && handle_deallocate_intercept(
                            &stmt,
                            client_prepared,
                            client,
                            pools,
                            last_rfq.unwrap_or(proto::types::TransactionStatus::InTransaction),
                        )
                        .await?
                    {
                        continue;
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
                    tracker.on_client_msg(&msg, |name| resolve_stmt_query(name, client_prepared, pools));

                    // Track DISCARD ALL (simple protocol only — a Parse-carried
                    // statement hasn't executed) and rewrite prepared statement names.
                    if simple_query {
                        track_discard_all(&stmt, server);
                    }
                    if let Some(msg) = rewrite_outbound(msg, client_prepared, server, pools, client).await? {
                        // A `Sync` ends the current extended-protocol batch.
                        // In autocommit the next `ReadyForQuery(Idle)` checks
                        // this backend in, so stop reading the client until it
                        // arrives — otherwise a pipelining client's next batch
                        // is read ahead onto this backend and stranded. Inside
                        // an explicit transaction the backend is held to
                        // COMMIT, so read-ahead is safe and the gate is skipped.
                        let in_explicit_txn = last_rfq
                            .is_some_and(|s| s != proto::types::TransactionStatus::Idle);
                        if matches!(msg, proto::frontend::FrontendMessage::Sync)
                            && !in_explicit_txn
                        {
                            awaiting_ready = true;
                        }
                        trace!(?msg, "client -> server");
                        server.send(msg).await?;
                    }
                }
                None => return Ok(Release::ClientDone),
            },
            msg = server.next() => match msg? {
                Some(proto::backend::BackendMessage::ReadyForQuery(status)) => {
                    // The batch's boundary arrived — resume reading the client.
                    awaiting_ready = false;
                    last_rfq = Some(status);
                    tracker.drain();
                    let ends = status == proto::types::TransactionStatus::Idle && !*pinned;
                    if ends {
                        // The reset takes back what the client set, and its reports stay inside.
                        for (name, value) in params_at_start.iter() {
                            if server.params.get(name) != Some(value) {
                                client
                                    .feed(proto::backend::BackendMessage::ParameterStatus {
                                        name: name.clone(),
                                        value: value.clone(),
                                    })
                                    .await?;
                            }
                        }
                    }
                    client.send(proto::backend::BackendMessage::ReadyForQuery(status)).await?;
                    if ends {
                        return Ok(Release::Idle);
                    }
                }
                Some(proto::backend::BackendMessage::CommandComplete(ref tag)) => {
                    tracker.on_command_complete(tag);
                    client.send(proto::backend::BackendMessage::CommandComplete(tag.clone())).await?;
                }
                Some(proto::backend::BackendMessage::EmptyQueryResponse) => {
                    tracker.on_command_complete("");
                    client.send(proto::backend::BackendMessage::EmptyQueryResponse).await?;
                }
                Some(proto::backend::BackendMessage::ErrorResponse(ref err)) => {
                    tracker.on_error(err.message().unwrap_or("unknown"));
                    // The error aborts the extended-protocol batch: every
                    // message after it is skipped, so any Parse halephant
                    // recorded optimistically will never be confirmed. Roll
                    // those inserts back so the pooled connection doesn't
                    // claim statements the backend never prepared.
                    server.statements.roll_back_after_error();
                    client.send(proto::backend::BackendMessage::ErrorResponse(err.clone())).await?;
                }
                Some(proto::backend::BackendMessage::ParseComplete) => {
                    // A ParseComplete answers a Parse halephant either
                    // forwarded for the client (deliver it) or injected to
                    // re-prepare on the client's behalf (swallow it). The
                    // disposition was recorded in send order when the Parse
                    // went out.
                    match server.statements.next_parse_reply() {
                        Reply::Suppress => trace!("suppressing injected ParseComplete"),
                        Reply::Forward => {
                            client.send(proto::backend::BackendMessage::ParseComplete).await?;
                        }
                    }
                }
                Some(proto::backend::BackendMessage::CloseComplete) => {
                    // Likewise for CloseComplete: forward the client's portal
                    // closes, swallow halephant's LRU-eviction closes.
                    match server.statements.next_close_reply() {
                        Reply::Suppress => trace!("suppressing injected CloseComplete"),
                        Reply::Forward => {
                            client.send(proto::backend::BackendMessage::CloseComplete).await?;
                        }
                    }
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
async fn recv_notification(
    notifs: &mut Option<ClientNotifications>,
) -> Option<proto::backend::BackendMessage> {
    match notifs {
        Some(n) => n.recv().await,
        None => std::future::pending().await,
    }
}

/// Look up the query text for a named prepared statement via the client's
/// name mapping and the global statement store. Used as the fallback for
/// cross-transaction statement reuse.
fn resolve_stmt_query(
    client_name: &str,
    client_prepared: &ClientPrepared,
    pools: &PoolManager,
) -> Option<String> {
    let canon = client_prepared.resolve(client_name)?;
    let store = pools.stmt_store.lock();
    store.get(canon).map(|parse| parse.query.clone())
}

/// Parse the SQL body of a client message, if any.
fn classify(msg: &proto::frontend::FrontendMessage) -> sql::Statement {
    match msg {
        proto::frontend::FrontendMessage::Query(q) => sql::parse(q),
        proto::frontend::FrontendMessage::Parse(p) => sql::parse(&p.query),
        _ => sql::Statement::Other,
    }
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
    client: &mut Framed<TcpStream, proto::codec::FrontendCodec>,
    status: proto::types::TransactionStatus,
) -> anyhow::Result<()> {
    crate::messages::error::send_error(
        client,
        "25006",
        "cannot switch to read-write mode: connection is routed to a read replica",
        status,
    )
    .await
}
