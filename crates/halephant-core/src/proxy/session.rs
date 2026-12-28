use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::trace;

use crate::connections::server::{Reply, ServerConn};
use crate::pool::PoolManager;
use crate::proto::backend::{self, Status};
use crate::proto::frame::Codec;
use crate::proto::frontend;
use crate::proxy::intercept::{handle_close_intercept, handle_deallocate_intercept};
use crate::proxy::prepared::{ClientPrepared, PreparedGuard, rewrite_outbound};
use crate::sql;

/// Forward messages between client and server for the lifetime of the session.
///
/// `Terminate` from the client is intercepted so the server connection can be
/// returned to the pool rather than closed.
///
/// One client owns the backend for the whole session, but the backend is
/// reused by later sessions, so prepared statements still flow through
/// halephant's canonical-name rewriting. Forwarding client-chosen names (such
/// as psycopg3's `_pg3_0`, which restarts at 0 on every new connection)
/// verbatim would collide with a name a previous session left prepared on that
/// backend and draw `42P05 duplicate_prepared_statement`. Rewriting every
/// `Parse` to `SHA-256(query, param_oids)` makes the backend see only
/// collision-free hashes; the per-backend cache that records them persists
/// across sessions, while the per-client name map is dropped on disconnect.
pub async fn forward(
    client: &mut Framed<TcpStream, Codec>,
    server: &mut ServerConn,
    pools: &Arc<PoolManager>,
) -> anyhow::Result<()> {
    // Drop guard releases the session's statement-store references even
    // if the client task is cancelled mid-forward.
    let mut client_prepared = PreparedGuard {
        inner: ClientPrepared::new(),
        pools: Arc::clone(pools),
    };
    forward_loop(client, server, pools, &mut client_prepared.inner).await
}

async fn forward_loop(
    client: &mut Framed<TcpStream, Codec>,
    server: &mut ServerConn,
    pools: &Arc<PoolManager>,
    client_prepared: &mut ClientPrepared,
) -> anyhow::Result<()> {
    // Track the latest backend transaction status so intercepted
    // messages (DEALLOCATE) can synthesize an accurate ReadyForQuery.
    let mut last_status = Status::Idle;

    loop {
        tokio::select! {
            msg = client.next() => match msg.transpose()? {
                Some(msg) if msg.tag == frontend::TERMINATE => {
                    trace!("client sent Terminate");
                    return Ok(());
                }
                Some(msg) => {
                    // Absorb statement Close: drop the per-client mapping
                    // but never forward to the backend — the canonical may
                    // still be needed by another session.
                    if handle_close_intercept(&msg, client_prepared, client, pools).await? {
                        continue;
                    }
                    // Absorb DEALLOCATE for the same reason: the backend
                    // only knows canonical names, never the client's. The
                    // SQL body is classified once here, and only for the
                    // simple query protocol — a Parse-carried DEALLOCATE
                    // is prepared, not executed, and is forwarded.
                    if msg.tag == frontend::QUERY {
                        let text = frontend::text(&msg)?;
                        let stmt = sql::parse(&String::from_utf8_lossy(&text));
                        if handle_deallocate_intercept(
                            &stmt,
                            client_prepared,
                            client,
                            pools,
                            last_status,
                        )
                        .await?
                        {
                            continue;
                        }
                    }
                    // Rewrite prepared-statement names to canonicals (and
                    // re-Parse on cache miss) before forwarding.
                    if let Some(msg) =
                        rewrite_outbound(msg, client_prepared, server, pools, client).await?
                    {
                        trace!(?msg, "client -> server");
                        server.send(msg).await?;
                    }
                }
                None => return Ok(()),
            },
            msg = server.next() => match msg? {
                // Filter out completions that answer Parse/Close messages
                // halephant injected on the client's behalf — same rules as
                // transaction mode, driven by the per-connection FIFO.
                Some(msg) if msg.tag == backend::PARSE_COMPLETE => {
                    match server.statements.next_parse_reply() {
                        Reply::Suppress => trace!("suppressing injected ParseComplete"),
                        Reply::Forward => client.send(msg).await?,
                    }
                }
                Some(msg) if msg.tag == backend::CLOSE_COMPLETE => {
                    match server.statements.next_close_reply() {
                        Reply::Suppress => trace!("suppressing injected CloseComplete"),
                        Reply::Forward => client.send(msg).await?,
                    }
                }
                Some(msg) if msg.tag == backend::READY_FOR_QUERY => {
                    last_status = Status::read(&msg)?;
                    client.send(msg).await?;
                }
                Some(msg) if msg.tag == backend::ERROR_RESPONSE => {
                    // Roll back optimistic prepared-statement inserts the
                    // aborted batch will never confirm — essential here
                    // because session mode reuses one backend for the whole
                    // session with no per-transaction checkout to reset it.
                    server.statements.roll_back_after_error();
                    client.send(msg).await?;
                }
                Some(msg) => {
                    trace!(?msg, "server -> client");
                    client.send(msg).await?;
                }
                None => anyhow::bail!("upstream server closed unexpectedly"),
            },
        }
    }
}
