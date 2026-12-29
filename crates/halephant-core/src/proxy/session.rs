use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::trace;

use crate::connections::server::ServerConn;
use crate::pool::PoolManager;
use crate::proto::frame::Codec;
use crate::proto::frontend;
use crate::proxy::intercept::handle_deallocate_intercept;
use crate::proxy::prepared::{self, ClientPrepared, PreparedGuard};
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
    loop {
        tokio::select! {
            msg = client.next(), if server.owed.gate_open() => match msg.transpose()? {
                Some(msg) if msg.tag == frontend::TERMINATE => {
                    trace!("client sent Terminate");
                    return Ok(());
                }
                Some(msg) => {
                    // The backend only knows canonical names, never the client's, so halephant
                    // absorbs a DEALLOCATE. Only the simple query protocol runs its text: a
                    // Parse-carried DEALLOCATE is prepared, not executed.
                    if msg.tag == frontend::QUERY && server.owed.between_cycles() {
                        let text = frontend::text(&msg)?;
                        let stmt = sql::parse(&String::from_utf8_lossy(&text));
                        let status = server.owed.status();
                        if handle_deallocate_intercept(&stmt, client_prepared, client, pools, status)
                            .await?
                        {
                            continue;
                        }
                    }
                    prepared::forward(msg, client_prepared, server, pools).await?;
                }
                None => return Ok(()),
            },
            msg = server.next() => match msg? {
                Some(msg) => {
                    trace!(?msg, "server -> client");
                    client.send(msg).await?;
                }
                None => anyhow::bail!("upstream server closed unexpectedly"),
            },
        }
    }
}
