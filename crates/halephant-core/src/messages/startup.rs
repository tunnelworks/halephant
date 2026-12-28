//! Post-authentication startup frames sent to the downstream client
//! once `Authenticator::authenticate` succeeds and the pool has
//! produced a server connection.

use futures_util::SinkExt;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use crate::connections::server::ServerConn;
use crate::proto::backend::{self, Status};
use crate::proto::frame::Codec;

/// Send post-authentication startup messages to the client: every
/// `ParameterStatus` value that the upstream reported last, followed by
/// `BackendKeyData` and `ReadyForQuery(Idle)`.
///
/// This is the last step of the `proxy.setup` span — after this
/// returns, the client is fully connected and may send queries.
pub async fn send_post_auth_startup(
    client: &mut Framed<TcpStream, Codec>,
    server: &ServerConn,
) -> anyhow::Result<()> {
    for frame in server.params.values().chain(&server.backend_key) {
        client.feed(frame.clone()).await?;
    }
    client.send(backend::ready_for_query(Status::Idle)).await?;
    Ok(())
}
