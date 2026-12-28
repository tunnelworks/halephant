//! Client-side SCRAM-SHA-256 wire driver for when halephant authenticates
//! against an upstream PostgreSQL server.
//!
//! The pure SCRAM state machine lives in [`tinyscram::ClientSession`]; this
//! module owns only the PostgreSQL wire framing (SASLInitialResponse layout
//! around the SCRAM bytes, and the `AuthenticationSASLContinue` /
//! `AuthenticationSASLFinal` / `AuthenticationOk` envelopes around the
//! responses).
//!
//! PBKDF2 is offloaded to the tokio blocking thread pool because the server
//! picks the iteration count. PostgreSQL defaults to 4,096, and
//! `scram_iterations` can raise it — running a high count synchronously on an
//! async worker would starve every other task on the same worker thread.
//! `VerifierCache::try_get_with` additionally coalesces concurrent auth
//! requests, so a cache miss under blocking PBKDF2 would freeze every pending
//! authenticator waiting on the shared fetch.
//!
//! Symmetric with [`super::server`] but inverted along the wire: halephant is
//! the party *proving* knowledge of the password here, not the party verifying
//! a proof.

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tinyscram::ClientSession;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use crate::errors;
use crate::proto::backend::{self, Authentication, Fields};
use crate::proto::frame::Codec;
use crate::proto::frontend;

use super::server::map_scram;

/// Wrap a SCRAM `client-first-message` byte string in the PostgreSQL
/// SASLInitialResponse envelope: `<mechanism>\0<i32 length><client-first>`.
fn sasl_initial_response(client_first: &[u8]) -> Vec<u8> {
    let mechanism = b"SCRAM-SHA-256\0";
    let mut buf = Vec::with_capacity(mechanism.len() + 4 + client_first.len());
    buf.extend_from_slice(mechanism);
    buf.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
    buf.extend_from_slice(client_first);
    buf
}

/// Drive the client side of SCRAM-SHA-256 on an already-framed upstream
/// connection. Call this after receiving `AuthenticationSasl` with
/// SCRAM-SHA-256 in the mechanism list. On success, `AuthenticationOk` has been
/// consumed from the stream.
pub async fn authenticate(
    framed: &mut Framed<TcpStream, Codec>,
    password: &str,
) -> Result<(), errors::AuthError> {
    // PostgreSQL carries the username in StartupMessage; SCRAM's `n=<authcid>`
    // is therefore empty in PG's flavour. tinyscram serialises an empty
    // authcid as `n=,r=<nonce>` — the literal libpq sends.
    let mut session = ClientSession::new("", password);

    // Send SASLInitialResponse wrapping client-first.
    let client_first = session.client_first();
    framed
        .send(frontend::password(&sasl_initial_response(&client_first)))
        .await?;

    let server_first = next_step(framed, Authentication::SASL_CONTINUE).await?;

    // Offload `handle_server_first` to the blocking pool: it runs PBKDF2 with
    // a server-supplied iteration count. Move the session in and back out so
    // the trailing `handle_server_final` call still has access to it.
    let (mut session, client_final) = tokio::task::spawn_blocking(move || {
        let mut s = session;
        let result = s.handle_server_first(&server_first);
        (s, result)
    })
    .await
    .map_err(|e| errors::AuthError::Protocol(format!("pbkdf2 task failed: {e}")))?;
    let client_final = client_final.map_err(map_scram)?;

    framed.send(frontend::password(&client_final)).await?;

    let server_final = next_step(framed, Authentication::SASL_FINAL).await?;
    session
        .handle_server_final(&server_final)
        .map_err(map_scram)?;

    next_step(framed, Authentication::OK).await?;
    Ok(())
}

/// Reads the data of the next login step, which has to have this code.
async fn next_step(
    framed: &mut Framed<TcpStream, Codec>,
    code: u32,
) -> Result<Bytes, errors::AuthError> {
    let frame =
        framed.next().await.transpose()?.ok_or_else(|| {
            errors::AuthError::Protocol("upstream closed during SCRAM auth".into())
        })?;
    if frame.tag == backend::ERROR_RESPONSE {
        return Err(errors::AuthError::VerifierFetch(format!(
            "SCRAM auth failed: {}",
            Fields::read(&frame).message()
        )));
    }
    if frame.tag == backend::AUTHENTICATION {
        let step = Authentication::read(&frame)?;
        if step.code == code {
            return Ok(step.data);
        }
    }
    Err(errors::AuthError::Protocol(format!(
        "expected step {code} of the SCRAM auth, got a message of type {:?}",
        char::from(frame.tag)
    )))
}
