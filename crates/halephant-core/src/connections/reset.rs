//! The reset of a server connection between two clients.

use std::time::Duration;

use anyhow::{Context, bail};
use tokio::time::timeout;

use super::server::ServerConn;
use crate::proto::backend::{self, Fields, Status};
use crate::proto::frontend;

const DEADLINE: Duration = Duration::from_secs(5);

/// Restores the state that the session had after its login. Only the prepared statements stay,
/// because every client reaches them by their canonical names.
#[tracing::instrument(name = "pool.reset", skip_all, fields(
    otel.status_code,
    otel.status_description,
))]
pub(crate) async fn reset(conn: &mut ServerConn) -> anyhow::Result<()> {
    timeout(DEADLINE, restore(conn))
        .await
        .context("the reset exceeds its deadline")
        .flatten()
        .inspect(|()| {
            tracing::Span::current().record("otel.status_code", "OK");
        })
        .inspect_err(|e| {
            let span = tracing::Span::current();
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", e.to_string().as_str());
        })
}

async fn restore(conn: &mut ServerConn) -> anyhow::Result<()> {
    // The previous client cannot know the value, so none of its replies passes for this one.
    let mut random = [0; 16];
    getrandom::fill(&mut random)?;
    let value = format!("{:032x}", u128::from_ne_bytes(random));

    let mut text = format!(
        "CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL; UNLISTEN *; \
         SELECT '{value}', pg_catalog.pg_advisory_unlock_all(); DISCARD SEQUENCES; DISCARD TEMP;"
    );
    conn.statements.reset_pending();
    if std::mem::take(&mut conn.ran_prepare) {
        text.push_str(" DEALLOCATE ALL");
        conn.statements.discard_all();
    }
    conn.send(frontend::query(text.as_bytes())).await?;

    let mut proven = false;
    loop {
        let frame = conn
            .next()
            .await?
            .context("the server closed the connection")?;
        match frame.tag {
            backend::DATA_ROW => {
                proven |= backend::values(&frame)?.first().and_then(Option::as_deref)
                    == Some(value.as_bytes());
            }
            backend::READY_FOR_QUERY => match Status::read(&frame)? {
                Status::Idle if proven => return Ok(()),
                Status::Idle => {}
                status => bail!("the session stays in {status:?}"),
            },
            backend::ERROR_RESPONSE => bail!("{}", Fields::read(&frame).message()),
            _ => {}
        }
    }
}
