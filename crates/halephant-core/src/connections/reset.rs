//! The reset of a server connection between two clients.

use std::time::Duration;

use anyhow::{Context, bail};
use tokio::time::timeout;

use super::server::ServerConn;
use crate::proto::backend::BackendMessage;
use crate::proto::frontend::FrontendMessage;
use crate::proto::types::TransactionStatus;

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
    conn.send(FrontendMessage::Query(text)).await?;

    let mut proven = false;
    loop {
        match conn
            .next()
            .await?
            .context("the server closed the connection")?
        {
            BackendMessage::DataRow(row) => {
                proven |= row.first().and_then(Option::as_deref) == Some(value.as_bytes());
            }
            BackendMessage::ReadyForQuery(TransactionStatus::Idle) if proven => return Ok(()),
            BackendMessage::ReadyForQuery(TransactionStatus::Idle) => {}
            BackendMessage::ReadyForQuery(status) => bail!("the session stays in {status:?}"),
            BackendMessage::ErrorResponse(e) => bail!("{}", e.message().unwrap_or("unknown")),
            _ => {}
        }
    }
}
