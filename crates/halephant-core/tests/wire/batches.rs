//! Batches of the extended protocol.

use postgres_protocol::message::backend::{COMMAND_COMPLETE_TAG, ROW_DESCRIPTION_TAG};

use crate::compare::compare;
use crate::message::*;

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn batches_back_to_back() {
    compare(async |client| {
        client
            .send([
                batch("select $1::int", &["1"]),
                batch("select $1::text", &["2"]),
                batch("select 3", &[]),
            ])
            .await;
        client.ready(3).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn two_statements_in_a_batch() {
    compare(async |client| {
        let run = |name, sql| [parse(name, sql), bind("", name, &[]), execute("", 0)].concat();
        let both = [run("a", "select 'a'"), run("b", "select 'b'"), sync()];
        client.ask([both.concat()]).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_sync_without_a_batch() {
    compare(async |client| {
        client
            .send([sync(), batch("select 1", &[]), sync(), sync()])
            .await;
        client.ready(4).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn an_error_skips_the_rest_of_its_batch() {
    compare(async |client| {
        let failing = [
            parse("", "select 1 / $1::int"),
            bind("", "", &["0"]),
            execute("", 0),
            bind("", "", &["1"]),
            execute("", 0),
            sync(),
        ];
        client.ask([failing.concat(), batch("select 2", &[])]).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_batch_in_two_writes() {
    compare(async |client| {
        client
            .send([
                parse("", "select $1::int"),
                describe(STATEMENT, ""),
                flush(),
            ])
            .await;
        let mut replies = client.until(ROW_DESCRIPTION_TAG).await;
        client
            .send([bind("", "", &["1"]), execute("", 0), sync()])
            .await;
        replies.extend(client.ready(1).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_transaction_in_a_single_write() {
    compare(async |client| {
        client
            .send([
                query("begin"),
                batch("select 1", &[]),
                batch("select 2", &[]),
                query("commit"),
            ])
            .await;
        client.ready(4).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn as_many_parameters_as_a_count_can_say() {
    compare(async |client| {
        let count = u16::MAX;
        let int4: u32 = 23;
        let types = int4.to_be_bytes().repeat(count.into());
        let text = format!("\0select ${count}\0");
        let batch = [
            frame(
                b'P',
                &[text.as_bytes(), &count.to_be_bytes(), &types].concat(),
            ),
            describe(STATEMENT, ""),
            bind("", "", &["1"].repeat(count.into())),
            execute("", 0),
            sync(),
        ];
        client.ask([batch.concat()]).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn messages_that_the_server_refuses() {
    compare(async |client| {
        client
            .ask([
                [frame(b'P', b"\0select 1\0\0\x01"), sync()].concat(),
                [parse("", "select 1"), frame(b'B', b"\0\0\0\x01"), sync()].concat(),
                [describe(b'?', ""), sync()].concat(),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_portal_in_pieces() {
    compare(async |client| {
        let open = [
            parse("", "select generate_series(1, 5)"),
            bind("rows", "", &[]),
            execute("rows", 2),
            sync(),
        ];
        let next = [execute("rows", 2), sync()];
        let end = [execute("rows", 2), close(PORTAL, "rows"), sync()];
        client
            .ask([
                query("begin"),
                open.concat(),
                next.concat(),
                end.concat(),
                next.concat(),
                query("rollback"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_query_ahead_of_an_open_batch() {
    compare(async |client| {
        client
            .send([
                query("select 'query'"),
                parse("", "select 'batch'"),
                bind("", "", &[]),
                execute("", 0),
                flush(),
            ])
            .await;
        let mut replies = client.ready(1).await;
        replies.extend(client.until(COMMAND_COMPLETE_TAG).await);
        replies.extend(client.ask([sync()]).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn the_end_of_a_transaction_and_the_next_batch_in_a_single_write() {
    compare(async |client| {
        let mut replies = client.ask([query("begin")]).await;
        client
            .send([query("rollback"), batch("select 'next'", &[])])
            .await;
        replies.extend(client.ready(2).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn replies_keep_the_order_of_their_messages() {
    compare(async |client| {
        let run = [parse("", "select 1"), bind("", "", &[]), execute("", 0)].concat();
        let close = [parse("s", "select 2"), close(STATEMENT, "s"), sync()].concat();
        client.ask([[run.clone(), run, close].concat()]).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_skipped_message_draws_no_reply() {
    compare(async |client| {
        let skipped = [
            bind("", "unknown", &[]),
            parse("", "select 1"),
            close(STATEMENT, "s"),
            sync(),
        ];
        client.ask([batch("select 1", &[]), skipped.concat()]).await
    })
    .await;
}
