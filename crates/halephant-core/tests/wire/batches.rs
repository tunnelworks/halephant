//! Batches of the extended protocol.

use postgres_protocol::message::backend::ROW_DESCRIPTION_TAG;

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
