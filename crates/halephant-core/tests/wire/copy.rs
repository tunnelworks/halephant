//! `COPY` in both directions, and its ends.

use postgres_protocol::message::backend::COPY_IN_RESPONSE_TAG;

use crate::client::Client;
use crate::compare::{canary, compare};
use crate::message::*;
use crate::proxy::{Proxy, create_table, primary};

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn copy_in_and_out() {
    create_table("numbers").await;
    compare(async |client| {
        client.send([query("copy numbers from stdin")]).await;
        let mut replies = client.until(COPY_IN_RESPONSE_TAG).await;
        client
            .send([copy_data("1\n2"), copy_data("0\n"), copy_done()])
            .await;
        replies.extend(client.ready(1).await);

        let out = [query("copy numbers to stdout"), query("truncate numbers")];
        replies.extend(client.ask(out).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_copy_that_the_client_fails() {
    create_table("client_fails").await;
    compare(async |client| {
        let copy = [
            query("copy client_fails from stdin"),
            copy_data("1\n"),
            copy_fail("no more"),
        ];
        client
            .ask([copy.concat(), query("table client_fails")])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_copy_that_the_server_fails() {
    create_table("server_fails").await;
    compare(async |client| {
        let copy = [
            query("copy server_fails from stdin"),
            copy_data("x\n"),
            copy_data("1\n"),
            copy_done(),
        ];
        client
            .ask([copy.concat(), query("table server_fails")])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_client_that_leaves_inside_a_copy() {
    create_table("client_leaves").await;
    compare(async |client| {
        client.send([query("copy client_leaves from stdin")]).await;
        let mut replies = client.until(COPY_IN_RESPONSE_TAG).await;
        client.send([copy_data("1\n")]).await;
        client.reconnect().await;
        replies.extend(client.ask([query("table client_leaves")]).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_copy_in_a_batch_of_a_transaction() {
    create_table("in_a_batch").await;
    compare(async |client| {
        let copy = [
            parse("", "copy in_a_batch from stdin"),
            bind("", "", &[]),
            execute("", 0),
            copy_data("1\n"),
            copy_done(),
            sync(),
        ];
        client
            .ask([
                query("begin"),
                copy.concat(),
                query("table in_a_batch"),
                query("rollback"),
            ])
            .await
    })
    .await;
}

/// Starts a copy as most drivers do: with a `Sync` that the server reads as a part of the copy.
fn copy_with_a_sync(table: &str) -> Vec<u8> {
    let copy = format!("copy {table} from stdin");
    [parse("", &copy), bind("", "", &[]), execute("", 0), sync()].concat()
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_sync_ahead_of_the_copy_data() {
    create_table("sync_ahead").await;
    compare(async |client| {
        let mut replies = Vec::new();
        for (start, end) in [("select 1", "select 2"), ("begin", "rollback")] {
            replies.extend(client.ask([query(start)]).await);
            client.send([copy_with_a_sync("sync_ahead")]).await;
            replies.extend(client.until(COPY_IN_RESPONSE_TAG).await);
            client
                .send([copy_data("1\n"), copy_data("2\n"), copy_done(), sync()])
                .await;
            replies.extend(client.ready(1).await);
            replies.extend(client.ask([query("table sync_ahead"), query(end)]).await);
        }
        replies.extend(client.ask([query("truncate sync_ahead")]).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_whole_copy_in_a_single_write() {
    create_table("single_write").await;
    compare(async |client| {
        let copy = [
            copy_with_a_sync("single_write"),
            copy_data("1\n"),
            copy_done(),
            sync(),
        ];
        client
            .ask([
                copy.concat(),
                query("begin"),
                copy.concat(),
                query("table single_write"),
                query("rollback"),
                query("truncate single_write"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn an_error_in_the_second_row_of_a_copy() {
    create_table("second_row").await;
    compare(async |client| {
        let copy = [
            copy_with_a_sync("second_row"),
            copy_data("1\n"),
            copy_data("x\n"),
            copy_data("3\n"),
            copy_done(),
            sync(),
        ];
        client
            .ask([
                copy.concat(),
                query("table second_row"),
                query("begin"),
                copy.concat(),
                query("rollback"),
            ])
            .await
    })
    .await;
}

/// The server fails the copy before it reads the first `Sync`, so it answers both.
#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_copy_that_fails_ahead_of_its_data() {
    let view = query("create or replace view a_view as select 1 as n");
    Client::login(&primary()).await.ask([view]).await;
    compare(async |client| {
        client
            .ask([
                copy_with_a_sync("a_view"),
                [copy_done(), sync()].concat(),
                query("select 1"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn an_idle_client_needs_no_connection_for_late_copy_data() {
    create_table("late_data").await;
    let proxy = Proxy::start().await;
    let pool = proxy.pool("transaction");
    let mut client = Client::login(&pool).await;
    let failing = [query("copy late_data from stdin"), copy_data("x\n")];
    client.ask([failing.concat()]).await;

    client.send([copy_data("1\n"), copy_done(), flush()]).await;
    canary(&pool).await;
}
