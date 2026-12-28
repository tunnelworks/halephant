//! `COPY` in both directions, and its ends.

use postgres_protocol::message::backend::COPY_IN_RESPONSE_TAG;

use crate::compare::compare;
use crate::message::*;
use crate::proxy::create_table;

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
