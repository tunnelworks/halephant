//! Messages that arrive in pieces, and bytes that are no message.

use postgres_protocol::message::backend::ERROR_RESPONSE_TAG;

use crate::client::{Client, Reply, Target, USER};
use crate::compare::{canary, compare};
use crate::message::*;
use crate::proxy::Proxy;

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_batch_in_single_bytes() {
    compare(async |client| {
        for byte in batch("select $1::int", &["1"]) {
            client.send([vec![byte]]).await;
        }
        client.ready(1).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_value_of_a_megabyte() {
    compare(async |client| {
        let value = "x".repeat(1 << 20);
        let simple = query(&format!("select '{value}'"));
        client
            .ask([simple, batch("select $1::text", &[&value])])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_message_of_an_unknown_type() {
    for tag in [b'?', 0] {
        compare(async |client| {
            client.send([frame(tag, b"body")]).await;
            client.until(ERROR_RESPONSE_TAG).await
        })
        .await;
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn bytes_that_are_no_login() {
    let proxy = Proxy::start().await;
    let pool = proxy.pool("transaction");
    let too_long = [startup(USER, pool.database), b"p\0\x01\0\x04".to_vec()].concat();
    for bytes in [
        &b"\0\0\0\0\0\0\0\0"[..],
        b"\0\0\0\x07\0\0\0",
        &query("select 1"),
        &too_long,
    ] {
        ends_alone(Client::connect(&pool).await, bytes, &pool).await;
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn bytes_that_are_no_message() {
    let proxy = Proxy::start().await;
    for pool in [proxy.pool("transaction"), proxy.pool("session")] {
        for bytes in [b"Q\0\0\0\x03", b"Q\x40\0\0\x05"] {
            ends_alone(Client::login(&pool).await, bytes, &pool).await;
        }
    }
}

/// The bytes end their client, and the next client of the pool does not notice.
async fn ends_alone(mut client: Client, bytes: &[u8], pool: &Target) {
    client.send([bytes.to_vec()]).await;
    let replies = client.rest().await;
    assert_eq!(
        replies.last(),
        Some(&Reply::End),
        "{}",
        bytes.escape_ascii()
    );
    canary(pool).await;
}
