//! Transactions that halephant sends to a replica.

use crate::client::{Client, values};
use crate::compare::compare;
use crate::message::*;
use crate::proxy::Proxy;

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_read_only_transaction_runs_on_the_replica() {
    let proxy = Proxy::start().await;
    let mut client = Client::login(&proxy.pool("transaction")).await;
    let is_replica = query("select pg_is_in_recovery()");
    let replies = client
        .ask([
            query("begin read only"),
            is_replica.clone(),
            query("commit"),
            is_replica,
        ])
        .await;
    assert_eq!(values(&replies), ["t", "f"]);
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_write_in_a_read_only_transaction() {
    compare(async |client| {
        client
            .ask([
                query("start transaction read only"),
                query("create table t ()"),
                query("rollback"),
            ])
            .await
    })
    .await;
}
