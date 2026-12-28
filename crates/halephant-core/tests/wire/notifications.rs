//! `LISTEN` and `NOTIFY`.

use postgres_protocol::message::backend::NOTIFICATION_RESPONSE_TAG;

use crate::client::{Client, transcript};
use crate::compare::compare;
use crate::message::*;
use crate::proxy::{Proxy, primary};

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_client_that_notifies_itself() {
    compare(async |client| {
        client
            .ask([
                query("listen Folded"),
                query(r#"listen "Quoted""#),
                query("notify folded, 'payload'"),
                query(r#"notify "Quoted""#),
                query("unlisten *"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_listen_in_a_transaction() {
    compare(async |client| {
        client
            .ask([
                query("begin"),
                query("listen late"),
                query("commit"),
                query("notify late"),
                query("unlisten *"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn channel_names_of_a_shared_listener() {
    let proxy = Proxy::start().await;
    let mut client = Client::login(&proxy.pool("multiplex")).await;
    let mut server = Client::login(&primary()).await;
    for (name, quoted) in [
        ("Shared", r#""shared""#),
        (r#""Shared""#, r#""Shared""#),
        (r#""a ""b"" c""#, r#""a ""b"" c""#),
    ] {
        let listen = query(&format!("listen {name}"));
        client.ask([listen.clone()]).await;
        let registered = format!("query = 'LISTEN {quoted}' and state = 'idle'");
        server
            .wait_for_row(&format!(
                "select 1 from pg_stat_activity where {registered}"
            ))
            .await;

        let notify = query(&format!("notify {name}, 'payload'"));
        let direct = server.ask([listen, notify]).await;
        let shared = client.until(NOTIFICATION_RESPONSE_TAG).await;
        assert!(direct.contains(&shared[0]), "{}", transcript(&shared));
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_channel_name_that_is_no_utf8() {
    let proxy = Proxy::start().await;
    for target in [primary(), proxy.pool("multiplex")] {
        let mut client = Client::login(&target).await;
        let replies = client.ask([frame(b'Q', b"listen \"caf\xe9\"\0")]).await;
        let error = String::from_utf8_lossy(&replies[0].body()).into_owned();
        assert!(error.contains("\0C22021\0"), "{}", transcript(&replies));
    }
}
