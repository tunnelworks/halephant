//! The login of a client, and what it leaves behind.

use futures_util::future::join_all;
use postgres_protocol::message::backend::{
    AUTHENTICATION_TAG, PARAMETER_STATUS_TAG, READY_FOR_QUERY_TAG,
};

use crate::client::{Client, Reply, transcript, values};
use crate::compare::{canary, compare};
use crate::message::*;
use crate::proxy::{Proxy, create_table, primary};

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn the_replies_to_a_login() {
    compare(async |client| {
        let mut replies = client.reconnect().await;
        // No client depends on the order of the settings.
        let is_setting = |reply: &Reply| reply.tag() == Some(PARAMETER_STATUS_TAG);
        for run in replies.chunk_by_mut(|a, b| is_setting(a) && is_setting(b)) {
            run.sort_by_key(Reply::body);
        }
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_startup_parameter_that_is_no_utf8() {
    let proxy = Proxy::start().await;
    for target in [primary(), proxy.pool("transaction")] {
        let body = [
            &b"\0\x03\0\0user\0postgres\0database\0"[..],
            target.database.as_bytes(),
            b"\0application_name\0caf\xe9\0\0",
        ];
        let mut packet = frame(0, &body.concat());
        // The first packet has no type byte.
        packet.remove(0);

        let mut client = Client::connect(&target).await;
        client.send([packet]).await;
        let replies = client.until(AUTHENTICATION_TAG).await;
        let last = replies.last().and_then(Reply::tag);
        assert_eq!(last, Some(AUTHENTICATION_TAG), "{}", transcript(&replies));
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_wrong_password() {
    let proxy = Proxy::start().await;
    for target in [primary(), proxy.pool("transaction"), proxy.pool("session")] {
        let mut client = Client::connect(&target).await;
        let replies = transcript(&client.authenticate("wrong").await);
        assert!(replies.contains("·C28P01·"), "{replies}");
        assert!(replies.contains("end of the connection"), "{replies}");
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn the_next_client_finds_a_new_session() {
    compare(async |client| {
        // A listen keeps the server connection, so this state builds up in a transaction pool as well.
        let mut replies = client
            .ask([
                query("listen scratch"),
                query("create temporary table scratch (n serial)"),
                query("insert into scratch default values"),
                query("select pg_advisory_lock(1)"),
                query("declare c cursor with hold for select 1"),
                query("prepare p as select 1"),
                query("set work_mem = '7MB'"),
                query("select set_config('statement_timeout', '7s', false)"),
                query("set session characteristics as transaction isolation level serializable"),
                query("set default_transaction_read_only = on"),
                query("set session authorization pg_monitor"),
                query("set role pg_read_all_stats"),
            ])
            .await;
        client.reconnect().await;
        let session = client
            .ask([
                query("select to_regclass('pg_temp.scratch')"),
                query("select lastval()"),
                query("select count(*) from pg_locks where locktype = 'advisory' and pid = pg_backend_pid()"),
                query("select count(*) from pg_cursors"),
                query("select count(*) from pg_listening_channels()"),
                query("execute p"),
                query("show work_mem"),
                query("show statement_timeout"),
                query("show transaction_isolation"),
                query("show transaction_read_only"),
                query("select session_user, current_user"),
            ])
            .await;
        replies.extend(session);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn the_options_of_a_user_outlive_a_client() {
    let proxy = Proxy::start().await;
    let mut client = Client::login(&proxy.pool("options")).await;
    for _ in 0..3 {
        let options = query("select concat(current_user, ' ', current_setting('work_mem'))");
        assert_eq!(values(&client.ask([options]).await), ["pg_monitor 7MB"]);
        client
            .ask([query("set work_mem = '9MB'"), query("set role none")])
            .await;
        client.reconnect().await;
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_client_that_leaves_inside_a_batch() {
    create_table("inside_a_batch").await;
    compare(async |client| {
        let insert = [
            parse("", "insert into inside_a_batch values (1)"),
            bind("", "", &[]),
            execute("", 0),
            flush(),
            sync()[..3].to_vec(),
        ];
        let mut replies = Vec::new();
        for end in 1..=insert.len() {
            client.send(insert[..end].to_vec()).await;
            client.reconnect().await;
            replies.extend(client.ask([query("table inside_a_batch")]).await);
        }
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_client_that_leaves_inside_a_transaction() {
    create_table("inside_a_transaction").await;
    compare(async |client| {
        let transaction = [
            query("begin"),
            query("insert into inside_a_transaction values (1)"),
            batch("insert into inside_a_transaction values (2)", &[]),
            query("select 1 / 0"),
        ];
        let mut replies = Vec::new();
        for end in 1..=transaction.len() {
            client.ask(transaction[..end].to_vec()).await;
            client.reconnect().await;
            replies.extend(client.ask([query("table inside_a_transaction")]).await);
        }
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_client_that_leaves_before_its_replies() {
    compare(async |client| {
        let mut replies = Vec::new();
        for write in [
            [
                query("select 'first'"),
                query("select 'second'"),
                query("select 'third'"),
            ],
            [
                query("begin"),
                query("rollback"),
                batch("select 'third'", &[]),
            ],
            [
                batch("select 'first'", &[]),
                batch("select 'second'", &[]),
                batch("select 'third'", &[]),
            ],
        ] {
            client.send(write).await;
            client.until(READY_FOR_QUERY_TAG).await;
            client.reconnect().await;
            replies.extend(client.ask([query("select 'own'")]).await);
        }
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_statement_keeps_its_place_until_its_end() {
    let proxy = Proxy::start().await;
    for pool in [proxy.pool("transaction"), proxy.pool("session")] {
        for statement in [
            query("select pg_sleep(60)"),
            batch("select pg_sleep(60)", &[]),
        ] {
            let mut client = Client::login(&pool).await;
            let limit = query("set local statement_timeout = '500ms'");
            client.ask([query("begin"), limit]).await;
            client.send([statement]).await;
            client.reconnect().await;

            let running = "query like 'select pg_sleep%' and state = 'active'";
            let count = format!("select count(*) from pg_stat_activity where {running}");
            assert_eq!(values(&client.ask([query(&count)]).await), ["0"]);
        }
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn many_clients_share_a_connection() {
    let proxy = Proxy::start().await;
    for pool in [proxy.pool("transaction"), proxy.pool("session")] {
        join_all((0..20).map(|_| canary(&pool))).await;
    }
}
