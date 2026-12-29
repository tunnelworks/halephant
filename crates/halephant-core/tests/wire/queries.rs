//! The simple protocol.

use postgres_protocol::message::backend::PARAMETER_STATUS_TAG;

use crate::client::{Client, Reply};
use crate::compare::compare;
use crate::message::*;
use crate::proxy::Proxy;

const UNUSUAL_TEXTS: [&str; 32] = [
    "",
    ";",
    "   ",
    "-- only a comment",
    "/* c */",
    ";;",
    "select 1;;",
    "SET SESSION AUTHORIZATION DEFAULT;RESET ALL;CLOSE ALL;UNLISTEN *;\
     SELECT pg_advisory_unlock_all();DISCARD SEQUENCES;DISCARD TEMP",
    "select ';' as a; select $$x;y$$ as b; select 'it''s' /* ; */ as c -- ;\n",
    "select 'unterminated",
    "select \"unterminated",
    "select $tag$ unterminated",
    "/* unterminated comment",
    r"select E'\'' as q; select 2",
    "begin; select 1; commit",
    "BEGIN READ ONLY; select 1; COMMIT; select 2",
    r"select U&'\0041' as u",
    "\u{feff}select 1",
    "select 1 as \"a;b\"",
    "(select 1)",
    "  \n\t SeLeCt 1",
    "values (1)",
    "table pg_am limit 1",
    "set",
    "set x",
    "reset",
    "begin; set local work_mem = '1MB'; commit",
    "show all limit",
    "listen",
    "unlisten",
    "deallocate",
    "discard",
];

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn unusual_texts() {
    compare(async |client| client.ask(UNUSUAL_TEXTS.map(query)).await).await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn unusual_texts_in_a_batch() {
    compare(async |client| client.ask(UNUSUAL_TEXTS.map(|text| batch(text, &[]))).await).await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_transaction_with_errors() {
    compare(async |client| {
        client
            .ask([
                query("begin"),
                query("savepoint s"),
                query("select 1 / 0"),
                query("select 1"),
                query("rollback to s"),
                query("select 2"),
                query("select 1 / 0"),
                query("commit"),
                query("select 3"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn every_field_of_a_notice_and_of_an_error() {
    compare(async |client| {
        let raise = |level: &str| {
            query(&format!(
                "do $$ begin raise {level} using message = 'm', detail = 'd', hint = 'h', errcode = 'HP001',
                 schema = 's', table = 't', column = 'c', datatype = 'y', constraint = 'k'; end $$"
            ))
        };
        client.ask([raise("notice"), raise("exception")]).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_setting_that_the_server_reports() {
    compare(async |client| {
        client
            .ask([
                query("begin"),
                query("set local datestyle = 'SQL, DMY'"),
                query("commit"),
            ])
            .await
    })
    .await;
}

/// The driver encodes its next statement by the last value that it saw.
#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_reported_setting_ends_with_its_transaction() {
    let proxy = Proxy::start().await;
    let mut client = Client::login(&proxy.pool("transaction")).await;
    for (sql, values) in [
        ("set names 'latin1'", &["LATIN1", "UTF8"][..]),
        ("begin", &[]),
        ("set names 'latin1'", &["LATIN1"]),
        ("commit", &["UTF8"]),
        ("begin", &[]),
        ("set names 'latin1'", &["LATIN1"]),
        ("reset client_encoding", &["UTF8"]),
        ("commit", &[]),
        ("listen pinned", &[]),
        ("set names 'latin1'", &["LATIN1"]),
        ("unlisten *", &["UTF8"]),
    ] {
        let replies = client.ask([query(sql)]).await;
        let reports = replies
            .iter()
            .filter(|r| r.tag() == Some(PARAMETER_STATUS_TAG));
        let reports: Vec<_> = reports.map(Reply::body).collect();
        let expected = values.iter().map(|v| format!("client_encoding\0{v}\0"));
        assert_eq!(reports, expected.collect::<Vec<_>>(), "{sql}");
    }
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_text_that_is_no_utf8() {
    compare(async |client| {
        let batch = [
            frame(b'P', b"caf\xe9\0select $1::text, 'caf\xe9'\0\0\0"),
            frame(b'B', b"\0caf\xe9\0\0\0\0\x01\0\0\0\x01\xe9\0\0"),
            execute("", 0),
            sync(),
        ];
        client
            .ask([
                query("begin"),
                query("set names 'latin1'"),
                frame(b'Q', b"select 'caf\xe9'\0"),
                query("do $$ begin raise notice '%', chr(233); end $$"),
                batch.concat(),
                query("rollback"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_function_call() {
    compare(async |client| {
        let version: u32 = 89;
        // No argument formats, no arguments, and a result as text.
        let call = frame(b'F', &[&version.to_be_bytes()[..], &[0; 6]].concat());
        client.ask([call, query("select 1")]).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn three_queries_in_a_single_write() {
    compare(async |client| {
        client
            .send(["select 'first'", "select 'second'", "select 'third'"].map(query))
            .await;
        client.ready(3).await
    })
    .await;
}
