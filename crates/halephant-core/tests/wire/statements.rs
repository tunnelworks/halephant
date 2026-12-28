//! Prepared statements and their names.

use crate::compare::compare;
use crate::message::*;

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_name_lasts_until_its_close() {
    compare(async |client| {
        client
            .ask([
                [parse("s", "select $1::int"), sync()].concat(),
                [bind("", "s", &["1"]), execute("", 0), sync()].concat(),
                [describe(STATEMENT, "s"), sync()].concat(),
                [close(STATEMENT, "s"), sync()].concat(),
                [bind("", "s", &["1"]), sync()].concat(),
                [parse("s", "select 'another'"), sync()].concat(),
                [bind("", "s", &[]), execute("", 0), sync()].concat(),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn the_unnamed_statement_lasts_until_the_next_one() {
    compare(async |client| {
        client
            .ask([
                [parse("", "select $1::int"), sync()].concat(),
                [bind("", "", &["1"]), execute("", 0), sync()].concat(),
                [parse("", "select 'another'"), sync()].concat(),
                [bind("", "", &[]), execute("", 0), sync()].concat(),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn two_clients_with_the_same_name() {
    compare(async |client| {
        let prepare = |sql| [parse("s", sql), bind("", "s", &[]), execute("", 0), sync()].concat();
        let mut replies = client.ask([prepare("select 'first'")]).await;
        client.reconnect().await;
        replies.extend(client.ask([prepare("select 'second'")]).await);
        replies
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn the_same_bytes_in_two_encodings() {
    compare(async |client| {
        let run = |name| {
            let prepare = parse(name, "select 'é'");
            [prepare, bind("", name, &[]), execute("", 0), sync()].concat()
        };
        client
            .ask([
                query("begin"),
                query("set names 'latin1'"),
                run("two characters"),
                query("set names 'utf8'"),
                run("one character"),
                query("commit"),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn more_statements_than_the_limit() {
    compare(async |client| {
        let prepare = [
            parse("a", "select 'a'"),
            parse("b", "select 'b'"),
            parse("c", "select 'c'"),
            sync(),
        ];
        let run = [
            bind("", "a", &[]),
            execute("", 0),
            bind("", "b", &[]),
            execute("", 0),
            bind("", "c", &[]),
            execute("", 0),
            sync(),
        ];
        client
            .ask([prepare.concat(), run.concat(), run.concat()])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_statement_with_500_executions() {
    compare(async |client| {
        let executions = (0..500).map(|n| [bind("", "s", &[&n.to_string()]), execute("", 0)]);
        client.send([parse("s", "select $1::int")]).await;
        client.send(executions.flatten()).await;
        client.send([sync()]).await;
        client.ready(1).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn errors_that_name_a_statement() {
    compare(async |client| {
        client
            .ask([
                [bind("", "unknown", &[]), sync()].concat(),
                [parse("s", "select 1"), bind("", "s", &["1"]), sync()].concat(),
            ])
            .await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs the servers of tests/compose.yml"]
async fn a_statement_that_fails_twice() {
    compare(async |client| {
        let failing = batch("select missing", &[]);
        client.ask([failing.clone(), failing]).await
    })
    .await;
}
