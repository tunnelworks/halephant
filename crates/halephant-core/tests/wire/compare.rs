//! The two checks of a scenario: equal replies, and a next client that reads its own.

use std::hash::{BuildHasher, RandomState};

use bytes::Bytes;
use postgres_protocol::message::backend::{
    BACKEND_KEY_DATA_TAG, ERROR_RESPONSE_TAG, NOTIFICATION_RESPONSE_TAG,
};

use crate::client::{Client, Reply, Target, transcript, values};
use crate::message::query;
use crate::proxy::{Proxy, primary};

/// Runs the scenario on a direct connection and in a pool of each mode. The replies that it returns have to be equal,
/// and the next client of each pool has to read its own replies.
pub(crate) async fn compare(scenario: impl AsyncFn(&mut Client) -> Vec<Reply>) {
    let direct = run(&scenario, &primary()).await;
    assert!(
        !direct.contains(&Reply::Silence),
        "the scenario waits for a reply that PostgreSQL does not send:\n{}",
        transcript(&direct)
    );

    let proxy = Proxy::start().await;
    for mode in ["transaction", "session"] {
        let pool = proxy.pool(mode);
        let pooled = run(&scenario, &pool).await;
        let equal = direct.iter().zip(&pooled).take_while(|(a, b)| a == b);
        let first = equal.count() + 1;
        assert!(
            direct == pooled,
            "the {mode} pool differs from reply {first} on\n\nPostgreSQL:\n{}\n\n{mode} pool:\n{}\n",
            transcript(&direct),
            transcript(&pooled)
        );
        canary(&pool).await;
    }
}

/// Logs in as the next client of a pool and asks for a random value.
pub(crate) async fn canary(pool: &Target) {
    let own = format!("{:016x}", RandomState::new().hash_one(pool.database));
    let replies = Client::login(pool)
        .await
        .ask([query(&format!("select '{own}'"))])
        .await;
    assert!(
        values(&replies) == [own.as_str()],
        "the next client of the {} pool asks for {own} and reads:\n{}",
        pool.database,
        transcript(&replies)
    );
}

async fn run(scenario: &impl AsyncFn(&mut Client) -> Vec<Reply>, target: &Target) -> Vec<Reply> {
    let mut client = Client::login(target).await;
    let replies = scenario(&mut client).await;
    replies.into_iter().map(mask).collect()
}

/// Blanks what differs by design: process identifiers, keys, and the names that halephant gives to statements.
fn mask(reply: Reply) -> Reply {
    match reply {
        Reply::Message(tag @ BACKEND_KEY_DATA_TAG, _) => Reply::Message(tag, Bytes::new()),
        Reply::Message(tag @ NOTIFICATION_RESPONSE_TAG, body) => {
            Reply::Message(tag, body.slice(4..))
        }
        Reply::Message(tag @ ERROR_RESPONSE_TAG, body) => {
            let error = String::from_utf8_lossy(&body);
            let named = "prepared statement \"";
            let Some((head, tail)) = error.split_once(named) else {
                return Reply::Message(tag, body);
            };
            let (_, tail) = tail.split_once('"').unwrap_or_default();
            Reply::Message(tag, format!("{head}{named}...\"{tail}").into())
        }
        other => other,
    }
}
