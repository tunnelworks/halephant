//! A halephant inside the test process, in front of the servers of `tests/compose.yml`.

use std::env;
use std::sync::Arc;

use arc_swap::ArcSwap;
use halephant_core::auth::pgpass::Pgpass;
use halephant_core::config::Config;
use halephant_core::serve::Halephant;
use tokio::net::TcpListener;

use crate::client::{Client, PASSWORD, Target, USER};
use crate::message::query;

pub(crate) struct Proxy {
    address: String,
}

impl Proxy {
    /// The limits are low: the next client of a pool gets the server connection of the last one, and a third prepared
    /// statement evicts the first.
    pub(crate) async fn start() -> Self {
        let config = format!(
            r#"
            [server]
            max_prepared_statements = 2

            [cluster.test]
            nodes = ["{primary}", "{replica}"]
            admin_user = "{USER}"

            [cluster.test.pool.transaction]
            database = "postgres"
            max_connections = {{ primary = 1, replica = 1 }}
            user.{USER} = {{}}

            [cluster.test.pool.multiplex]
            database = "postgres"
            listen_mode = "multiplex"
            max_connections = {{ primary = 1 }}
            user.{USER} = {{}}

            [cluster.test.pool.options]
            database = "postgres"
            max_connections = {{ primary = 1 }}
            user.{USER}.parameters.options = {{ role = "pg_monitor", work_mem = "7MB" }}

            [cluster.test.pool.session]
            database = "postgres"
            mode = "session"
            max_connections = {{ primary = 1, replica = 1 }}
            user.{USER} = {{}}
            "#,
            primary = primary().address,
            replica = env::var("HALEPHANT_TEST_REPLICA").unwrap_or("127.0.0.1:55433".into()),
        );
        let config = Config::parse(&config).expect("the configuration is valid");
        let pgpass = Pgpass::parse(&format!("*:*:*:{USER}:{PASSWORD}"));
        let halephant = Halephant::start(Arc::new(ArcSwap::from_pointee(config)), pgpass).await;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port is free");
        let address = listener.local_addr().expect("the listener has a port");
        tokio::spawn(async move { halephant.serve(listener).await });
        Self {
            address: address.to_string(),
        }
    }

    pub(crate) fn pool(&self, database: &'static str) -> Target {
        Target {
            address: self.address.clone(),
            database,
        }
    }
}

/// A direct connection.
pub(crate) fn primary() -> Target {
    Target {
        address: env::var("HALEPHANT_TEST_PRIMARY").unwrap_or("127.0.0.1:55432".into()),
        database: "postgres",
    }
}

/// Creates an empty table with the column `n`. The scenarios run side by side, so each one needs a name of its own.
pub(crate) async fn create_table(name: &str) {
    let create = format!("drop table if exists {name}; create table {name} (n int)");
    Client::login(&primary()).await.ask([query(&create)]).await;
}
