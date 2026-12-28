//! A running halephant: its pools, its background tasks, and the clients
//! that it accepted.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::auth::Authenticator;
use crate::auth::pgpass::Pgpass;
use crate::clients::ClientRegistry;
use crate::config::Config;
use crate::listener::ListenerManager;
use crate::o11y::gauges::{PoolGauges, register_pool_gauges};
use crate::pool::PoolManager;
use crate::proxy;
use crate::topology::TopologyManager;

pub struct Halephant {
    config: Arc<ArcSwap<Config>>,
    pub topology: Arc<TopologyManager>,
    pub pools: Arc<PoolManager>,
    pub clients: Arc<ClientRegistry>,
    listeners: Arc<ListenerManager>,
    auth: Arc<Authenticator>,
    connections: Mutex<JoinSet<()>>,
    _gauges: PoolGauges,
}

impl Halephant {
    /// Discovers the topology, warms the pools up, and starts the
    /// background tasks.
    pub async fn start(config: Arc<ArcSwap<Config>>, pgpass: Pgpass) -> Self {
        let pgpass = Arc::new(pgpass);
        let topology = Arc::new(TopologyManager::new(
            Arc::clone(&config),
            Arc::clone(&pgpass),
        ));

        // The warm-up needs the roles of the nodes.
        info!("discovering cluster topology...");
        let _ = topology.refresh().await;

        let pools = Arc::new(PoolManager::new(
            Arc::clone(&config),
            Arc::clone(&topology),
            Arc::clone(&pgpass),
        ));
        pools.warm_up().await;

        let clients = Arc::new(ClientRegistry::new());
        let gauges =
            register_pool_gauges(&pools, Arc::clone(&config), Arc::clone(&topology), &clients);

        let topology_loop = Arc::clone(&topology);
        let topology_pools = Arc::clone(&pools);
        tokio::spawn(async move { topology_loop.run_loop(&topology_pools).await });

        let scavenger = Arc::clone(&pools);
        tokio::spawn(async move { scavenger.run_scavenger().await });

        let listeners = Arc::new(ListenerManager::new(
            Arc::clone(&config),
            Arc::clone(&topology),
            pgpass,
        ));

        Self {
            config,
            topology,
            pools,
            clients,
            listeners,
            auth: Arc::new(Authenticator::new()),
            connections: Mutex::new(JoinSet::new()),
            _gauges: gauges,
        }
    }

    /// Accepts clients until the future is dropped. Accepted clients
    /// live on.
    pub async fn serve(&self, listener: TcpListener) -> Infallible {
        loop {
            match listener.accept().await {
                Ok((stream, addr)) => self.spawn_client(stream, addr),
                Err(e) => {
                    // An accept fails for example without a free file
                    // descriptor. The pause keeps a lasting failure from
                    // spinning.
                    warn!(addr = ?listener.local_addr().ok(), %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    fn spawn_client(&self, stream: TcpStream, client_addr: SocketAddr) {
        if let Err(e) = stream.set_nodelay(true) {
            warn!(%client_addr, %e, "failed to set TCP_NODELAY, dropping client");
            return;
        }
        // A client keeps the configuration of its login. A reload reaches
        // the clients that connect after it.
        let config = self.config.load_full();
        let pools = Arc::clone(&self.pools);
        let listeners = Arc::clone(&self.listeners);
        let auth = Arc::clone(&self.auth);
        let clients = Arc::clone(&self.clients);

        let mut connections = self.connections.lock();
        while connections.try_join_next().is_some() {}
        connections.spawn(async move {
            info!(%client_addr, "accepted");
            if let Err(e) = proxy::frontend::forward(
                stream,
                client_addr,
                &config,
                &pools,
                &listeners,
                &auth,
                &clients,
            )
            .await
            {
                error!(%client_addr, %e, "connection error");
            }
            info!(%client_addr, "closed");
        });
    }

    /// Ends every wait for a connection, gives the clients
    /// `server.shutdown_timeout` to finish, and closes the pools.
    pub async fn shutdown(&self) {
        self.pools.shutdown();

        let mut connections = std::mem::take(&mut *self.connections.lock());
        let active = connections.len();
        if active > 0 {
            let timeout = self.config.load().server.shutdown_timeout;
            info!(active, ?timeout, "shutting down, draining connections...");
            let deadline = tokio::time::sleep(timeout);
            tokio::pin!(deadline);

            loop {
                tokio::select! {
                    result = connections.join_next() => {
                        if result.is_none() {
                            break;
                        }
                        let remaining = connections.len();
                        if remaining > 0 {
                            info!(remaining, "draining...");
                        }
                    }
                    () = &mut deadline => {
                        let remaining = connections.len();
                        warn!(remaining, "shutdown timeout reached, dropping remaining connections");
                        connections.abort_all();
                        break;
                    }
                }
            }
        }

        self.pools.drain_all();
    }
}
