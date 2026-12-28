use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::Context;
use arc_swap::ArcSwap;
use bytes::Bytes;
use futures_util::future::join_all;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tracing::{info, warn};

use crate::auth::pgpass::Pgpass;
use crate::config::Config;
use crate::config::cluster::ClusterConfig;
use crate::config::cluster::pool::user::UserParameters;
use crate::connections::server::{ServerConn, connect_server};
use crate::pool::PoolManager;
use crate::proto::backend::{self, Fields};
use crate::proto::frontend;

/// Failed probes in a row that take the role of a node away.
const FAILED_PROBES: u32 = 3;

const ROLE_QUERY: &str = "SELECT pg_is_in_recovery(), \
    CASE WHEN NOT pg_is_in_recovery() THEN pg_walfile_name(pg_current_wal_lsn()) END";

// ---------------------------------------------------------------------------
// The roles of the nodes
// ---------------------------------------------------------------------------

/// The nodes of a cluster by role.
#[derive(Debug, Clone, Default)]
pub struct ClusterTopology {
    pub primary: Option<String>,
    pub replicas: Vec<String>,
    /// Nodes that serve nobody: their probes fail, or another primary won.
    pub unreachable: Vec<String>,
    /// The timeline of each node that answered as a primary, until it answers again.
    pub timelines: HashMap<String, u32>,
    /// The failed probes in a row of each node whose last probe failed.
    pub failures: HashMap<String, u32>,
}

/// The result of a probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Probe {
    Primary { timeline: u32 },
    Replica,
    Failed,
}

impl ClusterTopology {
    fn nodes(&self) -> impl Iterator<Item = &String> {
        self.primary
            .iter()
            .chain(&self.replicas)
            .chain(&self.unreachable)
    }

    /// The role of a node, as the probe that reports it.
    fn role(&self, node: &str) -> Probe {
        if self.primary.as_deref() == Some(node) {
            let timeline = self.timelines.get(node).copied().unwrap_or_default();
            Probe::Primary { timeline }
        } else if self.replicas.iter().any(|replica| replica == node) {
            Probe::Replica
        } else {
            Probe::Failed
        }
    }

    /// The node on the highest known timeline. On a tie, that is the primary.
    fn newest(&self) -> Option<(&String, &u32)> {
        self.timelines
            .iter()
            .max_by_key(|&(node, timeline)| (timeline, self.primary.as_ref() == Some(node)))
    }

    /// The nodes whose role differs in `next`.
    fn changed(&self, next: &Self) -> Vec<String> {
        let nodes: BTreeSet<&String> = self.nodes().chain(next.nodes()).collect();
        nodes
            .into_iter()
            .filter(|node| self.role(node) != next.role(node))
            .cloned()
            .collect()
    }
}

/// Derives the topology of a cluster from the previous one and a probe of each node, in the order
/// of the configuration.
///
/// - An answer gives a node its role at once.
/// - A failed probe changes nothing, and the third in a row takes the role away.
/// - A primary serves only on the highest timeline that any node is known on. A silent node keeps
///   its last known timeline. A tie goes to the current primary, and without one to the first node.
fn next(previous: &ClusterTopology, probes: &[(String, Probe)]) -> ClusterTopology {
    let mut topology = ClusterTopology::default();
    let mut primaries = Vec::new();
    for (node, probe) in probes {
        let mut role = *probe;
        if role == Probe::Failed {
            let failures = previous.failures.get(node).unwrap_or(&0) + 1;
            topology.failures.insert(node.clone(), failures);
            if let Some(&timeline) = previous.timelines.get(node) {
                topology.timelines.insert(node.clone(), timeline);
            }
            if failures < FAILED_PROBES {
                role = previous.role(node);
            }
        }
        match role {
            Probe::Primary { timeline } => {
                topology.timelines.insert(node.clone(), timeline);
                primaries.push(node);
            }
            Probe::Replica => topology.replicas.push(node.clone()),
            Probe::Failed => topology.unreachable.push(node.clone()),
        }
    }

    let highest = topology.timelines.values().max();
    let winner = primaries
        .iter()
        .filter(|&&node| topology.timelines.get(node) == highest)
        .min_by_key(|&&node| previous.primary.as_ref() != Some(node));
    topology.primary = winner.map(|&node| node.clone());
    let losers = primaries
        .into_iter()
        .filter(|&node| topology.primary.as_ref() != Some(node));
    topology.unreachable.extend(losers.cloned());
    topology
}

// ---------------------------------------------------------------------------
// The topology of all clusters
// ---------------------------------------------------------------------------

/// Manages topology discovery for all clusters.
pub struct TopologyManager {
    state: Mutex<HashMap<String, ClusterTopology>>,
    config: Arc<ArcSwap<Config>>,
    pgpass: Arc<Pgpass>,
    refreshed: Notify,
}

impl TopologyManager {
    pub fn new(config: Arc<ArcSwap<Config>>, pgpass: Arc<Pgpass>) -> Self {
        Self {
            state: Mutex::new(HashMap::new()),
            config,
            pgpass,
            refreshed: Notify::new(),
        }
    }

    /// Get the current primary address for a cluster.
    pub fn primary(&self, cluster: &str) -> Option<String> {
        let state = self.state.lock();
        state.get(cluster)?.primary.clone()
    }

    /// Get the current replica addresses for a cluster.
    pub fn replicas(&self, cluster: &str) -> Vec<String> {
        let state = self.state.lock();
        state.get(cluster).map_or_default(|t| t.replicas.clone())
    }

    /// Get the full topology snapshot for a cluster.
    pub fn get(&self, cluster: &str) -> Option<ClusterTopology> {
        let state = self.state.lock();
        state.get(cluster).cloned()
    }

    /// Insert or replace the topology snapshot for a cluster.
    pub fn set(&self, cluster: &str, topology: ClusterTopology) {
        let mut state = self.state.lock();
        state.insert(cluster.to_owned(), topology);
    }

    /// Probes every cluster of the current config, and returns the nodes whose role changed.
    pub async fn refresh(&self) -> Vec<String> {
        let cfg = self.config.load_full();
        self.refreshed.notify_one();
        let clusters = cfg.cluster.iter();
        let mut changed =
            join_all(clusters.map(|(name, cluster)| self.refresh_cluster(name, cluster)))
                .await
                .concat();

        let mut state = self.state.lock();
        for (name, topology) in state.extract_if(|name, _| !cfg.cluster.contains_key(name)) {
            info!(cluster = %name, "cluster removed by reload, pruning topology");
            changed.extend(topology.changed(&ClusterTopology::default()));
        }
        changed
    }

    #[tracing::instrument(name = "topology.refresh", skip_all, fields(cluster = %name, otel.status_code))]
    async fn refresh_cluster(&self, name: &str, cluster: &ClusterConfig) -> Vec<String> {
        let probes = join_all(cluster.nodes.iter().map(async |node| {
            let probe = probe(node, cluster, &self.pgpass).await;
            (node.clone(), probe.unwrap_or(Probe::Failed))
        }))
        .await;

        let mut state = self.state.lock();
        let previous = state.entry(name.to_owned()).or_default();
        let topology = next(previous, &probes);
        let changed = previous.changed(&topology);
        for node in &changed {
            info!(
                cluster = %name,
                %node,
                from = ?previous.role(node),
                to = ?topology.role(node),
                "role changed"
            );
        }
        if topology.primary.is_none() {
            warn!(cluster = %name, "no primary");
        }
        for (node, probe) in &probes {
            if let Probe::Primary { timeline } = probe
                && topology.primary.as_ref() != Some(node)
                && let Some((newest, newest_timeline)) = topology.newest()
            {
                warn!(
                    cluster = %name,
                    %node,
                    timeline,
                    %newest,
                    newest_timeline,
                    "this primary serves nobody, because the newest primary is another node"
                );
            }
        }
        *previous = topology;

        tracing::Span::current().record("otel.status_code", "OK");
        changed
    }

    /// Probes each cluster at its own interval, and drains the nodes whose role changes. A refresh
    /// starts the loops again with the current config.
    pub async fn run_loop(self: &Arc<Self>, pools: &Arc<PoolManager>) {
        loop {
            let cfg = self.config.load_full();
            let mut loops = JoinSet::new();
            for name in cfg.cluster.keys() {
                let (topology, pools) = (Arc::clone(self), Arc::clone(pools));
                loops.spawn(topology.probe_loop(name.clone(), Arc::clone(&cfg), pools));
            }
            self.refreshed.notified().await;
        }
    }

    async fn probe_loop(self: Arc<Self>, name: String, cfg: Arc<Config>, pools: Arc<PoolManager>) {
        let cluster = &cfg.cluster[&name];
        loop {
            sleep(cluster.topology.interval).await;
            for node in self.refresh_cluster(&name, cluster).await {
                pools.drain_node(&node);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Node probing
// ---------------------------------------------------------------------------

/// Asks a node for its role over a connection of its own.
#[tracing::instrument(name = "topology.probe", skip_all, err(Display), fields(
    otel.kind = "client",
    server.address = %addr,
    user = %cluster.admin_user,
    db.namespace = %cluster.admin_database,
    db.system.name = "postgresql",
    otel.status_code,
    otel.status_description,
))]
async fn probe(addr: &str, cluster: &ClusterConfig, pgpass: &Pgpass) -> anyhow::Result<Probe> {
    let (user, database) = (&cluster.admin_user, &cluster.admin_database);
    let deadline = cluster.topology.timeout;
    let probe = timeout(deadline, async {
        let password = pgpass.lookup_addr(addr, database, user);
        let params = UserParameters::default();
        let mut conn = connect_server(addr, database, user, password, &params, 0, deadline).await?;
        let probe = query_role(&mut conn).await?;
        let _ = conn.send(frontend::terminate()).await;
        anyhow::Ok(probe)
    })
    .await
    .context("the probe timed out")??;

    tracing::Span::current().record("otel.status_code", "OK");
    Ok(probe)
}

#[tracing::instrument(name = "topology.role_query", skip_all, err(Display), fields(
    otel.status_code,
    otel.status_description,
))]
async fn query_role(conn: &mut ServerConn) -> anyhow::Result<Probe> {
    conn.send(frontend::query(ROLE_QUERY.as_bytes())).await?;

    let mut probe = None;
    loop {
        let frame = conn
            .next()
            .await?
            .context("upstream closed during the role query")?;
        match frame.tag {
            backend::DATA_ROW => probe = parse_role(&backend::values(&frame)?),
            backend::READY_FOR_QUERY => break,
            backend::ERROR_RESPONSE => {
                anyhow::bail!("role query failed: {}", Fields::read(&frame).message());
            }
            // RowDescription, CommandComplete, etc.
            _ => {}
        }
    }
    let probe = probe.context("unexpected answer to the role query")?;

    tracing::Span::current().record("otel.status_code", "OK");
    Ok(probe)
}

/// Reads the row of `ROLE_QUERY`. The name of a WAL file starts with the timeline, as eight
/// hexadecimal digits.
fn parse_role(cols: &[Option<Bytes>]) -> Option<Probe> {
    let [Some(in_recovery), wal_file] = cols else {
        return None;
    };
    match &in_recovery[..] {
        b"t" => Some(Probe::Replica),
        b"f" => {
            let digits = wal_file.as_ref()?.get(..8)?;
            let timeline = u32::from_str_radix(str::from_utf8(digits).ok()?, 16).ok()?;
            Some(Probe::Primary { timeline })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use Probe::{Failed, Replica};
    use std::time::Duration;

    use futures_util::FutureExt;
    use tokio::net::TcpListener;

    use super::*;

    const PRIMARY_1: Probe = Probe::Primary { timeline: 1 };
    const PRIMARY_2: Probe = Probe::Primary { timeline: 2 };

    /// The probes of the nodes `a` and `b`, or of `a` alone once `b` left the configuration.
    type Round = [Probe];

    #[test]
    fn a_role_follows_the_probes() {
        let up: &Round = &[PRIMARY_1, Replica];
        let down: &Round = &[Failed, Failed];
        let promoted: &Round = &[PRIMARY_1, PRIMARY_2];
        let stale: &Round = &[PRIMARY_1, Failed];

        let rows: &[(&str, &[&Round], &Round)] = &[
            ("a failed first probe gives no role", &[stale], stale),
            (
                "a role outlives two failed probes",
                &[up, &[Failed, Replica], down],
                up,
            ),
            (
                "the third failed probe takes the role away",
                &[up, down, down, down],
                down,
            ),
            (
                "an answer starts the count again",
                &[up, down, down, up, down, down],
                up,
            ),
            (
                "an answer restores the role at once",
                &[up, down, down, down, up],
                up,
            ),
            (
                "a promotion wins against a primary that fails",
                &[up, &[Failed, PRIMARY_2]],
                &[Failed, PRIMARY_2],
            ),
            (
                "a primary that fails keeps its timeline",
                &[promoted, stale],
                &[Failed, PRIMARY_2],
            ),
            (
                "a stale primary never takes over",
                &[promoted, stale, stale, stale],
                down,
            ),
            (
                "a node that follows the stale primary gives way",
                &[promoted, stale, stale, stale, up],
                up,
            ),
            (
                "a node that starts again gives up its timeline",
                &[promoted, stale, stale, stale, &[PRIMARY_1, PRIMARY_1]],
                stale,
            ),
            (
                "a node that leaves the configuration gives way",
                &[promoted, stale, stale, stale, &[PRIMARY_1]],
                &[PRIMARY_1],
            ),
            (
                "a loser has no role to keep",
                &[&[PRIMARY_2, PRIMARY_1], &[Replica, Failed]],
                &[Replica, Failed],
            ),
            (
                "a role moves at once",
                &[up, &[Replica, PRIMARY_2]],
                &[Replica, PRIMARY_2],
            ),
            (
                "the higher timeline wins",
                &[&[Replica, PRIMARY_1], &[PRIMARY_2, PRIMARY_1]],
                &[PRIMARY_2, Failed],
            ),
            (
                "the current primary wins a tie",
                &[&[Failed, PRIMARY_1], &[PRIMARY_1, PRIMARY_1]],
                &[Failed, PRIMARY_1],
            ),
            (
                "the first node wins a tie of the first probe",
                &[&[PRIMARY_1, PRIMARY_1]],
                stale,
            ),
        ];
        for (rule, rounds, expected) in rows {
            let topology = rounds
                .iter()
                .fold(ClusterTopology::default(), |previous, round| {
                    let nodes = ["a", "b"].map(String::from);
                    let probes: Vec<_> = nodes.into_iter().zip(round.iter().copied()).collect();
                    next(&previous, &probes)
                });
            let roles: Vec<_> = ["a", "b"]
                .iter()
                .zip(*expected)
                .map(|(node, _)| topology.role(node))
                .collect();
            assert_eq!(roles, *expected, "{rule}");
            let without_role = roles.iter().filter(|role| **role == Failed).count();
            assert_eq!(topology.unreachable.len(), without_role, "{rule}");
        }
    }

    #[test]
    fn a_role_needs_an_answer_that_names_it() {
        let parse =
            |cols: [Option<&'static str>; 2]| parse_role(&cols.map(|col| col.map(Into::into)));

        assert_eq!(parse([Some("t"), None]), Some(Replica));
        assert_eq!(
            parse([Some("f"), Some("0000001A0000000000000001")]),
            Some(Probe::Primary { timeline: 26 })
        );
        assert_eq!(parse([Some("f"), None]), None);
        assert_eq!(parse([Some("x"), None]), None);
        assert_eq!(parse([None, None]), None);
    }

    async fn listen() -> anyhow::Result<(TcpListener, String)> {
        let node = TcpListener::bind("127.0.0.1:0").await?;
        let addr = node.local_addr()?.to_string();
        Ok((node, addr))
    }

    fn run(config: &Arc<ArcSwap<Config>>) -> Arc<TopologyManager> {
        let pgpass = Arc::new(Pgpass::parse(""));
        let topology = Arc::new(TopologyManager::new(config.clone(), pgpass.clone()));
        let pools = Arc::new(PoolManager::new(config.clone(), topology.clone(), pgpass));
        let looping = topology.clone();
        tokio::spawn(async move { looping.run_loop(&pools).await });
        topology
    }

    /// Waits for three probes, and fails each one with the end of its connection.
    async fn three_probes(node: &TcpListener) -> anyhow::Result<()> {
        timeout(Duration::from_secs(10), async {
            for _ in 0..3 {
                node.accept().await?;
            }
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn each_cluster_probes_at_its_own_pace() -> anyhow::Result<()> {
        let (_silent, silent_addr) = listen().await?;
        let (rare, rare_addr) = listen().await?;
        let (frequent, frequent_addr) = listen().await?;
        let config = Config::parse(&format!(
            r#"
            [cluster.silent]
            nodes = ["{silent_addr}"]
            topology = {{ interval = "1ms", timeout = "1h" }}

            [cluster.rare]
            nodes = ["{rare_addr}"]
            topology = {{ interval = "1h" }}

            [cluster.frequent]
            nodes = ["{frequent_addr}"]
            topology = {{ interval = "1ms" }}
            "#
        ))?;
        run(&Arc::new(ArcSwap::from_pointee(config)));

        three_probes(&frequent).await?;
        assert!(rare.accept().now_or_never().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn a_refresh_moves_the_loops_to_the_current_config() -> anyhow::Result<()> {
        let (node, addr) = listen().await?;
        let cluster = |name: &str, interval: &str| {
            Config::parse(&format!(
                r#"
                [cluster.{name}]
                nodes = ["{addr}"]
                topology = {{ interval = "{interval}" }}
                "#
            ))
        };
        let config = Arc::new(ArcSwap::from_pointee(cluster("before", "1h")?));
        let topology = run(&config);
        tokio::task::yield_now().await;

        config.store(Arc::new(cluster("after", "1ms")?));
        tokio::spawn(async move { topology.refresh().await });

        three_probes(&node).await
    }
}
