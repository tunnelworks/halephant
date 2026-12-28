#![cfg_attr(test, allow(clippy::unwrap_used))]
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use arc_swap::ArcSwap;
use clap::Parser;
use opentelemetry::trace::TracerProvider;
use opentelemetry_otlp::WithExportConfig;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use halephant_core::auth::pgpass::Pgpass;
use halephant_core::config::Config;
use halephant_core::serve::Halephant;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(
    name = "halephant",
    version,
    about = "PostgreSQL connection pooler and proxy"
)]
struct Cli {
    /// Path to configuration file.
    #[arg(short, long, default_value = "halephant.toml")]
    config: PathBuf,

    /// Validate configuration and exit.
    #[arg(long)]
    check: bool,
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    let config = Config::load(&cli.config)
        .with_context(|| format!("failed to load config from {}", cli.config.display()))?;

    if cli.check {
        #[allow(clippy::print_stdout)]
        {
            println!("configuration is valid");
        }
        return Ok(());
    }

    // `main` stays synchronous so the config is in hand before the
    // runtime exists: `server.workers` sizes the worker pool, and a
    // `#[tokio::main]` runtime would already be running by the time the
    // file is read. Validation (`--check`) never needs a runtime at all.
    let runtime = build_runtime(config.server.workers).context("failed to build tokio runtime")?;
    runtime.block_on(run(config, &cli.config))
}

/// Builds the multi-threaded runtime that hosts the proxy, sized by
/// `server.workers`.
///
/// A `workers` value of `0` — the default, documented as auto-detecting the
/// CPU count — leaves `worker_threads` unset so the builder applies its own
/// default of one worker per available core. Any other value pins the pool to
/// exactly that many worker threads.
///
/// The runtime is built once, before anything is spawned, which is why
/// `server.workers` is restart-required rather than hot-reloadable.
fn build_runtime(workers: usize) -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if workers > 0 {
        builder.worker_threads(workers);
    }
    builder.enable_all().build()
}

/// Serves the proxy on the runtime built by [`build_runtime`]: installs
/// telemetry, warms the pools, accepts clients until SIGINT or SIGTERM, then
/// drains. `config_path` is the file SIGHUP re-reads.
async fn run(config: Config, config_path: &Path) -> anyhow::Result<()> {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| format!("halephant={}", config.logging.level).into());
    let fmt_layer = tracing_subscriber::fmt::layer().with_filter(env_filter);

    // Shared target filter applied to every OTel exporter layer. Inherits
    // the default level from `logging.level` so operators control OTel
    // volume from the same knob as stdout, and silences noisy upstream
    // dependencies to prevent the OTel exporter (which uses tonic/h2/
    // hyper internally) from logging its own shipping activity back into
    // itself.
    let otel_default_level: tracing::Level =
        config.logging.level.parse().unwrap_or(tracing::Level::INFO);
    let otel_target_filter = || {
        tracing_subscriber::filter::Targets::new()
            .with_default(otel_default_level)
            .with_target("opentelemetry", tracing::level_filters::LevelFilter::OFF)
            .with_target("tonic", tracing::level_filters::LevelFilter::OFF)
            .with_target("h2", tracing::level_filters::LevelFilter::OFF)
            .with_target("hyper", tracing::level_filters::LevelFilter::OFF)
    };

    let mut trace_provider: Option<opentelemetry_sdk::trace::SdkTracerProvider> = None;
    let mut meter_provider: Option<opentelemetry_sdk::metrics::SdkMeterProvider> = None;
    let mut logger_provider: Option<opentelemetry_sdk::logs::SdkLoggerProvider> = None;
    let mut otel_trace_layer = None;
    let mut otel_log_layer = None;
    if let Some(ref endpoint) = config.otel.endpoint {
        let resource = opentelemetry_sdk::Resource::builder()
            .with_service_name(config.otel.service_name.clone())
            .build();

        // Traces.
        let span_exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .build()
            .context("failed to build OTLP span exporter")?;
        let tp = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_batch_exporter(span_exporter)
            .with_resource(resource.clone())
            .build();
        let tracer = tp.tracer("halephant");
        trace_provider = Some(tp);

        // Metrics.
        let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .build()
            .context("failed to build OTLP metric exporter")?;
        let metric_reader = opentelemetry_sdk::metrics::PeriodicReader::builder(metric_exporter)
            .with_interval(std::time::Duration::from_secs(15))
            .build();
        let mp = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(metric_reader)
            .with_resource(resource.clone())
            .build();
        opentelemetry::global::set_meter_provider(mp.clone());
        meter_provider = Some(mp);

        // Logs. Every tracing event becomes an OTel `LogRecord` with a
        // populated `SeverityText` / `SeverityNumber`, so HyperDX and other
        // OTel-native log backends show proper levels instead of
        // "undefined". The bridge attaches the current trace context to
        // each record, so jumping from a trace to its logs works.
        let log_exporter = opentelemetry_otlp::LogExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .build()
            .context("failed to build OTLP log exporter")?;
        let lp = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
            .with_batch_exporter(log_exporter)
            .with_resource(resource)
            .build();
        otel_log_layer = Some(
            opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&lp)
                .with_filter(otel_target_filter()),
        );
        logger_provider = Some(lp);

        otel_trace_layer = Some(
            tracing_opentelemetry::layer()
                .with_tracer(tracer)
                .with_level(true)
                .with_filter(otel_target_filter()),
        );
    }

    tracing_subscriber::Registry::default()
        .with(otel_trace_layer)
        .with(otel_log_layer)
        .with(fmt_layer)
        .init();

    // Wrap the loaded config in an `ArcSwap` so a future SIGHUP reload
    // can swap a new snapshot in atomically without touching any of
    // the long-lived handles (pools, topology, admin, listeners, …).
    let config = Arc::new(ArcSwap::from_pointee(config));

    let pgpass = {
        use std::path::PathBuf;
        let cfg = config.load();
        let path = cfg.server.pgpass.clone().unwrap_or_else(|| {
            std::env::var("PGPASSFILE").map_or_else(
                |_| {
                    std::env::var("HOME")
                        .map_or_default(PathBuf::from)
                        .join(".pgpass")
                },
                PathBuf::from,
            )
        });
        Pgpass::load(&path)
    };

    let halephant = Arc::new(Halephant::start(Arc::clone(&config), pgpass).await);

    // Start admin HTTP API if configured.
    if let Some(addr) = config.load().admin.listen.clone() {
        let admin_config = Arc::clone(&config);
        let admin_pools = Arc::clone(&halephant.pools);
        let admin_topo = Arc::clone(&halephant.topology);
        let admin_clients = Arc::clone(&halephant.clients);
        tokio::spawn(async move {
            if let Err(e) = halephant_core::admin::serve(
                &addr,
                admin_config,
                admin_pools,
                admin_topo,
                admin_clients,
            )
            .await
            {
                error!(%e, "admin API failed");
            }
        });
    }

    // Snapshot the startup-time config for listen addresses. These
    // socket bindings happen once and cannot be rebound while the
    // process is running, so `server.listen` is in the restart-required
    // set. Other fields like `shutdown_timeout` are read from the live
    // `ArcSwap` at their point of use so hot-reloads take effect.
    let startup_cfg = config.load_full();
    let mut serving = JoinSet::new();
    for addr in &startup_cfg.server.listen {
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("failed to bind to {addr}"))?;
        info!(%addr, "listening");
        let halephant = Arc::clone(&halephant);
        serving.spawn(async move { halephant.serve(listener).await });
    }
    info!(clusters = startup_cfg.cluster.len(), "halephant ready",);
    drop(startup_cfg);

    // Hot-reload counter. Incremented once per SIGHUP attempt with an
    // `outcome` attribute so dashboards can alert on parse_failed /
    // restart_required spikes without breaking down the success series.
    let reload_counter = opentelemetry::global::meter("halephant")
        .u64_counter("halephant.config.reloads")
        .with_description("SIGHUP config reload attempts, grouped by outcome")
        .build();

    // Install SIGTERM handler so `docker stop` and similar trigger a
    // graceful drain instead of waiting out the grace period and being
    // SIGKILL'd (exit code 137). SIGINT still works for interactive users.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("failed to install SIGTERM handler")?;

    // Install SIGHUP handler for live config reload. Operators send
    // SIGHUP after editing the config file on disk; the select branch
    // below re-reads, validates, and atomically swaps it in.
    let mut sighup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .context("failed to install SIGHUP handler")?;

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT, shutting down");
                break;
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM, shutting down");
                break;
            }
            _ = sighup.recv() => {
                info!("received SIGHUP, reloading config");
                use halephant_core::config::reload::{reload_config, ReloadOutcome};
                use opentelemetry::KeyValue;
                match reload_config(config_path, &config).await {
                    ReloadOutcome::Success => {
                        reload_counter.add(1, &[KeyValue::new("outcome", "success")]);
                        info!("config reloaded");
                        // Side effects after the atomic swap, spawned
                        // as a background task so the accept loop is
                        // not blocked while `topology.refresh()` waits
                        // on slow or unreachable nodes (each probe can
                        // take up to `timeout`). The swap
                        // itself is already visible to every component
                        // — these steps just bring the running state
                        // in line with the new config.
                        //
                        // Order matters: refresh topology first so
                        // `warm_up` sees the updated cluster node list
                        // when deciding which primaries and replicas
                        // to open idle connections against.
                        let topo = Arc::clone(&halephant.topology);
                        let pools_for_reload = Arc::clone(&halephant.pools);
                        tokio::spawn(async move {
                            let changed = topo.refresh().await;
                            for node in &changed {
                                pools_for_reload.drain_node(node);
                            }
                            pools_for_reload.warm_up().await;
                        });
                    }
                    ReloadOutcome::RestartRequired(field) => {
                        reload_counter.add(
                            1,
                            &[KeyValue::new("outcome", "restart_required")],
                        );
                        warn!(
                            field,
                            "config reload rejected: change to this field requires a process restart"
                        );
                    }
                    ReloadOutcome::ParseFailed(e) => {
                        reload_counter.add(
                            1,
                            &[KeyValue::new("outcome", "parse_failed")],
                        );
                        error!(%e, "config reload failed");
                    }
                }
            }
        }
    }

    serving.shutdown().await;
    halephant.shutdown().await;

    // Flush pending OTel data before exiting.
    if let Some(provider) = trace_provider
        && let Err(e) = provider.shutdown()
    {
        warn!("failed to flush OpenTelemetry spans: {e}");
    }
    if let Some(provider) = meter_provider
        && let Err(e) = provider.shutdown()
    {
        warn!("failed to flush OpenTelemetry metrics: {e}");
    }
    if let Some(provider) = logger_provider
        && let Err(e) = provider.shutdown()
    {
        warn!("failed to flush OpenTelemetry logs: {e}");
    }

    info!("halephant stopped");
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::build_runtime;

    /// Worker count the builder picks on its own, which is what
    /// `server.workers = 0` must preserve. Reading it from a plain builder
    /// keeps the assertion honest if tokio changes how it auto-detects.
    fn builder_default_workers() -> usize {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .metrics()
            .num_workers()
    }

    #[test]
    fn zero_workers_keeps_the_builder_default() {
        let runtime = build_runtime(0).unwrap();
        assert_eq!(runtime.metrics().num_workers(), builder_default_workers());
    }

    #[test]
    fn explicit_worker_count_sizes_the_runtime() {
        let runtime = build_runtime(3).unwrap();
        assert_eq!(runtime.metrics().num_workers(), 3);
    }

    /// A single worker is a legal setting, not a synonym for auto-detect.
    #[test]
    fn one_worker_pins_a_single_thread() {
        let runtime = build_runtime(1).unwrap();
        assert_eq!(runtime.metrics().num_workers(), 1);
    }

    /// The runtime carries the IO and time drivers the proxy needs, so
    /// `enable_all` has to survive both branches of the worker mapping.
    #[test]
    fn runtime_enables_io_and_time_drivers() {
        for workers in [0, 2] {
            let runtime = build_runtime(workers).unwrap();
            runtime.block_on(async {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            });
        }
    }
}
