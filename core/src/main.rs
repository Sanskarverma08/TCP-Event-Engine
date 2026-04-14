//! # Engine — High-Performance TCP Event Engine
//!
//! Entry point for the engine server binary. Wires together all components:
//! work queue, processor workers, metrics, and TCP server.

use anyhow::Result;
use clap::Parser;
use engine_core::metrics::{self, Metrics};
use engine_core::processor::Processor;
use engine_core::queue::WorkQueue;
use engine_core::server::{num_cpus, Server, ServerConfig};
use std::sync::Arc;
use tracing::info;

/// High-Performance TCP Event Engine
#[derive(Parser, Debug)]
#[command(name = "engine", about = "High-Performance TCP Event Engine")]
struct Args {
    /// Address to bind the server to
    #[arg(long, default_value = "0.0.0.0:9000")]
    bind: String,

    /// Number of processor worker threads (default: CPU cores)
    #[arg(long)]
    workers: Option<usize>,

    /// Work queue capacity (number of slots)
    #[arg(long, default_value_t = 65536)]
    queue_size: usize,

    /// Maximum concurrent connections
    #[arg(long, default_value_t = 100_000)]
    max_connections: usize,

    /// Read timeout per connection in milliseconds
    #[arg(long, default_value_t = 5000)]
    read_timeout_ms: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing (log level from RUST_LOG env, defaults to info)
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let args = Args::parse();

    let num_workers = args.workers.unwrap_or_else(num_cpus);
    let bind_addr = args.bind.parse()?;

    info!("╔═══════════════════════════════════════╗");
    info!("║   HIGH-PERFORMANCE TCP EVENT ENGINE   ║");
    info!("╚═══════════════════════════════════════╝");
    info!("bind        = {}", bind_addr);
    info!("workers     = {}", num_workers);
    info!("queue_size  = {}", args.queue_size);
    info!("max_conns   = {}", args.max_connections);
    info!("read_timeout= {}ms", args.read_timeout_ms);
    info!("allocator   = mimalloc");

    // Build shared components
    let queue = Arc::new(WorkQueue::new(args.queue_size));
    let metrics = Arc::new(Metrics::new());

    // Spawn processor worker threads (pure CPU threads, not Tokio tasks)
    let _processor = Processor::spawn(num_workers, Arc::clone(&queue), Arc::clone(&metrics));
    info!("processor workers started");

    // Spawn metrics reporter (prints every 1 second)
    let _reporter = metrics::spawn_metrics_reporter(Arc::clone(&metrics));
    info!("metrics reporter started");

    // Build and start server
    let server_config = ServerConfig {
        bind_addr,
        max_connections: args.max_connections,
        read_timeout_ms: args.read_timeout_ms,
        worker_threads: num_workers,
    };

    let server = Server::new(server_config, Arc::clone(&queue), Arc::clone(&metrics));

    // Handle Ctrl+C for graceful shutdown
    let shutdown_metrics = Arc::clone(&metrics);
    tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for ctrl+c");

        info!("");
        info!("╔═══════════════════════════════════════╗");
        info!("║         SHUTDOWN — FINAL METRICS      ║");
        info!("╚═══════════════════════════════════════╝");

        let snap = shutdown_metrics.snapshot();
        info!("connections_total:  {}", snap.connections_total);
        info!("messages_received:  {}", snap.messages_received);
        info!("messages_processed: {}", snap.messages_processed);
        info!("messages_dropped:   {}", snap.messages_dropped);
        info!("bytes_received:     {}", snap.bytes_received);
        info!("bytes_sent:         {}", snap.bytes_sent);
        info!("errors:             {}", snap.errors);
        info!("p50  = {}µs", snap.p50_us);
        info!("p90  = {}µs", snap.p90_us);
        info!("p99  = {}µs", snap.p99_us);
        info!("p999 = {}µs", snap.p999_us);
        info!("max  = {}µs", snap.max_us);

        std::process::exit(0);
    });

    // Run the server (blocks forever)
    server.run().await?;

    Ok(())
}
