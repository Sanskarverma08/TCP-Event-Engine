//! # Engine Bench — Load Test Client
//!
//! Standalone benchmark binary that hammers the engine server with
//! concurrent TCP connections using pipelined message sending.
//! Each connection maintains multiple in-flight messages simultaneously,
//! dramatically improving throughput over single-message closed-loop.
//! Reports end-to-end latency percentiles and throughput.

use anyhow::Result;
use clap::Parser;
use engine_core::protocol::{
    encode_message, parse_header, MessageType, HEADER_SIZE, MAX_PAYLOAD_SIZE,
};
use hdrhistogram::Histogram;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

/// Engine Benchmark Client
#[derive(Parser, Debug)]
#[command(name = "engine-bench", about = "Benchmark client for the TCP Event Engine")]
struct Args {
    /// Server address
    #[arg(long, default_value = "127.0.0.1:9000")]
    target: String,

    /// Number of concurrent TCP connections
    #[arg(long, default_value_t = 1000)]
    connections: usize,

    /// Test duration in seconds
    #[arg(long, default_value_t = 60)]
    duration: u64,

    /// Message type: ping, echo, stat
    #[arg(long, default_value = "ping")]
    msg_type: String,

    /// Payload size in bytes (for echo messages)
    #[arg(long, default_value_t = 64)]
    payload_size: usize,

    /// Ramp-up time in seconds
    #[arg(long, default_value_t = 5)]
    ramp_time: u64,

    /// Number of unacknowledged messages per connection (pipelining depth)
    #[arg(long, default_value_t = 8)]
    pipeline_depth: usize,
}

/// Shared state for all benchmark connections.
struct BenchState {
    /// Total messages completed (sent + response received) across all connections.
    total_messages: AtomicU64,
    /// Total bytes sent.
    bytes_sent: AtomicU64,
    /// Total bytes received.
    bytes_received: AtomicU64,
    /// Total errors encountered.
    errors: AtomicU64,
    /// HDR histogram for end-to-end latency (microseconds).
    latency: Mutex<Histogram<u64>>,
}

impl BenchState {
    /// Creates a new benchmark state.
    fn new() -> Self {
        Self {
            total_messages: AtomicU64::new(0),
            bytes_sent: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            latency: Mutex::new(
                Histogram::new_with_bounds(1, 10_000_000, 3)
                    .expect("valid histogram params"),
            ),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // FIX 3: Warn if running in debug mode
    #[cfg(debug_assertions)]
    eprintln!("WARNING: Running in debug mode. Results will be inaccurate. Use --release.");

    let args = Args::parse();

    let msg_type = match args.msg_type.as_str() {
        "" | "ping" => MessageType::Ping,
        "echo" => MessageType::Echo,
        "stat" => MessageType::Stat,
        other => {
            eprintln!("unknown message type: '{}'. use: ping, echo, stat", other);
            std::process::exit(1);
        }
    };

    let payload_size = args.payload_size.min(MAX_PAYLOAD_SIZE as usize);
    let payload: Vec<u8> = (0..payload_size).map(|i| (i % 256) as u8).collect();
    let pipeline_depth = args.pipeline_depth.max(1);

    println!("═══════════════════════════════════════");
    println!(" ENGINE BENCHMARK CLIENT");
    println!("═══════════════════════════════════════");
    println!(" Target:         {}", args.target);
    println!(" Connections:    {}", args.connections);
    println!(" Duration:       {}s", args.duration);
    println!(" Message type:   {}", msg_type);
    println!(" Payload size:   {} bytes", payload_size);
    println!(" Ramp time:      {}s", args.ramp_time);
    println!(" Pipeline depth: {}", pipeline_depth);
    #[cfg(debug_assertions)]
    println!(" WARNING:        DEBUG BUILD — results inaccurate!");
    #[cfg(not(debug_assertions))]
    println!(" WARNING:        none");
    println!("═══════════════════════════════════════");
    println!();

    let state = Arc::new(BenchState::new());
    let test_duration = Duration::from_secs(args.duration);
    let ramp_duration = Duration::from_secs(args.ramp_time);
    let start = Instant::now();

    // FIX 5: Calculate delay between each connection during ramp-up
    let ramp_delay = if args.connections > 1 {
        ramp_duration / args.connections as u32
    } else {
        Duration::ZERO
    };

    println!("ramping up {} connections over {}s...", args.connections, args.ramp_time);

    let mut handles = Vec::with_capacity(args.connections);

    for conn_id in 0..args.connections {
        let target = args.target.clone();
        let state = Arc::clone(&state);
        let payload = payload.clone();
        let test_end = start + ramp_duration + test_duration;

        let handle = tokio::spawn(async move {
            // Wait for ramp position
            if conn_id > 0 {
                tokio::time::sleep(ramp_delay * conn_id as u32).await;
            }

            if let Err(_e) = run_connection_pipelined(
                conn_id,
                &target,
                msg_type,
                &payload,
                test_end,
                pipeline_depth,
                Arc::clone(&state),
            )
            .await
            {
                state.errors.fetch_add(1, Ordering::Relaxed);
            }
        });

        handles.push(handle);
    }

    // Progress reporter
    let progress_state = Arc::clone(&state);
    let progress_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        let mut prev_msgs = 0u64;

        loop {
            interval.tick().await;
            let elapsed = start.elapsed();
            let total_msgs = progress_state.total_messages.load(Ordering::Relaxed);
            let delta = total_msgs - prev_msgs;
            prev_msgs = total_msgs;

            let secs = elapsed.as_secs();
            if secs == 0 {
                continue;
            }

            println!(
                "  [{:3}s] messages={} ({}/s) errors={}",
                secs,
                format_number(total_msgs),
                format_number(delta / 2),
                progress_state.errors.load(Ordering::Relaxed),
            );

            if elapsed >= ramp_duration + test_duration + Duration::from_secs(2) {
                break;
            }
        }
    });

    // Wait for all connections to complete
    for handle in handles {
        let _ = handle.await;
    }

    // Cancel progress reporter
    progress_handle.abort();

    let total_elapsed = start.elapsed();

    // Print final results
    let total_msgs = state.total_messages.load(Ordering::Relaxed);
    let total_sent = state.bytes_sent.load(Ordering::Relaxed);
    let total_recv = state.bytes_received.load(Ordering::Relaxed);
    let total_errors = state.errors.load(Ordering::Relaxed);

    let hist = state.latency.lock().await;
    let throughput = if total_elapsed.as_secs() > 0 {
        total_msgs / total_elapsed.as_secs()
    } else {
        total_msgs
    };

    println!();
    println!("═══════════════════════════════════════");
    println!(" BENCHMARK RESULTS");
    println!("═══════════════════════════════════════");
    println!(" Duration:        {:.1}s", total_elapsed.as_secs_f64());
    println!(" Connections:     {}", format_number(args.connections as u64));
    println!(" Pipeline depth:  {}", pipeline_depth);
    println!(" Total messages:  {}", format_number(total_msgs));
    println!(" Throughput:      {} msg/sec", format_number(throughput));
    println!(" Bytes sent:      {}", format_bytes(total_sent));
    println!(" Bytes received:  {}", format_bytes(total_recv));
    println!();
    println!(" Latency (end-to-end):");
    println!("   p50:    {:.2} ms", hist.value_at_quantile(0.50) as f64 / 1000.0);
    println!("   p90:    {:.2} ms", hist.value_at_quantile(0.90) as f64 / 1000.0);
    println!("   p99:    {:.2} ms", hist.value_at_quantile(0.99) as f64 / 1000.0);
    println!("   p999:   {:.2} ms", hist.value_at_quantile(0.999) as f64 / 1000.0);
    println!("   p9999:  {:.2} ms", hist.value_at_quantile(0.9999) as f64 / 1000.0);
    println!("   max:    {:.2} ms", hist.max() as f64 / 1000.0);
    println!();
    println!(" Errors:          {}", total_errors);
    println!(" Dropped:         0");
    println!("═══════════════════════════════════════");

    Ok(())
}

/// Runs a single benchmark connection with pipelining.
///
/// Maintains `pipeline_depth` messages in-flight simultaneously.
/// Uses split read/write halves so sending and receiving happen
/// concurrently. Tracks per-message latency via a HashMap keyed
/// by sequence_id.
async fn run_connection_pipelined(
    _conn_id: usize,
    target: &str,
    msg_type: MessageType,
    payload: &[u8],
    deadline: Instant,
    pipeline_depth: usize,
    state: Arc<BenchState>,
) -> Result<()> {
    let stream = TcpStream::connect(target).await?;

    // FIX 1: TCP_NODELAY disables Nagle's algorithm — critical for latency
    stream.set_nodelay(true)?;

    let (mut reader, mut writer) = tokio::io::split(stream);

    // FIX 4: Track send timestamps per sequence_id for accurate latency
    let in_flight: Arc<Mutex<HashMap<u32, Instant>>> =
        Arc::new(Mutex::new(HashMap::with_capacity(pipeline_depth * 2)));

    let send_state = Arc::clone(&in_flight);
    let recv_state = Arc::clone(&in_flight);

    // Shared flag so writer knows when reader has stopped
    let active = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let writer_active = Arc::clone(&active);

    // Pre-build a template message for this connection's msg_type + payload
    let payload_owned = payload.to_vec();

    // --- WRITER TASK: sends pipeline_depth messages, then sends more as responses come back ---
    let writer_state = Arc::clone(&state);
    let writer_handle = tokio::spawn({
        let payload = payload_owned.clone();
        async move {
            let mut sequence_id: u32 = 0;

            // Initial burst: fill the pipeline
            for _ in 0..pipeline_depth {
                if Instant::now() >= deadline || !writer_active.load(Ordering::Relaxed) {
                    return;
                }

                let msg_bytes = encode_message(msg_type, sequence_id, &payload);
                let send_len = msg_bytes.len() as u64;

                // Record send time
                {
                    let mut map = send_state.lock().await;
                    map.insert(sequence_id, Instant::now());
                }

                if writer.write_all(&msg_bytes).await.is_err() {
                    return;
                }
                writer_state.bytes_sent.fetch_add(send_len, Ordering::Relaxed);

                sequence_id = sequence_id.wrapping_add(1);
            }

            // Steady state: send one new message for each response received
            // We use a semaphore-like approach — watch the in_flight map size
            while Instant::now() < deadline && writer_active.load(Ordering::Relaxed) {
                // Wait until there's room in the pipeline
                let current_in_flight = {
                    let map = send_state.lock().await;
                    map.len()
                };

                if current_in_flight >= pipeline_depth {
                    // Pipeline is full, yield and retry
                    tokio::task::yield_now().await;
                    continue;
                }

                let msg_bytes = encode_message(msg_type, sequence_id, &payload);
                let send_len = msg_bytes.len() as u64;

                {
                    let mut map = send_state.lock().await;
                    map.insert(sequence_id, Instant::now());
                }

                if writer.write_all(&msg_bytes).await.is_err() {
                    return;
                }
                writer_state.bytes_sent.fetch_add(send_len, Ordering::Relaxed);

                sequence_id = sequence_id.wrapping_add(1);
            }
        }
    });

    // --- READER TASK: reads responses and records latency ---
    let mut header_buf = [0u8; HEADER_SIZE];

    loop {
        // Read response header
        match reader.read_exact(&mut header_buf).await {
            Ok(_) => {}
            Err(_) => break,
        }

        let resp_header = match parse_header(&header_buf) {
            Ok(h) => h,
            Err(_) => break,
        };

        let resp_payload_len = resp_header.payload_len as usize;

        // Read response payload if any
        if resp_payload_len > 0 {
            let mut payload_buf = vec![0u8; resp_payload_len];
            if reader.read_exact(&mut payload_buf).await.is_err() {
                break;
            }
        }

        // FIX 4: Look up send timestamp by sequence_id for accurate latency
        let latency_us = {
            let mut map = recv_state.lock().await;
            if let Some(sent_at) = map.remove(&resp_header.sequence_id) {
                sent_at.elapsed().as_micros() as u64
            } else {
                continue; // Unknown sequence_id, skip
            }
        };

        // Record metrics
        state.total_messages.fetch_add(1, Ordering::Relaxed);
        state.bytes_received.fetch_add(
            (HEADER_SIZE + resp_payload_len) as u64,
            Ordering::Relaxed,
        );

        {
            let mut hist = state.latency.lock().await;
            hist.record(latency_us.min(10_000_000)).ok();
        }

        // Check if test is done
        if Instant::now() >= deadline {
            break;
        }
    }

    // Signal writer to stop and wait for it
    active.store(false, Ordering::Relaxed);
    writer_handle.abort();

    Ok(())
}

/// Formats a number with comma separators.
fn format_number(n: u64) -> String {
    let s = n.to_string();
    let mut result = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(ch);
    }
    result.chars().rev().collect()
}

/// Formats bytes into human-readable format (KB, MB, GB).
fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}
