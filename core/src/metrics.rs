//! Real-time metrics collection with HDR histograms.
//!
//! Tracks connection counts, message throughput, byte counts, and
//! latency percentiles (p50 through p9999) using high-dynamic-range
//! histograms for accurate percentile estimation at any scale.

use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::info;

/// Real-time metrics collector for the engine.
///
/// All counters are atomic for lock-free updates from multiple threads.
/// The latency histogram is behind a `Mutex` but contention is minimized
/// since only processor worker threads record latency.
pub struct Metrics {
    /// Number of currently active connections.
    pub connections_active: AtomicU64,
    /// Total connections accepted since startup.
    pub connections_total: AtomicU64,
    /// Total messages received from clients.
    pub messages_received: AtomicU64,
    /// Total messages successfully processed by workers.
    pub messages_processed: AtomicU64,
    /// Total messages dropped due to full queue.
    pub messages_dropped: AtomicU64,
    /// Total bytes received from clients.
    pub bytes_received: AtomicU64,
    /// Total bytes sent to clients.
    pub bytes_sent: AtomicU64,
    /// Total parse or connection errors.
    pub errors: AtomicU64,
    /// HDR histogram tracking processing latency in microseconds.
    /// Range: 1–10,000,000 µs (1µs to 10s), 3 significant digits.
    pub latency_histogram: Mutex<Histogram<u64>>,
}

impl Metrics {
    /// Creates a new `Metrics` instance with all counters zeroed.
    pub fn new() -> Self {
        Self {
            connections_active: AtomicU64::new(0),
            connections_total: AtomicU64::new(0),
            messages_received: AtomicU64::new(0),
            messages_processed: AtomicU64::new(0),
            messages_dropped: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            bytes_sent: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            latency_histogram: Mutex::new(
                Histogram::new_with_bounds(1, 10_000_000, 3)
                    .expect("histogram params are valid"),
            ),
        }
    }

    /// Records a latency value in microseconds into the HDR histogram.
    pub fn record_latency_us(&self, latency_us: u64) {
        if let Ok(mut hist) = self.latency_histogram.lock() {
            // Clamp to histogram's max trackable value
            let clamped = latency_us.min(10_000_000);
            hist.record(clamped).ok();
        }
    }

    /// Takes a point-in-time snapshot of all metrics.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let hist = self.latency_histogram.lock().expect("histogram lock poisoned");

        MetricsSnapshot {
            connections_active: self.connections_active.load(Ordering::Relaxed),
            connections_total: self.connections_total.load(Ordering::Relaxed),
            messages_received: self.messages_received.load(Ordering::Relaxed),
            messages_processed: self.messages_processed.load(Ordering::Relaxed),
            messages_dropped: self.messages_dropped.load(Ordering::SeqCst),
            bytes_received: self.bytes_received.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            p50_us: hist.value_at_quantile(0.50),
            p90_us: hist.value_at_quantile(0.90),
            p99_us: hist.value_at_quantile(0.99),
            p999_us: hist.value_at_quantile(0.999),
            p9999_us: hist.value_at_quantile(0.9999),
            max_us: hist.max(),
            total_count: hist.len(),
        }
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// A point-in-time snapshot of all engine metrics.
#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    /// Currently active connections.
    pub connections_active: u64,
    /// Total connections since startup.
    pub connections_total: u64,
    /// Total messages received.
    pub messages_received: u64,
    /// Total messages processed.
    pub messages_processed: u64,
    /// Total messages dropped.
    pub messages_dropped: u64,
    /// Total bytes received.
    pub bytes_received: u64,
    /// Total bytes sent.
    pub bytes_sent: u64,
    /// Total errors.
    pub errors: u64,
    /// 50th percentile latency in microseconds.
    pub p50_us: u64,
    /// 90th percentile latency in microseconds.
    pub p90_us: u64,
    /// 99th percentile latency in microseconds.
    pub p99_us: u64,
    /// 99.9th percentile latency in microseconds.
    pub p999_us: u64,
    /// 99.99th percentile latency in microseconds.
    pub p9999_us: u64,
    /// Maximum observed latency in microseconds.
    pub max_us: u64,
    /// Total latency samples recorded.
    pub total_count: u64,
}

impl MetricsSnapshot {
    /// Serializes the snapshot to a JSON string for the stat response.
    pub fn to_json(&self) -> String {
        format!(
            concat!(
                "{{",
                "\"connections_active\":{},",
                "\"connections_total\":{},",
                "\"messages_received\":{},",
                "\"messages_processed\":{},",
                "\"messages_dropped\":{},",
                "\"bytes_received\":{},",
                "\"bytes_sent\":{},",
                "\"errors\":{},",
                "\"p50_us\":{},",
                "\"p90_us\":{},",
                "\"p99_us\":{},",
                "\"p999_us\":{},",
                "\"p9999_us\":{},",
                "\"max_us\":{}",
                "}}"
            ),
            self.connections_active,
            self.connections_total,
            self.messages_received,
            self.messages_processed,
            self.messages_dropped,
            self.bytes_received,
            self.bytes_sent,
            self.errors,
            self.p50_us,
            self.p90_us,
            self.p99_us,
            self.p999_us,
            self.p9999_us,
            self.max_us,
        )
    }
}

/// Spawns a background Tokio task that prints a metrics summary every second.
///
/// Output format:
/// ```text
/// [T+00:00:05] conns=1024 msg/s=487,231 p50=0.21ms p99=0.87ms p999=1.2ms dropped=0
/// ```
pub fn spawn_metrics_reporter(metrics: Arc<Metrics>) -> tokio::task::JoinHandle<()> {
    let start = Instant::now();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let mut prev_processed: u64 = 0;

        loop {
            interval.tick().await;

            let elapsed = start.elapsed();
            let snap = metrics.snapshot();

            let msgs_per_sec = snap.messages_processed.saturating_sub(prev_processed);
            prev_processed = snap.messages_processed;

            let secs = elapsed.as_secs();
            let hours = secs / 3600;
            let mins = (secs % 3600) / 60;
            let s = secs % 60;

            info!(
                "[T+{:02}:{:02}:{:02}] conns={} msg/s={} p50={:.2}ms p99={:.2}ms p999={:.2}ms dropped={}",
                hours,
                mins,
                s,
                snap.connections_active,
                format_number(msgs_per_sec),
                snap.p50_us as f64 / 1000.0,
                snap.p99_us as f64 / 1000.0,
                snap.p999_us as f64 / 1000.0,
                snap.messages_dropped,
            );
        }
    })
}

/// Formats a number with comma separators for readability.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_new_all_zero() {
        let m = Metrics::new();
        let snap = m.snapshot();
        assert_eq!(snap.connections_active, 0);
        assert_eq!(snap.messages_received, 0);
        assert_eq!(snap.messages_processed, 0);
        assert_eq!(snap.messages_dropped, 0);
        assert_eq!(snap.p50_us, 0);
        assert_eq!(snap.p99_us, 0);
    }

    #[test]
    fn test_record_latency_and_snapshot() {
        let m = Metrics::new();

        // Record 1000 samples at 100µs
        for _ in 0..1000 {
            m.record_latency_us(100);
        }
        // Record 10 samples at 5000µs (outliers)
        for _ in 0..10 {
            m.record_latency_us(5000);
        }

        let snap = m.snapshot();
        assert_eq!(snap.total_count, 1010);
        // p50 should be around 100µs
        assert!(snap.p50_us <= 110, "p50 should be ~100, got {}", snap.p50_us);
        // p99 should still be around 100µs (outliers are top 1%)
        assert!(snap.p99_us <= 200, "p99 should be ~100, got {}", snap.p99_us);
    }

    #[test]
    fn test_atomic_counters_increment() {
        let m = Metrics::new();

        m.connections_active.fetch_add(5, Ordering::Relaxed);
        m.connections_total.fetch_add(10, Ordering::Relaxed);
        m.messages_received.fetch_add(100, Ordering::Relaxed);
        m.bytes_received.fetch_add(4096, Ordering::Relaxed);

        let snap = m.snapshot();
        assert_eq!(snap.connections_active, 5);
        assert_eq!(snap.connections_total, 10);
        assert_eq!(snap.messages_received, 100);
        assert_eq!(snap.bytes_received, 4096);
    }

    #[test]
    fn test_snapshot_to_json() {
        let m = Metrics::new();
        m.connections_active.fetch_add(42, Ordering::Relaxed);
        m.messages_processed.fetch_add(1000, Ordering::Relaxed);

        let json = m.snapshot().to_json();
        assert!(json.contains("\"connections_active\":42"));
        assert!(json.contains("\"messages_processed\":1000"));
    }

    #[test]
    fn test_format_number() {
        assert_eq!(format_number(0), "0");
        assert_eq!(format_number(999), "999");
        assert_eq!(format_number(1000), "1,000");
        assert_eq!(format_number(1_000_000), "1,000,000");
        assert_eq!(format_number(487_231), "487,231");
    }

    #[test]
    fn test_record_latency_clamped() {
        let m = Metrics::new();
        // Record a value larger than max — should be clamped to 10,000,000
        m.record_latency_us(99_999_999);
        let snap = m.snapshot();
        assert_eq!(snap.total_count, 1);
        // The value is clamped before recording, so it should be at most
        // the histogram's max trackable value (10,000,000) plus bucket rounding
        assert!(snap.max_us <= 10_100_000, "max_us={} should be near 10M", snap.max_us);
    }
}
