//! # Engine Core
//!
//! A high-performance TCP event processing engine designed for sub-millisecond
//! p99 latency at 100K+ concurrent connections.
//!
//! ## Architecture
//!
//! The engine uses a pipeline architecture:
//! 1. **Server** — Tokio-based TCP listener accepts connections
//! 2. **Protocol** — Zero-copy binary message parser
//! 3. **Queue** — Lock-free bounded MPSC work queue
//! 4. **Processor** — Pure CPU worker threads consuming from the queue
//! 5. **Metrics** — Real-time HDR histogram latency and throughput tracking

use mimalloc::MiMalloc;

/// Global allocator set to mimalloc to reduce malloc jitter under high load.
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

pub mod metrics;
pub mod processor;
pub mod protocol;
pub mod queue;
pub mod server;
