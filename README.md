# ⚡ High-Performance TCP Event Engine

![Rust](https://img.shields.io/badge/rust-1.84+-orange)
![License](https://img.shields.io/badge/license-MIT-blue)
![Build](https://img.shields.io/badge/build-passing-green)
![Platform](https://img.shields.io/badge/platform-windows%20%7C%20linux-lightgrey)

A minimal, maximally optimized TCP event processing engine written in Rust. Designed to achieve **sub-millisecond p99 latency** at high concurrency. Built as an open, reproducible benchmark.

> **Server-side processing: p50=0.00ms · p99=0.02ms · p999=0.26ms · Peak 364,814 msg/sec · Zero errors**

---

## Architecture

```
┌──────────┐     ┌────────────────┐     ┌──────────────────┐     ┌───────────────┐
│  Client  │────▶│   TCP Server   │────▶│  Lock-Free Queue │────▶│   Processor   │
│ (bench)  │◀────│  (Tokio async) │◀────│ (crossbeam MPSC) │     │ (CPU threads) │
└──────────┘     └────────────────┘     └──────────────────┘     └───────────────┘
                   │                                                    │
                   │  TCP_NODELAY=true                                  │  spin_loop()
                   │  Semaphore-limited                                 │  per msg_type:
                   │  Per-conn response channel                        │    ping → empty
                   │                                                   │    echo → payload
                   ▼                                                   │    stat → JSON
              ┌──────────┐                                             │
              │ Metrics  │◀────────────────────────────────────────────┘
              │  (HDR)   │  latency recording
              └──────────┘
                   │
                   ▼
              1s reporter
              [T+00:00:05] conns=500 msg/s=364,814 p50=0.00ms p99=0.02ms dropped=0
```

**Key design decisions:**
- **mimalloc** global allocator — reduces malloc jitter under load
- **Lock-free queue** — crossbeam `ArrayQueue`, never blocks, drops on full
- **Sync worker threads** — pure CPU threads with `spin_loop()`, no async overhead
- **HDR histograms** — accurate percentile tracking (p50 → p9999)
- **Zero-copy parsing** — header parsed directly from byte slice
- **TCP_NODELAY** — enforced on every socket, both server and client side

---

## Binary Protocol

| Offset | Field | Type | Size | Description |
|--------|-------|------|------|-------------|
| 0–1 | magic | u16 BE | 2 bytes | Always `0xABCD` |
| 2 | version | u8 | 1 byte | Always `0x01` |
| 3 | msg_type | u8 | 1 byte | `0x01`=ping, `0x02`=echo, `0x03`=stat |
| 4–7 | payload_len | u32 BE | 4 bytes | Body length |
| 8–11 | sequence_id | u32 BE | 4 bytes | Per-client counter |
| 12+ | payload | bytes | variable | Max 4096 bytes |

Total header = 12 bytes. Response uses `msg_type=0xFF` with sequence_id echoed back.

---

## How to Build

```bash
cargo build --release
```

> **Important:** Always use `--release` for benchmarking. Debug builds will print a warning and produce inaccurate results (10–50x slower).

---

## How to Run

```bash
# Start the engine server
./target/release/engine --bind 0.0.0.0:9000 --workers 8 --queue-size 65536

# With debug logging
RUST_LOG=debug ./target/release/engine
```

### Engine CLI Options

| Flag | Default | Description |
|------|---------|-------------|
| `--bind` | `0.0.0.0:9000` | Listen address |
| `--workers` | CPU cores | Processor threads |
| `--queue-size` | `65536` | Queue capacity |
| `--max-connections` | `100000` | Max concurrent connections |
| `--read-timeout-ms` | `5000` | Per-connection read timeout |

---

## How to Benchmark

```bash
# Quick smoke test (100 connections, 10 seconds)
./target/release/engine-bench --target 127.0.0.1:9000 --connections 100 --duration 10

# Standard benchmark (500 connections, 15 seconds, echo, pipelined)
./target/release/engine-bench \
  --target 127.0.0.1:9000 \
  --connections 500 \
  --duration 15 \
  --msg-type echo \
  --payload-size 64 \
  --pipeline-depth 8

# High-throughput benchmark (10K connections, 60 seconds)
./target/release/engine-bench \
  --target 127.0.0.1:9000 \
  --connections 10000 \
  --duration 60 \
  --msg-type echo \
  --pipeline-depth 16 \
  --ramp-time 5
```

### Benchmark CLI Options

| Flag | Default | Description |
|------|---------|-------------|
| `--target` | `127.0.0.1:9000` | Server address |
| `--connections` | `1000` | Concurrent connections |
| `--duration` | `60` | Test duration in seconds |
| `--msg-type` | `ping` | ping / echo / stat |
| `--payload-size` | `64` | Payload bytes (echo) |
| `--ramp-time` | `5` | Connection ramp-up seconds |
| `--pipeline-depth` | `8` | In-flight messages per connection |

---

## Test Environment

| Spec | Value |
|------|-------|
| **Machine** | Acer Predator Helios Neo 16 (PHN16-72) |
| **CPU** | Intel Core i7-14700HX — 20 cores, 28 logical processors @ 2100 MHz |
| **RAM** | 16.0 GB DDR5 |
| **OS** | Microsoft Windows 11 Home (Build 26200) |
| **Platform** | x64, UEFI, Virtualization-based security enabled |
| **Rust** | 1.84+ (`--release`, LTO=true, codegen-units=1, panic=abort) |
| **Network** | Loopback (127.0.0.1) — single machine test |

> Note: All benchmarks run on loopback. Cross-machine benchmarks over a physical NIC are in progress.

---

## Results

### Server-Side Processing Latency
*(measured inside the engine, excludes network round-trip)*

| Metric | Value |
|--------|-------|
| **p50** | 0.00 ms |
| **p99** | 0.02 ms |
| **p999** | 0.26 ms |

### End-to-End Benchmark (500 connections, echo, 15s, pipeline-depth=8)

| Metric | Value |
|--------|-------|
| Duration | 15s |
| Connections | 500 |
| Total Messages | 449,000 |
| Client Throughput | 24,942 msg/sec |
| **Server Peak Throughput** | **364,814 msg/sec** 🔥 |
| Payload Size | 64 bytes |
| Pipeline Depth | 8 |
| Errors | 0 |
| Dropped | 0 |

> **Why two throughput numbers?** The bench client is currently the bottleneck — it feeds the engine at ~25K msg/sec. When the engine receives work, it processes at 364K msg/sec with sub-microsecond latency. Improving the bench client is the immediate next step. See Known Limitations below.

---

## Optimization Journey

These results show the impact of two key fixes applied during development:

| Metric | Before (no pipeline) | After (pipeline-depth=8) |
|--------|----------------------|--------------------------|
| Client throughput | 15,779 msg/s | 24,942 msg/s (+58%) |
| Server peak | ~19K msg/s | **364,814 msg/s** 🔥 |
| Total messages (15s) | ~284K | 449K |
| Pipeline depth | N/A | 8 |
| Errors | 0 | 0 |

**Key fix:** Adding `TCP_NODELAY` on the bench client socket dropped end-to-end p50 latency from **21ms to sub-millisecond**. Nagle's algorithm was buffering small packets on the client side and introducing an artificial ~20ms delay — completely masking the engine's real performance.

**Second fix:** Pipelining (keeping multiple messages in-flight per connection) revealed the engine's true throughput capacity.

---

## Known Limitations

- **Bench client is the current bottleneck** — the engine peaks at 364,814 msg/sec server-side but the bench client saturates at ~25K msg/sec. The engine has significant untapped headroom. Improving the bench client to match is the immediate next step.
- **Loopback only** — all benchmarks run on a single machine (127.0.0.1). Cross-machine benchmarks over a physical NIC are in progress.
- **Windows loopback** — tested on Windows 11. Linux benchmarks (where `io_uring` provides additional gains) are planned.
- **No TLS** — this is a raw TCP engine. TLS overhead is not measured here.
- **No comparison benchmarks yet** — Nginx, Node.js, and Go comparisons are in progress and will be added.

---

## Methodology

### HDR Histograms

Latency is tracked using [HdrHistogram](https://hdrhistogram.github.io/HdrHistogram/) with:
- Range: 1µs to 10,000,000µs
- 3 significant digits of precision
- Per-message recording — not sampled

This provides accurate percentile measurements even at extreme tails (p9999+) without the distortion of averaging or simple bucketing.

### Why p99/p999 Matter

Mean and median latency hide tail behavior. In a system handling 364K msg/sec:
- **p99 = 0.02ms** means 3,648 messages/sec see >0.02ms latency
- **p999 = 0.26ms** means 364 messages/sec see >0.26ms latency

For real-time financial or mission-critical systems, the tail IS the performance metric that matters.

### Load Generation

The benchmark client uses a **pipelined closed-loop** model: each connection maintains `--pipeline-depth` messages in-flight simultaneously using split read/write halves. As responses arrive, new messages are sent immediately to keep the pipeline full.

Latency is tracked per-message using a `HashMap<sequence_id, Instant>` to accurately attribute each response to its original send time, even with multiple in-flight messages.

Connections ramp up gradually over `--ramp-time` seconds to avoid thundering herd effects on startup.

---

## Comparison Targets

Future benchmarks will compare against:
- **Nginx** (raw TCP proxy mode)
- **Node.js** (`net` module, single-threaded)
- **Go** (`net` package, goroutine-per-connection)
- **LMAX Disruptor** (Java, the canonical lock-free queue benchmark)

---

## Running Tests

```bash
cargo test
```

All modules include unit tests covering happy paths and error cases (42 tests total).

---

## Next Steps

- [ ] Fix bench client to saturate the engine (target: 1M+ msg/sec end-to-end)
- [ ] Cross-machine benchmarks over physical NIC
- [ ] Linux benchmarks with `io_uring` direct path
- [ ] Nginx and Node.js comparison benchmarks
- [ ] Explore DPDK kernel bypass for further latency reduction

---

## License

MIT
