//! TCP server with Tokio-based connection handling.
//!
//! Accepts TCP connections, reads binary protocol messages, pushes them
//! to the work queue, and writes responses back to clients. Uses a
//! semaphore to enforce the maximum connection limit.

use crate::metrics::Metrics;
use crate::protocol::{parse_message, HEADER_SIZE};
use crate::queue::{QueuedMessage, WorkQueue};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tracing::{debug, error, info, warn};

/// Configuration for the TCP server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Address to bind the listener to.
    pub bind_addr: SocketAddr,
    /// Maximum number of concurrent connections.
    pub max_connections: usize,
    /// Read timeout in milliseconds per connection.
    pub read_timeout_ms: u64,
    /// Number of processor worker threads (informational, set elsewhere).
    pub worker_threads: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:9000".parse().expect("valid default addr"),
            max_connections: 100_000,
            read_timeout_ms: 5000,
            worker_threads: num_cpus(),
        }
    }
}

/// Returns the number of available CPU cores.
pub fn num_cpus() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
}

/// The TCP event engine server.
pub struct Server {
    /// Server configuration.
    config: ServerConfig,
    /// Shared work queue for dispatching messages to processors.
    queue: Arc<WorkQueue>,
    /// Shared metrics collector.
    metrics: Arc<Metrics>,
}

impl Server {
    /// Creates a new `Server` instance.
    pub fn new(config: ServerConfig, queue: Arc<WorkQueue>, metrics: Arc<Metrics>) -> Self {
        Server {
            config,
            queue,
            metrics,
        }
    }

    /// Starts the TCP listener and begins accepting connections.
    ///
    /// This function runs indefinitely. Each accepted connection is
    /// handled in its own Tokio task.
    ///
    /// # Errors
    ///
    /// Returns an error if the TCP listener cannot bind to the configured address.
    pub async fn run(&self) -> anyhow::Result<()> {
        let listener = TcpListener::bind(self.config.bind_addr).await?;
        info!("engine listening on {}", self.config.bind_addr);

        // Semaphore enforces the max connections limit
        let sem = Arc::new(Semaphore::new(self.config.max_connections));

        loop {
            let (stream, peer_addr) = match listener.accept().await {
                Ok(conn) => conn,
                Err(e) => {
                    error!("failed to accept connection: {}", e);
                    continue;
                }
            };

            // Try to acquire a semaphore permit
            let permit = match Arc::clone(&sem).try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => {
                    // At connection limit — send error byte and close
                    warn!("connection limit reached, rejecting {}", peer_addr);
                    let mut s = stream;
                    let _ = s.write_all(&[0xFF]).await;
                    let _ = s.shutdown().await;
                    continue;
                }
            };

            // Configure the socket for low latency
            if let Err(e) = configure_socket(&stream) {
                debug!("socket config warning for {}: {}", peer_addr, e);
            }

            self.metrics.connections_active.fetch_add(1, Ordering::Relaxed);
            self.metrics.connections_total.fetch_add(1, Ordering::Relaxed);

            let queue = Arc::clone(&self.queue);
            let metrics = Arc::clone(&self.metrics);
            let read_timeout_ms = self.config.read_timeout_ms;

            tokio::spawn(async move {
                debug!("accepted connection from {}", peer_addr);

                if let Err(e) = handle_connection(stream, peer_addr, queue, metrics.clone(), read_timeout_ms).await {
                    debug!("connection {} closed: {}", peer_addr, e);
                }

                metrics.connections_active.fetch_sub(1, Ordering::Relaxed);
                drop(permit); // release semaphore slot
                debug!("connection {} dropped", peer_addr);
            });
        }
    }
}

/// Configures a TCP socket for low-latency operation.
fn configure_socket(stream: &TcpStream) -> anyhow::Result<()> {
    let sock_ref = socket2::SockRef::from(stream);
    // TCP_NODELAY = true — disable Nagle's algorithm for minimal latency
    sock_ref.set_nodelay(true)?;
    Ok(())
}

/// Handles a single client connection.
///
/// Reads messages in a loop: first the 12-byte header, then the payload.
/// Each message is pushed to the work queue with a response channel.
/// Waits for the processor's response and writes it back to the client.
async fn handle_connection(
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    queue: Arc<WorkQueue>,
    metrics: Arc<Metrics>,
    read_timeout_ms: u64,
) -> anyhow::Result<()> {
    // Per-connection response channel
    let (resp_tx, resp_rx) = crossbeam::channel::unbounded::<Vec<u8>>();

    let mut header_buf = [0u8; HEADER_SIZE];
    let read_timeout = std::time::Duration::from_millis(read_timeout_ms);

    loop {
        // Read exactly 12 header bytes with timeout
        match tokio::time::timeout(
            tokio::time::Duration::from_millis(read_timeout_ms),
            stream.read_exact(&mut header_buf),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                // Connection closed or read error
                return Err(anyhow::anyhow!("read header: {}", e));
            }
            Err(_) => {
                // Timeout
                return Err(anyhow::anyhow!("read timeout after {}ms", read_timeout_ms));
            }
        }

        // Parse header to get payload length
        let header = match crate::protocol::parse_header(&header_buf) {
            Ok(h) => h,
            Err(e) => {
                metrics.errors.fetch_add(1, Ordering::Relaxed);
                error!("parse error from {}: {}", peer_addr, e);
                return Err(anyhow::anyhow!("parse error: {}", e));
            }
        };

        // Read payload
        let payload_len = header.payload_len as usize;
        let mut payload_buf = vec![0u8; payload_len];

        if payload_len > 0 {
            match tokio::time::timeout(
                tokio::time::Duration::from_millis(read_timeout_ms),
                stream.read_exact(&mut payload_buf),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    return Err(anyhow::anyhow!("read payload: {}", e));
                }
                Err(_) => {
                    return Err(anyhow::anyhow!("payload read timeout"));
                }
            }
        }

        // Build complete message buffer and parse
        let mut full_buf = Vec::with_capacity(HEADER_SIZE + payload_len);
        full_buf.extend_from_slice(&header_buf);
        full_buf.extend_from_slice(&payload_buf);

        let total_bytes = full_buf.len() as u64;
        metrics.bytes_received.fetch_add(total_bytes, Ordering::Relaxed);
        metrics.messages_received.fetch_add(1, Ordering::Relaxed);

        let message = match parse_message(&full_buf) {
            Ok(msg) => msg,
            Err(e) => {
                metrics.errors.fetch_add(1, Ordering::Relaxed);
                error!("message parse error from {}: {}", peer_addr, e);
                return Err(anyhow::anyhow!("message parse error: {}", e));
            }
        };

        // Enqueue the message for processing
        let queued = QueuedMessage {
            message,
            response_tx: resp_tx.clone(),
            enqueued_at: Instant::now(),
        };

        if !queue.push(queued) {
            metrics.messages_dropped.fetch_add(1, Ordering::SeqCst);
            warn!("queue full, dropped message from {}", peer_addr);
            continue;
        }

        // Wait for the response from the processor worker
        // Bridge sync crossbeam channel to async context
        let rx = resp_rx.clone();
        let response_bytes = match tokio::task::spawn_blocking(move || {
            rx.recv_timeout(read_timeout)
        })
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => {
                return Err(anyhow::anyhow!("response timeout from processor"));
            }
            Err(e) => {
                return Err(anyhow::anyhow!("spawn_blocking join error: {}", e));
            }
        };

        // Write response back to client
        let resp_len = response_bytes.len() as u64;
        if let Err(e) = stream.write_all(&response_bytes).await {
            return Err(anyhow::anyhow!("write response: {}", e));
        }

        metrics.bytes_sent.fetch_add(resp_len, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_server_config_defaults() {
        let config = ServerConfig::default();
        assert_eq!(config.bind_addr.port(), 9000);
        assert_eq!(config.max_connections, 100_000);
        assert_eq!(config.read_timeout_ms, 5000);
        assert!(config.worker_threads >= 1);
    }

    #[test]
    fn test_num_cpus_returns_positive() {
        assert!(num_cpus() >= 1);
    }

    #[test]
    fn test_server_config_custom() {
        let config = ServerConfig {
            bind_addr: "127.0.0.1:8080".parse().unwrap(),
            max_connections: 500,
            read_timeout_ms: 3000,
            worker_threads: 2,
        };
        assert_eq!(config.bind_addr.port(), 8080);
        assert_eq!(config.max_connections, 500);
    }
}
