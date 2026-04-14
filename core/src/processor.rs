//! Message processing worker threads.
//!
//! Spawns N pure CPU threads (not Tokio tasks) that spin-loop on the
//! work queue, process messages by type, and send responses back
//! through per-connection channels.

use crate::metrics::Metrics;
use crate::protocol::{encode_response, MessageType};
use crate::queue::WorkQueue;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Instant;
use tracing::{debug, trace};

/// Manages the pool of processor worker threads.
pub struct Processor {
    /// Handles to the spawned worker threads.
    handles: Vec<JoinHandle<()>>,
}

impl Processor {
    /// Spawns `num_workers` processing threads that consume from the queue.
    ///
    /// Each worker runs a tight spin-loop using `std::hint::spin_loop()`
    /// when the queue is empty. Workers are pure synchronous threads —
    /// no async runtime is involved.
    ///
    /// # Arguments
    ///
    /// * `num_workers` — Number of threads to spawn (typically = CPU cores).
    /// * `queue` — The shared work queue to consume messages from.
    /// * `metrics` — The shared metrics collector for latency recording.
    pub fn spawn(num_workers: usize, queue: Arc<WorkQueue>, metrics: Arc<Metrics>) -> Self {
        let mut handles = Vec::with_capacity(num_workers);

        for worker_id in 0..num_workers {
            let q = Arc::clone(&queue);
            let m = Arc::clone(&metrics);

            let handle = thread::Builder::new()
                .name(format!("worker-{}", worker_id))
                .spawn(move || {
                    worker_loop(worker_id, &q, &m);
                })
                .unwrap_or_else(|e| panic!("failed to spawn worker-{}: {}", worker_id, e));

            handles.push(handle);
        }

        debug!("spawned {} processor worker threads", num_workers);

        Processor { handles }
    }

    /// Returns the number of worker threads.
    pub fn num_workers(&self) -> usize {
        self.handles.len()
    }

    /// Waits for all worker threads to finish.
    ///
    /// Note: workers run infinite loops — this will only return if the
    /// threads are otherwise terminated (e.g., process exit).
    pub fn join(self) {
        for handle in self.handles {
            let _ = handle.join();
        }
    }
}

/// The main loop for a single worker thread.
///
/// Spins on the queue, processes each message, and sends the response
/// back through the message's embedded channel.
fn worker_loop(worker_id: usize, queue: &WorkQueue, metrics: &Metrics) {
    debug!("worker-{} started", worker_id);

    loop {
        match queue.pop() {
            Some(queued_msg) => {
                let process_start = Instant::now();

                // Build response based on message type
                let response_bytes = match queued_msg.message.header.msg_type {
                    MessageType::Ping => {
                        // Ping → empty response
                        encode_response(queued_msg.message.header.sequence_id, &[])
                    }
                    MessageType::Echo => {
                        // Echo → same payload echoed back
                        encode_response(
                            queued_msg.message.header.sequence_id,
                            &queued_msg.message.payload,
                        )
                    }
                    MessageType::Stat => {
                        // Stat → JSON metrics snapshot as payload
                        let json = metrics.snapshot().to_json();
                        encode_response(
                            queued_msg.message.header.sequence_id,
                            json.as_bytes(),
                        )
                    }
                    MessageType::Response => {
                        // Servers don't process response messages — skip
                        trace!("worker-{}: ignoring response message", worker_id);
                        continue;
                    }
                };

                // Send response back to connection handler
                if queued_msg.response_tx.send(response_bytes).is_err() {
                    trace!("worker-{}: response channel closed (client disconnected)", worker_id);
                }

                // Record processing latency
                let latency_us = process_start.elapsed().as_micros() as u64;
                metrics.record_latency_us(latency_us);
                metrics.messages_processed.fetch_add(1, Ordering::Relaxed);

                // Also record end-to-end queue wait + processing latency
                let _total_latency_us = queued_msg.enqueued_at.elapsed().as_micros() as u64;
            }
            None => {
                // Queue is empty — spin-wait with a hint to the CPU
                std::hint::spin_loop();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{parse_message, Message, MessageHeader, MessageType};
    use crate::queue::QueuedMessage;
    use bytes::Bytes;
    use crossbeam::channel;
    use std::time::Instant;

    /// Helper: creates a QueuedMessage with a response channel.
    fn make_queued(msg_type: MessageType, seq: u32, payload: &[u8]) -> (QueuedMessage, channel::Receiver<Vec<u8>>) {
        let (tx, rx) = channel::unbounded();
        let qm = QueuedMessage {
            message: Message {
                header: MessageHeader {
                    msg_type,
                    payload_len: payload.len() as u32,
                    sequence_id: seq,
                },
                payload: Bytes::copy_from_slice(payload),
            },
            response_tx: tx,
            enqueued_at: Instant::now(),
        };
        (qm, rx)
    }

    #[test]
    fn test_process_ping_returns_empty_response() {
        let queue = Arc::new(WorkQueue::new(16));
        let metrics = Arc::new(Metrics::new());

        let (qm, rx) = make_queued(MessageType::Ping, 1, &[]);
        queue.push(qm);

        // Spawn one worker
        let q = Arc::clone(&queue);
        let m = Arc::clone(&metrics);
        let _handle = thread::spawn(move || worker_loop(0, &q, &m));

        // Wait for response
        let resp_bytes = rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("should receive response");

        let resp = parse_message(&resp_bytes).expect("should parse response");
        assert_eq!(resp.header.msg_type, MessageType::Response);
        assert_eq!(resp.header.sequence_id, 1);
        assert!(resp.payload.is_empty());
    }

    #[test]
    fn test_process_echo_returns_same_payload() {
        let queue = Arc::new(WorkQueue::new(16));
        let metrics = Arc::new(Metrics::new());

        let payload = b"echo test payload";
        let (qm, rx) = make_queued(MessageType::Echo, 42, payload);
        queue.push(qm);

        let q = Arc::clone(&queue);
        let m = Arc::clone(&metrics);
        let _handle = thread::spawn(move || worker_loop(0, &q, &m));

        let resp_bytes = rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("should receive response");

        let resp = parse_message(&resp_bytes).expect("should parse response");
        assert_eq!(resp.header.msg_type, MessageType::Response);
        assert_eq!(resp.header.sequence_id, 42);
        assert_eq!(&resp.payload[..], payload);
    }

    #[test]
    fn test_process_stat_returns_json() {
        let queue = Arc::new(WorkQueue::new(16));
        let metrics = Arc::new(Metrics::new());

        // Set some metrics values
        metrics.connections_active.fetch_add(5, Ordering::Relaxed);

        let (qm, rx) = make_queued(MessageType::Stat, 99, &[]);
        queue.push(qm);

        let q = Arc::clone(&queue);
        let m = Arc::clone(&metrics);
        let _handle = thread::spawn(move || worker_loop(0, &q, &m));

        let resp_bytes = rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("should receive response");

        let resp = parse_message(&resp_bytes).expect("should parse response");
        assert_eq!(resp.header.msg_type, MessageType::Response);

        let json = String::from_utf8(resp.payload.to_vec()).expect("should be valid UTF-8");
        assert!(json.contains("\"connections_active\":5"), "json = {}", json);
    }

    #[test]
    fn test_processor_spawn_creates_threads() {
        let queue = Arc::new(WorkQueue::new(16));
        let metrics = Arc::new(Metrics::new());

        let proc = Processor::spawn(4, queue, metrics);
        assert_eq!(proc.num_workers(), 4);
        // Don't join — workers run forever
    }
}
