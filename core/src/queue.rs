//! Lock-free bounded MPSC work queue for the event engine.
//!
//! Uses `crossbeam::queue::ArrayQueue` under the hood for a wait-free,
//! bounded multi-producer single-consumer channel. Messages that arrive
//! when the queue is full are dropped (never blocks).

use crate::protocol::Message;
use crossbeam::channel::Sender;
use crossbeam::queue::ArrayQueue;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// Default queue capacity — 65536 slots.
pub const DEFAULT_QUEUE_CAPACITY: usize = 65536;

/// A message bundled with its response channel and enqueue timestamp,
/// ready to be pushed into the work queue.
#[derive(Debug)]
pub struct QueuedMessage {
    /// The parsed protocol message.
    pub message: Message,
    /// Channel to send the response bytes back to the connection handler.
    pub response_tx: Sender<Vec<u8>>,
    /// Timestamp when the message was enqueued, for latency tracking.
    pub enqueued_at: Instant,
}

/// Atomic counters tracking queue throughput and health.
#[derive(Debug)]
pub struct QueueMetrics {
    /// Total number of messages successfully pushed.
    pub total_pushed: AtomicU64,
    /// Total number of messages successfully popped.
    pub total_popped: AtomicU64,
    /// Total number of messages dropped due to a full queue.
    /// Uses SeqCst ordering since drops are critical events.
    pub total_dropped: AtomicU64,
}

impl QueueMetrics {
    /// Creates a new `QueueMetrics` with all counters at zero.
    fn new() -> Self {
        Self {
            total_pushed: AtomicU64::new(0),
            total_popped: AtomicU64::new(0),
            total_dropped: AtomicU64::new(0),
        }
    }

    /// Returns the current approximate queue depth (pushed - popped).
    pub fn current_depth(&self) -> u64 {
        let pushed = self.total_pushed.load(Ordering::Relaxed);
        let popped = self.total_popped.load(Ordering::Relaxed);
        pushed.saturating_sub(popped)
    }
}

/// A bounded, lock-free multi-producer single-consumer work queue.
///
/// Messages are pushed by connection handlers and popped by processor
/// worker threads. If the queue is full, new messages are dropped
/// (the producer is never blocked).
#[derive(Debug)]
pub struct WorkQueue {
    /// The underlying lock-free bounded queue.
    inner: Arc<ArrayQueue<QueuedMessage>>,
    /// Shared metrics counters.
    metrics: Arc<QueueMetrics>,
    /// The configured capacity.
    capacity: usize,
}

impl WorkQueue {
    /// Creates a new `WorkQueue` with the given capacity.
    ///
    /// # Panics
    ///
    /// Panics if `capacity` is zero.
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(ArrayQueue::new(capacity)),
            metrics: Arc::new(QueueMetrics::new()),
            capacity,
        }
    }

    /// Attempts to push a message into the queue.
    ///
    /// Returns `true` if the message was enqueued successfully.
    /// Returns `false` if the queue is full — the message is dropped
    /// and the dropped counter is incremented.
    pub fn push(&self, msg: QueuedMessage) -> bool {
        match self.inner.push(msg) {
            Ok(()) => {
                self.metrics.total_pushed.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(_) => {
                // Queue is full — drop the message, never block
                self.metrics.total_dropped.fetch_add(1, Ordering::SeqCst);
                false
            }
        }
    }

    /// Attempts to pop a message from the queue.
    ///
    /// Returns `Some(msg)` if a message was available, `None` otherwise.
    pub fn pop(&self) -> Option<QueuedMessage> {
        self.inner.pop().map(|msg| {
            self.metrics.total_popped.fetch_add(1, Ordering::Relaxed);
            msg
        })
    }

    /// Returns a reference to the queue metrics.
    pub fn metrics(&self) -> &Arc<QueueMetrics> {
        &self.metrics
    }

    /// Returns the configured capacity of the queue.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns `true` if the queue is currently empty.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Returns the current number of items in the queue.
    pub fn len(&self) -> usize {
        self.inner.len()
    }
}

impl Clone for WorkQueue {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            metrics: Arc::clone(&self.metrics),
            capacity: self.capacity,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{MessageHeader, MessageType};
    use bytes::Bytes;

    /// Helper: creates a dummy QueuedMessage for testing.
    fn dummy_queued_msg(seq: u32) -> QueuedMessage {
        let (tx, _rx) = crossbeam::channel::unbounded();
        QueuedMessage {
            message: Message {
                header: MessageHeader {
                    msg_type: MessageType::Ping,
                    payload_len: 0,
                    sequence_id: seq,
                },
                payload: Bytes::new(),
            },
            response_tx: tx,
            enqueued_at: Instant::now(),
        }
    }

    #[test]
    fn test_push_and_pop_single() {
        let queue = WorkQueue::new(16);
        assert!(queue.is_empty());

        let pushed = queue.push(dummy_queued_msg(1));
        assert!(pushed);
        assert_eq!(queue.len(), 1);

        let msg = queue.pop().expect("should pop one message");
        assert_eq!(msg.message.header.sequence_id, 1);
        assert!(queue.is_empty());
    }

    #[test]
    fn test_push_until_full_then_drops() {
        let capacity = 4;
        let queue = WorkQueue::new(capacity);

        // Fill the queue
        for i in 0..capacity {
            assert!(queue.push(dummy_queued_msg(i as u32)));
        }
        assert_eq!(queue.len(), capacity);

        // Next push should fail and increment dropped counter
        let dropped = queue.push(dummy_queued_msg(100));
        assert!(!dropped);
        assert_eq!(queue.metrics().total_dropped.load(Ordering::SeqCst), 1);
        assert_eq!(queue.len(), capacity); // still at capacity
    }

    #[test]
    fn test_pop_empty_returns_none() {
        let queue = WorkQueue::new(8);
        assert!(queue.pop().is_none());
        assert_eq!(queue.metrics().total_popped.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_metrics_counters() {
        let queue = WorkQueue::new(8);

        queue.push(dummy_queued_msg(1));
        queue.push(dummy_queued_msg(2));
        queue.push(dummy_queued_msg(3));

        assert_eq!(queue.metrics().total_pushed.load(Ordering::Relaxed), 3);
        assert_eq!(queue.metrics().current_depth(), 3);

        queue.pop();
        queue.pop();

        assert_eq!(queue.metrics().total_popped.load(Ordering::Relaxed), 2);
        assert_eq!(queue.metrics().current_depth(), 1);
    }

    #[test]
    fn test_fifo_ordering() {
        let queue = WorkQueue::new(16);
        for i in 0..5 {
            queue.push(dummy_queued_msg(i));
        }

        for i in 0..5 {
            let msg = queue.pop().expect("should have message");
            assert_eq!(msg.message.header.sequence_id, i);
        }
    }

    #[test]
    fn test_clone_shares_state() {
        let queue1 = WorkQueue::new(16);
        let queue2 = queue1.clone();

        queue1.push(dummy_queued_msg(42));
        let msg = queue2.pop().expect("clone should share underlying queue");
        assert_eq!(msg.message.header.sequence_id, 42);
    }

    #[test]
    fn test_capacity_returns_configured_value() {
        let queue = WorkQueue::new(1024);
        assert_eq!(queue.capacity(), 1024);
    }

    #[test]
    fn test_multiple_drops_counted() {
        let queue = WorkQueue::new(1);
        queue.push(dummy_queued_msg(0)); // fills the queue

        for _ in 0..10 {
            queue.push(dummy_queued_msg(99));
        }

        assert_eq!(queue.metrics().total_dropped.load(Ordering::SeqCst), 10);
    }
}
