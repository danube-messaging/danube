//! # Dispatcher Commands
//!
//! Internal command protocol for async communication between dispatcher public API and background event loop.
//!
//! Commands are sent via `mpsc::channel` from facade methods to the spawned task that manages
//! dispatcher state (consumers, pending messages). This enables single-threaded event loop
//! without complex synchronization.

use crate::consumer::Consumer;
use crate::message::{AckMessage, NackMessage};

/// Commands for internal dispatcher communication.
///
/// Sent from dispatcher public API to background event loop task via `mpsc::channel`.
///
/// ## Command Categories
///
/// **Consumer Management** (all dispatchers):
/// - `AddConsumer`, `RemoveConsumer`, `DisconnectAllConsumers`
///
#[derive(Debug)]
pub(super) enum DispatcherCommand {
    /// Register new consumer. Becomes active (exclusive) or joins round-robin (shared).
    AddConsumer(Consumer),

    /// Register a Key-Shared consumer with key filter patterns.
    /// Filters are glob patterns (e.g., "user-*", "eu-west-?").
    /// Empty filters = accept all keys from hash ring assignment.
    AddConsumerKeyShared(Consumer, Vec<String>),

    /// Unregister consumer by ID. Triggers failover if active consumer removed (exclusive).
    /// Pending messages are not lost - will be resent to another consumer.
    RemoveConsumer(u64),

    /// Gracefully disconnect all consumers. Used during subscription shutdown.
    ///
    /// `persist: true` saves checkpoints and flushes the cursor first (normal unload).
    /// `persist: false` writes nothing and stops all further progress writes. Used when
    /// this broker lost the topic to another owner and must not touch shared state.
    DisconnectAllConsumers {
        persist: bool,
    },

    MessageAcked(AckMessage),

    MessageNacked(NackMessage),

    /// Force immediate retry. `consumer_id` scopes retry to entries assigned
    /// to that consumer (shared dispatcher). Exclusive dispatchers ignore it
    /// and retry all entries.
    RetryNow {
        reason: Option<String>,
        consumer_id: Option<u64>,
    },

    PollAndDispatch,

    /// Flush the cursor now. The optional reply fires once the flush is done.
    FlushProgressNow(Option<tokio::sync::oneshot::Sender<()>>),

    ExtendVisibility {
        offset: u64,
        extension_ms: u64,
        reply: Option<tokio::sync::oneshot::Sender<Option<u64>>>,
    },

    ReportProgress {
        offset: u64,
        checkpoint: Vec<u8>,
        extension_ms: u64,
        reply: Option<tokio::sync::oneshot::Sender<bool>>,
    },

    CancelRoot {
        root_msg_id: String,
        reply: Option<tokio::sync::oneshot::Sender<u32>>,
    },

    /// Report the live state of the dispatch window (for `ExplainConsumerStall`).
    WindowStatus(tokio::sync::oneshot::Sender<WindowStatus>),

    /// Apply an updated failure policy to the running dispatcher and in-flight entries.
    UpdateFailurePolicy(crate::subscription::SubscriptionFailurePolicy),

    /// Update the maximum number of unacked messages in the dispatch window.
    UpdateMaxUnacked(usize),
}

/// Live state of a reliable dispatcher's window.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WindowStatus {
    /// Messages dispatched and awaiting an ack.
    pub(crate) in_flight: usize,
    /// At least one in-flight message is past its ack deadline.
    pub(crate) ack_timeout_pending: bool,
    /// Live unacknowledged backlog computed by the dispatcher engine.
    pub(crate) lag_messages: u64,
}
