use anyhow::Result;
use danube_core::message::{MessageID, StreamMessage, ATTR_CHECKPOINT_B64};
use danube_core::storage::{StartPosition, TopicStream};
use futures::StreamExt;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::select;
use tokio::time::{Duration, Instant};

use crate::rate_limiter::RateLimiter;
use crate::resources::TopicResources;
use crate::subscription::{InitialPosition, SubscriptionFailurePolicy};
use crate::topic::TopicStore;

use super::pending_delivery::{CancelledRootsCache, PendingDelivery};

/// # SubscriptionEngine
///
/// Core component for **reliable message delivery** in durable subscriptions.
///
/// ## Overview
///
/// The SubscriptionEngine manages the stateful mechanics of at-least-once delivery:
/// - **Stream Management**: Polls messages from TopicStore-backed TopicStream (WAL → Cloud Storage)
/// - **Progress Tracking**: Persists subscription cursor (last acked offset) to metadata store
/// - **Lag Detection**: Monitors subscription position relative to WAL head
/// - **Rate Limiting**: Optional throttling of message dispatch for flow control
/// - **Failure Policy**: Single authority for applying retry limits, backoff, and poison handling
///
/// ## Architecture
///
/// ```text
/// Topic WAL → TopicStream → SubscriptionEngine → Reliable Dispatcher → Consumer
///                              ├─ ack tracking       ├─ consumer mgmt
///                              ├─ failure policy     ├─ dispatch loop
///                              └─ cursor mgmt        └─ metrics
///                                   ↓                     ↓
///                            TopicResources         poison_handler
///                            (metadata)             (DLQ/Drop/Block)
/// ```
///
/// ## Responsibility Boundary
///
/// - **SubscriptionEngine**: Stream polling, progress persistence, lag detection,
///   **failure-aware message lifecycle** (nack/ack-timeout/skip decisions using failure policy)
/// - **Reliable Dispatcher**: Consumer management, dispatch loop, metrics emission
/// - **PendingDelivery**: Per-message delivery state (attempt count, status, timers)
/// - **poison_handler**: Terminal handling for retry-exhausted messages (DLQ, Drop, Block)
/// - **TopicStore**: WAL access, stream creation
/// - **TopicResources**: Metadata persistence (subscription cursor storage)
///
/// ## Usage Pattern
///
/// ```rust,ignore
/// // 1. Create engine (reliable dispatcher owns this)
/// let engine = SubscriptionEngine::new_with_progress(
///     "my-subscription".to_string(),
///     "/my/topic".to_string(),
///     topic_store,
///     topic_resources,
///     Duration::from_secs(5), // flush interval
///     Some(rate_limiter),
///     failure_policy,
/// );
///
/// // 2. Initialize stream (typically from persisted progress)
/// engine.init_stream_from_progress_or_initial_position().await?;
///
/// // 3. Poll messages (dispatcher loop)
/// if let Some(msg) = engine.poll_next().await? {
///     // dispatch to consumer...
/// }
///
/// // 4. Track acknowledgments
/// engine.on_acked(msg_id).await?;
///
/// // 5. Handle failures (engine applies failure policy)
/// engine.on_nacked(&mut pending, reason, delay_ms); // retry or exhaust
/// engine.on_ack_timed_out(&mut pending);             // retry or exhaust
/// engine.skip_poisoned(msg_id).await?;               // DLQ/Drop cursor advance
///
/// // 6. Check lag (heartbeat)
/// if engine.has_lag() {
///     // trigger dispatch...
/// }
/// ```
pub(crate) struct SubscriptionEngine {
    /// Subscription name (for metadata lookups)
    pub(crate) _subscription_name: String,

    /// Topic name (required for progress persistence)
    pub(crate) topic_name: Option<String>,

    /// Reference to the topic's storage (WAL-backed)
    pub(crate) topic_store: Arc<TopicStore>,

    /// Active stream for reading messages from the topic
    /// Created via `init_stream_*` methods
    pub(crate) stream: Option<TopicStream>,

    /// Metadata store for persisting subscription progress (cursor)
    /// Used by durable subscriptions to survive broker restarts
    pub(crate) progress_resources: Option<TopicResources>,

    /// Last acknowledged offset (consumer confirmed delivery)
    /// This is the subscription's "cursor" - used for lag detection and persistence
    pub(crate) last_acked: Option<u64>,

    /// First offset this subscription reads (its saved start, or the head for a new
    /// subscription). Before the first ack, lag is measured from here.
    pub(crate) start_offset: Option<u64>,

    /// Dirty flag indicating cursor needs to be flushed to metadata
    /// Set on ack, cleared after successful flush
    pub(crate) dirty: bool,

    /// Timestamp of last progress flush to metadata
    /// Used for debounced persistence (avoids metadata write on every ack)
    pub(crate) last_flush_at: Instant,

    /// Interval for debounced progress flushes (default: 5 seconds)
    /// Balances durability (frequent flushes) vs metadata load (infrequent flushes)
    pub(crate) sub_progress_flush_interval: Duration,

    /// Optional rate limiter for throttling message dispatch
    /// Used for flow control to prevent overwhelming consumers
    pub(crate) dispatch_rate_limiter: Option<std::sync::Arc<RateLimiter>>,

    /// Failure policy governing retry limits, backoff, ack timeouts, and poison handling.
    /// The engine is the single authority that applies this policy to message lifecycle events.
    pub(crate) failure_policy: SubscriptionFailurePolicy,

    /// Maximum unacked messages in the dispatch window (pipelining depth).
    /// Stored separately from failure_policy; set from Subscription.max_unacked_messages.
    pub(crate) max_unacked_messages: usize,

    /// Shared per-topic cache of cancelled root/parent task IDs.
    pub(crate) cancelled_roots: Arc<CancelledRootsCache>,

    /// Checkpoints restored from metadata storage on stream initialization, keyed by offset.
    pub(crate) restored_checkpoints: HashMap<u64, String>,

    /// Where to start when the subscription has no saved position (a new subscription).
    pub(crate) initial_position: InitialPosition,
}

impl SubscriptionEngine {
    /// Create a basic SubscriptionEngine without progress tracking.
    ///
    /// Used primarily for testing. Production code should use `new_with_progress()`.
    ///
    /// # Arguments
    ///
    /// * `subscription_name` - Name of the subscription
    /// * `topic_store` - Reference to the topic's storage (WAL-backed)
    pub(crate) fn new(subscription_name: String, topic_store: Arc<TopicStore>) -> Self {
        Self {
            _subscription_name: subscription_name,
            topic_name: None,
            topic_store,
            stream: None,
            progress_resources: None,
            last_acked: None,
            start_offset: None,
            dirty: false,
            last_flush_at: Instant::now(),
            sub_progress_flush_interval: Duration::from_secs(5),
            dispatch_rate_limiter: None,
            failure_policy: SubscriptionFailurePolicy::default(),
            max_unacked_messages: 10,
            cancelled_roots: Arc::new(CancelledRootsCache::new()),
            restored_checkpoints: HashMap::new(),
            initial_position: InitialPosition::Latest,
        }
    }

    /// Where to start if the subscription has no saved position yet.
    pub(crate) fn with_initial_position(mut self, initial_position: InitialPosition) -> Self {
        self.initial_position = initial_position;
        self
    }

    pub(crate) fn with_cancelled_roots(
        mut self,
        cancelled_roots: Arc<CancelledRootsCache>,
    ) -> Self {
        self.cancelled_roots = cancelled_roots;
        self
    }

    pub(crate) fn should_skip_message(&self, msg: &StreamMessage) -> bool {
        self.cancelled_roots.is_cancelled(msg)
    }

    pub(crate) async fn load_restored_checkpoints(&mut self) {
        if let (Some(topic), Some(res)) =
            (self.topic_name.as_deref(), self.progress_resources.as_ref())
        {
            if let Ok(checkpoints) = res
                .get_subscription_checkpoints(&self._subscription_name, topic)
                .await
            {
                self.restored_checkpoints = checkpoints;
            }
        }
    }

    pub(crate) async fn save_checkpoints(&mut self, active: BTreeMap<u64, String>) {
        if let (Some(topic), Some(res)) =
            (self.topic_name.clone(), self.progress_resources.as_ref())
        {
            let mut merged = self.restored_checkpoints.clone();
            merged.extend(active);
            let _ = res
                .set_subscription_checkpoints(&self._subscription_name, &topic, &merged)
                .await;
        }
    }

    /// Create a SubscriptionEngine with progress tracking and optional rate limiting.
    ///
    /// This is the standard constructor for durable subscriptions.
    ///
    /// # Arguments
    ///
    /// * `subscription_name` - Name of the subscription (for metadata lookups)
    /// * `topic_name` - Name of the topic
    /// * `topic_store` - Reference to the topic's storage
    /// * `progress_resources` - Metadata store for persisting cursor
    /// * `sub_progress_flush_interval` - Debounce interval for cursor persistence (typically 5s)
    /// * `limiter` - Optional rate limiter for throttling dispatch
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let engine = SubscriptionEngine::new_with_progress(
    ///     "my-sub".to_string(),
    ///     "/my/topic".to_string(),
    ///     topic_store,
    ///     topic_resources,
    ///     Duration::from_secs(5),
    ///     None,
    /// );
    /// ```
    pub(crate) fn new_with_progress(
        subscription_name: String,
        topic_name: String,
        topic_store: Arc<TopicStore>,
        progress_resources: TopicResources,
        sub_progress_flush_interval: Duration,
        limiter: Option<std::sync::Arc<RateLimiter>>,
        failure_policy: SubscriptionFailurePolicy,
        max_unacked_messages: usize,
    ) -> Self {
        let mut s = Self::new(subscription_name, topic_store);
        s.topic_name = Some(topic_name);
        s.progress_resources = Some(progress_resources);
        s.sub_progress_flush_interval = sub_progress_flush_interval;
        s.dispatch_rate_limiter = limiter;
        s.failure_policy = failure_policy;
        s.max_unacked_messages = max_unacked_messages;
        s
    }

    /// Initialize the message stream from the **persisted cursor**, or from the
    /// subscription's initial position if none exists.
    ///
    /// This is the standard initialization for durable subscriptions:
    /// 1. Check metadata for persisted cursor (last acked offset)
    /// 2. If found, create stream starting at `cursor + 1`
    /// 3. If not found, it is a new subscription: start at the WAL head (`Latest`) or at
    ///    the oldest retained offset (`Earliest`, danube#263). Save that as the start
    ///    position and read from that offset (never from the live channel, which drops
    ///    messages on lag)
    ///
    /// Ensures subscriptions survive broker restarts without message loss.
    ///
    /// # Returns
    ///
    /// `Ok(())` on successful stream creation, `Err` if TopicStore or metadata access fails.
    pub(crate) async fn init_stream_from_progress_or_initial_position(&mut self) -> Result<()> {
        self.load_restored_checkpoints().await;
        if let (Some(topic), Some(res)) =
            (self.topic_name.as_deref(), self.progress_resources.as_ref())
        {
            if let Ok(Some(start_offset)) = res
                .get_subscription_start_offset(&self._subscription_name, topic)
                .await
            {
                let stream = self
                    .topic_store
                    .create_reader(StartPosition::Offset(start_offset))
                    .await?;
                self.stream = Some(stream);
                self.start_offset = Some(start_offset);
                return Ok(());
            }
        }
        // New subscription: start at the WAL head, or at the oldest retained offset, and
        // persist that position right away. Otherwise a restart before the first flushed
        // ack would find no cursor and start at the new head, skipping everything
        // produced meanwhile.
        let start = match self.initial_position {
            InitialPosition::Latest => self.topic_store.current_offset(),
            InitialPosition::Earliest => self.topic_store.earliest_offset().await?,
        };
        if let (Some(topic), Some(res)) =
            (self.topic_name.as_deref(), self.progress_resources.as_ref())
        {
            if let Err(e) = res
                .set_subscription_start(&self._subscription_name, topic, start)
                .await
            {
                tracing::warn!(
                    subscription = %self._subscription_name,
                    topic = %topic,
                    error = %e,
                    "failed to persist initial subscription position"
                );
            }
        }
        // Read from that offset, not from the live channel: an offset reader refills
        // from the WAL when the subscriber falls behind, so no message is skipped
        // (danube-messaging/danube#255).
        let stream = self
            .topic_store
            .create_reader(StartPosition::Offset(start))
            .await?;
        self.stream = Some(stream);
        self.start_offset = Some(start);
        Ok(())
    }

    /// Poll the next message from the topic stream.
    ///
    /// This is the core method for pulling messages from the WAL/cloud storage.
    ///
    /// # Rate Limiting (Reliable Pacing)
    ///
    /// If a rate limiter is configured and denies the request:
    /// - The method **waits and retries** (exponential backoff up to 100ms)
    /// - Does NOT return `None` immediately
    /// - Preserves reliability while providing smooth flow control
    ///
    /// # Returns
    ///
    /// - `Ok(Some(msg))` - Next message available and rate limit allows
    /// - `Ok(None)` - Stream exhausted (caught up with WAL)
    /// - `Err(_)` - Stream error
    ///
    /// # Usage in Dispatcher
    ///
    /// ```rust,ignore
    /// // Reliable dispatcher poll loop
    /// match engine.poll_next().await? {
    ///     Some(msg) => {
    ///         // dispatch to consumer
    ///     }
    ///     None => {
    ///         // caught up, wait for notification
    ///     }
    /// }
    /// ```
    pub(crate) async fn poll_next(&mut self) -> Result<Option<StreamMessage>> {
        let stream = match &mut self.stream {
            Some(s) => s,
            None => return Ok(None),
        };
        let mut backoff = Duration::from_millis(10);
        loop {
            let mut msg_opt = select! {
                maybe_msg = stream.next() => {
                    maybe_msg.transpose()?
                }
            };
            if let Some(msg) = msg_opt.as_mut() {
                if let Some(b64) = self.restored_checkpoints.remove(&msg.msg_id.topic_offset) {
                    msg.attributes.insert(ATTR_CHECKPOINT_B64.to_string(), b64);
                }
            }
            if let Some(_msg) = &msg_opt {
                if let Some(lim) = &self.dispatch_rate_limiter {
                    if !lim.try_acquire(1).await {
                        // Pacing: wait and retry until allowed
                        tokio::time::sleep(backoff).await;
                        // Optional: cap backoff to a reasonable upper bound
                        if backoff < Duration::from_millis(100) {
                            backoff = backoff.saturating_mul(2).min(Duration::from_millis(100));
                        }
                        continue;
                    }
                }
            }
            return Ok(msg_opt);
        }
    }

    /// Record message acknowledgment from consumer.
    ///
    /// Updates the subscription cursor and triggers debounced persistence.
    ///
    /// # Debounced Persistence
    ///
    /// The cursor is NOT written to metadata immediately:
    /// 1. Mark `dirty = true` and update `last_acked`
    /// 2. If `sub_progress_flush_interval` has elapsed since last flush:
    ///    - Write cursor to metadata via `TopicResources`
    ///    - Clear `dirty` flag
    ///    - Update `last_flush_at` timestamp
    /// 3. Otherwise, defer flush to next ack
    ///
    /// This batching reduces metadata write load while ensuring eventual durability.
    ///
    /// # Arguments
    ///
    /// * `msg_id` - The acknowledged message ID (contains `topic_offset`)
    ///
    /// # Returns
    ///
    /// Always returns `Ok(())`. Flush failures are logged but don't error (best-effort).
    #[allow(dead_code)] // Used by unit tests; production uses advance_cursor_to()
    pub(crate) async fn on_acked(&mut self, msg_id: MessageID) -> Result<()> {
        // Track last acked offset
        self.last_acked = Some(msg_id.topic_offset);
        self.dirty = true;

        // Debounced flush: persist at most every `flush_interval`
        if let Some(res) = &self.progress_resources {
            let now = Instant::now();
            if self.dirty
                && now.duration_since(self.last_flush_at) >= self.sub_progress_flush_interval
            {
                if let Some(off) = self.last_acked {
                    // Best-effort; if it fails, keep dirty=true to retry on next ack
                    if res
                        .set_subscription_cursor(
                            &self._subscription_name,
                            self.topic_name.as_deref().unwrap_or(""),
                            off,
                        )
                        .await
                        .is_ok()
                    {
                        self.last_flush_at = now;
                        self.dirty = false;
                    }
                }
            }
        }
        Ok(())
    }

    /// Advance the subscription cursor to a known-safe offset.
    ///
    /// Used by Key-Shared dispatcher which manages its own ack bitmap via `InFlightWindow`.
    /// The safe_cursor guarantee: ALL offsets <= safe_cursor are confirmed
    /// acked or skipped. This prevents cursor jumps past unacked messages.
    ///
    /// Unlike `on_acked()` which accepts any single message's offset,
    /// this method only advances the cursor forward and uses the same
    /// debounced flush logic for metadata persistence.
    pub(crate) async fn advance_cursor_to(&mut self, offset: u64) -> Result<()> {
        // Only advance forward
        if self.last_acked.map(|la| offset > la).unwrap_or(true) {
            self.last_acked = Some(offset);
            self.dirty = true;

            // Debounced flush: persist at most every `flush_interval`
            if let Some(res) = &self.progress_resources {
                let now = Instant::now();
                if self.dirty
                    && now.duration_since(self.last_flush_at) >= self.sub_progress_flush_interval
                {
                    if let Some(off) = self.last_acked {
                        if res
                            .set_subscription_cursor(
                                &self._subscription_name,
                                self.topic_name.as_deref().unwrap_or(""),
                                off,
                            )
                            .await
                            .is_ok()
                        {
                            self.last_flush_at = now;
                            self.dirty = false;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Immediately flush subscription cursor to metadata.
    ///
    /// Bypasses the debounce interval to force persistence.
    ///
    /// # Use Cases
    ///
    /// - **Consumer disconnect**: Ensure cursor is saved before removing subscription
    /// - **Broker shutdown**: Persist final state before process exit
    /// - **Manual flush**: Explicit durability checkpoint
    ///
    /// # Best-Effort Semantics
    ///
    /// Write failures are silently ignored (logged internally).
    /// This is by design - cursor will be retried on next ack.
    ///
    /// # Returns
    ///
    /// Always returns `Ok(())`.
    /// Stop persisting progress for good: no cursor, start position or checkpoint
    /// writes from now on. Used when another broker took over the topic, so this
    /// engine's view of the subscription is out of date.
    pub(crate) fn fence_progress(&mut self) {
        self.progress_resources = None;
        self.dirty = false;
    }

    /// Flush the cursor if acks are pending and the debounce interval has elapsed.
    ///
    /// Called from the dispatcher heartbeat. The ack path only flushes when a new
    /// ack arrives after the interval, so without this the last acks before a
    /// subscription goes idle would never be persisted.
    pub(crate) async fn flush_progress_if_due(&mut self) {
        if self.dirty && self.last_flush_at.elapsed() >= self.sub_progress_flush_interval {
            let _ = self.flush_progress_now().await;
            tracing::debug!(
                subscription = %self._subscription_name,
                cursor = ?self.last_acked,
                "flushed subscription cursor on heartbeat"
            );
        }
    }

    pub(crate) async fn flush_progress_if_dirty(&mut self) -> Result<()> {
        if self.dirty {
            self.flush_progress_now().await
        } else {
            Ok(())
        }
    }

    pub(crate) async fn flush_progress_now(&mut self) -> Result<()> {
        if let (Some(off), Some(res), Some(topic)) = (
            self.last_acked,
            self.progress_resources.as_ref(),
            self.topic_name.clone(),
        ) {
            let _ = res
                .set_subscription_cursor(&self._subscription_name, &topic, off)
                .await;
            self.dirty = false;
            self.last_flush_at = Instant::now();
        }
        Ok(())
    }

    /// Check if subscription is lagging behind the topic's WAL.
    ///
    /// This is the **core of lag detection** for the heartbeat watchdog.
    ///
    /// # Algorithm
    ///
    /// ```text
    /// wal_head = topic_store.get_last_committed_offset()
    ///
    /// if wal_head == 0:
    ///     return false  // WAL empty, no lag
    ///
    /// if last_acked is None:
    ///     return stream.is_some() && wal_head > 0  // startup case
    ///
    /// // Caught up: cursor == wal_head - 1
    /// // (wal_head is NEXT offset to be written)
    /// return last_acked < wal_head - 1
    /// ```
    ///
    /// # Returns
    ///
    /// - `true` - Subscription is behind, messages waiting
    /// - `false` - Subscription is caught up
    ///
    /// # Usage in Dispatcher
    ///
    /// The reliable dispatcher's heartbeat (500ms) calls this method:
    /// ```rust,ignore
    /// if engine.has_lag() {
    ///     // trigger PollAndDispatch
    /// }
    /// ```
    pub(crate) fn has_lag(&self) -> bool {
        let wal_head = self.topic_store.current_offset();

        // If WAL is empty (head = 0), no lag
        if wal_head == 0 {
            return false;
        }

        // Compare our cursor against WAL head
        match self.last_acked {
            Some(cursor) => {
                // We are caught up if: cursor == wal_head - 1
                // (because head is the NEXT offset to be written)
                // We have lag if: cursor < wal_head - 1
                cursor < wal_head.saturating_sub(1)
            }
            None => {
                // No acks yet: lag is what was written since the start offset. Without a
                // known start (tests), any message counts.
                self.stream.is_some() && wal_head > self.start_offset.unwrap_or(0)
            }
        }
    }

    /// Check if there are WAL messages that haven't been polled yet.
    ///
    /// Unlike `has_lag()`, this accounts for messages that have been polled into
    /// the dispatch window but not yet acked. Use this in Phase 4 fill loops to
    /// avoid blocking on `poll_next()` when all available messages are already
    /// in-flight.
    ///
    /// `window_highest` is the highest offset currently dispatched in the window
    /// (from `DispatchWindow::highest_polled_offset()`). If `None`, falls
    /// back to `has_lag()`.
    pub(crate) fn has_unpolled_messages(&self, window_highest: Option<u64>) -> bool {
        let wal_head = self.topic_store.current_offset();
        if wal_head == 0 {
            return false;
        }

        // Use the window's highest offset as the "consumed" cursor, since
        // polled-but-not-acked messages are already in the window.
        let consumed = match (window_highest, self.last_acked) {
            (Some(wh), Some(la)) => wh.max(la),
            (Some(wh), None) => wh,
            (None, Some(la)) => la,
            (None, None) => {
                // Nothing polled yet, nothing acked: unread only if something was written
                // at or after the start offset. Polling otherwise waits for the next
                // message and blocks the dispatcher task.
                return self.stream.is_some() && wal_head > self.start_offset.unwrap_or(0);
            }
        };

        consumed < wal_head.saturating_sub(1)
    }

    /// Get detailed lag information for monitoring and metrics.
    ///
    /// Returns a `LagInfo` struct containing:
    /// - `subscription_cursor`: Last acked offset (None if no acks yet)
    /// - `wal_head`: Current WAL head (next offset to be written)
    /// - `lag_messages`: Number of messages subscription is behind
    /// - `has_lag`: Boolean indicating if lag exists
    ///
    /// # Calculation
    ///
    /// ```text
    /// lag_messages = (wal_head - 1) - last_acked
    /// ```
    ///
    /// # Usage
    ///
    /// ```rust,ignore
    /// let info = engine.get_lag_info();
    /// gauge!("subscription_lag_messages").set(info.lag_messages as f64);
    /// ```
    pub(crate) fn get_lag_info(&self) -> LagInfo {
        let wal_head = self.topic_store.current_offset();
        let cursor = self.last_acked;

        let lag = match (cursor, self.start_offset) {
            (Some(c), _) if wal_head > 0 => wal_head.saturating_sub(1).saturating_sub(c),
            // Before the first ack: everything written since the start offset.
            (None, Some(start)) => wal_head.saturating_sub(start),
            _ => 0,
        };

        LagInfo {
            subscription_cursor: cursor,
            wal_head,
            lag_messages: lag,
            has_lag: self.has_lag(),
        }
    }

    // ── Failure-aware lifecycle methods ──────────────────────────────────
    //
    // These methods make the engine the single authority for message state
    // transitions. The engine applies the failure policy; PendingDelivery
    // owns the per-message state machine.

    /// Access the failure policy (for metrics helpers and ack timeout reads).
    pub(super) fn failure_policy(&self) -> &SubscriptionFailurePolicy {
        &self.failure_policy
    }

    /// Replace the active failure policy in place.
    pub(super) fn set_failure_policy(&mut self, policy: SubscriptionFailurePolicy) {
        self.failure_policy = policy;
    }

    /// Replace the maximum unacked messages limit in place.
    pub(super) fn set_max_unacked_messages(&mut self, max_unacked: usize) {
        self.max_unacked_messages = max_unacked.max(1);
    }

    /// Consumer explicitly rejected the message (NACK).
    ///
    /// Applies the failure policy to decide whether to schedule a retry
    /// or mark the message as retry-exhausted.
    pub(super) fn on_nacked(
        &self,
        pending: &mut PendingDelivery,
        reason: Option<String>,
        delay_ms: Option<u64>,
    ) {
        pending.schedule_retry_with_policy(reason, delay_ms, &self.failure_policy);
    }

    /// Ack deadline expired without consumer response.
    ///
    /// Applies the failure policy to decide whether to schedule a retry
    /// or mark the message as retry-exhausted.
    pub(super) fn on_ack_timed_out(&self, pending: &mut PendingDelivery) {
        pending.schedule_retry_with_policy(
            Some("ack timeout".to_string()),
            None,
            &self.failure_policy,
        );
    }

    /// Skip a poisoned message (DLQ-routed or dropped).
    ///
    /// Advances the cursor past this message without a real consumer ack.
    /// Semantically distinct from `on_acked` — this is a forced skip, not
    /// a successful delivery confirmation.
    #[allow(dead_code)] // Used by handle_retry_exhausted_pending (removed); kept for API symmetry
    pub(crate) async fn skip_poisoned(&mut self, msg_id: MessageID) -> Result<()> {
        self.on_acked(msg_id).await
    }
}

/// Diagnostic information about subscription lag.
///
/// Returned by `SubscriptionEngine::get_lag_info()` for monitoring and metrics.
///
/// # Fields
///
/// - `subscription_cursor`: Last acked offset (cursor position)
/// - `wal_head`: Current WAL head (next offset to write)
/// - `lag_messages`: Count of unprocessed messages
/// - `has_lag`: Boolean flag for quick lag check
///
/// # Example
///
/// ```rust,ignore
/// let info = engine.get_lag_info();
/// if info.has_lag {
///     println!("Subscription lagging by {} messages", info.lag_messages);
///     println!("Cursor: {:?}, WAL Head: {}", info.subscription_cursor, info.wal_head);
/// }
/// ```
#[derive(Debug, Clone)]
pub(crate) struct LagInfo {
    /// The subscription's current cursor (last acked offset)
    #[allow(dead_code)]
    pub(crate) subscription_cursor: Option<u64>,
    /// The WAL's current head (next offset to be written)
    #[allow(dead_code)]
    pub(crate) wal_head: u64,
    /// Number of messages the subscription is behind
    pub(crate) lag_messages: u64,
    /// Whether the subscription currently has lag
    pub(crate) has_lag: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata_storage::MetadataStorage;
    use crate::resources::TopicResources;
    use danube_core::message::MessageID;
    use danube_core::metadata::MemoryStore;
    use danube_core::storage::PersistentStorage;
    use danube_persistent_storage::wal::{Wal, WalConfig};
    use danube_persistent_storage::{TieredStorage, WalStorage};
    use tokio::time::{sleep, Duration};

    /// What this test validates
    ///
    /// - Ensures `SubscriptionEngine` persists the subscription cursor (offset) to metadata
    ///   after an acknowledgment, when the debounce window (`sub_progress_flush_interval`) elapsed.
    ///
    /// Inputs / Setup
    /// - In-memory `MetadataStorage::InMemory` wrapped by `TopicResources`.
    /// - `SubscriptionEngine::new_with_progress(...)` configured for subscription `sub-a` on topic `/ns/topic-a`.
    /// - `sub_progress_flush_interval` set to 50ms (short for test).
    /// - A `MessageID` with `topic_offset = 5` to simulate an acked WAL offset.
    ///
    /// Execution Steps
    /// 1. Call `on_acked(100, msg_id)` to mark engine state as dirty with last_acked = 5.
    /// 2. Wait (>50ms) to surpass the debounce window.
    /// 3. Call `on_acked(101, msg_id)` again to trigger the debounced flush to metadata.
    ///
    /// Expected Behavior
    /// - `TopicResources::get_subscription_cursor("sub-a", "/ns/topic-a")` returns `Some(5)`.
    /// - Confirms the cursor was written once the debounce interval elapsed.
    #[tokio::test]
    async fn persists_cursor_after_debounce() {
        // In-memory metadata store
        let mem = MemoryStore::new().await.expect("init memory store");
        let store = MetadataStorage::InMemory(mem);
        let topic_resources = TopicResources::new(store.clone());
        let topic_resources_reader = topic_resources.clone();

        // Engine with short debounce interval (50ms). TopicStore not used here, but must be provided.
        let wal = Wal::with_config(WalConfig::default())
            .await
            .expect("init wal");
        let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
            WalStorage::from_wal(wal),
            None,
            None,
            "/ns/topic-a".to_string(),
        ));
        let ts = TopicStore::new("/ns/topic-a".to_string(), wal_storage);
        let mut engine = SubscriptionEngine::new_with_progress(
            "sub-a".to_string(),
            "/ns/topic-a".to_string(),
            Arc::new(ts),
            topic_resources,
            Duration::from_millis(50),
            None,
            SubscriptionFailurePolicy::default(),
            10,
        );

        // First ack (should mark dirty but not flush immediately)
        let msg_id = MessageID {
            producer_id: 1,
            topic_name: "/ns/topic-a".to_string(),
            broker_addr: "127.0.0.1:8080".to_string(),
            topic_offset: 5,
        };
        engine.on_acked(msg_id.clone()).await.unwrap();

        // Wait longer than debounce interval
        sleep(Duration::from_millis(60)).await;

        // Second ack (same offset); should trigger flush
        engine.on_acked(msg_id.clone()).await.unwrap();

        // Validate cursor persisted
        let reader = topic_resources_reader;
        let got = reader
            .get_subscription_cursor("sub-a", "/ns/topic-a")
            .await
            .unwrap();
        assert_eq!(got, Some(5));
    }

    #[tokio::test]
    async fn flush_progress_if_dirty_flushes_only_when_dirty() {
        let mem = MemoryStore::new().await.expect("init memory store");
        let store = MetadataStorage::InMemory(mem);
        let topic_resources = TopicResources::new(store);
        let reader = topic_resources.clone();

        let wal = Wal::with_config(WalConfig::default())
            .await
            .expect("init wal");
        let wal_storage: Arc<dyn PersistentStorage> = Arc::new(TieredStorage::new(
            WalStorage::from_wal(wal),
            None,
            None,
            "/ns/topic-dirty".to_string(),
        ));
        let ts = TopicStore::new("/ns/topic-dirty".to_string(), wal_storage);
        let mut engine = SubscriptionEngine::new_with_progress(
            "sub-dirty".to_string(),
            "/ns/topic-dirty".to_string(),
            Arc::new(ts),
            topic_resources,
            Duration::from_secs(60),
            None,
            SubscriptionFailurePolicy::default(),
            10,
        );

        // Clean engine should no-op without writing a cursor.
        engine.flush_progress_if_dirty().await.unwrap();
        assert_eq!(
            reader
                .get_subscription_cursor("sub-dirty", "/ns/topic-dirty")
                .await
                .unwrap(),
            None
        );

        // Advance cursor (within debounce window so dirty=true, not yet flushed).
        engine.advance_cursor_to(7).await.unwrap();
        assert_eq!(
            reader
                .get_subscription_cursor("sub-dirty", "/ns/topic-dirty")
                .await
                .unwrap(),
            None
        );

        // Explicit flush_progress_if_dirty persists immediately and clears dirty.
        engine.flush_progress_if_dirty().await.unwrap();
        assert!(!engine.dirty);
        assert_eq!(
            reader
                .get_subscription_cursor("sub-dirty", "/ns/topic-dirty")
                .await
                .unwrap(),
            Some(7)
        );
    }
}

// Lag detection tests are in a separate file for better organization
#[cfg(test)]
#[path = "subscription_engine_test.rs"]
mod lag_tests;
