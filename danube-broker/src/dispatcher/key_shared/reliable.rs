//! Reliable Key-Shared dispatcher
//!
//! # Overview
//!
//! Provides **at-least-once delivery** with **per-key ordering** across multiple consumers.
//! Used for KeyShared subscription type where messages with the same routing key must always
//! be delivered to the same consumer, in order, while different keys can be dispatched in parallel.
//!
//! # Key Components
//!
//! - **`SubscriptionEngine`** — Owns the stream cursor, failure policy, and message lifecycle.
//! - **`InFlightWindow`** — Tracks multiple in-flight messages with per-key blocking and
//!   contiguous cursor advancement (replaces the single-slot `Option<PendingDelivery>`).
//! - **`KeySharedConsumerState`** — Manages consumers with key filters and FNV-1a hash routing.
//! - **`poison_handler`** — Handles retry-exhausted messages (DLQ routing, Drop, Block).
//!
//! # Critical Difference from Shared Dispatcher
//!
//! The shared dispatcher has a single in-flight slot (`Option<PendingDelivery>`).
//! The Key-Shared dispatcher has a **multi-message window** (`InFlightWindow`) that:
//! - Allows one message per routing key to be in-flight simultaneously
//! - Blocks additional messages for the same key until the in-flight one is acked
//! - Advances the cursor only past contiguously-acked offsets (safe for broker restart)

use std::sync::Arc;

use metrics::{counter, gauge};
use tokio::sync::{mpsc, watch};
use tokio::time::{Duration, Instant};
use tracing::{trace, warn};

use crate::broker_metrics::{
    DISPATCHER_HEARTBEAT_POLLS_TOTAL, DISPATCHER_NOTIFIER_POLLS_TOTAL,
    SUBSCRIPTION_ACK_TIMEOUT_TOTAL, SUBSCRIPTION_LAG_MESSAGES, SUBSCRIPTION_NACK_TOTAL,
    SUBSCRIPTION_REDELIVERY_TOTAL,
};
use crate::message::{AckMessage, NackMessage};
use crate::replicator::Replicator;

use super::super::commands::DispatcherCommand;
use super::super::metrics::subscription_metric_topic;
use super::super::pending_delivery::PendingDelivery;
use super::super::poison_handler::{resolve_poisoned_delivery, PoisonResolution};
use super::super::subscription_engine::SubscriptionEngine;
use super::consumer_state::KeySharedConsumerState;
use super::in_flight_window::InFlightWindow;

/// Number of consecutive inactive heartbeat ticks before auto-evicting a consumer.
/// At 500ms heartbeat interval, 6 ticks = 3 seconds grace period.
const INACTIVE_EVICTION_TICKS: u32 = 6;

/// Spawn the reliable Key-Shared dispatcher background task.
pub(crate) fn start(
    engine: SubscriptionEngine,
    replicator: Option<Arc<Replicator>>,
    control_rx: mpsc::Receiver<DispatcherCommand>,
    ready_tx: watch::Sender<bool>,
) {
    tokio::spawn(async move {
        run_reliable_loop(engine, replicator, control_rx, ready_tx).await;
    });
}

async fn run_reliable_loop(
    mut engine: SubscriptionEngine,
    replicator: Option<Arc<Replicator>>,
    mut control_rx: mpsc::Receiver<DispatcherCommand>,
    ready_tx: watch::Sender<bool>,
) {
    let mut state = KeySharedConsumerState::new();
    let mut window = InFlightWindow::new(engine.max_unacked_messages);
    // Per-consumer consecutive inactive heartbeat tick counter.
    let mut inactive_ticks: std::collections::HashMap<u64, u32> = std::collections::HashMap::new();

    // Initialize stream
    {
        if let Err(e) = engine.init_stream_from_progress_or_initial_position().await {
            warn!(error = %e, "Reliable Key-Shared dispatcher failed to init stream");
        }
        let _ = ready_tx.send(true);
    }

    // Heartbeat watchdog
    let heartbeat_interval = Duration::from_millis(500);
    let mut heartbeat = tokio::time::interval(heartbeat_interval);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    heartbeat.tick().await;

    loop {
        tokio::select! {
            cmd_result = control_rx.recv() => {
                match cmd_result {
                    Some(cmd) => {
                        handle_command(
                            cmd,
                            &mut state,
                            &mut engine,
                            replicator.as_deref(),
                            &mut window,
                        ).await;
                    }
                    None => break,
                }
            }

            _ = heartbeat.tick() => {
                handle_heartbeat(
                    &mut state,
                    &mut engine,
                    replicator.as_deref(),
                    &mut window,
                    &mut inactive_ticks,
                ).await;
                // Persist trailing acks once the debounce window has passed.
                engine.flush_progress_if_due().await;
            }
        }
    }
}

async fn handle_command(
    cmd: DispatcherCommand,
    state: &mut KeySharedConsumerState,
    engine: &mut SubscriptionEngine,
    replicator: Option<&Replicator>,
    window: &mut InFlightWindow,
) {
    match cmd {
        DispatcherCommand::AddConsumerKeyShared(c, filters) => {
            trace!(consumer_id = %c.consumer_id, filters = ?filters, total = state.consumers.len() + 1, "key-shared consumer added");
            state.add_consumer(c, filters);
            // Messages left by a removed consumer wait in the blocked queue.
            dispatch_unblocked(state, engine, window).await;
            if window.has_capacity() && engine.has_unpolled_messages(window.highest_polled_offset())
            {
                handle_poll_and_dispatch(state, engine, window).await;
            }
        }
        DispatcherCommand::AddConsumer(c) => {
            // Fallback: add without filters (accepts all keys)
            trace!(consumer_id = %c.consumer_id, total = state.consumers.len() + 1, "key-shared consumer added (no filters)");
            state.add_consumer(c, Vec::new());
            // Messages left by a removed consumer wait in the blocked queue.
            dispatch_unblocked(state, engine, window).await;
            if window.has_capacity() && engine.has_unpolled_messages(window.highest_polled_offset())
            {
                handle_poll_and_dispatch(state, engine, window).await;
            }
        }
        DispatcherCommand::RemoveConsumer(id) => {
            // Its unacked messages go back for redelivery to the other consumers.
            let requeued = window.requeue_consumer_entries(id);
            state.remove_consumer(id);
            if state.is_empty() {
                if let Err(e) = engine.flush_progress_if_dirty().await {
                    warn!(error = %e, "RemoveConsumer: flush progress failed");
                }
            }
            if requeued > 0 {
                trace!(consumer_id = %id, requeued, "requeued in-flight messages of removed consumer");
                dispatch_unblocked(state, engine, window).await;
            }
        }
        DispatcherCommand::DisconnectAllConsumers { persist } => {
            if !persist {
                // Lost the topic to another owner: write nothing, and fence the
                // engine so no later ack or heartbeat persists progress either.
                engine.fence_progress();
                state.disconnect_all();
                return;
            }
            engine.save_checkpoints(window.collect_checkpoints()).await;
            if let Err(e) = engine.flush_progress_now().await {
                warn!(error = %e, "DisconnectAllConsumers: flush failed");
            }
            state.disconnect_all();
        }
        DispatcherCommand::MessageAcked(ack_msg) => {
            handle_ack(state, engine, ack_msg, window).await;
            if window.has_capacity() && engine.has_unpolled_messages(window.highest_polled_offset())
            {
                handle_poll_and_dispatch(state, engine, window).await;
            }
        }
        DispatcherCommand::MessageNacked(nack_msg) => {
            handle_nack(engine, nack_msg, window);
            // Retry of nack'd messages handled by heartbeat watchdog
        }
        DispatcherCommand::RetryNow { .. } => {
            dispatch_unblocked(state, engine, window).await;
        }
        DispatcherCommand::PollAndDispatch => {
            counter!(DISPATCHER_NOTIFIER_POLLS_TOTAL.name).increment(1);
            // Only poll if there's actually unread data in the WAL.
            // poll_next() blocks on stream.next() when caught up, which would
            // stall the entire dispatcher loop (heartbeat + command processing).
            let lag = engine.get_lag_info();
            if lag.has_lag {
                handle_poll_and_dispatch(state, engine, window).await;
            }
        }
        DispatcherCommand::FlushProgressNow(reply) => {
            engine.save_checkpoints(window.collect_checkpoints()).await;
            if let Err(e) = engine.flush_progress_now().await {
                warn!(error = %e, "FlushProgressNow: failed");
            }
            if let Some(tx) = reply {
                let _ = tx.send(());
            }
        }
        DispatcherCommand::WindowStatus(reply) => {
            let now = Instant::now();
            let lag_messages = engine.get_lag_info().lag_messages;
            let _ = reply.send(super::super::commands::WindowStatus {
                in_flight: window.in_flight.len(),
                ack_timeout_pending: window
                    .in_flight
                    .values()
                    .any(|e| e.delivery.ack_timed_out(now)),
                lag_messages,
            });
        }
        DispatcherCommand::ExtendVisibility {
            offset,
            extension_ms,
            reply,
        } => {
            let new_deadline = window.extend_lease(offset, extension_ms);
            if let Some(tx) = reply {
                let _ = tx.send(new_deadline);
            }
        }
        DispatcherCommand::ReportProgress {
            offset,
            checkpoint,
            extension_ms,
            reply,
        } => {
            let ok = window.set_checkpoint(offset, checkpoint, extension_ms);
            if let Some(tx) = reply {
                let _ = tx.send(ok);
            }
        }
        DispatcherCommand::CancelRoot { root_msg_id, reply } => {
            engine.cancelled_roots.insert(root_msg_id);
            let (evicted, unblocked_keys, safe) =
                window.evict_cancelled_roots(&engine.cancelled_roots);
            if let Some(safe) = safe {
                if let Err(e) = engine.advance_cursor_to(safe).await {
                    warn!(error = %e, "advance_cursor_to failed after cancel_root");
                }
            }
            if !unblocked_keys.is_empty() {
                dispatch_unblocked(state, engine, window).await;
            }
            if let Some(tx) = reply {
                let _ = tx.send(evicted);
            }
        }
        DispatcherCommand::UpdateFailurePolicy(policy) => {
            engine.set_failure_policy(policy.clone());
            window.apply_updated_policy(&policy);
            handle_retry_exhausted_entries(engine, replicator, window).await;
            dispatch_unblocked(state, engine, window).await;
            handle_poll_and_dispatch(state, engine, window).await;
        }
        DispatcherCommand::UpdateMaxUnacked(max_unacked) => {
            engine.set_max_unacked_messages(max_unacked);
            window.set_max_window_size(max_unacked);
            dispatch_unblocked(state, engine, window).await;
            handle_poll_and_dispatch(state, engine, window).await;
        }
    }
}

/// Handle a consumer ACK: advance contiguous cursor and free the key lock.
async fn handle_ack(
    state: &mut KeySharedConsumerState,
    engine: &mut SubscriptionEngine,
    ack_msg: AckMessage,
    window: &mut InFlightWindow,
) {
    let acked_offset = ack_msg.msg_id.topic_offset;

    // Check if this offset is in our in-flight window
    let is_awaiting = window
        .in_flight
        .get(&acked_offset)
        .map(|e| e.delivery.is_awaiting_ack())
        .unwrap_or(false);

    if !is_awaiting {
        trace!(offset = %acked_offset, "ignoring late ack (not in-flight or not awaiting)");
        return;
    }

    let (unblocked_key, new_cursor) = window.on_ack(acked_offset);

    // Advance engine cursor to safe contiguous position
    if let Some(safe_cursor) = new_cursor {
        if let Err(e) = engine.advance_cursor_to(safe_cursor).await {
            warn!(offset = %safe_cursor, error = %e, "advance_cursor_to failed");
        }
    }

    trace!(offset = %acked_offset, unblocked_key = ?unblocked_key, "ack processed");

    // If a key was unblocked, try to dispatch blocked messages for that key
    if unblocked_key.is_some() {
        dispatch_unblocked(state, engine, window).await;
    }
}

/// Handle a consumer NACK: apply failure policy to decide retry vs exhaust.
fn handle_nack(engine: &SubscriptionEngine, nack_msg: NackMessage, window: &mut InFlightWindow) {
    let nacked_offset = nack_msg.msg_id.topic_offset;

    if let Some(entry) = window.in_flight.get_mut(&nacked_offset) {
        trace!(
            offset = %nacked_offset,
            delay_ms = ?nack_msg.delay_ms,
            reason = ?nack_msg.reason,
            "nack received for in-flight message"
        );
        counter!(SUBSCRIPTION_NACK_TOTAL.name).increment(1);
        engine.on_nacked(&mut entry.delivery, nack_msg.reason, nack_msg.delay_ms);
    } else {
        trace!(offset = %nacked_offset, "ignoring late nack (not in-flight)");
    }
}

/// Check all in-flight entries for ack timeouts.
fn handle_ack_timeouts(engine: &SubscriptionEngine, window: &mut InFlightWindow) {
    let now = Instant::now();
    let offsets: Vec<u64> = window
        .in_flight
        .iter()
        .filter(|(_, e)| e.delivery.ack_timed_out(now))
        .map(|(off, _)| *off)
        .collect();

    for offset in offsets {
        if let Some(entry) = window.in_flight.get_mut(&offset) {
            if entry.delivery.is_awaiting_ack() {
                trace!(
                    offset = %offset,
                    delivery_attempt = %entry.delivery.delivery_attempt,
                    "ack timeout detected for in-flight Key-Shared message"
                );
                counter!(SUBSCRIPTION_ACK_TIMEOUT_TOTAL.name).increment(1);
                engine.on_ack_timed_out(&mut entry.delivery);
            }
        }
    }
}

/// Try to dispatch blocked messages whose keys are now free.
async fn dispatch_unblocked(
    state: &mut KeySharedConsumerState,
    engine: &mut SubscriptionEngine,
    window: &mut InFlightWindow,
) {
    // With no consumer at all, blocked messages wait for the next one. Without this
    // they would look like keys no consumer wants and be skipped.
    if state.is_empty() {
        return;
    }
    let failure_policy = engine.failure_policy();
    let ack_timeout = Duration::from_millis(failure_policy.ack_timeout_ms);

    while let Some(mut delivery) = window.take_unblocked() {
        let msg = &delivery.message;
        let offset = msg.msg_id.topic_offset;
        if engine.should_skip_message(msg) {
            if let Some(safe) = window.on_skipped(offset) {
                if let Err(e) = engine.advance_cursor_to(safe).await {
                    warn!(error = %e, "advance_cursor_to failed on cancelled skip");
                }
            }
            continue;
        }
        let key = msg.effective_routing_key().to_string();

        // Find which consumer should handle this key
        let consumer_idx = match state.select_consumer(&key) {
            Some(idx) => idx,
            None => {
                // No consumer wants this key anymore — skip
                if let Some(safe) = window.on_skipped(offset) {
                    if let Err(e) = engine.advance_cursor_to(safe).await {
                        warn!(error = %e, "advance_cursor_to failed on skip");
                    }
                }
                continue;
            }
        };

        let consumer = state.get_consumer_mut(consumer_idx);
        if !consumer.get_status().await {
            // Consumer unhealthy: put it back first in line for its key
            window.push_blocked_front(delivery);
            break;
        }

        let consumer_id = consumer.consumer_id;
        let is_redelivery = delivery.delivery_attempt > 0;

        match consumer.send_message(delivery.message_for_delivery()).await {
            Ok(()) => {
                if is_redelivery {
                    counter!(SUBSCRIPTION_REDELIVERY_TOTAL.name).increment(1);
                }
                delivery.on_send_attempt(consumer_id, ack_timeout);
                window.mark_dispatched(offset, key, consumer_id, delivery);
            }
            Err(e) => {
                warn!(
                    offset = %offset,
                    consumer_id = %consumer_id,
                    error = %e,
                    "Failed to send unblocked message"
                );
                // Put back for retry on next heartbeat, first in line for its key
                window.push_blocked_front(delivery);
                break;
            }
        }
    }
}

/// Core dispatch logic: poll unread messages from WAL in a bounded lag-checked loop
/// and dispatch to consumers via key hash.
///
/// Only polls when `engine.has_unpolled_messages(window.highest_polled_offset())` is
/// true so `poll_next()` never blocks on an empty WAL stream.
async fn handle_poll_and_dispatch(
    state: &mut KeySharedConsumerState,
    engine: &mut SubscriptionEngine,
    window: &mut InFlightWindow,
) {
    let failure_policy = engine.failure_policy().clone();
    let ack_timeout = Duration::from_millis(failure_policy.ack_timeout_ms);

    // Messages already waiting go before newly polled ones.
    if !window.blocked_queue.is_empty() {
        dispatch_unblocked(state, engine, window).await;
    }

    while !state.is_empty()
        && window.has_capacity()
        && engine.has_unpolled_messages(window.highest_polled_offset())
    {
        // Check rate limiter
        if let Some(limiter) = &engine.dispatch_rate_limiter {
            if !limiter.try_acquire(1).await {
                break;
            }
        }

        let next_message = match engine.poll_next().await {
            Ok(msg_opt) => msg_opt,
            Err(e) => {
                warn!(error = %e, "poll_next error in Key-Shared dispatcher");
                break;
            }
        };

        let msg = match next_message {
            Some(msg) => msg,
            None => break, // caught up with WAL
        };

        let offset = msg.msg_id.topic_offset;
        let key = msg.effective_routing_key().to_string();
        window.record_polled(offset);

        if engine.should_skip_message(&msg) {
            if let Some(safe) = window.on_skipped(offset) {
                if let Err(e) = engine.advance_cursor_to(safe).await {
                    warn!(error = %e, "advance_cursor_to failed on cancelled skip");
                }
            }
            continue;
        }

        // 1. Filter check: any consumer wants this key?
        let consumer_idx = match state.select_consumer(&key) {
            Some(idx) => idx,
            None => {
                // No consumer accepts this key -> skip, advance cursor
                if let Some(safe) = window.on_skipped(offset) {
                    if let Err(e) = engine.advance_cursor_to(safe).await {
                        warn!(error = %e, "advance_cursor_to failed on skip");
                    }
                }
                continue;
            }
        };

        // 2. Key blocking check: is this key already in-flight, waiting behind an
        //    earlier blocked message, or throttled by fair compute budget?
        let msg_cost = u64::from(msg.compute_cost_units().unwrap_or(1).max(1));
        if window.is_key_active(&key)
            || window.has_blocked_key(&key)
            || !window.can_dispatch_key_fair(&key, msg_cost)
        {
            window.push_blocked(msg);
            continue;
        }

        // 3. Per-consumer capacity check
        let consumer = state.get_consumer_mut(consumer_idx);
        let consumer_id = consumer.consumer_id;
        if !consumer.get_status().await {
            // Consumer unhealthy — block the message for retry on heartbeat
            window.push_blocked(msg);
            break;
        }
        if !window.consumer_has_capacity(consumer_id) {
            // Consumer overwhelmed — block the message until capacity frees up
            window.push_blocked(msg);
            continue;
        }

        let mut delivery = PendingDelivery::new(msg);

        match consumer.send_message(delivery.message_for_delivery()).await {
            Ok(()) => {
                delivery.on_send_attempt(consumer_id, ack_timeout);
                window.mark_dispatched(offset, key, consumer_id, delivery);
            }
            Err(e) => {
                warn!(
                    offset = %offset,
                    consumer_id = %consumer_id,
                    error = %e,
                    "Failed to send message to Key-Shared consumer"
                );
                // Put back for retry
                window.push_blocked(delivery.message);
                break;
            }
        }
    }
}

/// Heartbeat watchdog: periodic timer that detects ack timeouts, retry readiness,
/// poison handling, inactive consumer eviction, and lag.
async fn handle_heartbeat(
    state: &mut KeySharedConsumerState,
    engine: &mut SubscriptionEngine,
    replicator: Option<&Replicator>,
    window: &mut InFlightWindow,
    inactive_ticks: &mut std::collections::HashMap<u64, u32>,
) {
    // Report lag also while no consumer is connected (as in exclusive).
    let lag_info = engine.get_lag_info();

    gauge!(
        SUBSCRIPTION_LAG_MESSAGES.name,
        "topic" => subscription_metric_topic(engine, None),
        "subscription" => engine._subscription_name.clone()
    )
    .set(lag_info.lag_messages as f64);

    if state.is_empty() {
        inactive_ticks.clear();
        return;
    }

    // --- Phase 1: Ack timeouts ---
    let now = Instant::now();
    let has_timeouts = window
        .in_flight
        .values()
        .any(|e| e.delivery.ack_timed_out(now));

    if has_timeouts {
        counter!(DISPATCHER_HEARTBEAT_POLLS_TOTAL.name).increment(1);
        handle_ack_timeouts(engine, window);
        dispatch_unblocked(state, engine, window).await;
    }

    // --- Phase 2: Poison handling for retry-exhausted entries ---
    handle_retry_exhausted_entries(engine, replicator, window).await;

    // --- Phase 3: Retry-ready re-dispatch ---
    let has_retry_ready = window
        .in_flight
        .values()
        .any(|e| e.delivery.is_retry_ready(now));

    if has_retry_ready {
        let retry_offsets: Vec<u64> = window
            .in_flight
            .iter()
            .filter(|(_, e)| e.delivery.is_retry_ready(now))
            .map(|(off, _)| *off)
            .collect();

        let failure_policy = engine.failure_policy();
        let ack_timeout = Duration::from_millis(failure_policy.ack_timeout_ms);

        for offset in retry_offsets {
            if let Some(entry) = window.in_flight.get(&offset) {
                let key = entry.routing_key.clone();
                let consumer_idx = match state.select_consumer(&key) {
                    Some(idx) => idx,
                    None => continue,
                };
                let consumer = state.get_consumer_mut(consumer_idx);
                if !consumer.get_status().await {
                    continue;
                }
                let msg = entry.delivery.message_for_delivery();
                let consumer_id = consumer.consumer_id;
                let is_redelivery = entry.delivery.delivery_attempt > 0;

                match consumer.send_message(msg).await {
                    Ok(()) => {
                        if is_redelivery {
                            counter!(SUBSCRIPTION_REDELIVERY_TOTAL.name).increment(1);
                        }
                        if let Some(entry) = window.in_flight.get_mut(&offset) {
                            entry.delivery.on_send_attempt(consumer_id, ack_timeout);
                            entry.consumer_id = consumer_id;
                        }
                    }
                    Err(e) => {
                        warn!(
                            offset = %offset,
                            error = %e,
                            "Failed to redeliver Key-Shared message"
                        );
                    }
                }
            }
        }
    }

    // --- Phase 4: Inactive consumer eviction ---
    let consumer_ids: Vec<u64> = state
        .consumers
        .iter()
        .map(|c| c.consumer.consumer_id)
        .collect();

    // Clean up ticks for consumers that no longer exist
    inactive_ticks.retain(|id, _| consumer_ids.contains(id));

    let mut evict_ids = Vec::new();
    for &cid in &consumer_ids {
        // Find the consumer and check its status
        let is_active = {
            let idx = state
                .consumers
                .iter()
                .position(|c| c.consumer.consumer_id == cid);
            if let Some(idx) = idx {
                state.get_consumer_mut(idx).get_status().await
            } else {
                true // consumer disappeared, skip
            }
        };

        if is_active {
            inactive_ticks.remove(&cid);
        } else {
            let ticks = inactive_ticks.entry(cid).or_insert(0);
            *ticks += 1;

            if *ticks >= INACTIVE_EVICTION_TICKS {
                evict_ids.push(cid);
            }
        }
    }

    for cid in evict_ids {
        warn!(
            consumer_id = %cid,
            grace_ticks = INACTIVE_EVICTION_TICKS,
            "evicting inactive consumer from Key-Shared ring"
        );
        // Its unacked messages go back for redelivery; the cursor does not move.
        let requeued = window.requeue_consumer_entries(cid);
        state.remove_consumer(cid);
        inactive_ticks.remove(&cid);

        if requeued > 0 {
            dispatch_unblocked(state, engine, window).await;
        }
    }

    // --- Phase 5: Lag-driven polling ---
    if window.has_capacity() && engine.has_unpolled_messages(window.highest_polled_offset()) {
        trace!(lag_messages = %lag_info.lag_messages, "heartbeat detected lag");
        counter!(DISPATCHER_HEARTBEAT_POLLS_TOTAL.name).increment(1);
        handle_poll_and_dispatch(state, engine, window).await;
    }
}

/// Handle in-flight entries that have exhausted their retry budget.
///
/// Delegates to `resolve_poisoned_delivery` from the shared poison handler for
/// DLQ routing, metrics, and policy decisions. Handles Key-Shared-specific
/// concerns: window entry removal, blocked queue drain, and contiguous cursor
/// advancement via `window.on_skipped()` + `engine.advance_cursor_to()`.
async fn handle_retry_exhausted_entries(
    engine: &mut SubscriptionEngine,
    replicator: Option<&Replicator>,
    window: &mut InFlightWindow,
) {
    // Collect exhausted offsets
    let exhausted_offsets: Vec<u64> = window
        .in_flight
        .iter()
        .filter(|(_, e)| e.delivery.is_retry_exhausted())
        .map(|(off, _)| *off)
        .collect();

    if exhausted_offsets.is_empty() {
        return;
    }

    let failure_policy = engine.failure_policy().clone();
    let subscription_name = engine._subscription_name.clone();

    for offset in exhausted_offsets {
        // Peek at the entry to resolve the poison policy
        let resolution = {
            let Some(entry) = window.in_flight.get(&offset) else {
                continue;
            };
            match resolve_poisoned_delivery(
                &failure_policy,
                &subscription_name,
                replicator,
                &entry.delivery,
            )
            .await
            {
                Ok(res) => res,
                Err(e) => {
                    warn!(offset = %offset, error = %e, "poison resolution failed");
                    continue;
                }
            }
        };

        match resolution {
            PoisonResolution::Resolved => {
                // Remove from window, drain blocked, advance cursor
                if let Some(entry) = window.remove_entry(offset) {
                    let drained = window.drain_blocked_for_key(&entry.routing_key);
                    if !drained.is_empty() {
                        warn!(
                            key = %entry.routing_key,
                            drained_count = drained.len(),
                            "drained blocked messages for poisoned key"
                        );
                    }
                    if let Some(safe) = window.on_skipped(offset) {
                        if let Err(e) = engine.advance_cursor_to(safe).await {
                            warn!(error = %e, "advance_cursor_to failed on poison resolution");
                        }
                    }
                }
            }
            PoisonResolution::Blocked => {
                // Leave in place — dispatch is paused for this key.
                trace!(
                    offset = %offset,
                    "retry-exhausted Key-Shared message blocked (poison policy: Block)"
                );
            }
        }
    }
}
