//! Dispatcher facade — public API for message dispatch.
//!
//! # Module Structure
//!
//! - [`pending_delivery`] — Per-message delivery state machine (retry, backoff, exhaustion)
//! - [`metrics`] — Subscription dispatch metric helpers
//! - [`poison_handler`] — DLQ/Drop/Block terminal handling for poisoned messages
//! - [`subscription_engine`] — Stream polling, progress persistence, failure-aware lifecycle
//! - [`commands`] — DispatcherCommand enum (internal command protocol)
//! - [`exclusive`] — Exclusive/Failover dispatcher (single active consumer)
//! - [`shared`] — Shared dispatcher (round-robin across consumers)
//! - [`key_shared`] — Key-Shared dispatcher (per-key ordering, parallel keys)

use anyhow::{anyhow, Result};
use danube_core::message::StreamMessage;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex};

use crate::{
    consumer::Consumer,
    message::{AckMessage, NackMessage},
    replicator::Replicator,
};

// ── Module declarations ─────────────────────────────────────────────────

pub(crate) mod commands;
pub(crate) mod dispatch_window;
pub(crate) mod exclusive;
pub(crate) mod key_shared;
pub(crate) mod metrics;
pub(crate) mod pending_delivery;
pub(crate) mod poison_handler;
pub(crate) mod shared;
pub(crate) mod subscription_engine;

use commands::DispatcherCommand;
use exclusive::ExclusiveDispatcher;
use shared::SharedDispatcher;
use subscription_engine::SubscriptionEngine;

// ── Dispatcher types ────────────────────────────────────────────────────

#[derive(Debug, Clone)]
enum DispatcherHandle {
    NonReliableExclusive(Arc<Mutex<exclusive::ExclusiveConsumerState>>),
    NonReliableShared(Arc<Mutex<shared::SharedConsumerState>>),
    NonReliableKeyShared(Arc<Mutex<key_shared::consumer_state::KeySharedConsumerState>>),
    Reliable {
        control_tx: mpsc::Sender<DispatcherCommand>,
        ready_rx: watch::Receiver<bool>,
    },
}

#[derive(Debug)]
pub(crate) enum DispatchStrategy {
    // Does not store messages, sends them directly to the dispatcher
    NonReliable,
    // Stores messages for reliable delivery
    Reliable,
}

/// Single dispatcher handle — a thin facade over an mpsc command channel.
#[derive(Debug, Clone)]
pub(crate) struct Dispatcher {
    handle: DispatcherHandle,
}

impl Dispatcher {
    // ── Factory constructors ────────────────────────────────────────────

    /// Non-reliable exclusive (fire-and-forget, single active consumer).
    pub(crate) fn non_reliable_exclusive() -> Self {
        Self {
            handle: DispatcherHandle::NonReliableExclusive(Arc::new(Mutex::new(
                exclusive::ExclusiveConsumerState::new(),
            ))),
        }
    }

    /// Non-reliable shared (fire-and-forget, round-robin).
    pub(crate) fn non_reliable_shared() -> Self {
        Self {
            handle: DispatcherHandle::NonReliableShared(Arc::new(Mutex::new(
                shared::SharedConsumerState::new(Arc::new(AtomicUsize::new(0))),
            ))),
        }
    }

    /// Non-reliable Key-Shared (fire-and-forget, key-based routing).
    pub(crate) fn non_reliable_key_shared() -> Self {
        Self {
            handle: DispatcherHandle::NonReliableKeyShared(Arc::new(Mutex::new(
                key_shared::consumer_state::KeySharedConsumerState::new(),
            ))),
        }
    }

    /// Reliable exclusive (ack-gating, single active consumer, heartbeat).
    pub(crate) fn reliable_exclusive(
        engine: SubscriptionEngine,
        replicator: Option<Arc<Replicator>>,
    ) -> Self {
        let (control_tx, control_rx) = mpsc::channel(32);
        let (ready_tx, ready_rx) = watch::channel(false);
        ExclusiveDispatcher::start_reliable(engine, replicator, control_rx, ready_tx);
        Self {
            handle: DispatcherHandle::Reliable {
                control_tx,
                ready_rx,
            },
        }
    }

    /// Reliable shared (ack-gating, round-robin, heartbeat).
    pub(crate) fn reliable_shared(
        engine: SubscriptionEngine,
        replicator: Option<Arc<Replicator>>,
    ) -> Self {
        let (control_tx, control_rx) = mpsc::channel(32);
        let (ready_tx, ready_rx) = watch::channel(false);
        SharedDispatcher::start_reliable(engine, replicator, control_rx, ready_tx);
        Self {
            handle: DispatcherHandle::Reliable {
                control_tx,
                ready_rx,
            },
        }
    }

    /// Reliable Key-Shared (ack-gating, per-key ordering, heartbeat).
    pub(crate) fn reliable_key_shared(
        engine: SubscriptionEngine,
        replicator: Option<Arc<Replicator>>,
    ) -> Self {
        let (control_tx, control_rx) = mpsc::channel(128); // larger buffer for multi-key dispatch
        let (ready_tx, ready_rx) = watch::channel(false);
        key_shared::reliable::start(engine, replicator, control_rx, ready_tx);
        Self {
            handle: DispatcherHandle::Reliable {
                control_tx,
                ready_rx,
            },
        }
    }

    // ── Public API (written once) ───────────────────────────────────────

    /// Block until the dispatcher is ready.
    /// Used by: reliable only (non-reliable dispatchers are ready immediately).
    pub(crate) async fn ready(&self) {
        if let DispatcherHandle::Reliable { ready_rx, .. } = &self.handle {
            if *ready_rx.borrow() {
                return;
            }
            let mut rx = ready_rx.clone();
            while rx.changed().await.is_ok() {
                if *rx.borrow() {
                    break;
                }
            }
        }
    }

    /// Push a single message for immediate dispatch.
    /// Used by: non-reliable only (reliable dispatchers are stream-driven via notifier).
    pub(crate) async fn dispatch_message(&self, message: StreamMessage) -> Result<()> {
        match &self.handle {
            DispatcherHandle::NonReliableExclusive(state) => {
                let mut state = state.lock().await;
                ExclusiveDispatcher::dispatch_non_reliable(&mut state, message).await
            }
            DispatcherHandle::NonReliableShared(state) => {
                let mut state = state.lock().await;
                SharedDispatcher::dispatch_non_reliable(&mut state, message).await
            }
            DispatcherHandle::NonReliableKeyShared(state) => {
                let mut state = state.lock().await;
                key_shared::non_reliable::dispatch(&mut state, message).await
            }
            DispatcherHandle::Reliable { .. } => Err(anyhow!(
                "Reliable dispatcher is stream-driven, not push-per-message"
            )),
        }
    }

    /// Acknowledge a previously dispatched message.
    /// Used by: reliable only.
    pub(crate) async fn ack_message(&self, ack_msg: AckMessage) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::MessageAcked(ack_msg))
                .await
                .map_err(|_| anyhow!("Failed to send ack command")),
            _ => Ok(()),
        }
    }

    pub(crate) async fn nack_message(&self, nack_msg: NackMessage) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::MessageNacked(nack_msg))
                .await
                .map_err(|_| anyhow!("Failed to send nack command")),
            _ => Ok(()),
        }
    }

    pub(crate) fn wake_dispatch(&self) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => {
                match control_tx.try_send(DispatcherCommand::PollAndDispatch) {
                    Ok(()) => Ok(()),
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // Coalesce wakeups: a poll command is already queued in the control channel.
                        // Since the reliable dispatch loop drains messages until no more are ready
                        // or the window is exhausted, dropping redundant poll signals is completely safe.
                        Ok(())
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        Err(anyhow!("Failed to wake dispatcher: channel closed"))
                    }
                }
            }
            _ => Ok(()),
        }
    }

    /// Register a new consumer with the dispatcher.
    /// Used by: both reliable and non-reliable.
    pub(crate) async fn add_consumer(&self, consumer: Consumer) -> Result<()> {
        match &self.handle {
            DispatcherHandle::NonReliableExclusive(state) => {
                state.lock().await.add_consumer(consumer);
                Ok(())
            }
            DispatcherHandle::NonReliableShared(state) => {
                state.lock().await.add_consumer(consumer);
                Ok(())
            }
            DispatcherHandle::NonReliableKeyShared(state) => {
                state.lock().await.add_consumer(consumer, Vec::new());
                Ok(())
            }
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::AddConsumer(consumer))
                .await
                .map_err(|_| anyhow!("Failed to send add consumer command")),
        }
    }

    /// Register a Key-Shared consumer with key filter patterns.
    pub(crate) async fn add_consumer_with_filters(
        &self,
        consumer: Consumer,
        key_filters: Vec<String>,
    ) -> Result<()> {
        match &self.handle {
            DispatcherHandle::NonReliableKeyShared(state) => {
                state.lock().await.add_consumer(consumer, key_filters);
                Ok(())
            }
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::AddConsumerKeyShared(
                    consumer,
                    key_filters,
                ))
                .await
                .map_err(|_| anyhow!("Failed to send add Key-Shared consumer command")),
            _ => {
                // Fallback for non-key-shared: ignore filters, add normally
                self.add_consumer(consumer).await
            }
        }
    }

    /// Remove a consumer by ID.
    /// Used by: both reliable and non-reliable.
    #[allow(dead_code)]
    pub(crate) async fn remove_consumer(&self, consumer_id: u64) -> Result<()> {
        match &self.handle {
            DispatcherHandle::NonReliableExclusive(state) => {
                state.lock().await.remove_consumer(consumer_id);
                Ok(())
            }
            DispatcherHandle::NonReliableShared(state) => {
                state.lock().await.remove_consumer(consumer_id);
                Ok(())
            }
            DispatcherHandle::NonReliableKeyShared(state) => {
                state.lock().await.remove_consumer(consumer_id);
                Ok(())
            }
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::RemoveConsumer(consumer_id))
                .await
                .map_err(|_| anyhow!("Failed to send remove consumer command")),
        }
    }

    /// Disconnect all consumers (flushes progress for reliable dispatchers).
    /// Used by: both reliable and non-reliable.
    /// Disconnect all consumers. With `persist: false` nothing is written to the
    /// metadata store and the dispatcher stops persisting progress (topic lost to
    /// another owner).
    pub(crate) async fn disconnect_all_consumers(&self, persist: bool) -> Result<()> {
        match &self.handle {
            DispatcherHandle::NonReliableExclusive(state) => {
                state.lock().await.disconnect_all();
                Ok(())
            }
            DispatcherHandle::NonReliableShared(state) => {
                state.lock().await.disconnect_all();
                Ok(())
            }
            DispatcherHandle::NonReliableKeyShared(state) => {
                state.lock().await.disconnect_all();
                Ok(())
            }
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::DisconnectAllConsumers { persist })
                .await
                .map_err(|_| anyhow!("Failed to send disconnect all command")),
        }
    }

    /// Clear pending ack state so the next message can be dispatched.
    /// Used by: reliable only.
    ///
    /// `consumer_id` scopes the retry to entries assigned to that consumer
    /// (relevant for shared subscriptions where other consumers are still healthy).
    pub(crate) async fn reset_pending(&self, consumer_id: u64) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::RetryNow {
                    reason: None,
                    consumer_id: Some(consumer_id),
                })
                .await
                .map_err(|_| anyhow!("Failed to send reset pending command")),
            _ => Ok(()),
        }
    }

    /// Force flush durable subscription progress and wait until it is done.
    /// Used by: reliable only.
    pub(crate) async fn flush_progress_now(&self) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                control_tx
                    .send(DispatcherCommand::FlushProgressNow(Some(tx)))
                    .await
                    .map_err(|_| anyhow!("Failed to send flush progress command"))?;
                rx.await
                    .map_err(|_| anyhow!("dispatcher dropped the flush reply"))
            }
            _ => Ok(()),
        }
    }

    /// Live window state of a reliable dispatcher. `None` for non-reliable dispatchers,
    /// or when the dispatcher does not answer within one second (it is busy or stuck).
    pub(crate) async fn window_status(&self) -> Option<commands::WindowStatus> {
        let DispatcherHandle::Reliable { control_tx, .. } = &self.handle else {
            return None;
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let limit = std::time::Duration::from_secs(1);
        tokio::time::timeout(limit, control_tx.send(DispatcherCommand::WindowStatus(tx)))
            .await
            .ok()?
            .ok()?;
        tokio::time::timeout(limit, rx).await.ok()?.ok()
    }

    pub(crate) async fn extend_visibility(
        &self,
        offset: u64,
        extension_ms: u64,
    ) -> Result<Option<u64>> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                control_tx
                    .send(DispatcherCommand::ExtendVisibility {
                        offset,
                        extension_ms,
                        reply: Some(tx),
                    })
                    .await
                    .map_err(|_| anyhow!("Failed to send extend visibility command"))?;
                Ok(rx.await.unwrap_or(None))
            }
            _ => Ok(None),
        }
    }

    pub(crate) async fn report_progress(
        &self,
        offset: u64,
        checkpoint: Vec<u8>,
        extension_ms: u64,
    ) -> Result<bool> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                control_tx
                    .send(DispatcherCommand::ReportProgress {
                        offset,
                        checkpoint,
                        extension_ms,
                        reply: Some(tx),
                    })
                    .await
                    .map_err(|_| anyhow!("Failed to send report progress command"))?;
                Ok(rx.await.unwrap_or(false))
            }
            _ => Ok(false),
        }
    }

    pub(crate) async fn cancel_root(&self, root_msg_id: String) -> Result<u32> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                control_tx
                    .send(DispatcherCommand::CancelRoot {
                        root_msg_id,
                        reply: Some(tx),
                    })
                    .await
                    .map_err(|_| anyhow!("Failed to send cancel root command"))?;
                Ok(rx.await.unwrap_or(0))
            }
            _ => Ok(0),
        }
    }

    /// Push an updated failure policy to a reliable dispatcher.
    pub(crate) async fn update_failure_policy(
        &self,
        policy: crate::subscription::SubscriptionFailurePolicy,
    ) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::UpdateFailurePolicy(policy))
                .await
                .map_err(|_| anyhow!("Failed to send update failure policy command")),
            _ => Ok(()),
        }
    }

    /// Push an updated `max_unacked_messages` window size to a reliable dispatcher.
    pub(crate) async fn update_max_unacked(&self, max_unacked: usize) -> Result<()> {
        match &self.handle {
            DispatcherHandle::Reliable { control_tx, .. } => control_tx
                .send(DispatcherCommand::UpdateMaxUnacked(max_unacked))
                .await
                .map_err(|_| anyhow!("Failed to send update max unacked command")),
            _ => Ok(()),
        }
    }
}
