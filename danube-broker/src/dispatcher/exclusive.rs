//! Exclusive dispatcher - supports Exclusive and Failover subscription types
//!
//! Routes messages to a single active consumer. If the active consumer fails,
//! failover to the next available consumer.

use std::sync::Arc;
use tokio::sync::{mpsc, watch};

use tracing::debug;

use crate::consumer::Consumer;
use crate::replicator::Replicator;

use super::commands::DispatcherCommand;
use super::subscription_engine::SubscriptionEngine;

// Import the specific implementations
pub(super) mod non_reliable;
pub(super) mod reliable;

/// Shared consumer state for exclusive dispatchers
/// Manages the list of consumers and tracks which one is active
#[derive(Debug)]
pub(super) struct ExclusiveConsumerState {
    consumers: Vec<Consumer>,
    active_consumer: Option<Consumer>,
}

impl ExclusiveConsumerState {
    pub fn new() -> Self {
        Self {
            consumers: Vec::new(),
            active_consumer: None,
        }
    }

    pub fn add_consumer(&mut self, consumer: Consumer) {
        if self.consumers.is_empty() {
            self.active_consumer = Some(consumer.clone());
        }
        self.consumers.push(consumer);
    }

    pub fn remove_consumer(&mut self, consumer_id: u64) {
        self.consumers.retain(|c| c.consumer_id != consumer_id);
        if let Some(ref ac) = self.active_consumer {
            if ac.consumer_id == consumer_id {
                self.active_consumer = None;
            }
        }
    }

    pub fn disconnect_all(&mut self) {
        self.consumers.clear();
        self.active_consumer = None;
    }

    /// Make sure the active consumer is a connected one (fail-over hand-over).
    ///
    /// - The active consumer is connected: keep it.
    /// - Otherwise promote the first connected consumer, in order of arrival.
    /// - Nobody connected: keep the current one, so a same-name reconnect resumes
    ///   without a switch. With no active consumer at all, take the first one.
    ///
    /// Returns true when a connected consumer replaced the active one.
    pub async fn ensure_active(&mut self) -> bool {
        if let Some(active) = &self.active_consumer {
            if active.get_status().await {
                return false;
            }
        }
        let mut connected = None;
        for consumer in &self.consumers {
            if consumer.get_status().await {
                connected = Some(consumer.clone());
                break;
            }
        }
        match connected {
            Some(next) => {
                debug!(
                    previous = ?self.active_consumer.as_ref().map(|c| c.consumer_id),
                    consumer_id = %next.consumer_id,
                    consumer_name = %next.consumer_name,
                    subscription = %next.subscription_name,
                    "promoting a connected consumer to active"
                );
                self.active_consumer = Some(next);
                true
            }
            None => {
                if self.active_consumer.is_none() {
                    self.active_consumer = self.consumers.first().cloned();
                }
                false
            }
        }
    }

    pub fn active_consumer_id(&self) -> Option<u64> {
        self.active_consumer.as_ref().map(|c| c.consumer_id)
    }

    pub fn active_consumer_mut(&mut self) -> Option<&mut Consumer> {
        self.active_consumer.as_mut()
    }

    pub fn has_active_consumer(&self) -> bool {
        self.active_consumer.is_some()
    }
}

/// Thin namespace for spawning exclusive dispatcher background tasks.
/// The actual Dispatcher struct lives in the parent module.
pub(super) struct ExclusiveDispatcher;

impl ExclusiveDispatcher {
    pub(super) async fn dispatch_non_reliable(
        state: &mut ExclusiveConsumerState,
        message: danube_core::message::StreamMessage,
    ) -> anyhow::Result<()> {
        non_reliable::dispatch(state, message).await
    }

    /// Spawn the reliable exclusive background task.
    pub(super) fn start_reliable(
        engine: SubscriptionEngine,
        replicator: Option<Arc<Replicator>>,
        control_rx: mpsc::Receiver<DispatcherCommand>,
        ready_tx: watch::Sender<bool>,
    ) {
        reliable::start(engine, replicator, control_rx, ready_tx);
    }
}

#[cfg(test)]
#[path = "exclusive_test.rs"]
mod tests;
