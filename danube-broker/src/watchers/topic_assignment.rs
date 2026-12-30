//! Loads and unloads topics on this broker as the load manager assigns and moves them.
//!
//! Events under `/cluster/brokers/{broker_id}/` say what changed. They can be lost (the
//! watch channel is bounded), and a lost delete would leave a topic waiting for this
//! broker to seal it. So the broker also compares the topics assigned to it with the
//! topics it has loaded, and finishes interrupted hand overs: every `RESYNC_INTERVAL`,
//! and at once when events were lost.

use std::collections::HashSet;
use std::sync::Arc;

use danube_core::metadata::{MetadataError, MetadataStore, WatchEvent, WatchStream};
use futures::StreamExt;
use tokio::time::{interval, sleep, Duration, MissedTickBehavior};
use tracing::{debug, error, info, trace, warn};

use crate::{
    broker_service::BrokerService,
    metadata_storage::MetadataStorage,
    resources::{
        cluster::{broker_and_topic_of_assignment, marker_from_broker, marker_is_pending_move},
        BASE_BROKER_PATH, BASE_UNASSIGNED_PATH,
    },
    utils::join_path,
};

const RESYNC_INTERVAL: Duration = Duration::from_secs(30);
const REOPEN_DELAY: Duration = Duration::from_secs(1);

/// Open the watch, then follow assignments in the background. The watch is open when this
/// returns, so no assignment written afterwards is missed.
pub(crate) async fn watch_topic_assignments(
    meta_store: MetadataStorage,
    broker_service: Arc<BrokerService>,
    broker_id: u64,
) {
    let watcher = AssignmentWatcher {
        meta_store,
        broker_service,
        broker_id,
    };
    let events = watcher.open_watch().await;
    tokio::spawn(watcher.run(events));
}

struct AssignmentWatcher {
    meta_store: MetadataStorage,
    broker_service: Arc<BrokerService>,
    broker_id: u64,
}

impl AssignmentWatcher {
    async fn open_watch(&self) -> WatchStream {
        let path = join_path(&[BASE_BROKER_PATH, &self.broker_id.to_string()]);
        loop {
            match self.meta_store.watch(&path).await {
                Ok(events) => return events,
                Err(e) => {
                    error!(broker_id = %self.broker_id, error = %e, "failed to watch topic assignments, retrying");
                    sleep(REOPEN_DELAY).await;
                }
            }
        }
    }

    async fn run(self, mut events: WatchStream) {
        // The first tick is immediate: it covers what changed since the startup scan.
        let mut resync = interval(RESYNC_INTERVAL);
        resync.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                event = events.next() => match event {
                    Some(Ok(event)) => self.handle_event(event).await,
                    Some(Err(MetadataError::WatchError(msg))) if msg.contains("lagged") => {
                        warn!(broker_id = %self.broker_id, "topic assignment events were lost, comparing with the metadata");
                        self.resync().await;
                    }
                    Some(Err(e)) => warn!(error = %e, "error receiving a topic assignment event"),
                    None => {
                        warn!(broker_id = %self.broker_id, "topic assignment watch closed, opening it again");
                        sleep(REOPEN_DELAY).await;
                        events = self.open_watch().await;
                        self.resync().await;
                    }
                },
                _ = resync.tick() => self.resync().await,
            }
        }
    }

    async fn handle_event(&self, event: WatchEvent) {
        debug!("topic assignment event: {}", event);
        let (key, assigned) = match &event {
            WatchEvent::Put { key, .. } => (key, true),
            WatchEvent::Delete { key, .. } => (key, false),
        };
        // Other keys under the broker path (its state) are not topics.
        let topic = std::str::from_utf8(key)
            .ok()
            .and_then(broker_and_topic_of_assignment)
            .map(|(_, topic)| topic);
        match topic {
            Some(topic) if assigned => self.topic_assigned(topic).await,
            Some(topic) => self.topic_unassigned(topic).await,
            None => trace!("not a topic assignment, ignored"),
        }
    }

    /// Load assigned topics that are not loaded, and let go of loaded topics that are not
    /// assigned any more. The same handlers as for events: running one twice is harmless.
    async fn resync(&self) {
        // Read what is loaded first: a topic assigned and loaded between the two reads
        // must not look like one that was taken away.
        let loaded: HashSet<String> = self.broker_service.get_topics().into_iter().collect();
        let path = join_path(&[BASE_BROKER_PATH, &self.broker_id.to_string()]);
        let assignments = match self.meta_store.get_childrens(&path).await {
            Ok(keys) => keys,
            // An error is not "no topics": do nothing.
            Err(e) => {
                warn!(error = %e, "cannot read the topics assigned to this broker");
                return;
            }
        };
        let assigned: HashSet<String> = assignments
            .iter()
            .filter_map(|key| broker_and_topic_of_assignment(key))
            .map(|(_, topic)| topic.to_string())
            .collect();

        for topic in assigned.difference(&loaded) {
            info!(topic = %topic, "assigned topic was not loaded, loading it");
            self.topic_assigned(topic).await;
        }
        for topic in loaded.difference(&assigned) {
            info!(topic = %topic, "loaded topic is not assigned to this broker any more");
            self.topic_unassigned(topic).await;
        }
        self.finish_hand_overs(&assigned).await;
    }

    /// Hand over topics that are not loaded here any more, or never were, but that the
    /// leader still waits for: their unload stopped before the marker became `ready`.
    async fn finish_hand_overs(&self, assigned: &HashSet<String>) {
        let markers = match self.meta_store.get_childrens(BASE_UNASSIGNED_PATH).await {
            Ok(keys) => keys,
            Err(e) => {
                warn!(error = %e, "cannot read the topics that are moving");
                return;
            }
        };
        let cluster = &self.broker_service.resources.cluster;
        for topic in markers
            .iter()
            .filter_map(|key| key.strip_prefix(BASE_UNASSIGNED_PATH))
        {
            // Still assigned: the move is just starting, and its event follows.
            if assigned.contains(topic) {
                continue;
            }
            let waiting = cluster.get_unassigned_marker(topic).await.is_some_and(|m| {
                marker_is_pending_move(&m)
                    && marker_from_broker(&m) == Some(self.broker_id)
                    && m.get("ready").and_then(|r| r.as_bool()) != Some(true)
            });
            if waiting {
                info!(topic = %topic, "the leader still waits for this topic, handing it over");
                self.topic_unassigned(topic).await;
            }
        }
    }

    /// Load a topic assigned to this broker, or send it back when the broker takes no
    /// topics (draining or drained).
    async fn topic_assigned(&self, topic_name: &str) {
        let broker_key = self.broker_id.to_string();
        let cluster = &self.broker_service.resources.cluster;
        if !cluster.is_broker_active(&broker_key).await {
            self.send_back(topic_name).await;
            return;
        }

        // Cache readiness verification with fallback
        // Verify required metadata is available before creating topic
        if let Err(err) = verify_cache_readiness_with_retry(
            &self.broker_service,
            topic_name,
            3,
            Duration::from_millis(500),
        )
        .await
        {
            error!(
                topic = %topic_name,
                error = %err,
                "Cache readiness verification failed"
            );
            return;
        }

        let manager = self.broker_service.topic_manager.clone();
        match manager.ensure_local(topic_name).await {
            Ok((disp_strategy, _schema_subject)) => {
                // Get full schema info for logging
                let schema_info = match manager.get_schema_info(topic_name).await {
                    Some((subject, schema_id, schema_type)) => {
                        format!(
                            "subject={}, id={}, type={}",
                            subject, schema_id, schema_type
                        )
                    }
                    None => "none".to_string(),
                };
                info!(
                    topic = %topic_name,
                    broker_id = %self.broker_id,
                    strategy = %disp_strategy,
                    schema = %schema_info,
                    "topic created on broker"
                );
            }
            Err(err) => {
                error!(topic = %topic_name, error = %err, "Unable to create topic")
            }
        }
    }

    /// Give up an assignment and ask the leader for another broker.
    async fn send_back(&self, topic_name: &str) {
        let assignment = join_path(&[BASE_BROKER_PATH, &self.broker_id.to_string(), topic_name]);
        if let Err(e) = self.meta_store.delete(&assignment).await {
            warn!(topic = %topic_name, error = %e, "failed to send back an assignment");
            return;
        }
        let marker = serde_json::json!({
            "reason": "drain_redirect",
            "from_broker": self.broker_id
        });
        let marker_path = join_path(&[BASE_UNASSIGNED_PATH, topic_name]);
        // Never overwrite a marker: the topic may be moving already.
        if let Err(e) = self
            .meta_store
            .compare_and_swap(&marker_path, None, marker)
            .await
        {
            warn!(topic = %topic_name, error = %e, "failed to queue a sent back topic");
        }
    }

    /// The topic is not assigned to this broker any more.
    ///
    /// - A delete marker addressed to this broker: delete the topic and its stored data.
    /// - This broker's pending `unload` or `rebalance` marker: seal it and hand it over.
    /// - Anything else: release the topic locally and write nothing (it may belong to
    ///   another broker now, for example after this broker was paused past its TTL).
    async fn topic_unassigned(&self, topic_name: &str) {
        let manager = self.broker_service.topic_manager.clone();
        let cluster = &self.broker_service.resources.cluster;

        // Three outcomes. Only an explicit delete may remove stored data, and only the broker
        // the delete marker names. A move hands the topic over. Anything else (for example
        // this broker was paused and the topic failed over) releases it locally and writes
        // nothing: another broker may already own it.
        let delete_for_me = cluster
            .get_deleting_marker(topic_name)
            .await
            .and_then(|m| m.get("owner").and_then(|o| o.as_u64()))
            == Some(self.broker_id);
        let move_by_me = cluster
            .get_unassigned_marker(topic_name)
            .await
            .map(|m| marker_is_pending_move(&m) && marker_from_broker(&m) == Some(self.broker_id))
            .unwrap_or(false);

        if delete_for_me {
            if manager.topic_registry.contains_topic(topic_name) {
                if let Err(err) = manager.delete_local(topic_name).await {
                    error!(topic = %topic_name, error = %err, "Unable to delete topic");
                }
            }
            // Always remove the stored data, also when the topic was not loaded here. Keep the
            // delete marker if that fails: this broker retries at its next startup, and a
            // topic with the same name can not be recreated over the leftover data meanwhile.
            match manager.delete_storage_only(topic_name).await {
                Ok(()) => {
                    if let Err(err) = cluster.clear_deleting_marker(topic_name).await {
                        warn!(topic = %topic_name, error = %err, "Unable to clear delete marker");
                    }
                    info!(topic = %topic_name, broker_id = %self.broker_id, "Topic deleted from broker");
                }
                Err(err) => {
                    error!(topic = %topic_name, error = %err, "Unable to delete topic storage, will retry at startup");
                }
            }
        } else if move_by_me {
            match manager.unload_topic(topic_name).await {
                Ok(()) => info!(
                    topic = %topic_name,
                    broker_id = %self.broker_id,
                    "Topic unloaded locally"
                ),
                Err(err) => {
                    error!(topic = %topic_name, error = %err, "Unable to unload topic")
                }
            }
        } else if let Err(err) = manager.release_local(topic_name).await {
            error!(topic = %topic_name, error = %err, "Unable to release topic");
        }
    }
}

// Metadata readiness verification with retry and fallback
// Verifies that required metadata (policy/schema/dispatch config) is available in store
// before calling create_topic_locally() to avoid watcher ordering races
async fn verify_cache_readiness_with_retry(
    broker_service: &Arc<BrokerService>,
    topic_name: &str,
    max_retries: u32,
    retry_delay: Duration,
) -> anyhow::Result<()> {
    for attempt in 0..max_retries {
        // Check if required metadata is available in store
        let (has_dispatch, has_policies) = {
            let dispatch_strategy = broker_service
                .resources
                .topic
                .get_dispatch_strategy(topic_name)
                .await;
            let policies = broker_service
                .resources
                .topic
                .get_policies(topic_name)
                .await;

            (dispatch_strategy.is_some(), policies.is_some())
        };

        if has_dispatch {
            trace!(
                topic = %topic_name,
                attempt = %(attempt + 1),
                "cache readiness verified"
            );
            return Ok(());
        }

        if attempt < max_retries - 1 {
            trace!(
                topic = %topic_name,
                has_dispatch = %has_dispatch,
                has_policies = %has_policies,
                retry_delay = ?retry_delay,
                "Cache not ready, retrying"
            );
            sleep(retry_delay).await;
        }
    }

    warn!(
        topic = %topic_name,
        max_retries = %max_retries,
        "Cache readiness verification failed"
    );
    Err(anyhow::anyhow!(
        "Required metadata not available in store after {} retries",
        max_retries
    ))
}

#[cfg(test)]
#[path = "topic_assignment_test.rs"]
mod tests;
