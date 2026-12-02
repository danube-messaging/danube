pub(crate) mod config;
mod rankings;
pub(crate) mod rebalancing;

#[cfg(test)]
#[path = "load_manager/rebalancing_test.rs"]
mod rebalancing_test;

use crate::broker_metrics::BROKER_ASSIGNMENTS_TOTAL;
use crate::danube_service::load_report::{LoadReport, TopicLoad};
use crate::metadata_storage::MetadataStorage;
use anyhow::{anyhow, Result};
use danube_core::metadata::{MetaOptions, MetadataError, MetadataStore, WatchEvent, WatchStream};
use futures::stream::StreamExt;
use metrics::counter;
use rebalancing::{ImbalanceMetrics, RebalancingMove};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::{
    resources::{
        BASE_BROKER_LOAD_PATH, BASE_BROKER_PATH, BASE_REGISTER_PATH, BASE_UNASSIGNED_PATH,
    },
    utils::join_path,
};

use super::leader_election::{LeaderElection, LeaderElectionState};

/// LoadManager - Distributed Broker Load Balancing and Failover Management
///
/// The LoadManager is a critical component of the Danube messaging system that handles:
///
/// ## Core Responsibilities:
/// - **Load Distribution**: Monitors broker resource usage and distributes topic assignments
/// - **Dynamic Rebalancing**: Redistributes topics when brokers join or leave the cluster  
/// - **Failover Management**: Handles broker failures by reallocating topics to healthy brokers
/// - **Resource Optimization**: Uses ranking algorithms to optimize broker utilization
///
/// ## Architecture:
/// The LoadManager operates as a centralized coordinator that:
/// 1. Watches broker load metrics via metadata store events
/// 2. Calculates broker rankings based on resource utilization
/// 3. Assigns new topics to the least loaded brokers
/// 4. Handles broker failures by cleaning up assignments and marking topics for reassignment
///
/// ## Thread Safety:
/// All internal state is protected by Arc<Mutex> or atomic operations for safe concurrent access.
#[derive(Debug, Clone)]
pub(crate) struct LoadManager {
    pub(crate) broker_id: u64,
    pub(crate) meta_store: MetadataStorage,
    pub(crate) brokers_usage: Arc<Mutex<HashMap<u64, LoadReport>>>,
    pub(crate) rankings: Arc<Mutex<Vec<(u64, usize)>>>,
    next_broker: Arc<Mutex<Option<u64>>>,
    assignment_strategy: Arc<std::sync::RwLock<config::AssignmentStrategy>>,
    load_report_interval_seconds: Arc<std::sync::atomic::AtomicU64>,
    rebalancing_config: Arc<std::sync::RwLock<Option<config::RebalancingConfig>>>,
    /// Total time a broker may stay unresponsive before its topics move (seconds).
    failover_delay_seconds: Arc<std::sync::atomic::AtomicU64>,
    /// The broker's storage factory, to tell whether cluster storage is shared.
    storage_factory: Arc<std::sync::RwLock<Option<danube_persistent_storage::StorageFactory>>>,
}

/// Result of [`LoadManager::try_assign_marker`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AssignOutcome {
    /// No marker at that key (already handled).
    NoMarker,
    /// The topic already has an owner; the leader scan decides about the marker.
    HasOwner,
    /// An unload or rebalance is still sealing on its source broker.
    Waiting,
    /// No registered and active broker to assign to.
    NoBroker,
    /// Another claim or a newer marker won.
    ClaimLost,
    /// Assigned to this broker.
    Assigned(u64),
}

impl LoadManager {
    /// Creates a new LoadManager instance with default configuration
    /// (Used in tests only - production code should use `with_config`)
    #[cfg(test)]
    pub fn new(broker_id: u64, meta_store: MetadataStorage) -> Self {
        Self::with_config(
            broker_id,
            meta_store,
            config::AssignmentStrategy::default(),
            None,
        )
    }

    /// Creates a new LoadManager instance with full configuration
    pub fn with_config(
        broker_id: u64,
        meta_store: MetadataStorage,
        assignment_strategy: config::AssignmentStrategy,
        rebalancing_config: Option<config::RebalancingConfig>,
    ) -> Self {
        LoadManager {
            broker_id,
            meta_store,
            brokers_usage: Arc::new(Mutex::new(HashMap::new())),
            rankings: Arc::new(Mutex::new(Vec::new())),
            next_broker: Arc::new(Mutex::new(Some(broker_id))),
            assignment_strategy: Arc::new(std::sync::RwLock::new(assignment_strategy)),
            load_report_interval_seconds: Arc::new(std::sync::atomic::AtomicU64::new(30)),
            rebalancing_config: Arc::new(std::sync::RwLock::new(rebalancing_config)),
            failover_delay_seconds: Arc::new(std::sync::atomic::AtomicU64::new(
                config::default_failover_delay(),
            )),
            storage_factory: Arc::new(std::sync::RwLock::new(None)),
        }
    }

    /// Update LoadManager configuration live via Raft control plane.
    pub fn update_config(&self, cfg: config::LoadManagerConfig) {
        {
            let mut strategy = self
                .assignment_strategy
                .write()
                .expect("assignment strategy lock");
            *strategy = cfg.assignment_strategy;
        }
        self.load_report_interval_seconds.store(
            cfg.load_report_interval_seconds.max(1),
            std::sync::atomic::Ordering::Relaxed,
        );
        {
            let mut rebalancing = self
                .rebalancing_config
                .write()
                .expect("rebalancing config lock");
            *rebalancing = Some(cfg.rebalancing);
        }
        self.failover_delay_seconds.store(
            cfg.failover_delay_seconds,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Give the load manager the broker's storage factory (cluster mode startup).
    pub(crate) fn set_storage_factory(&self, factory: danube_persistent_storage::StorageFactory) {
        *self.storage_factory.write().expect("storage factory lock") = Some(factory);
    }

    /// True when cluster storage is shared (shared filesystem or object store). Unknown
    /// (not set yet) counts as local, the conservative answer.
    pub(crate) fn has_shared_storage(&self) -> bool {
        self.storage_factory
            .read()
            .expect("storage factory lock")
            .as_ref()
            .map_or(false, |f| f.has_shared_storage())
    }

    /// Total time a broker may stay unresponsive before its topics move (seconds).
    pub(crate) fn failover_delay_seconds(&self) -> u64 {
        self.failover_delay_seconds
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Return a snapshot of the effective LoadManagerConfig.
    pub fn current_config(&self) -> config::LoadManagerConfig {
        let assignment_strategy = self
            .assignment_strategy
            .read()
            .expect("assignment strategy lock")
            .clone();
        let load_report_interval_seconds = self
            .load_report_interval_seconds
            .load(std::sync::atomic::Ordering::Relaxed);
        let rebalancing = self
            .rebalancing_config
            .read()
            .expect("rebalancing config lock")
            .clone()
            .unwrap_or_default();

        config::LoadManagerConfig {
            assignment_strategy,
            load_report_interval_seconds,
            rebalancing,
            failover_delay_seconds: self.failover_delay_seconds(),
        }
    }

    pub fn load_report_interval_handle(&self) -> Arc<std::sync::atomic::AtomicU64> {
        Arc::clone(&self.load_report_interval_seconds)
    }

    pub fn set_load_report_interval_seconds(&self, seconds: u64) {
        self.load_report_interval_seconds
            .store(seconds.max(1), std::sync::atomic::Ordering::Relaxed);
    }
    /// Initializes the LoadManager and starts watching for cluster events
    ///
    /// ## Purpose:
    /// Bootstraps the LoadManager by loading initial broker state and setting up
    /// event watchers for dynamic load balancing and topic assignment.
    ///
    /// ## Initialization Process:
    /// 1. **Load Initial State**: Fetches current broker load reports from metadata store
    /// 2. **Calculate Rankings**: Computes initial broker rankings based on resource usage
    /// 3. **Setup Watchers**: Creates event streams for real-time cluster monitoring
    ///
    /// ## Watched Paths:
    /// - **`/cluster/load`**: Broker load reports (CPU, memory, topic counts)
    ///   - Used to recalculate rankings and update load balancing decisions
    /// - **`/cluster/unassigned`**: New topics awaiting broker assignment
    ///   - Triggers topic assignment to least loaded brokers
    /// - **`/cluster/register`**: Broker registration/deregistration events
    ///   - Handles broker join/leave events for cluster membership
    ///
    /// ## Returns:
    /// A combined `WatchStream` that emits events from all monitored paths.
    /// The caller should process these events to handle load balancing and assignments.
    pub async fn bootstrap(&mut self, _broker_id: u64) -> Result<WatchStream> {
        // Initialize broker state from metadata store
        // First fetch registered brokers to ensure all brokers participate in assignment
        self.fetch_registered_brokers().await?;
        // Then fetch load reports (will update entries with real data if available)
        self.fetch_initial_load().await?;

        // Calculate initial broker rankings using configured strategy
        self.calculate_rankings().await;

        // Setup event watchers for dynamic cluster management
        let mut streams = Vec::new();
        let prefixes = vec![
            BASE_BROKER_LOAD_PATH.to_string(),
            BASE_UNASSIGNED_PATH.to_string(),
            BASE_REGISTER_PATH.to_string(),
        ];

        for prefix in prefixes {
            let watch_stream = self.meta_store.watch(&prefix).await?;
            streams.push(watch_stream);
        }

        // Combine multiple watch streams into one
        let combined_stream = futures::stream::select_all(streams);
        Ok(WatchStream::new(combined_stream))
    }

    /// Fetches initial broker load data from the metadata store
    ///
    /// ## Purpose:
    /// Loads the current load reports for all active brokers in the cluster.
    /// This provides the baseline data needed for calculating broker rankings
    /// and making informed load balancing decisions.
    ///
    /// ## Process:
    /// 1. **Query Metadata Store**: Retrieves all keys under `/cluster/load/` path
    /// 2. **Parse Broker IDs**: Extracts broker IDs from the key paths
    /// 3. **Deserialize Load Reports**: Converts JSON data to `LoadReport` structs
    /// 4. **Update Internal State**: Populates the `brokers_usage` HashMap
    pub(crate) async fn fetch_initial_load(&self) -> Result<()> {
        // `get_bulk` returns every key under the prefix. (`get` with `WithPrefix` returns
        // only the first value, which left the load view empty after a restart.)
        let entries = self.meta_store.get_bulk(BASE_BROKER_LOAD_PATH).await?;
        let mut brokers_usage = self.brokers_usage.lock().await;
        for entry in entries {
            let broker_id = match entry
                .key
                .rsplit('/')
                .next()
                .and_then(|s| s.parse::<u64>().ok())
            {
                Some(id) => id,
                None => continue,
            };
            match serde_json::from_slice::<LoadReport>(&entry.value) {
                Ok(load_report) => {
                    brokers_usage.insert(broker_id, load_report);
                }
                Err(e) => warn!(broker_id, error = %e, "skipping unreadable load report"),
            }
        }
        Ok(())
    }

    /// Fetches registered brokers and initializes them in brokers_usage with empty load reports.
    /// This ensures all registered brokers participate in topic assignment immediately,
    /// even if they haven't published a load report yet.
    async fn fetch_registered_brokers(&self) -> Result<()> {
        let registered = self.registered_brokers().await;
        let mut brokers_usage = self.brokers_usage.lock().await;
        for broker_id in registered {
            // Only add if not already present (don't overwrite existing load data)
            if !brokers_usage.contains_key(&broker_id) {
                info!(
                    broker_id = %broker_id,
                    "initializing registered broker with empty load report"
                );
                brokers_usage.insert(broker_id, LoadReport::empty(broker_id));
            }
        }
        Ok(())
    }

    /// Main event processing loop for LoadManager cluster coordination
    ///
    /// ## Purpose:
    /// Continuously processes metadata store events to handle cluster state changes,
    /// topic assignments, broker registrations, and load updates. This is the core
    /// coordination loop that maintains cluster-wide load balancing.
    ///
    /// ## Event Processing:
    /// The function monitors three main event categories:
    ///
    /// ### **Unassigned Topics** (`/cluster/unassigned/`)
    /// - New topics requiring broker assignment
    /// - Topics from failed brokers needing reassignment
    /// - Triggers load-balanced topic allocation
    ///
    /// ### **Broker Registration** (`/cluster/register/`)
    /// - Broker join/leave events
    /// - Updates cluster membership and rankings
    /// - Handles broker lifecycle management
    ///
    /// ### **Load Updates** (`/cluster/load/`)
    /// - Real-time broker resource utilization reports
    /// - Triggers ranking recalculation
    /// - Maintains current load balancing state
    ///
    /// ## Leader Election Integration:
    /// Only the elected leader processes assignment events to prevent conflicts.
    /// All brokers can process load updates for local state consistency.
    pub(crate) async fn start(
        &mut self,
        mut watch_stream: WatchStream,
        broker_id: u64,
        leader_election: LeaderElection,
    ) {
        while let Some(result) = watch_stream.next().await {
            match result {
                Ok(event) => {
                    let state = leader_election.get_state().await;

                    match &event {
                        WatchEvent::Put { key, value, .. } => {
                            // Handle different paths
                            if key.starts_with(BASE_UNASSIGNED_PATH.as_bytes()) {
                                if let Err(e) =
                                    self.handle_unassigned_topic(&key, &value, state).await
                                {
                                    error!(error = %e, "error handling unassigned topic");
                                }
                            } else if key.starts_with(BASE_REGISTER_PATH.as_bytes()) {
                                if let Err(e) = self.handle_broker_registration(&event, state).await
                                {
                                    error!(error = %e, "error handling broker registration");
                                }
                            } else if key.starts_with(BASE_BROKER_LOAD_PATH.as_bytes()) {
                                if let Err(e) = self
                                    .handle_load_update(&key, &value, state, broker_id)
                                    .await
                                {
                                    error!(error = %e, "error handling load update");
                                }
                            }
                        }
                        WatchEvent::Delete { key, .. } => {
                            if key.starts_with(BASE_REGISTER_PATH.as_bytes()) {
                                if let Err(e) = self.handle_broker_registration(&event, state).await
                                {
                                    error!(error = %e, "error handling broker registration");
                                }
                            }
                        }
                    }
                }
                Err(MetadataError::WatchError(msg)) if msg.contains("lagged") => {
                    warn!("watch stream lagged — resyncing load manager state");
                    if let Err(e) = self.fetch_initial_load().await {
                        error!(error = %e, "failed to resync load reports after lag");
                    }
                    if let Err(e) = self.fetch_registered_brokers().await {
                        error!(error = %e, "failed to resync registered brokers after lag");
                    }
                }
                Err(e) => {
                    error!(error = %e, "error receiving watch event");
                }
            }
        }
    }

    /// Handles assignment of unassigned topics to available brokers
    ///
    /// ## Purpose:
    /// Processes unassigned topic events from the metadata store and assigns them
    /// to the least loaded broker. This is triggered when new topics are created
    /// or when topics need reassignment after broker failures.
    ///
    /// ## Leader-Only Operation:
    /// Only the elected cluster leader processes topic assignments to prevent
    /// conflicts and ensure consistent assignment decisions across the cluster.
    ///
    /// ## Process:
    /// 1. **Leader Check**: Verifies current broker is the elected leader
    /// 2. **Key Validation**: Converts byte key to UTF-8 string format
    /// 3. **Assignment Delegation**: Calls `assign_topic_to_broker()` with event data
    ///
    /// ## Event Flow:
    /// - Unassigned topics appear at `/cluster/unassigned/{namespace}/{topic}`
    /// - Leader processes the event and selects optimal broker
    /// - Topic gets assigned to `/cluster/brokers/{broker_id}/{namespace}/{topic}`
    /// - Unassigned entry is removed after successful assignment
    async fn handle_unassigned_topic(
        &mut self,
        key: &[u8],
        value: &[u8],
        state: LeaderElectionState,
    ) -> Result<()> {
        // Only leader assigns topics
        if state != LeaderElectionState::Leading {
            return Ok(());
        }

        let key_str =
            std::str::from_utf8(key).map_err(|e| anyhow!("Invalid UTF-8 in key: {}", e))?;

        info!(topic = %key_str, "attempting to assign the new topic to a broker");

        // Create WatchEvent for assign_topic_to_broker
        self.assign_topic_to_broker(WatchEvent::Put {
            key: key.to_vec(),
            value: value.to_vec(),
            mod_revision: None,
            version: None,
        })
        .await;

        Ok(())
    }

    /// Handles broker registration and deregistration events
    ///
    /// ## Purpose:
    /// Processes broker lifecycle events to maintain accurate cluster membership
    /// and handle broker failures. Updates internal state and triggers topic
    /// reassignment when brokers leave the cluster.
    ///
    /// ## Leader-Only Operation:
    /// Only the elected cluster leader processes broker registration events to
    /// ensure consistent cluster state management and prevent coordination conflicts.
    ///
    /// ## Event Types:
    ///
    /// ### **Broker Deregistration** (Delete Events)
    /// When a broker leaves or fails:
    /// 1. **Parse Broker ID**: Extracts broker ID from the registration key
    /// 2. **Update Internal State**: Removes broker from usage tracking and rankings
    /// 3. **Trigger Failover**: Calls `delete_topic_allocation()` to reassign topics
    ///
    /// ### **Broker Registration** (Put Events)
    /// New broker joins are handled implicitly through load report updates.
    /// Registration put events are currently no-ops.
    ///
    /// ## Failover Process:
    /// When a broker fails:
    /// - Removes broker from `brokers_usage` HashMap
    /// - Removes broker from `rankings` vector
    /// - Calls `delete_topic_allocation()` to clean up assignments
    /// - Creates unassigned entries for topic reassignment
    async fn handle_broker_registration(
        &mut self,
        event: &WatchEvent,
        state: LeaderElectionState,
    ) -> Result<()> {
        // Only leader handles broker registration
        if state != LeaderElectionState::Leading {
            return Ok(());
        }

        match event {
            WatchEvent::Delete { key, .. } => {
                let key_str = std::str::from_utf8(&key)
                    .map_err(|e| anyhow!("Invalid UTF-8 in key: {}", e))?;

                let remove_broker = match key_str.split('/').last().unwrap().parse::<u64>() {
                    Ok(id) => id,
                    Err(err) => {
                        error!(error = %err, "unable to parse the broker id");
                        return Ok(());
                    }
                };

                // The leader is processing this event, so it is alive. Its own
                // registration expired because it was paused (laptop sleep, VM pause,
                // long GC): it registers again on its next renewal. Never fail over
                // the leader's own topics, in particular on a single-broker cluster.
                if remove_broker == self.broker_id {
                    warn!(
                        broker_id = %remove_broker,
                        "own registration expired while this broker was paused, keeping its topics"
                    );
                    return Ok(());
                }

                info!(broker_id = %remove_broker, "broker is no longer alive");

                // A failover delay longer than the registration TTL: the leader's
                // reconciler moves the topics once the broker has been gone that long.
                let delay_after_ttl = self
                    .failover_delay_seconds()
                    .saturating_sub(config::REGISTRATION_TTL_SECONDS);

                // Remove from brokers usage
                {
                    let mut brokers_usage_lock = self.brokers_usage.lock().await;
                    brokers_usage_lock.remove(&remove_broker);
                }

                // Remove from rankings
                {
                    let mut rankings_lock = self.rankings.lock().await;
                    rankings_lock.retain(|&(entry_id, _)| entry_id != remove_broker);
                }

                if delay_after_ttl > 0 {
                    info!(
                        broker_id = %remove_broker,
                        wait_secs = delay_after_ttl,
                        "failover delayed, the broker may still come back"
                    );
                    return Ok(());
                }

                // Trigger topic reassignment for failed broker
                if let Err(err) = self.delete_topic_allocation(remove_broker).await {
                    error!(
                        broker_id = %remove_broker,
                        error = %err,
                        "unable to delete resources of the unregistered broker"
                    );
                }
            }
            WatchEvent::Put { key, .. } => {
                // Initialize newly registered broker in brokers_usage with empty load report
                // This ensures the broker participates in topic assignment immediately,
                // even before its first load report is published
                let key_str = std::str::from_utf8(&key)
                    .map_err(|e| anyhow!("Invalid UTF-8 in key: {}", e))?;

                let new_broker = match key_str.split('/').last().unwrap().parse::<u64>() {
                    Ok(id) => id,
                    Err(err) => {
                        error!(error = %err, "unable to parse the broker id from registration");
                        return Ok(());
                    }
                };

                // Only add if not already present (avoid overwriting actual load data)
                let mut brokers_usage_lock = self.brokers_usage.lock().await;
                if !brokers_usage_lock.contains_key(&new_broker) {
                    info!(broker_id = %new_broker, "initializing new broker with empty load report for fair topic distribution");
                    brokers_usage_lock.insert(new_broker, LoadReport::empty(new_broker));
                    drop(brokers_usage_lock);

                    // Recalculate rankings to include the new broker
                    self.calculate_rankings().await;
                }
            }
        }
        Ok(())
    }

    async fn handle_load_update(
        &mut self,
        key: &[u8],
        value: &[u8],
        state: LeaderElectionState,
        broker_id: u64,
    ) -> Result<()> {
        // Process the event locally
        self.process_event(WatchEvent::Put {
            key: key.to_vec(),
            value: value.to_vec(),
            mod_revision: None,
            version: None,
        })
        .await?;

        // Only leader proceeds with rankings calculation
        if state != LeaderElectionState::Leading {
            return Ok(());
        }

        // Leader calculates new rankings using configured strategy
        self.calculate_rankings().await;

        // Update next_broker based on rankings
        let next_broker = self
            .rankings
            .lock()
            .await
            .get(0)
            .get_or_insert(&(broker_id, 0))
            .0;

        *self.next_broker.lock().await = Some(next_broker);

        Ok(())
    }

    /// Event-path entry: assign the topic of an `/cluster/unassigned` Put event.
    ///
    /// The event payload is ignored: the current marker is read from the store, so a
    /// queued event that is out of date cannot cause a wrong assignment.
    pub(crate) async fn assign_topic_to_broker(&mut self, event: WatchEvent) {
        if let WatchEvent::Put { key, .. } = event {
            if let Ok(key_str) = std::str::from_utf8(&key) {
                if let Err(e) = self.try_assign_marker(key_str).await {
                    error!(key = %key_str, error = %e, "topic assignment failed");
                }
            }
        }
    }

    /// Assign the topic of one `/cluster/unassigned/{topic}` marker, if it has no owner
    /// and the marker allows it.
    ///
    /// Claim, then assign: the marker is first swapped (compare-and-swap) to
    /// `{"reason": "assigning", "to_broker": ...}`, ownership is checked again, and only
    /// then is `/cluster/brokers/{id}/{topic}` written and the marker removed. A deposed
    /// leader, a stale event or a broker reclaiming its topic can then never give the
    /// topic two owners: only one claim wins, and finishing a claim always writes the
    /// same target. A leader paused between the final check and its write is the one
    /// window left; closing it needs an assign-if-unowned command in Raft.
    pub(crate) async fn try_assign_marker(&mut self, key: &str) -> Result<AssignOutcome> {
        let topic_name = key
            .strip_prefix(BASE_UNASSIGNED_PATH)
            .ok_or_else(|| anyhow!("not an unassigned marker key: {}", key))?
            .to_string();
        let current = match self.meta_store.get(key, MetaOptions::None).await? {
            Some(v) => v,
            None => return Ok(AssignOutcome::NoMarker),
        };
        if self.topic_owner(&topic_name).await.is_some() {
            return Ok(AssignOutcome::HasOwner);
        }

        let reason = crate::resources::cluster::marker_reason(&current).map(str::to_string);
        // `done` is the short-lived value the reconciler writes just before deleting a
        // leftover marker. It never means "assign": the topic may not even exist.
        if reason.as_deref() == Some("done") {
            return Ok(AssignOutcome::NoMarker);
        }
        let from = crate::resources::cluster::marker_from_broker(&current);
        let to = current.get("to_broker").and_then(|v| v.as_u64());
        let ready = current
            .get("ready")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let registered = self.registered_brokers().await;
        let mut active = Vec::new();
        for b in &registered {
            if self.is_broker_active(*b).await {
                active.push(*b);
            }
        }

        let target = match reason.as_deref() {
            // Finish a claim with the same target, or re-claim if that broker is gone.
            Some("assigning") => match to {
                Some(t) if active.contains(&t) => Some(t),
                _ => self.pick_broker(&active, None, from).await,
            },
            // An unload or rebalance still sealing on its source broker: wait. If the
            // source is no longer registered, the move was interrupted.
            Some("unload") | Some("rebalance") if !ready => {
                if from.map_or(false, |f| registered.contains(&f)) {
                    return Ok(AssignOutcome::Waiting);
                }
                self.pick_broker(&active, from, None).await
            }
            Some("rebalance") => match to {
                Some(t) if active.contains(&t) => Some(t),
                _ => self.pick_broker(&active, from, None).await,
            },
            // The source broker restarted during its unload (3a): give it back.
            Some("reclaim") => self.pick_broker(&active, None, from).await,
            // `unload` ready, `drain_redirect`, `null` (new topic, failover): any active
            // broker but the source, or the source if it is the only one.
            _ => self.pick_broker(&active, from, None).await,
        };
        let target = match target {
            Some(t) => t,
            None => {
                warn!(topic = %topic_name, "no active broker to assign the topic to");
                return Ok(AssignOutcome::NoBroker);
            }
        };

        // Claim.
        let id = current
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(crate::resources::cluster::new_marker_id);
        let claim = serde_json::json!({
            "reason": "assigning",
            "to_broker": target,
            "from_broker": from,
            "id": id,
        });
        if current != claim
            && !self
                .meta_store
                .compare_and_swap(key, Some(current.clone()), claim.clone())
                .await?
        {
            return Ok(AssignOutcome::ClaimLost);
        }

        // Check again, then assign.
        if self.topic_owner(&topic_name).await.is_some() {
            return Ok(AssignOutcome::HasOwner);
        }
        if self.meta_store.get(key, MetaOptions::None).await? != Some(claim) {
            return Ok(AssignOutcome::ClaimLost);
        }
        let path = join_path(&[BASE_BROKER_PATH, &target.to_string(), &topic_name]);
        self.meta_store
            .put(&path, serde_json::Value::Null, MetaOptions::None)
            .await?;
        info!(
            topic = %topic_name,
            broker_id = %target,
            "the topic was successfully assigned to broker"
        );
        counter!(
            BROKER_ASSIGNMENTS_TOTAL.name,
            "broker_id" => target.to_string(),
            "action" => "assign"
        )
        .increment(1);
        if let Err(err) = self.meta_store.delete(key).await {
            warn!(key = %key, error = %err, "failed to delete unassigned entry after assignment");
        }

        self.record_assignment(&topic_name, target).await;
        Ok(AssignOutcome::Assigned(target))
    }

    /// Choose a broker among `active`: `prefer` if it is active, otherwise any active
    /// broker but `exclude` (the least loaded first), otherwise `exclude` itself when it
    /// is the only active broker.
    async fn pick_broker(
        &mut self,
        active: &[u64],
        exclude: Option<u64>,
        prefer: Option<u64>,
    ) -> Option<u64> {
        if let Some(p) = prefer {
            if active.contains(&p) {
                return Some(p);
            }
        }
        let candidates: Vec<u64> = active
            .iter()
            .copied()
            .filter(|b| Some(*b) != exclude)
            .collect();
        if candidates.is_empty() {
            return exclude.filter(|e| active.contains(e));
        }
        // Rankings may be empty or stale (for example right after a leader change), so
        // they only order the candidates.
        // `get_next_broker` falls back to this broker when rankings are empty, which
        // would send every assignment to the leader: only use it with rankings.
        if !self.rankings.lock().await.is_empty() {
            let next = self.get_next_broker().await;
            if candidates.contains(&next) {
                return Some(next);
            }
        }
        {
            let rankings = self.rankings.lock().await;
            for (b, _) in rankings.iter() {
                if candidates.contains(b) {
                    return Some(*b);
                }
            }
        }
        let mut best: Option<(u64, usize)> = None;
        for b in candidates {
            let n = self
                .meta_store
                .get_childrens(&join_path(&[BASE_BROKER_PATH, &b.to_string()]))
                .await
                .map(|c| c.len())
                .unwrap_or(0);
            if best.map_or(true, |(_, bn)| n < bn) {
                best = Some((b, n));
            }
        }
        best.map(|(b, _)| b)
    }

    /// Broker ids with a registration under `/cluster/register`.
    pub(crate) async fn registered_brokers(&self) -> Vec<u64> {
        self.meta_store
            .get_childrens(BASE_REGISTER_PATH)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|p| p.rsplit('/').next().and_then(|s| s.parse::<u64>().ok()))
            .collect()
    }

    /// The broker that owns `topic_name`, if any.
    pub(crate) async fn topic_owner(&self, topic_name: &str) -> Option<u64> {
        let normalized = if topic_name.starts_with('/') {
            topic_name.to_string()
        } else {
            format!("/{}", topic_name)
        };
        let keys = self
            .meta_store
            .get_childrens(BASE_BROKER_PATH)
            .await
            .unwrap_or_default();
        keys.iter().find_map(|path| {
            crate::resources::cluster::match_broker_for_topic_path(path, &normalized)
                .and_then(|id| id.parse::<u64>().ok())
        })
    }

    /// Update the in-memory load view after an assignment.
    async fn record_assignment(&mut self, topic_name: &str, broker_id: u64) {
        {
            let mut brokers_usage = self.brokers_usage.lock().await;
            for (other_broker_id, load_report) in brokers_usage.iter_mut() {
                if *other_broker_id != broker_id {
                    load_report.topics.retain(|t| t.topic_name != topic_name);
                }
            }
            if let Some(load_report) = brokers_usage.get_mut(&broker_id) {
                if !load_report
                    .topics
                    .iter()
                    .any(|t| t.topic_name == topic_name)
                {
                    load_report.topics.push(TopicLoad {
                        topic_name: topic_name.to_string(),
                        message_rate: 0,
                        byte_rate: 0,
                        byte_rate_mbps: 0.0,
                        producer_count: 0,
                        consumer_count: 0,
                        subscription_count: 0,
                        backlog_messages: 0,
                    });
                }
            }
        }
        self.calculate_rankings().await;
    }

    async fn process_event(&mut self, event: WatchEvent) -> Result<()> {
        match event {
            WatchEvent::Put { key, value, .. } => {
                let mut load_report: LoadReport = serde_json::from_slice(&value)
                    .map_err(|e| anyhow!("Failed to parse LoadReport: {}", e))?;

                let key_str = std::str::from_utf8(&key)
                    .map_err(|e| anyhow!("Invalid UTF-8 in key: {}", e))?;

                // Extract broker ID from key path
                if let Some(broker_id) = extract_broker_id(key_str) {
                    let mut brokers_usage = self.brokers_usage.lock().await;

                    // Remove topics that have been assigned to other brokers (deduplication)
                    // This prevents stale LoadReports from showing topics on wrong brokers
                    let mut topics_assigned_elsewhere = Vec::new();
                    for (other_broker_id, other_report) in brokers_usage.iter() {
                        if *other_broker_id != broker_id {
                            for topic in &other_report.topics {
                                topics_assigned_elsewhere.push(topic.topic_name.clone());
                            }
                        }
                    }

                    // Filter out topics that are assigned to other brokers
                    load_report
                        .topics
                        .retain(|t| !topics_assigned_elsewhere.contains(&t.topic_name));

                    brokers_usage.insert(broker_id, load_report);
                }
            }
            WatchEvent::Delete { .. } => (), // should not happen
        }
        Ok(())
    }

    /// Selects the next broker for topic assignment using load-based selection with round-robin
    ///
    /// ## Purpose:
    /// Returns the broker ID of the least loaded broker for new topic assignments.
    /// This implements the core load balancing logic for distributing topics across brokers.
    ///
    /// ## Algorithm:
    /// 1. **Access Rankings**: Locks and reads current broker rankings (sorted by load, ascending)
    /// 2. **Group Similar Loads**: Find all brokers within 10% load of the least loaded broker
    /// 3. **Round-Robin Selection**: Rotate through similarly-loaded brokers for even distribution
    /// 4. **Update State**: Atomically updates the `next_broker` field for tracking
    ///
    /// This prevents all topics from going to the same broker when multiple brokers
    /// have similar loads (e.g., all idle with scores 20-22).
    pub async fn get_next_broker(&mut self) -> u64 {
        let rankings = self.rankings.lock().await;

        if rankings.is_empty() {
            return self.broker_id; // Fallback to self if no rankings
        }

        // Get the minimum load score
        let min_load = rankings.first().map(|(_, load)| *load).unwrap_or(0);

        // Collect all active brokers within acceptable threshold of minimum load
        // For small loads (< 10), only select brokers at min_load (strict round-robin)
        // For larger loads, use 10% threshold to allow some flexibility
        let threshold = if min_load < 10 {
            min_load // Only pick brokers with exactly the minimum load
        } else {
            min_load + (min_load / 10).max(1)
        };
        let mut candidates: Vec<u64> = Vec::new();

        for (broker_id, load) in rankings.iter() {
            if *load <= threshold && self.is_broker_active(*broker_id).await {
                candidates.push(*broker_id);
            }
        }

        if candidates.is_empty() {
            // Fallback: pick first active broker from full rankings
            for (bid, _) in rankings.iter() {
                if self.is_broker_active(*bid).await {
                    *self.next_broker.lock().await = Some(*bid);
                    return *bid;
                }
            }
            return self.broker_id;
        }

        // Round-robin through candidates using the last selected broker
        let last_broker = self.next_broker.lock().await.unwrap_or(0);
        let next_idx = if let Some(pos) = candidates.iter().position(|&id| id == last_broker) {
            // Pick the next broker after the last one, wrapping around
            (pos + 1) % candidates.len()
        } else {
            // Last broker not in candidates, start from beginning
            0
        };

        let chosen_broker = candidates[next_idx];
        *self.next_broker.lock().await = Some(chosen_broker);
        chosen_broker
    }

    /// Returns true if broker state is active or missing (default active); false for draining/drained.
    async fn is_broker_active(&self, broker_id: u64) -> bool {
        let state_path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string(), "state"]);
        match self.meta_store.get(&state_path, MetaOptions::None).await {
            Ok(Some(val)) => val
                .get("mode")
                .and_then(|m| m.as_str())
                .map(|m| m == "active")
                .unwrap_or(true),
            _ => true,
        }
    }

    /// Handles broker failover by cleaning up topic assignments and creating reassignment entries
    ///
    /// ## Purpose:
    /// Called during broker failover to safely remove a failed broker's topic assignments
    /// while preserving all topic and namespace metadata. Creates unassigned entries to
    /// trigger topic reassignment to healthy brokers.
    ///
    /// ## Failover Process:
    /// 1. **Query Assignments**: Retrieves all topics assigned to the failed broker
    /// 2. **Delete Assignments**: Removes broker-specific assignment paths only
    /// 3. **Preserve Metadata**: Leaves all `/topics/**` and `/namespaces/**` data intact
    /// 4. **Create Unassigned**: Adds entries to `/cluster/unassigned/` for reassignment
    ///
    /// ## Path Operations:
    /// - **Deletes**: `/cluster/brokers/{broker_id}/{namespace}/{topic}`
    /// - **Creates**: `/cluster/unassigned/{namespace}/{topic}`
    /// - **Preserves**: `/topics/{namespace}/{topic}` and `/namespaces/{namespace}`
    pub async fn delete_topic_allocation(&mut self, broker_id: u64) -> Result<()> {
        let path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string()]);
        let childrens = self.meta_store.get_childrens(&path).await?;

        // Only delete broker assignment keys and create unassigned entries
        // DO NOT delete /topics/** or /namespaces/** metadata
        for full_assignment_path in childrens {
            // get_childrens now returns full paths (matching ETCD behavior)
            // Delete only the broker assignment: /cluster/brokers/{dead-broker}/{ns}/{topic}
            if let Err(e) = self.meta_store.delete(&full_assignment_path).await {
                error!(
                    path = %full_assignment_path,
                    error = %e,
                    "failed to delete broker assignment"
                );
            } else {
                counter!(
                    BROKER_ASSIGNMENTS_TOTAL.name,
                    "broker_id" => broker_id.to_string(),
                    "action" => "unassign"
                )
                .increment(1);
            }

            // Extract namespace and topic from the full path
            let parts: Vec<&str> = full_assignment_path.split('/').collect();
            if parts.len() >= 6 {
                // parts: ["", "cluster", "brokers", "{broker_id}", "{namespace}", "{topic...}"]
                // Create unassigned entry: /cluster/unassigned/{ns}/{topic}
                let topic_part = parts[5..].join("/");
                let unassigned_path = join_path(&[
                    BASE_UNASSIGNED_PATH,
                    &parts[4],   // namespace
                    &topic_part, // topic
                ]);

                // Create unassigned entry with empty value to signal Load Manager for reassignment.
                // Never overwrite an existing marker (a move or assignment in progress).
                if let Err(e) = self
                    .meta_store
                    .compare_and_swap(&unassigned_path, None, serde_json::Value::Null)
                    .await
                {
                    warn!(
                        path = %unassigned_path,
                        error = %e,
                        "failed to create unassigned entry"
                    );
                }
            }
        }

        Ok(())
    }

    /// Calculates cluster imbalance metrics for rebalancing decisions
    /// (Delegates to rebalancing module)
    pub async fn calculate_imbalance(&self) -> Result<ImbalanceMetrics> {
        let is_broker_active = |broker_id| self.is_broker_active(broker_id);
        rebalancing::calculate_imbalance(self.rankings.clone(), is_broker_active).await
    }

    /// True when the topic matches a rebalancing blacklist pattern.
    pub(crate) fn is_topic_blacklisted(&self, topic_name: &str, blacklist: &[String]) -> bool {
        rebalancing::is_topic_blacklisted(topic_name, blacklist)
    }

    /// Determines if cluster needs rebalancing based on configuration and metrics
    /// (Delegates to rebalancing module)
    /// Note: Manual rebalance via CLI bypasses this (doesn't check config.enabled)
    #[allow(dead_code)]
    pub fn should_rebalance(
        &self,
        metrics: &ImbalanceMetrics,
        config: &config::RebalancingConfig,
    ) -> bool {
        rebalancing::should_rebalance(metrics, config)
    }

    /// Selects one topic to move for rebalancing
    /// (Delegates to rebalancing module)
    /// Note: For manual/admin rebalancing - automated rebalancing has its own internal loop
    pub async fn select_rebalancing_candidate(
        &self,
        metrics: &ImbalanceMetrics,
        config: &config::RebalancingConfig,
    ) -> Result<Option<RebalancingMove>> {
        let is_broker_active = |broker_id| self.is_broker_active(broker_id);
        // Empty history for manual rebalancing (no cooldown needed for manual operations)
        let history = rebalancing::RebalancingHistory::new(1000);
        rebalancing::select_rebalancing_candidate(
            self.rankings.clone(),
            self.brokers_usage.clone(),
            metrics,
            config,
            is_broker_active,
            &history,
        )
        .await
    }

    /// Executes a list of rebalancing moves
    /// (Delegates to rebalancing module)
    /// Note: For manual/admin rebalancing - creates internal history for rate limiting
    pub async fn execute_rebalancing(
        &self,
        moves: Vec<RebalancingMove>,
        config: &config::RebalancingConfig,
    ) -> Result<usize> {
        // Create history for rate limiting (manual rebalancing doesn't need persistent history)
        let mut history = rebalancing::RebalancingHistory::new(1000);
        rebalancing::execute_rebalancing(&self.meta_store, moves, config, &mut history).await
    }

    /// Starts the automated rebalancing background loop
    /// (Delegates to rebalancing module)
    pub fn start_rebalancing_loop(
        self,
        config: config::RebalancingConfig,
        leader_election: super::leader_election::LeaderElection,
    ) -> JoinHandle<()> {
        let rankings = self.rankings.clone();
        let brokers_usage = self.brokers_usage.clone();
        let meta_store = self.meta_store.clone();
        let meta_store_for_closure = meta_store.clone();

        // Create a boxed closure for is_broker_active
        let is_broker_active = move |broker_id: u64| -> std::pin::Pin<
            Box<dyn std::future::Future<Output = bool> + Send>,
        > {
            let meta_store = meta_store_for_closure.clone();
            Box::pin(async move {
                let state_path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string(), "state"]);
                match meta_store.get(&state_path, MetaOptions::None).await {
                    Ok(Some(val)) => val
                        .get("mode")
                        .and_then(|m| m.as_str())
                        .map(|m| m == "active")
                        .unwrap_or(true),
                    _ => true,
                }
            })
        };

        let live_rebalancing = self.rebalancing_config.clone();

        rebalancing::start_rebalancing_loop(
            rankings,
            brokers_usage,
            meta_store,
            live_rebalancing,
            config,
            leader_election,
            is_broker_active,
            {
                let lm = self.clone();
                Arc::new(move || lm.has_shared_storage())
            },
        )
    }

    /// Calculates broker rankings using the configured assignment strategy
    ///
    /// ## Purpose:
    /// Computes broker load rankings based on the assignment strategy:
    /// - Fair: Simple topic count only (predictable, testing-friendly)
    /// - Balanced: Multi-factor scoring with weighted topic load + CPU + Memory
    /// - WeightedLoad: Adaptive algorithm that detects and prioritizes bottlenecks
    pub async fn calculate_rankings(&self) {
        let strategy = self
            .assignment_strategy
            .read()
            .expect("assignment strategy lock")
            .clone();
        let broker_loads = match strategy {
            config::AssignmentStrategy::Fair => {
                // Simple topic count for fair round-robin distribution
                rankings::rankings_simple(self.brokers_usage.clone()).await
            }
            config::AssignmentStrategy::Balanced => {
                // Balanced multi-factor: weighted topics + CPU + memory
                rankings::rankings_composite(self.brokers_usage.clone()).await
            }
            config::AssignmentStrategy::WeightedLoad => {
                // Smart adaptive: detects bottlenecks and prioritizes them
                rankings::rankings_weighted_load(self.brokers_usage.clone()).await
            }
        };
        *self.rankings.lock().await = broker_loads;
    }

    /// Gets current broker rankings (for admin CLI)
    ///
    /// Returns a copy of the current broker load rankings as (broker_id, load) pairs.
    pub async fn get_rankings(&self) -> Vec<(u64, usize)> {
        self.rankings.lock().await.clone()
    }

    /// Gets current broker usage reports (for admin CLI)
    ///
    /// Returns a copy of the broker usage HashMap containing LoadReport for each broker.
    pub async fn get_brokers_usage(&self) -> HashMap<u64, LoadReport> {
        self.brokers_usage.lock().await.clone()
    }

    /// Gets rebalancing configuration (for admin CLI)
    ///
    /// Returns the current rebalancing config if available from service configuration.
    pub async fn get_rebalancing_config(&self) -> Option<config::RebalancingConfig> {
        self.rebalancing_config
            .read()
            .expect("rebalancing config lock")
            .clone()
    }

    /// Gets assignment strategy (for admin CLI)
    pub fn get_assignment_strategy(&self) -> config::AssignmentStrategy {
        self.assignment_strategy
            .read()
            .expect("assignment strategy lock")
            .clone()
    }
}

/// Extracts broker ID from a metadata store key path
fn extract_broker_id(key: &str) -> Option<u64> {
    key.strip_prefix(format!("{}/", BASE_BROKER_LOAD_PATH).as_str())?
        .parse()
        .ok()
}

#[allow(dead_code)]
fn parse_load_report(value: &[u8]) -> Option<LoadReport> {
    let value_str = std::str::from_utf8(value).ok()?;
    serde_json::from_str(value_str).ok()
}

// Tests for LoadManager are in load_manager_test.rs
#[cfg(test)]
#[path = "load_manager_test.rs"]
mod tests;
