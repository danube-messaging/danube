//! Recovery of topic moves and deletions that were interrupted (danube-messaging/danube#256).
//!
//! Two parts:
//!
//! - [`reclaim_interrupted_moves`] runs on every cluster broker at startup, before it
//!   loads its topics. An unload cannot survive a restart of the process running it, so
//!   this broker's own pending unload or rebalance markers were interrupted: they are
//!   swapped to `reclaim` (compare-and-swap only, never deleted, because this broker reads
//!   its own replica, which can be behind). Deletions addressed to this broker are
//!   finished.
//! - [`Reconciler`] runs on the leader. Once on gaining leadership (after a linearizable
//!   read) and then every [`SCAN_INTERVAL`], it completes unassigned markers nobody acted
//!   on, applies the failover delay, removes the load reports of dead brokers, gives topics with neither owner nor marker a marker,
//!   and cleans up deletions whose broker never came back. It never waits inside the
//!   load manager event loop: a "second look" is the next scan.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_persistent_storage::StorageFactory;
use danube_raft::leadership::LeadershipHandle;
use serde_json::Value;
use tracing::{debug, info, warn};

use crate::metadata_storage::MetadataStorage;
use crate::resources::cluster::{marker_from_broker, marker_is_pending_move, new_marker_id};
use crate::resources::{
    Resources, BASE_BROKER_LOAD_PATH, BASE_BROKER_PATH, BASE_DELETING_PATH, BASE_UNASSIGNED_PATH,
};
use crate::topic_control::TopicManager;
use crate::utils::join_path;

use super::load_manager::{broker_id_under, config::REGISTRATION_TTL_SECONDS, LoadManager};

/// Leader scan interval. Matches the registration renewal and leader check rhythm.
pub(crate) const SCAN_INTERVAL: Duration = Duration::from_secs(10);
/// How often the reconciler checks whether this broker is the leader.
const LEADER_CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// How long a deletion may wait for its broker before the leader cleans up shared storage.
pub(crate) const DELETE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(600);

/// Startup step of every cluster broker (fix 3a). Call after the broker state is set and
/// before `reconcile_topic_assignments` and the broker watcher.
pub(crate) async fn reclaim_interrupted_moves(
    broker_id: u64,
    meta_store: &MetadataStorage,
    resources: &Resources,
    topic_manager: &TopicManager,
) {
    // 1. Own interrupted unloads and rebalances: hand them back to the leader as `reclaim`.
    let keys = meta_store
        .get_childrens(BASE_UNASSIGNED_PATH)
        .await
        .unwrap_or_default();
    for key in keys {
        let marker = match meta_store.get(&key, MetaOptions::None).await {
            Ok(Some(m)) => m,
            _ => continue,
        };
        if !marker_is_pending_move(&marker) || marker_from_broker(&marker) != Some(broker_id) {
            continue;
        }
        let id = marker
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(new_marker_id);
        let reclaim = serde_json::json!({
            "reason": "reclaim",
            "from_broker": broker_id,
            "id": id,
        });
        match meta_store
            .compare_and_swap(&key, Some(marker), reclaim)
            .await
        {
            Ok(true) => info!(key = %key, broker_id, "interrupted move marked for reclaim"),
            Ok(false) => debug!(key = %key, "marker changed, left to the leader"),
            Err(e) => warn!(key = %key, error = %e, "reclaim of interrupted move failed"),
        }
    }

    // 2. Deletions addressed to this broker that it did not finish before stopping.
    let keys = meta_store
        .get_childrens(BASE_DELETING_PATH)
        .await
        .unwrap_or_default();
    for key in keys {
        let marker = match meta_store.get(&key, MetaOptions::None).await {
            Ok(Some(m)) => m,
            _ => continue,
        };
        if marker.get("owner").and_then(|o| o.as_u64()) != Some(broker_id) {
            continue;
        }
        let topic = match key.strip_prefix(BASE_DELETING_PATH) {
            Some(t) => t.to_string(),
            None => continue,
        };
        // This broker reads its own replica, which can be behind after a long stop. The
        // leader may have finished this deletion already, and the topic may have been
        // recreated since: deleting its shared segments now would destroy the new topic.
        // Confirm through Raft that the marker is still current before deleting anything.
        if !marker_still_current(meta_store, &key, &marker).await {
            info!(topic = %topic, "deletion already finished elsewhere, nothing to delete");
            continue;
        }
        match topic_manager.delete_storage_only(&topic).await {
            Ok(()) => {
                let _ = resources.cluster.clear_deleting_marker(&topic).await;
                info!(topic = %topic, broker_id, "finished an interrupted topic deletion");
            }
            Err(e) => warn!(topic = %topic, error = %e, "finishing topic deletion failed"),
        }
    }
}

/// True if `key` still holds exactly `marker`, decided on the leader's current state.
///
/// A compare-and-swap with the same value as expected and new value changes nothing, but
/// it goes through Raft, so it cannot be fooled by a local replica that is behind.
pub(crate) async fn marker_still_current(
    meta_store: &MetadataStorage,
    key: &str,
    marker: &Value,
) -> bool {
    meta_store
        .compare_and_swap(key, Some(marker.clone()), marker.clone())
        .await
        .unwrap_or(false)
}

/// Leader-side reconciliation of unassigned markers, failovers and deletions (fix 3b).
pub(crate) struct Reconciler {
    broker_id: u64,
    meta_store: MetadataStorage,
    resources: Resources,
    load_manager: LoadManager,
    leadership: LeadershipHandle,
    storage_factory: StorageFactory,
    /// Marker values seen on the previous scan while their topic had an owner (rule 2)
    /// or did not exist in its namespace (rule 1).
    seen_markers: HashMap<String, Value>,
    /// Topics seen with neither owner nor marker on the previous scan (rule 7).
    seen_orphans: HashSet<String>,
    /// Brokers holding assignments while not registered, and since when.
    missing_since: HashMap<u64, Instant>,
    /// Delete markers whose broker is not registered, and since when.
    deleting_since: HashMap<String, Instant>,
}

impl Reconciler {
    pub(crate) fn new(
        broker_id: u64,
        meta_store: MetadataStorage,
        resources: Resources,
        load_manager: LoadManager,
        leadership: LeadershipHandle,
        storage_factory: StorageFactory,
    ) -> Self {
        Self {
            broker_id,
            meta_store,
            resources,
            load_manager,
            leadership,
            storage_factory,
            seen_markers: HashMap::new(),
            seen_orphans: HashSet::new(),
            missing_since: HashMap::new(),
            deleting_since: HashMap::new(),
        }
    }

    /// Run forever: scan once on gaining leadership, then every `SCAN_INTERVAL`.
    pub(crate) async fn run(mut self) {
        let mut was_leader = false;
        let mut last_scan = Instant::now();
        let mut ticker = tokio::time::interval(LEADER_CHECK_INTERVAL);
        loop {
            ticker.tick().await;
            if !self.leadership.is_leader() {
                if was_leader {
                    self.forget();
                }
                was_leader = false;
                continue;
            }
            if !was_leader {
                // A new leader must see every committed write before deciding anything.
                if !self.leadership.ensure_linearizable().await {
                    continue;
                }
                info!(
                    broker_id = self.broker_id,
                    "leader: reconciling topic assignments"
                );
                was_leader = true;
                self.scan().await;
                last_scan = Instant::now();
            } else if last_scan.elapsed() >= SCAN_INTERVAL {
                self.scan().await;
                last_scan = Instant::now();
            }
        }
    }

    fn forget(&mut self) {
        self.seen_markers.clear();
        self.seen_orphans.clear();
        self.missing_since.clear();
        self.deleting_since.clear();
    }

    /// One reconciliation pass. Public in the crate for tests.
    pub(crate) async fn scan(&mut self) {
        // Without the registrations every broker would look dead: do nothing this time.
        let registered: HashSet<u64> = match self.load_manager.registered_brokers().await {
            Ok(brokers) => brokers.into_iter().collect(),
            Err(e) => {
                warn!(error = %e, "cannot read the registered brokers, scan skipped");
                return;
            }
        };
        remove_old_load_reports(&self.meta_store, &registered).await;
        self.failovers(&registered).await;
        self.markers(&registered).await;
        self.orphans().await;
        self.deletions(&registered).await;
    }

    /// Rule 6 with the failover delay: move the topics of a broker that has been
    /// unregistered for longer than the delay. Never this broker's own topics.
    async fn failovers(&mut self, registered: &HashSet<u64>) {
        let assigned: HashSet<u64> = self
            .meta_store
            .get_childrens(BASE_BROKER_PATH)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|p| {
                let parts: Vec<&str> = p.split('/').collect();
                (parts.len() >= 6)
                    .then(|| parts[3].parse::<u64>().ok())
                    .flatten()
            })
            .collect();
        self.missing_since
            .retain(|b, _| assigned.contains(b) && !registered.contains(b));
        let wait = Duration::from_secs(
            self.load_manager
                .failover_delay_seconds()
                .saturating_sub(REGISTRATION_TTL_SECONDS),
        );
        for b in assigned {
            if b == self.broker_id || registered.contains(&b) {
                continue;
            }
            let since = *self.missing_since.entry(b).or_insert_with(Instant::now);
            if since.elapsed() < wait {
                continue;
            }
            info!(
                broker_id = b,
                "broker gone past the failover delay, moving its topics"
            );
            if let Err(e) = self.load_manager.delete_topic_allocation(b).await {
                warn!(broker_id = b, error = %e, "failover failed");
            }
            self.missing_since.remove(&b);
        }
    }

    /// Rules 1 to 5 for every `/cluster/unassigned` marker.
    async fn markers(&mut self, registered: &HashSet<u64>) {
        let keys = self
            .meta_store
            .get_childrens(BASE_UNASSIGNED_PATH)
            .await
            .unwrap_or_default();
        let present: HashSet<String> = keys.iter().cloned().collect();
        self.seen_markers.retain(|k, _| present.contains(k));

        for key in keys {
            let marker = match self.meta_store.get(&key, MetaOptions::None).await {
                Ok(Some(m)) => m,
                _ => continue,
            };
            let topic = match key.strip_prefix(BASE_UNASSIGNED_PATH) {
                Some(t) => t.to_string(),
                None => continue,
            };

            // A `done` marker left by an interrupted cleanup (crash between the swap and
            // the delete): finish the cleanup.
            if crate::resources::cluster::marker_reason(&marker) == Some("done") {
                if self.delete_marker_if_unchanged(&key, &marker).await {
                    debug!(key = %key, "removed leftover done marker");
                }
                continue;
            }

            // Rule 1: the topic does not exist (deleted, or creation never finished).
            // `post_new_topic` writes the marker before the metadata, so only act when
            // the same marker is still there on the next scan.
            let exists = self
                .resources
                .namespace
                .check_if_topic_exist(namespace_of(&topic), &topic)
                .await;
            let owner = self.load_manager.topic_owner(&topic).await;
            let owner_registered = owner.map_or(false, |o| registered.contains(&o));

            if !exists || owner_registered {
                // Rule 2: a registered owner already serves the topic. The marker is
                // leftover (interrupted unload, crash between assignment and marker
                // delete), unless an unload is between its two writes: second look.
                if self.seen_markers.get(&key) == Some(&marker) {
                    if self.delete_marker_if_unchanged(&key, &marker).await {
                        info!(key = %key, exists, "removed leftover marker");
                    }
                    self.seen_markers.remove(&key);
                } else {
                    self.seen_markers.insert(key.clone(), marker);
                }
                continue;
            }
            self.seen_markers.remove(&key);

            if owner.is_some() {
                // Owner not registered: `failovers` moves it once the delay has passed.
                continue;
            }
            // Rules 3 to 5: no owner.
            match self.load_manager.try_assign_marker(&key).await {
                Ok(outcome) => debug!(key = %key, ?outcome, "reconciled marker"),
                Err(e) => warn!(key = %key, error = %e, "reconciling marker failed"),
            }
        }
    }

    /// Delete a marker only if it still has the value seen. Swapping to a short-lived
    /// `done` value first means a marker written meanwhile (another unload) is never lost.
    async fn delete_marker_if_unchanged(&self, key: &str, seen: &Value) -> bool {
        let done = serde_json::json!({ "reason": "done", "id": new_marker_id() });
        match self
            .meta_store
            .compare_and_swap(key, Some(seen.clone()), done.clone())
            .await
        {
            Ok(true) => {
                let _ = self.meta_store.delete(key).await;
                true
            }
            _ => false,
        }
    }

    /// Rule 7: a topic in its namespace with neither owner nor marker, seen on two scans
    /// in a row and not being deleted, gets a marker so the rules above apply.
    async fn orphans(&mut self) {
        // Owned topics, read once per scan instead of one full scan per topic.
        let owned: HashSet<String> = self
            .meta_store
            .get_childrens(BASE_BROKER_PATH)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|p| {
                let parts: Vec<&str> = p.split('/').collect();
                (parts.len() >= 6).then(|| format!("/{}/{}", parts[4], parts[5..].join("/")))
            })
            .collect();
        let mut orphans_now = HashSet::new();
        for ns in self.resources.cluster.get_namespaces().await {
            for topic in self.resources.namespace.get_topics_for_namespace(&ns).await {
                let topic = if topic.starts_with('/') {
                    topic
                } else {
                    format!("/{}", topic)
                };
                if owned.contains(&topic) {
                    continue;
                }
                if self
                    .resources
                    .cluster
                    .get_unassigned_marker(&topic)
                    .await
                    .is_some()
                    || self
                        .resources
                        .cluster
                        .get_deleting_marker(&topic)
                        .await
                        .is_some()
                {
                    continue;
                }
                if self.seen_orphans.contains(&topic) {
                    let key = join_path(&[BASE_UNASSIGNED_PATH, &topic]);
                    match self
                        .meta_store
                        .compare_and_swap(&key, None, Value::Null)
                        .await
                    {
                        Ok(true) => {
                            info!(topic = %topic, "topic had no owner, queued for assignment")
                        }
                        _ => debug!(topic = %topic, "orphan marker not written"),
                    }
                } else {
                    orphans_now.insert(topic);
                }
            }
        }
        self.seen_orphans = orphans_now;
    }

    /// Delete markers whose broker never came back: after `DELETE_CLEANUP_TIMEOUT`,
    /// remove the shared segments and the marker. Local files can only be removed by
    /// their broker, at its next startup.
    async fn deletions(&mut self, registered: &HashSet<u64>) {
        let keys = self
            .meta_store
            .get_childrens(BASE_DELETING_PATH)
            .await
            .unwrap_or_default();
        let present: HashSet<String> = keys.iter().cloned().collect();
        self.deleting_since.retain(|k, _| present.contains(k));
        for key in keys {
            let owner = match self.meta_store.get(&key, MetaOptions::None).await {
                Ok(Some(m)) => m.get("owner").and_then(|o| o.as_u64()),
                _ => continue,
            };
            let owner_registered = owner.map_or(false, |o| registered.contains(&o));
            if owner_registered {
                self.deleting_since.remove(&key);
                continue;
            }
            let since = *self
                .deleting_since
                .entry(key.clone())
                .or_insert_with(Instant::now);
            if !deletion_cleanup_due(owner, owner_registered, since.elapsed()) {
                continue;
            }
            let topic = match key.strip_prefix(BASE_DELETING_PATH) {
                Some(t) => t.to_string(),
                None => continue,
            };
            // Never clean up a topic that is in use again: it has an owner or exists in
            // its namespace (recreation is refused while the marker exists, so this only
            // guards against inconsistent metadata).
            if self.load_manager.topic_owner(&topic).await.is_some()
                || self
                    .resources
                    .namespace
                    .check_if_topic_exist(namespace_of(&topic), &topic)
                    .await
            {
                warn!(topic = %topic, "delete marker for a topic that is in use, leaving it");
                continue;
            }
            if self.storage_factory.has_shared_storage() {
                if let Err(e) = self.storage_factory.delete_storage_metadata(&topic).await {
                    warn!(topic = %topic, error = %e, "cleaning up shared storage of a deleted topic failed");
                    continue;
                }
            }
            let _ = self.meta_store.delete(&key).await;
            self.deleting_since.remove(&key);
            info!(topic = %topic, ?owner, "finished a deletion whose broker did not come back");
        }
    }
}

/// Remove the load reports of brokers that are gone. A broker that comes back posts a new
/// one.
async fn remove_old_load_reports(meta_store: &MetadataStorage, registered: &HashSet<u64>) {
    let keys = meta_store
        .get_childrens(BASE_BROKER_LOAD_PATH)
        .await
        .unwrap_or_default();
    for key in keys {
        let gone = broker_id_under(BASE_BROKER_LOAD_PATH, &key)
            .map_or(false, |id| !registered.contains(&id));
        if !gone {
            continue;
        }
        match meta_store.delete(&key).await {
            Ok(()) => info!(key = %key, "removed the load report of a broker that is gone"),
            Err(e) => warn!(key = %key, error = %e, "removing an old load report failed"),
        }
    }
}

/// Whether the leader should finish a deletion itself now.
///
/// - No owner (the topic had no broker when it was deleted): nobody to wait for.
/// - Owner registered: the owner deletes it, the leader never does.
/// - Owner gone: wait `DELETE_CLEANUP_TIMEOUT` for it to come back first.
pub(crate) fn deletion_cleanup_due(
    owner: Option<u64>,
    owner_registered: bool,
    waited: Duration,
) -> bool {
    match owner {
        None => true,
        Some(_) if owner_registered => false,
        Some(_) => waited >= DELETE_CLEANUP_TIMEOUT,
    }
}

fn namespace_of(topic: &str) -> &str {
    topic
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or("")
}

#[cfg(test)]
mod tests {
    use super::*;
    use danube_core::metadata::MemoryStore;

    /// A broker that stopped for a long time still sees an old delete marker in its own
    /// replica. If the deletion has finished and the topic name was reused since, the
    /// marker is gone or different: nothing may be deleted.
    #[tokio::test]
    async fn stale_delete_marker_is_not_current() {
        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        let key = format!("{}/default/t", BASE_DELETING_PATH);
        let old = serde_json::json!({"owner": 7, "id": "old"});

        // Marker removed by the leader after the cleanup timeout.
        assert!(!marker_still_current(&store, &key, &old).await);

        // Topic deleted again later: a different marker with the same key.
        store
            .put(
                &key,
                serde_json::json!({"owner": 9, "id": "new"}),
                MetaOptions::None,
            )
            .await
            .unwrap();
        assert!(!marker_still_current(&store, &key, &old).await);

        // The marker read is still the current one: go ahead, and it is unchanged.
        store
            .put(&key, old.clone(), MetaOptions::None)
            .await
            .unwrap();
        assert!(marker_still_current(&store, &key, &old).await);
        assert_eq!(store.get(&key, MetaOptions::None).await.unwrap(), Some(old));
    }

    #[tokio::test]
    async fn only_reports_of_missing_brokers_are_removed() {
        let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
        for id in [1, 2] {
            let key = format!("{BASE_BROKER_LOAD_PATH}/{id}");
            store
                .put(&key, Value::Null, MetaOptions::None)
                .await
                .unwrap();
        }
        remove_old_load_reports(&store, &HashSet::from([1])).await;
        let left = store.get_childrens(BASE_BROKER_LOAD_PATH).await.unwrap();
        assert_eq!(left, vec!["/cluster/load/1".to_string()]);
    }

    /// Deleting a topic that had no owner (stranded) must not block recreating it for the
    /// full timeout; an owner that is alive does the deletion itself; a gone owner gets
    /// the timeout to come back.
    #[test]
    fn deletion_cleanup_timing() {
        let zero = Duration::ZERO;
        assert!(deletion_cleanup_due(None, false, zero));
        assert!(!deletion_cleanup_due(
            Some(7),
            true,
            DELETE_CLEANUP_TIMEOUT * 2
        ));
        assert!(!deletion_cleanup_due(Some(7), false, zero));
        assert!(deletion_cleanup_due(Some(7), false, DELETE_CLEANUP_TIMEOUT));
    }
}
