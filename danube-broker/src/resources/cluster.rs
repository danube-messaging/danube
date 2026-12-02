use crate::metadata_storage::MetadataStorage;
use anyhow::Result;
use danube_core::admin_proto::BrokerInfo;
use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_raft::leadership::LeadershipHandle;
use serde_json::Value;

use crate::{
    resources::{BASE_BROKER_PATH, BASE_CLUSTER_PATH, BASE_NAMESPACES_PATH},
    utils::join_path,
};

use super::{BASE_DELETING_PATH, BASE_REGISTER_PATH, BASE_UNASSIGNED_PATH};

/// A new unique id for a topic move or delete marker.
///
/// Two markers for the same topic (for example two unloads by the same broker) must be
/// told apart, so compare-and-swap and "is it still the same marker" checks are exact.
pub(crate) fn new_marker_id() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// Reason of an `/cluster/unassigned` marker, if any.
pub(crate) fn marker_reason(marker: &Value) -> Option<&str> {
    marker.get("reason").and_then(|r| r.as_str())
}

/// `from_broker` of a marker, if any.
pub(crate) fn marker_from_broker(marker: &Value) -> Option<u64> {
    marker.get("from_broker").and_then(|v| v.as_u64())
}

/// True when the marker is an unload or rebalance that has not finished sealing yet.
/// Markers written by 0.17.1 rebalances have no `ready` field: treated as not ready.
pub(crate) fn marker_is_pending_move(marker: &Value) -> bool {
    matches!(marker_reason(marker), Some("unload") | Some("rebalance"))
        && !marker
            .get("ready")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
}

#[derive(Debug, Clone)]
pub(crate) struct ClusterResources {
    store: MetadataStorage,
    leadership: Option<LeadershipHandle>,
}

impl ClusterResources {
    pub(crate) fn new(store: MetadataStorage, leadership: Option<LeadershipHandle>) -> Self {
        ClusterResources { store, leadership }
    }

    pub(crate) async fn create(&self, path: &str, data: Value) -> Result<()> {
        self.store.put(path, data, MetaOptions::None).await?;
        Ok(())
    }

    pub(crate) async fn delete(&self, path: &str) -> Result<()> {
        self.store.delete(path).await?;
        Ok(())
    }

    pub(crate) async fn create_cluster(&self, path: &str) -> Result<()> {
        let path = join_path(&[BASE_CLUSTER_PATH, path]);
        self.create(&path, serde_json::Value::Null).await?;
        Ok(())
    }

    pub(crate) async fn new_unassigned_topic(&self, topic_name: &str) -> Result<()> {
        let path = join_path(&[BASE_UNASSIGNED_PATH, topic_name]);
        self.create(&path, serde_json::Value::Null).await?;
        Ok(())
    }

    /// Mark a topic for unload by creating an unassigned entry with an unload marker.
    /// Value format: {"reason":"unload", "from_broker": <broker_id>, "ready": false, "id": ...}
    ///
    /// Fails if the topic already has a marker (it is being moved or assigned).
    pub(crate) async fn mark_topic_for_unload(
        &self,
        topic_name: &str,
        from_broker_id: u64,
    ) -> Result<()> {
        let marker = serde_json::json!({
            "reason": "unload",
            "from_broker": from_broker_id,
            "ready": false,
            "id": new_marker_id(),
        });
        let path = join_path(&[BASE_UNASSIGNED_PATH, topic_name]);
        if self.store.compare_and_swap(&path, None, marker).await? {
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "topic {} is already being moved or assigned",
                topic_name
            ))
        }
    }

    /// The current `/cluster/unassigned` marker of a topic, if any.
    pub(crate) async fn get_unassigned_marker(&self, topic_name: &str) -> Option<Value> {
        let path = join_path(&[BASE_UNASSIGNED_PATH, topic_name]);
        self.store
            .get(&path, MetaOptions::None)
            .await
            .ok()
            .flatten()
    }

    /// Flip this broker's pending unload or rebalance marker to `ready: true`, keeping its
    /// reason, target and id. Uses compare-and-swap against the exact marker read.
    ///
    /// Returns `Ok(false)` when the marker is no longer this broker's pending move (for
    /// example the broker was paused and the leader already reassigned the topic). The
    /// caller must then not hand the topic over.
    pub(crate) async fn mark_topic_unload_ready(
        &self,
        topic_name: &str,
        from_broker_id: u64,
    ) -> Result<bool> {
        let path = join_path(&[BASE_UNASSIGNED_PATH, topic_name]);
        let current = match self.store.get(&path, MetaOptions::None).await? {
            Some(v) => v,
            None => return Ok(false),
        };
        if !marker_is_pending_move(&current) || marker_from_broker(&current) != Some(from_broker_id)
        {
            return Ok(false);
        }
        let mut ready = current.clone();
        if let Some(obj) = ready.as_object_mut() {
            obj.insert("ready".to_string(), Value::Bool(true));
        }
        Ok(self
            .store
            .compare_and_swap(&path, Some(current), ready)
            .await?)
    }

    /// Record an explicit deletion of a topic, addressed to its owning broker.
    ///
    /// Written before the assignment is removed. Only the broker named in `owner` may
    /// delete stored data for the topic; `owner: null` means the topic had no owner and
    /// the leader cleans shared storage up later.
    pub(crate) async fn mark_topic_deleting(
        &self,
        topic_name: &str,
        owner: Option<u64>,
    ) -> Result<()> {
        let path = join_path(&[BASE_DELETING_PATH, topic_name]);
        let marker = serde_json::json!({
            "owner": owner,
            "id": new_marker_id(),
            "since_ms": chrono_now_ms(),
        });
        self.create(&path, marker).await
    }

    /// The delete marker of a topic, if a deletion is in progress.
    pub(crate) async fn get_deleting_marker(&self, topic_name: &str) -> Option<Value> {
        let path = join_path(&[BASE_DELETING_PATH, topic_name]);
        self.store
            .get(&path, MetaOptions::None)
            .await
            .ok()
            .flatten()
    }

    /// Remove the delete marker once the deletion has finished.
    pub(crate) async fn clear_deleting_marker(&self, topic_name: &str) -> Result<()> {
        let path = join_path(&[BASE_DELETING_PATH, topic_name]);
        self.delete(&path).await
    }

    pub(crate) async fn schedule_topic_deletion(
        &self,
        broker_id: &str,
        topic_name: &str,
    ) -> Result<()> {
        let path = join_path(&[BASE_BROKER_PATH, broker_id, topic_name]);
        self.delete(&path).await?;
        Ok(())
    }

    // search all the paths for the topic name and return broker_id
    // search for /{namespace}/{topic} as part of the  /cluster/brokers/*
    // example /cluster/brokers/{broker_id}/{namespace}/{topic})
    pub(crate) async fn get_broker_for_topic(&self, topic_name: &str) -> Option<String> {
        let normalized = if topic_name.starts_with('/') {
            topic_name.to_string()
        } else {
            format!("/{}", topic_name)
        };
        let keys = self
            .store
            .get_childrens(BASE_BROKER_PATH)
            .await
            .unwrap_or_default();
        for path in keys {
            if let Some(broker_id) = match_broker_for_topic_path(&path, &normalized) {
                return Some(broker_id.to_string());
            }
        }
        None
    }

    // get the broker_id for all registered brokers
    pub(crate) async fn get_brokers(&self) -> Vec<String> {
        let paths = self
            .store
            .get_childrens(BASE_REGISTER_PATH)
            .await
            .unwrap_or_default();

        let mut broker_ids = Vec::new();

        for path in paths {
            let parts: Vec<&str> = path.split('/').collect();

            if let Some(broker_id) = parts.get(3) {
                broker_ids.push(broker_id.to_string());
            }
        }

        broker_ids
    }

    /// Sets the broker state under /cluster/brokers/{broker_id}/state with a small JSON payload
    /// Example: {"mode":"draining","reason":"admin_unload"}
    pub(crate) async fn set_broker_state(
        &self,
        broker_id: &str,
        mode: &str,
        reason: Option<&str>,
    ) -> Result<()> {
        let path = join_path(&[BASE_BROKER_PATH, broker_id, "state"]);
        let value = if let Some(r) = reason {
            serde_json::json!({"mode": mode, "reason": r})
        } else {
            serde_json::json!({"mode": mode})
        };
        self.store.put(&path, value, MetaOptions::None).await?;
        Ok(())
    }

    /// Returns the list of topics currently assigned to the given broker as /namespace/topic strings
    pub(crate) async fn get_topics_for_broker(&self, broker_id: &str) -> Vec<String> {
        let prefix = join_path(&[BASE_BROKER_PATH, broker_id]);
        let keys = self.store.get_childrens(&prefix).await.unwrap_or_default();
        let mut topics = Vec::new();
        for key in keys {
            let parts: Vec<&str> = key.split('/').collect();
            if parts.len() >= 6 {
                // /cluster/brokers/{broker_id}/{ns}/{topic...}
                let ns = parts[4];
                let topic = parts[5..].join("/");
                topics.push(format!("/{}/{}", ns, topic));
            }
        }
        topics
    }

    /// Returns true if broker state is active; if state key is missing, default to active
    pub(crate) async fn is_broker_active(&self, broker_id: &str) -> bool {
        let path = join_path(&[BASE_BROKER_PATH, broker_id, "state"]);
        match self.store.get(&path, MetaOptions::None).await {
            Ok(Some(val)) => val
                .get("mode")
                .and_then(|m| m.as_str())
                .map(|m| m == "active")
                .unwrap_or(true),
            _ => true,
        }
    }

    /// Returns (broker_url, connect_url) for a registered broker.
    /// broker_url is the internal identity, connect_url is the client-facing address.
    pub(crate) async fn get_broker_urls(&self, broker_id: &str) -> Option<(String, String)> {
        let path = join_path(&[BASE_REGISTER_PATH, broker_id]);
        let value = self.store.get(&path, MetaOptions::None).await.ok()??;

        match value {
            Value::Object(map) => {
                let broker_url = map
                    .get("broker_url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())?;
                let connect_url = map
                    .get("connect_url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| broker_url.clone());
                Some((broker_url, connect_url))
            }
            _ => None,
        }
    }

    /// Returns the full registration JSON object stored under /cluster/register/{broker_id}
    /// This is used to access additional fields like admin_addr and prom_exporter when available.
    pub(crate) async fn get_broker_register_info(
        &self,
        broker_id: &str,
    ) -> Option<serde_json::Map<String, Value>> {
        let path = join_path(&[BASE_REGISTER_PATH, broker_id]);
        match self.store.get(&path, MetaOptions::None).await.ok()?? {
            Value::Object(map) => Some(map),
            _ => None,
        }
    }

    /// Returns the current Raft leader's node_id by querying the Raft runtime directly.
    pub(crate) fn get_cluster_leader(&self) -> Option<u64> {
        self.leadership.as_ref().and_then(|h| h.current_leader())
    }

    /// Returns the full registration JSON object stored under /cluster/register/{broker_id}
    pub(crate) async fn get_broker_info(&self, broker_id: &str) -> Option<BrokerInfo> {
        // Determine role first
        let mut broker_role = "None".to_string();

        if let Some(leader) = self.get_cluster_leader() {
            if leader.to_string() == broker_id {
                broker_role = "Cluster_Leader".to_string();
            } else {
                broker_role = "Cluster_Follower".to_string();
            }
        };
        // Read registration JSON and construct BrokerInfo.
        let map = self.get_broker_register_info(broker_id).await?;
        let broker_addr = map
            .get("broker_url")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())?;
        let admin_addr = map
            .get("admin_addr")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let metrics_addr = map
            .get("prom_exporter")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Some(BrokerInfo {
            broker_id: broker_id.to_string(),
            broker_addr,
            broker_role,
            admin_addr,
            metrics_addr,
            broker_status: "active".to_string(),
        })
    }

    // get the cluster namespaces
    pub(crate) async fn get_namespaces(&self) -> Vec<String> {
        let paths = self
            .store
            .get_childrens(BASE_NAMESPACES_PATH)
            .await
            .unwrap_or_default();

        namespaces_from_paths(&paths)
    }

    /// Returns a map of broker_id -> broker_status (mode), read from
    /// /cluster/brokers/{broker_id}/state JSON payloads.
    /// If state is missing or malformed, defaults to "active".
    pub(crate) async fn get_brokers_state(&self) -> std::collections::HashMap<String, String> {
        use std::collections::HashMap;
        let mut out: HashMap<String, String> = HashMap::new();
        let broker_ids = self.get_brokers().await;
        for broker_id in broker_ids.iter() {
            let path = crate::utils::join_path(&[BASE_BROKER_PATH, broker_id, "state"]);
            let mode = match self.store.get(&path, MetaOptions::None).await {
                Ok(Some(val)) => val
                    .get("mode")
                    .and_then(|m| m.as_str())
                    .unwrap_or("active")
                    .to_string(),
                _ => "active".to_string(),
            };
            out.insert(broker_id.clone(), mode);
        }
        out
    }
}

fn chrono_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Namespace names from the child keys of `/namespaces`. Every key under
/// `/namespaces/{ns}/...` is a child, so each namespace appears once per topic and policy
/// key: keep the first occurrence only.
fn namespaces_from_paths(paths: &[String]) -> Vec<String> {
    let mut namespaces: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for path in paths {
        let parts: Vec<&str> = path.split('/').collect();
        if let Some(namespace) = parts.get(2) {
            if seen.insert(namespace.to_string()) {
                namespaces.push(namespace.to_string());
            }
        }
    }
    namespaces
}

pub(crate) fn match_broker_for_topic_path<'a>(
    path: &'a str,
    normalized_topic: &str,
) -> Option<&'a str> {
    let prefix = path.strip_suffix(normalized_topic)?;
    let parts: Vec<&str> = prefix.split('/').collect();
    if parts.len() == 4 && parts[1] == "cluster" && parts[2] == "brokers" && !parts[3].is_empty() {
        Some(parts[3])
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::match_broker_for_topic_path;

    #[test]
    fn matches_exact_topic_suffix_without_prefix_collision() {
        assert_eq!(
            match_broker_for_topic_path(
                "/cluster/brokers/100/default/test-topic-12",
                "/default/test-topic-1"
            ),
            None
        );
        assert_eq!(
            match_broker_for_topic_path(
                "/cluster/brokers/200/default/test-topic-1",
                "/default/test-topic-1"
            ),
            Some("200")
        );
        assert_eq!(
            match_broker_for_topic_path(
                "/cluster/brokers/300/iot/sensors/temp",
                "/iot/sensors/temp"
            ),
            Some("300")
        );
    }
}

#[cfg(test)]
mod marker_tests {
    use super::*;
    use danube_core::metadata::MemoryStore;

    async fn cluster() -> ClusterResources {
        ClusterResources::new(
            MetadataStorage::InMemory(MemoryStore::new().await.unwrap()),
            None,
        )
    }

    /// A second unload while the first is still pending is refused, so a running move
    /// is never overwritten.
    #[tokio::test]
    async fn unload_marker_is_create_if_absent() {
        let c = cluster().await;
        c.mark_topic_for_unload("/default/t", 1).await.unwrap();
        assert!(c.mark_topic_for_unload("/default/t", 2).await.is_err());
        let m = c.get_unassigned_marker("/default/t").await.unwrap();
        assert_eq!(marker_from_broker(&m), Some(1));
        assert!(marker_is_pending_move(&m));
        assert!(
            m.get("id").and_then(|v| v.as_str()).is_some(),
            "markers carry an id"
        );
    }

    /// Marking ready keeps reason, target and id, and only works for the broker that
    /// owns the pending move.
    #[tokio::test]
    async fn unload_ready_keeps_marker_and_checks_owner() {
        let c = cluster().await;
        let path = format!("{}/default/r", BASE_UNASSIGNED_PATH);
        let marker = serde_json::json!({
            "reason": "rebalance", "from_broker": 1, "to_broker": 2,
            "ready": false, "id": "abc"
        });
        c.create(&path, marker).await.unwrap();

        assert!(
            !c.mark_topic_unload_ready("/default/r", 9).await.unwrap(),
            "not this broker's move"
        );
        assert!(c.mark_topic_unload_ready("/default/r", 1).await.unwrap());
        let m = c.get_unassigned_marker("/default/r").await.unwrap();
        assert_eq!(m["reason"], "rebalance");
        assert_eq!(m["to_broker"], 2);
        assert_eq!(m["id"], "abc");
        assert_eq!(m["ready"], true);
        assert!(
            !c.mark_topic_unload_ready("/default/r", 1).await.unwrap(),
            "already ready: not a pending move any more"
        );
    }

    /// A frozen broker that resumes after the leader removed its marker must not bring
    /// back a stale `ready: true` marker.
    #[tokio::test]
    async fn unload_ready_without_marker_does_nothing() {
        let c = cluster().await;
        assert!(!c.mark_topic_unload_ready("/default/gone", 1).await.unwrap());
        assert!(c.get_unassigned_marker("/default/gone").await.is_none());
    }

    #[tokio::test]
    async fn delete_marker_round_trip() {
        let c = cluster().await;
        c.mark_topic_deleting("/default/d", Some(7)).await.unwrap();
        let m = c.get_deleting_marker("/default/d").await.unwrap();
        assert_eq!(m["owner"], 7);
        c.clear_deleting_marker("/default/d").await.unwrap();
        assert!(c.get_deleting_marker("/default/d").await.is_none());
    }
}

#[cfg(test)]
mod namespace_tests {
    use super::namespaces_from_paths;

    /// Each namespace is listed once, however many topic and policy keys it has.
    #[test]
    fn namespaces_are_listed_once() {
        let paths: Vec<String> = [
            "/namespaces/default/policy",
            "/namespaces/default/topics/default/a",
            "/namespaces/default/topics/default/b",
            "/namespaces/other/policy",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert_eq!(namespaces_from_paths(&paths), vec!["default", "other"]);
    }
}
