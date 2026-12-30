//! Broker state under `/cluster/brokers/{broker_id}/state`.
//!
//! Only decisions are stored: what the operator wants, whether the process is stopping,
//! and whether the node is lakehouse-only. What admins see (`active`, `draining`,
//! `drained`) is computed from that and from the topics left, so it cannot go stale.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::{anyhow, Result};
use danube_core::metadata::{MetaOptions, MetadataStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{sleep, Instant};

use super::{marker_from_broker, marker_is_pending_move, ClusterResources};
use crate::{
    resources::{BASE_BROKER_PATH, BASE_UNASSIGNED_PATH},
    utils::join_path,
};

const RETRY_DELAY: Duration = Duration::from_millis(200);
/// Time limit of a state change asked by an admin or by a shutdown.
const UPDATE_TIME_LIMIT: Duration = Duration::from_secs(5);
/// Time limit at startup, when the cluster may still be electing a leader.
const STARTUP_TIME_LIMIT: Duration = Duration::from_secs(32);

/// What the operator wants from a broker. Survives restarts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DesiredState {
    #[default]
    Active,
    Drained,
}

/// Example: `{"desired":"drained","reason":"admin_unload","stopping":false,"lakehouse":false}`
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct BrokerState {
    pub(crate) desired: DesiredState,
    pub(crate) reason: String,
    /// The process received SIGTERM. Cleared when it starts again.
    pub(crate) stopping: bool,
    /// Started with `--role lakehouse`: never serves client topics.
    pub(crate) lakehouse: bool,
}

impl BrokerState {
    pub(crate) fn parse(value: &Value) -> Self {
        serde_json::from_value(value.clone()).unwrap_or_default()
    }

    /// True when topics may be placed on this broker.
    pub(crate) fn accepts_topics(&self) -> bool {
        self.desired == DesiredState::Active && !self.stopping && !self.lakehouse
    }

    /// The status shown to admins. `has_topics` includes topics still being handed over.
    pub(crate) fn status(&self, has_topics: bool) -> &'static str {
        match (self.accepts_topics(), has_topics) {
            (true, _) => "active",
            (false, true) => "draining",
            (false, false) => "drained",
        }
    }
}

fn state_path(broker_id: &str) -> String {
    join_path(&[BASE_BROKER_PATH, broker_id, "state"])
}

/// The broker of a `/cluster/brokers/{broker_id}/state` key.
pub(crate) fn broker_of_state_key(key: &str) -> Option<&str> {
    let broker_id = key
        .strip_prefix(BASE_BROKER_PATH)?
        .strip_prefix('/')?
        .strip_suffix("/state")?;
    (!broker_id.contains('/')).then_some(broker_id)
}

/// The broker and topic of a `/cluster/brokers/{broker_id}/{namespace}/{topic}` key.
pub(crate) fn broker_and_topic_of_assignment(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix(BASE_BROKER_PATH)?.strip_prefix('/')?;
    let (broker_id, _) = rest.split_once('/')?;
    let topic = &rest[broker_id.len()..];
    let (namespace, name) = topic[1..].split_once('/')?;
    (!namespace.is_empty() && !name.is_empty()).then_some((broker_id, topic))
}

impl ClusterResources {
    /// The stored state of a broker. A broker without one is active.
    pub(crate) async fn broker_state(&self, broker_id: &str) -> BrokerState {
        match self
            .store
            .get(&state_path(broker_id), MetaOptions::None)
            .await
        {
            Ok(Some(value)) => BrokerState::parse(&value),
            _ => BrokerState::default(),
        }
    }

    /// True when topics may be placed on this broker.
    pub(crate) async fn is_broker_active(&self, broker_id: &str) -> bool {
        self.broker_state(broker_id).await.accepts_topics()
    }

    /// True when the broker is registered, or was part of the cluster and has a state.
    pub(crate) async fn is_known_broker(&self, broker_id: &str) -> bool {
        self.get_broker_register_info(broker_id).await.is_some()
            || matches!(
                self.store
                    .get(&state_path(broker_id), MetaOptions::None)
                    .await,
                Ok(Some(_))
            )
    }

    /// Record what the operator wants (`broker unload`, `broker activate`).
    pub(crate) async fn set_desired_state(
        &self,
        broker_id: &str,
        desired: DesiredState,
        reason: &str,
    ) -> Result<()> {
        self.update_state(broker_id, UPDATE_TIME_LIMIT, |state| {
            state.desired = desired;
            state.reason = reason.to_string();
        })
        .await
        .map(|_| ())
    }

    /// The broker process is stopping: place no topics on it until it starts again.
    pub(crate) async fn mark_broker_stopping(&self, broker_id: &str) -> Result<()> {
        self.update_state(broker_id, UPDATE_TIME_LIMIT, |state| state.stopping = true)
            .await
            .map(|_| ())
    }

    /// The broker process has started. Keeps what the operator wants.
    pub(crate) async fn mark_broker_started(
        &self,
        broker_id: &str,
        lakehouse: bool,
    ) -> Result<BrokerState> {
        self.update_state(broker_id, STARTUP_TIME_LIMIT, |state| {
            state.stopping = false;
            state.lakehouse = lakehouse;
        })
        .await
    }

    /// Change the state with compare-and-swap, so an operator's change is never lost to
    /// a broker that restarts with an old replica. Writes even when nothing changes: that
    /// is what confirms the local copy is current.
    async fn update_state(
        &self,
        broker_id: &str,
        time_limit: Duration,
        change: impl Fn(&mut BrokerState),
    ) -> Result<BrokerState> {
        let path = state_path(broker_id);
        let deadline = Instant::now() + time_limit;
        loop {
            let error = match self.try_update_state(&path, &change).await {
                Ok(Some(state)) => return Ok(state),
                Ok(None) => anyhow!("it keeps changing"),
                Err(e) => e,
            };
            if Instant::now() + RETRY_DELAY > deadline {
                return Err(anyhow!(
                    "failed to update the state of broker {broker_id}: {error}"
                ));
            }
            sleep(RETRY_DELAY).await;
        }
    }

    /// One attempt. `None` when the stored state is not the one read.
    async fn try_update_state(
        &self,
        path: &str,
        change: &impl Fn(&mut BrokerState),
    ) -> Result<Option<BrokerState>> {
        let current = self.store.get(path, MetaOptions::None).await?;
        let mut state = current.as_ref().map(BrokerState::parse).unwrap_or_default();
        change(&mut state);
        let swapped = self
            .store
            .compare_and_swap(path, current, serde_json::to_value(&state)?)
            .await?;
        Ok(swapped.then_some(state))
    }

    /// The status of every registered broker: `active`, `draining` or `drained`.
    pub(crate) async fn get_brokers_state(&self) -> HashMap<String, String> {
        let mut states: HashMap<String, BrokerState> = HashMap::new();
        let mut with_topics: HashSet<String> = self.brokers_handing_over().await;
        for entry in self
            .store
            .get_bulk(BASE_BROKER_PATH)
            .await
            .unwrap_or_default()
        {
            if let Some(broker_id) = broker_of_state_key(&entry.key) {
                let state = serde_json::from_slice(&entry.value).unwrap_or_default();
                states.insert(broker_id.to_string(), state);
            } else if let Some((broker_id, _)) = broker_and_topic_of_assignment(&entry.key) {
                with_topics.insert(broker_id.to_string());
            }
        }
        self.get_brokers()
            .await
            .into_iter()
            .map(|id| {
                let state = states.remove(&id).unwrap_or_default();
                let status = state.status(with_topics.contains(&id)).to_string();
                (id, status)
            })
            .collect()
    }

    /// True while this broker is still sealing a topic that is moving away from it.
    pub(crate) async fn is_handing_over(&self, broker_id: &str) -> bool {
        self.brokers_handing_over().await.contains(broker_id)
    }

    /// Brokers still sealing a topic that is moving away from them.
    async fn brokers_handing_over(&self) -> HashSet<String> {
        self.store
            .get_bulk(BASE_UNASSIGNED_PATH)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|entry| serde_json::from_slice::<Value>(&entry.value).ok())
            .filter(marker_is_pending_move)
            .filter_map(|marker| marker_from_broker(&marker).map(|id| id.to_string()))
            .collect()
    }
}

#[cfg(test)]
#[path = "broker_state_test.rs"]
mod tests;
