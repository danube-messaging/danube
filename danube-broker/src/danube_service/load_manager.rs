//! Load manager: places topics on brokers, moves the topics of dead brokers, and
//! rebalances. The Raft leader makes every decision; the other brokers only keep the
//! load reports, so any of them can take over.
//!
//! - `view`: the cluster, built from Raft for each decision
//! - `placement`: which broker gets a topic without an owner
//! - `assignment`: gives the topic to that broker, failover
//! - `balance`: how even the load is
//! - `planner`: which topics to move where
//! - `executor` and `moves`: run a plan, one topic move
//! - `automatic`: when the leader rebalances on its own
//! - `config`: cluster-wide settings, stored in Raft
//!
//! Interrupted moves and failovers are finished by the reconciler (`reconcile.rs`).

pub(crate) mod assignment;
mod automatic;
pub(crate) mod balance;
pub(crate) mod config;
pub(crate) mod executor;
mod moves;
mod placement;
pub(crate) mod planner;
pub(crate) mod view;

#[cfg(test)]
mod test_support;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::Result;
use danube_core::metadata::{MetadataError, MetadataStore, WatchEvent, WatchStream};
use danube_persistent_storage::StorageFactory;
use futures::stream::StreamExt;
use tokio::time::Instant;
use tracing::{error, info, warn};

use super::leader_election::{LeaderElection, LeaderElectionState};
use super::load_report::LoadReport;
use crate::metadata_storage::MetadataStorage;
use crate::resources::{BASE_BROKER_LOAD_PATH, BASE_REGISTER_PATH, BASE_UNASSIGNED_PATH};
use config::{LoadManagerConfig, REGISTRATION_TTL_SECONDS};
use executor::LatestRun;
use view::ReceivedReport;

/// Cheap to clone: every clone shares the same state.
#[derive(Debug, Clone)]
pub(crate) struct LoadManager {
    broker_id: u64,
    meta_store: MetadataStorage,
    /// The last load report of each broker.
    reports: Arc<RwLock<HashMap<u64, ReceivedReport>>>,
    config: Arc<RwLock<LoadManagerConfig>>,
    /// The broker's storage factory, to tell whether cluster storage is shared.
    storage_factory: Arc<RwLock<Option<StorageFactory>>>,
    /// The current rebalance or the last one.
    run: Arc<LatestRun>,
    /// When rebalancing last moved a topic.
    moved_at: Arc<Mutex<HashMap<String, Instant>>>,
}

impl LoadManager {
    pub(crate) fn new(
        broker_id: u64,
        meta_store: MetadataStorage,
        config: LoadManagerConfig,
    ) -> Self {
        LoadManager {
            broker_id,
            meta_store,
            reports: Arc::default(),
            config: Arc::new(RwLock::new(config)),
            storage_factory: Arc::default(),
            run: Arc::default(),
            moved_at: Arc::default(),
        }
    }

    // ----- Settings -----

    /// Apply new cluster settings at once.
    pub(crate) fn update_config(&self, config: LoadManagerConfig) {
        *self.config.write().expect("load manager config lock") = config;
    }

    pub(crate) fn current_config(&self) -> LoadManagerConfig {
        self.config
            .read()
            .expect("load manager config lock")
            .clone()
    }

    /// Total time a broker may stay unresponsive before its topics move (seconds).
    pub(crate) fn failover_delay_seconds(&self) -> u64 {
        self.current_config().failover_delay_seconds
    }

    /// Give the load manager the broker's storage factory (cluster mode startup).
    pub(crate) fn set_storage_factory(&self, factory: StorageFactory) {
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

    // ----- Cluster events -----

    /// Watch the cluster, then read the current load reports, so none is missed between.
    pub(crate) async fn bootstrap(&self) -> Result<WatchStream> {
        let mut streams = Vec::new();
        for prefix in [
            BASE_BROKER_LOAD_PATH,
            BASE_UNASSIGNED_PATH,
            BASE_REGISTER_PATH,
        ] {
            streams.push(self.meta_store.watch(prefix).await?);
        }
        self.read_load_reports().await?;
        Ok(WatchStream::new(futures::stream::select_all(streams)))
    }

    /// Process cluster events forever. Events only make the leader react quickly: what a
    /// lagging watch misses, the reconciler does on its next scan.
    pub(crate) async fn start(
        &self,
        mut watch_stream: WatchStream,
        leader_election: LeaderElection,
    ) {
        while let Some(result) = watch_stream.next().await {
            match result {
                Ok(event) => {
                    let leading = leader_election.get_state().await == LeaderElectionState::Leading;
                    self.handle_event(event, leading).await;
                }
                Err(MetadataError::WatchError(msg)) if msg.contains("lagged") => {
                    warn!("load manager watch lagged, reading the load reports again");
                    if let Err(e) = self.read_load_reports().await {
                        error!(error = %e, "failed to read load reports after a lag");
                    }
                }
                Err(e) => error!(error = %e, "error receiving watch event"),
            }
        }
    }

    async fn handle_event(&self, event: WatchEvent, leading: bool) {
        let (key, value) = match &event {
            WatchEvent::Put { key, value, .. } => (key, Some(value)),
            WatchEvent::Delete { key, .. } => (key, None),
        };
        let Ok(key) = std::str::from_utf8(key) else {
            return;
        };
        if let Some(broker_id) = broker_id_under(BASE_BROKER_LOAD_PATH, key) {
            self.store_load_report(broker_id, value.map(Vec::as_slice));
        } else if !leading {
            // Only the leader decides.
        } else if key.starts_with(BASE_UNASSIGNED_PATH) && value.is_some() {
            // The marker is read again from the store: this event may be out of date.
            if let Err(e) = self.try_assign_marker(key).await {
                error!(key = %key, error = %e, "topic assignment failed");
            }
        } else if let Some(broker_id) = broker_id_under(BASE_REGISTER_PATH, key) {
            if value.is_none() {
                self.handle_broker_gone(broker_id).await;
            }
        }
    }

    /// The registration of a broker expired: move its topics, or leave that to the
    /// reconciler when the failover delay is longer than the registration.
    async fn handle_broker_gone(&self, broker_id: u64) {
        // The leader is processing this event, so it is alive: it was paused (laptop
        // sleep, VM pause) and registers again on its next renewal. Never fail over the
        // leader's own topics, in particular on a single-broker cluster.
        if broker_id == self.broker_id {
            warn!(
                broker_id,
                "own registration expired while this broker was paused, keeping its topics"
            );
            return;
        }
        // This event may be out of date: the broker can be registered again by now.
        match self.registered_brokers().await {
            Ok(brokers) if !brokers.contains(&broker_id) => {}
            Ok(_) => {
                info!(broker_id, "broker registered again, it keeps its topics");
                return;
            }
            Err(e) => {
                warn!(broker_id, error = %e, "cannot read the registrations, failover left to the reconciler");
                return;
            }
        }
        let delay = self
            .failover_delay_seconds()
            .saturating_sub(REGISTRATION_TTL_SECONDS);
        if delay > 0 {
            info!(
                broker_id,
                wait_secs = delay,
                "broker is gone, failover delayed, it may still come back"
            );
            return;
        }
        info!(broker_id, "broker is no longer alive, moving its topics");
        if let Err(e) = self.delete_topic_allocation(broker_id).await {
            error!(broker_id, error = %e, "failover failed");
        }
    }

    // ----- Load reports -----

    /// Replace the reports here with the stored ones.
    async fn read_load_reports(&self) -> Result<()> {
        let stored = self.meta_store.get_bulk(BASE_BROKER_LOAD_PATH).await?;
        let mut reports = self.reports.write().expect("load reports lock");
        let mut previous = std::mem::take(&mut *reports);
        for entry in stored {
            let Some(broker_id) = broker_id_under(BASE_BROKER_LOAD_PATH, &entry.key) else {
                continue;
            };
            let Some(report) = parse_load_report(broker_id, &entry.value) else {
                continue;
            };
            // A report that changed while this broker was not looking is recent.
            let at = previous.remove(&broker_id).and_then(|before| {
                if before.report.timestamp == report.timestamp {
                    before.at
                } else {
                    Some(Instant::now())
                }
            });
            reports.insert(broker_id, ReceivedReport { report, at });
        }
        Ok(())
    }

    fn store_load_report(&self, broker_id: u64, value: Option<&[u8]>) {
        let mut reports = self.reports.write().expect("load reports lock");
        let Some(value) = value else {
            reports.remove(&broker_id);
            return;
        };
        if let Some(report) = parse_load_report(broker_id, value) {
            let at = Some(Instant::now());
            reports.insert(broker_id, ReceivedReport { report, at });
        }
    }
}

fn parse_load_report(broker_id: u64, value: &[u8]) -> Option<LoadReport> {
    serde_json::from_slice(value)
        .map_err(|e| warn!(broker_id, error = %e, "skipping unreadable load report"))
        .ok()
}

/// The broker id of a `{prefix}/{broker_id}` key.
pub(super) fn broker_id_under(prefix: &str, key: &str) -> Option<u64> {
    key.strip_prefix(prefix)?.strip_prefix('/')?.parse().ok()
}

#[cfg(test)]
#[path = "load_manager_test.rs"]
mod tests;
