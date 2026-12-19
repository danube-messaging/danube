//! Metadata watchers: each one watches a Raft prefix and applies changes to the
//! state of this broker.
//!
//! | Watcher | Prefix | Runs in |
//! | --- | --- | --- |
//! | `cluster_config` | `/cluster/config/` | cluster (all keys), standalone (storage only) |
//! | `schema_binding` | `/schema_bindings/` | cluster, standalone |
//! | `subscription_config` | `/subscription_configs/` | cluster, standalone |
//! | `topic_assignment` | `/cluster/brokers/{broker_id}/` | cluster |
//!
//! Each prefix holds only the keys its watcher needs, so no watcher sees cursor,
//! producer or message traffic (ADR 0001, ADR 0011). Open a watch before reading
//! the current state at startup, so a change written in between is not missed.
//!
//! Two watchers stay with the code that owns their state: the authorization cache
//! (`resources/security.rs`) and the load manager's ranking watch
//! (`danube_service/load_manager.rs`).

mod cluster_config;
mod schema_binding;
mod subscription_config;
mod topic_assignment;

pub(crate) use cluster_config::{spawn_cluster_config_watcher, spawn_storage_config_watcher};
pub(crate) use schema_binding::start_schema_binding_watcher;
pub(crate) use subscription_config::start_subscription_config_watcher;
pub(crate) use topic_assignment::watch_topic_assignments;
