use crate::metadata_storage::MetadataStorage;
use std::sync::Arc;

use danube_core::metadata::{MetadataError, MetadataStore, WatchEvent};
use futures::StreamExt;
use tokio::time::{sleep, Duration};
use tracing::{error, info, trace, warn};

use crate::{
    broker_service::BrokerService,
    resources::{BASE_BROKER_PATH, BASE_UNASSIGNED_PATH},
    utils::join_path,
};

/// Monitors broker-specific topic assignment events from the metadata store
///
/// ## Purpose:
/// Watches for topic assignments directed to this broker and handles local
/// topic creation/deletion based on LoadManager decisions.
///
/// ## Event Processing:
/// - **Put Events**: Creates topics locally when assigned by LoadManager
/// - **Delete Events**: Removes topics when reassigned to other brokers
///
/// ## Process Flow:
/// 1. **Setup Watch**: Monitors `/cluster/brokers/{broker_id}/` path
/// 2. **Parse Events**: Extracts namespace/topic from assignment paths
/// 3. **Cache Verification**: Ensures metadata readiness before topic creation
/// 4. **Local Operations**: Creates/deletes topics in broker's local state
pub(crate) async fn watch_events_for_broker(
    meta_store: MetadataStorage,
    broker_service: Arc<BrokerService>,
    broker_id: u64,
) {
    // Create watch stream for broker-specific events
    let topic_assignment_path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string()]);

    // Watch for broker's assigned topics
    match meta_store.watch(&topic_assignment_path).await {
        Ok(mut watch_stream) => {
            // Process events in background task
            tokio::spawn(async move {
                while let Some(result) = watch_stream.next().await {
                    match result {
                        Ok(event) => {
                            info!("a new watch event has been received {}", event);

                            match event {
                                WatchEvent::Put { key, .. } => {
                                    handle_put_event(&meta_store, &broker_service, broker_id, &key)
                                        .await;
                                }
                                WatchEvent::Delete { key, .. } => {
                                    handle_delete_event(
                                        &meta_store,
                                        &broker_service,
                                        broker_id,
                                        &key,
                                    )
                                    .await;
                                }
                            }
                        }
                        Err(MetadataError::WatchError(msg)) if msg.contains("lagged") => {
                            warn!(
                                broker_id = %broker_id,
                                "broker watcher stream lagged — some topic assignments may have been missed; LoadManager will retry"
                            );
                        }
                        Err(e) => {
                            warn!(error = %e, "Error receiving watch event");
                        }
                    }
                }
            });
        }
        Err(e) => {
            error!(
                broker_id = %broker_id,
                error = %e,
                "Failed to create watch stream"
            );
        }
    }
}

/// Handles a Put watch event under `/cluster/brokers/{broker_id}/...`
///
/// - Processes a topic assignment directed to this broker.
/// - Bounces the assignment if the broker is not active (draining/drained) by deleting the
///   assignment and posting an `unassigned` marker with reason `drain_redirect`.
/// - Verifies metadata readiness (dispatch/schema/policies) before ensuring the topic locally.
async fn handle_put_event(
    meta_store: &MetadataStorage,
    broker_service: &Arc<BrokerService>,
    broker_id: u64,
    key: &[u8],
) {
    let key_str = match std::str::from_utf8(key) {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "Invalid UTF-8 in key during Put event");
            return;
        }
    };

    let parts: Vec<_> = key_str.split('/').collect();
    if parts.len() < 6 {
        trace!(path = %key_str, "ignoring non-topic key under broker path");
        return;
    }
    let topic_name = format!("/{}/{}", parts[4], parts[5..].join("/"));

    if bounce_if_not_active(meta_store, broker_id, key_str, &topic_name).await {
        return;
    }

    // Cache readiness verification with fallback
    // Verify required metadata is available before creating topic
    if let Err(err) = verify_cache_readiness_with_retry(
        broker_service,
        &topic_name,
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

    let manager = broker_service.topic_manager.clone();
    match manager.ensure_local(&topic_name).await {
        Ok((disp_strategy, _schema_subject)) => {
            // Get full schema info for logging
            let schema_info = match manager.get_schema_info(&topic_name).await {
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
                broker_id = %broker_id,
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

/// Handles a Delete watch event under `/cluster/brokers/{broker_id}/...`
///
/// - A delete marker addressed to this broker: delete the topic and its stored data.
/// - This broker's pending `unload` or `rebalance` marker: graceful unload (seal, hand over).
/// - Anything else: release the topic locally and write nothing (it may belong to
///   another broker now, for example after this broker was paused past its TTL).
/// - When broker is in `draining` mode, auto-transitions to `drained` if no local topics remain.
async fn handle_delete_event(
    meta_store: &MetadataStorage,
    broker_service: &Arc<BrokerService>,
    broker_id: u64,
    key: &[u8],
) {
    let key_str = match std::str::from_utf8(key) {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "Invalid UTF-8 in key during Delete event");
            return;
        }
    };

    let parts: Vec<_> = key_str.split('/').collect();
    if parts.len() < 6 {
        trace!(path = %key_str, "ignoring non-topic key under broker path");
        return;
    }
    let topic_name = format!("/{}/{}", parts[4], parts[5..].join("/"));
    let manager = broker_service.topic_manager.clone();
    let cluster = &broker_service.resources.cluster;

    // Three outcomes. Only an explicit delete may remove stored data, and only the broker
    // the delete marker names. A move hands the topic over. Anything else (for example
    // this broker was paused and the topic failed over) releases it locally and writes
    // nothing: another broker may already own it.
    let delete_for_me = cluster
        .get_deleting_marker(&topic_name)
        .await
        .and_then(|m| m.get("owner").and_then(|o| o.as_u64()))
        == Some(broker_id);
    let move_by_me = cluster
        .get_unassigned_marker(&topic_name)
        .await
        .map(|m| {
            crate::resources::cluster::marker_is_pending_move(&m)
                && crate::resources::cluster::marker_from_broker(&m) == Some(broker_id)
        })
        .unwrap_or(false);

    if delete_for_me {
        if manager.topic_registry.contains_topic(&topic_name) {
            if let Err(err) = manager.delete_local(&topic_name).await {
                error!(topic = %topic_name, error = %err, "Unable to delete topic");
            }
        }
        // Always remove the stored data, also when the topic was not loaded here. Keep the
        // delete marker if that fails: this broker retries at its next startup, and a
        // topic with the same name can not be recreated over the leftover data meanwhile.
        match manager.delete_storage_only(&topic_name).await {
            Ok(()) => {
                if let Err(err) = cluster.clear_deleting_marker(&topic_name).await {
                    warn!(topic = %topic_name, error = %err, "Unable to clear delete marker");
                }
                info!(topic = %topic_name, broker_id = %broker_id, "Topic deleted from broker");
            }
            Err(err) => {
                error!(topic = %topic_name, error = %err, "Unable to delete topic storage, will retry at startup");
            }
        }
    } else if move_by_me {
        match manager.unload_topic(&topic_name).await {
            Ok(()) => info!(
                topic = %topic_name,
                broker_id = %broker_id,
                "Topic unloaded locally"
            ),
            Err(err) => {
                error!(topic = %topic_name, error = %err, "Unable to unload topic")
            }
        }
    } else if let Err(err) = manager.release_local(&topic_name).await {
        error!(topic = %topic_name, error = %err, "Unable to release topic");
    }

    // Auto-transition to drained when broker is draining and has no topics left
    let state_path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string(), "state"]);
    let is_draining = match meta_store
        .get(&state_path, danube_core::metadata::MetaOptions::None)
        .await
    {
        Ok(Some(val)) => val.get("mode").and_then(|m| m.as_str()) == Some("draining"),
        _ => false,
    };
    if is_draining {
        let topics_left = broker_service.get_topics();
        if topics_left.is_empty() {
            let drained = serde_json::json!({
                "mode": "drained",
                "reason": "drain_complete"
            });
            if let Err(e) = meta_store
                .put(
                    &state_path,
                    drained,
                    danube_core::metadata::MetaOptions::None,
                )
                .await
            {
                warn!(broker_id = %broker_id, error = %e, "Failed to set broker state to drained");
            } else {
                info!(
                    broker_id = %broker_id,
                    "Broker transitioned to drained (no topics remaining)"
                );
            }
        }
    }
}

async fn is_broker_active(meta_store: &MetadataStorage, broker_id: u64) -> bool {
    let state_path = join_path(&[BASE_BROKER_PATH, &broker_id.to_string(), "state"]);
    match meta_store
        .get(&state_path, danube_core::metadata::MetaOptions::None)
        .await
    {
        Ok(Some(val)) => val
            .get("mode")
            .and_then(|m| m.as_str())
            .map(|m| m == "active")
            .unwrap_or(true),
        _ => true,
    }
}

async fn bounce_if_not_active(
    meta_store: &MetadataStorage,
    broker_id: u64,
    key_str: &str,
    topic_name: &str,
) -> bool {
    if is_broker_active(meta_store, broker_id).await {
        return false;
    }
    if let Err(e) = meta_store.delete(key_str).await {
        warn!(error = %e, "Failed to delete assignment during drain redirect");
        return true; // treated as handled to avoid loops
    }
    let unassigned_path = join_path(&[BASE_UNASSIGNED_PATH, topic_name]);
    let marker = serde_json::json!({
        "reason": "drain_redirect",
        "from_broker": broker_id
    });
    if let Err(e) = meta_store
        .put(
            &unassigned_path,
            marker,
            danube_core::metadata::MetaOptions::None,
        )
        .await
    {
        warn!(error = %e, "Failed to post unassigned drain_redirect marker");
    }
    true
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
