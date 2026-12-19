//! Live propagation of per-subscription failure policies and dispatch configs.
//!
//! Both `/subscription_configs/{ns}/{topic}/{sub}/failure_policy` and
//! `/subscription_configs/{ns}/{topic}/{sub}/dispatch_config` live in Raft so any
//! broker can update them. The broker that owns the topic applies updates through
//! this metadata watch without a restart. The prefix holds only these settings, so
//! the watch never sees cursor or producer traffic.

use std::time::Duration;

use danube_core::metadata::{MetadataStore, WatchEvent, WatchStream};
use futures::StreamExt;
use tracing::warn;

use crate::metadata_storage::MetadataStorage;
use crate::resources::{
    parse_subscription_config_key, SubscriptionConfigKind, SUBSCRIPTION_CONFIGS_PREFIX,
};
use crate::topic_control::TopicManager;

/// Watch `/subscription_configs/` for `failure_policy` and `dispatch_config` updates
/// and apply them to locally owned topics.
///
/// The watch is opened before this returns: call it before the broker loads its
/// topics so a change written while they load is not missed. If the stream lags or
/// has to be reopened, every materialized local subscription is re-read from Raft.
pub(crate) async fn start_subscription_config_watcher(
    meta_store: MetadataStorage,
    manager: TopicManager,
) {
    let first = meta_store.watch(SUBSCRIPTION_CONFIGS_PREFIX).await;
    tokio::spawn(async move {
        let mut watch = first;
        loop {
            match watch {
                Ok(stream) => {
                    run_watch(stream, &manager).await;
                    warn!("subscription config watch ended; reopening");
                }
                Err(e) => warn!(error = %e, "failed to watch subscription configs; retrying"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            watch = meta_store.watch(SUBSCRIPTION_CONFIGS_PREFIX).await;
            if watch.is_ok() {
                resync_local_subscriptions(&manager).await;
            }
        }
    });
}

async fn resync_local_subscriptions(manager: &TopicManager) {
    for topic_name in manager.topic_registry.get_all_topics() {
        let Some(topic) = manager.topic_registry.get_topic(&topic_name) else {
            continue;
        };
        for sub_name in topic.subscription_names().await {
            manager
                .apply_subscription_failure_policy_locally(&topic_name, &sub_name)
                .await;
            manager
                .apply_subscription_dispatch_config_locally(&topic_name, &sub_name)
                .await;
        }
    }
}

async fn run_watch(mut watch: WatchStream, manager: &TopicManager) {
    while let Some(event) = watch.next().await {
        match event {
            Ok(WatchEvent::Put { key, .. }) => {
                let key = String::from_utf8_lossy(&key);
                if let Some((topic, sub, kind)) = parse_subscription_config_key(&key) {
                    match kind {
                        SubscriptionConfigKind::FailurePolicy => {
                            manager
                                .apply_subscription_failure_policy_locally(&topic, sub)
                                .await;
                        }
                        SubscriptionConfigKind::DispatchConfig => {
                            manager
                                .apply_subscription_dispatch_config_locally(&topic, sub)
                                .await;
                        }
                    }
                }
            }
            Ok(WatchEvent::Delete { .. }) => {}
            Err(e) => {
                warn!(
                    error = %e,
                    "subscription config watch error; re-reading local subscriptions"
                );
                resync_local_subscriptions(manager).await;
            }
        }
    }
}
