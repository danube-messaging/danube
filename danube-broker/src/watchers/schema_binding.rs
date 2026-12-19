//! Applies `/schema_bindings/{namespace}/{topic}` changes to locally owned topics.
//!
//! Any broker can change a binding (see `topic_schema_binding.rs`); the owner of the
//! topic picks the change up here, without a restart.

use std::time::Duration;

use danube_core::metadata::{MetadataStore, WatchEvent, WatchStream};
use futures::StreamExt;
use tracing::warn;

use crate::metadata_storage::MetadataStorage;
use crate::resources::{topic_from_schema_config_key, SCHEMA_BINDINGS_PREFIX};
use crate::topic_control::TopicManager;

/// Apply `/schema_bindings/` changes to locally owned topics.
///
/// The watch is opened before this returns: call it before the broker loads its
/// topics, so a change written while they load is not missed. The prefix holds only
/// bindings. If the stream lags or has to be reopened, every local topic is re-read.
pub(crate) async fn start_schema_binding_watcher(
    meta_store: MetadataStorage,
    manager: TopicManager,
) {
    let first = meta_store.watch(SCHEMA_BINDINGS_PREFIX).await;
    tokio::spawn(async move {
        let mut watch = first;
        loop {
            match watch {
                Ok(stream) => {
                    run_watch(stream, &manager).await;
                    warn!("topic schema config watch ended; reopening");
                }
                Err(e) => warn!(error = %e, "failed to watch topic schema configs; retrying"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            watch = meta_store.watch(SCHEMA_BINDINGS_PREFIX).await;
            if watch.is_ok() {
                resync_local_topics(&manager).await;
            }
        }
    });
}

async fn resync_local_topics(manager: &TopicManager) {
    for topic in manager.topic_registry.get_all_topics() {
        manager.apply_schema_config_locally(&topic).await;
    }
}

async fn run_watch(mut watch: WatchStream, manager: &TopicManager) {
    while let Some(event) = watch.next().await {
        match event {
            Ok(WatchEvent::Put { key, .. }) | Ok(WatchEvent::Delete { key, .. }) => {
                let key = String::from_utf8_lossy(&key);
                if let Some(topic) = topic_from_schema_config_key(&key) {
                    manager.apply_schema_config_locally(topic).await;
                }
            }
            Err(e) => {
                warn!(error = %e, "topic schema config watch error; re-reading local topics");
                resync_local_topics(manager).await;
            }
        }
    }
}
