//! What a node does on SIGTERM or Ctrl-C. Standalone and edge keep their topics;
//! a cluster broker drains its topics to the other active brokers, or keeps them
//! when no other broker is active. Every path exits within `SHUTDOWN_TIME_LIMIT`.

use std::sync::Arc;

use danube_edge::edge_service::EdgeService;
use tokio::time::Duration;
use tracing::{info, warn};

use crate::{broker_service::BrokerService, resources::Resources};

/// Total time a shutdown may take before the process exits anyway. Below the 30s
/// Kubernetes gives a pod before `SIGKILL`, so the broker exits on its own terms.
const SHUTDOWN_TIME_LIMIT: Duration = Duration::from_secs(25);

/// Wait for SIGTERM or Ctrl-C.
async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = sigterm.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
        let _ = tokio::signal::ctrl_c().await;
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Run `work` for at most `SHUTDOWN_TIME_LIMIT`, then exit. A second signal exits at once.
async fn run_shutdown<F: std::future::Future<Output = ()>>(broker_id: u64, work: F) -> ! {
    tokio::select! {
        res = tokio::time::timeout(SHUTDOWN_TIME_LIMIT, work) => {
            if res.is_err() {
                warn!(
                    broker_id,
                    limit_secs = SHUTDOWN_TIME_LIMIT.as_secs(),
                    "shutdown did not finish in time, exiting"
                );
            }
        }
        _ = wait_for_shutdown_signal() => {
            warn!(broker_id, "second shutdown signal, exiting now");
        }
    }
    info!(broker_id, "shutdown complete, exiting");
    std::process::exit(0);
}

/// Standalone and edge: on SIGTERM / SIGINT, keep every topic on this node, save
/// subscription progress, close local storage cleanly and exit.
pub(super) fn spawn_shutdown_keep_topics(broker_id: u64, broker: Arc<BrokerService>) {
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(
            broker_id,
            "shutdown signal received: saving progress and keeping topics"
        );
        run_shutdown(broker_id, async move {
            broker.topic_manager.shutdown_keep_topics().await;
        })
        .await
    });
}

/// Time the edge gives MQTT sessions to send their last `PUBACK`s on
/// shutdown, within `SHUTDOWN_TIME_LIMIT`.
const EDGE_MQTT_DRAIN_LIMIT: Duration = Duration::from_secs(10);

/// Edge: on SIGTERM / SIGINT, stop the MQTT gateway first (flush buffered
/// messages to the WAL, send their `PUBACK`s), then keep topics like standalone.
pub(super) fn spawn_shutdown_edge(
    broker_id: u64,
    broker: Arc<BrokerService>,
    edge: Arc<EdgeService>,
) {
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(
            broker_id,
            "shutdown signal received: stopping MQTT, saving progress and keeping topics"
        );
        run_shutdown(broker_id, async move {
            edge.shutdown(EDGE_MQTT_DRAIN_LIMIT).await;
            broker.topic_manager.shutdown_keep_topics().await;
        })
        .await
    });
}

/// Cluster mode: on SIGTERM / SIGINT, decide whether topics can move.
///
/// - **Another broker is registered and active**: drain (mark it stopping, hand topics
///   over with the unload process), WITHOUT removing the node from Raft membership.
/// - **No other active broker** (single-node cluster, or the last broker standing):
///   nobody could take the topics, so keep them. Save progress, close storage, exit.
///   Handing them over would leave them with no owner after the restart (#256).
///
/// Either way the process exits within `SHUTDOWN_TIME_LIMIT`: with the rest of the
/// cluster already gone, Raft writes can wait forever for a quorum.
pub(super) fn spawn_graceful_sigterm_drain(
    broker_id: u64,
    resources: Resources,
    broker: Arc<BrokerService>,
) {
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(broker_id, "shutdown signal received");
        run_shutdown(broker_id, async move {
            let broker_key = broker_id.to_string();

            let mut other_active = 0usize;
            for b in resources.cluster.get_brokers().await {
                if b != broker_key && resources.cluster.is_broker_active(&b).await {
                    other_active += 1;
                }
            }
            if other_active == 0 {
                info!(broker_id, "no other active broker: keeping topics on this broker");
                broker.topic_manager.shutdown_keep_topics().await;
                return;
            }

            info!(
                broker_id,
                other_active,
                "draining broker topics to other brokers, without removing the Raft member"
            );
            if let Err(err) = resources
                .cluster
                .mark_broker_stopping(&broker_key)
                .await
            {
                warn!(broker_id, error = %err, "failed to mark broker stopping on SIGTERM");
            }
            let shared = broker.storage_factory().has_shared_storage();
            let topics = resources.cluster.get_topics_for_broker(&broker_key).await;
            for topic in topics {
                if !shared
                    && matches!(
                        resources.topic.get_dispatch_strategy(&topic).await,
                        Some(danube_core::dispatch_strategy::ConfigDispatchStrategy::Reliable)
                    )
                {
                    warn!(
                        broker_id,
                        topic = %topic,
                        "reliable topic moves without its stored messages: cluster storage is local"
                    );
                }
                if let Err(err) = resources.cluster.mark_topic_for_unload(&topic, broker_id).await {
                    warn!(broker_id, topic = %topic, error = %err, "failed to mark topic for unload on SIGTERM");
                    // Without our marker the owner would only release the topic: keep it.
                    continue;
                }
                if let Err(err) = resources.cluster.schedule_topic_deletion(&broker_key, &topic).await {
                    warn!(broker_id, topic = %topic, error = %err, "failed to schedule topic deletion on SIGTERM");
                }
            }
            // Wait for the broker watcher to unload the topics (seal, hand over). A topic
            // leaves memory just before its marker says so: wait for the markers too, or
            // the last topic would have no owner until this broker is back.
            while !broker.get_topics().is_empty()
                || resources.cluster.is_handing_over(&broker_key).await
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            info!(broker_id, "graceful drain complete");
        })
        .await
    });
}
