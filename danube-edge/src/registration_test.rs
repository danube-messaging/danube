//! Registration retry state and the local readiness cache: an edge that
//! reboots without the cloud makes its topics ready from what the last
//! registration confirmed.

use std::collections::HashMap;
use std::sync::Arc;

use danube_core::metadata::{MemoryStore, MetadataStore};

use super::{ReadinessCache, Registrar, TopicPolicy};
use crate::edge_service::{
    EdgeChangeType, HeartbeatChange, RegisterEdgeResult, ResolvedSchemaInfo, TopicRegistrationInfo,
};
use crate::readiness::TopicReadiness;

const SCHEMA_TOPIC: &str = "/edge1/telemetry";
const RAW_TOPIC: &str = "/edge1/raw";

fn policies() -> HashMap<String, TopicPolicy> {
    HashMap::from([
        (
            SCHEMA_TOPIC.to_string(),
            TopicPolicy {
                schema_subject: Some("telemetry-events".into()),
                enforce: true,
            },
        ),
        (
            RAW_TOPIC.to_string(),
            TopicPolicy {
                schema_subject: None,
                enforce: false,
            },
        ),
    ])
}

fn schema(version: u32) -> ResolvedSchemaInfo {
    ResolvedSchemaInfo {
        subject: "telemetry-events".into(),
        schema_id: 10,
        schema_version: version,
        schema_type: "json_schema".into(),
        schema_definition: br#"{"type":"object","properties":{"temperature":{"type":"number"}},"required":["temperature"]}"#.to_vec(),
        fingerprint: format!("fp-{version}"),
    }
}

fn accepted(topic: &str, schema: Option<ResolvedSchemaInfo>) -> TopicRegistrationInfo {
    TopicRegistrationInfo {
        topic_name: topic.into(),
        topic_created: false,
        schema_resolved: true,
        schema,
        error: String::new(),
    }
}

fn result(topics: Vec<TopicRegistrationInfo>) -> RegisterEdgeResult {
    RegisterEdgeResult {
        config_version: 1,
        topics,
    }
}

/// A booted edge: topics tracked and locally provisioned, nothing from the
/// cloud yet. Shares `store` with earlier "boots".
async fn boot(store: &Arc<dyn MetadataStore>) -> (TopicReadiness, Registrar) {
    let readiness = TopicReadiness::new();
    for topic in [SCHEMA_TOPIC, RAW_TOPIC] {
        readiness.track_topic(topic).await;
        readiness.mark_local_provisioned(topic).await;
    }
    let registrar = Registrar::new(
        readiness.clone(),
        ReadinessCache::new(store.clone()),
        policies(),
    );
    (readiness, registrar)
}

async fn store() -> Arc<dyn MetadataStore> {
    Arc::new(MemoryStore::new().await.unwrap())
}

#[tokio::test]
async fn reboot_without_the_cloud_restores_readiness_from_the_cache() {
    let store = store().await;
    let (readiness, registrar) = boot(&store).await;
    registrar
        .apply_registration(&result(vec![
            accepted(SCHEMA_TOPIC, Some(schema(3))),
            accepted(RAW_TOPIC, None),
        ]))
        .await;
    assert!(readiness.is_ready(SCHEMA_TOPIC).await && readiness.is_ready(RAW_TOPIC).await);

    // Reboot during a WAN outage.
    let (readiness, registrar) = boot(&store).await;
    assert!(registrar.hydrate_offline().await.is_empty());
    assert!(readiness.is_ready(SCHEMA_TOPIC).await);
    assert!(readiness.is_ready(RAW_TOPIC).await);
    let info = readiness.get_schema_info(SCHEMA_TOPIC).await.unwrap();
    assert_eq!((info.schema_id, info.schema_version), (10, 3));
    // The enforce policy still applies offline.
    assert!(readiness
        .validate_payload(SCHEMA_TOPIC, br#"{"humidity":1}"#)
        .await
        .is_err());
    assert!(readiness
        .validate_payload(SCHEMA_TOPIC, br#"{"temperature":21.5}"#)
        .await
        .is_ok());
}

#[tokio::test]
async fn first_boot_without_the_cloud_accepts_raw_topics_only() {
    let store = store().await;
    let (readiness, registrar) = boot(&store).await;
    assert_eq!(
        registrar.hydrate_offline().await,
        vec![SCHEMA_TOPIC.to_string()]
    );
    assert!(readiness.is_ready(RAW_TOPIC).await);
    assert!(
        !readiness.is_ready(SCHEMA_TOPIC).await,
        "no schema to validate with"
    );
}

#[tokio::test]
async fn late_registration_makes_offline_topics_ready() {
    let store = store().await;
    let (readiness, registrar) = boot(&store).await;
    registrar.hydrate_offline().await;
    assert!(!readiness.is_ready(SCHEMA_TOPIC).await);

    // The background retry succeeds once the WAN is back.
    registrar
        .apply_registration(&result(vec![
            accepted(SCHEMA_TOPIC, Some(schema(1))),
            accepted(RAW_TOPIC, None),
        ]))
        .await;
    assert!(readiness.is_ready(SCHEMA_TOPIC).await);
}

#[tokio::test]
async fn cloud_rejection_wins_over_the_cache() {
    let store = store().await;
    let (_, registrar) = boot(&store).await;
    registrar
        .apply_registration(&result(vec![accepted(SCHEMA_TOPIC, Some(schema(1)))]))
        .await;

    let (readiness, registrar) = boot(&store).await;
    registrar.hydrate_offline().await;
    assert!(readiness.is_ready(SCHEMA_TOPIC).await);

    let mut rejected = accepted(SCHEMA_TOPIC, None);
    rejected.error = "namespace not found".into();
    registrar.apply_registration(&result(vec![rejected])).await;
    assert!(!readiness.is_ready(SCHEMA_TOPIC).await);

    // And the next offline boot no longer trusts the removed entry.
    let (readiness, registrar) = boot(&store).await;
    registrar.hydrate_offline().await;
    assert!(!readiness.is_ready(SCHEMA_TOPIC).await);
}

#[tokio::test]
async fn heartbeat_changes_update_the_cache() {
    let store = store().await;
    let (_, registrar) = boot(&store).await;
    registrar
        .apply_registration(&result(vec![accepted(SCHEMA_TOPIC, Some(schema(1)))]))
        .await;
    registrar
        .apply_heartbeat_changes(&[HeartbeatChange {
            topic_name: SCHEMA_TOPIC.into(),
            change_type: EdgeChangeType::SchemaUpdated,
            schema: Some(schema(2)),
        }])
        .await;

    let (readiness, offline) = boot(&store).await;
    offline.hydrate_offline().await;
    let info = readiness.get_schema_info(SCHEMA_TOPIC).await.unwrap();
    assert_eq!(
        info.schema_version, 2,
        "an offline boot uses the newest schema"
    );

    registrar
        .apply_heartbeat_changes(&[HeartbeatChange {
            topic_name: SCHEMA_TOPIC.into(),
            change_type: EdgeChangeType::SchemaRemoved,
            schema: None,
        }])
        .await;
    let (readiness, offline) = boot(&store).await;
    offline.hydrate_offline().await;
    assert!(!readiness.is_ready(SCHEMA_TOPIC).await);
}

#[tokio::test]
async fn schema_registered_after_boot_makes_the_topic_ready() {
    let store = store().await;
    let (readiness, registrar) = boot(&store).await;
    let mut missing = accepted(SCHEMA_TOPIC, None);
    missing.schema_resolved = false; // subject not in the registry yet
    registrar.apply_registration(&result(vec![missing])).await;
    assert!(!readiness.is_ready(SCHEMA_TOPIC).await);

    registrar
        .apply_heartbeat_changes(&[HeartbeatChange {
            topic_name: SCHEMA_TOPIC.into(),
            change_type: EdgeChangeType::SchemaUpdated,
            schema: Some(schema(1)),
        }])
        .await;
    assert!(
        readiness.is_ready(SCHEMA_TOPIC).await,
        "ready without a restart"
    );
    assert!(
        readiness
            .validate_payload(SCHEMA_TOPIC, br#"{"humidity": 3}"#)
            .await
            .is_err(),
        "the enforce policy applies to the new schema"
    );

    // Offline reboot keeps it ready (the schema was cached).
    let (readiness, registrar) = boot(&store).await;
    registrar.hydrate_offline().await;
    assert!(readiness.is_ready(SCHEMA_TOPIC).await);
}

#[test]
fn failed_topics_lists_rejected_topics() {
    let mut rejected = accepted(SCHEMA_TOPIC, None);
    rejected.error = "failed to create topic: namespace not found".into();
    let r = result(vec![rejected, accepted(RAW_TOPIC, None)]);
    assert_eq!(r.failed_topics(), [SCHEMA_TOPIC]);
    assert!(result(vec![accepted(RAW_TOPIC, None)])
        .failed_topics()
        .is_empty());
}
