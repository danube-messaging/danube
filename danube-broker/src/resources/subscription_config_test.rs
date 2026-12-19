use super::*;
use crate::metadata_storage::MetadataStorage;
use danube_core::metadata::MemoryStore;

async fn resources() -> TopicResources {
    TopicResources::new(MetadataStorage::InMemory(MemoryStore::new().await.unwrap()))
}

fn policy_with_retries(topic: &str, retries: u32) -> SubscriptionFailurePolicy {
    let mut policy = SubscriptionFailurePolicy::new(topic);
    policy.max_redelivery_count = retries;
    policy
}

#[test]
fn config_keys_live_under_their_own_prefix() {
    assert_eq!(
        config_path(
            "/default/orders",
            "sub-a",
            SubscriptionConfigKind::FailurePolicy
        ),
        "/subscription_configs/default/orders/sub-a/failure_policy"
    );
    assert_eq!(
        config_path(
            "default/orders",
            "sub-a",
            SubscriptionConfigKind::DispatchConfig
        ),
        "/subscription_configs/default/orders/sub-a/dispatch_config"
    );
    assert_eq!(
        topic_configs_prefix("/default/orders"),
        "/subscription_configs/default/orders/"
    );
}

#[test]
fn parse_subscription_config_key_parses_only_policy_and_dispatch_config() {
    assert_eq!(
        parse_subscription_config_key("/subscription_configs/default/orders/sub-a/failure_policy"),
        Some((
            "/default/orders".to_string(),
            "sub-a",
            SubscriptionConfigKind::FailurePolicy
        ))
    );
    assert_eq!(
        parse_subscription_config_key(
            "/subscription_configs/default/orders-part-0/workers/dispatch_config"
        ),
        Some((
            "/default/orders-part-0".to_string(),
            "workers",
            SubscriptionConfigKind::DispatchConfig
        ))
    );
    for key in [
        "/subscription_configs/default/orders/sub-a/cursor",
        "/subscription_configs/default/orders//failure_policy",
        "/subscription_configs/default/orders/a/b/failure_policy",
        "/subscription_configs//orders/sub-a/failure_policy",
        "/subscription_configs/default/orders/sub-a",
        "/topics/default/orders/subscriptions/sub-a/failure_policy",
    ] {
        assert_eq!(parse_subscription_config_key(key), None, "{key}");
    }
}

#[tokio::test]
async fn legacy_keys_are_read_and_moved_on_the_next_write() {
    let resources = resources().await;
    let legacy = "/topics/default/orders/subscriptions/sub-a/failure_policy";
    let stored = serde_json::to_value(policy_with_retries("/default/orders", 7)).unwrap();
    resources
        .store
        .put(legacy, stored, MetaOptions::None)
        .await
        .unwrap();

    let read = resources
        .get_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.max_redelivery_count, 7);

    resources
        .set_subscription_failure_policy(
            "sub-a",
            "/default/orders",
            &policy_with_retries("/default/orders", 2),
        )
        .await
        .unwrap();
    assert!(resources
        .store
        .get(legacy, MetaOptions::None)
        .await
        .unwrap()
        .is_none());
    let moved = resources
        .get_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.max_redelivery_count, 2);
}

#[tokio::test]
async fn ensure_keeps_a_policy_written_first() {
    let resources = resources().await;
    resources
        .set_subscription_failure_policy(
            "sub-a",
            "/default/orders",
            &policy_with_retries("/default/orders", 9),
        )
        .await
        .unwrap();

    let ensured = resources
        .ensure_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap();
    assert_eq!(ensured.max_redelivery_count, 9);
}

#[tokio::test]
async fn ensure_does_not_overwrite_a_policy_that_lands_during_creation() {
    let resources = resources().await;
    // The default write is create-if-absent: an operator's policy already at the
    // key (written between the read and the write) is kept and returned.
    let path = config_path(
        "/default/orders",
        "sub-a",
        SubscriptionConfigKind::FailurePolicy,
    );
    let operator = serde_json::to_value(policy_with_retries("/default/orders", 4)).unwrap();
    let created = resources
        .store
        .compare_and_swap(&path, None, operator)
        .await
        .unwrap();
    assert!(created);
    let defaults = serde_json::to_value(SubscriptionFailurePolicy::new("/default/orders")).unwrap();
    assert!(!resources
        .store
        .compare_and_swap(&path, None, defaults)
        .await
        .unwrap());

    let ensured = resources
        .ensure_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap();
    assert_eq!(ensured.max_redelivery_count, 4);
}

#[tokio::test]
async fn ensure_stores_defaults_once() {
    let resources = resources().await;
    let first = resources
        .ensure_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap();
    let stored = resources
        .get_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.max_redelivery_count, first.max_redelivery_count);
}

#[tokio::test]
async fn deleting_a_topic_keeps_the_configs_of_a_topic_sharing_its_prefix() {
    let resources = resources().await;
    for topic in ["/default/orders", "/default/orders-dlq"] {
        resources
            .set_subscription_dispatch_config("sub-a", topic, 50)
            .await
            .unwrap();
    }

    resources
        .delete_topic_subscription_configs("/default/orders")
        .await;

    assert_eq!(
        resources
            .get_subscription_dispatch_config("sub-a", "/default/orders")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        resources
            .get_subscription_dispatch_config("sub-a", "/default/orders-dlq")
            .await
            .unwrap(),
        Some(50)
    );
}

#[tokio::test]
async fn deleting_a_subscription_removes_new_and_legacy_keys() {
    let resources = resources().await;
    let legacy = "/topics/default/orders/subscriptions/sub-a/dispatch_config";
    resources
        .store
        .put(
            legacy,
            serde_json::json!({ "max_unacked_messages": 10 }),
            MetaOptions::None,
        )
        .await
        .unwrap();
    resources
        .set_subscription_failure_policy(
            "sub-a",
            "/default/orders",
            &policy_with_retries("/default/orders", 3),
        )
        .await
        .unwrap();

    resources
        .delete_subscription_configs("sub-a", "/default/orders")
        .await;

    assert!(resources
        .get_subscription_failure_policy("sub-a", "/default/orders")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        resources
            .get_subscription_dispatch_config("sub-a", "/default/orders")
            .await
            .unwrap(),
        None
    );
}
