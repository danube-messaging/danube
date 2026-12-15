use super::*;
use crate::registry::SchemaRegistry;
use bytes::Bytes;
use danube_core::message::{MessageID, StreamMessage};
use danube_core::metadata::MemoryStore;

const TOPIC: &str = "/default/t";

fn message(schema_id: Option<u64>, schema_version: Option<u32>, payload: &[u8]) -> StreamMessage {
    StreamMessage {
        request_id: 1,
        msg_id: MessageID {
            producer_id: 1,
            topic_name: TOPIC.to_string(),
            broker_addr: "127.0.0.1:6650".to_string(),
            topic_offset: 0,
        },
        payload: Bytes::copy_from_slice(payload),
        publish_time: 0,
        producer_name: "p".to_string(),
        subscription_name: None,
        attributes: HashMap::new(),
        schema_id,
        schema_version,
        routing_key: None,
        delivery_count: 0,
    }
}

/// A context bound to subject `users` with v1 (age: integer) and v2 (age: string).
async fn setup(policy: ValidationPolicy) -> (TopicSchemaContext, SchemaRegistry, u64) {
    let store = MemoryStore::new().await.unwrap();
    let resources = SchemaResources::new(Arc::new(store));
    let reg = SchemaRegistry::new(resources.clone());
    let v1 = r#"{"type":"object","properties":{"age":{"type":"integer"}},"required":["age"]}"#;
    let v2 = r#"{"type":"object","properties":{"age":{"type":"string"}},"required":["age"]}"#;
    let id = reg
        .register_schema(
            "users",
            "json_schema",
            v1.as_bytes(),
            String::new(),
            String::new(),
            vec![],
        )
        .await
        .unwrap()
        .schema_id;
    reg.set_compatibility_mode("users", crate::CompatibilityMode::None)
        .await
        .unwrap();
    reg.register_schema(
        "users",
        "json_schema",
        v2.as_bytes(),
        String::new(),
        String::new(),
        vec![],
    )
    .await
    .unwrap();
    reg.register_schema("other", "string", b"", String::new(), String::new(), vec![])
        .await
        .unwrap();

    let ctx = TopicSchemaContext::new(resources);
    ctx.apply_config(Some("users".into()), policy, true, TOPIC);
    (ctx, reg, id)
}

#[tokio::test]
async fn each_version_is_validated_with_its_own_schema() {
    let (ctx, _, id) = setup(ValidationPolicy::Enforce).await;
    let v1_ok = message(Some(id), Some(1), br#"{"age": 30}"#);
    let v2_ok = message(Some(id), Some(2), br#"{"age": "thirty"}"#);
    let v2_bad = message(Some(id), Some(2), br#"{"age": 30}"#);

    ctx.validate_message(&v1_ok, TOPIC).await.unwrap();
    ctx.validate_message(&v2_ok, TOPIC).await.unwrap();
    assert!(ctx.validate_message(&v2_bad, TOPIC).await.is_err());
    ctx.validate_message(&v1_ok, TOPIC).await.unwrap();
    assert_eq!(ctx.cached_entries(), 2);
}

#[tokio::test]
async fn enforce_rejects_every_kind_of_problem() {
    let (ctx, _, id) = setup(ValidationPolicy::Enforce).await;
    let other_id = id + 1;
    let cases = [
        (
            "invalid payload",
            message(Some(id), Some(1), br#"{"age": "x"}"#),
        ),
        ("not json", message(Some(id), Some(1), b"nope")),
        (
            "missing schema_id",
            message(None, Some(1), br#"{"age": 1}"#),
        ),
        ("missing version", message(Some(id), None, br#"{"age": 1}"#)),
        (
            "unknown schema id",
            message(Some(999), Some(1), br#"{"age": 1}"#),
        ),
        (
            "unknown version",
            message(Some(id), Some(9), br#"{"age": 1}"#),
        ),
        ("other subject", message(Some(other_id), Some(1), b"hi")),
    ];
    for (name, msg) in cases {
        assert!(ctx.validate_message(&msg, TOPIC).await.is_err(), "{}", name);
    }
}

#[tokio::test]
async fn warn_accepts_every_kind_of_problem() {
    let (ctx, _, id) = setup(ValidationPolicy::Warn).await;
    let cases = [
        message(Some(id), Some(1), br#"{"age": "x"}"#),
        message(Some(id), Some(1), b"nope"),
        message(None, Some(1), br#"{"age": 1}"#),
        message(Some(id), None, br#"{"age": 1}"#),
        message(Some(999), Some(1), br#"{"age": 1}"#),
        message(Some(id), Some(9), br#"{"age": 1}"#),
        message(Some(id + 1), Some(1), b"hi"),
    ];
    for msg in cases {
        ctx.validate_message(&msg, TOPIC).await.unwrap();
    }
    ctx.apply_config(None, ValidationPolicy::Warn, true, TOPIC);
    ctx.validate_message(&message(None, None, b""), TOPIC)
        .await
        .unwrap();
}

#[tokio::test]
async fn none_skips_everything() {
    let (ctx, _, _) = setup(ValidationPolicy::None).await;
    ctx.validate_message(&message(None, None, b"garbage"), TOPIC)
        .await
        .unwrap();
}

#[tokio::test]
async fn enforce_without_subject_rejects() {
    let (ctx, _, id) = setup(ValidationPolicy::Enforce).await;
    ctx.apply_config(None, ValidationPolicy::Enforce, false, TOPIC);
    let err = ctx
        .validate_message(&message(Some(id), Some(1), b"{}"), TOPIC)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no schema subject"), "{}", err);
}

#[tokio::test]
async fn payload_validation_off_checks_only_ids() {
    let (ctx, _, id) = setup(ValidationPolicy::Enforce).await;
    ctx.apply_config(
        Some("users".into()),
        ValidationPolicy::Enforce,
        false,
        TOPIC,
    );
    ctx.validate_message(&message(Some(id), Some(1), b"not json"), TOPIC)
        .await
        .unwrap();
    assert!(ctx
        .validate_message(&message(Some(999), Some(1), b"x"), TOPIC)
        .await
        .is_err());
}

#[tokio::test]
async fn changing_the_subject_clears_the_cache() {
    let (ctx, _, id) = setup(ValidationPolicy::Enforce).await;
    ctx.validate_message(&message(Some(id), Some(1), br#"{"age": 1}"#), TOPIC)
        .await
        .unwrap();
    assert_eq!(ctx.cached_entries(), 1);
    ctx.apply_config(Some("other".into()), ValidationPolicy::Enforce, true, TOPIC);
    assert_eq!(ctx.cached_entries(), 0);
    assert!(ctx
        .validate_message(&message(Some(id), Some(1), br#"{"age": 1}"#), TOPIC)
        .await
        .is_err());
}
