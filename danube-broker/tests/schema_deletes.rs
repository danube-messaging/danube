//! Schema deletes over gRPC: soft deletes keep old messages decodable, and a
//! permanent delete is refused while a topic still uses the subject.

use anyhow::{Context, Result};
use danube_client::{DanubeClient, SchemaType, SubType};
use danube_core::proto::danube_schema::{
    schema_registry_client::SchemaRegistryClient, ConfigureTopicSchemaRequest,
};
use tokio::time::{sleep, timeout, Duration};
use tonic::Code;

#[path = "test_utils.rs"]
mod test_utils;

const SCHEMA_V1: &str = r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#;
const SCHEMA_V2: &str =
    r#"{"type":"object","properties":{"id":{"type":"integer"},"note":{"type":"string"}}}"#;

async fn register(client: &DanubeClient, subject: &str, schema: &str) -> Result<()> {
    client
        .schema()
        .register_schema(subject)
        .with_type(SchemaType::JsonSchema)
        .with_schema_data(schema.as_bytes())
        .execute()
        .await?;
    Ok(())
}

/// gRPC code of a client error, if it carries one.
fn grpc_code(err: &danube_client::errors::DanubeError) -> Option<Code> {
    match err {
        danube_client::errors::DanubeError::FromStatus(status) => Some(status.code()),
        _ => None,
    }
}

/// **What:** Write a message with v1, soft-delete v1, then resolve the message's schema.
/// **Why:** A soft delete hides a version from listings and "latest", but readers must
/// still decode messages written with it, by schema id and version or by subject.
#[tokio::test]
async fn soft_deleted_version_still_decodes_old_messages() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let schema = client.schema();
    let subject = test_utils::unique_topic("soft-delete-decode");
    let topic = test_utils::unique_topic("/default/soft_delete_decode");
    register(&client, &subject, SCHEMA_V1).await?;
    register(&client, &subject, SCHEMA_V2).await?;

    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("soft_delete_producer")
        .with_schema_version(&subject, 1)
        .build()?;
    producer.create().await?;
    let mut consumer = client
        .new_consumer()
        .with_topic(topic.clone())
        .with_consumer_name("soft_delete_consumer".to_string())
        .with_subscription("soft_delete_sub".to_string())
        .with_subscription_type(SubType::Exclusive)
        .build()?;
    consumer.subscribe().await?;
    let mut stream = consumer.receive().await?;
    sleep(Duration::from_millis(300)).await;

    producer.send(br#"{"id":1}"#.to_vec(), None).await?;
    let message = timeout(Duration::from_secs(10), stream.recv())
        .await?
        .context("expected a message")?;
    let (schema_id, version) = (
        message.schema_id.context("message carries no schema id")?,
        message
            .schema_version
            .context("message carries no version")?,
    );
    assert_eq!(version, 1);

    schema.delete_version(&subject, 1, false, false).await?;

    // Hidden from "latest" and from the version list...
    assert_eq!(schema.get_latest_schema(&subject).await?.version, 2);
    assert_eq!(schema.list_versions(&subject).await?, vec![2]);
    // ...but still readable, exactly as registered.
    let by_id = schema.get_schema_version(schema_id, Some(1)).await?;
    assert_eq!(by_id.schema_definition, SCHEMA_V1.as_bytes());
    let by_subject = schema.get_subject_version(&subject, 1).await?;
    assert_eq!(by_subject.schema_definition, SCHEMA_V1.as_bytes());

    consumer.ack(&message).await?;
    Ok(())
}

/// **What:** Bind a topic to a subject, then delete the subject permanently.
/// **Why:** A permanent delete removes the schema id that the topic's messages name, so
/// it is refused while the topic uses the subject; `force` overrides the guard.
#[tokio::test]
async fn permanent_delete_refused_while_topic_uses_subject() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let schema = client.schema();
    let subject = test_utils::unique_topic("in-use-delete");
    let topic = test_utils::unique_topic("/default/in_use_delete");
    register(&client, &subject, SCHEMA_V1).await?;

    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("in_use_producer")
        .build()?;
    producer.create().await?;

    let endpoint =
        std::env::var("DANUBE_BROKER_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:6650".into());
    SchemaRegistryClient::connect(endpoint)
        .await?
        .configure_topic_schema(ConfigureTopicSchemaRequest {
            topic_name: topic.clone(),
            schema_subject: subject.clone(),
            validation_policy: "none".to_string(),
            enable_payload_validation: false,
        })
        .await?;

    // The last active version and the whole subject are both guarded.
    let err = schema
        .delete_version(&subject, 1, true, false)
        .await
        .expect_err("permanent delete of the last version in use must be refused");
    assert_eq!(grpc_code(&err), Some(Code::FailedPrecondition), "{err}");
    let err = schema
        .delete_subject(&subject, true, false)
        .await
        .expect_err("permanent delete of a subject in use must be refused");
    assert_eq!(grpc_code(&err), Some(Code::FailedPrecondition), "{err}");

    // A soft delete is always allowed: old messages stay decodable.
    schema.delete_subject(&subject, false, false).await?;
    // force overrides the guard.
    schema.delete_subject(&subject, true, true).await?;
    assert!(schema.get_subject_version(&subject, 1).await.is_err());

    Ok(())
}
