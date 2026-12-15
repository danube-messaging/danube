//! Topic schema bindings across brokers.
//!
//! A binding lives in Raft (`/schema_bindings/{namespace}/{topic}`) and can be changed
//! through any broker. The broker that owns the topic must apply it live, through
//! its metadata watch, without a restart.

use anyhow::Result;
use danube_client::SchemaType;
use danube_core::proto::danube_schema::{
    schema_registry_client::SchemaRegistryClient, ConfigureTopicSchemaRequest,
};
use tokio::time::{sleep, Duration, Instant};

#[path = "test_utils.rs"]
mod test_utils;

const BROKER_PORTS: [u16; 3] = [6650, 6651, 6652];

/// **What:** Configure `enforce` through a broker that does not own the topic.
/// **Why:** The owner must pick the change up from Raft: a message without a schema
/// id is then rejected there.
#[tokio::test]
async fn binding_changed_on_another_broker_applies_on_owner() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/binding_cross_broker");
    let subject = "binding-cross-broker";

    client
        .schema()
        .register_schema(subject)
        .with_type(SchemaType::JsonSchema)
        .with_schema_data(r#"{"type":"object"}"#.as_bytes())
        .execute()
        .await?;

    // Unbound topic: a producer without a schema is accepted.
    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("producer_cross_broker")
        .build()?;
    producer.create().await?;
    producer.send(br#"{"n":1}"#.to_vec(), None).await?;

    // Pick a broker other than the owner.
    let owner = client.resolve_topic_broker(&topic).await?;
    let owner_port = owner.connect_url.port_u16();
    let other_port = BROKER_PORTS
        .into_iter()
        .find(|p| Some(*p) != owner_port)
        .expect("a second broker");

    let mut registry =
        SchemaRegistryClient::connect(format!("http://127.0.0.1:{other_port}")).await?;
    registry
        .configure_topic_schema(ConfigureTopicSchemaRequest {
            topic_name: topic.clone(),
            schema_subject: subject.to_string(),
            validation_policy: "enforce".to_string(),
            enable_payload_validation: true,
        })
        .await?;

    // The owner applies the binding through its watch: messages without a schema id
    // are now rejected.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match producer.send(br#"{"n":2}"#.to_vec(), None).await {
            Err(e) => {
                let text = e.to_string();
                assert!(
                    text.contains("schema") || text.contains("InvalidArgument"),
                    "unexpected error: {text}"
                );
                break;
            }
            Ok(_) if Instant::now() < deadline => sleep(Duration::from_millis(250)).await,
            Ok(_) => panic!(
                "owner (port {owner_port:?}) never applied the binding set on port {other_port}"
            ),
        }
    }

    Ok(())
}
