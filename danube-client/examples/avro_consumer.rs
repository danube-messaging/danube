use anyhow::{anyhow, Result};
use danube_client::{DanubeClient, SubType};
use serde::Deserialize;
use std::collections::HashMap;

// Define the message structure matching the Avro schema
#[derive(Deserialize, Debug)]
#[allow(dead_code)]
struct UserEvent {
    user_id: String,
    action: String,
    timestamp: i64,
    metadata: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let client = DanubeClient::builder()
        .service_url("http://127.0.0.1:6650")
        .build()
        .await?;

    let topic = "/default/user_events";
    let consumer_name = "user_events_consumer";
    let subscription_name = "user_events_subscription";

    let mut consumer = client
        .new_consumer()
        .with_topic(topic)
        .with_consumer_name(consumer_name)
        .with_subscription(subscription_name)
        .with_subscription_type(SubType::Exclusive)
        .build()?;

    // Subscribe to the topic
    consumer.subscribe().await?;
    println!("✅ Consumer {} subscribed to {}", consumer_name, topic);

    // Start receiving messages
    let mut message_stream = consumer.receive().await?;

    println!("🎧 Listening for user events (Avro schema)...\n");

    // Writer schemas by (schema_id, version): each message names the exact version
    // it was written with.
    let schema_client = client.schema();
    let mut schemas: HashMap<(u64, u32), apache_avro::Schema> = HashMap::new();

    while let Some(message) = message_stream.recv().await {
        let (Some(id), Some(version)) = (message.schema_id, message.schema_version) else {
            eprintln!("❌ Message {:?} carries no schema id", message.msg_id);
            continue;
        };
        if !schemas.contains_key(&(id, version)) {
            let info = schema_client.get_schema_version(id, Some(version)).await?;
            let text = info
                .schema_definition_as_string()
                .ok_or_else(|| anyhow!("schema {} v{} is not UTF-8", id, version))?;
            schemas.insert((id, version), apache_avro::Schema::parse_str(&text)?);
        }
        let schema = &schemas[&(id, version)];

        // Decode the raw Avro datum
        let decoded = apache_avro::from_avro_datum(schema, &mut &message.payload[..], None)
            .map_err(anyhow::Error::from)
            .and_then(|value| apache_avro::from_value::<UserEvent>(&value).map_err(Into::into));
        match decoded {
            Ok(decoded_event) => {
                println!("📥 Received User Event (schema {} v{}):", id, version);
                println!("   User ID: {}", decoded_event.user_id);
                println!("   Action: {}", decoded_event.action);
                println!("   Timestamp: {}", decoded_event.timestamp);
                if let Some(ref metadata) = decoded_event.metadata {
                    println!("   Metadata: {}", metadata);
                }
                println!("   Message ID: {:?}", message.msg_id);
                println!();

                if let Err(e) = consumer.ack(&message).await {
                    eprintln!("❌ Failed to acknowledge message: {}", e);
                }
            }
            Err(e) => {
                eprintln!("❌ Failed to decode message: {}", e);
            }
        }
    }

    Ok(())
}
