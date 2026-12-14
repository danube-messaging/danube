use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
use danube_client::{InitialPosition, SchemaRegistryClient, SubType};
use danube_core::message::StreamMessage;
use danube_schema::metadata::SchemaDefinition;
use danube_schema::{PayloadValidator, ValidatorFactory};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::str::from_utf8;

use super::ClientArgs;

#[derive(Debug, Args)]
#[command(
    about = "Subscribe and stream messages from a topic",
    long_about = "Subscribe to a topic and print messages as they arrive.\n\n\
Runs until interrupted (Ctrl-C) unless --limit is set. Messages with a registered \
schema are decoded (Avro to JSON) and validated against the exact version they \
were written with; a failed check prints a warning and the message is still shown.\n\n\
A new subscription starts at the end of the topic. Use --initial-position earliest \
to read what the topic already holds; an existing subscription keeps its position.",
    after_help = "Examples:
  danube consume /default/events
  danube consume /default/events -s analytics --type exclusive
  danube consume /default/events -s replay --initial-position earliest
  danube consume /default/orders -s workers --type key-shared --key-filter 'customer-*'
  danube consume /default/events --limit 10 -o jsonl"
)]
pub struct Consume {
    /// Topic to consume from, e.g. /default/events
    #[arg(value_name = "TOPIC")]
    pub topic: String,

    /// Subscription name
    #[arg(
        short = 's',
        long,
        default_value = "danube-sub",
        help_heading = "Subscription"
    )]
    pub subscription: String,

    /// Subscription type
    #[arg(
        short = 't',
        long = "type",
        value_enum,
        default_value = "shared",
        help_heading = "Subscription"
    )]
    pub subscription_type: SubTypeArg,

    /// Key filter glob (repeatable; key-shared only)
    #[arg(
        long = "key-filter",
        value_name = "GLOB",
        help_heading = "Subscription"
    )]
    pub key_filters: Vec<String>,

    /// Where a new subscription starts: latest (only new messages) or earliest (the
    /// oldest message the topic retains; reliable topics only). Ignored if the
    /// subscription already exists.
    #[arg(
        long = "initial-position",
        value_enum,
        default_value = "latest",
        help_heading = "Subscription"
    )]
    pub initial_position: InitialPositionArg,

    /// Consumer name
    #[arg(
        short = 'n',
        long,
        default_value = "danube-consumer",
        help_heading = "Subscription"
    )]
    pub consumer_name: String,

    /// Stop after this many messages (0 = stream until interrupted)
    #[arg(short = 'l', long, default_value_t = 0, help_heading = "Output")]
    pub limit: u64,

    /// Output format
    #[arg(
        short = 'o',
        long,
        value_enum,
        default_value = "text",
        help_heading = "Output"
    )]
    pub output: ConsumeOutput,

    #[command(flatten)]
    pub client: ClientArgs,
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum InitialPositionArg {
    Latest,
    Earliest,
}

impl From<InitialPositionArg> for InitialPosition {
    fn from(arg: InitialPositionArg) -> Self {
        match arg {
            InitialPositionArg::Latest => InitialPosition::Latest,
            InitialPositionArg::Earliest => InitialPosition::Earliest,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum SubTypeArg {
    Exclusive,
    Shared,
    FailOver,
    KeyShared,
}

impl From<SubTypeArg> for SubType {
    fn from(arg: SubTypeArg) -> Self {
        match arg {
            SubTypeArg::Exclusive => SubType::Exclusive,
            SubTypeArg::Shared => SubType::Shared,
            SubTypeArg::FailOver => SubType::FailOver,
            SubTypeArg::KeyShared => SubType::KeyShared,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum ConsumeOutput {
    Text,
    Jsonl,
}

pub async fn handle(consume: Consume) -> Result<()> {
    let client = consume.client.resolve()?.danube_client().await?;
    let schema_client = client.schema();

    let mut builder = client
        .new_consumer()
        .with_topic(consume.topic.clone())
        .with_consumer_name(consume.consumer_name.clone())
        .with_subscription(consume.subscription.clone())
        .with_subscription_type(consume.subscription_type.into())
        .with_initial_position(consume.initial_position.into());

    if !consume.key_filters.is_empty() {
        builder = builder.with_key_filters(consume.key_filters.clone());
    }

    let mut consumer = builder.build()?;
    consumer.subscribe().await.context("Failed to subscribe")?;

    let mut message_stream = consumer
        .receive()
        .await
        .context("Failed to start receiving messages")?;

    let mut schemas = SchemaCache::default();
    let mut received_count: u64 = 0;

    // Stop on Ctrl-C or SIGTERM too, so the consumer is closed on the broker: a
    // fail-over standby or a new exclusive consumer then takes over right away.
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        let stream_message = tokio::select! {
            message = message_stream.recv() => match message {
                Some(message) => message,
                None => break,
            },
            _ = &mut shutdown => break,
        };
        let schema = schemas.get(&schema_client, &stream_message).await?;
        render_message(&stream_message, schema, consume.output)?;

        if let Err(e) = consumer.ack(&stream_message).await {
            eprintln!("Failed to acknowledge message: {:?}", e);
        }

        received_count += 1;
        if consume.limit > 0 && received_count >= consume.limit {
            break;
        }
    }

    consumer.close().await;
    Ok(())
}

/// Resolves on Ctrl-C, or on SIGTERM on Unix (sent by `timeout`, systemd, Docker).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// A registered schema version, parsed once.
struct CachedSchema {
    subject: String,
    definition: SchemaDefinition,
    validator: Box<dyn PayloadValidator>,
}

/// Schemas keyed by `(schema_id, version)`: one id covers every version of a subject.
#[derive(Default)]
struct SchemaCache {
    entries: HashMap<(u64, u32), CachedSchema>,
}

impl SchemaCache {
    async fn get(
        &mut self,
        client: &SchemaRegistryClient,
        msg: &StreamMessage,
    ) -> Result<Option<&CachedSchema>> {
        let (Some(id), Some(version)) = (msg.schema_id, msg.schema_version) else {
            return Ok(None);
        };
        if !self.entries.contains_key(&(id, version)) {
            let info = client
                .get_schema_version(id, Some(version))
                .await
                .with_context(|| format!("failed to fetch schema id {} version {}", id, version))?;
            let definition =
                danube_schema::parse_schema(&info.schema_type, &info.schema_definition)
                    .map_err(|e| anyhow::anyhow!("registry returned an unusable schema: {}", e))?;
            let validator = ValidatorFactory::create(&definition)?;
            self.entries.insert(
                (id, version),
                CachedSchema {
                    subject: info.subject,
                    definition,
                    validator,
                },
            );
        }
        Ok(self.entries.get(&(id, version)))
    }
}

fn render_message(
    msg: &StreamMessage,
    schema: Option<&CachedSchema>,
    output: ConsumeOutput,
) -> Result<()> {
    if let Some(schema) = schema {
        if let Err(e) = schema.validator.validate(&msg.payload) {
            eprintln!(
                "Schema validation warning for message {} ({}): {}",
                msg.msg_id, schema.subject, e
            );
        }
    }
    let decoded =
        schema.and_then(|s| danube_schema::decode_to_json(&s.definition, &msg.payload).ok());
    let payload_str = match decoded {
        Some(Value::String(text)) => text,
        Some(value) if output == ConsumeOutput::Jsonl => serde_json::to_string(&value)?,
        Some(value) => serde_json::to_string_pretty(&value)?,
        None => match from_utf8(&msg.payload) {
            Ok(text) => text.to_string(),
            Err(_) => format!("[Binary {} bytes]", msg.payload.len()),
        },
    };

    match output {
        ConsumeOutput::Jsonl => {
            let line = json!({
                "msg_id": msg.msg_id.to_string(),
                "topic": msg.msg_id.topic_name,
                "offset": msg.msg_id.topic_offset,
                "publish_time": msg.publish_time,
                "producer_name": msg.producer_name,
                "routing_key": msg.routing_key,
                "delivery_count": msg.delivery_count,
                "attributes": msg.attributes,
                "schema_subject": schema.map(|s| s.subject.as_str()),
                "schema_id": msg.schema_id,
                "schema_version": msg.schema_version,
                "payload": payload_str,
            });
            println!("{}", line);
        }
        ConsumeOutput::Text => {
            println!(
                "Received message (offset={}, size={}B, topic={}): {}",
                msg.msg_id.topic_offset,
                msg.payload.len(),
                msg.msg_id.topic_name,
                payload_str
            );
            if let Some(ref rk) = msg.routing_key {
                println!("  routing_key: {}", rk);
            }
            if msg.delivery_count > 1 {
                println!("  delivery_count: {}", msg.delivery_count);
            }
            if !msg.attributes.is_empty() {
                println!("  attributes: {:?}", msg.attributes);
            }
        }
    }

    Ok(())
}
