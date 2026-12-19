use anyhow::Result;
use clap::{Args, Subcommand};
use danube_core::admin_proto::{
    BranchTopicRequest, BrokerRequest, DescribeTopicRequest,
    DispatchStrategy as AdminDispatchStrategy, GetSubscriptionFailurePolicyRequest,
    InferTopicSchemaRequest, NamespaceRequest, NewTopicRequest, PartitionedTopicRequest,
    PeekMessagesRequest, ReplayDlqRequest, SeekSubscriptionRequest,
    SetSubscriptionFailurePolicyRequest,
    SubscriptionBackoffStrategy as AdminSubscriptionBackoffStrategy,
    SubscriptionFailurePolicy as AdminSubscriptionFailurePolicy,
    SubscriptionPoisonPolicy as AdminSubscriptionPoisonPolicy, SubscriptionRequest, TopicRequest,
    UpdateTopicStorageModeRequest,
};
use danube_core::proto::danube_schema::{
    ConfigureTopicSchemaRequest, GetTopicSchemaConfigRequest, UpdateTopicValidationPolicyRequest,
};

use crate::core::{intent_summary_for_topic, AdminGrpcClient};

#[derive(Debug, Args)]
#[command(
    about = "Manage topics, their subscriptions, schemas and dead-letter queues",
    long_about = "Manage topics in the Danube cluster, including their subscriptions, schema configuration and dead-letter queues.\n\nCommon examples:\n  danube topic list --namespace default\n  danube topic create /default/mytopic --partitions 3\n  danube topic describe /default/mytopic\n  danube topic subscription list /default/mytopic\n  danube topic schema show /default/mytopic",
    subcommand_required = true,
    arg_required_else_help = true
)]
pub struct Topics {
    #[command(subcommand)]
    command: TopicsCommands,

    #[command(flatten)]
    pub client: crate::cli::ClientArgs,
}

// Convert CLI string into enum DispatchStrategy for admin API
fn parse_dispatch_strategy(input: &str) -> AdminDispatchStrategy {
    match input.to_ascii_lowercase().as_str() {
        "reliable" | "reliable_dispatch" | "reliable-dispatch" => AdminDispatchStrategy::Reliable,
        _ => AdminDispatchStrategy::NonReliable,
    }
}

fn parse_subscription_backoff_strategy(input: &str) -> Result<AdminSubscriptionBackoffStrategy> {
    match input.to_ascii_lowercase().as_str() {
        "fixed" => Ok(AdminSubscriptionBackoffStrategy::Fixed),
        "exponential" => Ok(AdminSubscriptionBackoffStrategy::Exponential),
        _ => Err(anyhow::anyhow!(
            "invalid backoff strategy, expected one of: fixed, exponential"
        )),
    }
}

fn parse_subscription_poison_policy(input: &str) -> Result<AdminSubscriptionPoisonPolicy> {
    match input.to_ascii_lowercase().as_str() {
        "dead_letter" | "dead-letter" => Ok(AdminSubscriptionPoisonPolicy::DeadLetter),
        "block" => Ok(AdminSubscriptionPoisonPolicy::Block),
        "drop" => Ok(AdminSubscriptionPoisonPolicy::Drop),
        _ => Err(anyhow::anyhow!(
            "invalid poison policy, expected one of: dead_letter, block, drop"
        )),
    }
}

fn subscription_backoff_strategy_label(strategy: i32) -> &'static str {
    match AdminSubscriptionBackoffStrategy::try_from(strategy).ok() {
        Some(AdminSubscriptionBackoffStrategy::Exponential) => "exponential",
        _ => "fixed",
    }
}

fn subscription_poison_policy_label(policy: i32) -> &'static str {
    match AdminSubscriptionPoisonPolicy::try_from(policy).ok() {
        Some(AdminSubscriptionPoisonPolicy::DeadLetter) => "dead_letter",
        Some(AdminSubscriptionPoisonPolicy::Drop) => "drop",
        _ => "block",
    }
}

#[derive(Debug, Subcommand)]
enum TopicsCommands {
    #[command(
        about = "List topics by namespace or by broker",
        after_help = "Examples:\n  danube topic list --namespace default\n  danube topic list --broker 1234 --output json"
    )]
    List {
        #[arg(
            long,
            required_unless_present = "broker",
            help = "Namespace name (e.g., default)"
        )]
        namespace: Option<String>,
        #[arg(
            long,
            conflicts_with = "namespace",
            required_unless_present = "namespace",
            help = "Broker ID to filter topics"
        )]
        broker: Option<String>,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: plain)")]
        output: Option<String>,
    },
    #[command(
        about = "Create a topic (use --partitions for partitioned)",
        after_help = "Examples:\n  danube topic create /default/mytopic\n  danube topic create /default/mytopic --dispatch-strategy reliable\n  danube topic create /default/mytopic --partitions 3\n  danube topic create mytopic --namespace default --schema-subject user-events",
        arg_required_else_help = true
    )]
    Create {
        #[arg(
            help = "Topic name. Accepts '/ns/topic' or 'topic' (use --namespace for the latter)"
        )]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, help = "Number of partitions for a partitioned topic")]
        partitions: Option<usize>,
        #[arg(long, help = "Schema subject name from Schema Registry (optional)")]
        schema_subject: Option<String>,
        #[arg(
            long,
            default_value = "non_reliable",
            help = "Dispatch strategy: non_reliable|reliable"
        )]
        dispatch_strategy: String,
        #[arg(
            long,
            help = "Stream intent profile (realtime, event_stream, task_queue, audit_log)"
        )]
        intent: Option<String>,
    },
    #[command(
        about = "Describe a topic (schema and subscriptions)",
        after_help = "Example:\n  danube topic describe /default/mytopic --output json",
        arg_required_else_help = true
    )]
    Describe {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: pretty text)")]
        output: Option<String>,
    },
    #[command(
        about = "Delete an existing topic",
        after_help = "Examples:\n  danube topic delete /default/mytopic\n  danube topic delete mytopic --namespace default",
        arg_required_else_help = true
    )]
    Delete {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
    },
    #[command(
        about = "Peek raw messages from a topic without advancing consumer cursors",
        after_help = "Example:\n  danube topic peek /default/mytopic --start-offset 0 --count 10",
        arg_required_else_help = true
    )]
    Peek {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, default_value_t = 0, help = "Starting topic offset")]
        start_offset: u64,
        #[arg(
            long,
            default_value_t = 10,
            help = "Number of messages to inspect (1..=100)"
        )]
        count: u32,
    },
    #[command(
        about = "Zero-copy branch a source topic into a new topic",
        after_help = "Example:\n  danube topic branch /default/orders /default/orders-exp --at-offset 1000",
        arg_required_else_help = true
    )]
    Branch {
        #[arg(help = "Source topic path (e.g., '/default/orders')")]
        source_topic: String,
        #[arg(help = "Target branch topic path (e.g., '/default/orders-exp')")]
        target_topic: String,
        #[arg(long, help = "Optional inclusive offset to branch up to")]
        at_offset: Option<u64>,
        #[arg(
            long,
            help = "Optional publish timestamp (ns since epoch) to branch up to"
        )]
        at_timestamp_ns: Option<u64>,
    },
    #[command(
        about = "Unload a topic from its current broker to be reassigned to a different broker",
        after_help = "Examples:\n  danube topic unload /default/mytopic\n  danube topic unload mytopic --namespace default\n  danube topic unload /default/mytopic --dry-run\n\nWith local cluster storage a reliable topic's stored messages stay on its broker when it moves: the command refuses unless you pass --force.",
        arg_required_else_help = true
    )]
    Unload {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(
            long,
            help = "Unload even if a reliable topic's stored messages stay behind (local storage)"
        )]
        force: bool,
        #[arg(long, help = "Only report what would happen")]
        dry_run: bool,
    },
    #[command(
        about = "Update topic storage tiering (local -> cloud_tiered live)",
        after_help = "Example:\n  danube topic storage-mode /default/mytopic --mode cloud_tiered",
        arg_required_else_help = true
    )]
    StorageMode {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, value_parser = ["local", "cloud_tiered"], help = "Target storage mode")]
        mode: String,
        #[arg(long, default_value_t = false, help = "Force downgrade to local")]
        force: bool,
    },
    #[command(
        about = "Manage the subscriptions of a topic",
        visible_alias = "sub",
        subcommand_required = true,
        arg_required_else_help = true
    )]
    Subscription {
        #[command(subcommand)]
        command: SubscriptionCommands,
    },
    #[command(
        about = "Manage the schema configuration of a topic",
        subcommand_required = true,
        arg_required_else_help = true
    )]
    Schema {
        #[command(subcommand)]
        command: TopicSchemaCommands,
    },
    #[command(
        about = "Export a topic to the lakehouse (Parquet + Iceberg) or show its progress",
        after_help = "Examples:\n  danube topic lakehouse enable /default/orders\n  danube topic lakehouse status /default/orders",
        subcommand_required = true,
        arg_required_else_help = true
    )]
    Lakehouse {
        #[command(subcommand)]
        command: crate::cli::lakehouse::TopicLakehouseCommands,
    },
    #[command(
        about = "Operate on a topic's dead-letter queue",
        subcommand_required = true,
        arg_required_else_help = true
    )]
    Dlq {
        #[command(subcommand)]
        command: DlqCommands,
    },
}

#[derive(Debug, Subcommand)]
enum SubscriptionCommands {
    #[command(
        about = "List the subscriptions of a topic",
        after_help = "Example:\n  danube topic subscription list /default/mytopic --output json",
        arg_required_else_help = true
    )]
    List {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: plain)")]
        output: Option<String>,
    },
    #[command(
        about = "Delete a subscription from a topic",
        after_help = "Example:\n  danube topic subscription delete /default/mytopic --subscription sub1",
        arg_required_else_help = true
    )]
    Delete {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(short, long, help = "Subscription name")]
        subscription: String,
    },
    #[command(
        about = "Seek a subscription cursor to a specific offset or publish timestamp",
        after_help = "Examples:\n  danube topic subscription seek /default/mytopic --subscription sub1 --to-offset 42\n  danube topic subscription seek /default/mytopic --subscription sub1 --to-timestamp-ns 1700000000000000000",
        arg_required_else_help = true
    )]
    Seek {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(short, long, help = "Subscription name to seek")]
        subscription: String,
        #[arg(long, help = "Target offset to resume delivery from")]
        to_offset: Option<u64>,
        #[arg(
            long,
            help = "Target publish timestamp (ns since epoch) to resume delivery from"
        )]
        to_timestamp_ns: Option<u64>,
    },
    #[command(
        about = "Inspect or update a subscription's failure (redelivery / poison) policy",
        subcommand_required = true,
        arg_required_else_help = true
    )]
    FailurePolicy {
        #[command(subcommand)]
        command: FailurePolicyCommands,
    },
}

#[derive(Debug, Subcommand)]
enum FailurePolicyCommands {
    #[command(
        about = "Show the failure policy of a subscription",
        after_help = "Example:\n  danube topic subscription failure-policy get /default/mytopic --subscription sub1 --output json",
        arg_required_else_help = true
    )]
    Get {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(short, long, help = "Subscription name")]
        subscription: String,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: pretty text)")]
        output: Option<String>,
    },
    #[command(
        about = "Set the failure policy of a subscription",
        after_help = "Example:\n  danube topic subscription failure-policy set /default/mytopic --subscription sub1 \\\n    --max-redelivery-count 5 --ack-timeout-ms 30000 \\\n    --base-redelivery-delay-ms 1000 --max-redelivery-delay-ms 60000 \\\n    --backoff-strategy exponential --poison-policy dead_letter --dead-letter-topic /default/mytopic-dlq",
        arg_required_else_help = true
    )]
    Set {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(short, long, help = "Subscription name")]
        subscription: String,
        #[arg(
            long,
            help = "Maximum number of redeliveries before the poison policy applies"
        )]
        max_redelivery_count: u32,
        #[arg(
            long,
            help = "Ack timeout in milliseconds before a message is redelivered"
        )]
        ack_timeout_ms: u64,
        #[arg(long, help = "Base redelivery delay in milliseconds")]
        base_redelivery_delay_ms: u64,
        #[arg(long, help = "Maximum redelivery delay in milliseconds")]
        max_redelivery_delay_ms: u64,
        #[arg(
            long,
            value_parser = ["fixed", "exponential"],
            default_value = "fixed",
            help = "Redelivery backoff strategy"
        )]
        backoff_strategy: String,
        #[arg(long, help = "Dead-letter topic used by the dead_letter poison policy")]
        dead_letter_topic: Option<String>,
        #[arg(
            long,
            value_parser = ["dead_letter", "dead-letter", "block", "drop"],
            help = "What to do with a message after max redeliveries"
        )]
        poison_policy: String,
    },
}

#[derive(Debug, Subcommand)]
enum TopicSchemaCommands {
    #[command(
        about = "Assign a schema subject and validation policy to a topic (admin-only)",
        after_help = "Examples:\n  danube topic schema configure /default/user-events --subject user-events-value --validation-policy enforce --enable-payload-validation\n  danube topic schema configure mytopic --namespace default --subject events --validation-policy warn",
        arg_required_else_help = true
    )]
    Configure {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, help = "Schema subject name")]
        subject: String,
        #[arg(
            long,
            value_parser = ["none", "warn", "enforce"],
            default_value = "none",
            help = "Validation policy: none|warn|enforce"
        )]
        validation_policy: String,
        #[arg(long, help = "Enable deep payload validation")]
        enable_payload_validation: bool,
    },
    #[command(
        about = "Show the schema configuration of a topic",
        after_help = "Examples:\n  danube topic schema show /default/user-events\n  danube topic schema show mytopic --namespace default --output json",
        arg_required_else_help = true
    )]
    Show {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: plain)")]
        output: Option<String>,
    },
    #[command(
        about = "Update the validation policy of a topic (admin-only)",
        after_help = "Examples:\n  danube topic schema validation-policy /default/user-events --policy enforce --enable-payload-validation\n  danube topic schema validation-policy mytopic --namespace default --policy warn",
        arg_required_else_help = true
    )]
    ValidationPolicy {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(
            long,
            value_parser = ["none", "warn", "enforce"],
            help = "Validation policy: none|warn|enforce"
        )]
        policy: String,
        #[arg(long, help = "Enable deep payload validation")]
        enable_payload_validation: bool,
    },
    #[command(
        about = "Sample recent JSON messages and infer a Draft-07 JSON Schema",
        after_help = "Example:\n  danube topic schema infer /default/mytopic --sample-size 200",
        arg_required_else_help = true
    )]
    Infer {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(
            long,
            default_value_t = 100,
            help = "Number of recent messages to sample"
        )]
        sample_size: u32,
    },
}

#[derive(Debug, Subcommand)]
enum DlqCommands {
    #[command(
        about = "Republish matching dead-letter messages to the source topic (visible to all subscriptions)",
        after_help = "Example:\n  danube topic dlq replay /default/mytopic --subscription sub1 --max-messages 100\n  danube topic dlq replay /default/mytopic --subscription sub1 --dry-run\n\nNotes:\n  - Replay republishes to the source topic, so all subscriptions on that topic receive replayed messages.\n  - Shared DLQs are filtered by x-original-subscription and x-original-topic when present.\n  - DLQ entries are retained after replay; pass --start-offset <last+1> on subsequent runs to avoid duplicates.",
        arg_required_else_help = true
    )]
    Replay {
        #[arg(help = "Target topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(
            short,
            long,
            help = "Subscription name whose DLQ entries should be replayed"
        )]
        subscription: String,
        #[arg(
            long,
            help = "Explicit DLQ topic path (defaults to subscription's configured DLQ)"
        )]
        dlq_topic: Option<String>,
        #[arg(
            long,
            default_value_t = 100,
            help = "Maximum number of matching messages to replay"
        )]
        max_messages: u32,
        #[arg(long, default_value_t = 0, help = "Starting offset in the DLQ topic")]
        start_offset: u64,
        #[arg(
            long,
            default_value_t = false,
            help = "Preview matching DLQ messages without republishing"
        )]
        dry_run: bool,
    },
}

pub async fn handle(cmd: Topics) -> Result<()> {
    let conn = cmd.client.resolve()?;
    let client = AdminGrpcClient::connect(conn.grpc_config()).await?;

    match cmd.command {
        // List topics by either namespace or broker
        TopicsCommands::List {
            namespace,
            broker,
            output,
        } => {
            if let Some(ns) = namespace {
                let request = NamespaceRequest { name: ns };
                let response = client.list_namespace_topics(request).await?;
                let items = response.topics;

                if matches!(output.as_deref(), Some("json")) {
                    let json_items: Vec<serde_json::Value> = items
                        .iter()
                        .map(|it| {
                            serde_json::json!({
                                "name": it.name,
                                "broker_id": it.broker_id,
                                "delivery": it.delivery,
                            })
                        })
                        .collect();
                    println!("{}", serde_json::to_string_pretty(&json_items)?);
                } else {
                    for item in items {
                        if item.broker_id.is_empty() {
                            println!("Topic: {} (delivery: {})", item.name, item.delivery);
                        } else {
                            println!(
                                "Topic: {} (broker_id: {}, delivery: {})",
                                item.name, item.broker_id, item.delivery
                            );
                        }
                    }
                }
            } else if let Some(bid) = broker {
                let request = BrokerRequest { broker_id: bid };
                let response = client.list_broker_topics(request).await?;
                let items = response.topics;

                if matches!(output.as_deref(), Some("json")) {
                    let json_items: Vec<serde_json::Value> = items
                        .iter()
                        .map(|it| {
                            serde_json::json!({
                                "name": it.name,
                                "broker_id": it.broker_id,
                                "delivery": it.delivery,
                            })
                        })
                        .collect();
                    println!("{}", serde_json::to_string_pretty(&json_items)?);
                } else {
                    for item in items {
                        if item.broker_id.is_empty() {
                            println!("Topic: {} (delivery: {})", item.name, item.delivery);
                        } else {
                            println!(
                                "Topic: {} (broker_id: {}, delivery: {})",
                                item.name, item.broker_id, item.delivery
                            );
                        }
                    }
                }
            } else {
                eprintln!("Provide either --namespace or --broker");
            }
        }

        // Create topic (non-partitioned or partitioned)
        TopicsCommands::Create {
            topic,
            namespace,
            partitions,
            schema_subject,
            dispatch_strategy,
            intent,
        } => {
            let topic_path = normalize_topic(&topic, namespace.as_deref())?;

            if let Some(parts) = partitions {
                let req = PartitionedTopicRequest {
                    base_name: topic_path.clone(),
                    partitions: parts as u32,
                    schema_subject: schema_subject.clone(),
                    dispatch_strategy: parse_dispatch_strategy(&dispatch_strategy) as i32,
                    intent: intent.clone(),
                };
                let response = client.create_partitioned_topic(req).await?;
                print_warnings(&response.warnings);
                if response.success {
                    println!("✅ Partitioned topic created: {}", topic_path);
                    if let Some(subject) = schema_subject {
                        println!("   Schema subject: {}", subject);
                    }
                    println!("   Partitions: {}", parts);
                    if let Some(ref raw_intent) = intent {
                        let summary = intent_summary_for_topic(raw_intent, &topic_path)
                            .unwrap_or_else(|| raw_intent.clone());
                        println!("   Intent: {}", summary);
                    }
                }
            } else {
                let request = NewTopicRequest {
                    name: topic_path.clone(),
                    schema_subject: schema_subject.clone(),
                    dispatch_strategy: parse_dispatch_strategy(&dispatch_strategy) as i32,
                    intent: intent.clone(),
                };
                let response = client.create_topic(request).await?;
                print_warnings(&response.warnings);
                if response.success {
                    println!("✅ Topic created: {}", topic_path);
                    if let Some(subject) = schema_subject {
                        println!("   Schema subject: {}", subject);
                    }
                    if let Some(ref raw_intent) = intent {
                        let summary = intent_summary_for_topic(raw_intent, &topic_path)
                            .unwrap_or_else(|| raw_intent.clone());
                        println!("   Intent: {}", summary);
                    }
                }
            }
        }

        // Delete the topic
        TopicsCommands::Delete { topic, namespace } => {
            let name = normalize_topic(&topic, namespace.as_deref())?;
            let request = TopicRequest {
                name,
                ..Default::default()
            };
            let response = client.delete_topic(request).await?;
            println!("Topic Deleted: {:?}", response.success);
        }

        // Get the list of subscriptions on the topic
        TopicsCommands::Subscription {
            command:
                SubscriptionCommands::List {
                    topic,
                    namespace,
                    output,
                },
        } => {
            let name = normalize_topic(&topic, namespace.as_deref())?;
            let request = TopicRequest {
                name,
                ..Default::default()
            };
            let response = client.list_subscriptions(request).await?;
            let subs = response.subscriptions;

            if matches!(output.as_deref(), Some("json")) {
                println!("{}", serde_json::to_string_pretty(&subs)?);
            } else {
                println!("Subscriptions: {:?}", subs);
            }
        }

        // Describe a topic: schema + subscriptions
        TopicsCommands::Describe {
            topic,
            namespace,
            output,
        } => {
            let name = normalize_topic(&topic, namespace.as_deref())?;

            // Get topic description
            let desc_req = DescribeTopicRequest { name: name.clone() };
            let topic_info = client.describe_topic(desc_req).await?;

            if matches!(output.as_deref(), Some("json")) {
                let out = serde_json::json!({
                    "topic": topic_info.name,
                    "broker_id": topic_info.broker_id,
                    "delivery": topic_info.delivery,
                    "intent": topic_info.intent,
                    "schema_subject": topic_info.schema_subject,
                    "schema_id": topic_info.schema_id,
                    "schema_version": topic_info.schema_version,
                    "schema_type": topic_info.schema_type,
                    "compatibility_mode": topic_info.compatibility_mode,
                    "validation_policy": topic_info.validation_policy,
                    "payload_validation": topic_info.payload_validation,
                    "subscriptions": topic_info.subscriptions,
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("Topic: {}", topic_info.name);
                if !topic_info.broker_id.is_empty() {
                    println!("Broker ID: {}", topic_info.broker_id);
                }
                if !topic_info.delivery.is_empty() {
                    println!("Delivery: {}", topic_info.delivery);
                }
                if let Some(ref intent) = topic_info.intent {
                    println!("Intent: {}", intent);
                }

                // Schema Registry info
                if let Some(subject) = topic_info.schema_subject {
                    println!("\n📋 Schema Registry:");
                    println!("  Subject: {}", subject);
                    if let Some(id) = topic_info.schema_id {
                        println!("  Schema ID: {}", id);
                    }
                    if let Some(version) = topic_info.schema_version {
                        println!("  Version: {}", version);
                    }
                    if let Some(schema_type) = topic_info.schema_type {
                        println!("  Type: {}", schema_type);
                    }
                    if let Some(mode) = topic_info.compatibility_mode {
                        println!("  Compatibility: {}", mode);
                    }
                    if let Some(policy) = topic_info.validation_policy {
                        println!("  Validation: {}", policy);
                    }
                    if let Some(payload) = topic_info.payload_validation {
                        println!(
                            "  Payload validation: {}",
                            if payload { "on" } else { "off" }
                        );
                    }
                } else {
                    println!("\n📋 Schema: None");
                }

                println!("\nSubscriptions: {:?}", topic_info.subscriptions);
            }
        }

        // Delete a subscription from a topic
        TopicsCommands::Subscription {
            command:
                SubscriptionCommands::Delete {
                    topic,
                    namespace,
                    subscription,
                },
        } => {
            let name = normalize_topic(&topic, namespace.as_deref())?;
            let request = SubscriptionRequest {
                topic: name,
                subscription,
            };
            let response = client.unsubscribe(request).await?;
            println!("Unsubscribed: {:?}", response.success);
        }

        TopicsCommands::Subscription {
            command:
                SubscriptionCommands::FailurePolicy {
                    command:
                        FailurePolicyCommands::Set {
                            topic,
                            namespace,
                            subscription,
                            max_redelivery_count,
                            ack_timeout_ms,
                            base_redelivery_delay_ms,
                            max_redelivery_delay_ms,
                            backoff_strategy,
                            dead_letter_topic,
                            poison_policy,
                        },
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            let request = SetSubscriptionFailurePolicyRequest {
                topic: topic_name.clone(),
                subscription: subscription.clone(),
                failure_policy: Some(AdminSubscriptionFailurePolicy {
                    max_redelivery_count,
                    ack_timeout_ms,
                    base_redelivery_delay_ms,
                    max_redelivery_delay_ms,
                    backoff_strategy: parse_subscription_backoff_strategy(&backoff_strategy)?
                        as i32,
                    dead_letter_topic,
                    poison_policy: parse_subscription_poison_policy(&poison_policy)? as i32,
                }),
            };

            let response = client.set_subscription_failure_policy(request).await?;
            if response.success {
                println!(
                    "✅ Failure policy updated for topic '{}' subscription '{}'",
                    topic_name, subscription
                );
            }
        }

        TopicsCommands::Subscription {
            command:
                SubscriptionCommands::FailurePolicy {
                    command:
                        FailurePolicyCommands::Get {
                            topic,
                            namespace,
                            subscription,
                            output,
                        },
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            let response = client
                .get_subscription_failure_policy(GetSubscriptionFailurePolicyRequest {
                    topic: topic_name.clone(),
                    subscription: subscription.clone(),
                })
                .await?;
            let failure_policy = response
                .failure_policy
                .ok_or_else(|| anyhow::anyhow!("subscription failure policy not found"))?;

            if matches!(output.as_deref(), Some("json")) {
                let out = serde_json::json!({
                    "topic": topic_name,
                    "subscription": subscription,
                    "max_redelivery_count": failure_policy.max_redelivery_count,
                    "ack_timeout_ms": failure_policy.ack_timeout_ms,
                    "base_redelivery_delay_ms": failure_policy.base_redelivery_delay_ms,
                    "max_redelivery_delay_ms": failure_policy.max_redelivery_delay_ms,
                    "backoff_strategy": subscription_backoff_strategy_label(failure_policy.backoff_strategy),
                    "dead_letter_topic": failure_policy.dead_letter_topic,
                    "poison_policy": subscription_poison_policy_label(failure_policy.poison_policy),
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("Topic: {}", topic_name);
                println!("Subscription: {}", subscription);
                println!(
                    "Max Redelivery Count: {}",
                    failure_policy.max_redelivery_count
                );
                println!("Ack Timeout Ms: {}", failure_policy.ack_timeout_ms);
                println!(
                    "Base Redelivery Delay Ms: {}",
                    failure_policy.base_redelivery_delay_ms
                );
                println!(
                    "Max Redelivery Delay Ms: {}",
                    failure_policy.max_redelivery_delay_ms
                );
                println!(
                    "Backoff Strategy: {}",
                    subscription_backoff_strategy_label(failure_policy.backoff_strategy)
                );
                if let Some(dead_letter_topic) = failure_policy.dead_letter_topic {
                    println!("Dead Letter Topic: {}", dead_letter_topic);
                }
                println!(
                    "Poison Policy: {}",
                    subscription_poison_policy_label(failure_policy.poison_policy)
                );
            }
        }

        // Unload a topic
        TopicsCommands::Unload {
            topic,
            namespace,
            force,
            dry_run,
        } => {
            let name = normalize_topic(&topic, namespace.as_deref())?;
            let request = TopicRequest {
                name: name.clone(),
                force,
                dry_run,
            };
            let response = client.unload_topic(request).await?;
            print_warnings(&response.warnings);
            if dry_run {
                if response.warnings.is_empty() {
                    println!("Dry run: {} can be unloaded, its data moves with it", name);
                }
            } else {
                println!("Topic Unloaded: {:?}", response.success);
            }
        }

        // Configure schema for a topic
        TopicsCommands::Schema {
            command:
                TopicSchemaCommands::Configure {
                    topic,
                    namespace,
                    subject,
                    validation_policy,
                    enable_payload_validation,
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;

            let request = ConfigureTopicSchemaRequest {
                topic_name: topic_name.clone(),
                schema_subject: subject.clone(),
                validation_policy: validation_policy.clone(),
                enable_payload_validation,
            };

            let result = client.configure_topic_schema(request).await?;

            if result.success {
                println!("✅ Schema configuration set for topic '{}'", topic_name);
                println!("   Schema Subject: {}", subject);
                println!("   Validation Policy: {}", validation_policy);
                println!(
                    "   Payload Validation: {}",
                    if enable_payload_validation {
                        "enabled"
                    } else {
                        "disabled"
                    }
                );
            } else {
                println!("❌ Failed to configure schema for topic '{}'", topic_name);
                if !result.message.is_empty() {
                    println!("Error: {}", result.message);
                }
            }
        }

        // Update validation policy for a topic
        TopicsCommands::Schema {
            command:
                TopicSchemaCommands::ValidationPolicy {
                    topic,
                    namespace,
                    policy,
                    enable_payload_validation,
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;

            let request = UpdateTopicValidationPolicyRequest {
                topic_name: topic_name.clone(),
                validation_policy: policy.clone(),
                enable_payload_validation,
            };

            let result = client.update_topic_validation_policy(request).await?;

            if result.success {
                println!("✅ Validation policy updated for topic '{}'", topic_name);
                println!("   Policy: {}", policy);
                println!(
                    "   Payload Validation: {}",
                    if enable_payload_validation {
                        "enabled"
                    } else {
                        "disabled"
                    }
                );
            } else {
                println!(
                    "❌ Failed to update validation policy for topic '{}'",
                    topic_name
                );
                if !result.message.is_empty() {
                    println!("Error: {}", result.message);
                }
            }
        }

        // Get schema configuration for a topic
        TopicsCommands::Schema {
            command:
                TopicSchemaCommands::Show {
                    topic,
                    namespace,
                    output,
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;

            let request = GetTopicSchemaConfigRequest {
                topic_name: topic_name.clone(),
            };

            let result = client.get_topic_schema_config(request).await?;

            if matches!(output.as_deref(), Some("json")) {
                let out = serde_json::json!({
                    "topic": topic_name,
                    "schema_subject": result.schema_subject,
                    "validation_policy": result.validation_policy,
                    "enable_payload_validation": result.enable_payload_validation,
                    "schema_id": result.schema_id,
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("Topic: {}", topic_name);
                if !result.schema_subject.is_empty() {
                    println!("Schema Subject: {}", result.schema_subject);
                    println!("Validation Policy: {}", result.validation_policy);
                    println!(
                        "Payload Validation: {}",
                        if result.enable_payload_validation {
                            "enabled"
                        } else {
                            "disabled"
                        }
                    );
                    if result.schema_id > 0 {
                        println!("Schema ID: {}", result.schema_id);
                    }
                } else {
                    println!("No schema configured for this topic");
                }
            }
        }

        TopicsCommands::StorageMode {
            topic,
            namespace,
            mode,
            force,
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            let resp = client
                .update_topic_storage_mode(UpdateTopicStorageModeRequest {
                    topic_name: topic_name.clone(),
                    storage_mode: mode.clone(),
                    force,
                })
                .await?;
            if resp.success {
                println!("Updated storage mode for {} -> {}", topic_name, mode);
            }
        }
        TopicsCommands::Branch {
            source_topic,
            target_topic,
            at_offset,
            at_timestamp_ns,
        } => {
            let src = normalize_topic(&source_topic, None)?;
            let dst = normalize_topic(&target_topic, None)?;
            let resp = client
                .branch_topic(BranchTopicRequest {
                    source_topic: src,
                    target_topic: dst,
                    at_offset,
                    at_timestamp_ns,
                })
                .await?;
            println!(
                "Branched {} -> {} up to offset {} (copied_segments={}, copied_local_messages={})",
                resp.source_topic,
                resp.target_topic,
                resp.branched_up_to_offset,
                resp.copied_segments,
                resp.copied_local_messages
            );
        }
        TopicsCommands::Subscription {
            command:
                SubscriptionCommands::Seek {
                    topic,
                    namespace,
                    subscription,
                    to_offset,
                    to_timestamp_ns,
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            let resp = client
                .seek_subscription(SeekSubscriptionRequest {
                    topic: topic_name,
                    subscription,
                    to_offset,
                    to_timestamp_ns,
                })
                .await?;
            println!(
                "Sought {} ({}) -> offset {}: {}",
                resp.topic, resp.subscription, resp.resolved_offset, resp.message
            );
        }
        TopicsCommands::Lakehouse { command } => {
            crate::cli::lakehouse::handle_topic(&client, command, normalize_topic).await?;
        }
        TopicsCommands::Dlq {
            command:
                DlqCommands::Replay {
                    topic,
                    namespace,
                    subscription,
                    dlq_topic,
                    max_messages,
                    start_offset,
                    dry_run,
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            if dry_run {
                let source_dlq_topic = if let Some(explicit) = dlq_topic
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    explicit.to_string()
                } else {
                    let policy_resp = client
                        .get_subscription_failure_policy(GetSubscriptionFailurePolicyRequest {
                            topic: topic_name.clone(),
                            subscription: subscription.clone(),
                        })
                        .await?;
                    policy_resp
                        .failure_policy
                        .and_then(|p| p.dead_letter_topic)
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| {
                            format!("{}/{}-dlq", topic_name.trim_end_matches('/'), subscription)
                        })
                };

                let peek_count = if max_messages == 0 {
                    100
                } else {
                    max_messages.min(1_000)
                };
                let peek_resp = client
                    .peek_messages(PeekMessagesRequest {
                        topic: source_dlq_topic.clone(),
                        start_offset,
                        count: peek_count,
                    })
                    .await?;
                let matched: Vec<_> = peek_resp
                    .messages
                    .into_iter()
                    .filter(|m| {
                        if let Some(orig_sub) = m.attributes.get("x-original-subscription") {
                            if orig_sub != &subscription {
                                return false;
                            }
                        }
                        if let Some(orig_topic) = m.attributes.get("x-original-topic") {
                            if orig_topic.trim_start_matches('/')
                                != topic_name.trim_start_matches('/')
                            {
                                return false;
                            }
                        }
                        true
                    })
                    .collect();

                println!(
                    "Dry run: {} matching message(s) in {} (start_offset={}) -> {}",
                    matched.len(),
                    source_dlq_topic,
                    start_offset,
                    topic_name
                );
                for msg in &matched {
                    let preview = String::from_utf8_lossy(&msg.payload);
                    println!("  [dlq_offset={}] payload={}", msg.offset, preview);
                }
                if let Some(last) = matched.last() {
                    println!("Next start offset after replay: {}", last.offset + 1);
                }
                println!(
                    "Note: running without --dry-run republishes to {}; all subscriptions on that topic will receive them, and DLQ entries remain retained.",
                    topic_name
                );
            } else {
                let resp = client
                    .replay_dlq(ReplayDlqRequest {
                        topic: topic_name,
                        subscription,
                        dlq_topic,
                        max_messages,
                        start_offset,
                    })
                    .await?;
                println!(
                    "Replayed {} message(s) from {} -> {} (last_replayed_offset={})",
                    resp.replayed_count,
                    resp.source_dlq_topic,
                    resp.target_topic,
                    resp.last_replayed_offset
                );
                if resp.replayed_count > 0 {
                    println!("Next start offset: {}", resp.last_replayed_offset + 1);
                }
                println!(
                    "All subscriptions on {} will receive replayed messages; DLQ entries are retained in {}.",
                    resp.target_topic, resp.source_dlq_topic
                );
            }
        }
        TopicsCommands::Peek {
            topic,
            namespace,
            start_offset,
            count,
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            let resp = client
                .peek_messages(PeekMessagesRequest {
                    topic: topic_name,
                    start_offset,
                    count,
                })
                .await?;
            println!(
                "Peeked {} message(s) from {}:",
                resp.messages.len(),
                resp.topic
            );
            for msg in resp.messages {
                let preview = String::from_utf8_lossy(&msg.payload);
                println!(
                    "  [offset={}] producer={} time={} routing_key='{}' payload={}",
                    msg.offset, msg.producer_name, msg.publish_time, msg.routing_key, preview
                );
            }
        }
        TopicsCommands::Schema {
            command:
                TopicSchemaCommands::Infer {
                    topic,
                    namespace,
                    sample_size,
                },
        } => {
            let topic_name = normalize_topic(&topic, namespace.as_deref())?;
            let resp = client
                .infer_topic_schema(InferTopicSchemaRequest {
                    topic: topic_name,
                    sample_size,
                })
                .await?;
            println!(
                "Inferred schema for {} (sampled={}, valid_json={}):\n{}",
                resp.topic, resp.sampled_count, resp.valid_json_count, resp.json_schema
            );
        }
    }

    Ok(())
}

// Topics string representation: /{namespace}/{topic-segment...}
fn validate_topic_format(input: &str) -> bool {
    danube_core::topic_path::TopicPath::parse(input).is_ok()
}

// Normalize topic path to "/namespace/topic". Accepts:
//  - "/ns/topic" or "/ns/nested/topic"
//  - "ns/topic" or "ns/nested/topic"
//  - "topic" when --namespace is provided
fn normalize_topic(input: &str, namespace: Option<&str>) -> Result<String> {
    let s = input.trim();
    if s.starts_with('/') {
        if validate_topic_format(s) {
            return Ok(s.to_string());
        }
        return Err(anyhow::anyhow!(
            "wrong topic format, should be /namespace/topic"
        ));
    }
    let parts: Vec<&str> = s.split('/').collect();
    if parts.len() >= 2 {
        let candidate = format!("/{}", s);
        if validate_topic_format(&candidate) {
            return Ok(candidate);
        }
    } else if parts.len() == 1 {
        let ns = namespace
            .ok_or_else(|| anyhow::anyhow!("missing --namespace for topic without namespace"))?;
        let candidate = format!("/{}/{}", ns, s);
        if validate_topic_format(&candidate) {
            return Ok(candidate);
        }
    }
    Err(anyhow::anyhow!(
        "wrong topic format, should be /namespace/topic"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, Parser};

    #[derive(Debug, Parser)]
    #[command(name = "danube")]
    struct TestCli {
        #[command(subcommand)]
        cmd: TestCmd,
    }

    #[derive(Debug, Subcommand)]
    enum TestCmd {
        Topic(Topics),
    }

    #[test]
    fn command_tree_is_valid() {
        TestCli::command().debug_assert();
    }

    #[test]
    fn parses_nested_failure_policy_set() {
        let cli = TestCli::try_parse_from([
            "danube",
            "topic",
            "subscription",
            "failure-policy",
            "set",
            "/default/orders",
            "--subscription",
            "sub1",
            "--max-redelivery-count",
            "5",
            "--ack-timeout-ms",
            "30000",
            "--base-redelivery-delay-ms",
            "1000",
            "--max-redelivery-delay-ms",
            "60000",
            "--poison-policy",
            "drop",
            "--endpoint",
            "http://broker:6650",
        ])
        .expect("parse");
        let TestCmd::Topic(topics) = cli.cmd;
        assert_eq!(
            topics.client.endpoint.as_deref(),
            Some("http://broker:6650")
        );
        assert!(matches!(
            topics.command,
            TopicsCommands::Subscription {
                command: SubscriptionCommands::FailurePolicy {
                    command: FailurePolicyCommands::Set {
                        max_redelivery_count: 5,
                        ..
                    }
                }
            }
        ));
    }

    #[test]
    fn parses_sub_alias_and_schema_dlq() {
        for args in [
            vec!["danube", "topic", "sub", "list", "/default/orders"],
            vec!["danube", "topic", "schema", "show", "/default/orders"],
            vec!["danube", "topic", "schema", "infer", "/default/orders"],
            vec![
                "danube",
                "topic",
                "dlq",
                "replay",
                "/default/orders",
                "--subscription",
                "s",
            ],
            vec![
                "danube",
                "topic",
                "dlq",
                "replay",
                "/default/orders",
                "--subscription",
                "s",
                "--dry-run",
            ],
        ] {
            TestCli::try_parse_from(&args).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        }
    }
}

/// Print server warnings (for example a reliable topic on local cluster storage).
fn print_warnings(warnings: &[String]) {
    for w in warnings {
        eprintln!("warning: {}", w);
    }
}
