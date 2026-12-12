//! `danube cluster lakehouse ...` and `danube topic lakehouse ...`.
//!
//! Lakehouse export settings live in Raft. The broker that owns a topic exports
//! its sealed segments to Parquet and Iceberg (ADR 0013).

use anyhow::{anyhow, Result};
use clap::Subcommand;
use danube_core::admin_proto::{
    LakehouseCatalog, LakehouseConfigResponse, LakehouseStatusRequest, LakehouseStatusResponse,
    LakehouseTopicExport, UpdateLakehouseConfigRequest,
};
use std::collections::HashMap;

use crate::core::AdminGrpcClient;

#[derive(Debug, Subcommand)]
pub(crate) enum ClusterLakehouseCommands {
    #[command(
        about = "Show the lakehouse export settings (secrets redacted)",
        after_help = "Examples:\n  danube cluster lakehouse show\n  danube cluster lakehouse show --output json"
    )]
    Show {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: plain)")]
        output: Option<String>,
    },
    #[command(
        about = "Set the Iceberg catalog that exported tables are registered in",
        long_about = "Set the Iceberg catalog that exported tables are registered in.\n\nTypes:\n  rest      Iceberg REST catalog (Polaris, Lakekeeper, Nessie, Tabular, ...)\n  glue      AWS Glue (broker built with lakehouse-aws)\n  s3tables  AWS S3 Tables (broker built with lakehouse-aws)\n  none      Parquet files only, no catalog\n\nData files go to the cluster storage (shared-fs or object-store) unless the\ncatalog's warehouse points elsewhere.",
        after_help = "Examples:\n  danube cluster lakehouse catalog --type rest --property uri=http://polaris:8181/api/catalog --property warehouse=danube\n  danube cluster lakehouse catalog --type glue --property warehouse=s3://lake/warehouse\n  danube cluster lakehouse catalog --type none",
        arg_required_else_help = true
    )]
    Catalog {
        #[arg(long = "type", value_parser = ["rest", "glue", "s3tables", "none"], help = "Catalog type")]
        catalog_type: String,
        #[arg(long, help = "Catalog name (default danube_catalog)")]
        name: Option<String>,
        #[arg(
            long = "property",
            value_name = "KEY=VALUE",
            help = "Catalog property, repeatable (uri, warehouse, credential, ...)"
        )]
        properties: Vec<String>,
    },
    #[command(
        about = "Change export defaults: table partitioning, file size, flush and poll intervals",
        after_help = "Examples:\n  danube cluster lakehouse set --partition hour\n  danube cluster lakehouse set --target-file-mb 128 --flush-interval-seconds 600",
        arg_required_else_help = true
    )]
    Set {
        #[arg(long, value_parser = ["day", "hour", "none"], help = "Partitioning of new tables by publish time (default day)")]
        partition: Option<String>,
        #[arg(
            long,
            help = "Buffered size that triggers a Parquet file, in MB (default 64)"
        )]
        target_file_mb: Option<u64>,
        #[arg(long, help = "Longest time between files, in seconds (default 300)")]
        flush_interval_seconds: Option<u64>,
        #[arg(
            long,
            help = "How often to look for new sealed segments, in seconds (default 30)"
        )]
        poll_interval_seconds: Option<u64>,
        #[arg(
            long,
            help = "Prefix under the cluster storage root for checkpoints (default iceberg)"
        )]
        output_prefix: Option<String>,
    },
    #[command(
        about = "Show export progress of every exported topic",
        after_help = "Examples:\n  danube cluster lakehouse status\n  danube cluster lakehouse status --output json"
    )]
    Status {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: plain)")]
        output: Option<String>,
    },
    #[command(
        about = "Remove all lakehouse settings and stop every export (exported data stays)",
        after_help = "Example:\n  danube cluster lakehouse reset --yes"
    )]
    Reset {
        #[arg(long, help = "Confirm the reset")]
        yes: bool,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum TopicLakehouseCommands {
    #[command(
        about = "Export a topic to the lakehouse (every partition of a partitioned topic)",
        long_about = "Export a topic to the lakehouse.\n\nThe broker that owns the topic converts its sealed segments to Parquet and\ncommits them to an Iceberg table named after the topic (or --table), in the\nIceberg namespace named after the Danube namespace. Needs shared-fs or\nobject-store cluster storage and a catalog (`danube cluster lakehouse catalog`).",
        after_help = "Examples:\n  danube topic lakehouse enable /default/orders\n  danube topic lakehouse enable /default/clicks --table web_clicks --partition hour",
        arg_required_else_help = true
    )]
    Enable {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, help = "Iceberg table name (default: the topic name)")]
        table: Option<String>,
        #[arg(long, value_parser = ["day", "hour", "none"], help = "Partitioning of a new table (default: cluster setting)")]
        partition: Option<String>,
    },
    #[command(
        about = "Stop exporting a topic (the table and its data stay)",
        after_help = "Example:\n  danube topic lakehouse disable /default/orders",
        arg_required_else_help = true
    )]
    Disable {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
    },
    #[command(
        about = "Show export progress of a topic: owner broker, exported and durable offsets",
        after_help = "Examples:\n  danube topic lakehouse status /default/orders\n  danube topic lakehouse status /default/orders --output json",
        arg_required_else_help = true
    )]
    Status {
        #[arg(help = "Topic name. Accepts '/ns/topic' or 'topic' with --namespace")]
        topic: String,
        #[arg(long, help = "Namespace (if topic provided without namespace)")]
        namespace: Option<String>,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: plain)")]
        output: Option<String>,
    },
}

pub(crate) async fn handle_cluster(
    client: &AdminGrpcClient,
    action: ClusterLakehouseCommands,
) -> Result<()> {
    match action {
        ClusterLakehouseCommands::Show { output } => {
            let resp = client.get_lakehouse_config().await?;
            print_config(&resp, output.is_some());
        }
        ClusterLakehouseCommands::Catalog {
            catalog_type,
            name,
            properties,
        } => {
            let properties = parse_properties(properties)?;
            let resp = client
                .update_lakehouse_config(UpdateLakehouseConfigRequest {
                    catalog: Some(LakehouseCatalog {
                        r#type: catalog_type.clone(),
                        name: name.unwrap_or_default(),
                        properties,
                    }),
                    ..Default::default()
                })
                .await?;
            println!("Lakehouse catalog set: {}", catalog_type);
            print_notes(&resp.notes);
        }
        ClusterLakehouseCommands::Set {
            partition,
            target_file_mb,
            flush_interval_seconds,
            poll_interval_seconds,
            output_prefix,
        } => {
            let resp = client
                .update_lakehouse_config(UpdateLakehouseConfigRequest {
                    partition,
                    target_file_mb,
                    flush_interval_seconds,
                    poll_interval_seconds,
                    output_prefix,
                    ..Default::default()
                })
                .await?;
            println!("Lakehouse settings updated");
            print_notes(&resp.notes);
        }
        ClusterLakehouseCommands::Status { output } => {
            let resp = client
                .get_lakehouse_status(LakehouseStatusRequest {
                    topic: String::new(),
                })
                .await?;
            print_status(&resp, output.is_some())?;
        }
        ClusterLakehouseCommands::Reset { yes } => {
            if !yes {
                return Err(anyhow!(
                    "this stops every lakehouse export; run again with --yes to confirm"
                ));
            }
            client
                .update_lakehouse_config(UpdateLakehouseConfigRequest {
                    reset: true,
                    ..Default::default()
                })
                .await?;
            println!("Lakehouse settings removed; exports stop within a few seconds");
        }
    }
    Ok(())
}

pub(crate) async fn handle_topic(
    client: &AdminGrpcClient,
    action: TopicLakehouseCommands,
    normalize: impl Fn(&str, Option<&str>) -> Result<String>,
) -> Result<()> {
    match action {
        TopicLakehouseCommands::Enable {
            topic,
            namespace,
            table,
            partition,
        } => {
            let topic = normalize(&topic, namespace.as_deref())?;
            let resp = client
                .update_lakehouse_config(UpdateLakehouseConfigRequest {
                    enable_topics: vec![LakehouseTopicExport {
                        topic: topic.clone(),
                        table: table.unwrap_or_default(),
                        partition,
                    }],
                    ..Default::default()
                })
                .await?;
            let table = exported_table(&resp, &topic).unwrap_or_default();
            println!("Lakehouse export enabled: {} -> table {}", topic, table);
            print_notes(&resp.notes);
        }
        TopicLakehouseCommands::Disable { topic, namespace } => {
            let topic = normalize(&topic, namespace.as_deref())?;
            client
                .update_lakehouse_config(UpdateLakehouseConfigRequest {
                    disable_topics: vec![topic.clone()],
                    ..Default::default()
                })
                .await?;
            println!("Lakehouse export disabled: {}", topic);
        }
        TopicLakehouseCommands::Status {
            topic,
            namespace,
            output,
        } => {
            let topic = normalize(&topic, namespace.as_deref())?;
            let resp = client
                .get_lakehouse_status(LakehouseStatusRequest { topic })
                .await?;
            print_status(&resp, output.is_some())?;
        }
    }
    Ok(())
}

fn parse_properties(pairs: Vec<String>) -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    for pair in pairs {
        let (k, v) = pair
            .split_once('=')
            .ok_or_else(|| anyhow!("invalid --property '{}'; expected KEY=VALUE", pair))?;
        map.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(map)
}

fn exported_table(resp: &LakehouseConfigResponse, topic: &str) -> Option<String> {
    let doc: serde_json::Value = serde_json::from_str(&resp.config_json).ok()?;
    doc["topics"][topic]["table"].as_str().map(str::to_string)
}

fn print_notes(notes: &[String]) {
    for n in notes {
        eprintln!("note: {}", n);
    }
}

fn print_config(resp: &LakehouseConfigResponse, json: bool) {
    if json {
        let doc = if resp.configured {
            serde_json::from_str(&resp.config_json).unwrap_or(serde_json::Value::Null)
        } else {
            serde_json::Value::Null
        };
        let out = serde_json::json!({
            "configured": resp.configured,
            "config": doc,
            "notes": resp.notes,
        });
        println!("{}", serde_json::to_string_pretty(&out).unwrap_or_default());
        return;
    }
    if !resp.configured {
        println!("Lakehouse export is not configured");
        println!("Start with: danube cluster lakehouse catalog --type rest --property uri=...");
    } else {
        let doc: serde_json::Value =
            serde_json::from_str(&resp.config_json).unwrap_or(serde_json::Value::Null);
        print!("{}", serde_yaml::to_string(&doc).unwrap_or_default());
    }
    print_notes(&resp.notes);
}

fn print_status(resp: &LakehouseStatusResponse, json: bool) -> Result<()> {
    if json {
        let topics: Vec<_> = resp
            .topics
            .iter()
            .map(|t| {
                serde_json::json!({
                    "topic": t.topic,
                    "table": t.table,
                    "broker_id": t.broker_id,
                    "exported_offset": t.exported_offset,
                    "durable_offset": t.durable_offset,
                    "lag": lag(t.exported_offset, t.durable_offset),
                    "note": t.note,
                })
            })
            .collect();
        let out = serde_json::json!({ "topics": topics, "notes": resp.notes });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    if resp.topics.is_empty() {
        println!("No exported topics");
    }
    for t in &resp.topics {
        let fmt = |o: Option<u64>| o.map_or("-".to_string(), |v| v.to_string());
        println!(
            "{}  table={}  broker={}  exported={}  durable={}  lag={}{}",
            t.topic,
            t.table,
            if t.broker_id.is_empty() {
                "-"
            } else {
                &t.broker_id
            },
            fmt(t.exported_offset),
            fmt(t.durable_offset),
            fmt(lag(t.exported_offset, t.durable_offset)),
            if t.note.is_empty() {
                String::new()
            } else {
                format!("  ({})", t.note)
            }
        );
    }
    print_notes(&resp.notes);
    Ok(())
}

/// Messages sealed but not yet exported.
fn lag(exported: Option<u64>, durable: Option<u64>) -> Option<u64> {
    match (exported, durable) {
        (_, None) => None,
        (None, Some(d)) => Some(d + 1),
        (Some(e), Some(d)) => Some(d.saturating_sub(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lag_counts_sealed_but_unexported_messages() {
        assert_eq!(lag(None, None), None);
        assert_eq!(lag(None, Some(9)), Some(10));
        assert_eq!(lag(Some(9), Some(9)), Some(0));
        assert_eq!(lag(Some(4), Some(9)), Some(5));
    }

    #[test]
    fn properties_parse_key_value_pairs() {
        let p = parse_properties(vec!["uri=http://x:8181".into(), "warehouse = w".into()]).unwrap();
        assert_eq!(p["uri"], "http://x:8181");
        assert_eq!(p["warehouse"], "w");
        assert!(parse_properties(vec!["oops".into()]).is_err());
    }
}
