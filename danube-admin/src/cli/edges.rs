//! `danube edge`: the edge nodes registered with a cluster.

use anyhow::Result;
use clap::{Args, Subcommand};
use danube_core::admin_proto::{EdgeSummary, EdgeTopicStatus};
use serde_json::json;

use crate::core::AdminGrpcClient;

#[derive(Debug, Args)]
#[command(
    about = "List, inspect and remove the edge nodes registered with this cluster",
    long_about = "List, inspect and remove the edge nodes registered with this cluster.\n\nAn edge registers when it starts and sends a heartbeat every 30 s. The cluster stores the\nlast heartbeat at most every 5 minutes, so an edge is shown as stale only after about 7\nminutes without one.\n\nExamples:\n  danube edge list\n  danube edge status plant-7\n  danube edge remove plant-7",
    subcommand_required = true,
    arg_required_else_help = true
)]
pub struct Edges {
    #[command(subcommand)]
    command: EdgeCommands,

    #[command(flatten)]
    pub client: crate::cli::ClientArgs,
}

#[derive(Debug, Subcommand)]
enum EdgeCommands {
    #[command(
        about = "List registered edges: online or stale, topics, config version",
        after_help = "Examples:
  danube edge list
  danube edge list --output json"
    )]
    List {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: table)")]
        output: Option<String>,
    },
    #[command(
        about = "Show one edge and the topics it registered, with their schemas",
        after_help = "Examples:
  danube edge status plant-7
  danube edge status plant-7 --output json

The replicated offset of each topic is on the edge itself: its metrics
edge_replicated_offset and edge_wal_head_offset (their difference is the backlog)."
    )]
    Status {
        #[arg(help = "Edge name (its --name)")]
        name: String,
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: text)")]
        output: Option<String>,
    },
    #[command(
        about = "Forget a decommissioned edge; its cloud topics and data are kept",
        after_help = "Examples:
  danube edge remove plant-7
  danube edge remove plant-7 --force

An online edge is refused without --force: a running edge registers again when it
restarts. The edge's cloud topics, their messages and the namespace are not touched;
delete them with `danube topic delete` and `danube namespace delete` if needed."
    )]
    Remove {
        #[arg(help = "Edge name")]
        name: String,
        #[arg(long, help = "Remove even if the edge is online")]
        force: bool,
    },
}

pub async fn handle(cmd: Edges) -> Result<()> {
    let conn = cmd.client.resolve()?;
    let client = AdminGrpcClient::connect(conn.grpc_config()).await?;

    match cmd.command {
        EdgeCommands::List { output } => {
            let response = client.list_edges().await?;
            if output.is_some() {
                let edges: Vec<_> = response.edges.iter().map(summary_json).collect();
                println!("{}", serde_json::to_string_pretty(&edges)?);
            } else {
                print!("{}", list_table(&response.edges, now_secs()));
            }
        }
        EdgeCommands::Status { name, output } => {
            let response = client.get_edge_status(&name).await?;
            let edge = response.edge.unwrap_or_default();
            if output.is_some() {
                let mut doc = summary_json(&edge);
                doc["topics"] = response.topics.iter().map(topic_json).collect();
                println!("{}", serde_json::to_string_pretty(&doc)?);
            } else {
                print!("{}", status_text(&edge, &response.topics, now_secs()));
            }
        }
        EdgeCommands::Remove { name, force } => {
            let response = client.remove_edge(&name, force).await?;
            if response.removed {
                println!("Edge '{name}' removed. Its cloud topics and data are kept.");
            } else {
                println!("Edge '{name}' was not registered.");
            }
        }
    }
    Ok(())
}

pub(crate) fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn state(edge: &EdgeSummary) -> &'static str {
    if edge.online {
        "online"
    } else {
        "stale"
    }
}

/// "42s ago", "6m ago", "3h ago", "2d ago".
fn ago(then: u64, now: u64) -> String {
    let secs = now.saturating_sub(then);
    match secs {
        0..=119 => format!("{secs}s ago"),
        120..=7_199 => format!("{}m ago", secs / 60),
        7_200..=172_799 => format!("{}h ago", secs / 3600),
        _ => format!("{}d ago", secs / 86_400),
    }
}

pub(crate) fn list_table(edges: &[EdgeSummary], now: u64) -> String {
    if edges.is_empty() {
        return "No edges registered.\n".to_string();
    }
    let width = edges.iter().map(|e| e.name.len()).max().unwrap_or(4).max(4);
    let mut out = format!(
        "{:<width$}  {:<7}  {:<10}  {:>6}  {:>7}\n",
        "NAME", "STATE", "LAST SEEN", "TOPICS", "CONFIG"
    );
    for e in edges {
        out.push_str(&format!(
            "{:<width$}  {:<7}  {:<10}  {:>6}  {:>7}\n",
            e.name,
            state(e),
            ago(e.last_heartbeat, now),
            e.topic_count,
            e.config_version
        ));
    }
    out
}

pub(crate) fn status_text(edge: &EdgeSummary, topics: &[EdgeTopicStatus], now: u64) -> String {
    let mut out = format!(
        "Edge {}: {} (last seen {}, registered {})\nConfig version: {}\nTopics: {}\n",
        edge.name,
        state(edge),
        ago(edge.last_heartbeat, now),
        ago(edge.registered_at, now),
        edge.config_version,
        topics.len()
    );
    for t in topics {
        let schema = match (&t.schema_subject, t.schema_version) {
            (Some(subject), Some(version)) => format!("schema {subject} v{version}"),
            (Some(subject), None) => format!("schema {subject} (not resolved)"),
            (None, _) => "no schema".to_string(),
        };
        out.push_str(&format!("  {}  {}\n", t.topic, schema));
    }
    out
}

fn summary_json(edge: &EdgeSummary) -> serde_json::Value {
    json!({
        "name": edge.name,
        "state": state(edge),
        "last_heartbeat": edge.last_heartbeat,
        "registered_at": edge.registered_at,
        "config_version": edge.config_version,
        "topic_count": edge.topic_count,
    })
}

fn topic_json(t: &EdgeTopicStatus) -> serde_json::Value {
    json!({
        "topic": t.topic,
        "schema_subject": t.schema_subject,
        "schema_version": t.schema_version,
        "schema_id": t.schema_id,
    })
}

#[cfg(test)]
#[path = "edges_test.rs"]
mod tests;
