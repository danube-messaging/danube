use anyhow::Result;
use clap::{Args, Subcommand};
use danube_core::admin_proto::{
    ActivateBrokerRequest, ClusterBalanceRequest, ClusterBalanceResponse, RebalanceRequest,
    RebalanceResponse, RebalanceStatusResponse, UnloadBrokerRequest,
};

use crate::core::AdminGrpcClient;

#[derive(Debug, Args)]
#[command(
    about = "Inspect and operate brokers (list, leader, unload, activate, balance)",
    long_about = "Inspect and operate the brokers of the Danube cluster.\n\nCommon examples:\n  danube broker list\n  danube broker leader\n  danube broker unload --broker-id broker-123 --dry-run\n  danube broker balance\n  danube broker rebalance --dry-run",
    subcommand_required = true,
    arg_required_else_help = true
)]
pub struct Brokers {
    #[command(subcommand)]
    command: BrokersCommands,

    #[command(flatten)]
    pub client: crate::cli::ClientArgs,
}

#[derive(Debug, Subcommand)]
enum BrokersCommands {
    #[command(
        about = "List all active brokers in the cluster",
        after_help = "Examples:
  danube broker list
  danube broker list --output json"
    )]
    List {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: table)")]
        output: Option<String>,
    },
    #[command(
        about = "List the cluster leader broker",
        after_help = "Examples:
  danube broker leader"
    )]
    Leader,
    #[command(
        about = "List all namespaces in the cluster",
        after_help = "Examples:
  danube broker namespaces
  danube broker namespaces --output json"
    )]
    Namespaces {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: table)")]
        output: Option<String>,
    },
    #[command(
        about = "Unload a broker by migrating all hosted topics off it",
        after_help = "Examples:
  danube broker unload --broker-id broker-123
  danube broker unload --broker-id broker-123 --dry-run
  danube broker unload --broker-id broker-123 --force   # local storage: reliable topics' data stays behind

Use Cases:
  - Graceful broker shutdown for maintenance
  - Rolling upgrades without downtime
  - Decommissioning brokers from the cluster

The broker stays drained, also after a restart, until `danube broker activate`.
To move one topic, use `danube topic move`."
    )]
    Unload {
        #[arg(long, required = true, help = "Target broker id")]
        broker_id: String,
        #[arg(
            long,
            default_value_t = false,
            help = "Dry run: only list topics to be unloaded"
        )]
        dry_run: bool,
        #[arg(
            long,
            help = "Unload even if reliable topics' stored messages stay behind (local storage)"
        )]
        force: bool,
    },
    #[command(
        about = "Activate a broker (set state to active)",
        after_help = "Examples:
  danube broker activate --broker-id broker-123
  danube broker activate --broker-id broker-123 --reason 'Maintenance complete'

Use Cases:
  - Re-enable broker after maintenance
  - Bring broker back into topic assignment rotation
  - Resume normal cluster operations"
    )]
    Activate {
        #[arg(long, help = "Target broker id")]
        broker_id: String,
        #[arg(
            long,
            default_value = "admin_activate",
            help = "Reason for auditability"
        )]
        reason: String,
    },
    #[command(
        about = "Show the load of each broker, the busiest topics, and what to do",
        after_help = "Examples:
  danube broker balance
  danube broker balance --output json

LOAD is the traffic of the topics: 1.0 is about 1 MB/s. An idle topic counts 0.01.
The load variation is the standard deviation divided by the mean: 0% is even."
    )]
    Balance {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: table)")]
        output: Option<String>,
    },
    #[command(
        about = "Even out the load of the brokers, or follow a running rebalance",
        after_help = "Examples:
  danube broker rebalance --dry-run        # show the plan, move nothing
  danube broker rebalance                  # run it in the background
  danube broker rebalance --max-moves 10
  danube broker rebalance --force          # local storage: also move reliable topics
  danube broker rebalance status
  danube broker rebalance cancel",
        args_conflicts_with_subcommands = true
    )]
    Rebalance {
        #[command(subcommand)]
        action: Option<RebalanceAction>,
        #[arg(long, help = "Show the plan without moving anything")]
        dry_run: bool,
        #[arg(long, help = "Move at most this many topics")]
        max_moves: Option<u32>,
        #[arg(
            long,
            help = "Also move reliable topics whose stored messages stay behind (local storage)"
        )]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
enum RebalanceAction {
    #[command(about = "Show the current rebalance, or the last one")]
    Status {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: text)")]
        output: Option<String>,
    },
    #[command(about = "Stop the current rebalance (moves that have started still finish)")]
    Cancel,
}

pub async fn handle(cmd: Brokers) -> Result<()> {
    let conn = cmd.client.resolve()?;
    let client = AdminGrpcClient::connect(conn.grpc_config()).await?;

    match cmd.command {
        // List active brokers of the cluster
        BrokersCommands::List { output } => {
            let response = client.list_brokers().await?;
            let brokers = response.brokers;

            if matches!(output.as_deref(), Some("json")) {
                let serializable: Vec<serde_json::Value> = brokers
                    .iter()
                    .map(|b| {
                        serde_json::json!({
                            "broker_id": b.broker_id,
                            "broker_status": b.broker_status,
                            "broker_addr": b.broker_addr,
                            "broker_role": b.broker_role,
                            "admin_addr": b.admin_addr,
                            "metrics_addr": b.metrics_addr,
                        })
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&serializable)?);
            } else {
                // Simple formatted output
                println!(
                    "{:<15} {:<15} {:<25} {:<15} {:<25} {:<25}",
                    "BROKER ID", "STATUS", "ADDRESS", "ROLE", "ADMIN ADDR", "METRICS ADDR"
                );
                println!("{}", "-".repeat(125));

                for broker in brokers {
                    println!(
                        "{:<15} {:<15} {:<25} {:<15} {:<25} {:<25}",
                        broker.broker_id,
                        broker.broker_status,
                        broker.broker_addr,
                        broker.broker_role,
                        broker.admin_addr,
                        broker.metrics_addr
                    );
                }
            }
        }

        // Get the information of the leader broker
        BrokersCommands::Leader => {
            let response = client.get_leader().await?;
            println!("Leader Broker: {:?}", response.leader);
        }

        // List namespaces part of the cluster
        BrokersCommands::Namespaces { output } => {
            let response = client.list_namespaces().await?;
            let namespaces = response.namespaces;

            if matches!(output.as_deref(), Some("json")) {
                let serializable: Vec<serde_json::Value> =
                    namespaces.iter().map(|n| serde_json::json!(n)).collect();
                println!("{}", serde_json::to_string_pretty(&serializable)?);
            } else {
                for namespace in namespaces {
                    println!("Namespace: {}", namespace);
                }
            }
        }

        BrokersCommands::Unload {
            broker_id,
            dry_run,
            force,
        } => {
            let request = UnloadBrokerRequest {
                broker_id,
                dry_run,
                force,
            };
            let resp = client.unload_broker(request).await?;
            for w in &resp.warnings {
                eprintln!("warning: {}", w);
            }
            println!(
                "UnloadBroker started={} total={} succeeded={} failed={} pending={}",
                resp.started, resp.total, resp.succeeded, resp.failed, resp.pending
            );
            if !resp.failed_topics.is_empty() {
                eprintln!("Failed topics:");
                for t in resp.failed_topics {
                    eprintln!("  {}", t);
                }
            }
        }

        BrokersCommands::Activate { broker_id, reason } => {
            let req = ActivateBrokerRequest { broker_id, reason };
            let resp = client.activate_broker(req).await?;
            println!("ActivateBroker success={}", resp.success);
        }

        BrokersCommands::Balance { output } => {
            let balance = client.get_cluster_balance(ClusterBalanceRequest {}).await?;

            if matches!(output.as_deref(), Some("json")) {
                println!("{}", balance_json(&balance)?);
            } else {
                print_balance(&balance);
            }
        }

        BrokersCommands::Rebalance {
            action: Some(RebalanceAction::Status { output }),
            ..
        } => {
            let status = client.rebalance_status().await?;
            if matches!(output.as_deref(), Some("json")) {
                println!("{}", status_json(&status)?);
            } else {
                print_status(&status);
            }
        }

        BrokersCommands::Rebalance {
            action: Some(RebalanceAction::Cancel),
            ..
        } => {
            if client.cancel_rebalance().await?.cancelled {
                println!("Cancelled. Moves that have started still finish.");
            } else {
                println!("No rebalance is running.");
            }
        }

        BrokersCommands::Rebalance {
            action: None,
            dry_run,
            max_moves,
            force,
        } => {
            let request = RebalanceRequest {
                dry_run,
                max_moves,
                force,
            };
            print_rebalance(&client.trigger_rebalance(request).await?);
        }
    }

    Ok(())
}

fn print_balance(balance: &ClusterBalanceResponse) {
    for line in &balance.advice {
        println!("{line}");
    }
    println!();
    println!(
        "Load variation: {:.1}%   Mode: {}   Pace: {}",
        balance.coefficient_of_variation * 100.0,
        balance.mode,
        balance.pace
    );
    println!();
    println!(
        "{:<21} {:<10} {:>8} {:>8} {:>6} {:>6}  {}",
        "BROKER ID", "STATUS", "TOPICS", "LOAD", "CPU", "MEMORY", ""
    );
    let percent = |value: Option<f64>| value.map_or("-".to_string(), |v| format!("{v:.0}%"));
    for broker in &balance.brokers {
        let note = match (
            broker.reporting,
            broker.is_overloaded,
            broker.is_underloaded,
        ) {
            (false, _, _) => "not reporting",
            (_, true, _) => "overloaded",
            (_, _, true) => "underloaded",
            _ => "",
        };
        println!(
            "{:<21} {:<10} {:>8} {:>8.2} {:>6} {:>6}  {}",
            broker.broker_id,
            broker.status,
            broker.topic_count,
            broker.load,
            percent(broker.cpu_percent),
            percent(broker.memory_percent),
            note
        );
        for topic in &broker.top_topics {
            println!("  {}  (load {:.2})", topic.topic_name, topic.load);
        }
    }
}

fn balance_json(balance: &ClusterBalanceResponse) -> Result<String> {
    let brokers = balance.brokers.iter().map(|b| {
        serde_json::json!({
            "broker_id": b.broker_id,
            "status": b.status,
            "reporting": b.reporting,
            "load": b.load,
            "topic_count": b.topic_count,
            "cpu_percent": b.cpu_percent,
            "memory_percent": b.memory_percent,
            "is_overloaded": b.is_overloaded,
            "is_underloaded": b.is_underloaded,
            "top_topics": b.top_topics.iter().map(|t| serde_json::json!({
                "topic_name": t.topic_name,
                "load": t.load,
            })).collect::<Vec<_>>(),
        })
    });
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "balanced": balance.balanced,
        "advice": balance.advice,
        "mode": balance.mode,
        "pace": balance.pace,
        "coefficient_of_variation": balance.coefficient_of_variation,
        "mean_load": balance.mean_load,
        "max_load": balance.max_load,
        "min_load": balance.min_load,
        "std_deviation": balance.std_deviation,
        "broker_count": balance.broker_count,
        "brokers": brokers.collect::<Vec<_>>(),
    }))?)
}

fn print_rebalance(result: &RebalanceResponse) {
    for warning in &result.warnings {
        eprintln!("warning: {warning}");
    }
    println!("{}", result.message);
    if result.proposed_moves.is_empty() {
        return;
    }

    println!();
    println!("{} topic(s) to move:", result.proposed_moves.len());
    for mv in &result.proposed_moves {
        println!(
            "  {}  {} -> {}  (load {:.2})",
            mv.topic_name, mv.from_broker, mv.to_broker, mv.estimated_load
        );
    }
    println!();
    println!(
        "Load variation (CV): {:.1}% now, {:.1}% after",
        result.variation_before * 100.0,
        result.variation_after * 100.0
    );
    if result.started {
        println!("Follow it with: danube broker rebalance status");
    } else {
        println!("Run without --dry-run to move them");
    }
}

fn print_status(status: &RebalanceStatusResponse) {
    if status.trigger.is_empty() {
        println!("{}", status.message);
        return;
    }
    println!("Rebalance ({}): {}", status.trigger, status.message);
    println!("  Moved:        {} of {}", status.moved, status.planned);
    println!("  In progress:  {}", status.in_progress);
    println!("  Skipped:      {}", status.skipped);
}

fn status_json(status: &RebalanceStatusResponse) -> Result<String> {
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "running": status.running,
        "trigger": status.trigger,
        "planned": status.planned,
        "in_progress": status.in_progress,
        "moved": status.moved,
        "skipped": status.skipped,
        "started_at": status.started_at,
        "finished_at": status.finished_at,
        "message": status.message,
    }))?)
}
