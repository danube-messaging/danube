use anyhow::Result;
use clap::{Args, Subcommand};
use danube_core::admin_proto::{
    ActivateBrokerRequest, ClusterBalanceRequest, RebalanceRequest, UnloadBrokerRequest,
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
  danube broker unload --broker-id broker-123 --max-parallel 5
  danube broker unload --broker-id broker-123 --namespaces-include default --timeout-seconds 120
  danube broker unload --broker-id broker-123 --namespaces-exclude test
  danube broker unload --broker-id broker-123 --force   # local storage: reliable topics' data stays behind

Use Cases:
  - Graceful broker shutdown for maintenance
  - Rolling upgrades without downtime
  - Decommissioning brokers from the cluster"
    )]
    Unload {
        #[arg(long, required = true, help = "Target broker id")]
        broker_id: String,
        #[arg(long, default_value_t = 1, help = "Max topics to unload in parallel")]
        max_parallel: u32,
        #[arg(long, help = "Namespaces to include (repeatable)")]
        namespaces_include: Vec<String>,
        #[arg(long, help = "Namespaces to exclude (repeatable)")]
        namespaces_exclude: Vec<String>,
        #[arg(
            long,
            default_value_t = false,
            help = "Dry run: only list topics to be unloaded"
        )]
        dry_run: bool,
        #[arg(long, default_value_t = 60, help = "Per-topic timeout seconds")]
        timeout_seconds: u32,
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
        about = "Show cluster balance metrics and broker loads",
        after_help = "Examples:
  danube broker balance
  danube broker balance --output json

Metrics Explained:
  CV < 20%  = Well Balanced (optimal)
  CV 20-30% = Balanced (acceptable)
  CV 30-40% = Imbalanced (consider rebalancing)
  CV > 40%  = Severely Imbalanced (rebalancing recommended)

Coefficient of Variation (CV):
  Measures load distribution uniformity across brokers.
  Lower CV = more even distribution."
    )]
    Balance {
        #[arg(long, value_parser = ["json"], help = "Output format: json (default: table)")]
        output: Option<String>,
    },
    #[command(
        about = "Trigger manual cluster rebalancing",
        after_help = "Examples:
  danube broker rebalance --dry-run
  danube broker rebalance
  danube broker rebalance --max-moves 10
  danube broker rebalance --max-moves 5 --dry-run
  danube broker rebalance --force   # local storage: reliable topics' data stays behind

Workflow:
  1. Check current balance: danube broker balance
  2. Preview moves:         danube broker rebalance --dry-run
  3. Execute rebalancing:   danube broker rebalance
  4. Verify results:        danube broker balance

When to Use:
  - After adding/removing brokers
  - When CV > 30% (imbalanced cluster)
  - Before maintenance windows
  - To optimize resource utilization"
    )]
    Rebalance {
        #[arg(
            long,
            default_value_t = false,
            help = "Dry run: show proposed moves without executing"
        )]
        dry_run: bool,
        #[arg(long, help = "Maximum number of topic moves to execute")]
        max_moves: Option<u32>,
        #[arg(
            long,
            help = "Rebalance even if reliable topics' stored messages stay behind (local storage)"
        )]
        force: bool,
    },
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
            max_parallel,
            namespaces_include,
            namespaces_exclude,
            dry_run,
            timeout_seconds,
            force,
        } => {
            let request = UnloadBrokerRequest {
                broker_id,
                max_parallel,
                namespaces_include,
                namespaces_exclude,
                dry_run,
                timeout_seconds,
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
                let serializable = serde_json::json!({
                    "coefficient_of_variation": balance.coefficient_of_variation,
                    "mean_load": balance.mean_load,
                    "max_load": balance.max_load,
                    "min_load": balance.min_load,
                    "std_deviation": balance.std_deviation,
                    "broker_count": balance.broker_count,
                    "brokers": balance.brokers.iter().map(|b| serde_json::json!({
                        "broker_id": b.broker_id,
                        "load": b.load,
                        "topic_count": b.topic_count,
                        "is_overloaded": b.is_overloaded,
                        "is_underloaded": b.is_underloaded,
                    })).collect::<Vec<_>>(),
                });
                println!("{}", serde_json::to_string_pretty(&serializable)?);
            } else {
                // Determine cluster status
                let cv_percent = balance.coefficient_of_variation * 100.0;
                let status = if cv_percent < 20.0 {
                    "✅ Well Balanced"
                } else if cv_percent < 30.0 {
                    "✅ Balanced"
                } else if cv_percent < 40.0 {
                    "⚠️  Imbalanced"
                } else {
                    "❌ Severely Imbalanced"
                };

                println!("\n╔══════════════════════════════════════════════════════════╗");
                println!("║           Cluster Balance Report                       ║");
                println!("╚══════════════════════════════════════════════════════════╝");
                println!();
                println!("Status:                    {}", status);
                println!("Coefficient of Variation:  {:.2}%", cv_percent);
                println!("Assignment Strategy:       {}", balance.assignment_strategy);
                println!();
                println!("Interpretation Guide:");
                println!("  < 20%  = ✅ Well Balanced");
                println!("  20-30% = ✅ Balanced");
                println!("  30-40% = ⚠️  Imbalanced");
                println!("  > 40%  = ❌ Severely Imbalanced");
                println!();
                println!("Load Statistics:");
                println!("  Mean Load:       {:.2}", balance.mean_load);
                println!("  Max Load:        {:.2}", balance.max_load);
                println!("  Min Load:        {:.2}", balance.min_load);
                println!("  Std Deviation:   {:.2}", balance.std_deviation);
                println!("  Broker Count:    {}", balance.broker_count);
                println!();

                if !balance.brokers.is_empty() {
                    println!("Broker Details:");
                    println!(
                        "{:<15} {:<10} {:<10} {:<15}",
                        "BROKER ID", "LOAD", "TOPICS", "STATUS"
                    );
                    println!("{}", "-".repeat(50));

                    for broker in &balance.brokers {
                        let status = if broker.is_overloaded {
                            "Overloaded"
                        } else if broker.is_underloaded {
                            "Underloaded"
                        } else {
                            "Normal"
                        };

                        println!(
                            "{:<15} {:<10.1} {:<10} {:<15}",
                            broker.broker_id, broker.load, broker.topic_count, status
                        );
                    }
                }

                if cv_percent >= 30.0 {
                    println!();
                    println!(
                        "💡 Recommendation: Run 'danube broker rebalance' to balance the cluster"
                    );
                }
            }
        }

        BrokersCommands::Rebalance {
            dry_run,
            max_moves,
            force,
        } => {
            let request = RebalanceRequest {
                dry_run,
                max_moves,
                force,
            };
            let result = client.trigger_rebalance(request).await?;
            for w in &result.warnings {
                eprintln!("warning: {}", w);
            }

            if !result.success {
                eprintln!("❌ Rebalancing failed: {}", result.error_message);
                return Ok(());
            }

            if dry_run {
                println!("\n╔══════════════════════════════════════════════════════════╗");
                println!("║         Dry Run - Proposed Rebalancing Moves            ║");
                println!("╚══════════════════════════════════════════════════════════╝");
                println!();

                if result.proposed_moves.is_empty() {
                    if result.error_message.is_empty() {
                        println!("✅ Cluster is balanced - no moves needed");
                    } else {
                        println!("ℹ️  {}", result.error_message);
                    }
                } else {
                    println!("Would move {} topic(s):", result.proposed_moves.len());
                    println!();

                    for (i, mv) in result.proposed_moves.iter().enumerate() {
                        println!("  {}. {}", i + 1, mv.topic_name);
                        println!(
                            "     From: Broker {} → To: Broker {}",
                            mv.from_broker, mv.to_broker
                        );
                        println!("     Estimated load: {:.2}", mv.estimated_load);
                        println!("     Reason: {}", mv.reason);
                        println!();
                    }

                    println!("💡 Run without --dry-run to execute these moves");
                }
            } else {
                println!("\n╔══════════════════════════════════════════════════════════╗");
                println!("║         Cluster Rebalancing Triggered                   ║");
                println!("╚══════════════════════════════════════════════════════════╝");
                println!();

                if result.moves_executed == 0 {
                    if result.error_message.is_empty() {
                        println!("✅ Cluster is already balanced - no action needed");
                    } else {
                        println!("ℹ️  {}", result.error_message);
                    }
                } else {
                    // Check if rebalancing is running in background
                    let is_background = result.error_message.contains("background");

                    if is_background {
                        println!("🔄 Rebalancing Started in Background!");
                        println!();
                        println!("  The cluster will be rebalanced automatically.");
                        println!("  Check broker logs for progress.");
                    } else {
                        println!("✅ Rebalancing Complete!");
                    }
                    println!();

                    if !result.proposed_moves.is_empty() {
                        println!("First move initiated:");
                        for mv in &result.proposed_moves {
                            println!(
                                "  → {} (Broker {} → Broker {})",
                                mv.topic_name, mv.from_broker, mv.to_broker
                            );
                        }
                    }

                    println!();
                    println!("💡 Run 'danube broker balance' to verify cluster state");
                }
            }
        }
    }

    Ok(())
}
