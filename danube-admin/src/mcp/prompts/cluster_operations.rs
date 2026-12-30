//! Cluster operational workflow prompts
//!
//! Contains the cluster rebalance prompt — a safety-gated workflow
//! for redistributing topics with dry-run validation.

use rmcp::model::{
    GetPromptRequestParams, GetPromptResult, Prompt, PromptArgument, PromptMessage, Role,
};

/// Get cluster operational prompt definitions
pub fn prompts() -> Vec<Prompt> {
    vec![Prompt::new(
        "prepare_cluster_rebalance",
        Some("Safe workflow for rebalancing cluster load with dry-run validation and post-rebalance verification"),
        Some(vec![
            PromptArgument::new("max_moves")
                .with_description("Maximum number of topic moves to execute (optional, default: from config)")
                .with_required(false),
        ]),
    )
    .with_title("Prepare Cluster Rebalance")]
}

/// Try to get a cluster operational prompt by name
pub fn get_prompt(params: &GetPromptRequestParams) -> Option<GetPromptResult> {
    let args = params.arguments.as_ref();

    match params.name.as_str() {
        "prepare_cluster_rebalance" => {
            let max_moves = args
                .and_then(|a| a.get("max_moves"))
                .and_then(|v| v.as_str());

            Some(
                GetPromptResult::new(vec![PromptMessage::new_text(
                    Role::User,
                    build_rebalance_prompt(max_moves),
                )])
                .with_description("Prepare and execute cluster rebalance"),
            )
        }
        _ => None,
    }
}

fn build_rebalance_prompt(max_moves: Option<&str>) -> String {
    let max_moves_note = max_moves
        .map(|m| format!(" (limited to {} moves)", m))
        .unwrap_or_default();

    let max_moves_param = max_moves
        .map(|m| format!("\n- max_moves: {}", m))
        .unwrap_or_default();

    format!(
        r#"I need to rebalance the cluster load{max_moves_note}.

Please follow this safety workflow — each step has a gate condition:

## Step 1: Quorum Safety Check
Use `cluster_status` to verify:
- A leader is elected (leader_id ≠ 0)
- All expected voters are present
- Quorum tolerance: 3 voters = can lose 1, 5 voters = can lose 2

**ABORT if quorum is at risk (e.g., only 2 voters in a 3-node cluster).**

## Step 2: Pre-Rebalance Health Check
Use `health_check` to verify:
- All brokers active
- No critical issues
- No ongoing maintenance

**ABORT if health check shows critical issues.**

## Step 3: Check Current Balance
Use `get_cluster_balance`. The first lines are the advice of the load manager.

- "The cluster is balanced": stop here, there is nothing to do.
- A topic is too hot for any broker: moving it does not help. Recommend more partitions.
- A broker is not reporting: find out why first (`get_broker_metrics`, `list_brokers`).

**Only proceed if the advice says that moving topics helps.**

## Step 4: Dry Run (CRITICAL — never skip)
Use `trigger_rebalance` with:
- dry_run: true{max_moves_param}

This shows exactly the moves that would run, and the load variation before and after.

## Step 5: Review Proposed Moves
Analyze the dry run output:
- How many topics will move? Their clients reconnect.
- How much better is the load variation after?
- What do the warnings leave out?

Pinned topics never move. To keep a topic where it is, use `cluster_configure_load_manager` with `pin`.

**Present the plan and ask for explicit approval before proceeding.**

## Step 6: Execute Rebalance (only if approved)
Use `trigger_rebalance` with:
- dry_run: false{max_moves_param}

It runs in the background. Follow it with `rebalance_status`. `cancel_rebalance` stops it.

## Step 7: Post-Rebalance Verification
After rebalance completes:
1. `get_cluster_balance` — the advice says that the cluster is balanced
2. `get_cluster_metrics` — confirm message rates are stable
3. `health_check` — ensure no new issues

## Safety Notes
- **Clients reconnect**: each move is a short interruption for the clients of that topic
- **Pace**: the setting `pace` (slow, normal, fast) limits how many topics move at once
- **Gradual**: use max_moves to limit scope (e.g., max_moves=5 for a cautious first run)
- **One topic**: use `move_topic` to send one topic to a chosen broker"#,
    )
}
