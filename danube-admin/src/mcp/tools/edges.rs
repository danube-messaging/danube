//! Edge fleet tools (read-only): the same views as `danube edge list|status`.

use crate::cli::edges::{list_table, now_secs, status_text};
use crate::core::AdminGrpcClient;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub async fn list_edges(client: &Arc<AdminGrpcClient>) -> String {
    match client.list_edges().await {
        Ok(response) => format!(
            "{}\nAn edge is stale after {} s without a heartbeat (last seen is stored at most every 5 minutes).",
            list_table(&response.edges, now_secs()),
            response.stale_after_secs
        ),
        Err(e) => format!("Error listing edges: {e}"),
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct EdgeStatusParams {
    /// Edge name, as given to `danube up edge --name`. Use list_edges to discover names.
    /// Example: "plant-7"
    pub name: String,
}

pub async fn edge_status(client: &Arc<AdminGrpcClient>, params: EdgeStatusParams) -> String {
    match client.get_edge_status(&params.name).await {
        Ok(response) => status_text(
            &response.edge.unwrap_or_default(),
            &response.topics,
            now_secs(),
        ),
        Err(e) => format!("Error reading edge '{}': {e}", params.name),
    }
}
