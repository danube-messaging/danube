//! Data-directory safety: every data dir records the mode it was created in.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

use super::*;

// ─── Data-directory safety ──────────────────────────────────────────────────

/// Marker written at the root of every data directory recording the mode it
/// was initialised with, so a directory is never silently reused by another mode.
pub(crate) const NODE_MARKER_FILE: &str = "danube-node.json";

/// What we found in the data directory before starting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DataDirState {
    /// Nothing there yet: a new node identity will be created.
    Fresh,
    /// Previously initialised by the same mode: the node resumes.
    Existing,
    /// Holds Danube state from a version that predates the marker file.
    LegacyUnmarked,
}

/// Raft log subdirectory used by every mode (see `ServiceConfiguration`).
fn raft_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("raft")
}

fn dir_has_entries(path: &Path) -> bool {
    std::fs::read_dir(path)
        .map(|mut it| it.next().is_some())
        .unwrap_or(false)
}

/// Inspect `data_dir` and refuse to start if it belongs to a different mode.
pub(crate) fn inspect_data_dir(data_dir: &Path, mode: BrokerMode) -> Result<DataDirState> {
    let marker = data_dir.join(NODE_MARKER_FILE);
    if marker.exists() {
        let raw = std::fs::read_to_string(&marker)
            .with_context(|| format!("failed to read {}", marker.display()))?;
        let doc: serde_json::Value = serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse {}", marker.display()))?;
        let recorded = doc.get("mode").and_then(|v| v.as_str()).unwrap_or("");
        if recorded != mode.as_str() {
            bail!(
                "data directory {} was initialised by a `danube up {}` node; refusing to start it as `{}`.\n\
                 Reusing it would mix incompatible metadata. Either run `danube up {} --data-dir {}` \
                 or choose a different --data-dir.",
                data_dir.display(),
                recorded,
                mode.as_str(),
                recorded,
                data_dir.display()
            );
        }
        return Ok(DataDirState::Existing);
    }
    if dir_has_entries(&raft_dir(data_dir)) {
        return Ok(DataDirState::LegacyUnmarked);
    }
    Ok(DataDirState::Fresh)
}

/// Record the mode in the data directory (creating it if needed).
pub(crate) fn write_node_marker(data_dir: &Path, mode: BrokerMode) -> Result<()> {
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("failed to create data directory {}", data_dir.display()))?;
    let doc = serde_json::json!({
        "mode": mode.as_str(),
        "created_by": format!("danube {}", env!("CARGO_PKG_VERSION")),
    });
    let marker = data_dir.join(NODE_MARKER_FILE);
    std::fs::write(&marker, serde_json::to_vec_pretty(&doc)?)
        .with_context(|| format!("failed to write {}", marker.display()))
}
