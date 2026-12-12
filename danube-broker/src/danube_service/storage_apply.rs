//! Applying the cluster storage setting (`/cluster/config/storage`) on this broker.
//!
//! The admin node that receives `danube cluster storage ...` applies the setting itself
//! and rejects the command if that fails. Every other broker applies it from Raft: at
//! startup and through the `/cluster/config` watcher. Applying can fail for reasons
//! that pass (object store not reachable yet, throttling, a network blip). Before, a
//! failure was only logged and the broker kept its previous storage (usually local)
//! until restarted, so it neither tiered nor exported its topics.
//!
//! [`StorageConfigApplier`] retries a failed setting with backoff until it succeeds or a
//! newer setting replaces it, and publishes each broker's state at
//! `/cluster/storage_status/{broker_id}` (written only when the state changes), shown
//! by `danube cluster storage show`.

use std::collections::HashMap;
use std::time::Duration;

use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_persistent_storage::StorageFactory;
use serde_json::Value;
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::metadata_storage::MetadataStorage;

/// Raft prefix of the per-broker storage status documents.
pub(crate) const STORAGE_STATUS_PREFIX: &str = "/cluster/storage_status";

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ApplyError {
    /// The stored document is wrong; retrying cannot help.
    Invalid(String),
    /// Applying failed (for example the object store probe); worth retrying.
    Failed(String),
}

/// Short description of the storage a document asks for, for logs and status.
pub(crate) fn describe(val: &Value) -> String {
    let field = |k: &str| val.get(k).and_then(|v| v.as_str()).unwrap_or("");
    match field("mode").trim().to_ascii_lowercase().as_str() {
        "local" => "local".to_string(),
        "shared_fs" => format!("shared_fs {}", field("root")),
        "object_store" | "" => format!("object_store {} {}", field("backend"), field("root")),
        other => other.to_string(),
    }
}

/// Applies one stored storage document to `factory`, once.
pub(crate) async fn try_apply(factory: &StorageFactory, val: &Value) -> Result<(), ApplyError> {
    let mode = val
        .get("mode")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase());

    match mode.as_deref() {
        Some("local") => {
            return factory
                .configure_local_storage(true)
                .map_err(|e| ApplyError::Failed(e.to_string()));
        }
        Some("shared_fs") => {
            let Some(root) = val.get("root").and_then(|v| v.as_str()) else {
                return Err(ApplyError::Invalid("shared_fs without 'root'".into()));
            };
            let cfg = danube_persistent_storage::SharedFsConfig {
                root: root.to_string(),
            };
            return factory
                .configure_shared_fs(cfg, true)
                .map_err(|e| ApplyError::Failed(e.to_string()));
        }
        Some("object_store") | None => {}
        Some(other) => return Err(ApplyError::Invalid(format!("unknown mode '{other}'"))),
    }

    let Some(backend) = val.get("backend").and_then(|v| v.as_str()) else {
        return Err(ApplyError::Invalid("object_store without 'backend'".into()));
    };
    let Some(root) = val.get("root").and_then(|v| v.as_str()) else {
        return Err(ApplyError::Invalid("object_store without 'root'".into()));
    };
    let options: HashMap<String, String> = val
        .get("options")
        .and_then(|v| v.as_object())
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default();
    let cfg =
        crate::admin::desired_state::build_object_store_config(backend, root.to_string(), options)
            .map_err(|e| ApplyError::Invalid(e.to_string()))?;
    factory
        .configure_object_store(cfg, true)
        .await
        .map_err(|e| ApplyError::Failed(e.to_string()))
}

/// Delay before retry `attempt` (1-based): doubles from `initial`, capped at `max`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Backoff {
    pub(crate) initial: Duration,
    pub(crate) max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(30),
        }
    }
}

impl Backoff {
    fn delay(&self, attempt: u32) -> Duration {
        let factor = 1u32
            .checked_shl(attempt.saturating_sub(1))
            .unwrap_or(u32::MAX);
        self.initial.saturating_mul(factor).min(self.max)
    }
}

/// Publishes this broker's storage state to Raft.
#[derive(Clone)]
pub(crate) struct StatusReporter {
    store: MetadataStorage,
    broker_id: u64,
}

impl StatusReporter {
    pub(crate) fn new(store: MetadataStorage, broker_id: u64) -> Self {
        Self { store, broker_id }
    }

    async fn report(&self, desired: &str, applied: bool, error: Option<&str>, attempts: u32) {
        let doc = serde_json::json!({
            "desired": desired,
            "applied": applied,
            "error": error,
            "attempts": attempts,
            "updated_at_ms": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
        });
        let key = format!("{STORAGE_STATUS_PREFIX}/{}", self.broker_id);
        if let Err(e) = self.store.put(&key, doc, MetaOptions::None).await {
            debug!(error = %e, "could not publish storage status");
        }
    }
}

/// A setting waiting for the background task, with the attempts already made.
#[derive(Debug, Clone)]
struct Pending {
    val: Value,
    /// Attempts already made (the startup attempt counts): the task waits the
    /// backoff for this many before its next try.
    attempts: u32,
    /// Error already reported, so the same one is not written to Raft again.
    last_error: Option<String>,
}

/// Applies storage settings on this broker, retrying failures in the background.
#[derive(Clone)]
pub(crate) struct StorageConfigApplier {
    tx: watch::Sender<Option<Pending>>,
    factory: StorageFactory,
    reporter: StatusReporter,
}

impl StorageConfigApplier {
    /// Starts the background task. It stops when every handle is dropped.
    pub(crate) fn spawn(
        factory: StorageFactory,
        reporter: StatusReporter,
        backoff: Backoff,
    ) -> Self {
        let (tx, rx) = watch::channel(None);
        tokio::spawn(run(rx, factory.clone(), reporter.clone(), backoff));
        Self {
            tx,
            factory,
            reporter,
        }
    }

    /// Startup: applies `val` now, so topics load with the right storage when it
    /// works. A failure that may pass is handed to the background retry.
    pub(crate) async fn apply_now(&self, val: Value) {
        let desired = describe(&val);
        match try_apply(&self.factory, &val).await {
            Ok(()) => {
                info!(storage = %desired, "reconciled cluster storage configuration");
                self.reporter.report(&desired, true, None, 1).await;
            }
            Err(ApplyError::Invalid(e)) => {
                warn!(error = %e, storage = %desired, "ignoring invalid /cluster/config/storage");
                self.reporter.report(&desired, false, Some(&e), 1).await;
            }
            Err(ApplyError::Failed(e)) => {
                warn!(error = %e, storage = %desired, "failed to apply cluster storage config, retrying in the background");
                self.reporter.report(&desired, false, Some(&e), 1).await;
                // Continue from this attempt: wait the backoff first, keep counting.
                self.tx.send_replace(Some(Pending {
                    val,
                    attempts: 1,
                    last_error: Some(e),
                }));
            }
        }
    }

    /// Records the default (no stored setting): local storage.
    pub(crate) async fn report_default(&self) {
        self.reporter.report("local", true, None, 0).await;
    }

    /// Applies `val` in the background (a newer value replaces an older one).
    pub(crate) fn submit(&self, val: Value) {
        self.tx.send_replace(Some(Pending {
            val,
            attempts: 0,
            last_error: None,
        }));
    }
}

async fn run(
    mut rx: watch::Receiver<Option<Pending>>,
    factory: StorageFactory,
    reporter: StatusReporter,
    backoff: Backoff,
) {
    while rx.changed().await.is_ok() {
        let Some(pending) = rx.borrow_and_update().clone() else {
            continue;
        };
        apply_with_retry(&mut rx, &factory, &reporter, pending, backoff).await;
    }
}

/// Retries `val` until it is applied, found invalid, or replaced by a newer value
/// (then the caller's loop picks the newer one up).
async fn apply_with_retry(
    rx: &mut watch::Receiver<Option<Pending>>,
    factory: &StorageFactory,
    reporter: &StatusReporter,
    pending: Pending,
    backoff: Backoff,
) {
    let Pending {
        val,
        mut attempts,
        mut last_error,
    } = pending;
    let desired = describe(&val);
    loop {
        if attempts > 0 {
            let delay = backoff.delay(attempts);
            debug!(storage = %desired, attempts, retry_in = ?delay, "retrying cluster storage config");
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                changed = rx.changed() => {
                    if changed.is_ok() {
                        // A newer setting arrived: let the caller apply it instead.
                        rx.mark_changed();
                    }
                    return;
                }
            }
        }
        attempts += 1;
        match try_apply(factory, &val).await {
            Ok(()) => {
                info!(storage = %desired, attempts, "reconciled cluster storage configuration");
                reporter.report(&desired, true, None, attempts).await;
                return;
            }
            Err(ApplyError::Invalid(e)) => {
                warn!(error = %e, storage = %desired, "ignoring invalid /cluster/config/storage");
                reporter.report(&desired, false, Some(&e), attempts).await;
                return;
            }
            Err(ApplyError::Failed(e)) => {
                if last_error.as_deref() != Some(e.as_str()) {
                    warn!(error = %e, storage = %desired, attempts, "failed to apply cluster storage config, will retry");
                    reporter.report(&desired, false, Some(&e), attempts).await;
                    last_error = Some(e);
                }
            }
        }
    }
}

/// Removes a broker's storage status (the broker left the cluster).
pub(crate) async fn forget_broker(store: &impl MetadataStore, broker_id: u64) {
    let key = format!("{STORAGE_STATUS_PREFIX}/{broker_id}");
    if let Err(e) = store.delete(&key).await {
        debug!(broker_id, error = %e, "could not remove storage status");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use danube_core::metadata::MemoryStore;
    use danube_persistent_storage::wal::WalConfig;
    use danube_persistent_storage::StorageFactoryConfig;
    use std::sync::Arc;

    fn fast() -> Backoff {
        Backoff {
            initial: Duration::from_millis(20),
            max: Duration::from_millis(50),
        }
    }

    async fn setup() -> (
        tempfile::TempDir,
        MemoryStore,
        StorageFactory,
        StatusReporter,
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let mem = MemoryStore::new().await.unwrap();
        let factory = StorageFactory::new(
            StorageFactoryConfig::local(
                WalConfig {
                    dir: Some(tmp.path().join("wal")),
                    ..Default::default()
                },
                "/danube",
                None,
            ),
            Arc::new(mem.clone()),
        );
        let reporter = StatusReporter::new(MetadataStorage::InMemory(mem.clone()), 7);
        (tmp, mem, factory, reporter)
    }

    async fn status(mem: &MemoryStore) -> Value {
        mem.get("/cluster/storage_status/7", MetaOptions::None)
            .await
            .unwrap()
            .expect("status written")
    }

    async fn wait_until(mut f: impl FnMut() -> bool) -> bool {
        for _ in 0..200 {
            if f() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let b = Backoff {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(30),
        };
        let delays: Vec<u64> = (1..=7).map(|a| b.delay(a).as_secs()).collect();
        assert_eq!(delays, vec![1, 2, 4, 8, 16, 30, 30]);
        assert_eq!(b.delay(200), Duration::from_secs(30));
    }

    /// A setting that fails at first (the shared folder cannot be created yet) is
    /// applied once the problem goes away, without a restart.
    #[tokio::test]
    async fn failed_setting_is_retried_until_it_applies() {
        let (tmp, mem, factory, reporter) = setup().await;
        // A plain file where the shared root's parent should be: creating it fails.
        let blocker = tmp.path().join("blocked");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let root = blocker.join("shared");
        let val = serde_json::json!({ "mode": "shared_fs", "root": root.to_string_lossy() });

        let applier = StorageConfigApplier::spawn(factory.clone(), reporter, fast());
        applier.apply_now(val).await;
        assert!(!factory.has_shared_storage());
        let st = status(&mem).await;
        assert_eq!(st["applied"], false);
        assert!(st["error"].as_str().is_some());

        std::fs::remove_file(&blocker).unwrap();
        assert!(
            wait_until(|| factory.has_shared_storage()).await,
            "setting was not retried"
        );
        let mem2 = mem.clone();
        let mut applied = false;
        for _ in 0..100 {
            if status(&mem2).await["applied"] == true {
                applied = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(applied, "status not updated after the retry succeeded");
    }

    /// A newer setting replaces one that is still failing.
    #[tokio::test]
    async fn newer_setting_replaces_a_failing_one() {
        let (tmp, mem, factory, reporter) = setup().await;
        let blocker = tmp.path().join("blocked");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let bad =
            serde_json::json!({ "mode": "shared_fs", "root": blocker.join("x").to_string_lossy() });
        let good_root = tmp.path().join("good");
        let good = serde_json::json!({ "mode": "shared_fs", "root": good_root.to_string_lossy() });

        let applier = StorageConfigApplier::spawn(factory.clone(), reporter, fast());
        applier.submit(bad);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!factory.has_shared_storage());

        applier.submit(good);
        assert!(wait_until(|| factory.has_shared_storage()).await);
        let mut ok = false;
        for _ in 0..100 {
            let st = status(&mem).await;
            if st["applied"] == true && st["desired"].as_str().unwrap().contains("good") {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ok, "status should show the newer setting applied");
        // The old, failing setting is not retried any more.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(status(&mem).await["desired"]
            .as_str()
            .unwrap()
            .contains("good"));
    }

    /// After a failed startup attempt the background task waits the backoff before
    /// trying again and keeps counting, instead of retrying at once as attempt 1.
    #[tokio::test]
    async fn retry_after_startup_failure_waits_and_keeps_counting() {
        let (tmp, mem, factory, reporter) = setup().await;
        let blocker = tmp.path().join("blocked");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let root = blocker.join("shared");
        let val = serde_json::json!({ "mode": "shared_fs", "root": root.to_string_lossy() });
        let slow = Backoff {
            initial: Duration::from_millis(300),
            max: Duration::from_millis(300),
        };

        let applier = StorageConfigApplier::spawn(factory.clone(), reporter, slow);
        applier.apply_now(val).await;
        let first = status(&mem).await;
        assert_eq!(first["attempts"], 1);
        // Unblock right away: an immediate retry would apply it within a few ms.
        std::fs::remove_file(&blocker).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!factory.has_shared_storage(), "retried before the backoff");
        assert_eq!(
            status(&mem).await,
            first,
            "status rewritten without a new result"
        );

        assert!(wait_until(|| factory.has_shared_storage()).await);
        let mut done = Value::Null;
        for _ in 0..100 {
            done = status(&mem).await;
            if done["applied"] == true {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(done["applied"], true);
        assert_eq!(done["attempts"], 2);
    }

    #[tokio::test]
    async fn forget_broker_removes_its_status() {
        let (_tmp, mem, factory, reporter) = setup().await;
        let applier = StorageConfigApplier::spawn(factory, reporter, fast());
        applier.report_default().await;
        status(&mem).await;
        forget_broker(&mem, 7).await;
        assert!(mem
            .get("/cluster/storage_status/7", MetaOptions::None)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn invalid_setting_is_not_retried() {
        let (_tmp, mem, factory, reporter) = setup().await;
        let applier = StorageConfigApplier::spawn(factory.clone(), reporter, fast());
        applier
            .apply_now(serde_json::json!({ "mode": "shared_fs" }))
            .await;
        let st = status(&mem).await;
        assert_eq!(st["applied"], false);
        assert_eq!(st["attempts"], 1);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(status(&mem).await["attempts"], 1);
    }
}
