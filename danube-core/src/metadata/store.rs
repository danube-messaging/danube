use async_trait::async_trait;
use serde_json::Value;
use std::time::Duration;

use super::errors::Result;
use super::watch::WatchStream;

/// A key-value-version tuple returned by bulk queries.
#[derive(Debug)]
pub struct KeyValueVersion {
    pub key: String,
    pub value: Vec<u8>,
    pub version: i64,
}

/// A precondition of a [`MetadataStore::transaction`]: the current value at `key`
/// must equal `expected` (`None` means "the key must not exist").
#[derive(Debug, Clone, PartialEq)]
pub struct TxnCondition {
    pub key: String,
    pub expected: Option<Value>,
}

impl TxnCondition {
    /// The key must hold exactly `value`.
    pub fn equals(key: impl Into<String>, value: Value) -> Self {
        Self {
            key: key.into(),
            expected: Some(value),
        }
    }

    /// The key must not exist.
    pub fn absent(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            expected: None,
        }
    }
}

/// A write applied by a [`MetadataStore::transaction`] when all conditions hold.
#[derive(Debug, Clone, PartialEq)]
pub enum TxnOp {
    Put { key: String, value: Value },
    Delete { key: String },
}

/// Backend-agnostic options for metadata store operations.
#[derive(Debug)]
pub enum MetaOptions {
    None,
    /// Treat the key as a prefix and return all matching entries.
    WithPrefix,
    /// Return the previous key-value pair before the operation.
    WithPrevKey,
}

#[async_trait]
pub trait MetadataStore: Send + Sync + 'static {
    async fn get(&self, key: &str, get_options: MetaOptions) -> Result<Option<Value>>;
    async fn get_childrens(&self, path: &str) -> Result<Vec<String>>;
    async fn put(&self, key: &str, value: Value, put_options: MetaOptions) -> Result<()>;
    async fn delete(&self, key: &str) -> Result<()>;
    async fn watch(&self, prefix: &str) -> Result<WatchStream>;

    /// Put a key with a time-to-live. The key is automatically deleted after `ttl`.
    async fn put_with_ttl(&self, key: &str, value: Value, ttl: Duration) -> Result<()>;

    /// Retrieve all key-value pairs under a given prefix.
    async fn get_bulk(&self, prefix: &str) -> Result<Vec<KeyValueVersion>>;

    /// Atomically increment and return a monotonic counter stored at `counter_key`.
    ///
    /// Used for schema ID allocation — eliminates the read-modify-write race
    /// by going through Raft consensus as a single atomic command.
    async fn allocate_monotonic_id(&self, counter_key: &str) -> Result<u64>;

    /// Atomically replace the value at `key` with `new_value`, only if its current
    /// value equals `expected` (`None` means "the key must not exist").
    ///
    /// Returns `Ok(true)` when the swap happened and `Ok(false)` when the current
    /// value did not match. Used for metadata transitions that more than one broker
    /// may attempt at the same time (topic move markers).
    async fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<Value>,
        new_value: Value,
    ) -> Result<bool>;

    /// Apply `ops` atomically, only if every condition holds.
    ///
    /// Returns `Ok(true)` when the ops were applied and `Ok(false)` when a condition
    /// failed (nothing is written). With Raft this is one log entry, so readers never
    /// see a partial result. Used for schema registry writes that touch several keys.
    async fn transaction(&self, conditions: Vec<TxnCondition>, ops: Vec<TxnOp>) -> Result<bool>;
}
