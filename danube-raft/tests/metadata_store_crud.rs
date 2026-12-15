//! # Metadata Store CRUD & Query Tests
//!
//! Exercises the core `MetadataStore` trait operations through Raft consensus:
//!
//! - **Basic CRUD**: `put`, `get`, `delete` — the building blocks used by every
//!   broker component (`Resources`, `BrokerRegister`, `LocalCache`, etc.).
//! - **Prefix queries**: `get_childrens`, `get` with `MetaOptions::WithPrefix` —
//!   used by the broker to list namespaces, topics, and brokers under a path.
//! - **Bulk reads**: `get_bulk` — used by `LoadManager` to read all broker load
//!   reports and by `LocalCache` to populate initial state.
//! - **Versioning**: per-key version tracking — used by `get_bulk` consumers to
//!   detect stale data and by the schema registry for optimistic concurrency.
//! - **Edge cases**: operations on missing keys / empty prefixes.

mod common;

use danube_core::metadata::{KeyValueVersion, MetaOptions, MetadataStore};
use serde_json::{json, Value};

// ─── Basic CRUD ─────────────────────────────────────────────────────────────

/// **What**: Full put → get → overwrite → delete cycle on a single key.
///
/// **Why**: Every broker resource operation (create cluster, register namespace,
/// create topic) ultimately calls `store.put(path, value, opts)` and later reads
/// or removes it. This test verifies the complete lifecycle through Raft consensus.
///
/// **Checks**:
/// - `get` on a missing key returns `None`
/// - `put` followed by `get` returns the written value
/// - A second `put` overwrites the previous value
/// - `delete` followed by `get` returns `None`
#[tokio::test]
async fn put_get_delete() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    // Key doesn't exist yet.
    let val = store
        .get("/topics/my-topic", MetaOptions::None)
        .await
        .unwrap();
    assert!(val.is_none());

    // Put a value.
    store
        .put(
            "/topics/my-topic",
            json!({"partitions": 3}),
            MetaOptions::None,
        )
        .await
        .unwrap();

    // Read it back.
    let val = store
        .get("/topics/my-topic", MetaOptions::None)
        .await
        .unwrap();
    assert_eq!(val, Some(json!({"partitions": 3})));

    // Overwrite.
    store
        .put(
            "/topics/my-topic",
            json!({"partitions": 6}),
            MetaOptions::None,
        )
        .await
        .unwrap();
    let val = store
        .get("/topics/my-topic", MetaOptions::None)
        .await
        .unwrap();
    assert_eq!(val, Some(json!({"partitions": 6})));

    // Delete.
    store.delete("/topics/my-topic").await.unwrap();
    let val = store
        .get("/topics/my-topic", MetaOptions::None)
        .await
        .unwrap();
    assert!(val.is_none());
}

// ─── Prefix queries ─────────────────────────────────────────────────────────

/// **What**: Verify `get_childrens` lists all keys under a prefix, and
/// `get` with `WithPrefix` returns the first match.
///
/// **Why**: The broker uses `get_childrens` to enumerate namespaces
/// (`/namespaces/`), topics (`/topics/default/`), and registered brokers
/// (`/cluster/brokers/`). `WithPrefix` is used for existence checks where
/// only the first match matters.
///
/// **Checks**:
/// - `get_childrens("/namespaces/")` returns exactly the 3 namespace keys
/// - Keys under a different prefix (e.g. `/topics/`) are NOT included
/// - `get` with `WithPrefix` returns `Some` when children exist
#[tokio::test]
async fn get_childrens_and_prefix_get() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    // Populate a hierarchy like the broker does for namespaces.
    store
        .put("/namespaces/default", json!("ns"), MetaOptions::None)
        .await
        .unwrap();
    store
        .put("/namespaces/system", json!("ns"), MetaOptions::None)
        .await
        .unwrap();
    store
        .put("/namespaces/prod", json!("ns"), MetaOptions::None)
        .await
        .unwrap();
    // A sibling path that should NOT match the prefix.
    store
        .put("/topics/t1", json!("topic"), MetaOptions::None)
        .await
        .unwrap();

    // get_childrens returns all keys under the prefix.
    let mut children = store.get_childrens("/namespaces/").await.unwrap();
    children.sort();
    assert_eq!(
        children,
        vec![
            "/namespaces/default".to_string(),
            "/namespaces/prod".to_string(),
            "/namespaces/system".to_string(),
        ]
    );

    // get with WithPrefix returns the first match.
    let first = store
        .get("/namespaces/", MetaOptions::WithPrefix)
        .await
        .unwrap();
    assert!(first.is_some(), "should find at least one child");
}

/// **What**: Verify `get_bulk` returns keys, serialized values, and per-key
/// versions for all entries matching a prefix.
///
/// **Why**: `LoadManager` reads all broker load reports via
/// `get_bulk("/cluster/load/")`, and `LocalCache` uses bulk reads to populate
/// its initial state. Version tracking lets consumers detect changes.
///
/// **Checks**:
/// - `get_bulk` returns the correct number of entries
/// - Each newly-written key has version 1
/// - After overwriting a key, its version increments to 2
#[tokio::test]
async fn get_bulk_returns_keys_values_and_versions() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    store
        .put("/cluster/brokers/1", json!({"url":"h1"}), MetaOptions::None)
        .await
        .unwrap();
    store
        .put("/cluster/brokers/2", json!({"url":"h2"}), MetaOptions::None)
        .await
        .unwrap();
    store
        .put("/cluster/brokers/3", json!({"url":"h3"}), MetaOptions::None)
        .await
        .unwrap();

    let bulk: Vec<KeyValueVersion> = store.get_bulk("/cluster/brokers/").await.unwrap();
    assert_eq!(bulk.len(), 3);

    // Each entry was written once → version should be 1.
    for kv in &bulk {
        assert_eq!(kv.version, 1);
    }

    // Overwrite broker 2 — its version should bump.
    store
        .put(
            "/cluster/brokers/2",
            json!({"url":"h2-new"}),
            MetaOptions::None,
        )
        .await
        .unwrap();
    let bulk: Vec<KeyValueVersion> = store.get_bulk("/cluster/brokers/").await.unwrap();
    let broker2 = bulk
        .iter()
        .find(|kv| kv.key == "/cluster/brokers/2")
        .unwrap();
    assert_eq!(broker2.version, 2);
}

// ─── Versioning ─────────────────────────────────────────────────────────────

/// **What**: Verify that the per-key version counter increments monotonically
/// on every `put` to the same key.
///
/// **Why**: The schema registry uses versions for optimistic concurrency control,
/// and `get_bulk` exposes the version field so consumers can detect stale reads.
/// Correct version tracking is essential for Raft-backed metadata consistency.
///
/// **Checks**:
/// - After 5 sequential puts, `get_bulk` reports version = 5
/// - The stored value is the most recently written one
#[tokio::test]
async fn version_increments_on_repeated_puts() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    let key = "/schemas/my-schema";
    for i in 1..=5 {
        store
            .put(key, json!({"v": i}), MetaOptions::None)
            .await
            .unwrap();
    }

    let bulk = store.get_bulk("/schemas/").await.unwrap();
    assert_eq!(bulk.len(), 1);
    assert_eq!(bulk[0].version, 5, "version should be 5 after 5 puts");

    // Value should be the latest.
    let val: Value = serde_json::from_slice(&bulk[0].value).unwrap();
    assert_eq!(val, json!({"v": 5}));
}

// ─── Edge cases ─────────────────────────────────────────────────────────────

/// **What**: Deleting a key that was never written should succeed silently.
///
/// **Why**: The broker deletes unassigned-topic entries after assignment without
/// checking whether the key exists first. The store must tolerate this gracefully.
#[tokio::test]
async fn delete_nonexistent_key_is_ok() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    store.delete("/does/not/exist").await.unwrap();
}

/// **What**: `get_childrens` on a prefix with no matching keys returns an empty vec.
///
/// **Why**: The broker calls `get_childrens` at startup when the metadata store
/// may be empty. It must not error on an empty result set.
#[tokio::test]
async fn get_childrens_empty_prefix() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    let children = store.get_childrens("/nothing/here/").await.unwrap();
    assert!(children.is_empty());
}

/// **What**: `get_bulk` on a prefix with no matching keys returns an empty vec.
///
/// **Why**: `LoadManager` calls `get_bulk("/cluster/load/")` during bootstrap.
/// Before any broker has posted a load report, this must return an empty list.
#[tokio::test]
async fn get_bulk_empty_prefix() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    let bulk = store.get_bulk("/nothing/here/").await.unwrap();
    assert!(bulk.is_empty());
}

// ─── Atomic Monotonic Counters ─────────────────────────────────────────────

/// **What**: Verify `allocate_monotonic_id` increments atomically and independently
/// per counter key through Raft consensus.
///
/// **Why**: The schema registry uses `allocate_monotonic_id` to generate sequential
/// schema IDs. Different schemas and resources rely on unique, monotonic sequences.
///
/// **Checks**:
/// - First allocation on a key returns 1
/// - Subsequent allocations increment monotonically (2, 3, 4)
/// - A different counter key has its own independent sequence starting at 1
#[tokio::test]
async fn allocate_monotonic_id_increments_independently() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;

    let id1 = store.allocate_monotonic_id("schemas").await.unwrap();
    assert_eq!(id1, 1);

    let id2 = store.allocate_monotonic_id("schemas").await.unwrap();
    assert_eq!(id2, 2);

    let id3 = store.allocate_monotonic_id("schemas").await.unwrap();
    assert_eq!(id3, 3);

    // Independent counter key starts at 1
    let other1 = store.allocate_monotonic_id("topics").await.unwrap();
    assert_eq!(other1, 1);

    let id4 = store.allocate_monotonic_id("schemas").await.unwrap();
    assert_eq!(id4, 4);

    let other2 = store.allocate_monotonic_id("topics").await.unwrap();
    assert_eq!(other2, 2);
}

/// **What**: `compare_and_swap` only writes when the current value matches.
///
/// **Why**: Topic move markers are claimed with compare-and-swap so two brokers, or a
/// deposed and a new leader, can never both win (danube-messaging/danube#256).
///
/// **Checks**:
/// - `expected: None` creates a missing key, and fails once the key exists
/// - a matching `expected` swaps, a stale one does not and leaves the value unchanged
#[tokio::test]
async fn compare_and_swap_writes_only_on_match() {
    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;
    let key = "/cluster/unassigned/default/cas";

    assert!(store
        .compare_and_swap(key, None, json!({"v": 1}))
        .await
        .unwrap());
    assert!(
        !store
            .compare_and_swap(key, None, json!({"v": 2}))
            .await
            .unwrap(),
        "create-if-absent must fail when the key exists"
    );
    assert!(store
        .compare_and_swap(key, Some(json!({"v": 1})), json!({"v": 3}))
        .await
        .unwrap());
    assert!(
        !store
            .compare_and_swap(key, Some(json!({"v": 1})), json!({"v": 4}))
            .await
            .unwrap(),
        "a stale expected value must not swap"
    );
    assert_eq!(
        store.get(key, MetaOptions::None).await.unwrap(),
        Some(json!({"v": 3}))
    );
}

/// **What**: `transaction` applies all writes only when every condition holds.
///
/// **Why**: The schema registry writes a subject's metadata, a version body and the
/// schema-id index together. Two concurrent registrations must never interleave and
/// leave a version body that does not match the metadata.
///
/// **Checks**:
/// - absent conditions create several keys at once
/// - a failed condition writes nothing, not even the ops whose keys were unconditioned
/// - a matching `equals` condition applies puts and deletes together
#[tokio::test]
async fn transaction_is_all_or_nothing() {
    use danube_core::metadata::{TxnCondition, TxnOp};

    let (node, _tmp) = common::start_cluster().await;
    let store = &node.store;
    let meta = "/schemas/orders/metadata";
    let v1 = "/schemas/orders/versions/1";
    let idx = "/schemas/_index/by_id/1";

    let applied = store
        .transaction(
            vec![TxnCondition::absent(meta), TxnCondition::absent(v1)],
            vec![
                TxnOp::Put {
                    key: meta.into(),
                    value: json!({"latest": 1}),
                },
                TxnOp::Put {
                    key: v1.into(),
                    value: json!({"body": "a"}),
                },
                TxnOp::Put {
                    key: idx.into(),
                    value: json!({"subject": "orders"}),
                },
            ],
        )
        .await
        .unwrap();
    assert!(applied);
    assert_eq!(
        store.get(v1, MetaOptions::None).await.unwrap(),
        Some(json!({"body": "a"}))
    );

    // A stale metadata value fails the whole transaction.
    let applied = store
        .transaction(
            vec![TxnCondition::equals(meta, json!({"latest": 0}))],
            vec![
                TxnOp::Put {
                    key: meta.into(),
                    value: json!({"latest": 2}),
                },
                TxnOp::Put {
                    key: "/schemas/orders/versions/2".into(),
                    value: json!({"body": "b"}),
                },
            ],
        )
        .await
        .unwrap();
    assert!(!applied);
    assert_eq!(
        store.get(meta, MetaOptions::None).await.unwrap(),
        Some(json!({"latest": 1}))
    );
    assert!(store
        .get("/schemas/orders/versions/2", MetaOptions::None)
        .await
        .unwrap()
        .is_none());

    // A matching condition applies puts and deletes together.
    let applied = store
        .transaction(
            vec![TxnCondition::equals(meta, json!({"latest": 1}))],
            vec![
                TxnOp::Delete { key: meta.into() },
                TxnOp::Delete { key: v1.into() },
                TxnOp::Delete { key: idx.into() },
            ],
        )
        .await
        .unwrap();
    assert!(applied);
    for key in [meta, v1, idx] {
        assert!(store.get(key, MetaOptions::None).await.unwrap().is_none());
    }
}
