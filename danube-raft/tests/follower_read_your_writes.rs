//! # Read-your-writes on a non-leader node
//!
//! Reads are served from the local state machine. A write made on a follower or
//! learner is forwarded to the leader, which commits it before replying. The
//! forwarding node must then wait until it has applied that entry locally, or an
//! immediate read on the same node could return the old value.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use danube_core::metadata::{MetaOptions, MetadataStore, TxnCondition, TxnOp};
use danube_raft::node::{RaftNode, RaftNodeConfig};
use serde_json::json;
use tempfile::TempDir;

async fn start_learner(leader: &RaftNode) -> (RaftNode, TempDir) {
    let tmp = TempDir::new().expect("create temp dir");
    let addr: SocketAddr = format!("127.0.0.1:{}", common::next_port())
        .parse()
        .unwrap();
    let node = RaftNode::start(RaftNodeConfig {
        data_dir: tmp.path().to_path_buf(),
        raft_addr: addr,
        advertised_addr: None,
        ttl_check_interval: Duration::from_millis(200),
        tls: None,
    })
    .await
    .expect("start learner node");
    leader
        .add_learner(node.node_id, &node.advertised_addr)
        .await
        .expect("add learner");
    // The learner can forward writes only once it knows who the leader is.
    let mut known = false;
    for _ in 0..100 {
        if node.raft.metrics().borrow().current_leader.is_some() {
            known = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(known, "learner never learned the leader");
    (node, tmp)
}

/// **What**: every write made through a learner is visible to a read on that learner
/// right after the write returns.
///
/// **Why**: the schema registry and topic schema config are written from whichever
/// broker received the request and read back on that same broker.
#[tokio::test]
async fn learner_reads_its_own_writes() {
    let (leader, _leader_tmp) = common::start_cluster().await;
    let (learner, _learner_tmp) = start_learner(&leader).await;
    let store = &learner.store;

    for i in 0..50 {
        let key = format!("/schemas/s{}/metadata", i);
        store
            .put(&key, json!({ "v": i }), MetaOptions::None)
            .await
            .unwrap();
        assert_eq!(
            store.get(&key, MetaOptions::None).await.unwrap(),
            Some(json!({ "v": i })),
            "put #{} not visible on the learner right after it returned",
            i
        );

        let applied = store
            .transaction(
                vec![TxnCondition::equals(&key, json!({ "v": i }))],
                vec![TxnOp::Put {
                    key: key.clone(),
                    value: json!({ "v": i, "txn": true }),
                }],
            )
            .await
            .unwrap();
        assert!(applied);
        assert_eq!(
            store.get(&key, MetaOptions::None).await.unwrap(),
            Some(json!({ "v": i, "txn": true })),
            "transaction #{} not visible on the learner right after it returned",
            i
        );
    }
}
