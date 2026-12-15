//! `MetadataStore` implementation backed by Raft consensus.
//!
//! Reads are served from the local state machine replica.
//! Writes are proposed through the Raft leader and applied after consensus.

use std::time::Duration;

use async_trait::async_trait;
use openraft::error::{ClientWriteError, RaftError};
use openraft::Raft;
use serde_json::Value;
use tokio::sync::broadcast;
use tonic::transport::Endpoint;
use tracing::{debug, warn};

use danube_core::metadata::{
    KeyValueVersion, MetaOptions, MetadataError, MetadataStore, TxnCondition, TxnOp, WatchStream,
};
use danube_core::raft_proto::raft_transport_client::RaftTransportClient;
use danube_core::raft_proto::ClientWriteRequest;

type Result<T> = std::result::Result<T, MetadataError>;

/// How long a follower waits for a forwarded write to be applied locally.
const APPLY_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

use crate::commands::{RaftCommand, RaftResponse, TxnCheck, TxnWrite};
use crate::state_machine::SharedStateMachineData;
use crate::typ::TypeConfig;

/// Raft-backed metadata store.
///
/// - **Reads** go directly to the local state machine (eventually consistent).
/// - **Writes** are proposed through Raft consensus (strongly consistent).
/// - **Watches** subscribe to the local broadcast channels.
pub struct RaftMetadataStore {
    raft: Raft<TypeConfig>,
    data: SharedStateMachineData,
    tls: Option<crate::node::RaftTlsConfig>,
}

impl RaftMetadataStore {
    pub fn new(
        raft: Raft<TypeConfig>,
        data: SharedStateMachineData,
        tls: Option<crate::node::RaftTlsConfig>,
    ) -> Self {
        Self { raft, data, tls }
    }

    /// Propose a command through Raft and return the response.
    ///
    /// If this node is not the leader, the write is transparently forwarded
    /// to the current leader via the `ClientWrite` gRPC RPC.
    async fn propose(&self, cmd: RaftCommand) -> Result<RaftResponse> {
        match self.raft.client_write(cmd.clone()).await {
            Ok(resp) => Ok(resp.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                if let Some(leader_node) = &fwd.leader_node {
                    debug!(
                        leader_addr = %leader_node.addr,
                        "forwarding write to leader"
                    );
                    let (resp, log_index) = self.forward_to_leader(&leader_node.addr, cmd).await?;
                    self.wait_applied_locally(log_index).await;
                    Ok(resp)
                } else {
                    // Leader unknown
                    Err(MetadataError::Unknown(
                        "raft propose failed: leader unknown (election in progress?)".into(),
                    ))
                }
            }
            Err(e) => Err(MetadataError::Unknown(format!(
                "raft propose failed: {}",
                e
            ))),
        }
    }

    /// Wait until the local state machine has applied the entry at `log_index`.
    ///
    /// Reads are served from the local replica. Without this, a write forwarded from a
    /// follower returns once the leader commits, and an immediate local read could still
    /// see the old value. On timeout the write stays committed; we only log.
    async fn wait_applied_locally(&self, log_index: u64) {
        let waited = self
            .raft
            .wait(Some(APPLY_WAIT_TIMEOUT))
            .applied_index_at_least(Some(log_index), "forwarded write applied locally")
            .await;
        if let Err(e) = waited {
            warn!(log_index, error = %e, "forwarded write not yet applied locally");
        }
    }

    /// Forward a write command to the leader via the ClientWrite gRPC RPC.
    /// Returns the response and the index of the committed log entry.
    async fn forward_to_leader(
        &self,
        leader_addr: &str,
        cmd: RaftCommand,
    ) -> Result<(RaftResponse, u64)> {
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        let endpoint_url = format!("{}://{}", scheme, leader_addr);
        let mut endpoint = Endpoint::from_shared(endpoint_url)
            .map_err(|e| MetadataError::Unknown(format!("invalid leader endpoint: {}", e)))?
            .connect_timeout(Duration::from_secs(5));

        if let Some(ref tls) = self.tls {
            use tonic::transport::{Certificate, ClientTlsConfig, Identity};
            let tls_config = ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&tls.ca_pem))
                .identity(Identity::from_pem(&tls.cert_pem, &tls.key_pem));
            endpoint = endpoint
                .tls_config(tls_config)
                .map_err(|e| MetadataError::Unknown(format!("tls config failed: {}", e)))?;
        }

        let channel = endpoint
            .connect()
            .await
            .map_err(|e| MetadataError::Unknown(format!("connect to leader failed: {}", e)))?;

        let mut client = RaftTransportClient::new(channel);
        let data = serde_json::to_vec(&cmd)
            .map_err(|e| MetadataError::Unknown(format!("serialize command failed: {}", e)))?;

        let resp = client
            .client_write(ClientWriteRequest { data })
            .await
            .map_err(|e| {
                MetadataError::Unknown(format!("leader client_write RPC failed: {}", e))
            })?;

        let reply = resp.into_inner();
        if !reply.error.is_empty() {
            return Err(MetadataError::Unknown(format!(
                "leader returned error: {}",
                reply.error
            )));
        }

        let raft_resp: RaftResponse = serde_json::from_slice(&reply.data)
            .map_err(|e| MetadataError::Unknown(format!("deserialize response failed: {}", e)))?;
        Ok((raft_resp, reply.log_index))
    }
}

#[async_trait]
impl MetadataStore for RaftMetadataStore {
    async fn get(&self, key: &str, get_options: MetaOptions) -> Result<Option<Value>> {
        let d = self.data.read().await;
        match get_options {
            MetaOptions::None | MetaOptions::WithPrevKey => {
                Ok(d.kv.get(key).map(|v| v.value.clone()))
            }
            MetaOptions::WithPrefix => {
                let first =
                    d.kv.range(key.to_string()..)
                        .take_while(|(k, _)| k.starts_with(key))
                        .next();
                match first {
                    Some((_k, v)) => Ok(Some(v.value.clone())),
                    None => Ok(None),
                }
            }
        }
    }

    async fn get_childrens(&self, path: &str) -> Result<Vec<String>> {
        let d = self.data.read().await;
        Ok(d.kv
            .range(path.to_string()..)
            .take_while(|(k, _)| k.starts_with(path))
            .map(|(k, _)| k.clone())
            .collect())
    }

    async fn put(&self, key: &str, value: Value, _put_options: MetaOptions) -> Result<()> {
        let resp = self
            .propose(RaftCommand::Put {
                key: key.to_string(),
                value,
            })
            .await?;
        match resp {
            RaftResponse::Ok => Ok(()),
            other => Err(MetadataError::Unknown(format!(
                "unexpected response: {:?}",
                other
            ))),
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let resp = self
            .propose(RaftCommand::Delete {
                key: key.to_string(),
            })
            .await?;
        match resp {
            RaftResponse::Ok => Ok(()),
            other => Err(MetadataError::Unknown(format!(
                "unexpected response: {:?}",
                other
            ))),
        }
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        let d = self.data.read().await;
        let entry = d
            .watchers
            .entry(prefix.to_string())
            .or_insert_with(|| broadcast::channel(256).0);
        let rx = entry.value().subscribe();
        Ok(WatchStream::from_broadcast(rx))
    }

    async fn put_with_ttl(&self, key: &str, value: Value, ttl: Duration) -> Result<()> {
        let resp = self
            .propose(RaftCommand::PutWithTTL {
                key: key.to_string(),
                value,
                ttl_ms: ttl.as_millis() as u64,
            })
            .await?;
        match resp {
            RaftResponse::Ok => Ok(()),
            other => Err(MetadataError::Unknown(format!(
                "unexpected response: {:?}",
                other
            ))),
        }
    }

    async fn allocate_monotonic_id(&self, counter_key: &str) -> Result<u64> {
        let resp = self
            .propose(RaftCommand::AllocateMonotonicId {
                counter_key: counter_key.to_string(),
            })
            .await?;
        match resp {
            RaftResponse::AllocatedId(id) => Ok(id),
            other => Err(MetadataError::Unknown(format!(
                "unexpected response: {:?}",
                other
            ))),
        }
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<Value>,
        new_value: Value,
    ) -> Result<bool> {
        let resp = self
            .propose(RaftCommand::CompareAndSwap {
                key: key.to_string(),
                expected,
                new_value,
                ttl_ms: None,
            })
            .await?;
        match resp {
            RaftResponse::Ok => Ok(true),
            RaftResponse::CasFailed { .. } => Ok(false),
            other => Err(MetadataError::Unknown(format!(
                "unexpected response: {:?}",
                other
            ))),
        }
    }

    async fn transaction(&self, conditions: Vec<TxnCondition>, ops: Vec<TxnOp>) -> Result<bool> {
        let conditions = conditions
            .into_iter()
            .map(|c| TxnCheck {
                key: c.key,
                expected: c.expected,
            })
            .collect();
        let ops = ops
            .into_iter()
            .map(|op| match op {
                TxnOp::Put { key, value } => TxnWrite::Put { key, value },
                TxnOp::Delete { key } => TxnWrite::Delete { key },
            })
            .collect();
        match self.propose(RaftCommand::Txn { conditions, ops }).await? {
            RaftResponse::Ok => Ok(true),
            RaftResponse::TxnFailed => Ok(false),
            other => Err(MetadataError::Unknown(format!(
                "unexpected response: {:?}",
                other
            ))),
        }
    }

    async fn get_bulk(&self, prefix: &str) -> Result<Vec<KeyValueVersion>> {
        let d = self.data.read().await;
        Ok(d.kv
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .filter_map(|(k, v)| {
                serde_json::to_vec(&v.value)
                    .ok()
                    .map(|bytes| KeyValueVersion {
                        key: k.clone(),
                        value: bytes,
                        version: v.version,
                    })
            })
            .collect())
    }
}
