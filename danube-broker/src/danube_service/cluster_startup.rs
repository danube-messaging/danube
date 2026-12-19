//! Cluster-only startup steps: join the Raft group through the seed nodes, pick
//! the broker's initial state (active or drained) and load the topics already
//! assigned to this broker.

use danube_core::metadata::{MetaOptions, MetadataStore};
use danube_raft::Raft;
use tokio::time::Duration;
use tracing::{debug, info, warn};

use super::{ClusterServices, DanubeService};
use crate::{cli::up::NodeRole, utils::join_path};

impl DanubeService {
    /// Attempts `JoinCluster` against seed admin endpoints (when `seed_nodes` are configured)
    /// and waits until this node detects a Raft leader.
    ///
    /// Returns `true` if `JoinCluster` succeeded or seed discovery auto-joined the node.
    pub(super) async fn wait_for_cluster_membership(
        &self,
        raft: &Raft<danube_raft::typ::TypeConfig>,
        raft_addr: &str,
    ) -> bool {
        info!(
            broker_id = %self.broker_id,
            seeds = ?self.service_config.meta_store.seed_nodes,
            "waiting for cluster membership..."
        );
        let mut auto_joined = false;
        let mut attempt = 0u64;
        loop {
            let metrics = raft.metrics().borrow().clone();
            if metrics.current_leader.is_some() {
                info!(
                    broker_id = %self.broker_id,
                    leader = ?metrics.current_leader,
                    auto_joined,
                    "cluster membership detected — node has joined the cluster"
                );
                return auto_joined;
            }

            if !auto_joined
                && !self.service_config.meta_store.seed_nodes.is_empty()
                && attempt % 4 == 0
            {
                if self.try_join_cluster_via_seeds(raft_addr).await {
                    auto_joined = true;
                }
            }

            attempt = attempt.wrapping_add(1);
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    pub(super) async fn try_join_cluster_via_seeds(&self, raft_addr: &str) -> bool {
        use danube_core::admin_proto::cluster_admin_client::ClusterAdminClient;
        use danube_core::admin_proto::JoinClusterRequest;

        let scheme = if self.service_config.admin_tls {
            "https"
        } else {
            "http"
        };
        let local_admin_port = self.service_config.admin_addr.port();
        let mut candidates: Vec<String> = Vec::new();
        for seed in &self.service_config.meta_store.seed_nodes {
            let trimmed = seed.trim();
            if trimmed.is_empty() {
                continue;
            }
            let normalized = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                trimmed.to_string()
            } else {
                format!("{scheme}://{trimmed}")
            };
            candidates.push(normalized);

            let host_port = trimmed
                .strip_prefix("http://")
                .or_else(|| trimmed.strip_prefix("https://"))
                .unwrap_or(trimmed);
            if let Some((host, _port)) = host_port.rsplit_once(':') {
                for port in [local_admin_port, 50051] {
                    let alt = format!("{scheme}://{host}:{port}");
                    if !candidates.contains(&alt) {
                        candidates.push(alt);
                    }
                }
            }
        }

        for endpoint_url in candidates {
            let Ok(mut ep) = tonic::transport::Endpoint::from_shared(endpoint_url.clone()) else {
                continue;
            };
            ep = ep.connect_timeout(Duration::from_secs(3));
            if endpoint_url.starts_with("https://") {
                if let Some(ref tls_cfg) = self.service_config.auth.tls {
                    if let (Ok(ca), Ok(cert), Ok(key)) = (
                        std::fs::read(&tls_cfg.ca_file),
                        std::fs::read(&tls_cfg.cert_file),
                        std::fs::read(&tls_cfg.key_file),
                    ) {
                        let tls = tonic::transport::ClientTlsConfig::new()
                            .ca_certificate(tonic::transport::Certificate::from_pem(ca))
                            .identity(tonic::transport::Identity::from_pem(cert, key));
                        if let Ok(configured) = ep.clone().tls_config(tls) {
                            ep = configured;
                        }
                    }
                }
            }

            let Ok(channel) = ep.connect().await else {
                continue;
            };

            let mut client = ClusterAdminClient::new(channel);
            let mut req = tonic::Request::new(JoinClusterRequest {
                node_id: self.broker_id,
                raft_addr: raft_addr.to_string(),
                target_voter_count: 0,
            });
            if let Ok(val) = format!("broker/{}", self.broker_id).parse() {
                req.metadata_mut().insert("x-danube-internal-broker", val);
            }

            match client.join_cluster(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    info!(
                        endpoint = %endpoint_url,
                        role = %inner.role,
                        promoted = inner.promoted_to_voter,
                        message = %inner.message,
                        "auto-joined cluster via JoinCluster"
                    );
                    return true;
                }
                Err(status) => {
                    debug!(
                        endpoint = %endpoint_url,
                        error = %status,
                        "JoinCluster attempt on candidate endpoint failed"
                    );
                }
            }
        }
        false
    }

    /// Determines the initial broker state based on how it was started:
    ///
    /// - `--join` mode       → **active** (reason `"joined"`) once Raft membership is established
    /// - `--role lakehouse` → **drained** (does not serve client topics)
    /// - restart < TTL       → **active** (fast restart, still registered)
    /// - full cluster restart → **active** (all registrations expired, safe)
    /// - restart > TTL       → **drained** (registration expired, admin must investigate)
    /// - first boot          → **active**
    pub(super) async fn determine_initial_state(
        &self,
        cluster: &ClusterServices,
        _auto_joined: bool,
    ) {
        let (initial_state, state_reason) = if self.service_config.node_role == NodeRole::Lakehouse
        {
            ("drained", "lakehouse_only")
        } else if cluster.join_cluster {
            ("active", "joined")
        } else if cluster.was_restart {
            let my_reg_path = join_path(&[
                crate::resources::BASE_REGISTER_PATH,
                &self.broker_id.to_string(),
            ]);
            let my_reg_exists = self
                .meta_store
                .get(&my_reg_path, MetaOptions::None)
                .await
                .ok()
                .flatten()
                .is_some();

            if my_reg_exists {
                info!(
                    broker_id = %self.broker_id,
                    "restart detected: registration still valid (within TTL)"
                );
                ("active", "fast_restart")
            } else {
                let all_regs = self
                    .meta_store
                    .get_childrens(crate::resources::BASE_REGISTER_PATH)
                    .await
                    .unwrap_or_default();

                if all_regs.is_empty() {
                    info!(
                        broker_id = %self.broker_id,
                        "full cluster restart detected (no brokers registered). Registering as active."
                    );
                    ("active", "full_cluster_restart")
                } else {
                    warn!(
                        broker_id = %self.broker_id,
                        registered_brokers = all_regs.len(),
                        "broker registration expired (unavailable > TTL). \
                         Registering as drained. Use `danube broker activate --broker-id <id>` to resume."
                    );
                    ("drained", "stale_restart")
                }
            }
        } else {
            ("active", "boot")
        };

        if let Err(e) = self
            .resources
            .cluster
            .set_broker_state(
                &self.broker_id.to_string(),
                initial_state,
                Some(state_reason),
            )
            .await
        {
            warn!(
                state = initial_state,
                reason = state_reason,
                error = %e,
                "failed to set initial broker state"
            );
        }
        if initial_state == "drained" {
            info!(
                broker_id = %self.broker_id,
                reason = state_reason,
                "broker registered as drained (use `danube broker activate --broker-id <id>` to enable topic assignment)"
            );
        }
    }

    /// On restart, the in-memory TopicManager is empty but metadata may still
    /// have topics assigned to this broker. The topic assignment watcher only fires on
    /// *new* events, so pre-existing assignments are invisible. Scan and
    /// recreate them now.
    pub(super) async fn reconcile_topic_assignments(&self) {
        let broker_path = join_path(&[
            crate::resources::BASE_BROKER_PATH,
            &self.broker_id.to_string(),
        ]);

        let children = match self.meta_store.get_childrens(&broker_path).await {
            Ok(c) => c,
            Err(e) => {
                warn!(
                    broker_id = %self.broker_id,
                    error = %e,
                    "failed to scan broker assignments for startup reconciliation"
                );
                return;
            }
        };

        let mut reconciled = 0u32;
        for full_path in &children {
            let parts: Vec<&str> = full_path.split('/').collect();
            // Expected: /cluster/brokers/{id}/{ns}/{topic...}
            if parts.len() < 6 || parts[4] == "state" {
                continue;
            }
            let topic_name = format!("/{}/{}", parts[4], parts[5..].join("/"));
            match self.broker.topic_manager.ensure_local(&topic_name).await {
                Ok(_) => {
                    reconciled += 1;
                    info!(topic = %topic_name, "reconciled topic on startup");
                }
                Err(e) => {
                    warn!(
                        topic = %topic_name,
                        error = %e,
                        "failed to reconcile topic on startup"
                    );
                }
            }
        }

        if reconciled > 0 {
            info!(
                broker_id = %self.broker_id,
                count = reconciled,
                "startup topic reconciliation complete"
            );
        }
    }
}
