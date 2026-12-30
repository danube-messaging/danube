//! Broker admin gRPC service (`BrokerAdmin`).
//!
//! - `drain`: take a broker out of service and back (`broker unload`, `broker activate`)
//! - `advice`: what the balance report recommends
//! - `balance`: load per broker and manual rebalance, answered by the leader only

mod advice;
mod balance;
mod drain;

use crate::admin::DanubeAdminImpl;
use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::admin_proto::{
    broker_admin_server::BrokerAdmin, ActivateBrokerRequest, ActivateBrokerResponse,
    BrokerListResponse, BrokerLogEntry, BrokerResponse, CancelRebalanceRequest,
    CancelRebalanceResponse, ClusterBalanceRequest, ClusterBalanceResponse, Empty,
    GetBrokerLogsRequest, GetBrokerLogsResponse, GetMetricsSnapshotRequest,
    GetMetricsSnapshotResponse, MetricSample, MetricSeries, NamespaceListResponse,
    RebalanceRequest, RebalanceResponse, RebalanceStatusRequest, RebalanceStatusResponse,
    UnloadBrokerRequest, UnloadBrokerResponse,
};

use tonic::{Request, Response};
use tracing::{trace, Level};

#[tonic::async_trait]
impl BrokerAdmin for DanubeAdminImpl {
    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn list_brokers(
        &self,
        request: Request<Empty>,
    ) -> std::result::Result<Response<BrokerListResponse>, tonic::Status> {
        trace!("list brokers command");

        let security_context = get_security_context(&request)?;
        enforce_authorization(
            &security_context,
            &Resource::Cluster,
            Permission::ManageBroker,
            &self.resources.security,
        )
        .await?;

        let mut brokers_info = Vec::new();

        let brokers = self.resources.cluster.get_brokers().await;
        // Collect broker states (mode) from /cluster/brokers/{id}/state
        let states = self.resources.cluster.get_brokers_state().await;

        for broker_id in brokers {
            if let Some(mut info) = self.resources.cluster.get_broker_info(&broker_id).await {
                if let Some(mode) = states.get(&broker_id) {
                    info.broker_status = mode.clone();
                }
                brokers_info.push(info);
            }
        }

        let response = BrokerListResponse {
            brokers: brokers_info,
        };

        Ok(tonic::Response::new(response))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_leader_broker(
        &self,
        request: Request<Empty>,
    ) -> std::result::Result<Response<BrokerResponse>, tonic::Status> {
        trace!("get leader broker command");

        let security_context = get_security_context(&request)?;
        enforce_authorization(
            &security_context,
            &Resource::Cluster,
            Permission::ManageBroker,
            &self.resources.security,
        )
        .await?;

        let leader = if let Some(lead) = self.resources.cluster.get_cluster_leader() {
            lead.to_string()
        } else {
            "not_found".to_string()
        };

        let response = BrokerResponse { leader };
        Ok(tonic::Response::new(response))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn list_namespaces(
        &self,
        request: Request<Empty>,
    ) -> std::result::Result<Response<NamespaceListResponse>, tonic::Status> {
        trace!("get cluster namespaces command");

        let security_context = get_security_context(&request)?;
        enforce_authorization(
            &security_context,
            &Resource::Cluster,
            Permission::ManageNamespace,
            &self.resources.security,
        )
        .await?;

        let namespaces = self.resources.cluster.get_namespaces().await;

        let response = NamespaceListResponse { namespaces };
        Ok(tonic::Response::new(response))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn activate_broker(
        &self,
        request: Request<ActivateBrokerRequest>,
    ) -> std::result::Result<Response<ActivateBrokerResponse>, tonic::Status> {
        drain::activate_broker(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn unload_broker(
        &self,
        request: Request<UnloadBrokerRequest>,
    ) -> std::result::Result<Response<UnloadBrokerResponse>, tonic::Status> {
        drain::unload_broker(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_cluster_balance(
        &self,
        request: Request<ClusterBalanceRequest>,
    ) -> std::result::Result<Response<ClusterBalanceResponse>, tonic::Status> {
        balance::get_cluster_balance(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn trigger_rebalance(
        &self,
        request: Request<RebalanceRequest>,
    ) -> std::result::Result<Response<RebalanceResponse>, tonic::Status> {
        balance::trigger_rebalance(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_rebalance_status(
        &self,
        request: Request<RebalanceStatusRequest>,
    ) -> std::result::Result<Response<RebalanceStatusResponse>, tonic::Status> {
        balance::get_rebalance_status(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn cancel_rebalance(
        &self,
        request: Request<CancelRebalanceRequest>,
    ) -> std::result::Result<Response<CancelRebalanceResponse>, tonic::Status> {
        balance::cancel_rebalance(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_broker_logs(
        &self,
        request: Request<GetBrokerLogsRequest>,
    ) -> std::result::Result<Response<GetBrokerLogsResponse>, tonic::Status> {
        let security_context = get_security_context(&request)?;
        if enforce_authorization(
            &security_context,
            &Resource::Cluster,
            Permission::ManageBroker,
            &self.resources.security,
        )
        .await
        .is_err()
        {
            enforce_authorization(
                &security_context,
                &Resource::Cluster,
                Permission::Consume,
                &self.resources.security,
            )
            .await?;
        }

        let req = request.into_inner();
        let (entries, total_buffered) = crate::log_ring::LogRingHandle::global().query(
            if req.level.is_empty() {
                None
            } else {
                Some(req.level.as_str())
            },
            if req.target.is_empty() {
                None
            } else {
                Some(req.target.as_str())
            },
            if req.contains.is_empty() {
                None
            } else {
                Some(req.contains.as_str())
            },
            if req.since_ms == 0 {
                None
            } else {
                Some(req.since_ms)
            },
            req.limit as usize,
        );

        let proto_entries = entries
            .into_iter()
            .map(|e| BrokerLogEntry {
                timestamp_ms: e.timestamp_ms,
                level: e.level,
                target: e.target,
                message: e.message,
                fields: e.fields.into_iter().collect(),
            })
            .collect();

        Ok(Response::new(GetBrokerLogsResponse {
            broker_id: self.broker_service.broker_id,
            entries: proto_entries,
            total_buffered: total_buffered as u64,
        }))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_metrics_snapshot(
        &self,
        request: Request<GetMetricsSnapshotRequest>,
    ) -> std::result::Result<Response<GetMetricsSnapshotResponse>, tonic::Status> {
        let security_context = get_security_context(&request)?;
        if enforce_authorization(
            &security_context,
            &Resource::Cluster,
            Permission::ManageBroker,
            &self.resources.security,
        )
        .await
        .is_err()
        {
            enforce_authorization(
                &security_context,
                &Resource::Cluster,
                Permission::Consume,
                &self.resources.security,
            )
            .await?;
        }

        let req = request.into_inner();
        let (collected_at_ms, series) = crate::telemetry_ring::BrokerTelemetryStore::global()
            .query_snapshot(&req.metric_names, req.window_seconds);

        let proto_series = series
            .into_iter()
            .map(|s| MetricSeries {
                name: s.name,
                kind: s.kind,
                labels: s.labels.into_iter().collect(),
                current_value: s.current_value,
                history: s
                    .history
                    .into_iter()
                    .map(|p| MetricSample {
                        timestamp_ms: p.timestamp_ms,
                        value: p.value,
                    })
                    .collect(),
            })
            .collect();

        Ok(Response::new(GetMetricsSnapshotResponse {
            broker_id: self.broker_service.broker_id,
            collected_at_ms,
            series: proto_series,
        }))
    }
}
