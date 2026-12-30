//! Topic admin gRPC service (`TopicAdmin`).
//!
//! The trait impl below is the index of the service: each handler calls a function
//! in a submodule grouped by job. Shared helpers for reading a topic live here.
//!
//! - `lifecycle`: list, create, delete, describe, unload, storage mode
//! - `move_topic`: move a topic to a chosen broker
//! - `subscriptions`: unsubscribe, failure policy, dispatch config, seek
//! - `inspect`: peek, time range, samples, schema inference, stall explanation
//! - `branch`: topic branch
//! - `dlq_replay`: replay dead letters
//! - `topic_owner`: owner-only serving of topic reads (ADR 0002)

mod branch;
mod dlq_replay;
mod inspect;
mod lifecycle;
mod move_topic;
mod subscriptions;
mod topic_owner;

pub(crate) use lifecycle::resolve_intent_and_strategy;

use crate::admin::DanubeAdminImpl;
use crate::topic::TopicStore;
use danube_core::admin_proto::{
    topic_admin_server::TopicAdmin, BranchTopicRequest, BranchTopicResponse, BrokerRequest,
    DescribeTopicRequest, DescribeTopicResponse, ExplainConsumerStallRequest,
    ExplainConsumerStallResponse, GetSubscriptionDispatchConfigRequest,
    GetSubscriptionDispatchConfigResponse, GetSubscriptionFailurePolicyRequest,
    GetSubscriptionFailurePolicyResponse, GetTopicTimeRangeResponse, InferTopicSchemaRequest,
    InferTopicSchemaResponse, MoveTopicRequest, MoveTopicResponse, NamespaceRequest,
    NewTopicRequest, PartitionedTopicRequest, PeekMessagesRequest, PeekMessagesResponse,
    ReplayDlqRequest, ReplayDlqResponse, SampleTopicJsonRequest, SampleTopicJsonResponse,
    SeekSubscriptionRequest, SeekSubscriptionResponse, SetSubscriptionDispatchConfigRequest,
    SetSubscriptionFailurePolicyRequest, SubscriptionListResponse, SubscriptionRequest,
    SubscriptionResponse, TopicInfoListResponse, TopicRequest, TopicResponse,
    UpdateTopicStorageModeRequest,
};
use danube_core::message::StreamMessage;
use danube_core::storage::StartPosition;
use futures::StreamExt;

use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use tonic::{Request, Response, Status};
use tracing::Level;

#[tonic::async_trait]
impl TopicAdmin for DanubeAdminImpl {
    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn list_namespace_topics(
        &self,
        request: Request<NamespaceRequest>,
    ) -> std::result::Result<Response<TopicInfoListResponse>, tonic::Status> {
        lifecycle::list_namespace_topics(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn list_broker_topics(
        &self,
        request: Request<BrokerRequest>,
    ) -> std::result::Result<Response<TopicInfoListResponse>, tonic::Status> {
        lifecycle::list_broker_topics(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn create_topic(
        &self,
        request: Request<NewTopicRequest>,
    ) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
        lifecycle::create_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn create_partitioned_topic(
        &self,
        request: Request<PartitionedTopicRequest>,
    ) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
        lifecycle::create_partitioned_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn delete_topic(
        &self,
        request: Request<TopicRequest>,
    ) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
        lifecycle::delete_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn list_subscriptions(
        &self,
        request: Request<TopicRequest>,
    ) -> std::result::Result<Response<SubscriptionListResponse>, tonic::Status> {
        subscriptions::list_subscriptions(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn unsubscribe(
        &self,
        request: Request<SubscriptionRequest>,
    ) -> std::result::Result<Response<SubscriptionResponse>, tonic::Status> {
        subscriptions::unsubscribe(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn set_subscription_failure_policy(
        &self,
        request: Request<SetSubscriptionFailurePolicyRequest>,
    ) -> std::result::Result<Response<SubscriptionResponse>, tonic::Status> {
        subscriptions::set_subscription_failure_policy(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_subscription_failure_policy(
        &self,
        request: Request<GetSubscriptionFailurePolicyRequest>,
    ) -> std::result::Result<Response<GetSubscriptionFailurePolicyResponse>, tonic::Status> {
        subscriptions::get_subscription_failure_policy(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn describe_topic(
        &self,
        request: Request<DescribeTopicRequest>,
    ) -> std::result::Result<Response<DescribeTopicResponse>, tonic::Status> {
        lifecycle::describe_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn unload_topic(
        &self,
        request: Request<TopicRequest>,
    ) -> std::result::Result<Response<TopicResponse>, tonic::Status> {
        lifecycle::unload_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn move_topic(
        &self,
        request: Request<MoveTopicRequest>,
    ) -> std::result::Result<Response<MoveTopicResponse>, tonic::Status> {
        move_topic::move_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn set_subscription_dispatch_config(
        &self,
        request: Request<SetSubscriptionDispatchConfigRequest>,
    ) -> std::result::Result<Response<SubscriptionResponse>, tonic::Status> {
        subscriptions::set_subscription_dispatch_config(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_subscription_dispatch_config(
        &self,
        request: Request<GetSubscriptionDispatchConfigRequest>,
    ) -> std::result::Result<Response<GetSubscriptionDispatchConfigResponse>, tonic::Status> {
        subscriptions::get_subscription_dispatch_config(self, request).await
    }

    async fn update_topic_storage_mode(
        &self,
        request: Request<UpdateTopicStorageModeRequest>,
    ) -> std::result::Result<Response<TopicResponse>, Status> {
        lifecycle::update_topic_storage_mode(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn peek_messages(
        &self,
        request: Request<PeekMessagesRequest>,
    ) -> std::result::Result<Response<PeekMessagesResponse>, Status> {
        inspect::peek_messages(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn get_topic_time_range(
        &self,
        request: Request<TopicRequest>,
    ) -> std::result::Result<Response<GetTopicTimeRangeResponse>, Status> {
        inspect::get_topic_time_range(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn sample_topic_json(
        &self,
        request: Request<SampleTopicJsonRequest>,
    ) -> std::result::Result<Response<SampleTopicJsonResponse>, Status> {
        inspect::sample_topic_json(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn explain_consumer_stall(
        &self,
        request: Request<ExplainConsumerStallRequest>,
    ) -> std::result::Result<Response<ExplainConsumerStallResponse>, Status> {
        inspect::explain_consumer_stall(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn infer_topic_schema(
        &self,
        request: Request<InferTopicSchemaRequest>,
    ) -> std::result::Result<Response<InferTopicSchemaResponse>, Status> {
        inspect::infer_topic_schema(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn branch_topic(
        &self,
        request: Request<BranchTopicRequest>,
    ) -> std::result::Result<Response<BranchTopicResponse>, Status> {
        branch::branch_topic(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn seek_subscription(
        &self,
        request: Request<SeekSubscriptionRequest>,
    ) -> std::result::Result<Response<SeekSubscriptionResponse>, Status> {
        subscriptions::seek_subscription(self, request).await
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn replay_dlq(
        &self,
        request: Request<ReplayDlqRequest>,
    ) -> std::result::Result<Response<ReplayDlqResponse>, Status> {
        let security_context = get_security_context(&request)?;
        let req = request.into_inner();

        enforce_authorization(
            &security_context,
            &Resource::Topic(req.topic.clone()),
            Permission::ManageTopic,
            &self.resources.security,
        )
        .await?;

        let response = self
            .replay_dead_letters(req, security_context.principal.principal_name())
            .await?;
        Ok(Response::new(response))
    }
}

pub(super) async fn collect_topic_messages(
    store: &TopicStore,
    start_offset: u64,
    count: u32,
) -> Result<Vec<StreamMessage>, Status> {
    let head = store.current_offset();
    if head == 0 || start_offset >= head {
        return Ok(Vec::new());
    }
    let mut stream = store
        .create_reader(StartPosition::Offset(start_offset))
        .await
        .map_err(|e| Status::internal(format!("failed to create topic reader: {e}")))?;
    let mut out = Vec::with_capacity(count as usize);
    while out.len() < count as usize {
        match tokio::time::timeout(std::time::Duration::from_millis(150), stream.next()).await {
            Ok(Some(Ok(msg))) => {
                let offset = msg.msg_id.topic_offset;
                out.push(msg);
                if offset + 1 >= head {
                    break;
                }
            }
            Ok(Some(Err(e))) => {
                return Err(Status::internal(format!(
                    "failed reading message stream: {e}"
                )));
            }
            Ok(None) | Err(_) => break,
        }
    }
    Ok(out)
}

impl DanubeAdminImpl {
    /// NotFound unless the topic exists and is not being deleted. A partitioned topic's
    /// base name counts only with `allow_partitioned_base`: it has no messages of its
    /// own, its partitions do.
    pub(super) async fn ensure_topic_exists(
        &self,
        topic_name: &str,
        allow_partitioned_base: bool,
    ) -> Result<(), Status> {
        let normalized = format!("/{}", topic_name.trim_start_matches('/'));
        let not_found = || Status::not_found(format!("topic {} does not exist", normalized));

        // In cluster mode a delete removes the metadata at once, but the owning broker
        // unloads the topic a moment later: until then it is still in that broker's
        // registry, and its messages must not be readable.
        if self
            .resources
            .cluster
            .get_deleting_marker(&normalized)
            .await
            .is_some()
        {
            return Err(not_found());
        }

        let registry = &self.broker_service.topic_registry;
        let cluster = &self.broker_service.topic_cluster;
        if registry.contains_topic(&normalized)
            || registry.contains_topic(normalized.trim_start_matches('/'))
            || cluster.exists_topic_in_namespace(&normalized).await
        {
            return Ok(());
        }
        if cluster.is_partitioned(&normalized).await {
            if allow_partitioned_base {
                return Ok(());
            }
            return Err(Status::failed_precondition(format!(
                "{normalized} is a partitioned topic: read one of its partitions, for example {normalized}-part-0"
            )));
        }
        Err(not_found())
    }
}
