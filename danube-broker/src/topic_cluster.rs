use std::sync::Arc;

use crate::resources::partition_base;
use anyhow::{anyhow, Result};
use tonic::Status;

use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::proto::{DispatchStrategy as ProtoDispatchStrategy, SchemaReference};

use crate::{broker_service::validate_topic_format, policies::Policies, resources::Resources};

/// TopicCluster encapsulates cluster/metadata operations for topics.
///
/// Responsibilities:
/// - Create/delete topic records in the metadata store.
/// - Attach delivery strategy, schema, and optional policies to topics.
/// - Resolve which broker serves a given topic using cluster assignments.
/// - Provide lightweight read helpers used by `BrokerService`.
#[derive(Debug, Clone)]
pub(crate) struct TopicCluster {
    resources: Arc<Resources>,
}

impl TopicCluster {
    /// Constructs a new `TopicCluster` bound to shared `Resources`.
    pub(crate) fn new(resources: Arc<Resources>) -> Self {
        Self { resources }
    }

    /// Creates a topic in the cluster metadata (cluster mode).
    ///
    /// Validates topic format and required inputs (`dispatch_strategy`), ensures
    /// the namespace exists, and then posts the topic with delivery, schema_ref and policies.
    /// After creation, Load Manager will assign it to a broker.
    pub(crate) async fn create_on_cluster(
        &self,
        topic_name: &str,
        dispatch_strategy: Option<ProtoDispatchStrategy>,
        schema_ref: Option<SchemaReference>,
        policies: Option<Policies>,
    ) -> Result<(), Status> {
        let ds = self
            .validate_topic_creation(topic_name, dispatch_strategy)
            .await?;

        // A deletion of a topic with the same name is still running: its owner may still
        // be removing files, and storage is keyed by topic name.
        if self
            .resources
            .cluster
            .get_deleting_marker(topic_name)
            .await
            .is_some()
        {
            // Unavailable: clients retry it, and the delete takes a moment.
            return Err(Status::unavailable(format!(
                "topic {} is still being deleted, retry in a moment",
                topic_name
            )));
        }

        self.post_new_topic(topic_name, ds, schema_ref, policies)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "The broker unable to post the topic to metadata store, due to error: {}",
                    e
                ))
            })
    }

    /// Creates a topic directly without posting to the unassigned path (standalone/edge mode).
    ///
    /// Performs the same validation as `create_on_cluster`, but writes metadata
    /// directly via `create_on_cluster_direct()` — no LoadManager assignment needed.
    pub(crate) async fn create_on_cluster_standalone(
        &self,
        topic_name: &str,
        dispatch_strategy: Option<ProtoDispatchStrategy>,
        schema_ref: Option<SchemaReference>,
        policies: Option<Policies>,
    ) -> Result<(), Status> {
        let ds = self
            .validate_topic_creation(topic_name, dispatch_strategy)
            .await?;

        self.create_on_cluster_direct(topic_name, ds, schema_ref, policies)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "The broker unable to post the topic to metadata store, due to error: {}",
                    e
                ))
            })
    }

    /// Validates topic creation inputs: format, dispatch strategy, namespace existence,
    /// duplicate detection, and partitioned/non-partitioned conflicts.
    ///
    /// Returns the unwrapped `ProtoDispatchStrategy` on success.
    async fn validate_topic_creation(
        &self,
        topic_name: &str,
        dispatch_strategy: Option<ProtoDispatchStrategy>,
    ) -> Result<ProtoDispatchStrategy, Status> {
        // The topic format is /{namespace_name}/{topic_name}
        if !validate_topic_format(topic_name) {
            return Err(Status::invalid_argument(format!(
                "The topic: {} has an invalid format, should be: /namespace_name/topic_name",
                topic_name
            )));
        }

        let ds = dispatch_strategy
            .ok_or_else(|| Status::invalid_argument("Dispatch strategy is missing"))?;

        let ns_name = get_nsname_from_topic(topic_name);

        if let Ok(false) = self.resources.namespace.namespace_exist(ns_name).await {
            let status = Status::unavailable(&format!(
                "Unable to find the namespace {}, the topic can be created only for an exisiting namespace",
                ns_name
            ));
            return Err(status);
        }

        // Check if topic already exists (prevent duplicate creation)
        if self
            .resources
            .namespace
            .check_if_topic_exist(ns_name, topic_name)
            .await
        {
            return Err(Status::already_exists(format!(
                "Topic '{}' already exists",
                topic_name
            )));
        }

        // Validation: prevent creating both normal and partitioned topics with the same base name
        // A partition name (`...-part-N`): no non-partitioned topic may use its base name
        if let Some(base_topic) = partition_base(topic_name) {
            if self
                .resources
                .namespace
                .check_if_topic_exist(ns_name, base_topic)
                .await
            {
                return Err(Status::already_exists(format!(
                    "Cannot create partitioned topic '{}': a non-partitioned topic '{}' already exists. Delete the non-partitioned topic first.",
                    topic_name, base_topic
                )));
            }
        } else {
            // This is a normal (non-partitioned) topic
            // Check if any partitioned topics with this base name exist
            let partitions = self
                .resources
                .namespace
                .get_topic_partitions(ns_name, topic_name)
                .await;

            if !partitions.is_empty() {
                return Err(Status::already_exists(format!(
                    "Cannot create topic '{}': partitioned topics with this base name already exist (found {} partitions). Delete the partitioned topics first.",
                    topic_name, partitions.len()
                )));
            }
        }

        Ok(ds)
    }

    /// Posts a new topic and its metadata to the store (unassigned + namespace + delivery + schema_ref + policies).
    /// Used by cluster mode: writes an unassigned marker so the LoadManager can assign it.
    pub(crate) async fn post_new_topic(
        &self,
        topic_name: &str,
        dispatch_strategy: ProtoDispatchStrategy,
        schema_ref: Option<SchemaReference>,
        policies: Option<Policies>,
    ) -> Result<()> {
        // 1) add to unassigned (cluster-only: triggers LoadManager assignment)
        self.resources
            .cluster
            .new_unassigned_topic(topic_name)
            .await?;

        // 2-5) shared metadata writes
        self.create_on_cluster_direct(topic_name, dispatch_strategy, schema_ref, policies)
            .await
    }

    /// Writes topic metadata (namespace entry, dispatch strategy, policies, schema)
    /// without posting to the unassigned path.
    ///
    /// Used by standalone and edge modes for direct topic loading where no
    /// LoadManager assignment is needed.
    pub(crate) async fn create_on_cluster_direct(
        &self,
        topic_name: &str,
        dispatch_strategy: ProtoDispatchStrategy,
        schema_ref: Option<SchemaReference>,
        policies: Option<Policies>,
    ) -> Result<()> {
        // 1) add to namespace topics
        self.resources
            .namespace
            .create_new_topic(topic_name)
            .await?;

        // 2) add delivery/retention strategy
        let dispatch_strategy: ConfigDispatchStrategy = match dispatch_strategy {
            ProtoDispatchStrategy::NonReliable => ConfigDispatchStrategy::NonReliable,
            ProtoDispatchStrategy::Reliable => ConfigDispatchStrategy::Reliable,
        };
        self.resources
            .topic
            .add_topic_delivery(topic_name, dispatch_strategy)
            .await?;

        // 3) add topic policies if any
        if let Some(policies) = policies {
            self.resources
                .topic
                .add_topic_policy(topic_name, policies)
                .await?;
        }

        // 4) bind the schema subject if provided (validation off until configured)
        if let Some(schema_ref) = schema_ref {
            self.bind_schema_subject(topic_name, &schema_ref.subject)
                .await?;
        }

        Ok(())
    }

    /// Bind a topic (the base topic, for a partition) to an existing subject with
    /// validation policy `none`: `topic create --schema-subject` and producer
    /// auto-create. An existing binding is left as it is.
    pub(crate) async fn bind_schema_subject(&self, topic_name: &str, subject: &str) -> Result<()> {
        if self.resources.schema.get_schema_id(subject).await.is_none() {
            return Err(anyhow!(
                "schema subject '{}' is not registered; register it first with `danube schema register`",
                subject
            ));
        }
        if let Some(existing) = self.resources.topic.get_schema_config(topic_name).await? {
            if existing.subject != subject {
                return Err(anyhow!(
                    "topic '{}' is already bound to schema subject '{}'",
                    topic_name,
                    existing.subject
                ));
            }
            return Ok(());
        }
        let config = crate::resources::TopicSchemaConfig {
            subject: subject.to_string(),
            validation_policy: danube_schema::ValidationPolicy::None,
            enable_payload_validation: false,
        };
        self.resources
            .topic
            .store_schema_config(topic_name, &config)
            .await
    }

    /// Posts an unload instruction for a topic without deleting essential metadata.
    /// Steps:
    /// 1. Resolve the hosting broker id for the topic.
    /// 2. Create an unassigned entry with an unload marker {reason:"unload", from_broker:<id>}.
    /// 3. Schedule deletion of the broker assignment at the hosting broker (watch will trigger local detach).
    pub(crate) async fn post_unload_topic(&self, topic_name: &str) -> Result<()> {
        // find the broker owning the topic
        let broker_id = match self
            .resources
            .cluster
            .get_broker_for_topic(topic_name)
            .await
        {
            Some(broker_id) => broker_id,
            None => return Err(anyhow!("Unable to find topic")),
        };

        // 1) create unload marker under /cluster/unassigned/{topic}
        let from_broker_num = broker_id
            .parse::<u64>()
            .map_err(|_| anyhow!("Invalid broker id format: {}", broker_id))?;
        self.resources
            .cluster
            .mark_topic_for_unload(topic_name, from_broker_num)
            .await?;

        // 2) schedule deletion at assigned broker (triggers local unload via watch)
        self.resources
            .cluster
            .schedule_topic_deletion(&broker_id, topic_name)
            .await?;

        Ok(())
    }

    /// Schedules deletion of a topic and removes associated metadata entries.
    ///
    /// Steps:
    /// 1. Validate: prevent deletion of individual partitions, only base topic allowed.
    /// 2. If base topic has partitions, delete all partitions.
    /// 3. Schedule deletion at assigned broker (watch triggers cleanup there).
    /// 4. Remove topic from namespace topics list.
    pub(crate) async fn post_delete_topic(&self, topic_name: &str) -> Result<()> {
        let partitions = self.partitions_to_delete(topic_name).await?;

        if !partitions.is_empty() {
            // This is a partitioned topic - delete all partitions
            tracing::info!(
                base_topic = %topic_name,
                partition_count = %partitions.len(),
                "deleting partitioned topic with all its partitions"
            );

            for partition in &partitions {
                tracing::debug!(partition = %partition, "deleting partition");

                if let Err(e) = self.delete_single_topic(partition).await {
                    tracing::warn!(
                        partition = %partition,
                        error = %e,
                        "failed to delete partition, continuing with others"
                    );
                }
            }

            tracing::info!(
                base_topic = %topic_name,
                partitions_deleted = %partitions.len(),
                "successfully deleted the topic with all its partitions"
            );

            return Ok(());
        }

        // This is a normal (non-partitioned) topic - delete it directly
        self.delete_single_topic(topic_name).await?;
        tracing::info!(topic = %topic_name, "successfully deleted non-partitioned topic");
        Ok(())
    }

    /// The partitions of `topic_name` (empty for a non-partitioned topic). Refuses a
    /// single partition: users delete the base topic, which deletes every partition.
    pub(crate) async fn partitions_to_delete(&self, topic_name: &str) -> Result<Vec<String>> {
        if partition_base(topic_name).is_some() {
            return Err(anyhow!(
                "Cannot delete individual partition '{}'. Delete the base topic instead (e.g., if partition is '/default/mytopic-part-0', delete '/default/mytopic').",
                topic_name
            ));
        }

        let ns_name = get_nsname_from_topic(topic_name);
        let all_topics = self
            .resources
            .namespace
            .get_topic_partitions(ns_name, topic_name)
            .await;

        // `get_topic_partitions` returns exact partitions only
        Ok(all_topics)
    }

    /// Helper function to delete a single topic (either a normal topic or a partition).
    /// Performs: broker assignment deletion, namespace removal, and metadata cleanup.
    /// Used by cluster mode where topics have broker assignments.
    async fn delete_single_topic(&self, topic_name: &str) -> Result<()> {
        let owner = self
            .resources
            .cluster
            .get_broker_for_topic(topic_name)
            .await;
        let owner_id = owner.as_deref().and_then(|id| id.parse::<u64>().ok());

        if owner.is_none() && !self.exists_topic_in_namespace(topic_name).await {
            return Err(anyhow!("Unable to find topic: {}", topic_name));
        }

        // 1) Record the deletion, addressed to the owner, before removing the assignment.
        //    Only this marker lets the owner delete stored data. With no owner (a topic
        //    left without a broker), the leader cleans shared storage up later.
        self.resources
            .cluster
            .mark_topic_deleting(topic_name, owner_id)
            .await?;

        // 2) Schedule delete at the assigned broker (triggers its watch), or drop the
        //    pending assignment marker of an unowned topic.
        match owner {
            Some(broker_id) => {
                self.resources
                    .cluster
                    .schedule_topic_deletion(&broker_id, topic_name)
                    .await?;
            }
            None => {
                let path =
                    crate::utils::join_path(&[crate::resources::BASE_UNASSIGNED_PATH, topic_name]);
                let _ = self.resources.cluster.delete(&path).await;
            }
        }

        // 2-3) Shared metadata cleanup
        self.delete_topic_metadata(topic_name).await
    }

    /// Deletes topic metadata: namespace entry, producers, subscriptions, delivery,
    /// policy, schema, and root.
    ///
    /// Does NOT touch broker assignments — used by both cluster mode (after
    /// scheduling assignment deletion) and standalone/edge modes (where no
    /// broker assignments exist).
    pub(crate) async fn delete_topic_metadata(&self, topic_name: &str) -> Result<()> {
        // Delete from namespace
        self.resources.namespace.delete_topic(topic_name).await?;

        // Delete topic metadata: producers, subscriptions, delivery, policy, schema, root
        // Best-effort cleanup; continue even if individual steps fail
        let _ = self.resources.topic.delete_all_producers(topic_name).await;
        let _ = self
            .resources
            .topic
            .delete_all_subscriptions(topic_name)
            .await;
        let _ = self.resources.topic.delete_topic_delivery(topic_name).await;
        let _ = self.resources.topic.delete_topic_policy(topic_name).await;
        let _ = self.resources.topic.delete_topic_schema(topic_name).await;
        let _ = self.resources.topic.delete_topic_root(topic_name).await;

        Ok(())
    }

    /// True when `topic_name` is the base name of a partitioned topic.
    pub(crate) async fn is_partitioned(&self, topic_name: &str) -> bool {
        let ns = get_nsname_from_topic(topic_name);
        !self
            .resources
            .namespace
            .get_topic_partitions(ns, topic_name)
            .await
            .is_empty()
    }

    /// Returns true if the topic exists in the namespace topic list.
    pub(crate) async fn exists_topic_in_namespace(&self, topic_name: &str) -> bool {
        let ns = get_nsname_from_topic(topic_name);
        self.resources
            .namespace
            .check_if_topic_exist(ns, topic_name)
            .await
    }

    /// Resolves the addresses of the broker currently serving `topic_name`.
    /// Returns (broker_url, connect_url) or `None` if the topic is unknown or no broker is assigned.
    pub(crate) async fn find_serving_broker(&self, topic_name: &str) -> Option<(String, String)> {
        let broker_id = self
            .resources
            .cluster
            .get_broker_for_topic(topic_name)
            .await?;
        self.resources.cluster.get_broker_urls(&broker_id).await
    }
}

fn get_nsname_from_topic(topic_name: &str) -> &str {
    // assuming validated format
    let parts: Vec<&str> = topic_name.split('/').collect();
    parts.get(1).copied().unwrap_or("default")
}
