use crate::metadata_storage::MetadataStorage;
use danube_raft::leadership::LeadershipHandle;
use danube_schema::SchemaResources;

pub(crate) mod cluster;
mod namespace;
mod security;
mod subscription_config;
mod topic;

pub(crate) use cluster::ClusterResources;
pub(crate) use namespace::{partition_base, NamespaceResources};
pub(crate) use security::SecurityResources;
pub(crate) use subscription_config::{
    parse_subscription_config_key, SubscriptionConfigKind, SUBSCRIPTION_CONFIGS_PREFIX,
};
pub(crate) use topic::{
    schema_config_topic, topic_from_schema_config_key, TopicResources, TopicSchemaConfig,
    SCHEMA_BINDINGS_PREFIX,
};

pub(crate) static BASE_CLUSTER_PATH: &str = "/cluster";
pub(crate) static BASE_REGISTER_PATH: &str = "/cluster/register";
pub(crate) static BASE_BROKER_PATH: &str = "/cluster/brokers";
pub(crate) static BASE_NAMESPACES_PATH: &str = "/namespaces";
pub(crate) static BASE_TOPICS_PATH: &str = "/topics";
pub(crate) static BASE_AUTH_ROLES_PATH: &str = "/auth/roles";
pub(crate) static BASE_AUTH_BINDINGS_PATH: &str = "/auth/bindings";

// Once new topic is created, it is posted to unassigned path in order to be alocated by Load Manager to a broker
pub(crate) static BASE_UNASSIGNED_PATH: &str = "/cluster/unassigned";
// Explicit topic deletions in progress: /cluster/deleting/{namespace}/{topic}.
// Only a delete marker addressed to the owning broker lets it remove stored data.
pub(crate) static BASE_DELETING_PATH: &str = "/cluster/deleting";

// Brokers post load reports on "/cluster/load/{broker_id}"
// Load Manager watch this path to calculate broker load rankings for the cluster
pub(crate) static BASE_BROKER_LOAD_PATH: &str = "/cluster/load";

// The Load Manager post it's decision and the calculated load metrics on this path
#[allow(dead_code)]
pub(crate) static LOADBALANCE_DECISION_PATH: &str = "/cluster/load_balance";

// Cluster Leader broker_id, posted by Leader Election Service
pub(crate) static LEADER_ELECTION_PATH: &str = "/cluster/leader";

pub(crate) static DEFAULT_NAMESPACE: &str = "default";
pub(crate) static SYSTEM_NAMESPACE: &str = "system";

// Resources provides the mechanisms to store and retrieve specific information from MetadataStore
//
// The docs/internal_resources.md document describe how the resources are organized in Metadata Store
//
// Different starting paths create a clear hierarchical structure
// that reflects the logical organization of the Danube messaging system.
// It allows for the separation of concerns & efficient querying, ensuring that publisher, consumer, topic,
// and namespace configurations are neatly organized and do not get mixed up.
// Reduced Overhead: By limiting the scope of data retrievals to a specific path,
// the overhead of processing unnecessary data, is reduced.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct Resources {
    pub(crate) store: MetadataStorage,
    pub(crate) cluster: ClusterResources,
    pub(crate) namespace: NamespaceResources,
    pub(crate) topic: TopicResources,
    pub(crate) security: SecurityResources,
    pub(crate) schema: SchemaResources,
    // should hold also the MetadataStore,
    // as the resources translate the Danube requests into MetadataStore paths puts & gets
}

// A wrapper for interacting with Metadata Storage
impl Resources {
    pub(crate) fn new(
        store: MetadataStorage,
        leadership: Option<LeadershipHandle>,
        super_admins: Vec<String>,
    ) -> Self {
        use danube_core::metadata::MetadataStore;
        use std::sync::Arc;
        Resources {
            store: store.clone(),
            cluster: ClusterResources::new(store.clone(), leadership),
            namespace: NamespaceResources::new(store.clone()),
            topic: TopicResources::new(store.clone()),
            security: SecurityResources::new(store.clone(), super_admins),
            schema: SchemaResources::new(Arc::new(store) as Arc<dyn MetadataStore>),
        }
    }
}
