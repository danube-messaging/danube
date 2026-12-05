use crate::metadata_storage::MetadataStorage;
use anyhow::{anyhow, Result};
use danube_core::metadata::{MetaOptions, MetadataStore};
use serde_json::Value;

use crate::{policies::Policies, resources::BASE_NAMESPACES_PATH, utils::join_path};

/// The base topic of a partition name (`/default/orders-part-3` -> `/default/orders`),
/// or `None` when the name is not a partition: the suffix must be `-part-` and digits.
pub(crate) fn partition_base(topic_name: &str) -> Option<&str> {
    let (base, idx) = topic_name.rsplit_once("-part-")?;
    (!base.is_empty() && !idx.is_empty() && idx.chars().all(|c| c.is_ascii_digit())).then_some(base)
}

/// True when `candidate` is a partition of `base_topic`, exactly (`orders-part-0` is
/// one of `orders`, `orders-v2-part-0` is not).
pub(crate) fn is_partition_of(candidate: &str, base_topic: &str) -> bool {
    partition_base(candidate) == Some(base_topic)
}

#[derive(Debug, Clone)]
pub(crate) struct NamespaceResources {
    store: MetadataStorage,
}

impl NamespaceResources {
    pub(crate) fn new(store: MetadataStorage) -> Self {
        NamespaceResources { store }
    }

    pub(crate) async fn namespace_exist(&self, namespace_name: &str) -> Result<bool> {
        let path = join_path(&[BASE_NAMESPACES_PATH, namespace_name, "policy"]);
        let value = self.store.get(&path, MetaOptions::None).await?;
        if value.is_none() {
            return Ok(false);
        }
        Ok(true)
    }

    pub(crate) async fn create_namespace(
        &self,
        ns_name: &str,
        policies: Option<&Policies>,
    ) -> Result<()> {
        let new_pol = Policies::new();
        let pol = policies.unwrap_or_else(|| &new_pol);
        self.create_policies(ns_name, pol).await?;

        Ok(())
    }

    pub(crate) async fn delete_namespace(&self, ns_name: &str) -> Result<()> {
        let exist = self.namespace_exist(ns_name).await?;

        match exist {
            true => {
                // check if empty
                let topics = self.get_topics_for_namespace(ns_name).await;

                if !topics.is_empty() {
                    return Err(anyhow!("Can't delete and non empty namespace: {}", ns_name));
                }
            }
            false => return Err(anyhow!("Namespace {} does not exists.", ns_name)),
        }

        let path = join_path(&[BASE_NAMESPACES_PATH, ns_name, "policy"]);

        self.delete(&path).await?;

        Ok(())
    }

    pub(crate) async fn create_policies(
        &self,
        namespace_name: &str,
        policies: &Policies,
    ) -> Result<()> {
        let path = join_path(&[BASE_NAMESPACES_PATH, namespace_name, "policy"]);
        let value = serde_json::to_value(policies)?;
        self.create(&path, value).await?;
        Ok(())
    }

    pub(crate) async fn get_policies(&self, namespace_name: &str) -> Result<Policies> {
        let path = join_path(&[BASE_NAMESPACES_PATH, namespace_name, "policy"]);
        let value = self
            .store
            .get(&path, MetaOptions::None)
            .await?
            .ok_or_else(|| anyhow!("Unable to retrieve the policies for the namespace"))?;

        let policies: Policies = serde_json::from_value(value)?;

        Ok(policies)
    }

    pub(crate) async fn create(&self, path: &str, data: Value) -> Result<()> {
        self.store.put(path, data, MetaOptions::None).await?;
        Ok(())
    }

    pub(crate) async fn delete(&self, path: &str) -> Result<()> {
        let _prev_value = self.store.delete(path).await?;
        Ok(())
    }

    pub(crate) async fn check_if_topic_exist(&self, ns_name: &str, topic_name: &str) -> bool {
        let path = join_path(&[BASE_NAMESPACES_PATH, ns_name, "topics", topic_name]);
        matches!(self.store.get(&path, MetaOptions::None).await, Ok(Some(_)))
    }

    pub(crate) async fn create_new_topic(&self, topic_name: &str) -> Result<()> {
        let parts: Vec<_> = topic_name.split("/").collect();
        let ns_name = parts[1];
        let path = join_path(&[BASE_NAMESPACES_PATH, ns_name, "topics", topic_name]);

        self.create(&path, serde_json::Value::Null).await?;

        Ok(())
    }

    pub(crate) async fn delete_topic(&self, topic_name: &str) -> Result<()> {
        let parts: Vec<_> = topic_name.split("/").collect();
        let ns_name = parts[1];
        let path = join_path(&[BASE_NAMESPACES_PATH, ns_name, "topics", topic_name]);

        self.delete(&path).await?;

        Ok(())
    }

    pub(crate) async fn get_topics_for_namespace(&self, ns_name: &str) -> Vec<String> {
        let path = join_path(&[BASE_NAMESPACES_PATH, ns_name]);

        let keys = self.store.get_childrens(&path).await.unwrap_or_default();

        let mut topics = Vec::new();

        for key in keys {
            let parts: Vec<&str> = key.split('/').collect();

            if parts.len() >= 6 {
                let namespace = parts[4];
                let topic = parts[5..].join("/");
                let topic_name = join_path(&[namespace, &topic]);
                topics.push(topic_name);
            }
        }

        topics
    }

    /// The partitions of `topic_name` (`/ns/topic-part-N`), matched exactly: never
    /// `/ns/topic-v2-part-0` or `/ns/topic-dlq`. Lists the namespace's topics rather than
    /// the children of `topic_name`, because the Raft store matches children by raw
    /// string prefix and the in-memory store only below a `/`.
    pub(crate) async fn get_topic_partitions(
        &self,
        ns_name: &str,
        topic_name: &str,
    ) -> Vec<String> {
        let path = join_path(&[BASE_NAMESPACES_PATH, ns_name, "topics", ns_name]);

        let keys = self.store.get_childrens(&path).await.unwrap_or_default();

        let mut topics = Vec::new();

        for key in keys {
            let parts: Vec<&str> = key.split('/').collect();

            if parts.len() >= 6 {
                let namespace = parts[4];
                let topic = parts[5..].join("/");
                let candidate = join_path(&["/", namespace, &topic]);
                if is_partition_of(&candidate, topic_name) {
                    topics.push(candidate);
                }
            }
        }

        topics
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use danube_core::metadata::MemoryStore;

    /// danube#262 review: the metadata store lists children by raw string prefix, so
    /// `/default/orders` must not pick up `/default/orders-v2`'s partitions or
    /// `/default/orders-dlq`.
    #[tokio::test]
    async fn partitions_are_matched_exactly() {
        let ns =
            NamespaceResources::new(MetadataStorage::InMemory(MemoryStore::new().await.unwrap()));
        for t in [
            "/default/orders-v2-part-0",
            "/default/orders-v2-part-1",
            "/default/orders-dlq",
            "/default/orders-part-x",
            "/default/orders-part-0",
            "/default/orders-part-1",
        ] {
            ns.create_new_topic(t).await.unwrap();
        }

        let mut got = ns.get_topic_partitions("default", "/default/orders").await;
        got.sort();
        assert_eq!(
            got,
            vec!["/default/orders-part-0", "/default/orders-part-1"]
        );
        assert_eq!(
            ns.get_topic_partitions("default", "/default/orders-v2")
                .await
                .len(),
            2
        );
        assert!(ns
            .get_topic_partitions("default", "/default/order")
            .await
            .is_empty());
    }

    #[test]
    fn partition_names_need_a_numeric_suffix() {
        assert_eq!(
            partition_base("/default/orders-part-3"),
            Some("/default/orders")
        );
        assert_eq!(partition_base("/default/spare-part-orders"), None);
        assert_eq!(partition_base("/default/orders-part-"), None);
        assert!(is_partition_of("/default/orders-part-0", "/default/orders"));
        assert!(!is_partition_of(
            "/default/orders-v2-part-0",
            "/default/orders"
        ));
    }
}
