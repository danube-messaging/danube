//! Iceberg table lifecycle management.
//!
//! Handles creating, loading, and committing data files to Iceberg tables.
//! Each topic maps to one Iceberg table. The `TableManager` ensures the table
//! exists (creating it if needed) and commits data files after each flush.
//!
//! ## Commit flow
//!
//! ```text
//! 1. writer.rs produces DataFile(s) via iceberg's writer pipeline
//!    (ParquetWriterBuilder → RollingFileWriter → DataFileWriter)
//!    with full per-column statistics (min/max, nulls, sizes)
//! 2. Transaction::new(table).fast_append().add_data_files(data_files)
//! 3. transaction.commit(&catalog) — atomic metadata update
//! ```
//!
//! ## Committed offsets
//!
//! Every data commit records the exported WAL offset in the snapshot summary,
//! one property per topic: `danube.offset./default/orders-part-0 = 1234`. The
//! data files and the offset land in the same atomic commit, so on restart the
//! worker resumes from the table itself and a crash between the commit and the
//! checkpoint file can no longer export a batch twice. One key per topic means
//! partitions writing to the same table never overwrite each other's offsets.

use crate::config::Partitioning;
use crate::iceberg_schema;
use crate::schema::PUBLISH_TS_COLUMN;
use arrow_schema::Schema as ArrowSchema;
use iceberg::spec::{PrimitiveType, Transform, Type, UnboundPartitionSpec};
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Prefix of the snapshot summary property holding a topic's exported offset.
pub const DANUBE_OFFSET_PROPERTY_PREFIX: &str = "danube.offset.";

/// Snapshot summary property key for `topic`.
pub fn offset_property(topic: &str) -> String {
    format!("{DANUBE_OFFSET_PROPERTY_PREFIX}{topic}")
}

/// Returns the last offset of `topic` committed to `table`: the value in the most
/// recent snapshot carrying the topic's key, walking back from the current
/// snapshot (other partitions and other writers commit snapshots without it).
pub fn committed_offset(table: &iceberg::table::Table, topic: &str) -> Option<u64> {
    let key = offset_property(topic);
    let metadata = table.metadata();
    let mut next = metadata.current_snapshot().cloned();
    while let Some(snapshot) = next {
        if let Some(raw) = snapshot.summary().additional_properties.get(&key) {
            match raw.parse::<u64>() {
                Ok(offset) => return Some(offset),
                Err(e) => warn!(
                    table = %table.identifier(),
                    snapshot_id = snapshot.snapshot_id(),
                    key = %key,
                    error = %e,
                    "ignoring unreadable danube offset snapshot property"
                ),
            }
        }
        next = snapshot
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id).cloned());
    }
    None
}

/// Builds the partition spec for a new table: `day(publish_ts)` or
/// `hour(publish_ts)` when the schema has the column, unpartitioned otherwise.
pub(crate) fn partition_spec_for(
    schema: &iceberg::spec::Schema,
    partitioning: Partitioning,
) -> anyhow::Result<Option<UnboundPartitionSpec>> {
    let transform = match partitioning {
        Partitioning::None => return Ok(None),
        Partitioning::Day => Transform::Day,
        Partitioning::Hour => Transform::Hour,
    };
    let Some(field) = schema.field_by_name(PUBLISH_TS_COLUMN) else {
        return Ok(None);
    };
    // A registry schema can define its own `publish_ts` (kept as is). Day and hour
    // transforms need a temporal type; anything else makes the table unpartitioned.
    let temporal = matches!(
        field.field_type.as_ref(),
        Type::Primitive(
            PrimitiveType::Timestamp
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestampNs
                | PrimitiveType::TimestamptzNs
        )
    ) || (partitioning == Partitioning::Day
        && matches!(
            field.field_type.as_ref(),
            Type::Primitive(PrimitiveType::Date)
        ));
    if !temporal {
        warn!(
            column = PUBLISH_TS_COLUMN,
            field_type = %field.field_type,
            partitioning = partitioning.as_str(),
            "schema field is not a timestamp, creating an unpartitioned table"
        );
        return Ok(None);
    }
    let name = format!("{}_{}", PUBLISH_TS_COLUMN, partitioning.as_str());
    // REST catalogs (the Java reference server, Polaris, ...) reject a create-table
    // request whose partition spec has no `spec-id`.
    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(field.id, name, transform)
        .map_err(|e| anyhow::anyhow!("invalid partition spec: {}", e))?
        .build();
    Ok(Some(spec))
}

/// Manages Iceberg tables for topic-to-table mapping.
pub struct TableManager {
    catalog: Arc<dyn Catalog>,
}

impl TableManager {
    /// Create a new TableManager with the given catalog.
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self { catalog }
    }

    /// Get or create the Iceberg table for a topic.
    ///
    /// - If the table exists in the catalog, load it.
    /// - If not, create it with the schema derived from the Arrow schema.
    /// - Also ensures the namespace exists.
    pub async fn get_or_create_table(
        &self,
        namespace: &str,
        table_name: &str,
        arrow_schema: &ArrowSchema,
    ) -> anyhow::Result<iceberg::table::Table> {
        self.get_or_create_partitioned_table(
            namespace,
            table_name,
            arrow_schema,
            Partitioning::None,
        )
        .await
    }

    /// Like [`get_or_create_table`](Self::get_or_create_table), creating a missing
    /// table with `partitioning` on `publish_ts`. Existing tables keep their spec.
    pub async fn get_or_create_partitioned_table(
        &self,
        namespace: &str,
        table_name: &str,
        arrow_schema: &ArrowSchema,
        partitioning: Partitioning,
    ) -> anyhow::Result<iceberg::table::Table> {
        let ns = NamespaceIdent::from_strs([namespace])
            .map_err(|e| anyhow::anyhow!("invalid namespace '{}': {}", namespace, e))?;

        let table_ident = TableIdent::new(ns.clone(), table_name.to_string());

        // Try to load existing table
        match self.catalog.load_table(&table_ident).await {
            Ok(table) => {
                debug!(namespace = %namespace, table = %table_name, "loaded existing iceberg table");
                Ok(table)
            }
            Err(_load_err) => {
                // Table doesn't exist — create namespace if needed, then create table
                info!(
                    namespace = %namespace,
                    table = %table_name,
                    "iceberg table not found, creating"
                );

                // Ensure namespace exists (idempotent — ignore "already exists" errors)
                if let Err(e) = self.catalog.create_namespace(&ns, Default::default()).await {
                    debug!(
                        namespace = %namespace,
                        error = %e,
                        "namespace create returned error (may already exist)"
                    );
                }

                // Convert Arrow schema → Iceberg schema
                let iceberg_schema = iceberg_schema::arrow_to_iceberg_schema(arrow_schema)?;

                // Create the table with standard Iceberg metadata management properties.
                let partition_spec = partition_spec_for(&iceberg_schema, partitioning)?;
                let table_creation = TableCreation::builder()
                    .name(table_name.to_string())
                    .partition_spec_opt(partition_spec)
                    .schema(iceberg_schema)
                    .properties(std::collections::HashMap::from([
                        // Limit how many metadata.json versions are kept. Without this,
                        // every commit creates a new metadata file and old ones accumulate
                        // indefinitely. 10 is the Iceberg default.
                        (
                            "write.metadata.previous-versions-max".to_string(),
                            "10".to_string(),
                        ),
                        // Enable automatic cleanup of old metadata files after commit.
                        (
                            "write.metadata.delete-after-commit.enabled".to_string(),
                            "true".to_string(),
                        ),
                        // Standard Parquet compression.
                        (
                            "write.parquet.compression-codec".to_string(),
                            "zstd".to_string(),
                        ),
                    ]))
                    // Iceberg format version 2 (supports row-level deletes, etc.). Set via
                    // the typed field: `format-version` is a reserved property, and
                    // catalogs that build metadata in-process (Glue, S3 Tables, memory)
                    // reject table creation when it appears in `properties`.
                    .format_version(iceberg::spec::FormatVersion::V2)
                    .build();

                match self.catalog.create_table(&ns, table_creation).await {
                    Ok(table) => {
                        info!(
                            namespace = %namespace,
                            table = %table_name,
                            "created iceberg table"
                        );
                        Ok(table)
                    }
                    Err(create_err) => {
                        // Table may have been created concurrently, or load_table failed
                        // for a transient reason. Try loading again.
                        debug!(
                            namespace = %namespace,
                            table = %table_name,
                            create_error = %create_err,
                            "create_table failed, retrying load_table"
                        );

                        self.catalog.load_table(&table_ident).await.map_err(|e| {
                            anyhow::anyhow!(
                                "failed to create or load iceberg table '{}/{}': \
                                 create_error={}, load_error={}",
                                namespace,
                                table_name,
                                create_err,
                                e
                            )
                        })
                    }
                }
            }
        }
    }

    /// Load the table if it exists. Returns `Ok(None)` when it has not been created yet.
    pub async fn load_table_if_exists(
        &self,
        namespace: &str,
        table_name: &str,
    ) -> anyhow::Result<Option<iceberg::table::Table>> {
        let ns = NamespaceIdent::from_strs([namespace])
            .map_err(|e| anyhow::anyhow!("invalid namespace '{}': {}", namespace, e))?;
        if !self.catalog.namespace_exists(&ns).await? {
            return Ok(None);
        }
        let table_ident = TableIdent::new(ns, table_name.to_string());
        if !self.catalog.table_exists(&table_ident).await? {
            return Ok(None);
        }
        Ok(Some(self.catalog.load_table(&table_ident).await?))
    }

    /// Commit data files to an Iceberg table via fast_append, recording
    /// `exported_through` in the snapshot's `danube.offset.<topic>` property.
    ///
    /// The `DataFile` instances are produced by iceberg's writer pipeline
    /// and already contain full per-column statistics (min/max bounds,
    /// null counts, value counts, column sizes).
    ///
    /// The offset is committed atomically with the data. Note that iceberg-rust
    /// rebases a commit onto a newer snapshot instead of failing, so two writers
    /// racing on the same topic are not fenced here: callers must check
    /// [`committed_offset`] on a fresh table right before committing, and only one
    /// writer should export a given topic.
    pub async fn commit_data_files(
        &self,
        table: &iceberg::table::Table,
        data_files: Vec<iceberg::spec::DataFile>,
        topic: &str,
        exported_through: u64,
    ) -> anyhow::Result<iceberg::table::Table> {
        let total_records: u64 = data_files.iter().map(|f| f.record_count()).sum();
        let file_count = data_files.len();

        debug!(
            files = file_count,
            records = total_records,
            "committing data files to iceberg"
        );

        // Transaction: fast_append → commit
        let tx = Transaction::new(table);
        let properties = HashMap::from([(offset_property(topic), exported_through.to_string())]);
        let action = tx
            .fast_append()
            .add_data_files(data_files)
            .set_snapshot_properties(properties);
        let tx = action
            .apply(tx)
            .map_err(|e| anyhow::anyhow!("fast_append apply failed: {}", e))?;

        let updated_table = tx
            .commit(&*self.catalog)
            .await
            .map_err(|e| anyhow::anyhow!("iceberg commit failed: {}", e))?;

        info!(
            files = file_count,
            records = total_records,
            "committed data files to iceberg table"
        );

        Ok(updated_table)
    }

    /// Check if the table schema needs evolution (new fields) and apply updates.
    ///
    /// Iceberg supports additive schema evolution (adding nullable columns
    /// without rewriting data). When new fields are detected, this method applies
    /// `Transaction::update_schema()` and commits the updated schema to the catalog.
    ///
    /// Returns:
    /// - `Ok(Some(updated_table))` if schema evolution was applied
    /// - `Ok(None)` if existing schema already matches (no new fields)
    /// - `Err` on incompatible type changes or commit errors.
    pub async fn evolve_schema(
        &self,
        table: &iceberg::table::Table,
        new_arrow_schema: &ArrowSchema,
    ) -> anyhow::Result<Option<iceberg::table::Table>> {
        let new_iceberg_schema = iceberg_schema::arrow_to_iceberg_schema(new_arrow_schema)?;
        let existing_schema = table.metadata().current_schema();

        let new_fields = iceberg_schema::schema_diff(existing_schema, &new_iceberg_schema)?;
        if new_fields.is_empty() {
            return Ok(None);
        }

        let field_names: Vec<_> = new_fields.iter().map(|f| f.name.as_str()).collect();
        info!(
            table = %table.identifier(),
            new_fields = new_fields.len(),
            field_names = ?field_names,
            "schema evolution detected — adding new columns to Iceberg table"
        );

        let tx = Transaction::new(table);
        let mut update_schema_action = tx.update_schema();

        for field in new_fields {
            update_schema_action = update_schema_action
                .add_column(AddColumn::optional(field.name, (*field.field_type).clone()));
        }

        let tx = update_schema_action
            .apply(tx)
            .map_err(|e| anyhow::anyhow!("update_schema apply failed: {}", e))?;

        let updated_table = tx
            .commit(&*self.catalog)
            .await
            .map_err(|e| anyhow::anyhow!("failed to commit schema evolution: {}", e))?;

        info!(
            table = %table.identifier(),
            "schema evolution committed successfully"
        );

        Ok(Some(updated_table))
    }

    /// Backwards-compatible detection-only helper.
    #[allow(dead_code)]
    pub async fn evolve_schema_if_needed(
        &self,
        table: &iceberg::table::Table,
        new_arrow_schema: &ArrowSchema,
    ) -> anyhow::Result<bool> {
        let new_iceberg_schema = iceberg_schema::arrow_to_iceberg_schema(new_arrow_schema)?;
        let existing_schema = table.metadata().current_schema();

        match iceberg_schema::schema_diff(existing_schema, &new_iceberg_schema) {
            Ok(new_fields) => Ok(!new_fields.is_empty()),
            Err(e) => {
                warn!(error = %e, "incompatible schema change detected — rejecting");
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod partition_spec_tests {
    use super::partition_spec_for;
    use crate::config::Partitioning;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "offset", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "publish_ts", Type::Primitive(PrimitiveType::Timestamptz))
                    .into(),
            ])
            .build()
            .unwrap()
    }

    #[test]
    fn non_temporal_publish_ts_gives_an_unpartitioned_table() {
        let schema = Schema::builder()
            .with_fields(vec![NestedField::optional(
                1,
                "publish_ts",
                Type::Primitive(PrimitiveType::String),
            )
            .into()])
            .build()
            .unwrap();
        assert!(partition_spec_for(&schema, Partitioning::Day)
            .unwrap()
            .is_none());

        let date = Schema::builder()
            .with_fields(vec![NestedField::optional(
                1,
                "publish_ts",
                Type::Primitive(PrimitiveType::Date),
            )
            .into()])
            .build()
            .unwrap();
        assert!(partition_spec_for(&date, Partitioning::Day)
            .unwrap()
            .is_some());
        assert!(partition_spec_for(&date, Partitioning::Hour)
            .unwrap()
            .is_none());
    }

    #[test]
    fn spec_serializes_with_spec_id_for_rest_catalogs() {
        let spec = partition_spec_for(&schema(), Partitioning::Day)
            .unwrap()
            .expect("day spec");
        let json = serde_json::to_value(&spec).unwrap();
        assert_eq!(json["spec-id"], 0, "REST servers require spec-id: {json}");
        assert_eq!(json["fields"][0]["transform"], "day");
        assert_eq!(json["fields"][0]["name"], "publish_ts_day");
        assert!(partition_spec_for(&schema(), Partitioning::None)
            .unwrap()
            .is_none());
    }
}
