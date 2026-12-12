//! Iceberg data file writer — writes Arrow `RecordBatch` data through iceberg's
//! writer pipeline to produce Parquet files with full column-level statistics.
//!
//! Uses iceberg-rust's composable writer stack:
//! ```text
//! ParquetWriterBuilder → RollingFileWriterBuilder → DataFileWriterBuilder → DataFileWriter
//! ```
//!
//! The resulting `DataFile` metadata includes per-column statistics (min/max bounds,
//! null counts, value counts, column sizes) that enable query engines (Spark, Trino,
//! DuckDB) to perform predicate pushdown and file pruning.

use iceberg::arrow::RecordBatchPartitionSplitter;
use iceberg::spec::DataFile;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tracing::{debug, info};

/// Write a `RecordBatch` to one or more Parquet data files using iceberg's writer pipeline.
///
/// The writer uses the table's `FileIO` for storage and `metadata()` for path generation,
/// ensuring files are written to the standard Iceberg data directory with proper statistics.
///
/// Returns `Vec<DataFile>` — each with full per-column statistics ready for `fast_append`.
///
/// ## Rolling behavior
///
/// If the batch is large enough, `RollingFileWriter` will split it across multiple
/// Parquet files, each up to `target_file_size_bytes`.
pub async fn write_data_files(
    table: &iceberg::table::Table,
    batch: arrow_array::RecordBatch,
    target_file_size_bytes: usize,
) -> anyhow::Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let iceberg_schema = metadata.current_schema().clone();
    let file_io = table.file_io().clone();

    let num_rows = batch.num_rows();

    // Parquet writer properties
    let writer_props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_max_row_group_row_count(Some(128 * 1024)) // 128K rows per row group
        .build();

    // Level 1: File format writer (Parquet)
    let parquet_builder = ParquetWriterBuilder::new(writer_props, iceberg_schema);

    // Level 2: Location + file name generators (standard Iceberg layout)
    let location_generator = DefaultLocationGenerator::new(metadata)
        .map_err(|e| anyhow::anyhow!("failed to create location generator: {}", e))?;

    let file_name_generator = DefaultFileNameGenerator::new(
        "part".to_string(),
        Some(uuid::Uuid::new_v4().to_string()),
        iceberg::spec::DataFileFormat::Parquet,
    );

    // Level 3: Rolling file writer (handles size-based splitting)
    let rolling_builder = RollingFileWriterBuilder::new(
        parquet_builder,
        target_file_size_bytes,
        file_io,
        location_generator,
        file_name_generator,
    );

    // Level 4: Data file writer (produces DataFile with full statistics)
    let data_file_builder = DataFileWriterBuilder::new(rolling_builder);

    // Partitioned tables: split the batch by partition value (for example
    // `day(publish_ts)`) and write each part with its partition key, so files land
    // under the partition path and carry the partition value.
    let spec = metadata.default_partition_spec();
    let parts: Vec<(
        Option<iceberg::spec::PartitionKey>,
        arrow_array::RecordBatch,
    )> = if spec.is_unpartitioned() {
        vec![(None, batch)]
    } else {
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
            metadata.current_schema().clone(),
            spec.clone(),
        )
        .map_err(|e| anyhow::anyhow!("failed to build partition splitter: {}", e))?;
        splitter
            .split(&batch)
            .map_err(|e| anyhow::anyhow!("failed to split batch by partition: {}", e))?
            .into_iter()
            .map(|(key, part)| (Some(key), part))
            .collect()
    };

    debug!(
        rows = num_rows,
        partitions = parts.len(),
        "writing data through iceberg writer"
    );

    let mut data_files = Vec::new();
    for (partition_key, part) in parts {
        let mut writer = data_file_builder
            .build(partition_key)
            .await
            .map_err(|e| anyhow::anyhow!("failed to build data file writer: {}", e))?;
        writer
            .write(part)
            .await
            .map_err(|e| anyhow::anyhow!("iceberg writer failed: {}", e))?;
        data_files.extend(
            writer
                .close()
                .await
                .map_err(|e| anyhow::anyhow!("iceberg writer close failed: {}", e))?,
        );
    }

    for df in &data_files {
        info!(
            path = %df.file_path(),
            rows = df.record_count(),
            size_bytes = df.file_size_in_bytes(),
            "wrote iceberg data file"
        );
    }

    Ok(data_files)
}

#[cfg(test)]
mod partitioned_write_tests {
    use crate::config::Partitioning;
    use crate::schema::{self, PUBLISH_TS_COLUMN};
    use crate::segment_reader::DecodedMessage;
    use crate::table_manager::TableManager;
    use danube_core::message::{MessageID, StreamMessage};
    use iceberg::io::MemoryStorageFactory;
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::spec::Transform;
    use iceberg::{Catalog, CatalogBuilder};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn msg(offset: u64, publish_ms: u64) -> DecodedMessage {
        DecodedMessage {
            offset,
            message: StreamMessage {
                request_id: offset,
                msg_id: MessageID {
                    producer_id: 1,
                    topic_name: "/default/orders-part-2".to_string(),
                    broker_addr: String::new(),
                    topic_offset: offset,
                },
                payload: bytes::Bytes::from_static(b"{}"),
                publish_time: publish_ms,
                producer_name: "p".to_string(),
                subscription_name: None,
                attributes: HashMap::new(),
                schema_id: None,
                schema_version: None,
                routing_key: None,
                delivery_count: 0,
            },
        }
    }

    #[tokio::test]
    async fn day_partitioned_table_gets_one_file_per_day() {
        let catalog: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(MemoryStorageFactory))
                .load(
                    "c",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "/tmp/partitioned_write_test".to_string(),
                    )]),
                )
                .await
                .unwrap(),
        );
        let tm = TableManager::new(catalog);

        // 2024-07-03 and 2024-07-04 (UTC), milliseconds.
        let day1 = 1_720_000_000_000_u64;
        let day2 = day1 + 86_400_000;
        let msgs = vec![msg(0, day1), msg(1, day1 + 1), msg(2, day2)];
        let batch = schema::messages_to_envelope_batch(&msgs).unwrap();
        let batch = schema::append_export_columns(batch, &msgs, Some(2)).unwrap();

        let table = tm
            .get_or_create_partitioned_table(
                "default",
                "orders",
                &batch.schema(),
                Partitioning::Day,
            )
            .await
            .unwrap();
        let spec = table.metadata().default_partition_spec();
        assert_eq!(spec.fields().len(), 1);
        assert_eq!(spec.fields()[0].transform, Transform::Day);
        let source = table
            .metadata()
            .current_schema()
            .field_by_id(spec.fields()[0].source_id)
            .unwrap();
        assert_eq!(source.name, PUBLISH_TS_COLUMN);

        let arrow_schema: arrow_schema::Schema = table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .unwrap();
        let batch = crate::worker::project_to_schema(&batch, Arc::new(arrow_schema)).unwrap();
        let files = super::write_data_files(&table, batch, 1 << 20)
            .await
            .unwrap();
        assert_eq!(files.len(), 2, "one data file per day");
        let mut rows: Vec<u64> = files.iter().map(|f| f.record_count()).collect();
        rows.sort();
        assert_eq!(rows, vec![1, 2]);
        assert!(files
            .iter()
            .all(|f| f.file_path().contains("publish_ts_day=")));

        let table = tm
            .commit_data_files(&table, files, "/default/orders-part-2", 2)
            .await
            .unwrap();
        assert_eq!(
            crate::table_manager::committed_offset(&table, "/default/orders-part-2"),
            Some(2)
        );
    }

    #[tokio::test]
    async fn partitioning_none_creates_unpartitioned_table() {
        let catalog: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(MemoryStorageFactory))
                .load(
                    "c",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "/tmp/unpartitioned_write_test".to_string(),
                    )]),
                )
                .await
                .unwrap(),
        );
        let tm = TableManager::new(catalog);
        let msgs = vec![msg(0, 1_720_000_000_000)];
        let batch = schema::messages_to_envelope_batch(&msgs).unwrap();
        let batch = schema::append_export_columns(batch, &msgs, None).unwrap();
        let table = tm
            .get_or_create_partitioned_table(
                "default",
                "plain",
                &batch.schema(),
                Partitioning::None,
            )
            .await
            .unwrap();
        assert!(table.metadata().default_partition_spec().is_unpartitioned());
    }
}
