//! # Committed offsets in Iceberg snapshots
//!
//! Every data commit records the topic's last exported offset in the snapshot
//! summary (`danube.offset.<topic>`). A restarted worker resumes from it, so a crash
//! between the Iceberg commit and the checkpoint file cannot export a batch twice.

use danube_iceberg::table_manager::{committed_offset, offset_property, TableManager};
use iceberg::io::MemoryStorageFactory;
use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Struct};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder};
use std::collections::HashMap;
use std::sync::Arc;

async fn memory_catalog() -> Arc<dyn Catalog> {
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(MemoryStorageFactory))
        .load(
            "test_catalog",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                "/tmp/snapshot_offsets_warehouse".to_string(),
            )]),
        )
        .await
        .expect("memory catalog");
    Arc::new(catalog)
}

fn arrow_schema() -> arrow_schema::Schema {
    use arrow_schema::{DataType, Field};
    arrow_schema::Schema::new(vec![
        Field::new("offset", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ])
}

fn data_file(name: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "/tmp/snapshot_offsets_warehouse/default/events/data/{name}.parquet"
        ))
        .file_format(DataFileFormat::Parquet)
        .record_count(10)
        .file_size_in_bytes(1024)
        .partition(Struct::empty())
        .build()
        .expect("data file")
}

#[tokio::test]
async fn commit_records_offset_and_fresh_load_reads_it() {
    let catalog = memory_catalog().await;
    let tm = TableManager::new(catalog.clone());

    assert!(tm
        .load_table_if_exists("default", "events")
        .await
        .unwrap()
        .is_none());

    let table = tm
        .get_or_create_table("default", "events", &arrow_schema())
        .await
        .unwrap();
    // Regression: `format-version` used to be passed as a reserved property, which
    // in-process catalogs (memory, Glue, S3 Tables) reject at table creation.
    assert_eq!(
        table.metadata().format_version(),
        iceberg::spec::FormatVersion::V2
    );
    assert_eq!(committed_offset(&table, "/default/events"), None);

    let table = tm
        .commit_data_files(&table, vec![data_file("a")], "/default/events", 9)
        .await
        .unwrap();
    assert_eq!(committed_offset(&table, "/default/events"), Some(9));

    tm.commit_data_files(&table, vec![data_file("b")], "/default/events", 19)
        .await
        .unwrap();

    // What a restarted worker sees.
    let reloaded = tm
        .load_table_if_exists("default", "events")
        .await
        .unwrap()
        .expect("table exists");
    assert_eq!(committed_offset(&reloaded, "/default/events"), Some(19));
    assert_eq!(committed_offset(&reloaded, "/default/other"), None);
}

#[tokio::test]
async fn foreign_snapshots_without_offsets_are_skipped() {
    let catalog = memory_catalog().await;
    let tm = TableManager::new(catalog.clone());
    let table = tm
        .get_or_create_table("default", "events", &arrow_schema())
        .await
        .unwrap();
    let table = tm
        .commit_data_files(&table, vec![data_file("a")], "/default/events", 42)
        .await
        .unwrap();

    // Another writer (a compaction job, say) appends without a danube.offset.* key.
    let tx = Transaction::new(&table);
    let tx = tx
        .fast_append()
        .add_data_files(vec![data_file("foreign")])
        .apply(tx)
        .unwrap();
    let table = tx.commit(&*catalog).await.unwrap();
    assert!(!table
        .metadata()
        .current_snapshot()
        .unwrap()
        .summary()
        .additional_properties
        .contains_key(&offset_property("/default/events")));

    assert_eq!(committed_offset(&table, "/default/events"), Some(42));

    // A partition of another topic committing to the same table does not hide
    // or overwrite this topic's offset.
    let table = tm
        .commit_data_files(&table, vec![data_file("b")], "/default/events-part-1", 7)
        .await
        .unwrap();
    assert_eq!(committed_offset(&table, "/default/events"), Some(42));
    assert_eq!(committed_offset(&table, "/default/events-part-1"), Some(7));
}
