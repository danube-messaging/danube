//! Iceberg catalog builder — dispatches to the configured catalog backend.
//!
//! `rest` is built with the `rest` feature, `glue` and `s3tables` with the `aws`
//! feature. The user selects one via the `catalog.type` config field (`none`
//! disables the catalog and is handled by the caller).
//!
//! For testing, the `iceberg` core crate provides `MemoryCatalog` — see the
//! integration tests.

use crate::config::{CatalogConfig, StorageConfig};
use iceberg::Catalog;
use std::sync::Arc;
use tracing::info;

/// Build an Iceberg catalog from the config, dispatching to the right backend.
///
/// Returns `Arc<dyn Catalog>` — the trait object is catalog-agnostic, so all
/// downstream code (table creation, data file commits, schema evolution) works
/// identically regardless of which backend is configured.
///
/// `storage` selects the file IO used by REST catalogs to write data files, so it
/// matches the backend the segments are read from (`s3`, `gcs`, `azure`, `fs`).
pub async fn build_catalog(
    config: &CatalogConfig,
    #[allow(unused_variables)] storage: &StorageConfig,
) -> anyhow::Result<Arc<dyn Catalog>> {
    info!(
        catalog_type = %config.type_,
        catalog_name = %config.name,
        "building iceberg catalog"
    );

    let catalog: Arc<dyn Catalog> = match config.type_.as_str() {
        #[cfg(feature = "rest")]
        "rest" => {
            use iceberg::CatalogBuilder;
            use iceberg_catalog_rest::RestCatalogBuilder;

            let storage_factory = Arc::new(rest_storage_factory(&storage.backend)?);

            let mut properties = rest_file_io_defaults(storage);
            properties.extend(config.properties.clone());

            let cat = RestCatalogBuilder::default()
                .with_storage_factory(storage_factory)
                .load(&config.name, properties)
                .await
                .map_err(|e| anyhow::anyhow!("failed to build REST catalog: {}", e))?;
            Arc::new(cat)
        }
        #[cfg(feature = "aws")]
        "glue" => {
            use iceberg::CatalogBuilder;
            use iceberg_catalog_glue::GlueCatalogBuilder;
            let cat = GlueCatalogBuilder::default()
                .load(&config.name, config.properties.clone())
                .await
                .map_err(|e| anyhow::anyhow!("failed to build Glue catalog: {}", e))?;
            Arc::new(cat)
        }
        #[cfg(feature = "aws")]
        "s3tables" => {
            use iceberg::CatalogBuilder;
            use iceberg_catalog_s3tables::S3TablesCatalogBuilder;
            let cat = S3TablesCatalogBuilder::default()
                .load(&config.name, config.properties.clone())
                .await
                .map_err(|e| anyhow::anyhow!("failed to build S3Tables catalog: {}", e))?;
            Arc::new(cat)
        }
        other => anyhow::bail!(
            "unsupported or disabled catalog type: '{}' (enable 'rest' or 'aws' features)",
            other
        ),
    };

    info!(catalog_type = %config.type_, "iceberg catalog ready");
    Ok(catalog)
}

/// Maps the configured storage backend to the OpenDAL file IO for REST catalogs.
#[cfg(feature = "rest")]
fn rest_storage_factory(
    backend: &str,
) -> anyhow::Result<iceberg_storage_opendal::OpenDalStorageFactory> {
    use iceberg_storage_opendal::OpenDalStorageFactory;
    Ok(match backend {
        "s3" => OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        },
        "gcs" => OpenDalStorageFactory::Gcs,
        "azure" => OpenDalStorageFactory::Azdls,
        "fs" => OpenDalStorageFactory::Fs,
        other => anyhow::bail!(
            "unsupported storage backend for a REST catalog: '{}'",
            other
        ),
    })
}

/// File IO properties for REST catalogs, taken from the storage settings so the
/// same credentials are not configured twice. Catalog properties override them.
#[cfg_attr(not(feature = "rest"), allow(dead_code))]
fn rest_file_io_defaults(storage: &StorageConfig) -> std::collections::HashMap<String, String> {
    let mut props = std::collections::HashMap::new();
    if storage.backend != "s3" {
        return props;
    }
    let opts = &storage.options;
    for (from, to) in [
        ("endpoint", "s3.endpoint"),
        ("region", "s3.region"),
        ("access_key", "s3.access-key-id"),
        ("secret_key", "s3.secret-access-key"),
        ("session_token", "s3.session-token"),
    ] {
        if let Some(v) = opts.get(from) {
            props.insert(to.to_string(), v.clone());
        }
    }
    // Custom endpoints (MinIO, Ceph, ...) usually need path-style requests.
    let vhost = opts
        .get("virtual_host_style")
        .map(|v| matches!(v.as_str(), "true" | "1" | "yes"))
        .unwrap_or(!opts.contains_key("endpoint"));
    if !vhost {
        props.insert("s3.path-style-access".to_string(), "true".to_string());
    }
    props
}

#[cfg(all(test, feature = "rest"))]
mod tests {
    use super::{rest_file_io_defaults, rest_storage_factory};
    use crate::config::StorageConfig;

    #[test]
    fn rest_file_io_defaults_reuse_s3_storage_credentials() {
        let storage = StorageConfig {
            backend: "s3".into(),
            root: "s3://lake/danube".into(),
            output_prefix: "iceberg".into(),
            options: [
                ("endpoint".to_string(), "http://minio:9000".to_string()),
                ("access_key".to_string(), "ak".to_string()),
                ("secret_key".to_string(), "sk".to_string()),
                ("region".to_string(), "us-east-1".to_string()),
            ]
            .into(),
        };
        let p = rest_file_io_defaults(&storage);
        assert_eq!(p["s3.endpoint"], "http://minio:9000");
        assert_eq!(p["s3.access-key-id"], "ak");
        assert_eq!(p["s3.secret-access-key"], "sk");
        assert_eq!(p["s3.region"], "us-east-1");
        assert_eq!(p["s3.path-style-access"], "true");

        let fs = StorageConfig {
            backend: "fs".into(),
            ..storage
        };
        assert!(rest_file_io_defaults(&fs).is_empty());
    }
    use iceberg_storage_opendal::OpenDalStorageFactory;

    #[test]
    fn rest_storage_factory_follows_storage_backend() {
        assert!(matches!(
            rest_storage_factory("s3").unwrap(),
            OpenDalStorageFactory::S3 { .. }
        ));
        assert!(matches!(
            rest_storage_factory("gcs").unwrap(),
            OpenDalStorageFactory::Gcs
        ));
        assert!(matches!(
            rest_storage_factory("azure").unwrap(),
            OpenDalStorageFactory::Azdls
        ));
        assert!(matches!(
            rest_storage_factory("fs").unwrap(),
            OpenDalStorageFactory::Fs
        ));
        assert!(rest_storage_factory("ftp").is_err());
    }
}
