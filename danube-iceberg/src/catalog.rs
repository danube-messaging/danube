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

            let cat = RestCatalogBuilder::default()
                .with_storage_factory(storage_factory)
                .load(&config.name, config.properties.clone())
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

#[cfg(all(test, feature = "rest"))]
mod tests {
    use super::rest_storage_factory;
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
