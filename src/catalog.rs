use std::collections::HashMap;
use std::fs::OpenOptions;
use std::sync::Arc;

use anyhow::{Context, Result};
use iceberg::io::{
    S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
    S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY, Storage, StorageConfig, StorageFactory,
};
use iceberg::{CatalogBuilder, Error};
use iceberg_catalog_sql::{SqlBindStyle, SqlCatalog, SqlCatalogBuilder};
use iceberg_storage_opendal::OpenDalStorageFactory;
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::disk_cache::DiskCachedStorage;

pub async fn create_catalog(config: &Config) -> Result<SqlCatalog> {
    if let Some(parent) = config.catalog_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create catalog directory {}", parent.display()))?;
    }

    OpenOptions::new()
        .create(true)
        .append(true)
        .open(&config.catalog_path)
        .with_context(|| format!("create catalog file {}", config.catalog_path.display()))?;

    let catalog_path = config
        .catalog_path
        .canonicalize()
        .with_context(|| format!("resolve catalog path {}", config.catalog_path.display()))?;
    let sqlite_uri = format!("sqlite:{}", catalog_path.display());

    let storage_props = HashMap::from([
        (S3_ENDPOINT.to_string(), config.s3_endpoint.clone()),
        (
            S3_ACCESS_KEY_ID.to_string(),
            config.s3_access_key_id.clone(),
        ),
        (
            S3_SECRET_ACCESS_KEY.to_string(),
            config.s3_secret_access_key.clone(),
        ),
        (S3_REGION.to_string(), config.s3_region.clone()),
        (S3_PATH_STYLE_ACCESS.to_string(), "true".to_string()),
        (S3_DISABLE_EC2_METADATA.to_string(), "true".to_string()),
        (S3_DISABLE_CONFIG_LOAD.to_string(), "true".to_string()),
    ]);

    let storage_factory = Arc::new(ConfiguredS3Factory {
        props: storage_props,
        disk_cache_path: config.disk_cache_path.clone(),
        disk_cache_block_size: config.disk_cache_block_size,
    });

    SqlCatalogBuilder::default()
        .uri(sqlite_uri)
        .warehouse_location(&config.warehouse)
        .sql_bind_style(SqlBindStyle::QMark)
        .with_storage_factory(storage_factory)
        .load("demo", HashMap::new())
        .await
        .context("open SQLite Iceberg catalog")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConfiguredS3Factory {
    props: HashMap<String, String>,
    disk_cache_path: std::path::PathBuf,
    disk_cache_block_size: u64,
}

#[typetag::serde]
impl StorageFactory for ConfiguredS3Factory {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        let mut props = self.props.clone();
        props.extend(config.props().clone());
        let config = StorageConfig::from_props(props);

        let storage = OpenDalStorageFactory::S3 {
            configured_scheme: "s3".to_string(),
            customized_credential_load: None,
        }
        .build(&config)
        .map_err(|error| Error::new(error.kind(), error.to_string()))?;

        DiskCachedStorage::wrap(
            storage,
            self.disk_cache_path.clone(),
            self.disk_cache_block_size,
        )
    }
}
