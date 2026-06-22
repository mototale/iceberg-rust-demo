use std::env;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct Config {
    pub catalog_path: PathBuf,
    pub disk_cache_path: PathBuf,
    pub disk_cache_block_size: u64,
    pub warehouse: String,
    pub s3_endpoint: String,
    pub s3_access_key_id: String,
    pub s3_secret_access_key: String,
    pub s3_region: String,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            catalog_path: env_or("ICEBERG_CATALOG_PATH", "./data/catalog.db").into(),
            disk_cache_path: env_or("ICEBERG_DISK_CACHE_PATH", "./data/range-cache").into(),
            disk_cache_block_size: env_u64_or(
                "ICEBERG_DISK_CACHE_BLOCK_SIZE_BYTES",
                4 * 1024 * 1024,
            ),
            warehouse: env_or("ICEBERG_WAREHOUSE", "s3://warehouse"),
            s3_endpoint: env_or("ICEBERG_S3_ENDPOINT", "http://127.0.0.1:9000"),
            s3_access_key_id: env_or("ICEBERG_S3_ACCESS_KEY_ID", "minioadmin"),
            s3_secret_access_key: env_or("ICEBERG_S3_SECRET_ACCESS_KEY", "minioadmin"),
            s3_region: env_or("ICEBERG_S3_REGION", "us-east-1"),
        }
    }
}

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_u64_or(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}
