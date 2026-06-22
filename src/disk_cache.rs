use std::cmp::{max, min};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use iceberg::io::{FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage};
use iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs;
use uuid::Uuid;

const BLOCK_FETCH_CONCURRENCY: usize = 4;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskCachedStorage {
    inner: Arc<dyn Storage>,
    cache: Arc<DiskRangeCache>,
}

impl DiskCachedStorage {
    pub fn wrap(
        inner: Arc<dyn Storage>,
        root: PathBuf,
        block_size: u64,
    ) -> Result<Arc<dyn Storage>> {
        let cache = Arc::new(DiskRangeCache::new(root, block_size)?);
        Ok(Arc::new(Self { inner, cache }))
    }
}

#[typetag::serde(name = "DiskCachedStorage")]
#[async_trait]
impl Storage for DiskCachedStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let reader = self.inner.reader(path).await?;
        if !is_cacheable(path) {
            return Ok(reader);
        }

        let file_size = self.inner.metadata(path).await?.size;
        Ok(Box::new(DiskCachedFileRead {
            path: path.to_string(),
            file_size,
            inner: reader,
            cache: self.cache.clone(),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.cache.invalidate(path).await?;
        self.inner.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.cache.invalidate(path).await?;
        self.inner.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.cache.invalidate(path).await?;
        self.inner.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.inner.delete_prefix(path).await?;
        self.cache.clear().await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

struct DiskCachedFileRead {
    path: String,
    file_size: u64,
    inner: Box<dyn FileRead>,
    cache: Arc<DiskRangeCache>,
}

#[async_trait]
impl FileRead for DiskCachedFileRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        self.cache
            .read(&self.path, self.file_size, self.inner.as_ref(), range)
            .await
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct DiskRangeCache {
    root: PathBuf,
    block_size: u64,
}

impl DiskRangeCache {
    fn new(root: PathBuf, block_size: u64) -> Result<Self> {
        if block_size == 0 {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "disk cache block size must be greater than zero",
            ));
        }

        std::fs::create_dir_all(&root)
            .map_err(|error| cache_io_error("create cache directory", &root, error))?;
        Ok(Self { root, block_size })
    }

    async fn read(
        &self,
        object_path: &str,
        file_size: u64,
        source: &dyn FileRead,
        range: Range<u64>,
    ) -> Result<Bytes> {
        if range.start > range.end || range.end > file_size {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "invalid range {}..{} for {object_path} with size {file_size}",
                    range.start, range.end
                ),
            ));
        }
        if range.is_empty() {
            return Ok(Bytes::new());
        }

        let first_block = range.start / self.block_size;
        let last_block = (range.end - 1) / self.block_size;
        let blocks: Vec<(u64, Bytes)> = futures::stream::iter(first_block..=last_block)
            .map(|block_index| async move {
                self.read_block(object_path, file_size, source, block_index)
                    .await
                    .map(|bytes| (block_index, bytes))
            })
            .buffered(BLOCK_FETCH_CONCURRENCY)
            .try_collect()
            .await?;

        if blocks.len() == 1 {
            let (block_index, block) = &blocks[0];
            let block_start = block_index * self.block_size;
            let start = (range.start - block_start) as usize;
            let end = (range.end - block_start) as usize;
            return Ok(block.slice(start..end));
        }

        let capacity = usize::try_from(range.end - range.start).map_err(|_| {
            Error::new(
                ErrorKind::DataInvalid,
                "requested range is too large for this platform",
            )
        })?;
        let mut output = BytesMut::with_capacity(capacity);
        for (block_index, block) in blocks {
            let block_start = block_index * self.block_size;
            let block_end = min(block_start + self.block_size, file_size);
            let copy_start = max(range.start, block_start);
            let copy_end = min(range.end, block_end);
            let start = (copy_start - block_start) as usize;
            let end = (copy_end - block_start) as usize;
            output.extend_from_slice(&block[start..end]);
        }

        Ok(output.freeze())
    }

    async fn read_block(
        &self,
        object_path: &str,
        file_size: u64,
        source: &dyn FileRead,
        block_index: u64,
    ) -> Result<Bytes> {
        let block_start = block_index * self.block_size;
        let block_end = min(block_start + self.block_size, file_size);
        let expected_len = usize::try_from(block_end - block_start).map_err(|_| {
            Error::new(
                ErrorKind::DataInvalid,
                "cache block is too large for this platform",
            )
        })?;
        let cache_path = self.block_path(object_path, block_index);

        match fs::read(&cache_path).await {
            Ok(bytes) if bytes.len() == expected_len => return Ok(Bytes::from(bytes)),
            Ok(_) => {
                let _ = fs::remove_file(&cache_path).await;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(cache_io_error("read cache block", &cache_path, error)),
        }

        let bytes = source.read(block_start..block_end).await?;
        if bytes.len() != expected_len {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "short read for {object_path}: expected {expected_len} bytes, got {}",
                    bytes.len()
                ),
            ));
        }

        self.store_block(&cache_path, &bytes).await?;
        Ok(bytes)
    }

    async fn store_block(&self, cache_path: &Path, bytes: &Bytes) -> Result<()> {
        let parent = cache_path.parent().expect("cache block has a parent");
        fs::create_dir_all(parent)
            .await
            .map_err(|error| cache_io_error("create cache block directory", parent, error))?;

        let temp_path = cache_path.with_extension(format!("tmp-{}", Uuid::now_v7()));
        fs::write(&temp_path, bytes)
            .await
            .map_err(|error| cache_io_error("write temporary cache block", &temp_path, error))?;
        if let Err(error) = fs::rename(&temp_path, cache_path).await {
            let _ = fs::remove_file(&temp_path).await;
            return Err(cache_io_error("commit cache block", cache_path, error));
        }

        Ok(())
    }

    async fn invalidate(&self, object_path: &str) -> Result<()> {
        if !is_cacheable(object_path) {
            return Ok(());
        }

        let path = self.object_dir(object_path);
        match fs::remove_dir_all(&path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(cache_io_error("invalidate cached object", &path, error)),
        }
    }

    async fn clear(&self) -> Result<()> {
        match fs::remove_dir_all(&self.root).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(cache_io_error("clear disk cache", &self.root, error)),
        }

        fs::create_dir_all(&self.root)
            .await
            .map_err(|error| cache_io_error("recreate disk cache", &self.root, error))
    }

    fn block_path(&self, object_path: &str, block_index: u64) -> PathBuf {
        self.object_dir(object_path)
            .join(format!("{block_index}.bin"))
    }

    fn object_dir(&self, object_path: &str) -> PathBuf {
        let digest = Sha256::digest(object_path.as_bytes());
        self.root.join(format!("{digest:x}"))
    }
}

fn is_cacheable(path: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, extension)| extension.eq_ignore_ascii_case("parquet"))
}

fn cache_io_error(action: &str, path: &Path, source: std::io::Error) -> Error {
    Error::new(ErrorKind::Unexpected, action)
        .with_context("path", path.display().to_string())
        .with_source(source)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct CountingReader {
        content: Bytes,
        reads: AtomicUsize,
    }

    #[async_trait]
    impl FileRead for CountingReader {
        async fn read(&self, range: Range<u64>) -> Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.content.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn caches_aligned_blocks_and_handles_partial_last_block() {
        let root = std::env::temp_dir().join(format!("iceberg-cache-test-{}", Uuid::now_v7()));
        let cache = DiskRangeCache::new(root.clone(), 4).unwrap();
        let reader = CountingReader {
            content: Bytes::from_static(b"0123456789"),
            reads: AtomicUsize::new(0),
        };

        let first = cache.read("s3://bucket/a.parquet", 10, &reader, 1..7).await;
        assert_eq!(first.unwrap(), Bytes::from_static(b"123456"));
        assert_eq!(reader.reads.load(Ordering::SeqCst), 2);

        let cached = cache.read("s3://bucket/a.parquet", 10, &reader, 2..6).await;
        assert_eq!(cached.unwrap(), Bytes::from_static(b"2345"));
        assert_eq!(reader.reads.load(Ordering::SeqCst), 2);

        let last = cache
            .read("s3://bucket/a.parquet", 10, &reader, 8..10)
            .await;
        assert_eq!(last.unwrap(), Bytes::from_static(b"89"));
        assert_eq!(reader.reads.load(Ordering::SeqCst), 3);

        fs::remove_dir_all(root).await.unwrap();
    }
}
