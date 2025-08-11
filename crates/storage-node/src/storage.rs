use common::{EdgeObjectError, NodeId, ShardIndex};
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use tokio::fs;
use tracing::{debug, error, info};

pub struct ShardStorage {
    data_dir: PathBuf,
    node_id: NodeId,
}

impl ShardStorage {
    pub fn new(data_dir: impl AsRef<Path>, node_id: NodeId) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            node_id,
        }
    }

    pub async fn init(&self) -> Result<(), EdgeObjectError> {
        fs::create_dir_all(&self.data_dir).await?;
        info!(
            node_id = %self.node_id,
            data_dir = ?self.data_dir,
            "Initialized shard storage"
        );
        Ok(())
    }

    fn shard_file_path(&self, bucket: &str, blob_id: &str, shard_index: ShardIndex) -> PathBuf {
        let prefix = &blob_id[0..2.min(blob_id.len())];
        self.data_dir
            .join(bucket)
            .join(prefix)
            .join(format!("{}.{}", blob_id, shard_index))
    }

    fn temp_file_path(&self, bucket: &str, blob_id: &str, shard_index: ShardIndex) -> PathBuf {
        let shard_path = self.shard_file_path(bucket, blob_id, shard_index);
        shard_path.with_extension(format!("{}.tmp", shard_index))
    }

    pub async fn write_shard(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
        data: &[u8],
    ) -> Result<String, EdgeObjectError> {
        let temp_path = self.temp_file_path(bucket, blob_id, shard_index);
        let final_path = self.shard_file_path(bucket, blob_id, shard_index);

        if let Some(parent) = temp_path.parent() {
            fs::create_dir_all(parent).await?;
        }

        // Compute checksum while writing
        let mut hasher = Sha256::new();
        hasher.update(data);
        let checksum = format!("{:x}", hasher.finalize());

        // Write to temporary file first
        let mut temp_file = File::create(&temp_path)?;
        temp_file.write_all(data)?;
        temp_file.sync_all()?; // fsync data
        drop(temp_file);

        // Atomic rename
        std::fs::rename(&temp_path, &final_path)?;

        // Fsync parent directory to ensure rename is durable
        if let Some(parent) = final_path.parent() {
            let parent_file = File::open(parent)?;
            parent_file.sync_all()?;
        }

        debug!(
            node_id = %self.node_id,
            bucket = %bucket,
            blob_id = %blob_id,
            shard_index = %shard_index,
            checksum = %checksum,
            size = %data.len(),
            "Wrote shard"
        );

        Ok(checksum)
    }

    pub async fn read_shard(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
    ) -> Result<Vec<u8>, EdgeObjectError> {
        let file_path = self.shard_file_path(bucket, blob_id, shard_index);

        match fs::read(&file_path).await {
            Ok(data) => {
                debug!(
                    node_id = %self.node_id,
                    bucket = %bucket,
                    blob_id = %blob_id,
                    shard_index = %shard_index,
                    size = %data.len(),
                    "Read shard"
                );
                Ok(data)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(EdgeObjectError::ObjectNotFound {
                bucket: bucket.to_string(),
                key: format!("{}.{}", blob_id, shard_index),
            }),
            Err(e) => Err(EdgeObjectError::Io(e)),
        }
    }

    pub async fn read_shard_range(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
        range: (u64, u64), // (start, end) inclusive
    ) -> Result<Vec<u8>, EdgeObjectError> {
        let file_path = self.shard_file_path(bucket, blob_id, shard_index);

        let mut file = File::open(&file_path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                EdgeObjectError::ObjectNotFound {
                    bucket: bucket.to_string(),
                    key: format!("{}.{}", blob_id, shard_index),
                }
            } else {
                EdgeObjectError::Io(e)
            }
        })?;

        let (start, end) = range;
        let read_len = (end - start + 1) as usize;

        file.seek(SeekFrom::Start(start))?;

        let mut buffer = vec![0u8; read_len];
        file.read_exact(&mut buffer)?;

        debug!(
            node_id = %self.node_id,
            bucket = %bucket,
            blob_id = %blob_id,
            shard_index = %shard_index,
            start = %start,
            end = %end,
            read_len = %read_len,
            "Read shard range"
        );

        Ok(buffer)
    }

    pub async fn delete_shard(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
    ) -> Result<(), EdgeObjectError> {
        let file_path = self.shard_file_path(bucket, blob_id, shard_index);

        match fs::remove_file(&file_path).await {
            Ok(_) => {
                debug!(
                    node_id = %self.node_id,
                    bucket = %bucket,
                    blob_id = %blob_id,
                    shard_index = %shard_index,
                    "Deleted shard"
                );
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Already deleted, not an error
                Ok(())
            }
            Err(e) => Err(EdgeObjectError::Io(e)),
        }
    }

    pub async fn shard_exists(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
    ) -> Result<bool, EdgeObjectError> {
        let file_path = self.shard_file_path(bucket, blob_id, shard_index);
        Ok(fs::metadata(&file_path).await.is_ok())
    }

    pub async fn shard_size(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
    ) -> Result<u64, EdgeObjectError> {
        let file_path = self.shard_file_path(bucket, blob_id, shard_index);
        let metadata = fs::metadata(&file_path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                EdgeObjectError::ObjectNotFound {
                    bucket: bucket.to_string(),
                    key: format!("{}.{}", blob_id, shard_index),
                }
            } else {
                EdgeObjectError::Io(e)
            }
        })?;
        Ok(metadata.len())
    }

    pub async fn verify_shard_checksum(
        &self,
        bucket: &str,
        blob_id: &str,
        shard_index: ShardIndex,
        expected_checksum: &str,
    ) -> Result<bool, EdgeObjectError> {
        let data = self.read_shard(bucket, blob_id, shard_index).await?;
        let mut hasher = Sha256::new();
        hasher.update(&data);
        let actual_checksum = format!("{:x}", hasher.finalize());
        Ok(actual_checksum == expected_checksum)
    }

    pub async fn list_shards_for_blob(
        &self,
        bucket: &str,
        blob_id: &str,
    ) -> Result<Vec<ShardIndex>, EdgeObjectError> {
        let prefix = &blob_id[0..2.min(blob_id.len())];
        let blob_dir = self.data_dir.join(bucket).join(prefix);

        if !fs::metadata(&blob_dir).await.is_ok() {
            return Ok(Vec::new());
        }

        let mut dir = fs::read_dir(&blob_dir).await?;
        let mut shards = Vec::new();

        while let Some(entry) = dir.next_entry().await? {
            let file_name = entry.file_name();
            let file_name_str = file_name.to_string_lossy();

            if file_name_str.starts_with(blob_id) && file_name_str.contains('.') {
                if let Some(shard_part) = file_name_str.split('.').nth(1) {
                    if let Ok(shard_index) = shard_part.parse::<ShardIndex>() {
                        shards.push(shard_index);
                    }
                }
            }
        }

        shards.sort_unstable();
        Ok(shards)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use uuid::Uuid;

    fn setup_storage() -> (TempDir, ShardStorage) {
        let temp_dir = TempDir::new().unwrap();
        let node_id = Uuid::new_v4().to_string();
        let storage = ShardStorage::new(temp_dir.path(), node_id);
        (temp_dir, storage)
    }

    #[tokio::test]
    async fn test_write_and_read_shard() {
        let (_temp_dir, storage) = setup_storage();
        storage.init().await.unwrap();

        let bucket = "test-bucket";
        let blob_id = "abcdef1234567890";
        let shard_index = 0;
        let data = b"Hello, World!";

        let checksum = storage
            .write_shard(bucket, blob_id, shard_index, data)
            .await
            .unwrap();

        let read_data = storage
            .read_shard(bucket, blob_id, shard_index)
            .await
            .unwrap();

        assert_eq!(read_data, data);
        assert!(!checksum.is_empty());

        // Verify checksum
        assert!(storage
            .verify_shard_checksum(bucket, blob_id, shard_index, &checksum)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn test_atomic_write() {
        let (_temp_dir, storage) = setup_storage();
        storage.init().await.unwrap();

        let bucket = "test-bucket";
        let blob_id = "abcdef1234567890";
        let shard_index = 0;
        let data = b"Test data for atomic write";

        // Write should be atomic - either succeeds completely or fails
        let checksum = storage
            .write_shard(bucket, blob_id, shard_index, data)
            .await
            .unwrap();

        // File should exist and be readable
        assert!(storage
            .shard_exists(bucket, blob_id, shard_index)
            .await
            .unwrap());

        let read_data = storage
            .read_shard(bucket, blob_id, shard_index)
            .await
            .unwrap();

        assert_eq!(read_data, data);

        // Temporary file should not exist
        let temp_path = storage.temp_file_path(bucket, blob_id, shard_index);
        assert!(!temp_path.exists());
    }

    #[tokio::test]
    async fn test_range_read() {
        let (_temp_dir, storage) = setup_storage();
        storage.init().await.unwrap();

        let bucket = "test-bucket";
        let blob_id = "abcdef1234567890";
        let shard_index = 0;
        let data = b"0123456789abcdefghijklmnopqrstuvwxyz"; // 36 bytes

        storage
            .write_shard(bucket, blob_id, shard_index, data)
            .await
            .unwrap();

        // Test various range reads
        let range_data = storage
            .read_shard_range(bucket, blob_id, shard_index, (0, 9))
            .await
            .unwrap();
        assert_eq!(range_data, b"0123456789");

        let range_data = storage
            .read_shard_range(bucket, blob_id, shard_index, (10, 15))
            .await
            .unwrap();
        assert_eq!(range_data, b"abcdef");

        let range_data = storage
            .read_shard_range(bucket, blob_id, shard_index, (30, 35))
            .await
            .unwrap();
        assert_eq!(range_data, b"uvwxyz");

        // Single byte range
        let range_data = storage
            .read_shard_range(bucket, blob_id, shard_index, (5, 5))
            .await
            .unwrap();
        assert_eq!(range_data, b"5");
    }

    #[tokio::test]
    async fn test_shard_operations() {
        let (_temp_dir, storage) = setup_storage();
        storage.init().await.unwrap();

        let bucket = "test-bucket";
        let blob_id = "abcdef1234567890";
        let shard_index = 0;
        let data = b"Test shard operations";

        // Initially shard should not exist
        assert!(!storage
            .shard_exists(bucket, blob_id, shard_index)
            .await
            .unwrap());

        // Write shard
        storage
            .write_shard(bucket, blob_id, shard_index, data)
            .await
            .unwrap();

        // Now it should exist
        assert!(storage
            .shard_exists(bucket, blob_id, shard_index)
            .await
            .unwrap());

        // Check size
        let size = storage
            .shard_size(bucket, blob_id, shard_index)
            .await
            .unwrap();
        assert_eq!(size, data.len() as u64);

        // List shards for blob
        let shards = storage.list_shards_for_blob(bucket, blob_id).await.unwrap();
        assert_eq!(shards, vec![shard_index]);

        // Delete shard
        storage
            .delete_shard(bucket, blob_id, shard_index)
            .await
            .unwrap();

        // Should not exist anymore
        assert!(!storage
            .shard_exists(bucket, blob_id, shard_index)
            .await
            .unwrap());

        // Delete again should not error
        storage
            .delete_shard(bucket, blob_id, shard_index)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_multiple_shards() {
        let (_temp_dir, storage) = setup_storage();
        storage.init().await.unwrap();

        let bucket = "test-bucket";
        let blob_id = "abcdef1234567890";
        let data1 = b"Shard 0 data";
        let data2 = b"Shard 1 data";
        let data3 = b"Shard 2 data";

        // Write multiple shards
        storage.write_shard(bucket, blob_id, 0, data1).await.unwrap();
        storage.write_shard(bucket, blob_id, 1, data2).await.unwrap();
        storage.write_shard(bucket, blob_id, 2, data3).await.unwrap();

        // List all shards
        let shards = storage.list_shards_for_blob(bucket, blob_id).await.unwrap();
        assert_eq!(shards, vec![0, 1, 2]);

        // Read each shard
        let read1 = storage.read_shard(bucket, blob_id, 0).await.unwrap();
        let read2 = storage.read_shard(bucket, blob_id, 1).await.unwrap();
        let read3 = storage.read_shard(bucket, blob_id, 2).await.unwrap();

        assert_eq!(read1, data1);
        assert_eq!(read2, data2);
        assert_eq!(read3, data3);
    }

    #[tokio::test]
    async fn test_non_existent_shard() {
        let (_temp_dir, storage) = setup_storage();
        storage.init().await.unwrap();

        let bucket = "test-bucket";
        let blob_id = "nonexistent";
        let shard_index = 0;

        // Reading non-existent shard should fail
        let result = storage.read_shard(bucket, blob_id, shard_index).await;
        assert!(matches!(result, Err(EdgeObjectError::ObjectNotFound { .. })));

        // Range read of non-existent shard should fail
        let result = storage
            .read_shard_range(bucket, blob_id, shard_index, (0, 10))
            .await;
        assert!(matches!(result, Err(EdgeObjectError::ObjectNotFound { .. })));

        // Size check of non-existent shard should fail
        let result = storage.shard_size(bucket, blob_id, shard_index).await;
        assert!(matches!(result, Err(EdgeObjectError::ObjectNotFound { .. })));
    }
}