use common::{
    BlobId, BucketMetadata, BucketName, EdgeObjectError, NodeId, ObjectKey, ObjectMetadata,
    PlacementStrategy,
};
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use tracing::{debug, info};

// Helper to convert redb errors to EdgeObjectError
fn db_err(e: redb::Error) -> EdgeObjectError {
    EdgeObjectError::Database(e.to_string())
}

// ReDB table definitions
const BUCKETS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("buckets");
const OBJECTS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("objects");
const CONFIG_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("config");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorState {
    pub placement: PlacementStrategy,
    pub storage_nodes: Vec<NodeId>,
    pub node_health: HashMap<NodeId, bool>,
}

pub struct MetadataStore {
    db: Database,
}

impl MetadataStore {
    pub fn new(db_path: impl AsRef<Path>) -> Result<Self, EdgeObjectError> {
        let db = Database::create(db_path)
            .map_err(|e| EdgeObjectError::Database(e.to_string()))?;

        // Initialize tables
        let write_txn = db.begin_write()
            .map_err(|e| EdgeObjectError::Database(e.to_string()))?;
        {
            let _buckets_table = write_txn.open_table(BUCKETS_TABLE)
                .map_err(|e| EdgeObjectError::Database(e.to_string()))?;
            let _objects_table = write_txn.open_table(OBJECTS_TABLE)
                .map_err(|e| EdgeObjectError::Database(e.to_string()))?;
            let _config_table = write_txn.open_table(CONFIG_TABLE)
                .map_err(|e| EdgeObjectError::Database(e.to_string()))?;
        }
        write_txn.commit()
            .map_err(|e| EdgeObjectError::Database(e.to_string()))?;

        info!("Initialized metadata store");
        Ok(Self { db })
    }

    // Bucket operations
    pub fn create_bucket(&self, bucket: &BucketName) -> Result<(), EdgeObjectError> {
        let metadata = BucketMetadata {
            name: bucket.clone(),
            created: chrono::Utc::now().to_rfc3339(),
        };

        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(BUCKETS_TABLE)?;
            let serialized = serde_json::to_vec(&metadata)?;
            
            // Check if bucket already exists
            if table.get(bucket.as_str())?.is_some() {
                return Err(EdgeObjectError::BucketAlreadyExists {
                    bucket: bucket.clone(),
                });
            }
            
            table.insert(bucket.as_str(), serialized.as_slice())?;
        }
        write_txn.commit()?;

        debug!(bucket = %bucket, "Created bucket");
        Ok(())
    }

    pub fn delete_bucket(&self, bucket: &BucketName) -> Result<(), EdgeObjectError> {
        let write_txn = self.db.begin_write()?;
        {
            let mut buckets_table = write_txn.open_table(BUCKETS_TABLE)?;
            
            // Check if bucket exists
            if buckets_table.get(bucket.as_str())?.is_none() {
                return Err(EdgeObjectError::BucketNotFound {
                    bucket: bucket.clone(),
                });
            }

            // Check if bucket is empty
            let objects_table = write_txn.open_table(OBJECTS_TABLE)?;
            let prefix = format!("{}:", bucket);
            let mut iter = objects_table.range(prefix.as_str()..)?;
            if iter.next().is_some() {
                return Err(EdgeObjectError::MetadataCorruption {
                    message: "Cannot delete non-empty bucket".to_string(),
                });
            }

            buckets_table.remove(bucket.as_str())?;
        }
        write_txn.commit()?;

        debug!(bucket = %bucket, "Deleted bucket");
        Ok(())
    }

    pub fn list_buckets(&self) -> Result<Vec<BucketMetadata>, EdgeObjectError> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(BUCKETS_TABLE)?;

        let mut buckets = Vec::new();
        for item in table.iter()? {
            let (_, value) = item?;
            let metadata: BucketMetadata = serde_json::from_slice(value.value())?;
            buckets.push(metadata);
        }

        buckets.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(buckets)
    }

    pub fn bucket_exists(&self, bucket: &BucketName) -> Result<bool, EdgeObjectError> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(BUCKETS_TABLE)?;
        let exists = table.get(bucket.as_str())?.is_some();
        Ok(exists)
    }

    // Object operations
    fn object_key(bucket: &BucketName, key: &ObjectKey) -> String {
        format!("{}:{}", bucket, key)
    }

    pub fn put_object(&self, metadata: ObjectMetadata) -> Result<(), EdgeObjectError> {
        let object_key = Self::object_key(&metadata.bucket, &metadata.key);
        
        // Verify bucket exists first
        if !self.bucket_exists(&metadata.bucket)? {
            return Err(EdgeObjectError::BucketNotFound {
                bucket: metadata.bucket.clone(),
            });
        }

        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(OBJECTS_TABLE)?;
            let serialized = serde_json::to_vec(&metadata)?;
            table.insert(object_key.as_str(), serialized.as_slice())?;
        }
        write_txn.commit()?;

        debug!(
            bucket = %metadata.bucket,
            key = %metadata.key,
            blob_id = %metadata.blob_id,
            "Stored object metadata"
        );
        Ok(())
    }

    pub fn get_object(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<ObjectMetadata, EdgeObjectError> {
        let object_key = Self::object_key(bucket, key);
        
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(OBJECTS_TABLE)?;

        let result = match table.get(object_key.as_str())? {
            Some(value) => {
                let metadata: ObjectMetadata = serde_json::from_slice(value.value())?;
                Ok(metadata)
            }
            None => Err(EdgeObjectError::ObjectNotFound {
                bucket: bucket.clone(),
                key: key.clone(),
            }),
        };
        result
    }

    pub fn delete_object(&self, bucket: &BucketName, key: &ObjectKey) -> Result<(), EdgeObjectError> {
        let object_key = Self::object_key(bucket, key);
        
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(OBJECTS_TABLE)?;
            
            // Check if object exists
            if table.get(object_key.as_str())?.is_none() {
                return Err(EdgeObjectError::ObjectNotFound {
                    bucket: bucket.clone(),
                    key: key.clone(),
                });
            }
            
            table.remove(object_key.as_str())?;
        }
        write_txn.commit()?;

        debug!(bucket = %bucket, key = %key, "Deleted object metadata");
        Ok(())
    }

    pub fn object_exists(&self, bucket: &BucketName, key: &ObjectKey) -> Result<bool, EdgeObjectError> {
        let object_key = Self::object_key(bucket, key);
        
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(OBJECTS_TABLE)?;
        let exists = table.get(object_key.as_str())?.is_some();
        Ok(exists)
    }

    pub fn list_objects(
        &self,
        bucket: &BucketName,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        max_keys: Option<usize>,
        continuation_token: Option<&str>,
    ) -> Result<(Vec<ObjectMetadata>, Vec<String>, Option<String>), EdgeObjectError> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(OBJECTS_TABLE)?;

        let bucket_prefix = format!("{}:", bucket);
        let start_key = if let Some(token) = continuation_token {
            format!("{}:{}", bucket, token)
        } else {
            bucket_prefix.clone()
        };

        let mut objects = Vec::new();
        let mut common_prefixes = std::collections::HashSet::new();
        let max_keys = max_keys.unwrap_or(1000).min(1000); // Cap at 1000 like S3
        let mut count = 0;
        let mut next_continuation_token = None;

        for item in table.range(start_key.as_str()..)? {
            let (key_bytes, value_bytes) = item?;
            let full_key = key_bytes.value();
            
            // Stop if we've moved past this bucket
            if !full_key.starts_with(&bucket_prefix) {
                break;
            }

            // Extract the object key (remove bucket prefix)
            let object_key = &full_key[bucket_prefix.len()..];

            // Apply prefix filter
            if let Some(prefix) = prefix {
                if !object_key.starts_with(prefix) {
                    continue;
                }
            }

            // Handle delimiter logic
            if let Some(delimiter) = delimiter {
                let search_start = prefix.map(|p| p.len()).unwrap_or(0);
                if let Some(delim_pos) = object_key[search_start..].find(delimiter) {
                    let common_prefix = &object_key[..search_start + delim_pos + delimiter.len()];
                    common_prefixes.insert(common_prefix.to_string());
                    continue;
                }
            }

            // Parse object metadata
            let metadata: ObjectMetadata = serde_json::from_slice(value_bytes.value())?;
            objects.push(metadata);

            count += 1;
            if count >= max_keys {
                // Set continuation token for next request
                next_continuation_token = Some(object_key.to_string());
                break;
            }
        }

        let common_prefixes: Vec<String> = common_prefixes.into_iter().collect();
        
        Ok((objects, common_prefixes, next_continuation_token))
    }

    // Configuration operations
    pub fn save_coordinator_state(&self, state: &CoordinatorState) -> Result<(), EdgeObjectError> {
        let write_txn = self.db.begin_write()?;
        {
            let mut table = write_txn.open_table(CONFIG_TABLE)?;
            let serialized = serde_json::to_vec(state)?;
            table.insert("coordinator_state", serialized.as_slice())?;
        }
        write_txn.commit()?;

        debug!("Saved coordinator state");
        Ok(())
    }

    pub fn load_coordinator_state(&self) -> Result<Option<CoordinatorState>, EdgeObjectError> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(CONFIG_TABLE)?;

        let result = match table.get("coordinator_state")? {
            Some(value) => {
                let state: CoordinatorState = serde_json::from_slice(value.value())?;
                Ok(Some(state))
            }
            None => Ok(None),
        };
        result
    }

    // Get objects by blob ID (for repair operations)
    pub fn get_objects_by_blob_id(&self, blob_id: &BlobId) -> Result<Vec<ObjectMetadata>, EdgeObjectError> {
        let read_txn = self.db.begin_read()?;
        let table = read_txn.open_table(OBJECTS_TABLE)?;

        let mut objects = Vec::new();
        for item in table.iter()? {
            let (_, value) = item?;
            let metadata: ObjectMetadata = serde_json::from_slice(value.value())?;
            if metadata.blob_id == *blob_id {
                objects.push(metadata);
            }
        }

        Ok(objects)
    }

    pub fn compact(&mut self) -> Result<(), EdgeObjectError> {
        // ReDB handles compaction automatically, but we can trigger it if needed
        self.db.compact()?;
        info!("Compacted metadata database");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn setup_store() -> (TempDir, MetadataStore) {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let store = MetadataStore::new(&db_path).unwrap();
        (temp_dir, store)
    }

    #[tokio::test]
    async fn test_bucket_operations() {
        let (_temp_dir, store) = setup_store();
        let bucket = "test-bucket".to_string();

        // Create bucket
        store.create_bucket(&bucket).unwrap();
        assert!(store.bucket_exists(&bucket).unwrap());

        // Try to create again - should fail
        assert!(store.create_bucket(&bucket).is_err());

        // List buckets
        let buckets = store.list_buckets().unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].name, bucket);

        // Delete bucket
        store.delete_bucket(&bucket).unwrap();
        assert!(!store.bucket_exists(&bucket).unwrap());

        // Delete non-existent bucket should fail
        assert!(store.delete_bucket(&bucket).is_err());
    }

    #[tokio::test]
    async fn test_object_operations() {
        let (_temp_dir, store) = setup_store();
        let bucket = "test-bucket".to_string();
        let key = "test-key".to_string();

        // Create bucket first
        store.create_bucket(&bucket).unwrap();

        let metadata = ObjectMetadata {
            bucket: bucket.clone(),
            key: key.clone(),
            blob_id: "abcdef123456".to_string(),
            size: 1024,
            etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
            last_modified: chrono::Utc::now().to_rfc3339(),
            content_type: Some("text/plain".to_string()),
            shard_map: HashMap::new(),
        };

        // Put object
        store.put_object(metadata.clone()).unwrap();
        assert!(store.object_exists(&bucket, &key).unwrap());

        // Get object
        let retrieved = store.get_object(&bucket, &key).unwrap();
        assert_eq!(retrieved.blob_id, metadata.blob_id);
        assert_eq!(retrieved.size, metadata.size);

        // Delete object
        store.delete_object(&bucket, &key).unwrap();
        assert!(!store.object_exists(&bucket, &key).unwrap());

        // Get deleted object should fail
        assert!(store.get_object(&bucket, &key).is_err());
    }

    #[tokio::test]
    async fn test_list_objects() {
        let (_temp_dir, store) = setup_store();
        let bucket = "test-bucket".to_string();

        // Create bucket
        store.create_bucket(&bucket).unwrap();

        // Create test objects
        let objects = vec![
            ("file1.txt", "blob1"),
            ("file2.txt", "blob2"),
            ("dir/file3.txt", "blob3"),
            ("dir/file4.txt", "blob4"),
            ("other.txt", "blob5"),
        ];

        for (key, blob_id) in &objects {
            let metadata = ObjectMetadata {
                bucket: bucket.clone(),
                key: key.to_string(),
                blob_id: blob_id.to_string(),
                size: 100,
                etag: "test".to_string(),
                sha256: "test".to_string(),
                last_modified: chrono::Utc::now().to_rfc3339(),
                content_type: None,
                shard_map: HashMap::new(),
            };
            store.put_object(metadata).unwrap();
        }

        // List all objects
        let (objects, prefixes, token) = store.list_objects(&bucket, None, None, None, None).unwrap();
        assert_eq!(objects.len(), 5);
        assert!(prefixes.is_empty());
        assert!(token.is_none());

        // List with prefix
        let (objects, _, _) = store.list_objects(&bucket, Some("file"), None, None, None).unwrap();
        assert_eq!(objects.len(), 2); // file1.txt, file2.txt

        // List with delimiter
        let (objects, prefixes, _) = store.list_objects(&bucket, None, Some("/"), None, None).unwrap();
        assert_eq!(objects.len(), 3); // file1.txt, file2.txt, other.txt
        assert_eq!(prefixes.len(), 1); // dir/
        assert_eq!(prefixes[0], "dir/");

        // List with max_keys
        let (objects, _, token) = store.list_objects(&bucket, None, None, Some(2), None).unwrap();
        assert_eq!(objects.len(), 2);
        assert!(token.is_some());
    }

    #[tokio::test]
    async fn test_coordinator_state() {
        let (_temp_dir, store) = setup_store();

        let state = CoordinatorState {
            placement: PlacementStrategy { k: 2, m: 1 },
            storage_nodes: vec!["node1".to_string(), "node2".to_string(), "node3".to_string()],
            node_health: [
                ("node1".to_string(), true),
                ("node2".to_string(), true),
                ("node3".to_string(), false),
            ].iter().cloned().collect(),
        };

        // Save state
        store.save_coordinator_state(&state).unwrap();

        // Load state
        let loaded = store.load_coordinator_state().unwrap().unwrap();
        assert_eq!(loaded.placement.k, state.placement.k);
        assert_eq!(loaded.placement.m, state.placement.m);
        assert_eq!(loaded.storage_nodes, state.storage_nodes);
        assert_eq!(loaded.node_health, state.node_health);
    }
}