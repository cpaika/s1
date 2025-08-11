mod common;

use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::sync::RwLock;

use common::{
    BucketMetadata, CoordinatorConfig, EdgeObjectError, ErasureCoder, 
    GatewayConfig, ObjectMetadata, PlacementStrategy, RepairerConfig, StorageConfig
};
use coordinator::{MetadataStore, PlacementEngine};
use storage_node::Storage;
use crate::common::{create_test_metadata_store, create_test_storage};

/// Integration tests that test components together without external processes
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_metadata_store_operations() {
        let (metadata, _temp_dir) = create_test_metadata_store().await;

        // Test bucket operations
        let bucket = BucketMetadata {
            name: "test-bucket".to_string(),
            created: chrono::Utc::now().to_rfc3339(),
        };

        metadata.create_bucket(&bucket).await.unwrap();
        assert!(metadata.bucket_exists(&bucket.name).unwrap());

        let buckets = metadata.list_buckets().unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].name, "test-bucket");

        // Test object operations
        let object_metadata = ObjectMetadata {
            bucket: "test-bucket".to_string(),
            key: "test-object.txt".to_string(),
            blob_id: "abc123".to_string(),
            size: 1024,
            etag: "etag123".to_string(),
            sha256: "sha256hash".to_string(),
            last_modified: chrono::Utc::now().to_rfc3339(),
            content_type: Some("text/plain".to_string()),
            shard_map: HashMap::new(),
        };

        metadata.put_object(&object_metadata).await.unwrap();
        assert!(metadata.object_exists(&object_metadata.bucket, &object_metadata.key).unwrap());

        let retrieved = metadata.get_object(&object_metadata.bucket, &object_metadata.key).await.unwrap();
        assert_eq!(retrieved.blob_id, object_metadata.blob_id);
        assert_eq!(retrieved.size, object_metadata.size);

        // Test listing objects
        let objects = metadata.list_objects(&object_metadata.bucket, None, None, None, 1000).await.unwrap();
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].key, "test-object.txt");

        // Clean up
        metadata.delete_object(&object_metadata.bucket, &object_metadata.key).await.unwrap();
        assert!(!metadata.object_exists(&object_metadata.bucket, &object_metadata.key).unwrap());

        metadata.delete_bucket(&bucket.name).await.unwrap();
        assert!(!metadata.bucket_exists(&bucket.name).unwrap());
    }

    #[tokio::test]
    async fn test_storage_operations() {
        let (storage, _temp_dir) = create_test_storage().await;

        let bucket = "test-bucket";
        let blob_id = "test-blob";
        let shard_index = 0;
        let test_data = b"Hello, storage!";

        // Create bucket directory
        storage.create_bucket(bucket).await.unwrap();

        // Write shard
        let checksum = storage.write_shard(bucket, blob_id, shard_index, test_data).await.unwrap();
        assert!(!checksum.is_empty());

        // Check shard exists
        assert!(storage.shard_exists(bucket, blob_id, shard_index).await.unwrap());

        // Read shard
        let read_data = storage.read_shard(bucket, blob_id, shard_index).await.unwrap();
        assert_eq!(read_data, test_data);

        // Read with range
        let range_data = storage.read_shard_range(bucket, blob_id, shard_index, 7, 14).await.unwrap();
        assert_eq!(range_data, b"storage");

        // Get shard info
        let info = storage.shard_info(bucket, blob_id, shard_index).await.unwrap();
        assert_eq!(info.size, test_data.len() as u64);

        // Delete shard
        storage.delete_shard(bucket, blob_id, shard_index).await.unwrap();
        assert!(!storage.shard_exists(bucket, blob_id, shard_index).await.unwrap());

        // Delete bucket
        storage.delete_bucket(bucket).await.unwrap();
    }

    #[tokio::test]
    async fn test_placement_engine() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec![
            "node-1".to_string(),
            "node-2".to_string(),
            "node-3".to_string(),
        ];

        let engine = PlacementEngine::new(strategy.clone(), nodes.clone());

        // Test object placement
        let placement = engine.place_object("bucket", "object", 1000).await.unwrap();
        
        assert_eq!(placement.len(), 3); // k + m = 3
        
        // All shards should be placed on different nodes
        let placed_nodes: std::collections::HashSet<String> = placement.values().cloned().collect();
        assert_eq!(placed_nodes.len(), 3);

        // Test deterministic placement
        let placement2 = engine.place_object("bucket", "object", 1000).await.unwrap();
        assert_eq!(placement, placement2);

        // Test node health management
        engine.update_node_health("node-1", false).await.unwrap();
        let healthy_nodes = engine.get_healthy_nodes().await;
        assert_eq!(healthy_nodes.len(), 2);

        // Test repair placement
        let missing_shards = vec![0];
        let repair_placement = engine.place_repair("bucket", "object", &missing_shards).await.unwrap();
        
        assert_eq!(repair_placement.len(), 1);
        assert!(repair_placement.contains_key(&0));
        
        // Should not place on unhealthy node
        assert_ne!(repair_placement.get(&0).unwrap(), "node-1");
    }

    #[tokio::test]
    async fn test_erasure_coding_integration() {
        let coder = ErasureCoder::new(2, 1).unwrap();
        
        // Test data
        let original_data = b"Hello, Erasure Coding! This is a test message that will be encoded and then decoded.";
        
        // Encode
        let shards = coder.encode(original_data).unwrap();
        assert_eq!(shards.len(), 3); // k + m = 3
        
        // Test full reconstruction
        let mut shard_options = vec![
            Some(shards[0].clone()),
            Some(shards[1].clone()),
            Some(shards[2].clone()),
        ];
        
        let reconstructed = coder.decode(shard_options.clone(), original_data.len() as u64).unwrap();
        assert_eq!(reconstructed, original_data);
        
        // Test partial reconstruction (missing one data shard)
        shard_options[0] = None;
        let reconstructed = coder.decode(shard_options.clone(), original_data.len() as u64).unwrap();
        assert_eq!(reconstructed, original_data);
        
        // Test partial reconstruction (missing parity shard)
        shard_options[0] = Some(shards[0].clone());
        shard_options[2] = None;
        let reconstructed = coder.decode(shard_options, original_data.len() as u64).unwrap();
        assert_eq!(reconstructed, original_data);
        
        // Test reconstruction failure (missing too many shards)
        let shard_options = vec![
            None,
            None,
            Some(shards[2].clone()),
        ];
        
        let result = coder.decode(shard_options, original_data.len() as u64);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_end_to_end_object_flow() {
        // Set up components
        let (metadata, _temp_dir_meta) = create_test_metadata_store().await;
        let (storage1, _temp_dir_1) = create_test_storage().await;
        let (storage2, _temp_dir_2) = create_test_storage().await;
        let (storage3, _temp_dir_3) = create_test_storage().await;
        
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node-1".to_string(), "node-2".to_string(), "node-3".to_string()];
        let placement_engine = PlacementEngine::new(strategy.clone(), nodes);
        
        let coder = ErasureCoder::new(strategy.k, strategy.m).unwrap();
        
        // Create bucket in all storages
        let bucket = "integration-test";
        storage1.create_bucket(bucket).await.unwrap();
        storage2.create_bucket(bucket).await.unwrap();
        storage3.create_bucket(bucket).await.unwrap();
        
        let bucket_metadata = BucketMetadata {
            name: bucket.to_string(),
            created: chrono::Utc::now().to_rfc3339(),
        };
        metadata.create_bucket(&bucket_metadata).await.unwrap();
        
        // Test object
        let object_key = "test-file.txt";
        let original_data = b"This is a test file that will be stored using erasure coding across multiple storage nodes.";
        let blob_id = format!("{:x}", sha2::Sha256::digest(original_data));
        
        // Encode data
        let shards = coder.encode(original_data).unwrap();
        assert_eq!(shards.len(), 3);
        
        // Get placement
        let shard_map = placement_engine.place_object(bucket, object_key, original_data.len() as u64).await.unwrap();
        
        // Store shards (simulate gateway behavior)
        let storages = [&storage1, &storage2, &storage3];
        for (&shard_index, node_id) in &shard_map {
            let storage = match node_id.as_str() {
                "node-1" => &storage1,
                "node-2" => &storage2,
                "node-3" => &storage3,
                _ => panic!("Unknown node: {}", node_id),
            };
            
            let shard_data = &shards[shard_index as usize];
            storage.write_shard(bucket, &blob_id, shard_index, shard_data).await.unwrap();
        }
        
        // Store metadata
        let object_metadata = ObjectMetadata {
            bucket: bucket.to_string(),
            key: object_key.to_string(),
            blob_id: blob_id.clone(),
            size: original_data.len() as u64,
            etag: format!("{:x}", md5::compute(original_data)),
            sha256: format!("{:x}", sha2::Sha256::digest(original_data)),
            last_modified: chrono::Utc::now().to_rfc3339(),
            content_type: Some("text/plain".to_string()),
            shard_map: shard_map.clone(),
        };
        metadata.put_object(&object_metadata).await.unwrap();
        
        // Retrieve and reconstruct (simulate gateway behavior)
        let retrieved_metadata = metadata.get_object(bucket, object_key).await.unwrap();
        
        let mut downloaded_shards = vec![None; 3];
        for (&shard_index, node_id) in &retrieved_metadata.shard_map {
            let storage = match node_id.as_str() {
                "node-1" => &storage1,
                "node-2" => &storage2,
                "node-3" => &storage3,
                _ => panic!("Unknown node: {}", node_id),
            };
            
            let shard_data = storage.read_shard(bucket, &blob_id, shard_index).await.unwrap();
            downloaded_shards[shard_index as usize] = Some(shard_data);
        }
        
        // Decode
        let reconstructed_data = coder.decode(downloaded_shards, original_data.len() as u64).unwrap();
        assert_eq!(reconstructed_data, original_data);
        
        // Test partial reconstruction (simulate node failure)
        let mut partial_shards = vec![None; 3];
        
        // Download only 2 out of 3 shards (simulating node failure)
        let mut shard_count = 0;
        for (&shard_index, node_id) in &retrieved_metadata.shard_map {
            if shard_count >= 2 { break; } // Only download 2 shards
            
            let storage = match node_id.as_str() {
                "node-1" => &storage1,
                "node-2" => &storage2,
                "node-3" => &storage3,
                _ => panic!("Unknown node: {}", node_id),
            };
            
            let shard_data = storage.read_shard(bucket, &blob_id, shard_index).await.unwrap();
            partial_shards[shard_index as usize] = Some(shard_data);
            shard_count += 1;
        }
        
        // Should still be able to reconstruct with k=2 shards available
        let reconstructed_data = coder.decode(partial_shards, original_data.len() as u64).unwrap();
        assert_eq!(reconstructed_data, original_data);
    }

    #[tokio::test]
    async fn test_concurrent_metadata_operations() {
        let (metadata, _temp_dir) = create_test_metadata_store().await;
        let metadata = Arc::new(metadata);

        // Create bucket
        let bucket = BucketMetadata {
            name: "concurrent-test".to_string(),
            created: chrono::Utc::now().to_rfc3339(),
        };
        metadata.create_bucket(&bucket).await.unwrap();

        // Spawn concurrent object operations
        let mut tasks = Vec::new();
        for i in 0..10 {
            let metadata = metadata.clone();
            
            let task = tokio::spawn(async move {
                let object_metadata = ObjectMetadata {
                    bucket: "concurrent-test".to_string(),
                    key: format!("object-{}.txt", i),
                    blob_id: format!("blob-{}", i),
                    size: 1024 + i,
                    etag: format!("etag-{}", i),
                    sha256: format!("sha256-{}", i),
                    last_modified: chrono::Utc::now().to_rfc3339(),
                    content_type: Some("text/plain".to_string()),
                    shard_map: HashMap::new(),
                };

                // PUT object
                metadata.put_object(&object_metadata).await.unwrap();
                
                // GET object immediately
                let retrieved = metadata.get_object(&object_metadata.bucket, &object_metadata.key).await.unwrap();
                assert_eq!(retrieved.blob_id, object_metadata.blob_id);
                
                // Verify existence
                assert!(metadata.object_exists(&object_metadata.bucket, &object_metadata.key).unwrap());
            });
            
            tasks.push(task);
        }

        // Wait for all tasks to complete
        for task in tasks {
            task.await.unwrap();
        }

        // Verify all objects were created
        let objects = metadata.list_objects("concurrent-test", None, None, None, 1000).await.unwrap();
        assert_eq!(objects.len(), 10);
        
        // Verify each object has the correct data
        for i in 0..10 {
            let object = metadata.get_object("concurrent-test", &format!("object-{}.txt", i)).await.unwrap();
            assert_eq!(object.size, 1024 + i);
            assert_eq!(object.blob_id, format!("blob-{}", i));
        }
    }

    #[tokio::test]
    async fn test_storage_concurrent_operations() {
        let (storage, _temp_dir) = create_test_storage().await;
        let storage = Arc::new(storage);

        let bucket = "concurrent-storage-test";
        storage.create_bucket(bucket).await.unwrap();

        // Spawn concurrent shard operations
        let mut tasks = Vec::new();
        for i in 0..20 {
            let storage = storage.clone();
            
            let task = tokio::spawn(async move {
                let blob_id = format!("blob-{}", i / 3); // Multiple shards per blob
                let shard_index = (i % 3) as u16;
                let test_data = format!("shard data for {}-{}", blob_id, shard_index).into_bytes();

                // Write shard
                let checksum = storage.write_shard(bucket, &blob_id, shard_index, &test_data).await.unwrap();
                assert!(!checksum.is_empty());

                // Verify existence
                assert!(storage.shard_exists(bucket, &blob_id, shard_index).await.unwrap());

                // Read back
                let read_data = storage.read_shard(bucket, &blob_id, shard_index).await.unwrap();
                assert_eq!(read_data, test_data);

                // Get info
                let info = storage.shard_info(bucket, &blob_id, shard_index).await.unwrap();
                assert_eq!(info.size, test_data.len() as u64);
            });
            
            tasks.push(task);
        }

        // Wait for all tasks to complete
        for task in tasks {
            task.await.unwrap();
        }

        // Verify all shards exist
        for i in 0..20 {
            let blob_id = format!("blob-{}", i / 3);
            let shard_index = (i % 3) as u16;
            assert!(storage.shard_exists(bucket, &blob_id, shard_index).await.unwrap());
        }
    }
}