use std::collections::HashMap;

use common::{
    BucketMetadata, ErasureCoder, ObjectMetadata, PlacementStrategy
};

// Simple integration test for basic erasure coding and types
#[tokio::test]
async fn test_erasure_coding_with_metadata() {
    let strategy = PlacementStrategy { k: 2, m: 1 };
    let coder = ErasureCoder::new(strategy.k, strategy.m).unwrap();
    
    // Test data
    let original_data = b"Integration test data for erasure coding";
    
    // Encode
    let shards = coder.encode(original_data).unwrap();
    assert_eq!(shards.len(), 3); // k + m = 3
    
    // Create object metadata
    let object_metadata = ObjectMetadata {
        bucket: "test-bucket".to_string(),
        key: "test-object.txt".to_string(),
        blob_id: "abc123".to_string(),
        size: original_data.len() as u64,
        etag: "etag123".to_string(),
        sha256: "sha256hash".to_string(),
        last_modified: chrono::Utc::now().to_rfc3339(),
        content_type: Some("text/plain".to_string()),
        shard_map: HashMap::new(),
    };
    
    // Test reconstruction
    let shard_options = vec![
        Some(shards[0].clone()),
        Some(shards[1].clone()),
        Some(shards[2].clone()),
    ];
    
    let reconstructed = coder.decode(shard_options, original_data.len() as u64).unwrap();
    assert_eq!(reconstructed, original_data);
    
    // Test that metadata contains expected values
    assert_eq!(object_metadata.size, original_data.len() as u64);
    assert!(!object_metadata.blob_id.is_empty());
}

#[tokio::test] 
async fn test_placement_strategy() {
    let strategy = PlacementStrategy { k: 2, m: 1 };
    
    // Verify strategy properties
    assert_eq!(strategy.k, 2);
    assert_eq!(strategy.m, 1);
    
    // Test default
    let default_strategy = PlacementStrategy::default();
    assert_eq!(default_strategy.k, 2);
    assert_eq!(default_strategy.m, 1);
}

#[test]
fn test_bucket_metadata_creation() {
    let bucket = BucketMetadata {
        name: "integration-test-bucket".to_string(),
        created: chrono::Utc::now().to_rfc3339(),
    };
    
    assert!(!bucket.name.is_empty());
    assert!(!bucket.created.is_empty());
    
    // Test that timestamp parses correctly
    let parsed = chrono::DateTime::parse_from_rfc3339(&bucket.created);
    assert!(parsed.is_ok());
}