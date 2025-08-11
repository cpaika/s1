// Common utilities for integration tests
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

pub async fn create_test_metadata_store() -> (MetadataStore, TempDir) {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let metadata = MetadataStore::new(db_path.to_str().unwrap()).unwrap();
    (metadata, temp_dir)
}

pub async fn create_test_storage() -> (Storage, TempDir) {
    let temp_dir = TempDir::new().unwrap();
    let config = StorageConfig {
        bind_addr: "127.0.0.1:0".to_string(),
        data_dir: temp_dir.path().to_string_lossy().to_string(),
        node_id: "test-node".to_string(),
    };
    let storage = Storage::new(config).unwrap();
    (storage, temp_dir)
}