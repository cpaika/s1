use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub bind_addr: String,
    pub data_dir: String,
    pub node_id: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:8080".to_string(),
            data_dir: "/var/lib/edge-obj".to_string(),
            node_id: format!("node-{}", uuid::Uuid::new_v4()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorConfig {
    pub bind_addr: String,
    pub db_path: String,
    pub storage_nodes: Vec<String>, // endpoints
    pub k: u16,
    pub m: u16,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:8081".to_string(),
            db_path: "/var/lib/edge-obj/coordinator.db".to_string(),
            storage_nodes: vec![
                "http://storage-0:8080".to_string(),
                "http://storage-1:8080".to_string(),
                "http://storage-2:8080".to_string(),
            ],
            k: 2,
            m: 1,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayConfig {
    pub bind_addr: String,
    pub coordinator_endpoint: String,
    pub max_body_size: usize,
    pub upload_timeout_secs: u64,
    pub download_timeout_secs: u64,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:8082".to_string(),
            coordinator_endpoint: "http://coordinator:8081".to_string(),
            max_body_size: 1024 * 1024 * 1024, // 1GB
            upload_timeout_secs: 300,
            download_timeout_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepairerConfig {
    pub coordinator_endpoint: String,
    pub check_interval_secs: u64,
    pub repair_timeout_secs: u64,
}

impl Default for RepairerConfig {
    fn default() -> Self {
        Self {
            coordinator_endpoint: "http://coordinator:8081".to_string(),
            check_interval_secs: 300, // 5 minutes
            repair_timeout_secs: 600, // 10 minutes
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalConfig {
    pub base_url: String,
    pub bucket: String,
    pub prefix: String,
    pub concurrency: usize,
    pub duration_secs: u64,
    pub chaos_interval_secs: u64,
    pub obj_size_bytes: usize,
    pub parquet_rows: usize,
}

impl Default for EvalConfig {
    fn default() -> Self {
        Self {
            base_url: "http://gateway:8082".to_string(),
            bucket: "test-bucket".to_string(),
            prefix: "test/".to_string(),
            concurrency: 10,
            duration_secs: 600, // 10 minutes
            chaos_interval_secs: 120, // 2 minutes
            obj_size_bytes: 1024 * 1024, // 1MB
            parquet_rows: 10000,
        }
    }
}