use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

pub type BucketName = String;
pub type ObjectKey = String;
pub type BlobId = String; // SHA256 hex string
pub type ShardIndex = u16;
pub type NodeId = String;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ObjectMetadata {
    pub bucket: BucketName,
    pub key: ObjectKey,
    pub blob_id: BlobId,
    pub size: u64,
    pub etag: String, // MD5 for single-part
    pub sha256: String,
    pub last_modified: String, // ISO 8601
    pub content_type: Option<String>,
    pub shard_map: HashMap<ShardIndex, NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BucketMetadata {
    pub name: BucketName,
    pub created: String, // ISO 8601
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardLocation {
    pub node_id: NodeId,
    pub shard_index: ShardIndex,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PlacementStrategy {
    pub k: u16, // data shards
    pub m: u16, // parity shards
}

impl Default for PlacementStrategy {
    fn default() -> Self {
        Self { k: 2, m: 1 }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: NodeId,
    pub endpoint: String,
    pub healthy: bool,
    pub last_seen: String, // ISO 8601
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub nodes: Vec<NodeInfo>,
    pub placement: PlacementStrategy,
    pub total_storage: u64,
    pub used_storage: u64,
    pub healthy_nodes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListObjectsResponse {
    pub objects: Vec<ObjectMetadata>,
    pub common_prefixes: Vec<String>,
    pub continuation_token: Option<String>,
    pub is_truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutObjectRequest {
    pub bucket: BucketName,
    pub key: ObjectKey,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutObjectResponse {
    pub etag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetObjectRequest {
    pub bucket: BucketName,
    pub key: ObjectKey,
    pub range: Option<(u64, Option<u64>)>, // (start, end)
    pub if_none_match: Option<String>,
    pub if_modified_since: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FragmentInfo {
    pub shard_index: ShardIndex,
    pub node_id: NodeId,
    pub size: u64,
    pub checksum: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct RepairTask {
    pub id: Uuid,
    pub bucket: BucketName,
    pub key: ObjectKey,
    pub blob_id: BlobId,
    pub missing_shards: Vec<ShardIndex>,
    pub created_at: String,
}


pub fn generate_blob_id(content_sha256: &str) -> BlobId {
    content_sha256.to_string()
}

pub fn shard_path(bucket: &str, blob_id: &str, shard_index: ShardIndex) -> String {
    let prefix = &blob_id[0..2.min(blob_id.len())];
    format!("{}/{}/{}.{}", bucket, prefix, blob_id, shard_index)
}