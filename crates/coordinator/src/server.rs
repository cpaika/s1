use crate::{metadata::MetadataStore, placement::PlacementEngine, metrics::CoordinatorMetrics};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{delete, get, post},
    Router,
};
use common::{
    BucketMetadata, BucketName, ClusterStatus, CoordinatorConfig, EdgeObjectError, 
    ListObjectsResponse, NodeId, ObjectKey, ObjectMetadata, PlacementStrategy, ShardIndex,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tokio::net::TcpListener;
use tracing::{debug, error, info, warn};

#[derive(Clone)]
pub struct CoordinatorState {
    pub metadata: Arc<MetadataStore>,
    pub placement: Arc<RwLock<PlacementEngine>>,
    pub metrics: Arc<CoordinatorMetrics>,
    pub config: CoordinatorConfig,
}

#[derive(Serialize, Deserialize)]
pub struct CreateBucketRequest {
    pub bucket: BucketName,
}

#[derive(Serialize, Deserialize)]
pub struct ObjectPlacementRequest {
    pub bucket: BucketName,
    pub key: ObjectKey,
    pub size: u64,
    pub content_type: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct ObjectPlacementResponse {
    pub blob_id: String,
    pub shard_map: HashMap<ShardIndex, NodeId>,
    pub strategy: PlacementStrategy,
}

#[derive(Serialize, Deserialize)]
pub struct CommitObjectRequest {
    pub metadata: ObjectMetadata,
}

#[derive(Serialize, Deserialize)]
pub struct ListObjectsQuery {
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    pub max_keys: Option<usize>,
    pub continuation_token: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct HealthRequest {
    pub node_id: NodeId,
    pub healthy: bool,
}

#[derive(Serialize, Deserialize)]
pub struct RepairRequest {
    pub bucket: BucketName,
    pub key: ObjectKey,
    pub missing_shards: Vec<ShardIndex>,
}

pub struct CoordinatorServer {
    state: CoordinatorState,
}

impl CoordinatorServer {
    pub fn new(
        metadata: Arc<MetadataStore>,
        placement: Arc<RwLock<PlacementEngine>>,
        metrics: Arc<CoordinatorMetrics>,
        config: CoordinatorConfig,
    ) -> Self {
        let state = CoordinatorState {
            metadata,
            placement,
            metrics,
            config,
        };
        Self { state }
    }

    pub async fn serve(self) -> Result<(), EdgeObjectError> {
        let app = self.create_router();

        let listener = TcpListener::bind(&self.state.config.bind_addr)
            .await
            .map_err(|e| EdgeObjectError::Io(e))?;

        info!(
            bind_addr = %self.state.config.bind_addr,
            "Starting coordinator server"
        );

        axum::serve(listener, app)
            .await
            .map_err(|e| EdgeObjectError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

        Ok(())
    }

    fn create_router(&self) -> Router {
        Router::new()
            .route("/health", get(health_check))
            .route("/healthz", get(health_check))
            .route("/clusterz", get(cluster_status))
            .route("/buckets", post(create_bucket))
            .route("/buckets", get(list_buckets))
            .route("/buckets/:bucket", delete(delete_bucket))
            .route("/buckets/:bucket/objects/:key/placement", post(request_object_placement))
            .route("/buckets/:bucket/objects/:key", post(commit_object))
            .route("/buckets/:bucket/objects/:key", get(get_object_metadata))
            .route("/buckets/:bucket/objects/:key", delete(delete_object))
            .route("/buckets/:bucket/objects", get(list_objects))
            .route("/nodes/:node_id/health", post(update_node_health))
            .route("/repair", post(request_repair_placement))
            .route("/metrics", get(prometheus_metrics))
            .with_state(self.state.clone())
    }
}

async fn health_check() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "healthy",
        "service": "coordinator",
        "version": env!("CARGO_PKG_VERSION")
    }))
}

async fn cluster_status(State(state): State<CoordinatorState>) -> Result<Json<ClusterStatus>, StatusCode> {
    let placement_guard = state.placement.read().unwrap();
    let healthy_nodes = placement_guard.get_healthy_nodes();
    let all_nodes = placement_guard.get_storage_nodes();
    
    let node_info = all_nodes.iter()
        .map(|node_id| common::NodeInfo {
            id: node_id.clone(),
            endpoint: node_id.clone(), // Node ID already contains full endpoint URL
            healthy: healthy_nodes.contains(node_id),
            last_seen: chrono::Utc::now().to_rfc3339(),
        })
        .collect();

    let cluster_status = ClusterStatus {
        nodes: node_info,
        placement: placement_guard.get_strategy().clone(),
        total_storage: 0, // TODO: Calculate actual storage
        used_storage: 0,  // TODO: Calculate actual storage
        healthy_nodes: healthy_nodes.len(),
    };

    state.metrics.update_storage_nodes(all_nodes.len(), healthy_nodes.len());
    
    Ok(Json(cluster_status))
}

async fn create_bucket(
    State(state): State<CoordinatorState>,
    Json(request): Json<CreateBucketRequest>,
) -> Result<StatusCode, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.create_bucket(&request.bucket) {
        Ok(_) => {
            state.metrics.record_request_success("POST", start_time.elapsed());
            debug!(bucket = %request.bucket, "Created bucket");
            Ok(StatusCode::CREATED)
        }
        Err(EdgeObjectError::BucketAlreadyExists { .. }) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            Err(StatusCode::CONFLICT)
        }
        Err(e) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            error!(error = %e, bucket = %request.bucket, "Failed to create bucket");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn delete_bucket(
    State(state): State<CoordinatorState>,
    Path(bucket): Path<BucketName>,
) -> Result<StatusCode, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.delete_bucket(&bucket) {
        Ok(_) => {
            state.metrics.record_request_success("DELETE", start_time.elapsed());
            debug!(bucket = %bucket, "Deleted bucket");
            Ok(StatusCode::NO_CONTENT)
        }
        Err(EdgeObjectError::BucketNotFound { .. }) => {
            state.metrics.record_request_error("DELETE", start_time.elapsed());
            Err(StatusCode::NOT_FOUND)
        }
        Err(e) => {
            state.metrics.record_request_error("DELETE", start_time.elapsed());
            error!(error = %e, bucket = %bucket, "Failed to delete bucket");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn list_buckets(State(state): State<CoordinatorState>) -> Result<Json<Vec<BucketMetadata>>, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.list_buckets() {
        Ok(buckets) => {
            state.metrics.record_request_success("GET", start_time.elapsed());
            state.metrics.update_buckets_count(buckets.len());
            Ok(Json(buckets))
        }
        Err(e) => {
            state.metrics.record_request_error("GET", start_time.elapsed());
            error!(error = %e, "Failed to list buckets");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn request_object_placement(
    State(state): State<CoordinatorState>,
    Path((bucket, key)): Path<(BucketName, ObjectKey)>,
    Json(_request): Json<ObjectPlacementRequest>,
) -> Result<Json<ObjectPlacementResponse>, StatusCode> {
    let start_time = std::time::Instant::now();

    // Verify bucket exists
    match state.metadata.bucket_exists(&bucket) {
        Ok(false) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            return Err(StatusCode::NOT_FOUND);
        }
        Err(e) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            error!(error = %e, bucket = %bucket, "Failed to check bucket existence");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        Ok(true) => {}
    }

    // Generate blob ID from content hash (will be computed by gateway during upload)
    let blob_id = format!("temp_{}", uuid::Uuid::new_v4());

    let placement_guard = state.placement.read().unwrap();
    match placement_guard.select_nodes_for_object(&blob_id) {
        Ok(shard_map) => {
            state.metrics.record_request_success("POST", start_time.elapsed());
            state.metrics.record_placement_request("create");
            
            let response = ObjectPlacementResponse {
                blob_id,
                shard_map,
                strategy: placement_guard.get_strategy().clone(),
            };
            
            debug!(
                bucket = %bucket,
                key = %key,
                blob_id = %response.blob_id,
                shard_count = %response.shard_map.len(),
                "Provided object placement"
            );
            
            Ok(Json(response))
        }
        Err(EdgeObjectError::InsufficientNodes { .. }) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            state.metrics.record_placement_error("insufficient_nodes");
            error!(
                bucket = %bucket,
                key = %key,
                "Insufficient healthy nodes for placement"
            );
            Err(StatusCode::SERVICE_UNAVAILABLE)
        }
        Err(e) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            state.metrics.record_placement_error("internal_error");
            error!(error = %e, bucket = %bucket, key = %key, "Failed to select placement");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn commit_object(
    State(state): State<CoordinatorState>,
    Path((bucket, key)): Path<(BucketName, ObjectKey)>,
    Json(request): Json<CommitObjectRequest>,
) -> Result<StatusCode, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.put_object(request.metadata) {
        Ok(_) => {
            state.metrics.record_request_success("POST", start_time.elapsed());
            debug!(bucket = %bucket, key = %key, "Committed object metadata");
            Ok(StatusCode::CREATED)
        }
        Err(EdgeObjectError::BucketNotFound { .. }) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            Err(StatusCode::NOT_FOUND)
        }
        Err(e) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            error!(error = %e, bucket = %bucket, key = %key, "Failed to commit object");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn get_object_metadata(
    State(state): State<CoordinatorState>,
    Path((bucket, key)): Path<(BucketName, ObjectKey)>,
) -> Result<Json<ObjectMetadata>, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.get_object(&bucket, &key) {
        Ok(metadata) => {
            state.metrics.record_request_success("GET", start_time.elapsed());
            Ok(Json(metadata))
        }
        Err(EdgeObjectError::ObjectNotFound { .. }) => {
            state.metrics.record_request_error("GET", start_time.elapsed());
            Err(StatusCode::NOT_FOUND)
        }
        Err(e) => {
            state.metrics.record_request_error("GET", start_time.elapsed());
            error!(error = %e, bucket = %bucket, key = %key, "Failed to get object metadata");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn delete_object(
    State(state): State<CoordinatorState>,
    Path((bucket, key)): Path<(BucketName, ObjectKey)>,
) -> Result<StatusCode, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.delete_object(&bucket, &key) {
        Ok(_) => {
            state.metrics.record_request_success("DELETE", start_time.elapsed());
            debug!(bucket = %bucket, key = %key, "Deleted object metadata");
            Ok(StatusCode::NO_CONTENT)
        }
        Err(EdgeObjectError::ObjectNotFound { .. }) => {
            state.metrics.record_request_error("DELETE", start_time.elapsed());
            Err(StatusCode::NOT_FOUND)
        }
        Err(e) => {
            state.metrics.record_request_error("DELETE", start_time.elapsed());
            error!(error = %e, bucket = %bucket, key = %key, "Failed to delete object");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn list_objects(
    State(state): State<CoordinatorState>,
    Path(bucket): Path<BucketName>,
    Query(query): Query<ListObjectsQuery>,
) -> Result<Json<ListObjectsResponse>, StatusCode> {
    let start_time = std::time::Instant::now();

    match state.metadata.list_objects(
        &bucket,
        query.prefix.as_deref(),
        query.delimiter.as_deref(),
        query.max_keys,
        query.continuation_token.as_deref(),
    ) {
        Ok((objects, common_prefixes, continuation_token)) => {
            state.metrics.record_request_success("GET", start_time.elapsed());
            state.metrics.update_objects_count(objects.len());
            
            let is_truncated = continuation_token.is_some();
            let response = ListObjectsResponse {
                objects,
                common_prefixes,
                continuation_token,
                is_truncated,
            };
            
            Ok(Json(response))
        }
        Err(e) => {
            state.metrics.record_request_error("GET", start_time.elapsed());
            error!(error = %e, bucket = %bucket, "Failed to list objects");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn update_node_health(
    State(state): State<CoordinatorState>,
    Path(node_id): Path<NodeId>,
    Json(request): Json<HealthRequest>,
) -> Result<StatusCode, StatusCode> {
    let mut placement_guard = state.placement.write().unwrap();
    placement_guard.update_node_health(&node_id, request.healthy);
    
    debug!(
        node_id = %node_id,
        healthy = %request.healthy,
        "Updated node health status"
    );
    
    Ok(StatusCode::OK)
}

async fn request_repair_placement(
    State(state): State<CoordinatorState>,
    Json(request): Json<RepairRequest>,
) -> Result<Json<ObjectPlacementResponse>, StatusCode> {
    let start_time = std::time::Instant::now();

    // Get existing object metadata
    let metadata = match state.metadata.get_object(&request.bucket, &request.key) {
        Ok(metadata) => metadata,
        Err(EdgeObjectError::ObjectNotFound { .. }) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            return Err(StatusCode::NOT_FOUND);
        }
        Err(e) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            error!(error = %e, "Failed to get object metadata for repair");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };

    let placement_guard = state.placement.read().unwrap();
    
    // Get nodes that currently have shards (to exclude from repair targets)
    let existing_nodes: std::collections::HashSet<NodeId> = metadata.shard_map.values().cloned().collect();
    
    match placement_guard.select_repair_targets(&request.missing_shards, &existing_nodes) {
        Ok(repair_map) => {
            state.metrics.record_request_success("POST", start_time.elapsed());
            state.metrics.record_placement_request("repair");
            
            let response = ObjectPlacementResponse {
                blob_id: metadata.blob_id,
                shard_map: repair_map,
                strategy: placement_guard.get_strategy().clone(),
            };
            
            debug!(
                bucket = %request.bucket,
                key = %request.key,
                missing_shards = ?request.missing_shards,
                repair_targets = ?response.shard_map,
                "Provided repair placement"
            );
            
            Ok(Json(response))
        }
        Err(EdgeObjectError::InsufficientNodes { .. }) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            state.metrics.record_placement_error("insufficient_nodes");
            warn!(
                bucket = %request.bucket,
                key = %request.key,
                missing_shards = ?request.missing_shards,
                "Insufficient healthy nodes for repair"
            );
            Err(StatusCode::SERVICE_UNAVAILABLE)
        }
        Err(e) => {
            state.metrics.record_request_error("POST", start_time.elapsed());
            state.metrics.record_placement_error("internal_error");
            error!(error = %e, "Failed to select repair targets");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn prometheus_metrics(State(state): State<CoordinatorState>) -> String {
    state.metrics.render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::MetadataStore;
    use tempfile::TempDir;
    use uuid::Uuid;

    fn setup_coordinator() -> (TempDir, CoordinatorServer) {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("test.db");
        
        let config = CoordinatorConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            db_path: db_path.to_string_lossy().to_string(),
            storage_nodes: vec![
                "node1".to_string(),
                "node2".to_string(),
                "node3".to_string(),
            ],
            k: 2,
            m: 1,
        };

        let metadata = Arc::new(MetadataStore::new(&db_path).unwrap());
        let placement_strategy = PlacementStrategy { k: config.k, m: config.m };
        let placement = Arc::new(RwLock::new(
            PlacementEngine::new(placement_strategy, config.storage_nodes.clone())
        ));
        let metrics = Arc::new(CoordinatorMetrics::new());
        
        let server = CoordinatorServer::new(metadata, placement, metrics, config);
        (temp_dir, server)
    }

    #[tokio::test]
    async fn test_coordinator_routes() {
        let (_temp_dir, coordinator) = setup_coordinator();
        let app = coordinator.create_router();

        // Test health check
        let response = axum_test::TestServer::new(app)
            .unwrap()
            .get("/healthz")
            .await;

        assert_eq!(response.status_code(), StatusCode::OK);
    }
}