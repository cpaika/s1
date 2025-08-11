use crate::{storage::ShardStorage, metrics::StorageMetrics};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{delete, get, post},
    Router,
};
use common::{EdgeObjectError, ShardIndex, StorageConfig};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{error, info};

#[derive(Clone)]
pub struct StorageNodeState {
    pub storage: Arc<ShardStorage>,
    pub metrics: Arc<StorageMetrics>,
    pub config: StorageConfig,
}

#[derive(Serialize, Deserialize)]
pub struct WriteShardRequest {
    pub data: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
pub struct WriteShardResponse {
    pub checksum: String,
    pub size: u64,
}

#[derive(Serialize, Deserialize)]
pub struct ShardInfo {
    pub exists: bool,
    pub size: Option<u64>,
    pub checksum: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub node_id: String,
    pub version: String,
}

#[derive(Deserialize)]
pub struct RangeQuery {
    pub start: Option<u64>,
    pub end: Option<u64>,
}

pub struct StorageNodeServer {
    state: StorageNodeState,
}

impl StorageNodeServer {
    pub fn new(
        storage: Arc<ShardStorage>,
        metrics: Arc<StorageMetrics>,
        config: StorageConfig,
    ) -> Self {
        let state = StorageNodeState {
            storage,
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
            node_id = %self.state.config.node_id,
            "Starting storage node server"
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
            .route("/shards/:bucket/:blob_id/:shard_index", post(write_shard))
            .route("/shards/:bucket/:blob_id/:shard_index", get(read_shard))
            .route("/shards/:bucket/:blob_id/:shard_index", delete(delete_shard))
            .route("/shards/:bucket/:blob_id/:shard_index/info", get(shard_info))
            .route("/shards/:bucket/:blob_id", get(list_shards))
            .route("/metrics", get(prometheus_metrics))
            .layer(axum::extract::DefaultBodyLimit::max(10 * 1024 * 1024)) // 10MB limit
            .with_state(self.state.clone())
    }
}

async fn health_check(State(state): State<StorageNodeState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy".to_string(),
        node_id: state.config.node_id.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    })
}

async fn write_shard(
    State(state): State<StorageNodeState>,
    Path((bucket, blob_id, shard_index)): Path<(String, String, ShardIndex)>,
    Json(request): Json<WriteShardRequest>,
) -> Result<Json<WriteShardResponse>, StatusCode> {
    let start_time = std::time::Instant::now();

    match state
        .storage
        .write_shard(&bucket, &blob_id, shard_index, &request.data)
        .await
    {
        Ok(checksum) => {
            state.metrics.record_write_success(start_time.elapsed(), request.data.len());
            Ok(Json(WriteShardResponse {
                checksum,
                size: request.data.len() as u64,
            }))
        }
        Err(e) => {
            state.metrics.record_write_error();
            error!(
                error = %e,
                bucket = %bucket,
                blob_id = %blob_id,
                shard_index = %shard_index,
                "Failed to write shard"
            );
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn read_shard(
    State(state): State<StorageNodeState>,
    Path((bucket, blob_id, shard_index)): Path<(String, String, ShardIndex)>,
    Query(query): Query<RangeQuery>,
) -> Result<Vec<u8>, StatusCode> {
    let start_time = std::time::Instant::now();

    let result = match (query.start, query.end) {
        (Some(start), Some(end)) => {
            state
                .storage
                .read_shard_range(&bucket, &blob_id, shard_index, (start, end))
                .await
        }
        (Some(start), None) => {
            // Read from start to end of file
            let size = state
                .storage
                .shard_size(&bucket, &blob_id, shard_index)
                .await
                .map_err(|_| StatusCode::NOT_FOUND)?;
            if size > 0 {
                state
                    .storage
                    .read_shard_range(&bucket, &blob_id, shard_index, (start, size - 1))
                    .await
            } else {
                Ok(Vec::new())
            }
        }
        _ => state.storage.read_shard(&bucket, &blob_id, shard_index).await,
    };

    match result {
        Ok(data) => {
            state.metrics.record_read_success(start_time.elapsed(), data.len());
            Ok(data)
        }
        Err(EdgeObjectError::ObjectNotFound { .. }) => {
            state.metrics.record_read_error();
            Err(StatusCode::NOT_FOUND)
        }
        Err(e) => {
            state.metrics.record_read_error();
            error!(
                error = %e,
                bucket = %bucket,
                blob_id = %blob_id,
                shard_index = %shard_index,
                "Failed to read shard"
            );
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn delete_shard(
    State(state): State<StorageNodeState>,
    Path((bucket, blob_id, shard_index)): Path<(String, String, ShardIndex)>,
) -> Result<StatusCode, StatusCode> {
    let start_time = std::time::Instant::now();

    match state
        .storage
        .delete_shard(&bucket, &blob_id, shard_index)
        .await
    {
        Ok(_) => {
            state.metrics.record_delete_success(start_time.elapsed());
            Ok(StatusCode::NO_CONTENT)
        }
        Err(e) => {
            state.metrics.record_delete_error();
            error!(
                error = %e,
                bucket = %bucket,
                blob_id = %blob_id,
                shard_index = %shard_index,
                "Failed to delete shard"
            );
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn shard_info(
    State(state): State<StorageNodeState>,
    Path((bucket, blob_id, shard_index)): Path<(String, String, ShardIndex)>,
) -> Result<Json<ShardInfo>, StatusCode> {
    let exists = state
        .storage
        .shard_exists(&bucket, &blob_id, shard_index)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !exists {
        return Ok(Json(ShardInfo {
            exists: false,
            size: None,
            checksum: None,
        }));
    }

    let size = state
        .storage
        .shard_size(&bucket, &blob_id, shard_index)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // For now, we don't store checksums separately, would need to compute on read
    Ok(Json(ShardInfo {
        exists: true,
        size: Some(size),
        checksum: None,
    }))
}

async fn list_shards(
    State(state): State<StorageNodeState>,
    Path((bucket, blob_id)): Path<(String, String)>,
) -> Result<Json<Vec<ShardIndex>>, StatusCode> {
    match state.storage.list_shards_for_blob(&bucket, &blob_id).await {
        Ok(shards) => Ok(Json(shards)),
        Err(e) => {
            error!(
                error = %e,
                bucket = %bucket,
                blob_id = %blob_id,
                "Failed to list shards"
            );
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn prometheus_metrics(State(state): State<StorageNodeState>) -> String {
    state.metrics.render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use tempfile::TempDir;
    use uuid::Uuid;

    fn setup_server() -> (TempDir, StorageNodeServer) {
        let temp_dir = TempDir::new().unwrap();
        let node_id = Uuid::new_v4().to_string();
        
        let config = StorageConfig {
            bind_addr: "127.0.0.1:0".to_string(), // Let OS choose port for testing
            data_dir: temp_dir.path().to_string_lossy().to_string(),
            node_id: node_id.clone(),
        };

        let storage = Arc::new(ShardStorage::new(&config.data_dir, node_id));
        let metrics = Arc::new(StorageMetrics::new());
        let server = StorageNodeServer::new(storage, metrics, config);

        (temp_dir, server)
    }

    #[tokio::test]
    async fn test_server_routes() {
        let (_temp_dir, server) = setup_server();
        let app = server.create_router();

        // Test health check
        let response = axum_test::TestServer::new(app)
            .unwrap()
            .get("/healthz")
            .await;

        assert_eq!(response.status_code(), StatusCode::OK);

        let health: HealthResponse = response.json();
        assert_eq!(health.status, "healthy");
    }
}