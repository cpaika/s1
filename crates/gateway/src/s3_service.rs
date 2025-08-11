use common::{
    ErasureCoder, EdgeObjectError, GatewayConfig, ObjectMetadata,
};
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{delete, get, put},
    Router,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{error, info};
use crate::parquet_cache::{ParquetMetadataCache, ParquetMetadata, extract_parquet_footer};

#[derive(Clone)]
pub struct S3ServiceState {
    config: GatewayConfig,
    coordinator_client: reqwest::Client,
    storage_client: reqwest::Client,
    parquet_cache: Arc<ParquetMetadataCache>,
}

#[derive(Deserialize)]
pub struct ListObjectsQuery {
    prefix: Option<String>,
    delimiter: Option<String>,
    #[serde(rename = "max-keys")]
    max_keys: Option<usize>,
    #[serde(rename = "continuation-token")]
    continuation_token: Option<String>,
}

impl S3ServiceState {
    pub fn new(config: GatewayConfig) -> Self {
        let coordinator_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(config.upload_timeout_secs))
            .build()
            .expect("Failed to create coordinator client");

        let storage_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(config.download_timeout_secs))
            .build()
            .expect("Failed to create storage client");

        // Create parquet cache with 1000 entries and 100MB max size
        let parquet_cache = Arc::new(ParquetMetadataCache::new(1000, 100 * 1024 * 1024));

        Self {
            config,
            coordinator_client,
            storage_client,
            parquet_cache,
        }
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/", get(list_buckets))
            .route("/:bucket", put(create_bucket))
            .route("/:bucket", delete(delete_bucket))
            .route("/:bucket/:key", put(put_object))
            .route("/:bucket/:key", get(get_object))
            .route("/:bucket/:key", delete(delete_object))
            .route("/:bucket", get(list_objects))
            .with_state(self.clone())
    }

    async fn request_placement(
        &self,
        bucket: &str,
        key: &str,
        size: u64,
        content_type: Option<String>,
    ) -> Result<(String, HashMap<u16, String>, common::PlacementStrategy), EdgeObjectError> {
        let url = format!("{}/buckets/{}/objects/{}/placement", 
            self.config.coordinator_endpoint, bucket, key);
        
        let request = serde_json::json!({
            "bucket": bucket,
            "key": key,
            "size": size,
            "content_type": content_type
        });

        let response = self.coordinator_client
            .post(&url)
            .json(&request)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(EdgeObjectError::Http(response.error_for_status().unwrap_err()));
        }

        let placement_response: serde_json::Value = response.json().await?;
        let blob_id = placement_response["blob_id"].as_str()
            .ok_or_else(|| EdgeObjectError::MetadataCorruption {
                message: "Missing blob_id in placement response".to_string()
            })?
            .to_string();
        
        let shard_map: HashMap<u16, String> = serde_json::from_value(
            placement_response["shard_map"].clone()
        )?;
        
        let strategy: common::PlacementStrategy = serde_json::from_value(
            placement_response["strategy"].clone()
        )?;

        Ok((blob_id, shard_map, strategy))
    }

    async fn get_object_metadata(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<ObjectMetadata, EdgeObjectError> {
        let url = format!("{}/buckets/{}/objects/{}", 
            self.config.coordinator_endpoint, bucket, key);

        let response = self.coordinator_client
            .get(&url)
            .send()
            .await?;

        match response.status().as_u16() {
            200 => {
                let metadata: ObjectMetadata = response.json().await?;
                Ok(metadata)
            }
            404 => Err(EdgeObjectError::ObjectNotFound {
                bucket: bucket.to_string(),
                key: key.to_string(),
            }),
            _ => Err(EdgeObjectError::Http(response.error_for_status().unwrap_err())),
        }
    }

    async fn upload_shards(
        &self,
        bucket: &str,
        blob_id: &str,
        shards: &[Vec<u8>],
        shard_map: &HashMap<common::ShardIndex, common::NodeId>,
    ) -> Result<Vec<String>, EdgeObjectError> {
        let mut upload_tasks = Vec::new();
        
        for (&shard_index, node_id) in shard_map {
            if let Some(shard_data) = shards.get(shard_index as usize) {
                let client = self.storage_client.clone();
                let bucket = bucket.to_string();
                let blob_id = blob_id.to_string();
                let shard_data = shard_data.clone();
                let node_endpoint = node_id.to_string(); // node_id already contains full URL
                
                let task = async move {
                    let upload_url = format!("{}/shards/{}/{}/{}", 
                        node_endpoint, bucket, blob_id, shard_index);
                    
                    let response = client
                        .post(&upload_url)
                        .json(&serde_json::json!({ "data": shard_data }))
                        .send()
                        .await?;

                    if response.status().is_success() {
                        Ok(format!("shard-{}", shard_index))
                    } else {
                        Err(EdgeObjectError::Http(response.error_for_status().unwrap_err()))
                    }
                };
                
                upload_tasks.push(task);
            }
        }

        let results = futures::future::try_join_all(upload_tasks).await?;
        Ok(results)
    }

    async fn commit_object_metadata(&self, metadata: &ObjectMetadata) -> Result<(), EdgeObjectError> {
        let url = format!("{}/buckets/{}/objects/{}", 
            self.config.coordinator_endpoint, metadata.bucket, metadata.key);

        let response = self.coordinator_client
            .post(&url)
            .json(&serde_json::json!({ "metadata": metadata }))
            .send()
            .await?;

        if response.status().is_success() {
            Ok(())
        } else {
            Err(EdgeObjectError::Http(response.error_for_status().unwrap_err()))
        }
    }

    async fn download_and_reconstruct(&self, metadata: &ObjectMetadata) -> Result<Vec<u8>, EdgeObjectError> {
        // Download shards from storage nodes
        let mut shard_data = HashMap::new();
        let mut download_tasks = Vec::new();

        for (&shard_index, node_id) in &metadata.shard_map {
            let client = self.storage_client.clone();
            let bucket = metadata.bucket.clone();
            let blob_id = metadata.blob_id.clone();
            let node_endpoint = node_id.to_string(); // node_id already contains full URL
            
            let task = async move {
                let download_url = format!("{}/shards/{}/{}/{}", 
                    node_endpoint, bucket, blob_id, shard_index);
                
                let response = client.get(&download_url).send().await?;
                
                if response.status().is_success() {
                    let shard_bytes = response.bytes().await?;
                    Ok(Some((shard_index, shard_bytes.to_vec())))
                } else if response.status() == reqwest::StatusCode::NOT_FOUND {
                    Ok(None) // Shard not available
                } else {
                    Err(EdgeObjectError::Http(response.error_for_status().unwrap_err()))
                }
            };
            
            download_tasks.push(task);
        }

        let download_results: Vec<Option<(common::ShardIndex, Vec<u8>)>> = 
            futures::future::try_join_all(download_tasks).await?;

        for result in download_results {
            if let Some((shard_index, data)) = result {
                shard_data.insert(shard_index, data);
            }
        }

        // Check if we have enough shards to reconstruct (assume k=2 for now)
        let k = 2; // TODO: Get from cluster config or metadata
        let m = 1;
        
        if shard_data.len() < k {
            return Err(EdgeObjectError::InsufficientNodes { 
                k: k as u16, 
                m: m as u16, 
                available: shard_data.len() 
            });
        }

        // Reconstruct object using erasure coding
        let coder = ErasureCoder::new(k as u16, m as u16)?;
        
        // Prepare shards for reconstruction
        let total_shards = k + m;
        let mut shard_options: Vec<Option<Vec<u8>>> = vec![None; total_shards];
        
        for (&shard_index, data) in &shard_data {
            if (shard_index as usize) < shard_options.len() {
                shard_options[shard_index as usize] = Some(data.clone());
            }
        }

        let reconstructed_data = coder.decode(shard_options, metadata.size)?;
        Ok(reconstructed_data)
    }
}

async fn list_buckets(State(state): State<S3ServiceState>) -> Result<Response<Body>, StatusCode> {
    let url = format!("{}/buckets", state.config.coordinator_endpoint);

    let response = state.coordinator_client
        .get(&url)
        .send()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !response.status().is_success() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    let buckets: Vec<common::BucketMetadata> = response.json().await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Convert to S3 XML format (simplified)
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Buckets>
        {}
    </Buckets>
</ListAllMyBucketsResult>"#,
        buckets.iter()
            .map(|b| format!("<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>", b.name, b.created))
            .collect::<Vec<_>>()
            .join("")
    );

    Ok(Response::builder()
        .header("content-type", "application/xml")
        .body(Body::from(xml))
        .unwrap())
}

async fn create_bucket(
    State(state): State<S3ServiceState>,
    Path(bucket): Path<String>,
) -> Result<StatusCode, StatusCode> {
    let url = format!("{}/buckets", state.config.coordinator_endpoint);
    let request = serde_json::json!({"bucket": bucket});

    let response = state.coordinator_client
        .post(&url)
        .json(&request)
        .send()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    match response.status().as_u16() {
        201 => {
            info!(bucket = %bucket, "Created bucket");
            Ok(StatusCode::CREATED)
        }
        409 => Err(StatusCode::CONFLICT),
        _ => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn delete_bucket(
    State(state): State<S3ServiceState>,
    Path(bucket): Path<String>,
) -> Result<StatusCode, StatusCode> {
    let url = format!("{}/buckets/{}", state.config.coordinator_endpoint, bucket);

    let response = state.coordinator_client
        .delete(&url)
        .send()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    match response.status().as_u16() {
        204 => {
            info!(bucket = %bucket, "Deleted bucket");
            Ok(StatusCode::NO_CONTENT)
        }
        404 => Err(StatusCode::NOT_FOUND),
        _ => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn put_object(
    State(state): State<S3ServiceState>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response<Body>, StatusCode> {
    // Read the entire body into memory
    let body_bytes = axum::body::to_bytes(body, state.config.max_body_size)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;

    let content_length = body_bytes.len() as u64;
    let content_type = headers
        .get("content-type")
        .and_then(|ct| ct.to_str().ok())
        .map(|s| s.to_string());

    // Compute content hash and ETag
    let mut hasher = Sha256::new();
    hasher.update(&body_bytes);
    let content_sha256 = format!("{:x}", hasher.finalize());
    let etag = format!("{:x}", md5::compute(&body_bytes));

    // Request placement from coordinator
    let (blob_id, shard_map, strategy) = state.request_placement(
        &bucket, &key, content_length, content_type.clone()
    ).await.map_err(|e| {
        error!(error = %e, "Failed to get placement from coordinator");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    // Encode data using erasure coding
    let coder = ErasureCoder::new(strategy.k, strategy.m)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    
    let shards = coder.encode(&body_bytes)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Upload shards concurrently to storage nodes
    let upload_results = state.upload_shards(&bucket, &content_sha256, &shards, &shard_map).await
        .map_err(|e| {
            error!(error = %e, "Failed to upload shards to storage nodes");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Create metadata object
    let metadata = ObjectMetadata {
        bucket: bucket.clone(),
        key: key.clone(),
        blob_id: content_sha256.clone(),
        size: content_length,
        etag: etag.clone(),
        sha256: content_sha256,
        last_modified: chrono::Utc::now().to_rfc3339(),
        content_type,
        shard_map,
    };

    // Commit metadata to coordinator
    state.commit_object_metadata(&metadata).await
        .map_err(|e| {
            error!(error = %e, "Failed to commit metadata to coordinator");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(
        bucket = %bucket,
        key = %key,
        etag = %etag,
        size = %content_length,
        uploaded_shards = %upload_results.len(),
        "Successfully stored object"
    );

    Ok(Response::builder()
        .header("etag", format!("\"{}\"", etag))
        .status(StatusCode::OK)
        .body(Body::empty())
        .unwrap())
}

async fn get_object(
    State(state): State<S3ServiceState>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response<Body>, StatusCode> {
    // Get object metadata from coordinator
    let metadata = state.get_object_metadata(&bucket, &key).await
        .map_err(|e| match e {
            EdgeObjectError::ObjectNotFound { .. } => StatusCode::NOT_FOUND,
            _ => {
                error!(error = %e, "Failed to get object metadata");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;

    // Check conditional headers
    if let Some(if_none_match) = headers.get("if-none-match") {
        if let Ok(etag_header) = if_none_match.to_str() {
            let quoted_etag = format!("\"{}\"", metadata.etag);
            if etag_header == quoted_etag || etag_header == "*" {
                return Ok(Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .body(Body::empty())
                    .unwrap());
            }
        }
    }

    // Check if this is a parquet file and we have cached metadata
    let is_parquet = key.ends_with(".parquet");
    let cached_parquet = if is_parquet {
        state.parquet_cache.get(&bucket, &key, &metadata.etag).await
    } else {
        None
    };

    // For parquet files, check if we're requesting just the footer
    if is_parquet && cached_parquet.is_some() {
        if let Some(range_header) = headers.get("range") {
            if let Ok(range_str) = range_header.to_str() {
                if let Ok(Some((start, end))) = common::parse_range_header(range_str, metadata.size) {
                    let cached = cached_parquet.as_ref().unwrap();
                    let footer_start = metadata.size - cached.footer_bytes.len() as u64;
                    
                    // If the range request is for the footer area, serve from cache
                    if start >= footer_start {
                        let relative_start = (start - footer_start) as usize;
                        let relative_end = ((end - footer_start) + 1) as usize;
                        let footer_slice = cached.footer_bytes.get(relative_start..relative_end.min(cached.footer_bytes.len()))
                            .unwrap_or(&cached.footer_bytes[relative_start..]);
                        
                        let content_range = format!("bytes {}-{}/{}", start, start + footer_slice.len() as u64 - 1, metadata.size);
                        
                        info!(
                            bucket = %bucket,
                            key = %key,
                            range = %range_str,
                            "Serving parquet footer from cache"
                        );
                        
                        return Ok(Response::builder()
                            .header("etag", format!("\"{}\"", metadata.etag))
                            .header("content-length", footer_slice.len())
                            .header("content-range", content_range)
                            .header("last-modified", metadata.last_modified.clone())
                            .status(StatusCode::PARTIAL_CONTENT)
                            .body(Body::from(footer_slice.to_vec()))
                            .unwrap());
                    }
                }
            }
        }
    }

    // Download and reconstruct object from shards
    let content = state.download_and_reconstruct(&metadata).await
        .map_err(|e| {
            error!(error = %e, "Failed to download and reconstruct object");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Cache parquet metadata if this is a parquet file
    if key.ends_with(".parquet") {
        if let Some(footer) = extract_parquet_footer(&content) {
            let parquet_metadata = ParquetMetadata {
                footer_bytes: footer,
                file_size: metadata.size,
                etag: metadata.etag.clone(),
            };
            state.parquet_cache.put(&bucket, &key, parquet_metadata).await;
        }
    }

    // Handle range requests
    let (content_bytes, status, content_range_header) = if let Some(range_header) = headers.get("range") {
        if let Ok(range_str) = range_header.to_str() {
            match common::parse_range_header(range_str, content.len() as u64) {
                Ok(Some((start, end))) => {
                    let start = start as usize;
                    let end = (end + 1) as usize; // range header is inclusive, slice is exclusive
                    let range_content = content.get(start..end.min(content.len()))
                        .unwrap_or(&content)
                        .to_vec();
                    
                    let content_range = format!("bytes {}-{}/{}", start, end - 1, content.len());
                    (range_content, StatusCode::PARTIAL_CONTENT, Some(content_range))
                }
                Ok(None) => (content, StatusCode::OK, None),
                Err(_) => return Err(StatusCode::RANGE_NOT_SATISFIABLE),
            }
        } else {
            (content, StatusCode::OK, None)
        }
    } else {
        (content, StatusCode::OK, None)
    };

    info!(
        bucket = %bucket,
        key = %key,
        size = %content_bytes.len(),
        "Successfully retrieved and reconstructed object"
    );

    let mut response = Response::builder()
        .header("etag", format!("\"{}\"", metadata.etag))
        .header("content-length", content_bytes.len())
        .header("last-modified", metadata.last_modified)
        .status(status);

    if let Some(content_type) = &metadata.content_type {
        response = response.header("content-type", content_type);
    }

    if let Some(content_range) = content_range_header {
        response = response.header("content-range", content_range);
    }

    Ok(response.body(Body::from(content_bytes)).unwrap())
}

async fn delete_object(
    State(state): State<S3ServiceState>,
    Path((bucket, key)): Path<(String, String)>,
) -> Result<StatusCode, StatusCode> {
    let url = format!("{}/buckets/{}/objects/{}", 
        state.config.coordinator_endpoint, bucket, key);

    let response = state.coordinator_client
        .delete(&url)
        .send()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    match response.status().as_u16() {
        204 => {
            info!(bucket = %bucket, key = %key, "Deleted object");
            Ok(StatusCode::NO_CONTENT)
        }
        404 => Ok(StatusCode::NO_CONTENT), // S3 delete is idempotent
        _ => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn list_objects(
    State(state): State<S3ServiceState>,
    Path(bucket): Path<String>,
    Query(query): Query<ListObjectsQuery>,
) -> Result<Response<Body>, StatusCode> {
    let mut url = format!("{}/buckets/{}/objects", 
        state.config.coordinator_endpoint, bucket);
    
    let mut query_params = Vec::new();
    if let Some(prefix) = &query.prefix {
        query_params.push(format!("prefix={}", urlencoding::encode(prefix)));
    }
    if let Some(delimiter) = &query.delimiter {
        query_params.push(format!("delimiter={}", urlencoding::encode(delimiter)));
    }
    if let Some(max_keys) = query.max_keys {
        query_params.push(format!("max_keys={}", max_keys));
    }
    if let Some(token) = &query.continuation_token {
        query_params.push(format!("continuation_token={}", urlencoding::encode(token)));
    }
    
    if !query_params.is_empty() {
        url.push('?');
        url.push_str(&query_params.join("&"));
    }

    let response = state.coordinator_client
        .get(&url)
        .send()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if !response.status().is_success() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    let list_response: common::ListObjectsResponse = response.json().await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Convert to S3 XML format (simplified)
    let objects_xml = list_response.objects.iter()
        .map(|obj| format!(
            "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{}</LastModified><ETag>\"{}\"</ETag></Contents>",
            obj.key, obj.size, obj.last_modified, obj.etag
        ))
        .collect::<Vec<_>>()
        .join("");

    let common_prefixes_xml = list_response.common_prefixes.iter()
        .map(|prefix| format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", prefix))
        .collect::<Vec<_>>()
        .join("");

    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Name>{}</Name>
    <IsTruncated>{}</IsTruncated>
    {}
    {}
</ListBucketResult>"#,
        bucket,
        list_response.is_truncated,
        objects_xml,
        common_prefixes_xml
    );

    Ok(Response::builder()
        .header("content-type", "application/xml")
        .body(Body::from(xml))
        .unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_s3_service_creation() {
        let config = GatewayConfig::default();
        let service = S3ServiceState::new(config);
        let router = service.router();
        
        // Basic smoke test - service should be created without panicking
        let make_service = router.into_make_service();
        // Just verify the service exists (we can't easily inspect the service structure)
        let _ = make_service;
    }
}