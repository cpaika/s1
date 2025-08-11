use common::{
    BlobId, BucketName, ErasureCoder, EdgeObjectError, ObjectKey, ObjectMetadata,
    RepairerConfig, RepairTask, ShardIndex,
};
use crate::metrics::RepairerMetrics;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::time::{interval, timeout, Instant};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
pub struct NodeStatus {
    pub node_id: String,
    pub endpoint: String,
    pub healthy: bool,
    pub last_checked: SystemTime,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ShardStatus {
    pub bucket: BucketName,
    pub blob_id: BlobId,
    pub shard_index: ShardIndex,
    pub node_id: String,
    pub available: bool,
    pub checksum: Option<String>,
    pub size: Option<u64>,
}

pub struct Repairer {
    config: RepairerConfig,
    coordinator_client: reqwest::Client,
    storage_client: reqwest::Client,
    active_repairs: Arc<tokio::sync::Mutex<HashSet<RepairTask>>>,
}

impl Repairer {
    pub fn new(config: RepairerConfig) -> Self {
        let coordinator_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.repair_timeout_secs))
            .build()
            .expect("Failed to create coordinator client");

        let storage_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(60)) // Storage operations timeout
            .build()
            .expect("Failed to create storage client");

        Self {
            config,
            coordinator_client,
            storage_client,
            active_repairs: Arc::new(tokio::sync::Mutex::new(HashSet::new())),
        }
    }

    pub async fn run(&self) -> Result<(), EdgeObjectError> {
        info!(
            check_interval = %self.config.check_interval_secs,
            repair_timeout = %self.config.repair_timeout_secs,
            "Starting repairer service"
        );

        let mut interval = interval(Duration::from_secs(self.config.check_interval_secs));

        loop {
            interval.tick().await;
            
            if let Err(e) = self.check_and_repair_cycle().await {
                error!(error = %e, "Failed to complete repair cycle");
            }
        }
    }

    async fn check_and_repair_cycle(&self) -> Result<(), EdgeObjectError> {
        debug!("Starting repair cycle");
        let metrics = RepairerMetrics::get();
        metrics.repair_cycles_total.inc();
        
        // Get cluster status from coordinator
        let cluster_status = self.get_cluster_status().await?;
        
        // Check storage node health
        let node_health = self.check_node_health(&cluster_status.nodes).await;
        
        // Update coordinator with node health
        self.update_node_health(&node_health).await?;
        
        // Find objects that need repair
        let repair_candidates = self.find_repair_candidates(&node_health).await?;
        
        // Update metrics
        let healthy_count = node_health.iter().filter(|(_, status)| status.healthy).count();
        metrics.healthy_nodes_gauge.set(healthy_count as f64);
        metrics.total_nodes_gauge.set(node_health.len() as f64);
        metrics.repair_candidates_gauge.set(repair_candidates.len() as f64);
        
        info!(
            healthy_nodes = %healthy_count,
            total_nodes = %node_health.len(),
            repair_candidates = %repair_candidates.len(),
            "Repair cycle summary"
        );
        
        // Process repairs concurrently but limit concurrency
        let semaphore = Arc::new(tokio::sync::Semaphore::new(3)); // Max 3 concurrent repairs
        let mut repair_tasks = Vec::new();
        
        for repair_task in repair_candidates {
            let semaphore = semaphore.clone();
            let repairer = self.clone_for_repair();
            
            let task = tokio::spawn(async move {
                let _permit = semaphore.acquire().await.expect("Failed to acquire repair semaphore");
                repairer.execute_repair(repair_task).await
            });
            
            repair_tasks.push(task);
        }
        
        // Wait for all repairs to complete
        let results = futures::future::join_all(repair_tasks).await;
        
        let mut successful_repairs = 0;
        let mut failed_repairs = 0;
        
        for result in results {
            match result {
                Ok(Ok(_)) => {
                    successful_repairs += 1;
                    metrics.repair_tasks_completed_total.inc();
                }
                Ok(Err(e)) => {
                    error!(error = %e, "Repair task failed");
                    failed_repairs += 1;
                    metrics.repair_tasks_failed_total.inc();
                }
                Err(e) => {
                    error!(error = %e, "Repair task panicked");
                    failed_repairs += 1;
                    metrics.repair_tasks_failed_total.inc();
                }
            }
        }
        
        info!(
            successful_repairs = %successful_repairs,
            failed_repairs = %failed_repairs,
            "Repair cycle completed"
        );
        
        Ok(())
    }

    async fn get_cluster_status(&self) -> Result<common::ClusterStatus, EdgeObjectError> {
        let url = format!("{}/clusterz", self.config.coordinator_endpoint);
        
        let response = self.coordinator_client
            .get(&url)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(EdgeObjectError::Http(response.error_for_status().unwrap_err()));
        }

        let cluster_status: common::ClusterStatus = response.json().await?;
        Ok(cluster_status)
    }

    async fn check_node_health(&self, nodes: &[common::NodeInfo]) -> HashMap<String, NodeStatus> {
        let mut node_health = HashMap::new();
        let mut health_checks = Vec::new();
        
        for node in nodes {
            let node_id = node.id.clone();
            let endpoint = node.endpoint.clone();
            let client = self.storage_client.clone();
            
            let check = async move {
                let health_url = format!("{}/healthz", endpoint);
                
                let is_healthy = match timeout(Duration::from_secs(5), client.get(&health_url).send()).await {
                    Ok(Ok(response)) => response.status().is_success(),
                    Ok(Err(_)) => false,
                    Err(_) => false, // Timeout
                };
                
                (node_id.clone(), NodeStatus {
                    node_id,
                    endpoint,
                    healthy: is_healthy,
                    last_checked: SystemTime::now(),
                })
            };
            
            health_checks.push(check);
        }
        
        let results = futures::future::join_all(health_checks).await;
        
        for (node_id, status) in results {
            if !status.healthy {
                warn!(node_id = %node_id, endpoint = %status.endpoint, "Storage node is unhealthy");
            }
            node_health.insert(node_id, status);
        }
        
        node_health
    }

    async fn update_node_health(&self, node_health: &HashMap<String, NodeStatus>) -> Result<(), EdgeObjectError> {
        for (node_id, status) in node_health {
            let url = format!("{}/nodes/{}/health", self.config.coordinator_endpoint, node_id);
            
            let request = serde_json::json!({
                "node_id": node_id,
                "healthy": status.healthy
            });
            
            if let Err(e) = self.coordinator_client
                .post(&url)
                .json(&request)
                .send()
                .await
            {
                warn!(
                    error = %e,
                    node_id = %node_id,
                    "Failed to update node health status in coordinator"
                );
            }
        }
        
        Ok(())
    }

    async fn find_repair_candidates(&self, node_health: &HashMap<String, NodeStatus>) -> Result<Vec<RepairTask>, EdgeObjectError> {
        // Get all objects that might need repair by querying coordinator
        let objects = self.get_all_objects().await?;
        let mut repair_tasks = Vec::new();
        
        for object in objects {
            // Check which shards are available
            let available_shards = self.check_shard_availability(&object, node_health).await;
            
            // Determine if repair is needed
            let missing_shards = self.identify_missing_shards(&object, &available_shards);
            
            if !missing_shards.is_empty() {
                // Check if we can still reconstruct (need at least k shards)
                let available_count = available_shards.len();
                let total_shards = (object.shard_map.len()) as u16;
                
                // Assume k=2 for now (should get from cluster config)
                let k = 2;
                
                if available_count >= k as usize {
                    let repair_task = RepairTask {
                        id: Uuid::new_v4(),
                        bucket: object.bucket.clone(),
                        key: object.key.clone(),
                        blob_id: object.blob_id.clone(),
                        missing_shards,
                        created_at: chrono::Utc::now().to_rfc3339(),
                    };
                    
                    debug!(
                        bucket = %repair_task.bucket,
                        key = %repair_task.key,
                        missing_shards = ?repair_task.missing_shards,
                        available_shards = %available_count,
                        "Found repair candidate"
                    );
                    
                    repair_tasks.push(repair_task);
                } else {
                    error!(
                        bucket = %object.bucket,
                        key = %object.key,
                        available_shards = %available_count,
                        required_shards = %k,
                        "Object cannot be repaired - insufficient shards available"
                    );
                }
            }
        }
        
        Ok(repair_tasks)
    }

    async fn get_all_objects(&self) -> Result<Vec<ObjectMetadata>, EdgeObjectError> {
        // This is a simplified approach - in practice, we'd need to:
        // 1. List all buckets
        // 2. List all objects in each bucket
        // 3. Get metadata for each object
        
        // For now, we'll implement a coordinator endpoint that returns objects needing check
        let url = format!("{}/repair/candidates", self.config.coordinator_endpoint);
        
        let response = self.coordinator_client
            .get(&url)
            .send()
            .await?;

        match response.status().as_u16() {
            200 => {
                let objects: Vec<ObjectMetadata> = response.json().await?;
                Ok(objects)
            }
            404 => {
                // Endpoint not implemented yet, return empty list
                debug!("Repair candidates endpoint not implemented, skipping object discovery");
                Ok(Vec::new())
            }
            _ => Err(EdgeObjectError::Http(response.error_for_status().unwrap_err())),
        }
    }

    async fn check_shard_availability(&self, object: &ObjectMetadata, node_health: &HashMap<String, NodeStatus>) -> Vec<ShardStatus> {
        let mut shard_statuses = Vec::new();
        let mut checks = Vec::new();
        
        for (&shard_index, node_id) in &object.shard_map {
            let node_status = node_health.get(node_id);
            let client = self.storage_client.clone();
            let bucket = object.bucket.clone();
            let blob_id = object.blob_id.clone();
            let node_id = node_id.clone();
            
            let check = async move {
                let available = if let Some(node_status) = node_status {
                    if node_status.healthy {
                        // Check if shard exists on the node
                        let shard_url = format!("{}/shards/{}/{}/{}/info", 
                            node_status.endpoint, bucket, blob_id, shard_index);
                        
                        match timeout(Duration::from_secs(5), client.get(&shard_url).send()).await {
                            Ok(Ok(response)) if response.status().is_success() => {
                                // Try to parse shard info
                                match response.json::<serde_json::Value>().await {
                                    Ok(info) => info["exists"].as_bool().unwrap_or(false),
                                    Err(_) => false,
                                }
                            }
                            _ => false,
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };
                
                ShardStatus {
                    bucket,
                    blob_id,
                    shard_index,
                    node_id,
                    available,
                    checksum: None, // Could be populated from shard info
                    size: None,
                }
            };
            
            checks.push(check);
        }
        
        let results = futures::future::join_all(checks).await;
        shard_statuses.extend(results);
        
        shard_statuses
    }

    fn identify_missing_shards(&self, object: &ObjectMetadata, available_shards: &[ShardStatus]) -> Vec<ShardIndex> {
        let available_indices: HashSet<ShardIndex> = available_shards
            .iter()
            .filter(|status| status.available)
            .map(|status| status.shard_index)
            .collect();
        
        object.shard_map.keys()
            .filter(|&&shard_index| !available_indices.contains(&shard_index))
            .cloned()
            .collect()
    }

    async fn execute_repair(&self, repair_task: RepairTask) -> Result<(), EdgeObjectError> {
        let metrics = RepairerMetrics::get();
        
        // Check if this repair is already active
        {
            let mut active_repairs = self.active_repairs.lock().await;
            if active_repairs.contains(&repair_task) {
                debug!(
                    bucket = %repair_task.bucket,
                    key = %repair_task.key,
                    "Repair already in progress, skipping"
                );
                return Ok(());
            }
            active_repairs.insert(repair_task.clone());
            metrics.active_repairs_gauge.set(active_repairs.len() as f64);
        }
        
        metrics.repair_tasks_started_total.inc();
        let result = self.execute_repair_internal(&repair_task).await;
        
        // Remove from active repairs
        {
            let mut active_repairs = self.active_repairs.lock().await;
            active_repairs.remove(&repair_task);
            metrics.active_repairs_gauge.set(active_repairs.len() as f64);
        }
        
        result
    }

    async fn execute_repair_internal(&self, repair_task: &RepairTask) -> Result<(), EdgeObjectError> {
        let metrics = RepairerMetrics::get();
        let start_time = Instant::now();
        
        info!(
            bucket = %repair_task.bucket,
            key = %repair_task.key,
            missing_shards = ?repair_task.missing_shards,
            "Starting repair operation"
        );
        
        // Get object metadata from coordinator
        let object = self.get_object_metadata(&repair_task.bucket, &repair_task.key).await?;
        
        // Get available shards for reconstruction
        let available_shards = self.download_available_shards(&object).await?;
        
        // Reconstruct missing shards using erasure coding
        let reconstructed_shards = self.reconstruct_missing_shards(&object, &available_shards, &repair_task.missing_shards).await?;
        
        // Update metrics for reconstruction
        metrics.shards_reconstructed_total.inc_by(reconstructed_shards.len() as f64);
        
        // Get repair placement from coordinator
        let repair_placement = self.get_repair_placement(&repair_task).await?;
        
        // Upload reconstructed shards to new locations
        self.upload_repaired_shards(&object, &reconstructed_shards, &repair_placement).await?;
        
        // Update metrics for uploads
        metrics.shards_uploaded_total.inc_by(repair_placement.len() as f64);
        
        // Update object metadata with new shard locations
        self.update_object_shard_map(&object, &repair_placement).await?;
        
        // Record repair duration
        metrics.repair_duration_histogram.observe(start_time.elapsed().as_secs_f64());
        
        info!(
            bucket = %repair_task.bucket,
            key = %repair_task.key,
            repaired_shards = %repair_task.missing_shards.len(),
            duration_secs = %start_time.elapsed().as_secs(),
            "Repair operation completed successfully"
        );
        
        Ok(())
    }

    async fn get_object_metadata(&self, bucket: &str, key: &str) -> Result<ObjectMetadata, EdgeObjectError> {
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

    async fn download_available_shards(&self, object: &ObjectMetadata) -> Result<HashMap<ShardIndex, Vec<u8>>, EdgeObjectError> {
        let mut shard_data = HashMap::new();
        let mut download_tasks = Vec::new();
        
        for (&shard_index, node_id) in &object.shard_map {
            let client = self.storage_client.clone();
            let bucket = object.bucket.clone();
            let blob_id = object.blob_id.clone();
            let node_endpoint = format!("http://{}:8080", node_id); // TODO: Get from cluster config
            
            let task = async move {
                let shard_url = format!("{}/shards/{}/{}/{}", 
                    node_endpoint, bucket, blob_id, shard_index);
                
                match timeout(Duration::from_secs(30), client.get(&shard_url).send()).await {
                    Ok(Ok(response)) if response.status().is_success() => {
                        match response.bytes().await {
                            Ok(bytes) => Some((shard_index, bytes.to_vec())),
                            Err(e) => {
                                warn!(
                                    error = %e,
                                    shard_index = %shard_index,
                                    node_id = %node_id,
                                    "Failed to read shard data"
                                );
                                None
                            }
                        }
                    }
                    Ok(Ok(response)) => {
                        warn!(
                            status = %response.status(),
                            shard_index = %shard_index,
                            node_id = %node_id,
                            "Failed to download shard"
                        );
                        None
                    }
                    Ok(Err(e)) => {
                        warn!(
                            error = %e,
                            shard_index = %shard_index,
                            node_id = %node_id,
                            "Network error downloading shard"
                        );
                        None
                    }
                    Err(_) => {
                        warn!(
                            shard_index = %shard_index,
                            node_id = %node_id,
                            "Timeout downloading shard"
                        );
                        None
                    }
                }
            };
            
            download_tasks.push(task);
        }
        
        let results = futures::future::join_all(download_tasks).await;
        
        for result in results {
            if let Some((shard_index, data)) = result {
                shard_data.insert(shard_index, data);
            }
        }
        
        debug!(
            bucket = %object.bucket,
            key = %object.key,
            available_shards = %shard_data.len(),
            total_shards = %object.shard_map.len(),
            "Downloaded available shards for repair"
        );
        
        Ok(shard_data)
    }

    async fn reconstruct_missing_shards(
        &self, 
        object: &ObjectMetadata, 
        available_shards: &HashMap<ShardIndex, Vec<u8>>,
        missing_shards: &[ShardIndex]
    ) -> Result<HashMap<ShardIndex, Vec<u8>>, EdgeObjectError> {
        // Create erasure coder (assume k=2, m=1 for now)
        let k = 2;
        let m = 1;
        let coder = ErasureCoder::new(k, m)?;
        
        // Prepare shard data for reconstruction
        let total_shards = k + m;
        let mut shard_options: Vec<Option<Vec<u8>>> = vec![None; total_shards as usize];
        
        // Fill in available shards
        for (&shard_index, data) in available_shards {
            if (shard_index as usize) < shard_options.len() {
                shard_options[shard_index as usize] = Some(data.clone());
            }
        }
        
        // Reconstruct all shards
        let reconstructed_data = coder.decode(shard_options, object.size)?;
        
        // Re-encode to get all shards including the missing ones
        let all_shards = coder.encode(&reconstructed_data)?;
        
        // Extract only the missing shards
        let mut missing_shard_data = HashMap::new();
        for &shard_index in missing_shards {
            if let Some(shard_data) = all_shards.get(shard_index as usize) {
                missing_shard_data.insert(shard_index, shard_data.clone());
            }
        }
        
        info!(
            bucket = %object.bucket,
            key = %object.key,
            reconstructed_shards = %missing_shard_data.len(),
            "Successfully reconstructed missing shards"
        );
        
        Ok(missing_shard_data)
    }

    async fn get_repair_placement(&self, repair_task: &RepairTask) -> Result<HashMap<ShardIndex, String>, EdgeObjectError> {
        let url = format!("{}/repair", self.config.coordinator_endpoint);
        
        let request = serde_json::json!({
            "bucket": repair_task.bucket,
            "key": repair_task.key,
            "missing_shards": repair_task.missing_shards
        });

        let response = self.coordinator_client
            .post(&url)
            .json(&request)
            .send()
            .await?;

        match response.status().as_u16() {
            200 => {
                let placement_response: serde_json::Value = response.json().await?;
                let shard_map: HashMap<ShardIndex, String> = serde_json::from_value(
                    placement_response["shard_map"].clone()
                )?;
                Ok(shard_map)
            }
            503 => Err(EdgeObjectError::InsufficientNodes { 
                k: 2, m: 1, available: 0 // TODO: Get actual values
            }),
            _ => Err(EdgeObjectError::Http(response.error_for_status().unwrap_err())),
        }
    }

    async fn upload_repaired_shards(
        &self,
        object: &ObjectMetadata,
        reconstructed_shards: &HashMap<ShardIndex, Vec<u8>>,
        repair_placement: &HashMap<ShardIndex, String>
    ) -> Result<(), EdgeObjectError> {
        let mut upload_tasks = Vec::new();
        
        for (&shard_index, node_id) in repair_placement {
            if let Some(shard_data) = reconstructed_shards.get(&shard_index) {
                let client = self.storage_client.clone();
                let bucket = object.bucket.clone();
                let blob_id = object.blob_id.clone();
                let node_endpoint = format!("http://{}:8080", node_id); // TODO: Get from cluster config
                let shard_data = shard_data.clone();
                
                let task = async move {
                    let upload_url = format!("{}/shards/{}/{}/{}", 
                        node_endpoint, bucket, blob_id, shard_index);
                    
                    let request = serde_json::json!({
                        "data": shard_data
                    });
                    
                    match timeout(Duration::from_secs(30), 
                        client.post(&upload_url).json(&request).send()
                    ).await {
                        Ok(Ok(response)) if response.status().is_success() => {
                            debug!(
                                shard_index = %shard_index,
                                node_id = %node_id,
                                size = %shard_data.len(),
                                "Successfully uploaded repaired shard"
                            );
                            Ok(())
                        }
                        Ok(Ok(response)) => {
                            error!(
                                status = %response.status(),
                                shard_index = %shard_index,
                                node_id = %node_id,
                                "Failed to upload repaired shard"
                            );
                            Err(EdgeObjectError::NodeUnavailable { node_id: node_id.clone() })
                        }
                        Ok(Err(e)) => {
                            error!(
                                error = %e,
                                shard_index = %shard_index,
                                node_id = %node_id,
                                "Network error uploading repaired shard"
                            );
                            Err(EdgeObjectError::Http(e))
                        }
                        Err(_) => {
                            error!(
                                shard_index = %shard_index,
                                node_id = %node_id,
                                "Timeout uploading repaired shard"
                            );
                            Err(EdgeObjectError::NodeUnavailable { node_id: node_id.clone() })
                        }
                    }
                };
                
                upload_tasks.push(task);
            }
        }
        
        // Wait for all uploads to complete
        let results = futures::future::join_all(upload_tasks).await;
        
        for result in results {
            result?; // Fail fast on any upload error
        }
        
        Ok(())
    }

    async fn update_object_shard_map(
        &self,
        object: &ObjectMetadata,
        repair_placement: &HashMap<ShardIndex, String>
    ) -> Result<(), EdgeObjectError> {
        // Update the object metadata with new shard locations
        let mut updated_object = object.clone();
        
        for (&shard_index, node_id) in repair_placement {
            updated_object.shard_map.insert(shard_index, node_id.clone());
        }
        
        let url = format!("{}/buckets/{}/objects/{}", 
            self.config.coordinator_endpoint, object.bucket, object.key);
        
        let request = serde_json::json!({
            "metadata": updated_object
        });

        let response = self.coordinator_client
            .post(&url)
            .json(&request)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(EdgeObjectError::Http(response.error_for_status().unwrap_err()));
        }
        
        debug!(
            bucket = %object.bucket,
            key = %object.key,
            updated_shards = %repair_placement.len(),
            "Updated object metadata with repaired shard locations"
        );
        
        Ok(())
    }

    fn clone_for_repair(&self) -> Self {
        Self {
            config: self.config.clone(),
            coordinator_client: self.coordinator_client.clone(),
            storage_client: self.storage_client.clone(),
            active_repairs: self.active_repairs.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_repairer_creation() {
        let config = RepairerConfig::default();
        let repairer = Repairer::new(config);
        
        // Verify the repairer was created successfully
        assert!(repairer.active_repairs.lock().await.is_empty());
    }

    #[test]
    fn test_identify_missing_shards() {
        let repairer = Repairer::new(RepairerConfig::default());
        
        let mut object = ObjectMetadata {
            bucket: "test".to_string(),
            key: "test".to_string(),
            blob_id: "test".to_string(),
            size: 1000,
            etag: "test".to_string(),
            sha256: "test".to_string(),
            last_modified: "test".to_string(),
            content_type: None,
            shard_map: HashMap::new(),
        };
        
        // Set up shards 0, 1, 2
        object.shard_map.insert(0, "node1".to_string());
        object.shard_map.insert(1, "node2".to_string());
        object.shard_map.insert(2, "node3".to_string());
        
        let available_shards = vec![
            ShardStatus {
                bucket: "test".to_string(),
                blob_id: "test".to_string(),
                shard_index: 0,
                node_id: "node1".to_string(),
                available: true,
                checksum: None,
                size: None,
            },
            ShardStatus {
                bucket: "test".to_string(),
                blob_id: "test".to_string(),
                shard_index: 1,
                node_id: "node2".to_string(),
                available: false, // This one is missing
                checksum: None,
                size: None,
            },
            ShardStatus {
                bucket: "test".to_string(),
                blob_id: "test".to_string(),
                shard_index: 2,
                node_id: "node3".to_string(),
                available: true,
                checksum: None,
                size: None,
            },
        ];
        
        let missing_shards = repairer.identify_missing_shards(&object, &available_shards);
        
        assert_eq!(missing_shards, vec![1]);
    }
}