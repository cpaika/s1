use anyhow::Result;
use reqwest::Client;
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{info, warn, error};

pub mod test_utils;
pub mod chaos;
pub mod scenarios;
pub mod parquet_test;
pub mod perf_test;

pub use test_utils::*;
pub use chaos::*;
pub use scenarios::*;

#[derive(Clone)]
pub struct E2ETestHarness {
    pub client: Client,
    pub gateway_url: String,
    pub coordinator_url: String,
    pub storage_nodes: Vec<String>,
    pub namespace: String,
}

impl E2ETestHarness {
    pub fn new() -> Self {
        Self {
            client: Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("Failed to create HTTP client"),
            gateway_url: std::env::var("GATEWAY_URL")
                .unwrap_or_else(|_| "http://localhost:8082".to_string()),
            coordinator_url: std::env::var("COORDINATOR_URL")
                .unwrap_or_else(|_| "http://localhost:8081".to_string()),
            storage_nodes: vec![
                "http://localhost:8080".to_string(),
                "http://localhost:8083".to_string(),
                "http://localhost:8084".to_string(),
            ],
            namespace: std::env::var("NAMESPACE")
                .unwrap_or_else(|_| "edge-obj".to_string()),
        }
    }

    pub async fn wait_for_services(&self) -> Result<()> {
        info!("Waiting for services to be ready...");
        
        let mut attempts = 0;
        let max_attempts = 60; // 5 minutes with 5-second intervals

        loop {
            attempts += 1;
            if attempts > max_attempts {
                anyhow::bail!("Services failed to become ready within timeout");
            }

            let mut all_ready = true;

            // Check gateway health - this is the only service exposed via NodePort
            match self.client.get(&self.gateway_url).send().await {
                Ok(response) => {
                    if !response.status().is_success() {
                        all_ready = false;
                    }
                },
                Err(_) => {
                    all_ready = false;
                }
            }

            if all_ready {
                info!("All services are ready!");
                return Ok(());
            }

            warn!("Services not ready yet, attempt {}/{}", attempts, max_attempts);
            sleep(Duration::from_secs(5)).await;
        }
    }

    pub async fn create_bucket(&self, bucket: &str) -> Result<()> {
        let response = self.client
            .put(&format!("{}/{}", self.gateway_url, bucket))
            .send()
            .await?;

        if response.status().is_success() {
            info!("Created bucket: {}", bucket);
            Ok(())
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to create bucket {}: {} - {}", bucket, status, body);
        }
    }

    pub async fn put_object(&self, bucket: &str, key: &str, data: &[u8]) -> Result<()> {
        let response = self.client
            .put(&format!("{}/{}/{}", self.gateway_url, bucket, key))
            .header("Content-Length", data.len())
            .body(data.to_vec())
            .send()
            .await?;

        if response.status().is_success() {
            info!("Put object: {}/{}", bucket, key);
            Ok(())
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to put object {}/{}: {} - {}", bucket, key, status, body);
        }
    }

    pub async fn get_object(&self, bucket: &str, key: &str) -> Result<Vec<u8>> {
        let response = self.client
            .get(&format!("{}/{}/{}", self.gateway_url, bucket, key))
            .send()
            .await?;

        if response.status().is_success() {
            let data = response.bytes().await?.to_vec();
            info!("Got object: {}/{}, {} bytes", bucket, key, data.len());
            Ok(data)
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to get object {}/{}: {} - {}", bucket, key, status, body);
        }
    }

    pub async fn get_object_range(&self, bucket: &str, key: &str, start: u64, end: Option<u64>) -> Result<Vec<u8>> {
        let range_header = match end {
            Some(end) => format!("bytes={}-{}", start, end),
            None => format!("bytes={}-", start),
        };

        let response = self.client
            .get(&format!("{}/{}/{}", self.gateway_url, bucket, key))
            .header("Range", range_header)
            .send()
            .await?;

        if response.status().as_u16() == 206 { // Partial Content
            let data = response.bytes().await?.to_vec();
            info!("Got object range: {}/{}, {} bytes", bucket, key, data.len());
            Ok(data)
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to get object range {}/{}: {} - {}", bucket, key, status, body);
        }
    }

    pub async fn list_objects(&self, bucket: &str) -> Result<Vec<String>> {
        let response = self.client
            .get(&format!("{}/?list-type=2", format!("{}/{}", self.gateway_url, bucket)))
            .send()
            .await?;

        if response.status().is_success() {
            let body = response.text().await?;
            
            // Parse XML to extract keys - simple regex approach for S3 XML
            let mut keys = Vec::new();
            let key_pattern = regex::Regex::new(r"<Key>([^<]+)</Key>").unwrap();
            
            for cap in key_pattern.captures_iter(&body) {
                if let Some(key) = cap.get(1) {
                    keys.push(key.as_str().to_string());
                }
            }
            
            info!("Listed {} objects in bucket: {}", keys.len(), bucket);
            Ok(keys)
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to list objects in bucket {}: {} - {}", bucket, status, body);
        }
    }

    pub async fn delete_object(&self, bucket: &str, key: &str) -> Result<()> {
        let response = self.client
            .delete(&format!("{}/{}/{}", self.gateway_url, bucket, key))
            .send()
            .await?;

        if response.status().is_success() || response.status().as_u16() == 404 {
            info!("Deleted object: {}/{}", bucket, key);
            Ok(())
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to delete object {}/{}: {} - {}", bucket, key, status, body);
        }
    }
    
    pub async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        let response = self.client
            .delete(&format!("{}/{}", self.gateway_url, bucket))
            .send()
            .await?;

        if response.status().is_success() || response.status().as_u16() == 404 {
            info!("Deleted bucket: {}", bucket);
            Ok(())
        } else {
            let status = response.status();
            let body = response.text().await?;
            anyhow::bail!("Failed to delete bucket {}: {} - {}", bucket, status, body);
        }
    }

    pub async fn verify_data_integrity(&self, bucket: &str, key: &str, expected_data: &[u8]) -> Result<()> {
        let retrieved_data = self.get_object(bucket, key).await?;
        
        if retrieved_data != expected_data {
            anyhow::bail!(
                "Data integrity check failed for {}/{}: expected {} bytes, got {} bytes",
                bucket, key, expected_data.len(), retrieved_data.len()
            );
        }
        
        info!("Data integrity verified for {}/{}", bucket, key);
        Ok(())
    }
}