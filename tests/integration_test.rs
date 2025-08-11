use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::sleep;
use tracing::{debug, info, warn};

pub struct TestCluster {
    pub temp_dirs: Vec<TempDir>,
    pub coordinator_process: Option<Child>,
    pub storage_processes: Vec<Child>,
    pub gateway_process: Option<Child>,
    pub repairer_process: Option<Child>,
    pub coordinator_port: u16,
    pub gateway_port: u16,
    pub storage_ports: Vec<u16>,
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        info!("Shutting down test cluster");
        
        if let Some(mut process) = self.coordinator_process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
        
        if let Some(mut process) = self.gateway_process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
        
        if let Some(mut process) = self.repairer_process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
        
        for mut process in self.storage_processes.drain(..) {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}

impl TestCluster {
    pub async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let mut cluster = TestCluster {
            temp_dirs: Vec::new(),
            coordinator_process: None,
            storage_processes: Vec::new(),
            gateway_process: None,
            repairer_process: None,
            coordinator_port: 18081,
            gateway_port: 18082,
            storage_ports: vec![18083, 18084, 18085],
        };

        // Create temporary directories
        for i in 0..4 {
            let temp_dir = TempDir::new()?;
            debug!("Created temp dir {}: {}", i, temp_dir.path().display());
            cluster.temp_dirs.push(temp_dir);
        }

        // Start coordinator
        cluster.start_coordinator().await?;
        
        // Start storage nodes
        cluster.start_storage_nodes().await?;
        
        // Start gateway
        cluster.start_gateway().await?;
        
        // Start repairer
        cluster.start_repairer().await?;
        
        // Wait for all services to be ready
        cluster.wait_for_services().await?;
        
        info!("Test cluster started successfully");
        Ok(cluster)
    }

    async fn start_coordinator(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let db_path = self.temp_dirs[0].path().join("coordinator.db");
        
        let mut cmd = Command::new("cargo");
        cmd.args(&["run", "--bin", "coordinator"])
            .env("BIND_ADDRESS", format!("127.0.0.1:{}", self.coordinator_port))
            .env("DB_PATH", db_path)
            .env("STORAGE_NODES", format!(
                "http://127.0.0.1:{},http://127.0.0.1:{},http://127.0.0.1:{}",
                self.storage_ports[0], self.storage_ports[1], self.storage_ports[2]
            ))
            .env("RUST_LOG", "coordinator=debug,common=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
            
        let process = cmd.spawn()?;
        self.coordinator_process = Some(process);
        
        info!("Started coordinator on port {}", self.coordinator_port);
        Ok(())
    }

    async fn start_storage_nodes(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        for (i, &port) in self.storage_ports.iter().enumerate() {
            let data_dir = self.temp_dirs[i + 1].path();
            
            let mut cmd = Command::new("cargo");
            cmd.args(&["run", "--bin", "storage-node"])
                .env("BIND_ADDRESS", format!("127.0.0.1:{}", port))
                .env("DATA_DIR", data_dir)
                .env("NODE_ID", format!("storage-{}", i))
                .env("RUST_LOG", "storage_node=debug,common=info")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
                
            let process = cmd.spawn()?;
            self.storage_processes.push(process);
            
            info!("Started storage node {} on port {}", i, port);
        }
        
        Ok(())
    }

    async fn start_gateway(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let mut cmd = Command::new("cargo");
        cmd.args(&["run", "--bin", "gateway"])
            .env("BIND_ADDRESS", format!("127.0.0.1:{}", self.gateway_port))
            .env("COORDINATOR_ENDPOINT", format!("http://127.0.0.1:{}", self.coordinator_port))
            .env("RUST_LOG", "gateway=debug,common=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
            
        let process = cmd.spawn()?;
        self.gateway_process = Some(process);
        
        info!("Started gateway on port {}", self.gateway_port);
        Ok(())
    }

    async fn start_repairer(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let mut cmd = Command::new("cargo");
        cmd.args(&["run", "--bin", "repairer"])
            .env("COORDINATOR_ENDPOINT", format!("http://127.0.0.1:{}", self.coordinator_port))
            .env("CHECK_INTERVAL_SECS", "30")
            .env("RUST_LOG", "repairer=debug,common=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
            
        let process = cmd.spawn()?;
        self.repairer_process = Some(process);
        
        info!("Started repairer");
        Ok(())
    }

    async fn wait_for_services(&self) -> Result<(), Box<dyn std::error::Error>> {
        let client = reqwest::Client::new();
        let max_attempts = 30;
        let delay = Duration::from_secs(1);

        // Wait for coordinator
        for attempt in 1..=max_attempts {
            match client
                .get(&format!("http://127.0.0.1:{}/healthz", self.coordinator_port))
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => {
                    info!("Coordinator is ready (attempt {})", attempt);
                    break;
                }
                Ok(_) | Err(_) if attempt == max_attempts => {
                    return Err("Coordinator failed to start".into());
                }
                _ => {
                    debug!("Waiting for coordinator... (attempt {})", attempt);
                    sleep(delay).await;
                }
            }
        }

        // Wait for storage nodes
        for (i, &port) in self.storage_ports.iter().enumerate() {
            for attempt in 1..=max_attempts {
                match client
                    .get(&format!("http://127.0.0.1:{}/healthz", port))
                    .send()
                    .await
                {
                    Ok(response) if response.status().is_success() => {
                        info!("Storage node {} is ready (attempt {})", i, attempt);
                        break;
                    }
                    Ok(_) | Err(_) if attempt == max_attempts => {
                        return Err(format!("Storage node {} failed to start", i).into());
                    }
                    _ => {
                        debug!("Waiting for storage node {}... (attempt {})", i, attempt);
                        sleep(delay).await;
                    }
                }
            }
        }

        // Wait for gateway
        for attempt in 1..=max_attempts {
            match client
                .get(&format!("http://127.0.0.1:{}/healthz", self.gateway_port))
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => {
                    info!("Gateway is ready (attempt {})", attempt);
                    break;
                }
                Ok(_) | Err(_) if attempt == max_attempts => {
                    return Err("Gateway failed to start".into());
                }
                _ => {
                    debug!("Waiting for gateway... (attempt {})", attempt);
                    sleep(delay).await;
                }
            }
        }

        Ok(())
    }

    pub fn gateway_endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.gateway_port)
    }

    pub fn coordinator_endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.coordinator_port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    #[tokio::test]
    async fn test_cluster_startup() {
        tracing_subscriber::fmt::init();
        
        let cluster = TestCluster::new().await
            .expect("Failed to start test cluster");
        
        let client = reqwest::Client::new();
        
        // Test coordinator health
        let response = client
            .get(&format!("{}/healthz", cluster.coordinator_endpoint()))
            .send()
            .await
            .expect("Failed to call coordinator health");
        assert!(response.status().is_success());
        
        // Test gateway health
        let response = client
            .get(&format!("{}/healthz", cluster.gateway_endpoint()))
            .send()
            .await
            .expect("Failed to call gateway health");
        assert!(response.status().is_success());
        
        // Test storage node health
        for &port in &cluster.storage_ports {
            let response = client
                .get(&format!("http://127.0.0.1:{}/healthz", port))
                .send()
                .await
                .expect("Failed to call storage health");
            assert!(response.status().is_success());
        }
    }

    #[tokio::test]
    async fn test_basic_s3_operations() {
        tracing_subscriber::fmt::init();
        
        let cluster = TestCluster::new().await
            .expect("Failed to start test cluster");
        
        let client = reqwest::Client::new();
        let base_url = cluster.gateway_endpoint();
        
        // Create bucket
        let response = client
            .put(&format!("{}/test-bucket", base_url))
            .send()
            .await
            .expect("Failed to create bucket");
        assert_eq!(response.status(), StatusCode::OK);
        
        // List buckets
        let response = client
            .get(&format!("{}/", base_url))
            .send()
            .await
            .expect("Failed to list buckets");
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.text().await.unwrap();
        assert!(body.contains("test-bucket"));
        
        // Put object
        let test_data = b"Hello, Edge Object Storage!";
        let response = client
            .put(&format!("{}/test-bucket/hello.txt", base_url))
            .header("content-type", "text/plain")
            .body(test_data.as_slice())
            .send()
            .await
            .expect("Failed to put object");
        assert_eq!(response.status(), StatusCode::OK);
        
        // Get object
        let response = client
            .get(&format!("{}/test-bucket/hello.txt", base_url))
            .send()
            .await
            .expect("Failed to get object");
        assert_eq!(response.status(), StatusCode::OK);
        let retrieved_data = response.bytes().await.unwrap();
        assert_eq!(retrieved_data.as_ref(), test_data);
        
        // List objects
        let response = client
            .get(&format!("{}/test-bucket", base_url))
            .send()
            .await
            .expect("Failed to list objects");
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.text().await.unwrap();
        assert!(body.contains("hello.txt"));
        
        // Delete object
        let response = client
            .delete(&format!("{}/test-bucket/hello.txt", base_url))
            .send()
            .await
            .expect("Failed to delete object");
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        
        // Delete bucket
        let response = client
            .delete(&format!("{}/test-bucket", base_url))
            .send()
            .await
            .expect("Failed to delete bucket");
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_range_requests() {
        tracing_subscriber::fmt::init();
        
        let cluster = TestCluster::new().await
            .expect("Failed to start test cluster");
        
        let client = reqwest::Client::new();
        let base_url = cluster.gateway_endpoint();
        
        // Create bucket and put object
        client.put(&format!("{}/test-bucket", base_url)).send().await.unwrap();
        
        let test_data = b"0123456789abcdefghijklmnopqrstuvwxyz";
        client
            .put(&format!("{}/test-bucket/range-test.txt", base_url))
            .body(test_data.as_slice())
            .send()
            .await
            .unwrap();
        
        // Test range request
        let response = client
            .get(&format!("{}/test-bucket/range-test.txt", base_url))
            .header("range", "bytes=10-19")
            .send()
            .await
            .expect("Failed to get range");
        
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        let range_data = response.bytes().await.unwrap();
        assert_eq!(range_data.as_ref(), b"abcdefghij");
        
        // Test suffix range
        let response = client
            .get(&format!("{}/test-bucket/range-test.txt", base_url))
            .header("range", "bytes=-10")
            .send()
            .await
            .expect("Failed to get suffix range");
        
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        let suffix_data = response.bytes().await.unwrap();
        assert_eq!(suffix_data.as_ref(), b"qrstuvwxyz");
    }

    #[tokio::test]
    async fn test_large_object_storage() {
        tracing_subscriber::fmt::init();
        
        let cluster = TestCluster::new().await
            .expect("Failed to start test cluster");
        
        let client = reqwest::Client::new();
        let base_url = cluster.gateway_endpoint();
        
        // Create bucket
        client.put(&format!("{}/large-test", base_url)).send().await.unwrap();
        
        // Create a larger object (1MB)
        let large_data: Vec<u8> = (0..1_000_000)
            .map(|i| (i % 256) as u8)
            .collect();
        
        // Put large object
        let response = client
            .put(&format!("{}/large-test/large.bin", base_url))
            .body(large_data.clone())
            .send()
            .await
            .expect("Failed to put large object");
        assert_eq!(response.status(), StatusCode::OK);
        
        // Get large object
        let response = client
            .get(&format!("{}/large-test/large.bin", base_url))
            .send()
            .await
            .expect("Failed to get large object");
        assert_eq!(response.status(), StatusCode::OK);
        
        let retrieved_data = response.bytes().await.unwrap();
        assert_eq!(retrieved_data.len(), large_data.len());
        assert_eq!(retrieved_data.as_ref(), large_data.as_slice());
    }

    #[tokio::test]
    async fn test_concurrent_operations() {
        tracing_subscriber::fmt::init();
        
        let cluster = TestCluster::new().await
            .expect("Failed to start test cluster");
        
        let client = Arc::new(reqwest::Client::new());
        let base_url = cluster.gateway_endpoint();
        
        // Create bucket
        client.put(&format!("{}/concurrent-test", base_url)).send().await.unwrap();
        
        // Spawn concurrent PUT operations
        let mut tasks = Vec::new();
        for i in 0..10 {
            let client = client.clone();
            let base_url = base_url.clone();
            
            let task = tokio::spawn(async move {
                let data = format!("test data for object {}", i);
                let response = client
                    .put(&format!("{}/concurrent-test/object-{}.txt", base_url, i))
                    .body(data.clone())
                    .send()
                    .await
                    .unwrap();
                
                assert_eq!(response.status(), StatusCode::OK);
                
                // Immediately read it back
                let response = client
                    .get(&format!("{}/concurrent-test/object-{}.txt", base_url, i))
                    .send()
                    .await
                    .unwrap();
                
                assert_eq!(response.status(), StatusCode::OK);
                let retrieved = response.text().await.unwrap();
                assert_eq!(retrieved, data);
            });
            
            tasks.push(task);
        }
        
        // Wait for all tasks to complete
        for task in tasks {
            task.await.unwrap();
        }
        
        // Verify all objects exist
        let response = client
            .get(&format!("{}/concurrent-test", base_url))
            .send()
            .await
            .unwrap();
        
        let body = response.text().await.unwrap();
        for i in 0..10 {
            assert!(body.contains(&format!("object-{}.txt", i)));
        }
    }
}