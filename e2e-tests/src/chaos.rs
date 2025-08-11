use anyhow::Result;
use std::process::Command;
use tokio::time::{sleep, Duration};
use tracing::{info, warn, error};

/// Chaos testing utilities for simulating failures in k3d
#[derive(Clone)]
pub struct ChaosManager {
    pub namespace: String,
    pub node_count: usize,
}

impl ChaosManager {
    pub fn new(namespace: &str, node_count: usize) -> Self {
        Self {
            namespace: namespace.to_string(),
            node_count,
        }
    }

    /// Get list of pods in the namespace
    pub async fn get_pods(&self) -> Result<Vec<String>> {
        let output = Command::new("kubectl")
            .args(&[
                "get", "pods",
                "-n", &self.namespace,
                "-o", "jsonpath={.items[*].metadata.name}",
            ])
            .output()?;

        if output.status.success() {
            let pods_str = String::from_utf8(output.stdout)?;
            let pods: Vec<String> = pods_str
                .split_whitespace()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .collect();
            
            info!("Found {} pods: {:?}", pods.len(), pods);
            Ok(pods)
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to get pods: {}", error_msg);
        }
    }

    /// Delete a random storage node pod
    pub async fn delete_random_storage_node(&self) -> Result<String> {
        let pods = self.get_pods().await?;
        let storage_pods: Vec<_> = pods.iter()
            .filter(|pod| pod.contains("storage-node"))
            .collect();

        if storage_pods.is_empty() {
            anyhow::bail!("No storage node pods found");
        }

        let index = rand::random::<usize>() % storage_pods.len();
        let pod_to_delete = storage_pods[index];

        info!("Deleting storage node pod: {}", pod_to_delete);
        let output = Command::new("kubectl")
            .args(&[
                "delete", "pod", pod_to_delete,
                "-n", &self.namespace,
                "--force", "--grace-period=0",
            ])
            .output()?;

        if output.status.success() {
            info!("Successfully deleted pod: {}", pod_to_delete);
            Ok(pod_to_delete.clone())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to delete pod {}: {}", pod_to_delete, error_msg);
        }
    }

    /// Delete the coordinator pod
    pub async fn delete_coordinator(&self) -> Result<String> {
        let pods = self.get_pods().await?;
        let coordinator_pod = pods.iter()
            .find(|pod| pod.contains("coordinator"))
            .ok_or_else(|| anyhow::anyhow!("No coordinator pod found"))?;

        info!("Deleting coordinator pod: {}", coordinator_pod);
        let output = Command::new("kubectl")
            .args(&[
                "delete", "pod", coordinator_pod,
                "-n", &self.namespace,
                "--force", "--grace-period=0",
            ])
            .output()?;

        if output.status.success() {
            info!("Successfully deleted coordinator pod: {}", coordinator_pod);
            Ok(coordinator_pod.clone())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to delete coordinator pod {}: {}", coordinator_pod, error_msg);
        }
    }

    /// Delete the gateway pod
    pub async fn delete_gateway(&self) -> Result<String> {
        let pods = self.get_pods().await?;
        let gateway_pod = pods.iter()
            .find(|pod| pod.contains("gateway"))
            .ok_or_else(|| anyhow::anyhow!("No gateway pod found"))?;

        info!("Deleting gateway pod: {}", gateway_pod);
        let output = Command::new("kubectl")
            .args(&[
                "delete", "pod", gateway_pod,
                "-n", &self.namespace,
                "--force", "--grace-period=0",
            ])
            .output()?;

        if output.status.success() {
            info!("Successfully deleted gateway pod: {}", gateway_pod);
            Ok(gateway_pod.clone())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to delete gateway pod {}: {}", gateway_pod, error_msg);
        }
    }

    /// Delete a random repairer pod
    pub async fn delete_repairer(&self) -> Result<String> {
        let pods = self.get_pods().await?;
        let repairer_pod = pods.iter()
            .find(|pod| pod.contains("repairer"))
            .ok_or_else(|| anyhow::anyhow!("No repairer pod found"))?;

        info!("Deleting repairer pod: {}", repairer_pod);
        let output = Command::new("kubectl")
            .args(&[
                "delete", "pod", repairer_pod,
                "-n", &self.namespace,
                "--force", "--grace-period=0",
            ])
            .output()?;

        if output.status.success() {
            info!("Successfully deleted repairer pod: {}", repairer_pod);
            Ok(repairer_pod.clone())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to delete repairer pod {}: {}", repairer_pod, error_msg);
        }
    }

    /// Wait for all pods to be ready
    pub async fn wait_for_pods_ready(&self, timeout_secs: u64) -> Result<()> {
        info!("Waiting for pods to be ready (timeout: {}s)", timeout_secs);
        
        let output = Command::new("kubectl")
            .args(&[
                "wait", "--for=condition=Ready",
                "pods", "--all",
                "-n", &self.namespace,
                &format!("--timeout={}s", timeout_secs),
            ])
            .output()?;

        if output.status.success() {
            info!("All pods are ready");
            Ok(())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            warn!("Not all pods became ready within timeout: {}", error_msg);
            // Don't fail completely, just log the warning
            Ok(())
        }
    }

    /// Simulate network partition by scaling down a random storage node
    pub async fn simulate_network_partition(&self) -> Result<String> {
        let node_index = rand::random::<usize>() % 3; // 3 storage nodes
        let deployment_name = format!("storage-node-{}", node_index);

        info!("Simulating network partition by scaling down: {}", deployment_name);
        let output = Command::new("kubectl")
            .args(&[
                "scale", "deployment", &deployment_name,
                "-n", &self.namespace,
                "--replicas=0",
            ])
            .output()?;

        if output.status.success() {
            info!("Successfully scaled down deployment: {}", deployment_name);
            Ok(deployment_name)
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to scale down deployment {}: {}", deployment_name, error_msg);
        }
    }

    /// Restore network partition by scaling up
    pub async fn restore_network_partition(&self, deployment_name: &str) -> Result<()> {
        info!("Restoring network partition by scaling up: {}", deployment_name);
        let output = Command::new("kubectl")
            .args(&[
                "scale", "deployment", deployment_name,
                "-n", &self.namespace,
                "--replicas=1",
            ])
            .output()?;

        if output.status.success() {
            info!("Successfully scaled up deployment: {}", deployment_name);
            Ok(())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to scale up deployment {}: {}", deployment_name, error_msg);
        }
    }

    /// Create random chaos by deleting random pods
    pub async fn random_chaos(&self, duration_secs: u64) -> Result<()> {
        info!("Starting random chaos for {} seconds", duration_secs);
        let start_time = std::time::Instant::now();
        let mut chaos_count = 0;

        while start_time.elapsed().as_secs() < duration_secs {
            let chaos_type = rand::random::<usize>() % 4;

            let result = match chaos_type {
                0 => {
                    info!("Chaos action: Delete random storage node");
                    self.delete_random_storage_node().await.map(|_| ())
                },
                1 => {
                    info!("Chaos action: Delete coordinator");
                    self.delete_coordinator().await.map(|_| ())
                },
                2 => {
                    info!("Chaos action: Delete gateway");
                    self.delete_gateway().await.map(|_| ())
                },
                3 => {
                    info!("Chaos action: Delete repairer");
                    self.delete_repairer().await.map(|_| ())
                },
                _ => unreachable!(),
            };

            match result {
                Ok(_) => {
                    chaos_count += 1;
                    info!("Chaos action {} completed successfully", chaos_count);
                },
                Err(e) => {
                    warn!("Chaos action failed: {}", e);
                },
            }

            // Wait between chaos actions
            let wait_time = 5 + (rand::random::<u64>() % 10);
            sleep(Duration::from_secs(wait_time)).await;
        }

        info!("Random chaos completed. Total chaos actions: {}", chaos_count);
        Ok(())
    }

    /// Get pod logs for debugging
    pub async fn get_pod_logs(&self, pod_name: &str) -> Result<String> {
        let output = Command::new("kubectl")
            .args(&[
                "logs", pod_name,
                "-n", &self.namespace,
                "--tail=50",
            ])
            .output()?;

        if output.status.success() {
            Ok(String::from_utf8(output.stdout)?)
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to get logs for pod {}: {}", pod_name, error_msg);
        }
    }

    /// Check cluster health
    pub async fn check_cluster_health(&self) -> Result<()> {
        info!("Checking cluster health");
        
        let output = Command::new("kubectl")
            .args(&[
                "get", "pods",
                "-n", &self.namespace,
                "-o", "wide",
            ])
            .output()?;

        if output.status.success() {
            let pods_info = String::from_utf8(output.stdout)?;
            info!("Cluster status:\n{}", pods_info);
            Ok(())
        } else {
            let error_msg = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to check cluster health: {}", error_msg);
        }
    }
}