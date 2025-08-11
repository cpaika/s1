use anyhow::Result;
use futures::future::join_all;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::time::{sleep, Duration};
use tracing::{info, warn, error};

use crate::{E2ETestHarness, ChaosManager, TestConfig, TestMetrics};
use crate::test_utils::*;

/// Basic functionality test scenarios
pub struct BasicScenarios;

impl BasicScenarios {
    /// Test basic bucket and object operations
    pub async fn test_basic_operations(harness: &E2ETestHarness) -> Result<()> {
        info!("=== Running basic operations test ===");
        
        let bucket = generate_bucket_name();
        let key = generate_object_key();
        let test_data = generate_test_data(1024);

        // Create bucket
        harness.create_bucket(&bucket).await?;

        // Put object
        harness.put_object(&bucket, &key, &test_data).await?;

        // Get object and verify
        let retrieved_data = harness.get_object(&bucket, &key).await?;
        if retrieved_data != test_data {
            anyhow::bail!("Data mismatch in basic operations test");
        }

        // Test range GET
        let range_data = harness.get_object_range(&bucket, &key, 100, Some(199)).await?;
        if range_data != test_data[100..200] {
            anyhow::bail!("Range GET data mismatch");
        }

        // Clean up
        harness.delete_object(&bucket, &key).await?;

        info!("Basic operations test passed");
        Ok(())
    }

    /// Test concurrent operations
    pub async fn test_concurrent_operations(harness: E2ETestHarness, config: TestConfig) -> Result<()> {
        info!("=== Running concurrent operations test ===");
        
        let bucket = generate_bucket_name();
        harness.create_bucket(&bucket).await?;

        let semaphore = Arc::new(Semaphore::new(config.max_concurrent_operations));
        let mut tasks = Vec::new();

        // Create multiple concurrent PUT/GET operations
        for i in 0..20 {
            let harness = harness.clone();
            let bucket = bucket.clone();
            let semaphore = semaphore.clone();
            let small_object_size = config.small_object_size;
            
            let task = tokio::spawn(async move {
                let _permit = semaphore.acquire().await.unwrap();
                
                let key = format!("concurrent-object-{}", i);
                let test_data = generate_test_data(small_object_size);
                
                // Put object
                harness.put_object(&bucket, &key, &test_data).await?;
                
                // Immediately get it back
                let retrieved_data = harness.get_object(&bucket, &key).await?;
                
                // Verify data
                if retrieved_data != test_data {
                    anyhow::bail!("Data mismatch for object {}", key);
                }
                
                // Clean up
                harness.delete_object(&bucket, &key).await?;
                
                Ok::<(), anyhow::Error>(())
            });
            tasks.push(task);
        }

        // Wait for all tasks to complete
        let results = join_all(tasks).await;
        let mut successful = 0;
        let mut failed = 0;

        for result in results {
            match result {
                Ok(Ok(())) => successful += 1,
                Ok(Err(e)) => {
                    error!("Concurrent operation failed: {}", e);
                    failed += 1;
                },
                Err(e) => {
                    error!("Task panicked: {}", e);
                    failed += 1;
                },
            }
        }

        info!("Concurrent operations test completed: {} successful, {} failed", successful, failed);
        
        if failed > 0 {
            anyhow::bail!("Some concurrent operations failed");
        }

        Ok(())
    }

    /// Test different object sizes
    pub async fn test_object_sizes(harness: &E2ETestHarness, config: &TestConfig) -> Result<()> {
        info!("=== Running object sizes test ===");
        
        let bucket = generate_bucket_name();
        harness.create_bucket(&bucket).await?;

        let test_cases = vec![
            ("small", config.small_object_size),
            ("medium", config.medium_object_size),
            ("large", config.large_object_size),
        ];

        for (size_name, size) in test_cases {
            info!("Testing {} object ({} bytes)", size_name, format_bytes(size));
            
            let key = format!("size-test-{}", size_name);
            let test_data = create_sequential_data(size);
            
            // Put object
            let start = std::time::Instant::now();
            harness.put_object(&bucket, &key, &test_data).await?;
            let put_duration = start.elapsed();
            
            // Get object
            let start = std::time::Instant::now();
            let retrieved_data = harness.get_object(&bucket, &key).await?;
            let get_duration = start.elapsed();
            
            // Verify data
            verify_sequential_data(&retrieved_data)?;
            
            info!("Size test {} passed - PUT: {:?}, GET: {:?}", 
                  size_name, put_duration, get_duration);
            
            // Clean up
            harness.delete_object(&bucket, &key).await?;
        }

        info!("Object sizes test passed");
        Ok(())
    }

    /// Test erasure coding resilience by verifying data after simulated node failure
    pub async fn test_erasure_coding_resilience(
        harness: &E2ETestHarness,
        chaos: &ChaosManager,
        config: &TestConfig,
    ) -> Result<()> {
        info!("=== Running erasure coding resilience test ===");
        
        let bucket = generate_bucket_name();
        harness.create_bucket(&bucket).await?;

        // Store test objects
        let mut test_objects = Vec::new();
        for i in 0..5 {
            let key = format!("resilience-test-{}", i);
            let test_data = create_pattern_data(config.medium_object_size, (i as u8) + 1);
            
            harness.put_object(&bucket, &key, &test_data).await?;
            test_objects.push((key, test_data));
        }

        info!("Stored {} test objects", test_objects.len());

        // Simulate node failure
        let deleted_pod = chaos.delete_random_storage_node().await?;
        info!("Deleted storage node: {}", deleted_pod);

        // Wait a bit for the system to detect the failure
        sleep(Duration::from_secs(10)).await;

        // Verify all objects can still be retrieved
        for (key, expected_data) in &test_objects {
            match harness.get_object(&bucket, key).await {
                Ok(retrieved_data) => {
                    if retrieved_data != *expected_data {
                        anyhow::bail!("Data corruption detected for object {} after node failure", key);
                    }
                    info!("Object {} successfully retrieved after node failure", key);
                },
                Err(e) => {
                    error!("Failed to retrieve object {} after node failure: {}", key, e);
                    // Continue testing other objects
                },
            }
        }

        // Wait for pod to be recreated
        chaos.wait_for_pods_ready(120).await?;

        // Verify objects are still accessible after recovery
        for (key, expected_data) in &test_objects {
            harness.verify_data_integrity(&bucket, key, expected_data).await?;
        }

        // Clean up
        for (key, _) in &test_objects {
            harness.delete_object(&bucket, key).await?;
        }

        info!("Erasure coding resilience test passed");
        Ok(())
    }
}

/// Advanced chaos testing scenarios
pub struct ChaosScenarios;

impl ChaosScenarios {
    /// Validate that basic operations work before starting chaos tests
    async fn pre_chaos_validation(harness: &E2ETestHarness, bucket: &str) -> Result<()> {
        info!("Performing pre-chaos validation...");
        
        // Test write
        let test_key = "pre-chaos-validation-test";
        let test_data = b"pre-chaos validation data";
        
        harness.put_object(bucket, test_key, test_data).await
            .map_err(|e| anyhow::anyhow!("Pre-chaos validation failed: Cannot write objects - {}", e))?;
        
        // Test read
        let retrieved = harness.get_object(bucket, test_key).await
            .map_err(|e| anyhow::anyhow!("Pre-chaos validation failed: Cannot read objects - {}", e))?;
        
        if retrieved != test_data {
            anyhow::bail!("Pre-chaos validation failed: Retrieved data doesn't match written data");
        }
        
        // Test delete
        harness.delete_object(bucket, test_key).await
            .map_err(|e| anyhow::anyhow!("Pre-chaos validation failed: Cannot delete objects - {}", e))?;
        
        info!("✅ Pre-chaos validation passed - basic operations are working");
        Ok(())
    }
    /// Test system behavior under continuous chaos
    pub async fn test_continuous_chaos(
        harness: E2ETestHarness,
        chaos: ChaosManager,
        config: TestConfig,
    ) -> Result<()> {
        info!("=== Running continuous chaos test ===");
        
        let bucket = generate_bucket_name();
        harness.create_bucket(&bucket).await?;
        
        // Validate basic operations work before starting chaos
        Self::pre_chaos_validation(&harness, &bucket).await?;

        let mut metrics = TestMetrics::new();
        
        // Store initial test objects
        let mut test_objects = Vec::new();
        for i in 0..10 {
            let key = format!("chaos-test-{}", i);
            let test_data = create_pattern_data(config.small_object_size, (i as u8) + 1);
            
            match harness.put_object(&bucket, &key, &test_data).await {
                Ok(_) => {
                    test_objects.push((key, test_data));
                    metrics.successful_operations += 1;
                },
                Err(e) => {
                    warn!("Failed to store initial object {}: {}", key, e);
                    metrics.failed_operations += 1;
                },
            }
            metrics.total_operations += 1;
        }

        // Start chaos in background
        let chaos_handle = {
            let chaos_clone = chaos.clone();
            let duration = config.chaos_test_duration_secs;
            tokio::spawn(async move {
                if let Err(e) = chaos_clone.random_chaos(duration).await {
                    error!("Chaos testing failed: {}", e);
                }
            })
        };

        // Continuously read and write objects during chaos
        let operation_handle = {
            let harness = harness.clone();
            let bucket = bucket.clone();
            let test_objects = test_objects.clone();
            let duration = config.chaos_test_duration_secs;
            
            tokio::spawn(async move {
                let start_time = std::time::Instant::now();
                let mut local_metrics = TestMetrics::new();
                
                while start_time.elapsed().as_secs() < duration {
                    // Random read operation
                    if !test_objects.is_empty() {
                        use rand::Rng;
                        let index = rand::random::<usize>() % test_objects.len();
                        let (key, expected_data) = &test_objects[index];
                        
                        match harness.get_object(&bucket, key).await {
                            Ok(retrieved_data) => {
                                if retrieved_data == *expected_data {
                                    local_metrics.successful_operations += 1;
                                } else {
                                    warn!("Data corruption detected for object {}", key);
                                    local_metrics.failed_operations += 1;
                                }
                            },
                            Err(e) => {
                                warn!("Failed to read object {}: {}", key, e);
                                local_metrics.failed_operations += 1;
                            },
                        }
                        local_metrics.total_operations += 1;
                    }
                    
                    // Random write operation
                    let key = format!("chaos-write-{}", uuid::Uuid::new_v4());
                    let test_data = generate_test_data(1024);
                    
                    match harness.put_object(&bucket, &key, &test_data).await {
                        Ok(_) => {
                            local_metrics.successful_operations += 1;
                            // Immediately try to read it back
                            match harness.get_object(&bucket, &key).await {
                                Ok(retrieved_data) => {
                                    if retrieved_data == test_data {
                                        local_metrics.successful_operations += 1;
                                    } else {
                                        warn!("Read-after-write consistency violation for {}", key);
                                        local_metrics.failed_operations += 1;
                                    }
                                },
                                Err(e) => {
                                    warn!("Failed read-after-write for {}: {}", key, e);
                                    local_metrics.failed_operations += 1;
                                },
                            }
                            local_metrics.total_operations += 1;
                        },
                        Err(e) => {
                            warn!("Failed to write object {}: {}", key, e);
                            local_metrics.failed_operations += 1;
                        },
                    }
                    local_metrics.total_operations += 1;
                    
                    // Brief pause between operations
                    sleep(Duration::from_millis(100)).await;
                }
                
                local_metrics.finish();
                local_metrics
            })
        };

        // Wait for both chaos and operations to complete
        let (chaos_result, operation_metrics) = tokio::join!(chaos_handle, operation_handle);

        match chaos_result {
            Ok(_) => info!("Chaos testing completed successfully"),
            Err(e) => error!("Chaos testing task failed: {}", e),
        }

        let operation_metrics = operation_metrics.map_err(|e| anyhow::anyhow!("Operation task failed: {}", e))?;

        // Wait for system to stabilize
        info!("Waiting for system to stabilize after chaos...");
        sleep(Duration::from_secs(30)).await;
        chaos.wait_for_pods_ready(120).await?;

        // Final verification of original test objects
        let mut final_verification_success = 0;
        for (key, expected_data) in &test_objects {
            match harness.verify_data_integrity(&bucket, key, expected_data).await {
                Ok(_) => final_verification_success += 1,
                Err(e) => warn!("Final verification failed for {}: {}", key, e),
            }
        }

        // Report results
        info!("=== Continuous Chaos Test Results ===");
        info!("Duration: {} seconds", config.chaos_test_duration_secs);
        info!("Total operations: {}", operation_metrics.total_operations);
        info!("Successful operations: {}", operation_metrics.successful_operations);
        info!("Failed operations: {}", operation_metrics.failed_operations);
        info!("Success rate: {:.1}%", operation_metrics.success_rate() * 100.0);
        info!("Final verification: {}/{} objects intact", final_verification_success, test_objects.len());

        // Clean up
        for (key, _) in &test_objects {
            let _ = harness.delete_object(&bucket, key).await;
        }

        // Consider test successful if we maintained reasonable success rate
        if operation_metrics.success_rate() >= 0.8 && final_verification_success >= test_objects.len() / 2 {
            info!("Continuous chaos test passed");
            Ok(())
        } else {
            anyhow::bail!("Continuous chaos test failed - success rate too low or too much data loss");
        }
    }

    /// Test coordinator failure scenarios
    pub async fn test_coordinator_failure(
        harness: &E2ETestHarness,
        chaos: &ChaosManager,
        config: &TestConfig,
    ) -> Result<()> {
        info!("=== Running coordinator failure test ===");
        
        let bucket = generate_bucket_name();
        harness.create_bucket(&bucket).await?;
        
        // Validate basic operations work before starting chaos
        Self::pre_chaos_validation(harness, &bucket).await?;

        // Store test objects before coordinator failure
        let key = "coordinator-failure-test";
        let test_data = create_sequential_data(config.medium_object_size);
        harness.put_object(&bucket, key, &test_data).await?;

        // Delete coordinator pod
        let deleted_pod = chaos.delete_coordinator().await?;
        info!("Deleted coordinator pod: {}", deleted_pod);

        // Wait for new coordinator to start
        sleep(Duration::from_secs(15)).await;
        chaos.wait_for_pods_ready(120).await?;

        // Wait additional time for coordinator to initialize
        sleep(Duration::from_secs(10)).await;

        // Test that existing objects are still accessible
        match harness.get_object(&bucket, key).await {
            Ok(retrieved_data) => {
                verify_sequential_data(&retrieved_data)?;
                info!("Successfully retrieved object after coordinator restart");
            },
            Err(e) => {
                error!("Failed to retrieve object after coordinator restart: {}", e);
                // Don't fail immediately, try some more operations
            }
        }

        // Test that new objects can be stored
        let new_key = "post-coordinator-restart";
        let new_test_data = create_pattern_data(config.small_object_size, 42);
        
        // Retry a few times as coordinator might still be initializing
        let mut success = false;
        for attempt in 1..=5 {
            match harness.put_object(&bucket, new_key, &new_test_data).await {
                Ok(_) => {
                    info!("Successfully stored new object after coordinator restart (attempt {})", attempt);
                    success = true;
                    break;
                },
                Err(e) => {
                    warn!("Failed to store new object after coordinator restart (attempt {}): {}", attempt, e);
                    if attempt < 5 {
                        sleep(Duration::from_secs(5)).await;
                    }
                },
            }
        }

        if success {
            // Verify the new object can be retrieved
            harness.verify_data_integrity(&bucket, new_key, &new_test_data).await?;
        }

        // Clean up
        let _ = harness.delete_object(&bucket, key).await;
        let _ = harness.delete_object(&bucket, new_key).await;

        if success {
            info!("Coordinator failure test passed");
            Ok(())
        } else {
            anyhow::bail!("Coordinator failure test failed - could not store new objects after restart");
        }
    }

    /// Test gateway failure scenarios
    pub async fn test_gateway_failure(
        harness: &E2ETestHarness,
        chaos: &ChaosManager,
        config: &TestConfig,
    ) -> Result<()> {
        info!("=== Running gateway failure test ===");
        
        let bucket = generate_bucket_name();
        harness.create_bucket(&bucket).await?;
        
        // Validate basic operations work before starting chaos
        Self::pre_chaos_validation(harness, &bucket).await?;

        let key = "gateway-failure-test";
        let test_data = create_sequential_data(config.medium_object_size);
        harness.put_object(&bucket, key, &test_data).await?;

        // Delete gateway pod
        let deleted_pod = chaos.delete_gateway().await?;
        info!("Deleted gateway pod: {}", deleted_pod);

        // Wait for new gateway to start
        sleep(Duration::from_secs(10)).await;
        chaos.wait_for_pods_ready(120).await?;

        // Wait additional time for services to be ready
        sleep(Duration::from_secs(5)).await;

        // Test that objects are accessible through new gateway
        let mut success = false;
        for attempt in 1..=5 {
            match harness.get_object(&bucket, key).await {
                Ok(retrieved_data) => {
                    verify_sequential_data(&retrieved_data)?;
                    info!("Successfully retrieved object through new gateway (attempt {})", attempt);
                    success = true;
                    break;
                },
                Err(e) => {
                    warn!("Failed to retrieve object through new gateway (attempt {}): {}", attempt, e);
                    if attempt < 5 {
                        sleep(Duration::from_secs(5)).await;
                    }
                },
            }
        }

        // Clean up
        let _ = harness.delete_object(&bucket, key).await;

        if success {
            info!("Gateway failure test passed");
            Ok(())
        } else {
            anyhow::bail!("Gateway failure test failed");
        }
    }
}