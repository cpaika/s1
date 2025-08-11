use anyhow::Result;
use tracing::{info, error, Level};
use tracing_subscriber::{fmt, EnvFilter};

use e2e_tests::{E2ETestHarness, ChaosManager, TestConfig};
use e2e_tests::scenarios::{BasicScenarios, ChaosScenarios};
use e2e_tests::parquet_test;
use e2e_tests::perf_test;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));
    
    fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_thread_ids(true)
        .init();

    info!("🚀 Starting Edge Object Store E2E Tests");

    // Parse command line arguments
    let args: Vec<String> = std::env::args().collect();
    let test_suite = args.get(1).map(|s| s.as_str()).unwrap_or("all");

    // Initialize test configuration
    let config = TestConfig::default();
    info!("Test configuration: {:?}", config);

    // Initialize test harness
    let harness = E2ETestHarness::new();
    let chaos = ChaosManager::new(&harness.namespace, 3);

    // Wait for all services to be ready
    info!("Waiting for services to become ready...");
    harness.wait_for_services().await?;

    // Check cluster health
    chaos.check_cluster_health().await?;

    info!("All services are ready. Starting test execution.");

    let mut total_tests = 0;
    let mut passed_tests = 0;
    let mut failed_tests = 0;

    macro_rules! run_test {
        ($test_name:expr, $test_fn:expr) => {
            if test_suite == "all" || test_suite == $test_name {
                info!("\n{}", "=".repeat(60));
                info!("Running test: {}", $test_name);
                info!("{}", "=".repeat(60));
                total_tests += 1;
                
                match $test_fn.await {
                    Ok(_) => {
                        info!("✅ Test '{}' PASSED", $test_name);
                        passed_tests += 1;
                    },
                    Err(e) => {
                        error!("❌ Test '{}' FAILED: {}", $test_name, e);
                        failed_tests += 1;
                        
                        // Print cluster status for debugging
                        if let Err(health_err) = chaos.check_cluster_health().await {
                            error!("Failed to check cluster health: {}", health_err);
                        }
                    }
                }
            }
        };
    }

    // Basic functionality tests
    run_test!("basic-operations", BasicScenarios::test_basic_operations(&harness));
    run_test!("concurrent-operations", BasicScenarios::test_concurrent_operations(harness.clone(), config.clone()));
    run_test!("object-sizes", BasicScenarios::test_object_sizes(&harness, &config));
    run_test!("erasure-coding-resilience", BasicScenarios::test_erasure_coding_resilience(&harness, &chaos, &config));

    // Chaos testing scenarios
    run_test!("coordinator-failure", ChaosScenarios::test_coordinator_failure(&harness, &chaos, &config));
    run_test!("gateway-failure", ChaosScenarios::test_gateway_failure(&harness, &chaos, &config));
    run_test!("continuous-chaos", ChaosScenarios::test_continuous_chaos(harness.clone(), chaos.clone(), config.clone()));
    
    // Parquet/DuckDB tests
    run_test!("parquet-duckdb-integration", parquet_test::test_parquet_duckdb_integration(harness.clone(), config.clone()));
    run_test!("large-parquet-files", parquet_test::test_large_parquet_files(harness.clone(), config.clone()));
    
    // Performance tests
    run_test!("parquet-baseline", perf_test::test_parquet_baseline(harness.clone(), config.clone()));
    run_test!("parquet-performance", perf_test::test_parquet_performance_at_scale(harness.clone(), config.clone()));

    // Print final results
    info!("\n{}", "=".repeat(60));
    info!("🏁 E2E Test Suite Complete");
    info!("{}", "=".repeat(60));
    info!("Total tests: {}", total_tests);
    info!("Passed: {}", passed_tests);
    info!("Failed: {}", failed_tests);
    info!("Success rate: {:.1}%", if total_tests > 0 { (passed_tests as f64 / total_tests as f64) * 100.0 } else { 0.0 });

    if failed_tests > 0 {
        error!("❌ Some tests failed!");
        std::process::exit(1);
    } else {
        info!("✅ All tests passed!");
        Ok(())
    }
}

