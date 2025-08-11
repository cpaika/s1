use anyhow::Result;
use rand::{thread_rng, Rng, distributions::Alphanumeric};
use sha2::{Sha256, Digest};

/// Generate random test data of specified size
pub fn generate_test_data(size: usize) -> Vec<u8> {
    let mut rng = thread_rng();
    (0..size).map(|_| rng.gen::<u8>()).collect()
}

/// Generate a random bucket name for testing
pub fn generate_bucket_name() -> String {
    let suffix: String = thread_rng()
        .sample_iter(&Alphanumeric)
        .take(8)
        .map(char::from)
        .collect();
    format!("test-bucket-{}", suffix.to_lowercase())
}

/// Generate a random object key for testing
pub fn generate_object_key() -> String {
    let suffix: String = thread_rng()
        .sample_iter(&Alphanumeric)
        .take(12)
        .map(char::from)
        .collect();
    format!("test-object-{}", suffix.to_lowercase())
}

/// Compute SHA256 hash of data
pub fn compute_sha256(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    format!("{:x}", hasher.finalize())
}

/// Create test data with specific patterns for verification
pub fn create_pattern_data(size: usize, pattern: u8) -> Vec<u8> {
    vec![pattern; size]
}

/// Create test data with incrementing bytes
pub fn create_sequential_data(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 256) as u8).collect()
}

/// Verify that data matches expected pattern
pub fn verify_pattern_data(data: &[u8], expected_pattern: u8) -> Result<()> {
    for (i, &byte) in data.iter().enumerate() {
        if byte != expected_pattern {
            anyhow::bail!("Pattern mismatch at byte {}: expected {}, got {}", i, expected_pattern, byte);
        }
    }
    Ok(())
}

/// Verify that data matches expected sequential pattern
pub fn verify_sequential_data(data: &[u8]) -> Result<()> {
    for (i, &byte) in data.iter().enumerate() {
        let expected = (i % 256) as u8;
        if byte != expected {
            anyhow::bail!("Sequential pattern mismatch at byte {}: expected {}, got {}", i, expected, byte);
        }
    }
    Ok(())
}

/// Convert bytes to human-readable size
pub fn format_bytes(bytes: usize) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB"];
    let mut size = bytes as f64;
    let mut unit_index = 0;
    
    while size >= 1024.0 && unit_index < UNITS.len() - 1 {
        size /= 1024.0;
        unit_index += 1;
    }
    
    if unit_index == 0 {
        format!("{} {}", bytes, UNITS[unit_index])
    } else {
        format!("{:.1} {}", size, UNITS[unit_index])
    }
}

/// Test configuration for different scenarios
#[derive(Clone, Debug)]
pub struct TestConfig {
    pub small_object_size: usize,
    pub medium_object_size: usize,
    pub large_object_size: usize,
    pub max_concurrent_operations: usize,
    pub chaos_test_duration_secs: u64,
    pub repair_wait_time_secs: u64,
}

impl Default for TestConfig {
    fn default() -> Self {
        Self {
            small_object_size: 1024,           // 1KB
            medium_object_size: 1024 * 1024,   // 1MB  
            large_object_size: 10 * 1024 * 1024, // 10MB
            max_concurrent_operations: 10,
            chaos_test_duration_secs: 30,
            repair_wait_time_secs: 60,
        }
    }
}

/// Performance metrics for test runs
#[derive(Debug, Default)]
pub struct TestMetrics {
    pub total_operations: usize,
    pub successful_operations: usize,
    pub failed_operations: usize,
    pub total_bytes_transferred: usize,
    pub start_time: Option<std::time::Instant>,
    pub end_time: Option<std::time::Instant>,
}

impl TestMetrics {
    pub fn new() -> Self {
        Self {
            start_time: Some(std::time::Instant::now()),
            ..Default::default()
        }
    }
    
    pub fn finish(&mut self) {
        self.end_time = Some(std::time::Instant::now());
    }
    
    pub fn duration(&self) -> Option<std::time::Duration> {
        match (self.start_time, self.end_time) {
            (Some(start), Some(end)) => Some(end - start),
            _ => None,
        }
    }
    
    pub fn success_rate(&self) -> f64 {
        if self.total_operations == 0 {
            0.0
        } else {
            self.successful_operations as f64 / self.total_operations as f64
        }
    }
    
    pub fn throughput_mbps(&self) -> Option<f64> {
        if let Some(duration) = self.duration() {
            let mb_transferred = self.total_bytes_transferred as f64 / (1024.0 * 1024.0);
            let seconds = duration.as_secs_f64();
            Some(mb_transferred / seconds)
        } else {
            None
        }
    }
}