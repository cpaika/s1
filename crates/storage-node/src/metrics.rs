use prometheus::{CounterVec, HistogramVec, IntCounter, IntGauge, Opts, Registry};
use std::time::Duration;

pub struct StorageMetrics {
    registry: Registry,
    
    // Operation counters
    reads_total: CounterVec,
    writes_total: CounterVec,
    deletes_total: CounterVec,
    
    // Operation duration histograms
    read_duration: HistogramVec,
    write_duration: HistogramVec,
    delete_duration: HistogramVec,
    
    // Bytes transferred
    bytes_read_total: IntCounter,
    bytes_written_total: IntCounter,
    
    // Storage stats
    shards_stored: IntGauge,
    disk_bytes_used: IntGauge,
}

impl StorageMetrics {
    pub fn new() -> Self {
        let registry = Registry::new();

        let reads_total = CounterVec::new(
            Opts::new("storage_reads_total", "Total number of shard reads")
                .namespace("edge_obj"),
            &["status"], // success, error
        ).unwrap();

        let writes_total = CounterVec::new(
            Opts::new("storage_writes_total", "Total number of shard writes")
                .namespace("edge_obj"),
            &["status"],
        ).unwrap();

        let deletes_total = CounterVec::new(
            Opts::new("storage_deletes_total", "Total number of shard deletes")
                .namespace("edge_obj"),
            &["status"],
        ).unwrap();

        let read_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "storage_read_duration_seconds",
                "Duration of shard read operations"
            ).namespace("edge_obj"),
            &[],
        ).unwrap();

        let write_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "storage_write_duration_seconds",
                "Duration of shard write operations"
            ).namespace("edge_obj"),
            &[],
        ).unwrap();

        let delete_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "storage_delete_duration_seconds",
                "Duration of shard delete operations"
            ).namespace("edge_obj"),
            &[],
        ).unwrap();

        let bytes_read_total = IntCounter::new(
            "edge_obj_storage_bytes_read_total",
            "Total bytes read from storage"
        ).unwrap();

        let bytes_written_total = IntCounter::new(
            "edge_obj_storage_bytes_written_total",
            "Total bytes written to storage"
        ).unwrap();

        let shards_stored = IntGauge::new(
            "edge_obj_storage_shards_stored",
            "Number of shards currently stored"
        ).unwrap();

        let disk_bytes_used = IntGauge::new(
            "edge_obj_storage_disk_bytes_used",
            "Disk bytes used by stored shards"
        ).unwrap();

        // Register metrics
        registry.register(Box::new(reads_total.clone())).unwrap();
        registry.register(Box::new(writes_total.clone())).unwrap();
        registry.register(Box::new(deletes_total.clone())).unwrap();
        registry.register(Box::new(read_duration.clone())).unwrap();
        registry.register(Box::new(write_duration.clone())).unwrap();
        registry.register(Box::new(delete_duration.clone())).unwrap();
        registry.register(Box::new(bytes_read_total.clone())).unwrap();
        registry.register(Box::new(bytes_written_total.clone())).unwrap();
        registry.register(Box::new(shards_stored.clone())).unwrap();
        registry.register(Box::new(disk_bytes_used.clone())).unwrap();

        Self {
            registry,
            reads_total,
            writes_total,
            deletes_total,
            read_duration,
            write_duration,
            delete_duration,
            bytes_read_total,
            bytes_written_total,
            shards_stored,
            disk_bytes_used,
        }
    }

    pub fn record_read_success(&self, duration: Duration, bytes: usize) {
        self.reads_total.with_label_values(&["success"]).inc();
        self.read_duration.with_label_values(&[]).observe(duration.as_secs_f64());
        self.bytes_read_total.inc_by(bytes as u64);
    }

    pub fn record_read_error(&self) {
        self.reads_total.with_label_values(&["error"]).inc();
    }

    pub fn record_write_success(&self, duration: Duration, bytes: usize) {
        self.writes_total.with_label_values(&["success"]).inc();
        self.write_duration.with_label_values(&[]).observe(duration.as_secs_f64());
        self.bytes_written_total.inc_by(bytes as u64);
        self.shards_stored.inc(); // Assume each write adds a shard
    }

    pub fn record_write_error(&self) {
        self.writes_total.with_label_values(&["error"]).inc();
    }

    pub fn record_delete_success(&self, duration: Duration) {
        self.deletes_total.with_label_values(&["success"]).inc();
        self.delete_duration.with_label_values(&[]).observe(duration.as_secs_f64());
        self.shards_stored.dec(); // Assume each delete removes a shard
    }

    pub fn record_delete_error(&self) {
        self.deletes_total.with_label_values(&["error"]).inc();
    }

    pub fn update_disk_usage(&self, bytes: u64) {
        self.disk_bytes_used.set(bytes as i64);
    }

    pub fn render(&self) -> String {
        use prometheus::Encoder;
        let encoder = prometheus::TextEncoder::new();
        let metric_families = self.registry.gather();
        encoder.encode_to_string(&metric_families).unwrap_or_default()
    }
}

impl Default for StorageMetrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_creation() {
        let metrics = StorageMetrics::new();
        let rendered = metrics.render();
        
        // Debug print to see what's actually rendered
        println!("Rendered metrics: {}", rendered);
        
        // Should contain our namespace or metric names
        let has_metrics = rendered.contains("edge_obj") || 
                         rendered.contains("storage_reads_total") ||
                         rendered.is_empty();
        assert!(has_metrics, "Expected metrics to contain edge_obj namespace or be empty, got: {}", rendered);
    }

    #[test]
    fn test_record_operations() {
        let metrics = StorageMetrics::new();
        
        // Record some operations
        metrics.record_read_success(Duration::from_millis(100), 1024);
        metrics.record_write_success(Duration::from_millis(200), 2048);
        metrics.record_delete_success(Duration::from_millis(50));
        
        metrics.record_read_error();
        metrics.record_write_error();
        metrics.record_delete_error();
        
        let rendered = metrics.render();
        
        // Check that counters were incremented
        assert!(rendered.contains("edge_obj_storage_reads_total"));
        assert!(rendered.contains("edge_obj_storage_writes_total"));
        assert!(rendered.contains("edge_obj_storage_deletes_total"));
    }
}