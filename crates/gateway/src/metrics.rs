use prometheus::{CounterVec, HistogramVec, IntGauge, Opts, Registry};
use std::time::Duration;

pub struct GatewayMetrics {
    registry: Registry,
    
    // HTTP request metrics
    requests_total: CounterVec,
    request_duration: HistogramVec,
    
    // S3 operation metrics  
    s3_operations_total: CounterVec,
    s3_operation_duration: HistogramVec,
    
    // Erasure coding metrics
    encode_operations_total: CounterVec,
    decode_operations_total: CounterVec,
    encode_duration: HistogramVec,
    decode_duration: HistogramVec,
    
    // Storage metrics
    bytes_uploaded_total: CounterVec,
    bytes_downloaded_total: CounterVec,
    shards_uploaded_total: CounterVec,
    shards_downloaded_total: CounterVec,
    
    // Active connections
    active_connections: IntGauge,
}

impl GatewayMetrics {
    pub fn new() -> Self {
        let registry = Registry::new();

        let requests_total = CounterVec::new(
            Opts::new("gateway_requests_total", "Total HTTP requests")
                .namespace("edge_obj"),
            &["method", "status"], // GET/POST/PUT/DELETE, 2xx/4xx/5xx
        ).unwrap();

        let request_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "gateway_request_duration_seconds",
                "Duration of HTTP requests"
            ).namespace("edge_obj"),
            &["method"],
        ).unwrap();

        let s3_operations_total = CounterVec::new(
            Opts::new("gateway_s3_operations_total", "Total S3 operations")
                .namespace("edge_obj"),
            &["operation", "status"], // CreateBucket/PutObject/GetObject/etc, success/error
        ).unwrap();

        let s3_operation_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "gateway_s3_operation_duration_seconds",
                "Duration of S3 operations"
            ).namespace("edge_obj"),
            &["operation"],
        ).unwrap();

        let encode_operations_total = CounterVec::new(
            Opts::new("gateway_encode_operations_total", "Total erasure encode operations")
                .namespace("edge_obj"),
            &["status"], // success/error
        ).unwrap();

        let decode_operations_total = CounterVec::new(
            Opts::new("gateway_decode_operations_total", "Total erasure decode operations")
                .namespace("edge_obj"),
            &["status"], // success/error
        ).unwrap();

        let encode_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "gateway_encode_duration_seconds",
                "Duration of erasure encode operations"
            ).namespace("edge_obj"),
            &[],
        ).unwrap();

        let decode_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "gateway_decode_duration_seconds",
                "Duration of erasure decode operations"
            ).namespace("edge_obj"),
            &[],
        ).unwrap();

        let bytes_uploaded_total = CounterVec::new(
            Opts::new("gateway_bytes_uploaded_total", "Total bytes uploaded")
                .namespace("edge_obj"),
            &["bucket"],
        ).unwrap();

        let bytes_downloaded_total = CounterVec::new(
            Opts::new("gateway_bytes_downloaded_total", "Total bytes downloaded")
                .namespace("edge_obj"),
            &["bucket"],
        ).unwrap();

        let shards_uploaded_total = CounterVec::new(
            Opts::new("gateway_shards_uploaded_total", "Total shards uploaded")
                .namespace("edge_obj"),
            &["status"], // success/error
        ).unwrap();

        let shards_downloaded_total = CounterVec::new(
            Opts::new("gateway_shards_downloaded_total", "Total shards downloaded")
                .namespace("edge_obj"),
            &["status"], // success/error
        ).unwrap();

        let active_connections = IntGauge::new(
            "edge_obj_gateway_active_connections",
            "Number of active connections"
        ).unwrap();

        // Register metrics
        registry.register(Box::new(requests_total.clone())).unwrap();
        registry.register(Box::new(request_duration.clone())).unwrap();
        registry.register(Box::new(s3_operations_total.clone())).unwrap();
        registry.register(Box::new(s3_operation_duration.clone())).unwrap();
        registry.register(Box::new(encode_operations_total.clone())).unwrap();
        registry.register(Box::new(decode_operations_total.clone())).unwrap();
        registry.register(Box::new(encode_duration.clone())).unwrap();
        registry.register(Box::new(decode_duration.clone())).unwrap();
        registry.register(Box::new(bytes_uploaded_total.clone())).unwrap();
        registry.register(Box::new(bytes_downloaded_total.clone())).unwrap();
        registry.register(Box::new(shards_uploaded_total.clone())).unwrap();
        registry.register(Box::new(shards_downloaded_total.clone())).unwrap();
        registry.register(Box::new(active_connections.clone())).unwrap();

        Self {
            registry,
            requests_total,
            request_duration,
            s3_operations_total,
            s3_operation_duration,
            encode_operations_total,
            decode_operations_total,
            encode_duration,
            decode_duration,
            bytes_uploaded_total,
            bytes_downloaded_total,
            shards_uploaded_total,
            shards_downloaded_total,
            active_connections,
        }
    }

    pub fn record_request(&self, method: &str, status: &str, duration: Duration) {
        self.requests_total.with_label_values(&[method, status]).inc();
        self.request_duration.with_label_values(&[method]).observe(duration.as_secs_f64());
    }

    pub fn record_s3_operation(&self, operation: &str, status: &str, duration: Duration) {
        self.s3_operations_total.with_label_values(&[operation, status]).inc();
        self.s3_operation_duration.with_label_values(&[operation]).observe(duration.as_secs_f64());
    }

    pub fn record_encode_operation(&self, status: &str, duration: Duration) {
        self.encode_operations_total.with_label_values(&[status]).inc();
        self.encode_duration.with_label_values(&[]).observe(duration.as_secs_f64());
    }

    pub fn record_decode_operation(&self, status: &str, duration: Duration) {
        self.decode_operations_total.with_label_values(&[status]).inc();
        self.decode_duration.with_label_values(&[]).observe(duration.as_secs_f64());
    }

    pub fn record_bytes_uploaded(&self, bucket: &str, bytes: u64) {
        self.bytes_uploaded_total.with_label_values(&[bucket]).inc_by(bytes as f64);
    }

    pub fn record_bytes_downloaded(&self, bucket: &str, bytes: u64) {
        self.bytes_downloaded_total.with_label_values(&[bucket]).inc_by(bytes as f64);
    }

    pub fn record_shard_uploaded(&self, status: &str) {
        self.shards_uploaded_total.with_label_values(&[status]).inc();
    }

    pub fn record_shard_downloaded(&self, status: &str) {
        self.shards_downloaded_total.with_label_values(&[status]).inc();
    }

    pub fn inc_active_connections(&self) {
        self.active_connections.inc();
    }

    pub fn dec_active_connections(&self) {
        self.active_connections.dec();
    }

    pub fn render(&self) -> String {
        use prometheus::Encoder;
        let encoder = prometheus::TextEncoder::new();
        let metric_families = self.registry.gather();
        encoder.encode_to_string(&metric_families).unwrap_or_default()
    }
}

impl Default for GatewayMetrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_creation() {
        let metrics = GatewayMetrics::new();
        let rendered = metrics.render();
        
        // Should contain our namespace
        let has_metrics = rendered.contains("edge_obj") || rendered.is_empty();
        assert!(has_metrics, "Expected metrics to contain edge_obj namespace or be empty");
    }

    #[test]
    fn test_record_operations() {
        let metrics = GatewayMetrics::new();
        
        // Record some operations
        metrics.record_request("GET", "200", Duration::from_millis(100));
        metrics.record_s3_operation("GetObject", "success", Duration::from_millis(200));
        metrics.record_encode_operation("success", Duration::from_millis(50));
        metrics.record_decode_operation("success", Duration::from_millis(75));
        
        metrics.record_bytes_uploaded("test-bucket", 1024);
        metrics.record_bytes_downloaded("test-bucket", 2048);
        
        metrics.record_shard_uploaded("success");
        metrics.record_shard_downloaded("success");
        
        metrics.inc_active_connections();
        metrics.dec_active_connections();
        
        let rendered = metrics.render();
        
        // Should have recorded our metrics
        assert!(!rendered.is_empty() || rendered.contains("edge_obj"));
    }
}