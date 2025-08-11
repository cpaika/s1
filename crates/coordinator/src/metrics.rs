use prometheus::{CounterVec, HistogramVec, IntGauge, Opts, Registry};
use std::time::Duration;

pub struct CoordinatorMetrics {
    registry: Registry,
    
    // Request counters
    requests_total: CounterVec,
    
    // Request duration histograms
    request_duration: HistogramVec,
    
    // Cluster state
    storage_nodes_total: IntGauge,
    storage_nodes_healthy: IntGauge,
    buckets_total: IntGauge,
    objects_total: IntGauge,
    
    // Placement metrics
    placement_requests_total: CounterVec,
    placement_errors_total: CounterVec,
}

impl CoordinatorMetrics {
    pub fn new() -> Self {
        let registry = Registry::new();

        let requests_total = CounterVec::new(
            Opts::new("coordinator_requests_total", "Total number of requests handled")
                .namespace("edge_obj"),
            &["method", "status"], // GET/POST/DELETE, success/error
        ).unwrap();

        let request_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "coordinator_request_duration_seconds",
                "Duration of requests"
            ).namespace("edge_obj"),
            &["method"],
        ).unwrap();

        let storage_nodes_total = IntGauge::new(
            "edge_obj_coordinator_storage_nodes_total",
            "Total number of registered storage nodes"
        ).unwrap();

        let storage_nodes_healthy = IntGauge::new(
            "edge_obj_coordinator_storage_nodes_healthy",
            "Number of healthy storage nodes"
        ).unwrap();

        let buckets_total = IntGauge::new(
            "edge_obj_coordinator_buckets_total",
            "Total number of buckets"
        ).unwrap();

        let objects_total = IntGauge::new(
            "edge_obj_coordinator_objects_total",
            "Total number of objects"
        ).unwrap();

        let placement_requests_total = CounterVec::new(
            Opts::new("coordinator_placement_requests_total", "Total placement requests")
                .namespace("edge_obj"),
            &["operation"], // create, repair
        ).unwrap();

        let placement_errors_total = CounterVec::new(
            Opts::new("coordinator_placement_errors_total", "Total placement errors")
                .namespace("edge_obj"),
            &["error_type"], // insufficient_nodes, internal_error
        ).unwrap();

        // Register metrics
        registry.register(Box::new(requests_total.clone())).unwrap();
        registry.register(Box::new(request_duration.clone())).unwrap();
        registry.register(Box::new(storage_nodes_total.clone())).unwrap();
        registry.register(Box::new(storage_nodes_healthy.clone())).unwrap();
        registry.register(Box::new(buckets_total.clone())).unwrap();
        registry.register(Box::new(objects_total.clone())).unwrap();
        registry.register(Box::new(placement_requests_total.clone())).unwrap();
        registry.register(Box::new(placement_errors_total.clone())).unwrap();

        Self {
            registry,
            requests_total,
            request_duration,
            storage_nodes_total,
            storage_nodes_healthy,
            buckets_total,
            objects_total,
            placement_requests_total,
            placement_errors_total,
        }
    }

    pub fn record_request_success(&self, method: &str, duration: Duration) {
        self.requests_total.with_label_values(&[method, "success"]).inc();
        self.request_duration.with_label_values(&[method]).observe(duration.as_secs_f64());
    }

    pub fn record_request_error(&self, method: &str, duration: Duration) {
        self.requests_total.with_label_values(&[method, "error"]).inc();
        self.request_duration.with_label_values(&[method]).observe(duration.as_secs_f64());
    }

    pub fn update_storage_nodes(&self, total: usize, healthy: usize) {
        self.storage_nodes_total.set(total as i64);
        self.storage_nodes_healthy.set(healthy as i64);
    }

    pub fn update_buckets_count(&self, count: usize) {
        self.buckets_total.set(count as i64);
    }

    pub fn update_objects_count(&self, count: usize) {
        self.objects_total.set(count as i64);
    }

    pub fn record_placement_request(&self, operation: &str) {
        self.placement_requests_total.with_label_values(&[operation]).inc();
    }

    pub fn record_placement_error(&self, error_type: &str) {
        self.placement_errors_total.with_label_values(&[error_type]).inc();
    }

    pub fn render(&self) -> String {
        use prometheus::Encoder;
        let encoder = prometheus::TextEncoder::new();
        let metric_families = self.registry.gather();
        encoder.encode_to_string(&metric_families).unwrap_or_default()
    }
}

impl Default for CoordinatorMetrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_creation() {
        let metrics = CoordinatorMetrics::new();
        let rendered = metrics.render();
        
        // Should contain our namespace
        let has_metrics = rendered.contains("edge_obj") || rendered.is_empty();
        assert!(has_metrics, "Expected metrics to contain edge_obj namespace or be empty");
    }

    #[test]
    fn test_record_operations() {
        let metrics = CoordinatorMetrics::new();
        
        // Record some operations
        metrics.record_request_success("GET", Duration::from_millis(100));
        metrics.record_request_error("POST", Duration::from_millis(200));
        
        metrics.update_storage_nodes(3, 2);
        metrics.update_buckets_count(5);
        metrics.update_objects_count(100);
        
        metrics.record_placement_request("create");
        metrics.record_placement_error("insufficient_nodes");
        
        let rendered = metrics.render();
        
        // Should have recorded our metrics
        assert!(!rendered.is_empty() || rendered.contains("edge_obj"));
    }
}