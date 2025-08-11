use prometheus::{
    register_counter, register_histogram, register_gauge,
    Counter, Histogram, Gauge, Encoder, TextEncoder,
};
use std::sync::OnceLock;

pub struct RepairerMetrics {
    pub repair_cycles_total: Counter,
    pub repair_tasks_started_total: Counter,
    pub repair_tasks_completed_total: Counter,
    pub repair_tasks_failed_total: Counter,
    pub healthy_nodes_gauge: Gauge,
    pub total_nodes_gauge: Gauge,
    pub repair_duration_histogram: Histogram,
    pub shards_reconstructed_total: Counter,
    pub shards_uploaded_total: Counter,
    pub repair_candidates_gauge: Gauge,
    pub active_repairs_gauge: Gauge,
}

static METRICS: OnceLock<RepairerMetrics> = OnceLock::new();

impl RepairerMetrics {
    pub fn init() -> &'static RepairerMetrics {
        METRICS.get_or_init(|| {
            RepairerMetrics {
                repair_cycles_total: register_counter!(
                    "repairer_repair_cycles_total",
                    "Total number of repair cycles executed"
                ).unwrap(),
                
                repair_tasks_started_total: register_counter!(
                    "repairer_repair_tasks_started_total",
                    "Total number of repair tasks started"
                ).unwrap(),
                
                repair_tasks_completed_total: register_counter!(
                    "repairer_repair_tasks_completed_total",
                    "Total number of repair tasks completed successfully"
                ).unwrap(),
                
                repair_tasks_failed_total: register_counter!(
                    "repairer_repair_tasks_failed_total",
                    "Total number of repair tasks that failed"
                ).unwrap(),
                
                healthy_nodes_gauge: register_gauge!(
                    "repairer_healthy_nodes",
                    "Number of healthy storage nodes"
                ).unwrap(),
                
                total_nodes_gauge: register_gauge!(
                    "repairer_total_nodes",
                    "Total number of storage nodes"
                ).unwrap(),
                
                repair_duration_histogram: register_histogram!(
                    "repairer_repair_duration_seconds",
                    "Duration of repair operations in seconds"
                ).unwrap(),
                
                shards_reconstructed_total: register_counter!(
                    "repairer_shards_reconstructed_total",
                    "Total number of shards reconstructed using erasure coding"
                ).unwrap(),
                
                shards_uploaded_total: register_counter!(
                    "repairer_shards_uploaded_total",
                    "Total number of repaired shards uploaded to storage nodes"
                ).unwrap(),
                
                repair_candidates_gauge: register_gauge!(
                    "repairer_repair_candidates",
                    "Number of objects identified as needing repair"
                ).unwrap(),
                
                active_repairs_gauge: register_gauge!(
                    "repairer_active_repairs",
                    "Number of currently active repair operations"
                ).unwrap(),
            }
        })
    }

    pub fn get() -> &'static RepairerMetrics {
        METRICS.get().expect("Metrics not initialized")
    }
}

pub fn metrics_handler() -> Result<String, Box<dyn std::error::Error>> {
    let encoder = TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer)?;
    Ok(String::from_utf8(buffer)?)
}