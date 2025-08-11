use clap::Parser;
use common::{CoordinatorConfig, PlacementStrategy};
use coordinator::{
    metadata::{CoordinatorState as CoordState, MetadataStore},
    placement::PlacementEngine,
    server::CoordinatorServer,
    metrics::CoordinatorMetrics,
};
use std::sync::{Arc, RwLock};
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser)]
#[command(name = "coordinator")]
#[command(about = "Edge Object Storage Coordinator")]
struct Args {
    /// Bind address for HTTP server
    #[arg(long, default_value = "0.0.0.0:8081")]
    bind_addr: String,

    /// Database file path
    #[arg(long, default_value = "/var/lib/edge-obj/coordinator.db")]
    db_path: String,

    /// Storage nodes (comma-separated endpoints)
    #[arg(long, value_delimiter = ',')]
    storage_nodes: Vec<String>,

    /// Data shards (k)
    #[arg(long, default_value = "2")]
    k: u16,

    /// Parity shards (m)
    #[arg(long, default_value = "1")]
    m: u16,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "coordinator=debug,common=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();

    let storage_nodes = if args.storage_nodes.is_empty() {
        vec![
            "storage-0".to_string(),
            "storage-1".to_string(),
            "storage-2".to_string(),
        ]
    } else {
        args.storage_nodes
    };

    let config = CoordinatorConfig {
        bind_addr: args.bind_addr,
        db_path: args.db_path.clone(),
        storage_nodes: storage_nodes.clone(),
        k: args.k,
        m: args.m,
    };

    info!("Starting coordinator with config: {:?}", config);

    // Initialize metadata store
    let metadata = Arc::new(MetadataStore::new(&config.db_path)?);

    // Initialize placement engine
    let placement_strategy = PlacementStrategy { k: config.k, m: config.m };
    let placement = Arc::new(RwLock::new(
        PlacementEngine::new(placement_strategy.clone(), storage_nodes)
    ));

    // Initialize metrics
    let metrics = Arc::new(CoordinatorMetrics::new());

    // Save initial coordinator state
    let coord_state = CoordState {
        placement: placement_strategy,
        storage_nodes: config.storage_nodes.clone(),
        node_health: config.storage_nodes.iter()
            .map(|node| (node.clone(), true))
            .collect(),
    };
    metadata.save_coordinator_state(&coord_state)?;

    // Create and start server
    let server = CoordinatorServer::new(metadata, placement, metrics, config);
    
    if let Err(e) = server.serve().await {
        error!("Server error: {}", e);
        return Err(e.into());
    }

    Ok(())
}