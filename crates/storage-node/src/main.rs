use clap::Parser;
use common::StorageConfig;
use std::sync::Arc;
use storage_node::{server::StorageNodeServer, storage::ShardStorage, metrics::StorageMetrics};
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser)]
#[command(name = "storage-node")]
#[command(about = "Edge Object Storage Node")]
struct Args {
    /// Bind address for HTTP server
    #[arg(long, default_value = "0.0.0.0:8080")]
    bind_addr: String,

    /// Data directory for storing shards
    #[arg(long, default_value = "/var/lib/edge-obj")]
    data_dir: String,

    /// Node ID (defaults to generated UUID)
    #[arg(long)]
    node_id: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "storage_node=debug,common=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();

    let node_id = args.node_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    let config = StorageConfig {
        bind_addr: args.bind_addr,
        data_dir: args.data_dir,
        node_id: node_id.clone(),
    };

    info!("Starting storage node with config: {:?}", config);

    // Initialize storage
    let storage = Arc::new(ShardStorage::new(&config.data_dir, node_id));
    storage.init().await?;

    // Initialize metrics
    let metrics = Arc::new(StorageMetrics::new());

    // Create and start server
    let server = StorageNodeServer::new(storage, metrics, config);
    
    if let Err(e) = server.serve().await {
        error!("Server error: {}", e);
        return Err(e.into());
    }

    Ok(())
}