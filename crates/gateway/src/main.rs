use clap::Parser;
use common::GatewayConfig;
use gateway::{server::GatewayServer, metrics::GatewayMetrics};
use std::sync::Arc;
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser)]
#[command(name = "gateway")]
#[command(about = "Edge Object Storage S3 Gateway")]
struct Args {
    /// Bind address for HTTP server
    #[arg(long, default_value = "0.0.0.0:8082")]
    bind_addr: String,

    /// Coordinator endpoint
    #[arg(long, default_value = "http://coordinator:8081")]
    coordinator_endpoint: String,

    /// Maximum body size in bytes
    #[arg(long, default_value = "1073741824")] // 1GB
    max_body_size: usize,

    /// Upload timeout in seconds
    #[arg(long, default_value = "300")]
    upload_timeout_secs: u64,

    /// Download timeout in seconds  
    #[arg(long, default_value = "60")]
    download_timeout_secs: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gateway=debug,common=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();

    let config = GatewayConfig {
        bind_addr: args.bind_addr,
        coordinator_endpoint: args.coordinator_endpoint,
        max_body_size: args.max_body_size,
        upload_timeout_secs: args.upload_timeout_secs,
        download_timeout_secs: args.download_timeout_secs,
    };

    info!("Starting gateway with config: {:?}", config);

    // Initialize metrics
    let metrics = Arc::new(GatewayMetrics::new());

    // Create and start server
    let server = GatewayServer::new(config, metrics);
    
    if let Err(e) = server.serve().await {
        error!("Server error: {}", e);
        return Err(e.into());
    }

    Ok(())
}