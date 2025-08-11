use axum::{routing::get, Router};
use clap::Parser;
use common::{RepairerConfig, EdgeObjectError};
use repairer::{Repairer, metrics::metrics_handler};
use std::net::SocketAddr;
use tokio::signal;
use tower_http::trace::TraceLayer;
use tracing::{info, error, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser, Debug)]
#[command(name = "repairer")]
#[command(about = "Edge Object Storage - Repairer Service")]
struct Args {
    /// Coordinator endpoint
    #[arg(long, env("COORDINATOR_ENDPOINT"), default_value = "http://localhost:8081")]
    coordinator_endpoint: String,

    /// Health check interval in seconds
    #[arg(long, env("CHECK_INTERVAL_SECS"), default_value = "300")]
    check_interval_secs: u64,

    /// Repair timeout in seconds
    #[arg(long, env("REPAIR_TIMEOUT_SECS"), default_value = "600")]
    repair_timeout_secs: u64,

    /// HTTP server bind address
    #[arg(long, env("BIND_ADDRESS"), default_value = "0.0.0.0:8080")]
    bind_address: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "repairer=info,common=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    // Parse command line arguments
    let args = Args::parse();
    
    info!(
        coordinator_endpoint = %args.coordinator_endpoint,
        check_interval = %args.check_interval_secs,
        repair_timeout = %args.repair_timeout_secs,
        bind_address = %args.bind_address,
        "Starting Edge Object Storage Repairer"
    );

    // Initialize metrics
    let _metrics = repairer::metrics::RepairerMetrics::init();

    // Create repairer configuration
    let config = RepairerConfig {
        coordinator_endpoint: args.coordinator_endpoint,
        check_interval_secs: args.check_interval_secs,
        repair_timeout_secs: args.repair_timeout_secs,
    };

    // Create repairer instance
    let repairer = Repairer::new(config);

    // Create HTTP server for health checks and metrics
    let app = Router::new()
        .route("/healthz", get(health_handler))
        .route("/readyz", get(readiness_handler))
        .route("/metrics", get(metrics_endpoint))
        .layer(TraceLayer::new_for_http());

    // Parse bind address
    let addr: SocketAddr = args.bind_address.parse()
        .map_err(|e| format!("Invalid bind address: {}", e))?;

    info!(addr = %addr, "Starting HTTP server for health checks and metrics");

    // Start HTTP server
    let server_task = {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, app).await {
                error!(error = %e, "HTTP server failed");
            }
        })
    };

    // Start repairer main loop
    let repairer_task = {
        tokio::spawn(async move {
            if let Err(e) = repairer.run().await {
                error!(error = %e, "Repairer service failed");
            }
        })
    };

    // Wait for shutdown signal
    tokio::select! {
        _ = shutdown_signal() => {
            info!("Shutdown signal received, stopping repairer");
        }
        _ = server_task => {
            warn!("HTTP server task completed unexpectedly");
        }
        _ = repairer_task => {
            warn!("Repairer task completed unexpectedly");
        }
    }

    info!("Repairer service stopped");
    Ok(())
}

async fn health_handler() -> &'static str {
    "OK"
}

async fn readiness_handler() -> &'static str {
    // TODO: Add more sophisticated readiness checks
    // - Can connect to coordinator
    // - Can query storage nodes
    "OK"
}

async fn metrics_endpoint() -> Result<String, (axum::http::StatusCode, String)> {
    metrics_handler()
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}