use crate::{s3_service::S3ServiceState, metrics::GatewayMetrics};
use common::{EdgeObjectError, GatewayConfig};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{error, info};

pub struct GatewayServer {
    config: GatewayConfig,
    s3_service: S3ServiceState,
    metrics: Arc<GatewayMetrics>,
}

impl GatewayServer {
    pub fn new(
        config: GatewayConfig,
        metrics: Arc<GatewayMetrics>,
    ) -> Self {
        let s3_service = S3ServiceState::new(config.clone());
        
        Self {
            config,
            s3_service,
            metrics,
        }
    }

    pub async fn serve(self) -> Result<(), EdgeObjectError> {
        let listener = TcpListener::bind(&self.config.bind_addr)
            .await
            .map_err(|e| EdgeObjectError::Io(e))?;

        info!(
            bind_addr = %self.config.bind_addr,
            coordinator = %self.config.coordinator_endpoint,
            "Starting S3 gateway server"
        );

        // Create router with S3 endpoints
        let app = self.s3_service.router()
            .route("/health", axum::routing::get(|| async { "OK" }))
            .route("/metrics", axum::routing::get(|| async { "# Gateway metrics placeholder" }));

        // Serve using axum
        axum::serve(listener, app)
            .await
            .map_err(|e| EdgeObjectError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::GatewayMetrics;

    #[test]
    fn test_gateway_server_creation() {
        let config = GatewayConfig::default();
        let metrics = Arc::new(GatewayMetrics::new());
        let server = GatewayServer::new(config, metrics);
        
        // Basic smoke test - server should be created without panicking
        assert!(!server.config.bind_addr.is_empty());
    }
}