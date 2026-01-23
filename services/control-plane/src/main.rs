//! Minimal Control Plane API
//!
//! A simple REST API demonstrating saga-based resource management.
//! This wraps the saga-engine to provide:
//! - Instance CRUD operations
//! - Saga-based creation/deletion with compensation
//! - Observability via structured tracing and Prometheus metrics

mod api;
mod instance;
mod metrics;
mod state;

use anyhow::Result;
use axum::{
    routing::{delete, get, post},
    Router,
};
use std::net::SocketAddr;
use tower_http::trace::TraceLayer;
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::state::AppState;

fn build_router(state: AppState) -> Router {
    Router::new()
        // Health check
        .route("/health", get(api::health))
        // Metrics endpoint
        .route("/metrics", get(api::metrics))
        // Instance API
        .route("/v1/instances", get(api::list_instances))
        .route("/v1/instances", post(api::create_instance))
        .route("/v1/instances/:id", get(api::get_instance))
        .route("/v1/instances/:id", delete(api::delete_instance))
        // Operations API (for saga status)
        .route("/v1/operations/:id", get(api::get_operation))
        // Middleware
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "control_plane=info,saga_engine=info,tower_http=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!("Starting Control Plane API");

    // Initialize application state
    let state = AppState::new().await?;

    // Initialize metrics
    metrics::init_metrics()?;

    // Build router
    let app = build_router(state);

    // Start server
    let addr = SocketAddr::from(([0, 0, 0, 0], 3000));
    info!("Listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
