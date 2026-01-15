//! Application state management.

use anyhow::Result;
use saga_engine::{SagaExecutor, SagaStore, SqliteStore};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::instance::Instance;

/// Shared application state.
#[derive(Clone)]
pub struct AppState {
    /// Saga executor for managing workflows.
    pub executor: Arc<SagaExecutor<SqliteStore>>,
    /// In-memory instance store (would be a real DB in production).
    pub instances: Arc<RwLock<HashMap<uuid::Uuid, Instance>>>,
    /// Store reference for direct access.
    #[allow(dead_code)]
    pub store: Arc<SqliteStore>,
}

impl AppState {
    /// Create new application state.
    pub async fn new() -> Result<Self> {
        let store = SqliteStore::new("control-plane.db").await?;
        let store = Arc::new(store);
        
        // Initialize store tables
        store.init().await?;
        
        let executor = SagaExecutor::new(SqliteStore::new("control-plane.db").await?).await?;

        Ok(Self {
            executor: Arc::new(executor),
            instances: Arc::new(RwLock::new(HashMap::new())),
            store,
        })
    }
}
