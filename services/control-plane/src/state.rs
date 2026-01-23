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
        Self::new_with_db("control-plane.db").await
    }

    /// Create new application state with a specific database URL/path.
    ///
    /// This is useful for tests (e.g. `sqlite::memory:`) and for running multiple
    /// instances locally without clobbering the same DB file.
    pub async fn new_with_db(database_url: &str) -> Result<Self> {
        let store = SqliteStore::new(database_url).await?;
        let store = Arc::new(store);

        // Initialize store tables once.
        store.init().await?;

        // Reuse the same underlying pool for executor/store.
        let executor = SagaExecutor::new(store.as_ref().clone()).await?;

        Ok(Self {
            executor: Arc::new(executor),
            instances: Arc::new(RwLock::new(HashMap::new())),
            store,
        })
    }
}
