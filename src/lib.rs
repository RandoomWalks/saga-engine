//! # Saga Engine
//!
//! A typed saga/workflow execution engine with persistence, compensation, and recovery.
//!
//! ## Overview
//!
//! This crate implements the Saga pattern for managing distributed transactions.
//! Each saga is a sequence of steps where each step has an action (forward operation)
//! and a compensation (rollback operation).
//!
//! ## Example
//!
//! ```rust,ignore
//! use saga_engine::{Saga, SagaExecutor, Step, StepContext, StepResult};
//!
//! // Define a step
//! struct MyStep;
//!
//! #[async_trait::async_trait]
//! impl Step for MyStep {
//!     type Input = String;
//!     type Output = i32;
//!
//!     async fn execute(&self, ctx: &StepContext<Self::Input>) -> StepResult<Self::Output> {
//!         Ok(42)
//!     }
//!
//!     async fn compensate(&self, ctx: &StepContext<Self::Input>) -> StepResult<()> {
//!         Ok(())
//!     }
//! }
//! ```

pub mod error;
pub mod executor;
pub mod saga;
pub mod step;
pub mod store;

// Re-exports for convenient access
pub use error::{SagaError, SagaResult};
pub use executor::SagaExecutor;
pub use saga::{Saga, SagaBuilder, SagaId, SagaState};
pub use step::{Step, StepContext, StepDefinition, StepError, StepResult, StepState};
pub use store::{SagaStore, SqliteStore};

#[cfg(feature = "postgres")]
pub use store::PostgresStore;
