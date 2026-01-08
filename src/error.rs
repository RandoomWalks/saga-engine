//! Error types for the saga engine.

use thiserror::Error;
use uuid::Uuid;

/// Result type alias for saga operations.
pub type SagaResult<T> = Result<T, SagaError>;

/// Errors that can occur during saga execution.
#[derive(Error, Debug)]
pub enum SagaError {
    /// A step failed during execution.
    #[error("Step '{step_name}' failed: {message}")]
    StepFailed {
        saga_id: Uuid,
        step_name: String,
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Compensation failed during rollback.
    #[error("Compensation for step '{step_name}' failed: {message}")]
    CompensationFailed {
        saga_id: Uuid,
        step_name: String,
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Database operation failed.
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    /// Serialization/deserialization error.
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Saga was not found.
    #[error("Saga not found: {0}")]
    SagaNotFound(Uuid),

    /// Step was not found.
    #[error("Step '{step_name}' not found in saga {saga_id}")]
    StepNotFound { saga_id: Uuid, step_name: String },

    /// Invalid state transition.
    #[error("Invalid state transition from {from:?} to {to:?}")]
    InvalidStateTransition { from: String, to: String },

    /// Saga already exists (idempotency check).
    #[error("Saga with idempotency key '{0}' already exists")]
    DuplicateSaga(String),

    /// Recovery failed.
    #[error("Failed to recover saga {saga_id}: {message}")]
    RecoveryFailed { saga_id: Uuid, message: String },

    /// Configuration error.
    #[error("Configuration error: {0}")]
    Configuration(String),

    /// Generic internal error.
    #[error("Internal error: {0}")]
    Internal(String),
}

impl SagaError {
    /// Create a step failed error.
    pub fn step_failed(
        saga_id: Uuid,
        step_name: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::StepFailed {
            saga_id,
            step_name: step_name.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Create a step failed error with a source.
    pub fn step_failed_with_source<E>(
        saga_id: Uuid,
        step_name: impl Into<String>,
        message: impl Into<String>,
        source: E,
    ) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        Self::StepFailed {
            saga_id,
            step_name: step_name.into(),
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Create a compensation failed error.
    pub fn compensation_failed(
        saga_id: Uuid,
        step_name: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::CompensationFailed {
            saga_id,
            step_name: step_name.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Returns true if this error is retryable.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            SagaError::Database(_) | SagaError::Internal(_) | SagaError::RecoveryFailed { .. }
        )
    }
}
