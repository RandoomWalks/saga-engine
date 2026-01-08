//! Step trait and step execution context.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::Arc;
use crate::saga::SagaId;

/// Result type for step operations.
pub type StepResult<T> = Result<T, StepError>;

/// Error type for step execution.
#[derive(Debug)]
pub struct StepError {
    pub message: String,
    pub retryable: bool,
    pub source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl StepError {
    /// Create a new non-retryable step error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
            source: None,
        }
    }

    /// Create a retryable step error.
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
            source: None,
        }
    }

    /// Attach a source error.
    pub fn with_source<E: std::error::Error + Send + Sync + 'static>(mut self, source: E) -> Self {
        self.source = Some(Box::new(source));
        self
    }
}

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for StepError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|e| e.as_ref() as &(dyn std::error::Error + 'static))
    }
}

/// State of a saga step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    /// Step has not been executed yet.
    Pending,
    /// Step is currently executing.
    Running,
    /// Step completed successfully.
    Completed,
    /// Step failed.
    Failed,
    /// Step compensation is running.
    Compensating,
    /// Step has been compensated.
    Compensated,
    /// Compensation failed.
    CompensationFailed,
}

impl StepState {
    /// Returns true if step needs compensation during rollback.
    pub fn needs_compensation(&self) -> bool {
        matches!(self, StepState::Completed)
    }
}

impl std::fmt::Display for StepState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            StepState::Pending => "pending",
            StepState::Running => "running",
            StepState::Completed => "completed",
            StepState::Failed => "failed",
            StepState::Compensating => "compensating",
            StepState::Compensated => "compensated",
            StepState::CompensationFailed => "compensation_failed",
        };
        write!(f, "{}", s)
    }
}

/// Record of a step's execution stored in the database.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepRecord {
    /// Saga this step belongs to.
    pub saga_id: SagaId,
    /// Index of this step in the saga.
    pub step_index: i32,
    /// Name of this step.
    pub step_name: String,
    /// Current state.
    pub state: StepState,
    /// Serialized output from execution.
    pub output: Option<serde_json::Value>,
    /// Error message if failed.
    pub error: Option<String>,
    /// Number of execution attempts.
    pub attempt: i32,
    /// When execution started.
    pub started_at: Option<DateTime<Utc>>,
    /// When execution completed.
    pub completed_at: Option<DateTime<Utc>>,
}

/// Context provided to steps during execution.
#[derive(Debug, Clone)]
pub struct StepContext<I>
where
    I: Clone,
{
    /// The saga instance ID.
    pub saga_id: SagaId,
    /// The saga input.
    pub input: I,
    /// Current step index.
    pub step_index: usize,
    /// Current step name.
    pub step_name: String,
    /// Outputs from previous steps (keyed by step name).
    pub previous_outputs: std::collections::HashMap<String, serde_json::Value>,
    /// Current attempt number (starts at 1).
    pub attempt: u32,
}

impl<I: Clone> StepContext<I> {
    /// Get the output from a previous step.
    pub fn get_previous_output<T: for<'de> Deserialize<'de>>(
        &self,
        step_name: &str,
    ) -> Option<T> {
        self.previous_outputs
            .get(step_name)
            .and_then(|v| serde_json::from_value(v.clone()).ok())
    }
}

/// Trait for implementing saga steps.
///
/// Each step has an `execute` method (the forward action) and a `compensate`
/// method (the rollback action).
#[async_trait]
pub trait Step<I>: Send + Sync
where
    I: Send + Sync + Clone,
{
    /// The output type produced by this step.
    type Output: Serialize + for<'de> Deserialize<'de> + Send + Sync;

    /// Execute the step's forward action.
    async fn execute(&self, ctx: &StepContext<I>) -> StepResult<Self::Output>;

    /// Execute the step's compensation (rollback) action.
    ///
    /// Called when a later step fails and the saga needs to roll back.
    async fn compensate(&self, ctx: &StepContext<I>) -> StepResult<()>;

    /// Returns the name of this step (used for logging/tracing).
    fn name(&self) -> &str;

    /// Returns true if this step can be retried on failure.
    fn is_retryable(&self) -> bool {
        false
    }

    /// Maximum number of retry attempts.
    fn max_retries(&self) -> u32 {
        3
    }
}

/// Type-erased step definition for storage in saga.
pub struct StepDefinition<I>
where
    I: Send + Sync + Clone,
{
    /// Name of this step.
    pub name: String,
    /// The step implementation (type-erased).
    inner: Arc<dyn ErasedStep<I>>,
}

impl<I> StepDefinition<I>
where
    I: Send + Sync + Clone + 'static,
{
    /// Create a new step definition from a step implementation.
    pub fn new<S>(step: S) -> Self
    where
        S: Step<I> + 'static,
    {
        let name = step.name().to_string();
        Self {
            name,
            inner: Arc::new(StepWrapper(step)),
        }
    }

    /// Execute the step.
    pub async fn execute(&self, ctx: &StepContext<I>) -> Result<serde_json::Value, StepError> {
        self.inner.execute_erased(ctx).await
    }

    /// Compensate the step.
    pub async fn compensate(&self, ctx: &StepContext<I>) -> StepResult<()> {
        self.inner.compensate_erased(ctx).await
    }

    /// Check if step is retryable.
    pub fn is_retryable(&self) -> bool {
        self.inner.is_retryable()
    }

    /// Get max retries.
    pub fn max_retries(&self) -> u32 {
        self.inner.max_retries()
    }
}

impl<I> Debug for StepDefinition<I>
where
    I: Send + Sync + Clone,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepDefinition")
            .field("name", &self.name)
            .finish()
    }
}

/// Internal trait for type-erased step execution.
#[async_trait]
trait ErasedStep<I>: Send + Sync
where
    I: Send + Sync + Clone,
{
    async fn execute_erased(&self, ctx: &StepContext<I>) -> Result<serde_json::Value, StepError>;
    async fn compensate_erased(&self, ctx: &StepContext<I>) -> StepResult<()>;
    fn is_retryable(&self) -> bool;
    fn max_retries(&self) -> u32;
}

/// Wrapper to implement ErasedStep for any Step.
struct StepWrapper<S>(S);

#[async_trait]
impl<I, S> ErasedStep<I> for StepWrapper<S>
where
    I: Send + Sync + Clone + 'static,
    S: Step<I> + 'static,
{
    async fn execute_erased(&self, ctx: &StepContext<I>) -> Result<serde_json::Value, StepError> {
        let output = self.0.execute(ctx).await?;
        serde_json::to_value(output).map_err(|e| StepError::new(e.to_string()))
    }

    async fn compensate_erased(&self, ctx: &StepContext<I>) -> StepResult<()> {
        self.0.compensate(ctx).await
    }

    fn is_retryable(&self) -> bool {
        self.0.is_retryable()
    }

    fn max_retries(&self) -> u32 {
        self.0.max_retries()
    }
}
