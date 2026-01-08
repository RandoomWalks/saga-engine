//! Core saga definition and state management.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::step::StepDefinition;

/// Unique identifier for a saga instance.
pub type SagaId = Uuid;

/// The state of a saga during its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SagaState {
    /// Saga has been created but not yet started.
    Created,
    /// Saga is currently executing steps.
    Running,
    /// All steps completed successfully.
    Succeeded,
    /// A step failed, saga is in failed state.
    Failed,
    /// Saga is executing compensation (rollback).
    Compensating,
    /// All compensations completed.
    Compensated,
}

impl SagaState {
    /// Returns true if the saga is in a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(self, SagaState::Succeeded | SagaState::Compensated)
    }

    /// Returns true if the saga can be resumed.
    pub fn is_resumable(&self) -> bool {
        matches!(
            self,
            SagaState::Created | SagaState::Running | SagaState::Failed | SagaState::Compensating
        )
    }

    /// Check if transition to target state is valid.
    pub fn can_transition_to(&self, target: SagaState) -> bool {
        use SagaState::*;
        matches!(
            (self, target),
            (Created, Running)
                | (Running, Succeeded)
                | (Running, Failed)
                | (Failed, Compensating)
                | (Compensating, Compensated)
                | (Compensating, Failed) // Compensation can fail
        )
    }
}

impl std::fmt::Display for SagaState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            SagaState::Created => "created",
            SagaState::Running => "running",
            SagaState::Succeeded => "succeeded",
            SagaState::Failed => "failed",
            SagaState::Compensating => "compensating",
            SagaState::Compensated => "compensated",
        };
        write!(f, "{}", s)
    }
}

/// Metadata about a saga instance stored in the database.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SagaRecord {
    /// Unique saga identifier.
    pub id: SagaId,
    /// Name of the saga type.
    pub name: String,
    /// Current state.
    pub state: SagaState,
    /// Optional idempotency key for deduplication.
    pub idempotency_key: Option<String>,
    /// Serialized input data.
    pub input: serde_json::Value,
    /// Serialized output data (if completed).
    pub output: Option<serde_json::Value>,
    /// Error message if failed.
    pub error: Option<String>,
    /// Current step index (0-based).
    pub current_step: i32,
    /// Total number of steps.
    pub total_steps: i32,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
}

/// A saga definition consisting of ordered steps.
#[derive(Debug)]
pub struct Saga<I, O>
where
    I: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone,
    O: Serialize + for<'de> Deserialize<'de> + Send + Sync,
{
    /// Name of this saga type.
    pub name: String,
    /// Ordered list of step definitions.
    pub steps: Vec<StepDefinition<I>>,
    /// Phantom data for output type.
    _output: std::marker::PhantomData<O>,
}

impl<I, O> Saga<I, O>
where
    I: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + 'static,
    O: Serialize + for<'de> Deserialize<'de> + Send + Sync + 'static,
{
    /// Create a new saga builder.
    pub fn builder(name: impl Into<String>) -> SagaBuilder<I, O> {
        SagaBuilder::new(name)
    }

    /// Get the name of this saga.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get the number of steps.
    pub fn step_count(&self) -> usize {
        self.steps.len()
    }

    /// Get a step by index.
    pub fn get_step(&self, index: usize) -> Option<&StepDefinition<I>> {
        self.steps.get(index)
    }

    /// Get a step by name.
    pub fn get_step_by_name(&self, name: &str) -> Option<(usize, &StepDefinition<I>)> {
        self.steps
            .iter()
            .enumerate()
            .find(|(_, s)| s.name == name)
    }
}

/// Builder for constructing sagas with a fluent API.
pub struct SagaBuilder<I, O>
where
    I: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone,
    O: Serialize + for<'de> Deserialize<'de> + Send + Sync,
{
    name: String,
    steps: Vec<StepDefinition<I>>,
    _output: std::marker::PhantomData<O>,
}

impl<I, O> SagaBuilder<I, O>
where
    I: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + 'static,
    O: Serialize + for<'de> Deserialize<'de> + Send + Sync + 'static,
{
    /// Create a new saga builder with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            steps: Vec::new(),
            _output: std::marker::PhantomData,
        }
    }

    /// Add a step to the saga.
    pub fn step(mut self, step: StepDefinition<I>) -> Self {
        self.steps.push(step);
        self
    }

    /// Build the saga.
    pub fn build(self) -> Saga<I, O> {
        Saga {
            name: self.name,
            steps: self.steps,
            _output: std::marker::PhantomData,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_saga_state_transitions() {
        assert!(SagaState::Created.can_transition_to(SagaState::Running));
        assert!(SagaState::Running.can_transition_to(SagaState::Succeeded));
        assert!(SagaState::Running.can_transition_to(SagaState::Failed));
        assert!(SagaState::Failed.can_transition_to(SagaState::Compensating));
        assert!(SagaState::Compensating.can_transition_to(SagaState::Compensated));

        assert!(!SagaState::Succeeded.can_transition_to(SagaState::Running));
        assert!(!SagaState::Compensated.can_transition_to(SagaState::Running));
    }

    #[test]
    fn test_saga_state_terminal() {
        assert!(SagaState::Succeeded.is_terminal());
        assert!(SagaState::Compensated.is_terminal());
        assert!(!SagaState::Running.is_terminal());
        assert!(!SagaState::Failed.is_terminal());
    }
}
