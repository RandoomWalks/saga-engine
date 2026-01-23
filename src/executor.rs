//! Saga execution engine with recovery and compensation.

use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{error, info, instrument};
use uuid::Uuid;

use crate::error::{SagaError, SagaResult};
use crate::saga::{Saga, SagaId, SagaRecord, SagaState};
use crate::step::{StepContext, StepRecord, StepState};
use crate::store::SagaStore;

/// Configuration for the saga executor.
#[derive(Debug, Clone)]
pub struct ExecutorConfig {
    /// Maximum retry attempts for retryable steps.
    pub max_retries: u32,
    /// Whether to automatically recover incomplete sagas on startup.
    pub auto_recover: bool,
}

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            auto_recover: true,
        }
    }
}

/// The saga executor runs sagas and handles recovery/compensation.
pub struct SagaExecutor<S: SagaStore> {
    store: Arc<S>,
    #[allow(dead_code)] // Will be used for retry logic
    config: ExecutorConfig,
}

impl<S: SagaStore> SagaExecutor<S> {
    /// Create a new executor with the given store.
    pub async fn new(store: S) -> SagaResult<Self> {
        let store = Arc::new(store);
        store.init().await?;
        Ok(Self {
            store,
            config: ExecutorConfig::default(),
        })
    }

    /// Create a new executor with custom configuration.
    pub async fn with_config(store: S, config: ExecutorConfig) -> SagaResult<Self> {
        let store = Arc::new(store);
        store.init().await?;
        Ok(Self { store, config })
    }

    /// Run a saga with the given input.
    #[instrument(skip(self, saga, input), fields(saga_name = %saga.name()))]
    pub async fn run<I, O>(&self, saga: &Saga<I, O>, input: I) -> SagaResult<O>
    where
        I: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + Clone + 'static,
        O: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + 'static,
    {
        self.run_with_options(saga, input, None).await
    }

    /// Run a saga with an idempotency key for deduplication.
    #[instrument(skip(self, saga, input), fields(saga_name = %saga.name(), idempotency_key = ?idempotency_key))]
    pub async fn run_with_options<I, O>(
        &self,
        saga: &Saga<I, O>,
        input: I,
        idempotency_key: Option<String>,
    ) -> SagaResult<O>
    where
        I: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + Clone + 'static,
        O: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + 'static,
    {
        // Check for existing saga with same idempotency key
        if let Some(ref key) = idempotency_key {
            if let Some(existing) = self.store.get_saga_by_idempotency_key(key).await? {
                info!(saga_id = %existing.id, "Found existing saga with idempotency key");

                // If completed, return the output
                if existing.state == SagaState::Succeeded {
                    if let Some(output) = existing.output {
                        return Ok(serde_json::from_value(output)?);
                    }
                }

                // If failed/compensated, return error
                if existing.state.is_terminal() {
                    return Err(SagaError::DuplicateSaga(key.clone()));
                }

                // Otherwise, we could resume... for now, return error
                return Err(SagaError::DuplicateSaga(key.clone()));
            }
        }

        let saga_id = Uuid::new_v4();
        let now = Utc::now();
        let input_json = serde_json::to_value(&input)?;

        // Create saga record
        let record = SagaRecord {
            id: saga_id,
            name: saga.name().to_string(),
            state: SagaState::Created,
            idempotency_key,
            input: input_json,
            output: None,
            error: None,
            current_step: 0,
            total_steps: saga.step_count() as i32,
            created_at: now,
            updated_at: now,
        };

        self.store.create_saga(&record).await?;
        info!(saga_id = %saga_id, "Created saga");

        // Create step records
        for (i, step) in saga.steps.iter().enumerate() {
            let step_record = StepRecord {
                saga_id,
                step_index: i as i32,
                step_name: step.name.clone(),
                state: StepState::Pending,
                output: None,
                error: None,
                attempt: 0,
                started_at: None,
                completed_at: None,
            };
            self.store.create_step(&step_record).await?;
        }

        // Execute the saga
        self.execute_saga(saga_id, saga, input).await
    }

    /// Execute a saga from its current state.
    async fn execute_saga<I, O>(
        &self,
        saga_id: SagaId,
        saga: &Saga<I, O>,
        input: I,
    ) -> SagaResult<O>
    where
        I: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + Clone + 'static,
        O: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + 'static,
    {
        // Update state to running
        self.store
            .update_saga_state(saga_id, SagaState::Running, None)
            .await?;

        // Get current step states
        let steps = self.store.get_steps(saga_id).await?;
        let mut previous_outputs: HashMap<String, serde_json::Value> = HashMap::new();

        // Collect outputs from completed steps
        for step_record in &steps {
            if step_record.state == StepState::Completed {
                if let Some(ref output) = step_record.output {
                    previous_outputs.insert(step_record.step_name.clone(), output.clone());
                }
            }
        }

        // Find first non-completed step
        let start_index = steps
            .iter()
            .position(|s| s.state != StepState::Completed)
            .unwrap_or(0);

        // Execute steps
        for i in start_index..saga.steps.len() {
            let step_def = &saga.steps[i];
            let step_index = i as i32;

            self.store.update_saga_step(saga_id, step_index).await?;
            self.store
                .increment_step_attempt(saga_id, step_index)
                .await?;

            let ctx = StepContext {
                saga_id,
                input: input.clone(),
                step_index: i,
                step_name: step_def.name.clone(),
                previous_outputs: previous_outputs.clone(),
                attempt: 1, // TODO: Track actual attempts
            };

            info!(saga_id = %saga_id, step = %step_def.name, "Executing step");

            // Update step state to running
            self.store
                .update_step_state(saga_id, step_index, StepState::Running, None, None)
                .await?;

            // Execute the step
            match step_def.execute(&ctx).await {
                Ok(output) => {
                    info!(saga_id = %saga_id, step = %step_def.name, "Step completed");

                    self.store
                        .update_step_state(
                            saga_id,
                            step_index,
                            StepState::Completed,
                            Some(&output),
                            None,
                        )
                        .await?;

                    previous_outputs.insert(step_def.name.clone(), output);
                }
                Err(e) => {
                    error!(saga_id = %saga_id, step = %step_def.name, error = %e, "Step failed");

                    self.store
                        .update_step_state(
                            saga_id,
                            step_index,
                            StepState::Failed,
                            None,
                            Some(&e.to_string()),
                        )
                        .await?;

                    // Start compensation
                    return self.compensate_saga(saga_id, saga, input, i).await;
                }
            }
        }

        // All steps completed successfully
        self.store
            .update_saga_state(saga_id, SagaState::Succeeded, None)
            .await?;
        info!(saga_id = %saga_id, "Saga succeeded");

        // Get the final output (last step's output or construct from previous outputs)
        // For now, return the last step's output as the saga output
        if let Some(last_output) = previous_outputs.get(&saga.steps.last().unwrap().name) {
            self.store.set_saga_output(saga_id, last_output).await?;
            Ok(serde_json::from_value(last_output.clone())?)
        } else {
            // No output from last step, construct default
            Err(SagaError::Internal("No output from final step".to_string()))
        }
    }

    /// Compensate a saga starting from the given failed step.
    async fn compensate_saga<I, O>(
        &self,
        saga_id: SagaId,
        saga: &Saga<I, O>,
        input: I,
        failed_step_index: usize,
    ) -> SagaResult<O>
    where
        I: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + Clone + 'static,
        O: serde::Serialize + for<'de> serde::Deserialize<'de> + Send + Sync + 'static,
    {
        self.store
            .update_saga_state(saga_id, SagaState::Compensating, None)
            .await?;
        info!(saga_id = %saga_id, failed_step = failed_step_index, "Starting compensation");

        let steps = self.store.get_steps(saga_id).await?;
        let mut previous_outputs: HashMap<String, serde_json::Value> = HashMap::new();

        // Collect outputs from completed steps
        for step_record in &steps {
            if let Some(ref output) = step_record.output {
                previous_outputs.insert(step_record.step_name.clone(), output.clone());
            }
        }

        // Compensate in reverse order, from the step before the failed one
        for i in (0..failed_step_index).rev() {
            let step_record = &steps[i];

            // Only compensate completed steps
            if step_record.state != StepState::Completed {
                continue;
            }

            let step_def = &saga.steps[i];
            let step_index = i as i32;

            let ctx = StepContext {
                saga_id,
                input: input.clone(),
                step_index: i,
                step_name: step_def.name.clone(),
                previous_outputs: previous_outputs.clone(),
                attempt: 1,
            };

            info!(saga_id = %saga_id, step = %step_def.name, "Compensating step");

            self.store
                .update_step_state(saga_id, step_index, StepState::Compensating, None, None)
                .await?;

            match step_def.compensate(&ctx).await {
                Ok(()) => {
                    info!(saga_id = %saga_id, step = %step_def.name, "Step compensated");
                    self.store
                        .update_step_state(saga_id, step_index, StepState::Compensated, None, None)
                        .await?;
                }
                Err(e) => {
                    error!(saga_id = %saga_id, step = %step_def.name, error = %e, "Compensation failed");
                    self.store
                        .update_step_state(
                            saga_id,
                            step_index,
                            StepState::CompensationFailed,
                            None,
                            Some(&e.to_string()),
                        )
                        .await?;

                    // Mark saga as failed (compensation failed)
                    self.store
                        .update_saga_state(
                            saga_id,
                            SagaState::Failed,
                            Some(&format!(
                                "Compensation failed at step {}: {}",
                                step_def.name, e
                            )),
                        )
                        .await?;

                    return Err(SagaError::compensation_failed(
                        saga_id,
                        &step_def.name,
                        e.to_string(),
                    ));
                }
            }
        }

        // All compensations completed
        self.store
            .update_saga_state(saga_id, SagaState::Compensated, None)
            .await?;
        info!(saga_id = %saga_id, "Saga compensated");

        Err(SagaError::step_failed(
            saga_id,
            &saga.steps[failed_step_index].name,
            "Saga was compensated after step failure",
        ))
    }

    /// Recover and resume incomplete sagas.
    #[instrument(skip(self))]
    pub async fn recover(&self) -> SagaResult<Vec<SagaId>> {
        let recoverable = self.store.get_recoverable_sagas().await?;
        let mut recovered = Vec::new();

        for record in recoverable {
            info!(saga_id = %record.id, state = ?record.state, "Found recoverable saga");
            recovered.push(record.id);
            // Note: Actual recovery would need the saga definition to resume
            // This is tracked separately in the API layer
        }

        Ok(recovered)
    }

    /// Get the current state of a saga.
    pub async fn get_saga(&self, saga_id: SagaId) -> SagaResult<Option<SagaRecord>> {
        self.store.get_saga(saga_id).await
    }

    /// Get all steps for a saga.
    pub async fn get_steps(&self, saga_id: SagaId) -> SagaResult<Vec<StepRecord>> {
        self.store.get_steps(saga_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::SqliteStore;

    #[tokio::test]
    async fn test_executor_creation() {
        let store = SqliteStore::in_memory().await.unwrap();
        let executor = SagaExecutor::new(store).await.unwrap();

        // Verify store was initialized
        let recoverable = executor.recover().await.unwrap();
        assert!(recoverable.is_empty());
    }
}
