//! Recovery and integration tests for the saga engine.

use async_trait::async_trait;
use saga_engine::{
    Saga, SagaExecutor, SqliteStore, Step, StepContext, StepDefinition, StepError, StepResult,
};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Test input for provisioning.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionInput {
    name: String,
    size: u32,
}

/// Test output.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionOutput {
    id: String,
    ip: String,
}

/// Counters to track step execution.
struct StepCounters {
    reserve_ip_count: AtomicUsize,
    reserve_ip_compensate_count: AtomicUsize,
    create_record_count: AtomicUsize,
    create_record_compensate_count: AtomicUsize,
    activate_count: AtomicUsize,
    activate_compensate_count: AtomicUsize,
}

impl Default for StepCounters {
    fn default() -> Self {
        Self {
            reserve_ip_count: AtomicUsize::new(0),
            reserve_ip_compensate_count: AtomicUsize::new(0),
            create_record_count: AtomicUsize::new(0),
            create_record_compensate_count: AtomicUsize::new(0),
            activate_count: AtomicUsize::new(0),
            activate_compensate_count: AtomicUsize::new(0),
        }
    }
}

// Step 1: Reserve IP
struct ReserveIpStep {
    counters: Arc<StepCounters>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReserveIpOutput {
    ip: String,
}

#[async_trait]
impl Step<ProvisionInput> for ReserveIpStep {
    type Output = ReserveIpOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        self.counters
            .reserve_ip_count
            .fetch_add(1, Ordering::SeqCst);
        Ok(ReserveIpOutput {
            ip: format!("10.0.0.{}", ctx.step_index + 1),
        })
    }

    async fn compensate(&self, _ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        self.counters
            .reserve_ip_compensate_count
            .fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn name(&self) -> &str {
        "reserve-ip"
    }
}

// Step 2: Create Record
struct CreateRecordStep {
    counters: Arc<StepCounters>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CreateRecordOutput {
    record_id: String,
}

#[async_trait]
impl Step<ProvisionInput> for CreateRecordStep {
    type Output = CreateRecordOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        self.counters
            .create_record_count
            .fetch_add(1, Ordering::SeqCst);
        Ok(CreateRecordOutput {
            record_id: format!("record-{}", ctx.input.name),
        })
    }

    async fn compensate(&self, _ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        self.counters
            .create_record_compensate_count
            .fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn name(&self) -> &str {
        "create-record"
    }
}

// Step 3: Activate (can be configured to fail)
struct ActivateStep {
    counters: Arc<StepCounters>,
    should_fail: bool,
}

#[async_trait]
impl Step<ProvisionInput> for ActivateStep {
    type Output = ProvisionOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        self.counters.activate_count.fetch_add(1, Ordering::SeqCst);

        if self.should_fail {
            return Err(StepError::new("Activation failed"));
        }

        // Get IP from previous step
        let ip: Option<ReserveIpOutput> = ctx.get_previous_output("reserve-ip");
        let ip_addr = ip.map(|o| o.ip).unwrap_or_else(|| "unknown".to_string());

        Ok(ProvisionOutput {
            id: format!("instance-{}", ctx.input.name),
            ip: ip_addr,
        })
    }

    async fn compensate(&self, _ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        self.counters
            .activate_compensate_count
            .fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn name(&self) -> &str {
        "activate"
    }
}

fn create_saga(
    counters: Arc<StepCounters>,
    fail_activate: bool,
) -> Saga<ProvisionInput, ProvisionOutput> {
    Saga::builder("provision-resource")
        .step(StepDefinition::new(ReserveIpStep {
            counters: counters.clone(),
        }))
        .step(StepDefinition::new(CreateRecordStep {
            counters: counters.clone(),
        }))
        .step(StepDefinition::new(ActivateStep {
            counters,
            should_fail: fail_activate,
        }))
        .build()
}

#[tokio::test]
async fn test_successful_saga() {
    let store = SqliteStore::in_memory().await.unwrap();
    let executor = SagaExecutor::new(store).await.unwrap();
    let counters = Arc::new(StepCounters::default());

    let saga = create_saga(counters.clone(), false);
    let input = ProvisionInput {
        name: "test-instance".to_string(),
        size: 100,
    };

    let result = executor.run(&saga, input).await;
    assert!(result.is_ok());

    let output = result.unwrap();
    assert_eq!(output.id, "instance-test-instance");
    assert_eq!(output.ip, "10.0.0.1");

    // Verify all steps executed exactly once
    assert_eq!(counters.reserve_ip_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.create_record_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.activate_count.load(Ordering::SeqCst), 1);

    // No compensations should have run
    assert_eq!(
        counters.reserve_ip_compensate_count.load(Ordering::SeqCst),
        0
    );
    assert_eq!(
        counters
            .create_record_compensate_count
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(counters.activate_compensate_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn test_saga_with_compensation() {
    let store = SqliteStore::in_memory().await.unwrap();
    let executor = SagaExecutor::new(store).await.unwrap();
    let counters = Arc::new(StepCounters::default());

    let saga = create_saga(counters.clone(), true); // Activate will fail
    let input = ProvisionInput {
        name: "test-instance".to_string(),
        size: 100,
    };

    let result = executor.run(&saga, input).await;
    assert!(result.is_err());

    // Verify forward steps executed
    assert_eq!(counters.reserve_ip_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.create_record_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.activate_count.load(Ordering::SeqCst), 1);

    // Verify compensations ran for completed steps (in reverse order)
    // Activate failed, so its compensation shouldn't run
    assert_eq!(counters.activate_compensate_count.load(Ordering::SeqCst), 0);
    // But reserve_ip and create_record should be compensated
    assert_eq!(
        counters.reserve_ip_compensate_count.load(Ordering::SeqCst),
        1
    );
    assert_eq!(
        counters
            .create_record_compensate_count
            .load(Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn test_idempotency() {
    let store = SqliteStore::in_memory().await.unwrap();
    let executor = SagaExecutor::new(store).await.unwrap();
    let counters = Arc::new(StepCounters::default());

    let saga = create_saga(counters.clone(), false);
    let input = ProvisionInput {
        name: "test-instance".to_string(),
        size: 100,
    };

    // First execution should succeed
    let result1 = executor
        .run_with_options(
            &saga,
            input.clone(),
            Some("idempotency-key-123".to_string()),
        )
        .await;
    assert!(result1.is_ok());

    // Steps should have been executed once
    assert_eq!(counters.reserve_ip_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.create_record_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.activate_count.load(Ordering::SeqCst), 1);

    // Second execution with same idempotency key should return cached result
    // (our implementation returns an error for simplicity; in production you'd return cached output)
    let result2 = executor
        .run_with_options(&saga, input, Some("idempotency-key-123".to_string()))
        .await;

    // Current implementation: returns cached output (success) since saga succeeded
    // Steps should NOT have been executed again
    assert_eq!(counters.reserve_ip_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.create_record_count.load(Ordering::SeqCst), 1);
    assert_eq!(counters.activate_count.load(Ordering::SeqCst), 1);

    // Both should succeed (second returns cached result)
    assert!(result2.is_ok());
}

#[tokio::test]
async fn test_saga_state_persistence() {
    let store = SqliteStore::in_memory().await.unwrap();
    let executor = SagaExecutor::new(store).await.unwrap();
    let counters = Arc::new(StepCounters::default());

    let saga = create_saga(counters, false);
    let input = ProvisionInput {
        name: "test-instance".to_string(),
        size: 100,
    };

    let _result = executor.run(&saga, input).await.unwrap();

    // We can't easily get the saga ID from the result, but we can verify
    // that recovery finds no incomplete sagas
    let recoverable = executor.recover().await.unwrap();
    assert!(recoverable.is_empty());
}
