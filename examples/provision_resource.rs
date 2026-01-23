//! Example: Provision Resource Saga
//!
//! This example demonstrates a typical "provision resource" workflow:
//! 1. Reserve an IP address
//! 2. Create a database record
//! 3. Launch the workload
//! 4. Activate the resource
//!
//! If any step fails, the saga automatically compensates (rolls back)
//! the previously completed steps.

use async_trait::async_trait;
use saga_engine::{
    Saga, SagaExecutor, SqliteStore, Step, StepContext, StepDefinition, StepError, StepResult,
};
use serde::{Deserialize, Serialize};
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

// ============================================================================
// Input and Output Types
// ============================================================================

/// Input for provisioning a resource.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionInput {
    /// Name of the resource to provision.
    name: String,
    /// Size in GB.
    size_gb: u32,
    /// Network CIDR.
    network: String,
}

/// Final output after successful provisioning.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionOutput {
    /// Unique resource ID.
    resource_id: String,
    /// Assigned IP address.
    ip_address: String,
    /// Status message.
    status: String,
}

// ============================================================================
// Step 1: Reserve IP
// ============================================================================

struct ReserveIpStep;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReserveIpOutput {
    ip_address: String,
    reservation_id: String,
}

#[async_trait]
impl Step<ProvisionInput> for ReserveIpStep {
    type Output = ReserveIpOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        info!(
            saga_id = %ctx.saga_id,
            network = %ctx.input.network,
            "Reserving IP address"
        );

        // Simulate IP reservation
        let ip = format!("10.0.0.{}", (ctx.saga_id.as_u128() % 254) + 1);
        let reservation_id = format!("ip-res-{}", uuid::Uuid::new_v4());

        info!(ip = %ip, reservation_id = %reservation_id, "IP reserved");

        Ok(ReserveIpOutput {
            ip_address: ip,
            reservation_id,
        })
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        info!(saga_id = %ctx.saga_id, "Releasing IP reservation");

        if let Some(output) = ctx.get_previous_output::<ReserveIpOutput>("reserve-ip") {
            info!(reservation_id = %output.reservation_id, "IP reservation released");
        }

        Ok(())
    }

    fn name(&self) -> &str {
        "reserve-ip"
    }
}

// ============================================================================
// Step 2: Create Database Record
// ============================================================================

struct CreateRecordStep;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CreateRecordOutput {
    record_id: String,
}

#[async_trait]
impl Step<ProvisionInput> for CreateRecordStep {
    type Output = CreateRecordOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        info!(
            saga_id = %ctx.saga_id,
            name = %ctx.input.name,
            "Creating database record"
        );

        // Simulate DB record creation
        let record_id = format!("rec-{}", uuid::Uuid::new_v4());

        info!(record_id = %record_id, "Database record created");

        Ok(CreateRecordOutput { record_id })
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        info!(saga_id = %ctx.saga_id, "Deleting database record");

        if let Some(output) = ctx.get_previous_output::<CreateRecordOutput>("create-record") {
            info!(record_id = %output.record_id, "Database record deleted");
        }

        Ok(())
    }

    fn name(&self) -> &str {
        "create-record"
    }
}

// ============================================================================
// Step 3: Launch Workload
// ============================================================================

struct LaunchWorkloadStep {
    /// If true, this step will fail (for testing compensation).
    should_fail: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LaunchWorkloadOutput {
    workload_id: String,
    status: String,
}

#[async_trait]
impl Step<ProvisionInput> for LaunchWorkloadStep {
    type Output = LaunchWorkloadOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        info!(
            saga_id = %ctx.saga_id,
            size_gb = ctx.input.size_gb,
            "Launching workload"
        );

        if self.should_fail {
            info!(saga_id = %ctx.saga_id, "Simulating workload launch failure");
            return Err(StepError::new(
                "Failed to launch workload: insufficient resources",
            ));
        }

        let workload_id = format!("wl-{}", uuid::Uuid::new_v4());
        info!(workload_id = %workload_id, "Workload launched");

        Ok(LaunchWorkloadOutput {
            workload_id,
            status: "running".to_string(),
        })
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        info!(saga_id = %ctx.saga_id, "Stopping workload");

        if let Some(output) = ctx.get_previous_output::<LaunchWorkloadOutput>("launch-workload") {
            info!(workload_id = %output.workload_id, "Workload stopped");
        }

        Ok(())
    }

    fn name(&self) -> &str {
        "launch-workload"
    }
}

// ============================================================================
// Step 4: Activate Resource
// ============================================================================

struct ActivateResourceStep;

#[async_trait]
impl Step<ProvisionInput> for ActivateResourceStep {
    type Output = ProvisionOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<Self::Output> {
        info!(saga_id = %ctx.saga_id, "Activating resource");

        let ip = ctx
            .get_previous_output::<ReserveIpOutput>("reserve-ip")
            .map(|o| o.ip_address)
            .unwrap_or_else(|| "unknown".to_string());

        let record = ctx.get_previous_output::<CreateRecordOutput>("create-record");

        let resource_id = record
            .map(|r| r.record_id)
            .unwrap_or_else(|| "unknown".to_string());

        info!(resource_id = %resource_id, ip = %ip, "Resource activated");

        Ok(ProvisionOutput {
            resource_id,
            ip_address: ip,
            status: "active".to_string(),
        })
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInput>) -> StepResult<()> {
        info!(saga_id = %ctx.saga_id, "Deactivating resource");
        Ok(())
    }

    fn name(&self) -> &str {
        "activate-resource"
    }
}

// ============================================================================
// Main
// ============================================================================

fn build_saga(should_fail: bool) -> Saga<ProvisionInput, ProvisionOutput> {
    Saga::builder("provision-resource")
        .step(StepDefinition::new(ReserveIpStep))
        .step(StepDefinition::new(CreateRecordStep))
        .step(StepDefinition::new(LaunchWorkloadStep { should_fail }))
        .step(StepDefinition::new(ActivateResourceStep))
        .build()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_target(false)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    println!("=== Saga Engine Example: Provision Resource ===\n");

    // Create store and executor
    let store = SqliteStore::in_memory().await?;
    let executor = SagaExecutor::new(store).await?;

    // Example 1: Successful provisioning
    println!("--- Example 1: Successful Provisioning ---\n");
    {
        let saga = build_saga(false);
        let input = ProvisionInput {
            name: "my-resource".to_string(),
            size_gb: 100,
            network: "10.0.0.0/24".to_string(),
        };

        match executor.run(&saga, input).await {
            Ok(output) => {
                println!("\n✅ Provisioning succeeded!");
                println!("   Resource ID: {}", output.resource_id);
                println!("   IP Address:  {}", output.ip_address);
                println!("   Status:      {}", output.status);
            }
            Err(e) => {
                println!("\n❌ Provisioning failed: {}", e);
            }
        }
    }

    println!("\n--- Example 2: Failed Provisioning with Compensation ---\n");
    {
        let saga = build_saga(true); // This will fail at launch-workload step
        let input = ProvisionInput {
            name: "failing-resource".to_string(),
            size_gb: 1000, // Too big!
            network: "10.0.0.0/24".to_string(),
        };

        match executor.run(&saga, input).await {
            Ok(output) => {
                println!("\n✅ Provisioning succeeded!");
                println!("   Resource ID: {}", output.resource_id);
            }
            Err(e) => {
                println!("\n❌ Provisioning failed (as expected): {}", e);
                println!("   All completed steps were compensated.");
            }
        }
    }

    println!("\n--- Example 3: Idempotency Check ---\n");
    {
        let saga = build_saga(false);
        let input = ProvisionInput {
            name: "idempotent-resource".to_string(),
            size_gb: 50,
            network: "10.0.0.0/24".to_string(),
        };

        // First execution
        let result1 = executor
            .run_with_options(&saga, input.clone(), Some("request-abc-123".to_string()))
            .await;
        println!("First request:  {:?}", result1.is_ok());

        // Second execution with same idempotency key
        let result2 = executor
            .run_with_options(&saga, input, Some("request-abc-123".to_string()))
            .await;
        println!(
            "Second request: {:?} (returns cached success result)",
            result2.is_ok()
        );
    }

    println!("\n=== Example Complete ===");
    Ok(())
}
