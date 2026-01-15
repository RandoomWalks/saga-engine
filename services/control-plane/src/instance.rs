//! Instance resource model and saga definitions.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use saga_engine::{Saga, Step, StepContext, StepDefinition, StepError, StepResult};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;
use uuid::Uuid;
use std::collections::HashMap;

/// Instance state machine states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceState {
    /// Instance is being provisioned.
    Provisioning,
    /// Instance is running.
    Running,
    /// Instance is being deleted.
    Deleting,
    /// Instance has been deleted.
    Deleted,
    /// Instance failed to provision.
    Failed,
}

impl std::fmt::Display for InstanceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InstanceState::Provisioning => write!(f, "provisioning"),
            InstanceState::Running => write!(f, "running"),
            InstanceState::Deleting => write!(f, "deleting"),
            InstanceState::Deleted => write!(f, "deleted"),
            InstanceState::Failed => write!(f, "failed"),
        }
    }
}

/// Instance resource.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instance {
    pub id: Uuid,
    pub name: String,
    pub state: InstanceState,
    pub vcpus: u32,
    pub memory_mb: u32,
    pub ip_address: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Request to create an instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateInstanceRequest {
    pub name: String,
    pub vcpus: u32,
    pub memory_mb: u32,
}

/// Input for the provision instance saga.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvisionInstanceInput {
    pub request: CreateInstanceRequest,
    pub instance_id: Uuid,
}

/// Output from the provision instance saga.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvisionInstanceOutput {
    pub instance: Instance,
}

// ============================================================================
// Provision Instance Saga Steps
// ============================================================================

/// Step 1: Reserve resources (IP, compute capacity).
pub struct ReserveResourcesStep {
    pub instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveResourcesOutput {
    pub ip_address: String,
}

#[async_trait]
impl Step<ProvisionInstanceInput> for ReserveResourcesStep {
    type Output = ReserveResourcesOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInstanceInput>) -> StepResult<Self::Output> {
        info!(
            instance_id = %ctx.input.instance_id,
            name = %ctx.input.request.name,
            "Reserving resources"
        );

        // Simulate IP allocation
        let ip = format!("10.0.0.{}", (ctx.saga_id.as_u128() % 254) + 1);
        
        // Create initial instance record
        let instance = Instance {
            id: ctx.input.instance_id,
            name: ctx.input.request.name.clone(),
            state: InstanceState::Provisioning,
            vcpus: ctx.input.request.vcpus,
            memory_mb: ctx.input.request.memory_mb,
            ip_address: Some(ip.clone()),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        
        self.instances.write().await.insert(ctx.input.instance_id, instance);

        info!(instance_id = %ctx.input.instance_id, ip = %ip, "Resources reserved");

        Ok(ReserveResourcesOutput { ip_address: ip })
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInstanceInput>) -> StepResult<()> {
        info!(instance_id = %ctx.input.instance_id, "Releasing reserved resources");
        
        // Remove the instance record
        self.instances.write().await.remove(&ctx.input.instance_id);
        
        Ok(())
    }

    fn name(&self) -> &str {
        "reserve-resources"
    }
}

/// Step 2: Launch the workload.
pub struct LaunchWorkloadStep {
    #[allow(dead_code)]
    pub instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaunchWorkloadOutput {
    pub success: bool,
}

#[async_trait]
impl Step<ProvisionInstanceInput> for LaunchWorkloadStep {
    type Output = LaunchWorkloadOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInstanceInput>) -> StepResult<Self::Output> {
        info!(
            instance_id = %ctx.input.instance_id,
            vcpus = ctx.input.request.vcpus,
            memory_mb = ctx.input.request.memory_mb,
            "Launching workload"
        );

        // Simulate workload launch (in real system, this would spawn a VM/container)
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        info!(instance_id = %ctx.input.instance_id, "Workload launched");

        Ok(LaunchWorkloadOutput { success: true })
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInstanceInput>) -> StepResult<()> {
        info!(instance_id = %ctx.input.instance_id, "Stopping workload");
        Ok(())
    }

    fn name(&self) -> &str {
        "launch-workload"
    }
}

/// Step 3: Activate the instance.
pub struct ActivateInstanceStep {
    pub instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
}

#[async_trait]
impl Step<ProvisionInstanceInput> for ActivateInstanceStep {
    type Output = ProvisionInstanceOutput;

    async fn execute(&self, ctx: &StepContext<ProvisionInstanceInput>) -> StepResult<Self::Output> {
        info!(instance_id = %ctx.input.instance_id, "Activating instance");

        // Update instance state to running
        let mut instances = self.instances.write().await;
        if let Some(instance) = instances.get_mut(&ctx.input.instance_id) {
            instance.state = InstanceState::Running;
            instance.updated_at = Utc::now();
            
            info!(instance_id = %ctx.input.instance_id, "Instance activated");
            
            Ok(ProvisionInstanceOutput {
                instance: instance.clone(),
            })
        } else {
            Err(StepError::new("Instance not found"))
        }
    }

    async fn compensate(&self, ctx: &StepContext<ProvisionInstanceInput>) -> StepResult<()> {
        info!(instance_id = %ctx.input.instance_id, "Deactivating instance");
        
        let mut instances = self.instances.write().await;
        if let Some(instance) = instances.get_mut(&ctx.input.instance_id) {
            instance.state = InstanceState::Failed;
            instance.updated_at = Utc::now();
        }
        
        Ok(())
    }

    fn name(&self) -> &str {
        "activate-instance"
    }
}

/// Build the provision instance saga.
pub fn build_provision_saga(
    instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
) -> Saga<ProvisionInstanceInput, ProvisionInstanceOutput> {
    Saga::builder("provision-instance")
        .step(StepDefinition::new(ReserveResourcesStep {
            instances: instances.clone(),
        }))
        .step(StepDefinition::new(LaunchWorkloadStep {
            instances: instances.clone(),
        }))
        .step(StepDefinition::new(ActivateInstanceStep {
            instances,
        }))
        .build()
}

// ============================================================================
// Delete Instance Saga
// ============================================================================

/// Input for the delete instance saga.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteInstanceInput {
    pub instance_id: Uuid,
}

/// Output from the delete instance saga.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteInstanceOutput {
    pub deleted: bool,
}

/// Step 1: Stop the workload.
pub struct StopWorkloadStep {
    pub instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopWorkloadOutput {
    pub stopped: bool,
}

#[async_trait]
impl Step<DeleteInstanceInput> for StopWorkloadStep {
    type Output = StopWorkloadOutput;

    async fn execute(&self, ctx: &StepContext<DeleteInstanceInput>) -> StepResult<Self::Output> {
        info!(instance_id = %ctx.input.instance_id, "Stopping workload");

        let mut instances = self.instances.write().await;
        if let Some(instance) = instances.get_mut(&ctx.input.instance_id) {
            instance.state = InstanceState::Deleting;
            instance.updated_at = Utc::now();
        }

        // Simulate workload stop
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        Ok(StopWorkloadOutput { stopped: true })
    }

    async fn compensate(&self, ctx: &StepContext<DeleteInstanceInput>) -> StepResult<()> {
        info!(instance_id = %ctx.input.instance_id, "Restarting workload (compensate)");
        
        let mut instances = self.instances.write().await;
        if let Some(instance) = instances.get_mut(&ctx.input.instance_id) {
            instance.state = InstanceState::Running;
            instance.updated_at = Utc::now();
        }
        
        Ok(())
    }

    fn name(&self) -> &str {
        "stop-workload"
    }
}

/// Step 2: Release resources and delete.
pub struct ReleaseResourcesStep {
    pub instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
}

#[async_trait]
impl Step<DeleteInstanceInput> for ReleaseResourcesStep {
    type Output = DeleteInstanceOutput;

    async fn execute(&self, ctx: &StepContext<DeleteInstanceInput>) -> StepResult<Self::Output> {
        info!(instance_id = %ctx.input.instance_id, "Releasing resources");

        let mut instances = self.instances.write().await;
        if let Some(instance) = instances.get_mut(&ctx.input.instance_id) {
            instance.state = InstanceState::Deleted;
            instance.ip_address = None;
            instance.updated_at = Utc::now();
        }

        info!(instance_id = %ctx.input.instance_id, "Instance deleted");

        Ok(DeleteInstanceOutput { deleted: true })
    }

    async fn compensate(&self, _ctx: &StepContext<DeleteInstanceInput>) -> StepResult<()> {
        // Can't really undo a delete in this simple model
        Ok(())
    }

    fn name(&self) -> &str {
        "release-resources"
    }
}

/// Build the delete instance saga.
pub fn build_delete_saga(
    instances: Arc<RwLock<HashMap<Uuid, Instance>>>,
) -> Saga<DeleteInstanceInput, DeleteInstanceOutput> {
    Saga::builder("delete-instance")
        .step(StepDefinition::new(StopWorkloadStep {
            instances: instances.clone(),
        }))
        .step(StepDefinition::new(ReleaseResourcesStep {
            instances,
        }))
        .build()
}
