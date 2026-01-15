//! HTTP API handlers.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use serde::{Deserialize, Serialize};
use tracing::{info, error};
use uuid::Uuid;

use crate::instance::{
    build_delete_saga, build_provision_saga, CreateInstanceRequest, DeleteInstanceInput,
    Instance, InstanceState, ProvisionInstanceInput,
};
use crate::metrics;
use crate::state::AppState;

/// Health check response.
#[derive(Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
}

/// Health check endpoint.
pub async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "healthy",
        version: env!("CARGO_PKG_VERSION"),
    })
}

/// Prometheus metrics endpoint.
pub async fn metrics() -> impl IntoResponse {
    metrics::gather_metrics()
}

/// Error response.
#[derive(Serialize)]
pub struct ErrorResponse {
    pub error: String,
    pub code: String,
}

/// Create instance response.
#[derive(Serialize)]
pub struct CreateInstanceResponse {
    pub instance: Instance,
    pub operation_id: Uuid,
}

/// List instances response.
#[derive(Serialize)]
pub struct ListInstancesResponse {
    pub instances: Vec<Instance>,
    pub total: usize,
}

/// Operation status response.
#[derive(Serialize)]
pub struct OperationResponse {
    pub id: Uuid,
    pub state: String,
    pub resource_id: Option<Uuid>,
}

/// List all instances.
pub async fn list_instances(
    State(state): State<AppState>,
) -> Result<Json<ListInstancesResponse>, (StatusCode, Json<ErrorResponse>)> {
    let instances: Vec<Instance> = state
        .instances
        .read()
        .await
        .values()
        .filter(|i| i.state != InstanceState::Deleted)
        .cloned()
        .collect();

    let total = instances.len();

    metrics::record_api_call("list_instances", true);

    Ok(Json(ListInstancesResponse { instances, total }))
}

/// Request body for creating an instance.
#[derive(Debug, Deserialize)]
pub struct CreateInstanceBody {
    pub name: String,
    #[serde(default = "default_vcpus")]
    pub vcpus: u32,
    #[serde(default = "default_memory")]
    pub memory_mb: u32,
    pub idempotency_key: Option<String>,
}

fn default_vcpus() -> u32 {
    2
}

fn default_memory() -> u32 {
    4096
}

/// Create a new instance.
pub async fn create_instance(
    State(state): State<AppState>,
    Json(body): Json<CreateInstanceBody>,
) -> Result<(StatusCode, Json<CreateInstanceResponse>), (StatusCode, Json<ErrorResponse>)> {
    info!(name = %body.name, vcpus = body.vcpus, memory_mb = body.memory_mb, "Creating instance");

    let instance_id = Uuid::new_v4();
    let saga = build_provision_saga(state.instances.clone());
    
    let input = ProvisionInstanceInput {
        request: CreateInstanceRequest {
            name: body.name.clone(),
            vcpus: body.vcpus,
            memory_mb: body.memory_mb,
        },
        instance_id,
    };

    let result = state
        .executor
        .run_with_options(&saga, input, body.idempotency_key)
        .await;

    match result {
        Ok(output) => {
            info!(instance_id = %output.instance.id, "Instance created successfully");
            metrics::record_api_call("create_instance", true);
            metrics::record_instance_created();

            Ok((
                StatusCode::CREATED,
                Json(CreateInstanceResponse {
                    instance: output.instance,
                    operation_id: Uuid::new_v4(), // Would track saga ID in production
                }),
            ))
        }
        Err(e) => {
            error!(error = %e, "Failed to create instance");
            metrics::record_api_call("create_instance", false);

            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: e.to_string(),
                    code: "PROVISION_FAILED".to_string(),
                }),
            ))
        }
    }
}

/// Get a specific instance.
pub async fn get_instance(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<Instance>, (StatusCode, Json<ErrorResponse>)> {
    let instances = state.instances.read().await;

    match instances.get(&id) {
        Some(instance) => {
            metrics::record_api_call("get_instance", true);
            Ok(Json(instance.clone()))
        }
        None => {
            metrics::record_api_call("get_instance", false);
            Err((
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Instance {} not found", id),
                    code: "NOT_FOUND".to_string(),
                }),
            ))
        }
    }
}

/// Delete an instance.
pub async fn delete_instance(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    info!(instance_id = %id, "Deleting instance");

    // Check if instance exists
    {
        let instances = state.instances.read().await;
        if !instances.contains_key(&id) {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Instance {} not found", id),
                    code: "NOT_FOUND".to_string(),
                }),
            ));
        }
    }

    let saga = build_delete_saga(state.instances.clone());
    let input = DeleteInstanceInput { instance_id: id };

    let result = state.executor.run(&saga, input).await;

    match result {
        Ok(_) => {
            info!(instance_id = %id, "Instance deleted successfully");
            metrics::record_api_call("delete_instance", true);
            metrics::record_instance_deleted();
            Ok(StatusCode::NO_CONTENT)
        }
        Err(e) => {
            error!(instance_id = %id, error = %e, "Failed to delete instance");
            metrics::record_api_call("delete_instance", false);
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: e.to_string(),
                    code: "DELETE_FAILED".to_string(),
                }),
            ))
        }
    }
}

/// Get operation status (saga status).
pub async fn get_operation(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<OperationResponse>, (StatusCode, Json<ErrorResponse>)> {
    // Try to get saga status
    match state.executor.get_saga(id).await {
        Ok(Some(saga)) => {
            metrics::record_api_call("get_operation", true);
            Ok(Json(OperationResponse {
                id: saga.id,
                state: saga.state.to_string(),
                resource_id: None, // Would extract from saga input in production
            }))
        }
        Ok(None) => {
            metrics::record_api_call("get_operation", false);
            Err((
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Operation {} not found", id),
                    code: "NOT_FOUND".to_string(),
                }),
            ))
        }
        Err(e) => {
            metrics::record_api_call("get_operation", false);
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: e.to_string(),
                    code: "INTERNAL_ERROR".to_string(),
                }),
            ))
        }
    }
}
