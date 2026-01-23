//! API client for the control plane.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// API client for the control plane.
pub struct ApiClient {
    client: reqwest::Client,
    base_url: String,
}

impl ApiClient {
    /// Create a new API client.
    pub fn new(base_url: &str) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: base_url.trim_end_matches('/').to_string(),
        }
    }

    /// Check API health.
    pub async fn health(&self) -> Result<HealthResponse> {
        let url = format!("{}/health", self.base_url);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .context("Failed to connect to API")?;

        if !response.status().is_success() {
            anyhow::bail!("Health check failed: {}", response.status());
        }

        response.json().await.context("Failed to parse response")
    }

    /// List all instances.
    pub async fn list_instances(&self) -> Result<ListInstancesResponse> {
        let url = format!("{}/v1/instances", self.base_url);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .context("Failed to list instances")?;

        if !response.status().is_success() {
            let error: ErrorResponse = response.json().await?;
            anyhow::bail!("API error: {}", error.error);
        }

        response.json().await.context("Failed to parse response")
    }

    /// Create a new instance.
    pub async fn create_instance(
        &self,
        request: &CreateInstanceRequest,
    ) -> Result<CreateInstanceResponse> {
        let url = format!("{}/v1/instances", self.base_url);
        let response = self
            .client
            .post(&url)
            .json(request)
            .send()
            .await
            .context("Failed to create instance")?;

        if !response.status().is_success() {
            let error: ErrorResponse = response.json().await?;
            anyhow::bail!("API error: {}", error.error);
        }

        response.json().await.context("Failed to parse response")
    }

    /// Get an instance by ID.
    pub async fn get_instance(&self, id: Uuid) -> Result<Instance> {
        let url = format!("{}/v1/instances/{}", self.base_url, id);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .context("Failed to get instance")?;

        if !response.status().is_success() {
            let error: ErrorResponse = response.json().await?;
            anyhow::bail!("API error: {}", error.error);
        }

        response.json().await.context("Failed to parse response")
    }

    /// Delete an instance.
    pub async fn delete_instance(&self, id: Uuid) -> Result<()> {
        let url = format!("{}/v1/instances/{}", self.base_url, id);
        let response = self
            .client
            .delete(&url)
            .send()
            .await
            .context("Failed to delete instance")?;

        if !response.status().is_success() {
            let error: ErrorResponse = response.json().await?;
            anyhow::bail!("API error: {}", error.error);
        }

        Ok(())
    }
}

// Response types

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ListInstancesResponse {
    pub instances: Vec<Instance>,
    pub total: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateInstanceRequest {
    pub name: String,
    pub vcpus: u32,
    pub memory_mb: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateInstanceResponse {
    pub instance: Instance,
    pub operation_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instance {
    pub id: Uuid,
    pub name: String,
    pub state: String,
    pub vcpus: u32,
    pub memory_mb: u32,
    pub ip_address: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
    pub code: String,
}
