//! HTTP client for load testing.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub struct LoadClient {
    client: reqwest::Client,
    base_url: String,
}

impl LoadClient {
    pub fn new(base_url: &str) -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .unwrap(),
            base_url: base_url.trim_end_matches('/').to_string(),
        }
    }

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

    pub async fn list_instances(&self) -> Result<Vec<Instance>> {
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

        let list: ListInstancesResponse = response.json().await?;
        Ok(list.instances)
    }

    pub async fn create_instance(
        &self,
        name: &str,
        vcpus: u32,
        memory_mb: u32,
    ) -> Result<Instance> {
        let url = format!("{}/v1/instances", self.base_url);
        let request = CreateInstanceRequest {
            name: name.to_string(),
            vcpus,
            memory_mb,
            idempotency_key: None,
        };

        let response = self
            .client
            .post(&url)
            .json(&request)
            .send()
            .await
            .context("Failed to create instance")?;

        if !response.status().is_success() {
            let error: ErrorResponse = response.json().await?;
            anyhow::bail!("API error: {}", error.error);
        }

        let create_response: CreateInstanceResponse = response.json().await?;
        Ok(create_response.instance)
    }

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

#[derive(Debug, Deserialize)]
pub struct HealthResponse {
    #[allow(dead_code)]
    pub status: String,
    pub version: String,
}

#[derive(Debug, Deserialize)]
pub struct ListInstancesResponse {
    pub instances: Vec<Instance>,
    #[allow(dead_code)]
    pub total: usize,
}

#[derive(Debug, Serialize)]
pub struct CreateInstanceRequest {
    pub name: String,
    pub vcpus: u32,
    pub memory_mb: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CreateInstanceResponse {
    pub instance: Instance,
    #[allow(dead_code)]
    pub operation_id: Uuid,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Instance {
    pub id: Uuid,
    #[allow(dead_code)]
    pub name: String,
    #[allow(dead_code)]
    pub state: String,
    #[allow(dead_code)]
    pub vcpus: u32,
    #[allow(dead_code)]
    pub memory_mb: u32,
    #[allow(dead_code)]
    pub ip_address: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
    #[allow(dead_code)]
    pub code: String,
}
