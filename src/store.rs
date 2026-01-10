//! Persistence layer for saga state.

use async_trait::async_trait;
use chrono::Utc;
use sqlx::{Pool, Sqlite, sqlite::SqlitePoolOptions};
use uuid::Uuid;

use crate::error::{SagaError, SagaResult};
use crate::saga::{SagaId, SagaRecord, SagaState};
use crate::step::{StepRecord, StepState};

/// Trait for saga persistence backends.
#[async_trait]
pub trait SagaStore: Send + Sync {
    /// Initialize the store (create tables if needed).
    async fn init(&self) -> SagaResult<()>;

    /// Create a new saga record.
    async fn create_saga(&self, record: &SagaRecord) -> SagaResult<()>;

    /// Get a saga by ID.
    async fn get_saga(&self, id: SagaId) -> SagaResult<Option<SagaRecord>>;

    /// Get a saga by idempotency key.
    async fn get_saga_by_idempotency_key(&self, key: &str) -> SagaResult<Option<SagaRecord>>;

    /// Update saga state.
    async fn update_saga_state(
        &self,
        id: SagaId,
        state: SagaState,
        error: Option<&str>,
    ) -> SagaResult<()>;

    /// Update saga current step.
    async fn update_saga_step(&self, id: SagaId, step: i32) -> SagaResult<()>;

    /// Set saga output.
    async fn set_saga_output(&self, id: SagaId, output: &serde_json::Value) -> SagaResult<()>;

    /// Create a step record.
    async fn create_step(&self, record: &StepRecord) -> SagaResult<()>;

    /// Get all steps for a saga.
    async fn get_steps(&self, saga_id: SagaId) -> SagaResult<Vec<StepRecord>>;

    /// Update step state.
    async fn update_step_state(
        &self,
        saga_id: SagaId,
        step_index: i32,
        state: StepState,
        output: Option<&serde_json::Value>,
        error: Option<&str>,
    ) -> SagaResult<()>;

    /// Increment step attempt counter.
    async fn increment_step_attempt(&self, saga_id: SagaId, step_index: i32) -> SagaResult<()>;

    /// Get all sagas that need recovery (non-terminal states).
    async fn get_recoverable_sagas(&self) -> SagaResult<Vec<SagaRecord>>;
}

/// SQLite-based saga store.
#[derive(Clone)]
pub struct SqliteStore {
    pool: Pool<Sqlite>,
}

impl SqliteStore {
    /// Create a new SQLite store with the given database URL.
    pub async fn new(database_url: &str) -> SagaResult<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    /// Create an in-memory SQLite store (useful for testing).
    pub async fn in_memory() -> SagaResult<Self> {
        Self::new("sqlite::memory:").await
    }
}

#[async_trait]
impl SagaStore for SqliteStore {
    async fn init(&self) -> SagaResult<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS sagas (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                state TEXT NOT NULL,
                idempotency_key TEXT UNIQUE,
                input TEXT NOT NULL,
                output TEXT,
                error TEXT,
                current_step INTEGER NOT NULL DEFAULT 0,
                total_steps INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS saga_steps (
                saga_id TEXT NOT NULL,
                step_index INTEGER NOT NULL,
                step_name TEXT NOT NULL,
                state TEXT NOT NULL,
                output TEXT,
                error TEXT,
                attempt INTEGER NOT NULL DEFAULT 0,
                started_at TEXT,
                completed_at TEXT,
                PRIMARY KEY (saga_id, step_index),
                FOREIGN KEY (saga_id) REFERENCES sagas(id)
            )
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            r#"
            CREATE INDEX IF NOT EXISTS idx_sagas_idempotency_key 
            ON sagas(idempotency_key) WHERE idempotency_key IS NOT NULL
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            r#"
            CREATE INDEX IF NOT EXISTS idx_sagas_state 
            ON sagas(state)
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn create_saga(&self, record: &SagaRecord) -> SagaResult<()> {
        sqlx::query(
            r#"
            INSERT INTO sagas (id, name, state, idempotency_key, input, output, error, 
                              current_step, total_steps, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(record.id.to_string())
        .bind(&record.name)
        .bind(record.state.to_string())
        .bind(&record.idempotency_key)
        .bind(record.input.to_string())
        .bind(record.output.as_ref().map(|o| o.to_string()))
        .bind(&record.error)
        .bind(record.current_step)
        .bind(record.total_steps)
        .bind(record.created_at.to_rfc3339())
        .bind(record.updated_at.to_rfc3339())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_saga(&self, id: SagaId) -> SagaResult<Option<SagaRecord>> {
        let row: Option<SagaRow> = sqlx::query_as(
            r#"
            SELECT id, name, state, idempotency_key, input, output, error,
                   current_step, total_steps, created_at, updated_at
            FROM sagas WHERE id = ?
            "#,
        )
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await?;

        row.map(|r| r.into_record()).transpose()
    }

    async fn get_saga_by_idempotency_key(&self, key: &str) -> SagaResult<Option<SagaRecord>> {
        let row: Option<SagaRow> = sqlx::query_as(
            r#"
            SELECT id, name, state, idempotency_key, input, output, error,
                   current_step, total_steps, created_at, updated_at
            FROM sagas WHERE idempotency_key = ?
            "#,
        )
        .bind(key)
        .fetch_optional(&self.pool)
        .await?;

        row.map(|r| r.into_record()).transpose()
    }

    async fn update_saga_state(
        &self,
        id: SagaId,
        state: SagaState,
        error: Option<&str>,
    ) -> SagaResult<()> {
        sqlx::query(
            r#"
            UPDATE sagas SET state = ?, error = ?, updated_at = ? WHERE id = ?
            "#,
        )
        .bind(state.to_string())
        .bind(error)
        .bind(Utc::now().to_rfc3339())
        .bind(id.to_string())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn update_saga_step(&self, id: SagaId, step: i32) -> SagaResult<()> {
        sqlx::query(
            r#"
            UPDATE sagas SET current_step = ?, updated_at = ? WHERE id = ?
            "#,
        )
        .bind(step)
        .bind(Utc::now().to_rfc3339())
        .bind(id.to_string())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn set_saga_output(&self, id: SagaId, output: &serde_json::Value) -> SagaResult<()> {
        sqlx::query(
            r#"
            UPDATE sagas SET output = ?, updated_at = ? WHERE id = ?
            "#,
        )
        .bind(output.to_string())
        .bind(Utc::now().to_rfc3339())
        .bind(id.to_string())
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn create_step(&self, record: &StepRecord) -> SagaResult<()> {
        sqlx::query(
            r#"
            INSERT INTO saga_steps (saga_id, step_index, step_name, state, output, error, 
                                   attempt, started_at, completed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(record.saga_id.to_string())
        .bind(record.step_index)
        .bind(&record.step_name)
        .bind(record.state.to_string())
        .bind(record.output.as_ref().map(|o| o.to_string()))
        .bind(&record.error)
        .bind(record.attempt)
        .bind(record.started_at.map(|t| t.to_rfc3339()))
        .bind(record.completed_at.map(|t| t.to_rfc3339()))
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_steps(&self, saga_id: SagaId) -> SagaResult<Vec<StepRecord>> {
        let rows: Vec<StepRow> = sqlx::query_as(
            r#"
            SELECT saga_id, step_index, step_name, state, output, error, 
                   attempt, started_at, completed_at
            FROM saga_steps WHERE saga_id = ? ORDER BY step_index
            "#,
        )
        .bind(saga_id.to_string())
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(|r| r.into_record()).collect()
    }

    async fn update_step_state(
        &self,
        saga_id: SagaId,
        step_index: i32,
        state: StepState,
        output: Option<&serde_json::Value>,
        error: Option<&str>,
    ) -> SagaResult<()> {
        let completed_at = if state == StepState::Completed || state == StepState::Failed {
            Some(Utc::now().to_rfc3339())
        } else {
            None
        };

        sqlx::query(
            r#"
            UPDATE saga_steps 
            SET state = ?, output = ?, error = ?, completed_at = ?
            WHERE saga_id = ? AND step_index = ?
            "#,
        )
        .bind(state.to_string())
        .bind(output.map(|o| o.to_string()))
        .bind(error)
        .bind(completed_at)
        .bind(saga_id.to_string())
        .bind(step_index)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn increment_step_attempt(&self, saga_id: SagaId, step_index: i32) -> SagaResult<()> {
        sqlx::query(
            r#"
            UPDATE saga_steps 
            SET attempt = attempt + 1, started_at = ?
            WHERE saga_id = ? AND step_index = ?
            "#,
        )
        .bind(Utc::now().to_rfc3339())
        .bind(saga_id.to_string())
        .bind(step_index)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_recoverable_sagas(&self) -> SagaResult<Vec<SagaRecord>> {
        let rows: Vec<SagaRow> = sqlx::query_as(
            r#"
            SELECT id, name, state, idempotency_key, input, output, error,
                   current_step, total_steps, created_at, updated_at
            FROM sagas 
            WHERE state IN ('created', 'running', 'failed', 'compensating')
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(|r| r.into_record()).collect()
    }
}

// Internal row types for SQLite mapping
#[derive(sqlx::FromRow)]
struct SagaRow {
    id: String,
    name: String,
    state: String,
    idempotency_key: Option<String>,
    input: String,
    output: Option<String>,
    error: Option<String>,
    current_step: i32,
    total_steps: i32,
    created_at: String,
    updated_at: String,
}

impl SagaRow {
    fn into_record(self) -> SagaResult<SagaRecord> {
        Ok(SagaRecord {
            id: Uuid::parse_str(&self.id).map_err(|e| SagaError::Internal(e.to_string()))?,
            name: self.name,
            state: parse_saga_state(&self.state)?,
            idempotency_key: self.idempotency_key,
            input: serde_json::from_str(&self.input)?,
            output: self.output.map(|o| serde_json::from_str(&o)).transpose()?,
            error: self.error,
            current_step: self.current_step,
            total_steps: self.total_steps,
            created_at: chrono::DateTime::parse_from_rfc3339(&self.created_at)
                .map_err(|e| SagaError::Internal(e.to_string()))?
                .with_timezone(&Utc),
            updated_at: chrono::DateTime::parse_from_rfc3339(&self.updated_at)
                .map_err(|e| SagaError::Internal(e.to_string()))?
                .with_timezone(&Utc),
        })
    }
}

#[derive(sqlx::FromRow)]
struct StepRow {
    saga_id: String,
    step_index: i32,
    step_name: String,
    state: String,
    output: Option<String>,
    error: Option<String>,
    attempt: i32,
    started_at: Option<String>,
    completed_at: Option<String>,
}

impl StepRow {
    fn into_record(self) -> SagaResult<StepRecord> {
        Ok(StepRecord {
            saga_id: Uuid::parse_str(&self.saga_id)
                .map_err(|e| SagaError::Internal(e.to_string()))?,
            step_index: self.step_index,
            step_name: self.step_name,
            state: parse_step_state(&self.state)?,
            output: self.output.map(|o| serde_json::from_str(&o)).transpose()?,
            error: self.error,
            attempt: self.attempt,
            started_at: self
                .started_at
                .map(|t| chrono::DateTime::parse_from_rfc3339(&t))
                .transpose()
                .map_err(|e| SagaError::Internal(e.to_string()))?
                .map(|t| t.with_timezone(&Utc)),
            completed_at: self
                .completed_at
                .map(|t| chrono::DateTime::parse_from_rfc3339(&t))
                .transpose()
                .map_err(|e| SagaError::Internal(e.to_string()))?
                .map(|t| t.with_timezone(&Utc)),
        })
    }
}

fn parse_saga_state(s: &str) -> SagaResult<SagaState> {
    match s {
        "created" => Ok(SagaState::Created),
        "running" => Ok(SagaState::Running),
        "succeeded" => Ok(SagaState::Succeeded),
        "failed" => Ok(SagaState::Failed),
        "compensating" => Ok(SagaState::Compensating),
        "compensated" => Ok(SagaState::Compensated),
        _ => Err(SagaError::Internal(format!("Unknown saga state: {}", s))),
    }
}

fn parse_step_state(s: &str) -> SagaResult<StepState> {
    match s {
        "pending" => Ok(StepState::Pending),
        "running" => Ok(StepState::Running),
        "completed" => Ok(StepState::Completed),
        "failed" => Ok(StepState::Failed),
        "compensating" => Ok(StepState::Compensating),
        "compensated" => Ok(StepState::Compensated),
        "compensation_failed" => Ok(StepState::CompensationFailed),
        _ => Err(SagaError::Internal(format!("Unknown step state: {}", s))),
    }
}

#[cfg(feature = "postgres")]
pub struct PostgresStore {
    // TODO: Implement Postgres backend
    _pool: Pool<sqlx::Postgres>,
}
