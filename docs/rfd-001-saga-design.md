# RFD-001: Saga Engine Design

## Summary

This document describes the design of a typed saga/workflow execution engine in Rust.
The engine provides durable, compensatable distributed transactions with persistence,
recovery, and observability.

## Motivation

Distributed systems often need to coordinate multiple operations that span services,
databases, or external systems. The Saga pattern provides a way to manage these
long-running transactions without requiring distributed locks or two-phase commit.

Key challenges this engine addresses:
- **Durability**: Steps must survive process crashes and restarts
- **Compensation**: Failed sagas must be able to roll back completed steps
- **Idempotency**: Duplicate requests must not cause duplicate side effects
- **Observability**: Each step must be traceable for debugging

## Goals

- G1: Provide a type-safe API for defining saga steps
- G2: Support SQLite and Postgres persistence backends
- G3: Automatically compensate failed sagas
- G4: Support idempotency keys for deduplication
- G5: Enable recovery of incomplete sagas after process restart
- G6: Integrate with tracing for observability

## Non-Goals

- NG1: Distributed saga coordination across multiple executor instances
- NG2: Step timeout handling (future enhancement)
- NG3: Parallel step execution (all steps are sequential)
- NG4: Saga versioning / migration (future enhancement)

## Glossary

| Term | Meaning |
|------|---------|
| Saga | A sequence of steps with compensations |
| Step | A single unit of work with an action and compensation |
| Compensation | The rollback action for a step |
| Idempotency Key | A unique identifier to prevent duplicate saga execution |

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                     SagaExecutor                         │
│  ┌─────────────────────────────────────────────────┐    │
│  │                 Saga<I, O>                       │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐         │    │
│  │  │ Step 1  │─►│ Step 2  │─►│ Step 3  │         │    │
│  │  │ action  │  │ action  │  │ action  │         │    │
│  │  │ undo    │  │ undo    │  │ undo    │         │    │
│  │  └─────────┘  └─────────┘  └─────────┘         │    │
│  └─────────────────────────────────────────────────┘    │
│                           │                              │
│                           ▼                              │
│  ┌─────────────────────────────────────────────────┐    │
│  │                   SagaStore                      │    │
│  │         (SqliteStore / PostgresStore)           │    │
│  └─────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────┘
```

## API Design

### Step Trait

```rust
#[async_trait]
pub trait Step<I>: Send + Sync {
    type Output: Serialize + Deserialize;

    async fn execute(&self, ctx: &StepContext<I>) -> StepResult<Self::Output>;
    async fn compensate(&self, ctx: &StepContext<I>) -> StepResult<()>;
    
    fn name(&self) -> &str;
    fn is_retryable(&self) -> bool { false }
    fn max_retries(&self) -> u32 { 3 }
}
```

### Saga Builder

```rust
let saga = Saga::builder("provision-instance")
    .step(StepDefinition::new(ReserveIpStep))
    .step(StepDefinition::new(CreateRecordStep))
    .step(StepDefinition::new(ActivateStep))
    .build();
```

### Executor Usage

```rust
let store = SqliteStore::new("saga.db").await?;
let executor = SagaExecutor::new(store).await?;

let result = executor
    .run_with_options(&saga, input, Some("request-123".into()))
    .await?;
```

## Data Model

### sagas table

| Column | Type | Description |
|--------|------|-------------|
| id | UUID | Primary key |
| name | TEXT | Saga type name |
| state | TEXT | Current state (created/running/succeeded/failed/compensating/compensated) |
| idempotency_key | TEXT | Optional unique key for deduplication |
| input | JSON | Serialized input |
| output | JSON | Serialized output (if succeeded) |
| error | TEXT | Error message (if failed) |
| current_step | INT | Index of current/last step |
| total_steps | INT | Total number of steps |
| created_at | TIMESTAMP | Creation time |
| updated_at | TIMESTAMP | Last update time |

### saga_steps table

| Column | Type | Description |
|--------|------|-------------|
| saga_id | UUID | Foreign key to sagas |
| step_index | INT | Position in saga |
| step_name | TEXT | Step identifier |
| state | TEXT | Step state |
| output | JSON | Step output |
| error | TEXT | Error message |
| attempt | INT | Retry attempt count |
| started_at | TIMESTAMP | When step started |
| completed_at | TIMESTAMP | When step completed |

## Workflow / State Machines

### Saga State Machine

```
Created ──► Running ──► Succeeded
               │
               ▼
           Failed ──► Compensating ──► Compensated
                            │
                            ▼
                     CompensationFailed
```

### Step State Machine

```
Pending ──► Running ──► Completed
               │
               ▼
            Failed

Completed ──► Compensating ──► Compensated
                   │
                   ▼
          CompensationFailed
```

## Failure Modes

### Step Failure
When a step fails:
1. Mark step as Failed
2. Mark saga as Failed
3. Begin compensation from previous completed step
4. Compensate in reverse order
5. Mark saga as Compensated

### Compensation Failure
If compensation fails:
1. Mark step as CompensationFailed
2. Mark saga as Failed with compensation error
3. Log for manual intervention
4. Future: Add to dead-letter queue

### Process Crash
On restart:
1. Query for sagas in non-terminal states
2. For Running sagas: determine current step, resume execution
3. For Compensating sagas: continue compensation

### Idempotency Handling
When a request with an existing idempotency key arrives:
1. If saga Succeeded: return cached output
2. If saga in terminal failed state: return error
3. If saga in progress: optionally wait or return "in progress" status

## Observability

### Tracing Spans
- `saga.run` - Overall saga execution
- `saga.step.execute` - Individual step execution
- `saga.step.compensate` - Step compensation

### Metrics (Future)
- `saga_executions_total` - Counter by name and outcome
- `saga_step_duration_seconds` - Histogram by step name
- `saga_steps_in_progress` - Gauge

## Security

- Input/output serialization uses serde_json
- SQL queries use parameterized statements (sqlx)
- No authentication/authorization at this layer (handled by caller)

## Alternatives Considered

### Why not use existing workflow engines?
- **Temporal**: Excellent but heavyweight, requires server deployment
- **Cadence**: Similar to Temporal, complex setup
- **Serf/Raft**: Too low-level for this use case

This library aims to be embeddable with minimal dependencies.

### Why not async compensation?
Sequential compensation is simpler to reason about and debug.
Parallel compensation could be added as a future enhancement.

## Open Questions

1. Should we support step timeouts?
2. Should we support conditional step execution (skip if condition)?
3. How to handle saga definition versioning?

## Milestones

### Week 1-2: Core Engine
- [x] Step trait and StepDefinition
- [x] Saga and SagaBuilder
- [x] SqliteStore implementation
- [x] SagaExecutor with basic execution

### Week 3: Recovery & Testing
- [ ] Process recovery implementation
- [ ] Comprehensive test suite
- [ ] Example: provision_resource saga

### Week 4: Documentation & Polish
- [ ] API documentation
- [ ] Integration tests
- [ ] Performance baseline
