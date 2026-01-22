# Saga Engine

A **typed saga/workflow execution engine** in Rust with **durable state**, **compensation**, and a minimal **control-plane slice** to demonstrate “real” usage.

## What this repo is (and isn’t)

- **This is**: an embeddable saga engine (`saga-engine`) plus a tiny REST API (`control-plane`) and tooling (`cpctl`, `loadgen`) that together form a complete, reproducible “I ship” story.
- **This isn’t**: Temporal/Cadence, a distributed workflow cluster, or a full cloud control plane.

## Overview

Saga Engine implements the [Saga pattern](https://microservices.io/patterns/data/saga.html): a saga is a sequence of steps where each step has:

- **Action**: forward operation
- **Compensation**: rollback operation when a later step fails

```
┌─────────────────────────────────────────────────────────────┐
│                        SAGA LIFECYCLE                        │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   Created ──► Running ──► Succeeded                         │
│                  │                                           │
│                  ▼                                           │
│              Failed ──► Compensating ──► Compensated        │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

## Project Structure

```
saga-engine/
├── Cargo.toml              # Workspace root
├── src/                    # Core saga engine library
│   ├── lib.rs
│   ├── saga.rs             # Saga definition and state
│   ├── step.rs             # Step trait and execution
│   ├── executor.rs         # Saga runner with recovery
│   ├── store.rs            # SQLite/Postgres persistence
│   └── error.rs            # Error types
├── services/
│   └── control-plane/      # Example control plane API
│       └── src/
│           ├── main.rs     # HTTP server
│           ├── api.rs      # REST endpoints
│           ├── instance.rs # Instance sagas
│           ├── state.rs    # App state
│           └── metrics.rs  # Prometheus metrics
├── tools/
│   ├── cpctl/              # CLI for control plane
│   └── loadgen/            # Load testing tool
├── examples/
│   └── provision_resource.rs
├── tests/
│   └── recovery_test.rs
└── docs/
    ├── rfd-001-saga-design.md
    ├── debugging-runbook.md
    └── performance-analysis-template.md
```

## Key Features

- **Typed Steps**: Define saga steps with compile-time type safety
- **Durability**: saga + step state persisted (SQLite implemented; Postgres is a stub)
- **Compensation**: reverse-order rollback for completed steps
- **Idempotency**: optional idempotency key returns cached output on success
- **Observability**: structured tracing spans for saga + step execution

## Guarantees and limitations (honest on purpose)

- **Durable state**: saga/step state is written to the store before/after each step transition.
- **Compensation is best-effort**: if compensation fails, the saga ends in a failed state and requires operator attention.
- **Single process executor**: no distributed locking or multi-executor coordination.
- **Recovery is partial**: the store can enumerate non-terminal sagas; resuming execution requires a saga definition registry in the embedding (see `docs/rfd-001-saga-design.md`).

## Quick Start

### 1. Run the Example

```bash
cargo run --example provision_resource
```

### 2. Start the Control Plane API

```bash
cargo run -p control-plane
```

The API starts on `http://localhost:3000`.

### 3. Use the CLI

```bash
# Check health
cargo run -p cpctl -- health

# Create an instance
cargo run -p cpctl -- instance create --name my-instance

# List instances
cargo run -p cpctl -- instance list

# Delete an instance (use the ID from list output)
cargo run -p cpctl -- instance delete <id> -y
```

### 4. Run Load Test

```bash
# Run a load test (requires control-plane to be running)
cargo run -p loadgen -- --requests 100 --concurrency 10
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check |
| GET | `/metrics` | Prometheus metrics |
| GET | `/v1/instances` | List all instances |
| POST | `/v1/instances` | Create an instance |
| GET | `/v1/instances/:id` | Get instance details |
| DELETE | `/v1/instances/:id` | Delete an instance |
| GET | `/v1/operations/:id` | Get saga/operation status |

## Using the Library

```rust
use saga_engine::{Saga, SagaExecutor, Step, StepContext, StepDefinition, StepResult, SqliteStore};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

// Define your input type
#[derive(Clone, Serialize, Deserialize)]
struct MyInput {
    name: String,
}

// Define a step
struct MyStep;

#[async_trait]
impl Step<MyInput> for MyStep {
    type Output = String;

    async fn execute(&self, ctx: &StepContext<MyInput>) -> StepResult<Self::Output> {
        Ok(format!("Created: {}", ctx.input.name))
    }

    async fn compensate(&self, ctx: &StepContext<MyInput>) -> StepResult<()> {
        println!("Compensating for: {}", ctx.input.name);
        Ok(())
    }

    fn name(&self) -> &str {
        "my-step"
    }
}

// Build and run a saga
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let store = SqliteStore::in_memory().await?;
    let executor = SagaExecutor::new(store).await?;

    let saga = Saga::<MyInput, String>::builder("my-saga")
        .step(StepDefinition::new(MyStep))
        .build();

    let input = MyInput { name: "test".into() };
    let result = executor.run(&saga, input).await?;
    
    println!("Result: {}", result);
    Ok(())
}
```

## Design Documents

- [RFD-001: Saga Engine Design](docs/rfd-001-saga-design.md) - Architecture and design decisions
- [Debugging Runbook](docs/debugging-runbook.md) - Troubleshooting guide
- [Performance Analysis Template](docs/performance-analysis-template.md) - Template for perf investigations

## Testing

```bash
# Run all tests
cargo test --workspace

# Run with logging
RUST_LOG=debug cargo test --workspace -- --nocapture

# Run specific test
cargo test test_saga_with_compensation
```

## Building

```bash
# Debug build
cargo build --workspace

# Release build
cargo build --workspace --release

# Check lints
cargo clippy --workspace

# Format code
cargo fmt --all
```

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     SagaExecutor                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                 Saga<I, O>                           │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐             │    │
│  │  │ Step 1  │─►│ Step 2  │─►│ Step 3  │             │    │
│  │  │ action  │  │ action  │  │ action  │             │    │
│  │  │ undo    │  │ undo    │  │ undo    │             │    │
│  │  └─────────┘  └─────────┘  └─────────┘             │    │
│  └─────────────────────────────────────────────────────┘    │
│                           │                                  │
│                           ▼                                  │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   SagaStore                          │    │
│  │         (SqliteStore / PostgresStore)               │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

## Performance

This repo includes `loadgen` so you can establish a baseline and then write up an “Oxide-style” performance investigation.

```bash
./target/release/loadgen -r 100 -c 10 --workload create-delete
```

## License

Licensed under either of Apache License, Version 2.0 or MIT license at your option.
