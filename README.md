# Saga Engine

A typed saga/workflow execution engine in Rust with persistence, compensation, and recovery.

## Overview

Saga Engine implements the [Saga pattern](https://microservices.io/patterns/data/saga.html) for managing distributed transactions. Each saga is a sequence of steps where each step has:

- **Action**: The forward operation to perform
- **Compensation**: The rollback operation if a later step fails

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
- **Persistence**: SQLite or Postgres backends for durable state
- **Recovery**: Automatically resume incomplete sagas on restart
- **Idempotency**: Unique saga IDs prevent duplicate execution
- **Compensation**: Automatic rollback on failure with compensation actions
- **Observability**: Built-in tracing spans for each step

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
# Build the CLI
cargo build -p cpctl

# Check health
./target/debug/cpctl health

# Create an instance
./target/debug/cpctl instance create --name my-instance

# List instances
./target/debug/cpctl instance list

# Delete an instance (use the ID from list output)
./target/debug/cpctl instance delete <id> -y
```

### 4. Run Load Test

```bash
# Build the load generator
cargo build -p loadgen

# Run a load test (requires control-plane to be running)
./target/debug/loadgen --requests 100 --concurrency 10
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

Expected baseline metrics (on reference hardware):

| Operation | p50 | p99 |
|-----------|-----|-----|
| Instance create | < 100ms | < 500ms |
| Instance delete | < 50ms | < 200ms |
| List instances | < 20ms | < 100ms |

Run the load generator to establish your own baseline:

```bash
./target/release/loadgen -r 100 -c 10 --workload create-delete
```

## License

Licensed under either of Apache License, Version 2.0 or MIT license at your option.
