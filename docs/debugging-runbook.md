# Control Plane Debugging Runbook

This runbook provides guidance for debugging common issues in the control plane.

## Quick Reference

### Key Endpoints

| Endpoint | Purpose |
|----------|---------|
| `GET /health` | Health check |
| `GET /metrics` | Prometheus metrics |
| `GET /v1/instances` | List instances |
| `GET /v1/operations/{id}` | Saga status |

### Key Metrics

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| `control_plane_api_calls_total` | Total API calls by endpoint | N/A (counter) |
| `control_plane_instances_active` | Active instance count | > 1000 |

### Log Levels

```bash
# Enable debug logging
RUST_LOG=control_plane=debug,saga_engine=debug cargo run

# Enable trace logging (very verbose)
RUST_LOG=control_plane=trace,saga_engine=trace,tower_http=debug cargo run
```

---

## Issue: Instance Creation Fails

### Symptoms
- `POST /v1/instances` returns 500
- Error: "Saga was compensated after step failure"

### Investigation Steps

1. **Check recent logs:**
   ```bash
   # If running via cargo, logs go to stdout/stderr
   # Example: filter recent output for failures
   grep -i "step failed" -n /path/to/your/logs | tail -20
   ```

2. **Find the saga ID:**
   Look for `saga_id=<uuid>` in the error log.

3. **Query saga status:**
   ```bash
   curl http://localhost:3000/v1/operations/<saga_id> | jq
   ```

4. **Check which step failed:**
   ```sql
   -- SQLite (default): open the DB then query
   -- sqlite3 control-plane.db
   SELECT * FROM saga_steps
   WHERE saga_id = '<saga_id>'
   ORDER BY step_index;
   ```

### Common Causes

| Cause | Fix |
|-------|-----|
| Resource exhaustion | Check memory/CPU, restart service |
| Database connection | Check DB connectivity, increase pool size |
| External service timeout | Check upstream service health |

### Resolution

Once root cause is identified:
1. Fix underlying issue
2. Instance may be in inconsistent state - check and clean up
3. Retry the operation

---

## Issue: High Latency on Instance Operations

### Symptoms
- API response times > 1s
- `p99` latency increasing

### Investigation Steps

1. **Check current metrics:**
   ```bash
   curl -s http://localhost:3000/metrics | grep latency
   ```

2. **Generate flamegraph:**
   ```bash
   # Requires perf and inferno
   cargo build --release
   perf record -g ./target/release/control-plane &
   # Generate load
   ./target/release/loadgen -r 100 -c 10
   # Stop perf and generate flamegraph
   perf script | inferno-collapse-perf | inferno-flamegraph > flamegraph.svg
   ```

3. **Check database queries:**
   ```sql
   -- If using Postgres
   SELECT query, calls, mean_time, total_time 
   FROM pg_stat_statements 
   ORDER BY mean_time DESC 
   LIMIT 10;
   ```

### Common Causes

| Cause | Fix |
|-------|-----|
| Database query N+1 | Add indexes, batch queries |
| Lock contention | Reduce lock scope, use async |
| Serialization overhead | Use more efficient formats |

---

## Issue: Saga Stuck in "Running" State

### Symptoms
- Saga shows state "running" for extended period
- No step progress

### Investigation Steps

1. **Find stuck sagas:**
   ```sql
   -- SQLite (default):
   -- Note: timestamps are stored as RFC3339 text; sort/inspect accordingly.
   SELECT id, name, state, current_step, updated_at 
   FROM sagas 
   WHERE state = 'running' 
   ORDER BY updated_at ASC;
   ```

2. **Check step states:**
   ```sql
   SELECT * FROM saga_steps 
   WHERE saga_id = '<stuck_saga_id>' 
   ORDER BY step_index;
   ```

3. **Check for process crash:**
   - Review service logs around the `updated_at` time
   - Look for OOM kills, panics, or restarts

### Resolution

1. **If step is retryable:**
   - Restart the service - recovery will resume the saga

2. **If step is stuck permanently:**
   ```sql
   -- Manual compensation (use with caution!)
   UPDATE sagas 
   SET state = 'failed', error = 'Manual intervention'
   WHERE id = '<stuck_saga_id>';
   ```

3. **Clean up resources:**
   - Manually release any resources allocated by completed steps

---

## Issue: Memory Usage Growing

### Symptoms
- RSS increasing over time
- Eventually OOM

### Investigation Steps

1. **Check current memory:**
   ```bash
   ps aux | grep control-plane
   ```

2. **Enable memory profiling:**
   ```bash
   # Using heaptrack
   heaptrack ./target/release/control-plane
   
   # Generate load
   ./target/release/loadgen -r 1000 -c 10
   
   # Analyze
   heaptrack_gui heaptrack.control-plane.*.gz
   ```

3. **Check for leaks:**
   ```bash
   # Using valgrind (slow)
   valgrind --leak-check=full ./target/release/control-plane
   ```

### Common Causes

| Cause | Fix |
|-------|-----|
| Unbounded caches | Add cache eviction |
| Connection pool growth | Set max connections |
| Large response bodies | Stream responses |

---

## Performance Baseline

### Expected Metrics (Nominal Load)

| Metric | Expected Value |
|--------|----------------|
| Instance create latency (p50) | < 100ms |
| Instance create latency (p99) | < 500ms |
| List instances latency (p50) | < 20ms |
| Throughput (create ops) | > 50 req/s |

### Load Test Command

```bash
# Run the standard load test
./target/release/loadgen \
  --endpoint http://localhost:3000 \
  --requests 100 \
  --concurrency 10 \
  --workload create-delete
```

---

## Escalation

If unable to resolve after 30 minutes:

1. Gather:
   - Recent logs (last 1 hour)
   - Metrics dashboard screenshot
   - Database state dump for affected sagas

2. Contact:
   - On-call engineer
   - Post in #control-plane-ops channel

---

## References

- [RFD-001: Saga Engine Design](./rfd-001-saga-design.md)
- [Performance Analysis Template](./performance-analysis-template.md)
