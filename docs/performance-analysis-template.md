# Performance Analysis Report: [Title]

**Date:** YYYY-MM-DD  
**Author:** [Name]  
**Version:** 1.0
**Code:** commit `[git sha]` / tag `[vX.Y.Z]`

## Executive Summary

Brief 2-3 sentence overview of the finding and outcome.

## Problem Statement

### Observed Behavior
- What was measured
- What the metric values were
- How this differs from expected/acceptable values

### Impact
- User-facing impact (latency, throughput, availability)
- Resource utilization impact (CPU, memory, I/O)
- Scale at which problem manifests

## System Context

### Component Under Investigation
- Service/component name
- Version/commit
- Configuration relevant to this analysis

### Dependencies
- Upstream services
- Downstream services
- Databases, queues, etc.

### Traffic Pattern
- Request rate
- Request distribution
- Time of day / load characteristics

## Measurement Method

### Tools Used
- Profiling tools (flamegraph, perf, etc.)
- Metrics systems (Prometheus, etc.)
- Load generation tools

### Test Environment
- Hardware specifications
- Network topology
- Data volume
- OS / kernel
- Rust toolchain (`rustc -Vv`)

### Test Procedure
1. Step-by-step reproduction
2. Duration of test
3. Number of samples
4. Exact commands used (copy/paste-able)

## Baseline

### Before Optimization
| Metric | p50 | p90 | p99 | Max |
|--------|-----|-----|-----|-----|
| Latency (ms) | | | | |
| Throughput (req/s) | | | | |
| CPU utilization (%) | | | | |
| Memory usage (MB) | | | | |

### Profile/Flamegraph
[Insert or link to flamegraph image]

## Bottleneck Identification

### Root Cause Analysis
1. **Hypothesis 1:** Description
   - Evidence for/against
   - Eliminated because...

2. **Hypothesis 2:** Description
   - Evidence for/against
   - Confirmed because...

### Confirmed Bottleneck
- Component: 
- Function/code path:
- Resource constraint:

## Fix

### Approach
Description of the fix approach and why it was chosen.

### Code Changes
```rust
// Before
fn problematic_function() {
    // inefficient code
}

// After
fn optimized_function() {
    // improved code
}
```

### Trade-offs
- What we gained
- What we gave up (if anything)
- Why the trade-off is acceptable

## Results

### After Optimization
| Metric | p50 | p90 | p99 | Max | Improvement |
|--------|-----|-----|-----|-----|-------------|
| Latency (ms) | | | | | X% |
| Throughput (req/s) | | | | | X% |
| CPU utilization (%) | | | | | X% |
| Memory usage (MB) | | | | | X% |

### Comparison Flamegraph
[Insert or link to "after" flamegraph]

### Statistical Significance
- Sample size
- Confidence interval
- Repeated measurements
- Warmup behavior (JIT isn’t relevant for Rust, but caches/allocators are)
- Variance sources (background load, CPU frequency scaling, GC in dependencies, etc.)

## Correctness & Safety

### Verification
- How we verified the optimization doesn't change behavior
- Tests added/run
- Edge cases considered

### Rollback Plan
- How to revert if issues arise
- Monitoring to watch

## Follow-ups

### Future Improvements
- Additional optimizations identified but not implemented
- Why deferred

### Monitoring
- Metrics to continue tracking
- Alerts configured

## Appendix

### Raw Data
[Link to raw measurement data] (e.g. `loadgen` stdout, Prometheus query exports)

### Full Profiles
[Link to complete profile data]

### Related Documents
- Link to relevant RFDs
- Link to related issues/tickets
