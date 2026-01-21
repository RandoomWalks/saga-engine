//! Latency statistics collection using HDR Histogram.

use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

/// Thread-safe latency statistics collector.
pub struct LatencyStats {
    histogram: Mutex<Histogram<u64>>,
    pub success_count: AtomicU64,
    pub error_count: AtomicU64,
    total_duration: Mutex<Duration>,
}

impl LatencyStats {
    pub fn new() -> Self {
        Self {
            // Track latencies from 1μs to 60s with 3 significant figures
            histogram: Mutex::new(Histogram::new_with_bounds(1, 60_000_000, 3).unwrap()),
            success_count: AtomicU64::new(0),
            error_count: AtomicU64::new(0),
            total_duration: Mutex::new(Duration::ZERO),
        }
    }

    pub fn record_success(&self, latency: Duration) {
        self.success_count.fetch_add(1, Ordering::SeqCst);
        let micros = latency.as_micros() as u64;
        self.histogram.lock().unwrap().record(micros.max(1)).ok();
    }

    pub fn record_error(&self) {
        self.error_count.fetch_add(1, Ordering::SeqCst);
    }

    pub fn set_total_duration(&self, duration: Duration) {
        *self.total_duration.lock().unwrap() = duration;
    }

    pub fn snapshot(&self) -> LatencyStatsSnapshot {
        let histogram = self.histogram.lock().unwrap();
        let success_count = self.success_count.load(Ordering::SeqCst);
        let error_count = self.error_count.load(Ordering::SeqCst);
        let total_duration = *self.total_duration.lock().unwrap();

        LatencyStatsSnapshot {
            success_count,
            error_count,
            min_latency_ms: histogram.min() as f64 / 1000.0,
            p50_latency_ms: histogram.value_at_quantile(0.50) as f64 / 1000.0,
            p90_latency_ms: histogram.value_at_quantile(0.90) as f64 / 1000.0,
            p99_latency_ms: histogram.value_at_quantile(0.99) as f64 / 1000.0,
            max_latency_ms: histogram.max() as f64 / 1000.0,
            total_duration_secs: total_duration.as_secs_f64(),
        }
    }
}

/// Snapshot of latency statistics (returned by snapshot()).
#[derive(Debug, Clone)]
pub struct LatencyStatsSnapshot {
    pub success_count: u64,
    pub error_count: u64,
    pub min_latency_ms: f64,
    pub p50_latency_ms: f64,
    pub p90_latency_ms: f64,
    pub p99_latency_ms: f64,
    pub max_latency_ms: f64,
    pub total_duration_secs: f64,
}
