//! Prometheus metrics for observability.

use anyhow::Result;
use metrics::{counter, describe_counter, describe_gauge, gauge};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use once_cell::sync::OnceCell;

static PROMETHEUS_HANDLE: OnceCell<PrometheusHandle> = OnceCell::new();

/// Initialize the metrics system.
pub fn init_metrics() -> Result<()> {
    // Make this safe to call multiple times (e.g. tests + main).
    if PROMETHEUS_HANDLE.get().is_some() {
        return Ok(());
    }

    let handle = match PrometheusBuilder::new().install_recorder() {
        Ok(h) => h,
        Err(e) => {
            // Another part of the process may have installed a recorder already.
            // In that case, keep going; /metrics will just render an empty handle.
            if e.to_string().to_lowercase().contains("already") {
                return Ok(());
            }
            return Err(e.into());
        }
    };

    let _ = PROMETHEUS_HANDLE.set(handle);

    // Describe metrics
    describe_counter!("control_plane_api_calls_total", "Total number of API calls");
    describe_counter!(
        "control_plane_instances_created_total",
        "Total number of instances created"
    );
    describe_counter!(
        "control_plane_instances_deleted_total",
        "Total number of instances deleted"
    );
    describe_gauge!(
        "control_plane_instances_active",
        "Number of currently active instances"
    );

    Ok(())
}

/// Gather metrics for the /metrics endpoint.
pub fn gather_metrics() -> String {
    PROMETHEUS_HANDLE
        .get()
        .map(|h: &PrometheusHandle| h.render())
        .unwrap_or_else(|| "# Metrics not initialized\n".to_string())
}

/// Record an API call.
pub fn record_api_call(endpoint: &str, success: bool) {
    let status = if success { "success" } else { "error" };
    counter!("control_plane_api_calls_total", "endpoint" => endpoint.to_string(), "status" => status).increment(1);
}

/// Record instance creation.
pub fn record_instance_created() {
    counter!("control_plane_instances_created_total").increment(1);
    gauge!("control_plane_instances_active").increment(1.0);
}

/// Record instance deletion.
pub fn record_instance_deleted() {
    counter!("control_plane_instances_deleted_total").increment(1);
    gauge!("control_plane_instances_active").decrement(1.0);
}
