//! loadgen - Load Generator for Control Plane Performance Testing
//!
//! Generates load against the control plane API and collects latency metrics.

mod client;
mod stats;

use anyhow::Result;
use clap::Parser;
use colored::Colorize;
use futures::future::join_all;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

use crate::client::LoadClient;
use crate::stats::{LatencyStats, LatencyStatsSnapshot};

#[derive(Parser)]
#[command(name = "loadgen")]
#[command(about = "Load generator for control plane performance testing", long_about = None)]
#[command(version)]
struct Cli {
    /// Control plane API endpoint
    #[arg(
        short,
        long,
        env = "CONTROL_PLANE_URL",
        default_value = "http://localhost:3000"
    )]
    endpoint: String,

    /// Number of requests to send
    #[arg(short, long, default_value = "100")]
    requests: u64,

    /// Maximum concurrent requests
    #[arg(short, long, default_value = "10")]
    concurrency: usize,

    /// Workload type
    #[arg(short, long, default_value = "create-delete")]
    workload: Workload,

    /// Output detailed per-request timing
    #[arg(long)]
    verbose: bool,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum Workload {
    /// Create instances (no cleanup)
    CreateOnly,
    /// Create and delete instances
    CreateDelete,
    /// List instances only
    ListOnly,
    /// Mixed workload (80% list, 15% create, 5% delete)
    Mixed,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    println!("{}", "═".repeat(60).blue());
    println!("{}", "  Control Plane Load Generator".bold());
    println!("{}", "═".repeat(60).blue());
    println!();
    println!("  Endpoint:    {}", cli.endpoint);
    println!("  Requests:    {}", cli.requests);
    println!("  Concurrency: {}", cli.concurrency);
    println!("  Workload:    {:?}", cli.workload);
    println!();

    // Check health first
    let client = LoadClient::new(&cli.endpoint);
    match client.health().await {
        Ok(health) => {
            println!("  {} API healthy ({})", "✓".green(), health.version);
        }
        Err(e) => {
            eprintln!("  {} API health check failed: {}", "✗".red(), e);
            std::process::exit(1);
        }
    }
    println!();
    println!("{}", "─".repeat(60).dimmed());
    println!();

    // Run the load test
    let stats = run_load_test(&cli).await?;

    // Print results
    print_results(&stats);

    Ok(())
}

async fn run_load_test(cli: &Cli) -> Result<LatencyStatsSnapshot> {
    let client = Arc::new(LoadClient::new(&cli.endpoint));
    let semaphore = Arc::new(Semaphore::new(cli.concurrency));
    let stats = Arc::new(LatencyStats::new());
    let completed = Arc::new(AtomicU64::new(0));
    let start_time = Instant::now();
    let total_requests = cli.requests;
    let workload = cli.workload;
    let verbose = cli.verbose;

    let mut handles = Vec::new();

    for i in 0..total_requests {
        let client = client.clone();
        let semaphore = semaphore.clone();
        let stats = stats.clone();
        let completed = completed.clone();

        let handle = tokio::spawn(async move {
            let _permit = semaphore.acquire().await.unwrap();

            let result = match workload {
                Workload::CreateOnly => run_create(&client, i).await,
                Workload::CreateDelete => run_create_delete(&client, i).await,
                Workload::ListOnly => run_list(&client).await,
                Workload::Mixed => run_mixed(&client, i).await,
            };

            match result {
                Ok(latency) => {
                    stats.record_success(latency);
                    if verbose {
                        println!("  [{}] OK {:.2}ms", i, latency.as_secs_f64() * 1000.0);
                    }
                }
                Err(e) => {
                    stats.record_error();
                    if verbose {
                        println!("  [{}] ERROR: {}", i, e);
                    }
                }
            }

            let done = completed.fetch_add(1, Ordering::SeqCst) + 1;
            if done.is_multiple_of(10) {
                print!("\r  Progress: {}/{}", done, total_requests);
                std::io::Write::flush(&mut std::io::stdout()).ok();
            }
        });

        handles.push(handle);
    }

    join_all(handles).await;
    println!("\r  Progress: {}/{} ✓", total_requests, total_requests);

    let total_duration = start_time.elapsed();
    stats.set_total_duration(total_duration);

    // Clone stats to return
    Ok(stats.snapshot())
}

async fn run_create(client: &LoadClient, index: u64) -> Result<Duration> {
    let start = Instant::now();
    let name = format!("loadgen-{}-{}", index, uuid::Uuid::new_v4());
    client.create_instance(&name, 2, 4096).await?;
    Ok(start.elapsed())
}

async fn run_create_delete(client: &LoadClient, index: u64) -> Result<Duration> {
    let start = Instant::now();
    let name = format!("loadgen-{}-{}", index, uuid::Uuid::new_v4());
    let instance = client.create_instance(&name, 2, 4096).await?;
    client.delete_instance(instance.id).await?;
    Ok(start.elapsed())
}

async fn run_list(client: &LoadClient) -> Result<Duration> {
    let start = Instant::now();
    client.list_instances().await?;
    Ok(start.elapsed())
}

async fn run_mixed(client: &LoadClient, index: u64) -> Result<Duration> {
    let r: f64 = rand::random();
    if r < 0.80 {
        // 80% list
        run_list(client).await
    } else if r < 0.95 {
        // 15% create
        run_create(client, index).await
    } else {
        // 5% list and maybe delete
        let instances = client.list_instances().await?;
        if let Some(instance) = instances.first() {
            let start = Instant::now();
            client.delete_instance(instance.id).await?;
            Ok(start.elapsed())
        } else {
            run_create(client, index).await
        }
    }
}

fn print_results(stats: &LatencyStatsSnapshot) {
    println!();
    println!("{}", "═".repeat(60).blue());
    println!("{}", "  Results".bold());
    println!("{}", "═".repeat(60).blue());
    println!();

    let total = stats.success_count + stats.error_count;
    let success_rate = if total > 0 {
        (stats.success_count as f64 / total as f64) * 100.0
    } else {
        0.0
    };

    println!("  {} {}", "Total Requests:".dimmed(), total);
    println!(
        "  {} {} ({:.1}%)",
        "Successful:".dimmed(),
        stats.success_count.to_string().green(),
        success_rate
    );
    println!(
        "  {} {}",
        "Errors:".dimmed(),
        if stats.error_count > 0 {
            stats.error_count.to_string().red()
        } else {
            stats.error_count.to_string().green()
        }
    );
    println!();

    if stats.success_count > 0 {
        println!("  {}", "Latency Distribution:".bold());
        println!("    {} {:>8.2} ms", "Min:".dimmed(), stats.min_latency_ms);
        println!("    {} {:>8.2} ms", "p50:".dimmed(), stats.p50_latency_ms);
        println!("    {} {:>8.2} ms", "p90:".dimmed(), stats.p90_latency_ms);
        println!("    {} {:>8.2} ms", "p99:".dimmed(), stats.p99_latency_ms);
        println!("    {} {:>8.2} ms", "Max:".dimmed(), stats.max_latency_ms);
        println!();
    }

    let rps = if stats.total_duration_secs > 0.0 {
        stats.success_count as f64 / stats.total_duration_secs
    } else {
        0.0
    };

    println!("  {}", "Throughput:".bold());
    println!("    {} {:>8.2} req/sec", "RPS:".dimmed(), rps);
    println!(
        "    {} {:>8.2} sec",
        "Duration:".dimmed(),
        stats.total_duration_secs
    );
    println!();
    println!("{}", "═".repeat(60).blue());
}
