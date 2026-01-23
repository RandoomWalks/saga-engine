//! cpctl - Control Plane CLI
//!
//! A command-line interface for managing instances in the control plane.

mod api;
mod output;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "cpctl")]
#[command(about = "Control Plane CLI for managing instances", long_about = None)]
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

    /// Output format
    #[arg(short, long, default_value = "table")]
    output: OutputFormat,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum OutputFormat {
    Table,
    Json,
}

#[derive(Subcommand)]
enum Commands {
    /// Instance management commands
    Instance {
        #[command(subcommand)]
        action: InstanceAction,
    },
    /// Check API health
    Health,
}

#[derive(Subcommand)]
enum InstanceAction {
    /// List all instances
    List,
    /// Create a new instance
    Create {
        /// Instance name
        #[arg(short, long)]
        name: String,
        /// Number of vCPUs
        #[arg(long, default_value = "2")]
        vcpus: u32,
        /// Memory in MB
        #[arg(long, default_value = "4096")]
        memory: u32,
        /// Idempotency key for deduplication
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// Get instance details
    Get {
        /// Instance ID (UUID)
        id: uuid::Uuid,
    },
    /// Delete an instance
    Delete {
        /// Instance ID (UUID)
        id: uuid::Uuid,
        /// Skip confirmation
        #[arg(short = 'y', long)]
        yes: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let client = api::ApiClient::new(&cli.endpoint);

    match cli.command {
        Commands::Health => {
            let health = client.health().await?;
            match cli.output {
                OutputFormat::Table => {
                    println!("✅ API is {}", health.status);
                    println!("   Version: {}", health.version);
                }
                OutputFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&health)?);
                }
            }
        }
        Commands::Instance { action } => match action {
            InstanceAction::List => {
                let response = client.list_instances().await?;
                match cli.output {
                    OutputFormat::Table => {
                        output::print_instances_table(&response.instances);
                        println!("\nTotal: {} instances", response.total);
                    }
                    OutputFormat::Json => {
                        println!("{}", serde_json::to_string_pretty(&response)?);
                    }
                }
            }
            InstanceAction::Create {
                name,
                vcpus,
                memory,
                idempotency_key,
            } => {
                let request = api::CreateInstanceRequest {
                    name,
                    vcpus,
                    memory_mb: memory,
                    idempotency_key,
                };
                let response = client.create_instance(&request).await?;
                match cli.output {
                    OutputFormat::Table => {
                        println!("✅ Instance created successfully\n");
                        output::print_instance_details(&response.instance);
                    }
                    OutputFormat::Json => {
                        println!("{}", serde_json::to_string_pretty(&response)?);
                    }
                }
            }
            InstanceAction::Get { id } => {
                let instance = client.get_instance(id).await?;
                match cli.output {
                    OutputFormat::Table => {
                        output::print_instance_details(&instance);
                    }
                    OutputFormat::Json => {
                        println!("{}", serde_json::to_string_pretty(&instance)?);
                    }
                }
            }
            InstanceAction::Delete { id, yes } => {
                if !yes {
                    eprintln!("⚠️  Are you sure you want to delete instance {}?", id);
                    eprintln!("   Use -y to skip this confirmation");
                    std::process::exit(1);
                }
                client.delete_instance(id).await?;
                println!("✅ Instance {} deleted", id);
            }
        },
    }

    Ok(())
}
