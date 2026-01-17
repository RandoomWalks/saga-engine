//! Output formatting for CLI.

use colored::Colorize;
use tabled::{Table, Tabled};

use crate::api::Instance;

#[derive(Tabled)]
struct InstanceRow {
    #[tabled(rename = "ID")]
    id: String,
    #[tabled(rename = "NAME")]
    name: String,
    #[tabled(rename = "STATE")]
    state: String,
    #[tabled(rename = "VCPUS")]
    vcpus: u32,
    #[tabled(rename = "MEMORY")]
    memory: String,
    #[tabled(rename = "IP")]
    ip: String,
}

fn format_state(state: &str) -> String {
    match state {
        "running" => state.green().to_string(),
        "provisioning" => state.yellow().to_string(),
        "deleting" => state.yellow().to_string(),
        "deleted" => state.dimmed().to_string(),
        "failed" => state.red().to_string(),
        _ => state.to_string(),
    }
}

/// Print instances as a table.
pub fn print_instances_table(instances: &[Instance]) {
    if instances.is_empty() {
        println!("No instances found");
        return;
    }

    let rows: Vec<InstanceRow> = instances
        .iter()
        .map(|i| InstanceRow {
            id: i.id.to_string()[..8].to_string(), // Truncate UUID for display
            name: i.name.clone(),
            state: format_state(&i.state),
            vcpus: i.vcpus,
            memory: format!("{} MB", i.memory_mb),
            ip: i.ip_address.clone().unwrap_or_else(|| "-".to_string()),
        })
        .collect();

    let table = Table::new(rows);
    println!("{}", table);
}

/// Print detailed instance information.
pub fn print_instance_details(instance: &Instance) {
    println!("{}", "Instance Details".bold());
    println!("{}", "─".repeat(40));
    println!("  {} {}", "ID:".dimmed(), instance.id);
    println!("  {} {}", "Name:".dimmed(), instance.name);
    println!("  {} {}", "State:".dimmed(), format_state(&instance.state));
    println!("  {} {}", "vCPUs:".dimmed(), instance.vcpus);
    println!("  {} {} MB", "Memory:".dimmed(), instance.memory_mb);
    println!(
        "  {} {}",
        "IP:".dimmed(),
        instance
            .ip_address
            .clone()
            .unwrap_or_else(|| "-".to_string())
    );
    println!("  {} {}", "Created:".dimmed(), instance.created_at);
    println!("  {} {}", "Updated:".dimmed(), instance.updated_at);
}
