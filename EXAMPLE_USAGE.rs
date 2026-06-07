//! Example: Using MongoDB Streaming with Warp CLI
//! This shows practical integration patterns

use warp::database::{MongoClient, DatabaseConfig, DatabaseEvent, streaming::StreamBuilder};
use std::sync::Arc;
use serde_json::json;

/// Initialize database and return sender for events
pub async fn init_database() -> Result<tokio::sync::mpsc::Sender<DatabaseEvent>, Box<dyn std::error::Error>> {
    // Read from environment or use defaults
    let config = DatabaseConfig {
        connection_string: std::env::var("MONGO_CONNECTION_STRING")
            .unwrap_or_else(|_| "mongodb://localhost:27017".to_string()),
        database_name: std::env::var("MONGO_DATABASE")
            .unwrap_or_else(|_| "warp_cli".to_string()),
        collection_name: std::env::var("MONGO_COLLECTION")
            .unwrap_or_else(|_| "terminal_events".to_string()),
    };

    // Connect to MongoDB
    let mongo_client = Arc::new(MongoClient::new(config).await?);

    // Create event streamer with custom config
    let streamer = StreamBuilder::new(mongo_client.clone())
        .batch_size(50)        // Flush every 50 events
        .flush_interval_ms(3000) // Or every 3 seconds
        .build();

    // Get sender for events
    let sender = streamer.get_sender();

    // Spawn background streaming task
    tokio::spawn(async move {
        streamer.start_streaming().await;
    });

    Ok(sender.clone())
}

/// Example: Terminal command execution tracking
pub async fn track_command_execution(
    sender: &tokio::sync::mpsc::Sender<DatabaseEvent>,
    command: &str,
    exit_code: i32,
    duration_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let event = DatabaseEvent::new(
        "terminal.command_executed".to_string(),
        json!({
            "command": command,
            "exit_code": exit_code,
            "duration_ms": duration_ms,
            "success": exit_code == 0,
        }),
        "terminal".to_string(),
    );

    sender.send(event).await?;
    Ok(())
}

/// Example: Code file modification tracking
pub async fn track_file_edit(
    sender: &tokio::sync::mpsc::Sender<DatabaseEvent>,
    filepath: &str,
    lines_changed: usize,
    file_size_bytes: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let event = DatabaseEvent::new(
        "editor.file_modified".to_string(),
        json!({
            "filepath": filepath,
            "lines_changed": lines_changed,
            "file_size_bytes": file_size_bytes,
            "language": "rust",
        }),
        "editor".to_string(),
    );

    sender.send(event).await?;
    Ok(())
}

/// Example: Search operation tracking
pub async fn track_search_operation(
    sender: &tokio::sync::mpsc::Sender<DatabaseEvent>,
    query: &str,
    results_count: usize,
    duration_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let event = DatabaseEvent::new(
        "search.query_executed".to_string(),
        json!({
            "query": query,
            "results_count": results_count,
            "duration_ms": duration_ms,
        }),
        "search".to_string(),
    );

    sender.send(event).await?;
    Ok(())
}

/// Example: Build operation tracking
pub async fn track_build_operation(
    sender: &tokio::sync::mpsc::Sender<DatabaseEvent>,
    build_type: &str,
    success: bool,
    duration_ms: u64,
    warnings: usize,
    errors: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let event = DatabaseEvent::new(
        "build.completed".to_string(),
        json!({
            "build_type": build_type,
            "success": success,
            "duration_ms": duration_ms,
            "warnings": warnings,
            "errors": errors,
        }),
        "build_system".to_string(),
    );

    sender.send(event).await?;
    Ok(())
}

/// Example: Application event for tracking workflow
pub async fn track_workflow_event(
    sender: &tokio::sync::mpsc::Sender<DatabaseEvent>,
    workflow: &str,
    step: &str,
    data: serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let event = DatabaseEvent::new(
        format!("workflow.{}", workflow),
        json!({
            "step": step,
            "data": data,
        }),
        "workflow_engine".to_string(),
    );

    sender.send(event).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    env_logger::init();

    // Initialize database streaming
    let sender = init_database().await?;

    // Example: Track various operations
    track_command_execution(&sender, "cargo build", 0, 5234).await?;
    track_file_edit(&sender, "src/main.rs", 15, 4230).await?;
    track_search_operation(&sender, "fn main", 42, 234).await?;
    track_build_operation(&sender, "release", true, 45000, 0, 0).await?;

    // Example: Custom workflow tracking
    track_workflow_event(
        &sender,
        "code_review",
        "review_started",
        json!({
            "reviewer": "alice@example.com",
            "files": 5,
        }),
    ).await?;

    // Let final events flush before exit
    tokio::time::sleep(tokio::time::Duration::from_millis(10000)).await;

    println!("✓ All events sent to MongoDB!");
    Ok(())
}

// Note: To run this example:
// 1. Set up MongoDB Cloud account (see MONGO_SETUP.md)
// 2. Export connection details:
//    export MONGO_CONNECTION_STRING="mongodb+srv://..."
//    export MONGO_DATABASE="warp_cli"
//    export MONGO_COLLECTION="terminal_events"
// 3. Run: cargo run --example usage
//
// Then check your MongoDB Atlas dashboard to see events in real-time!
