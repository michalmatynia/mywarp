# Advanced MongoDB Streaming for Warp CLI

Complete guide to advanced features including metrics, retry logic, middleware, health checks, and integrations.

## Table of Contents
1. [Metrics & Monitoring](#metrics--monitoring)
2. [Retry Logic & Circuit Breaker](#retry-logic--circuit-breaker)
3. [Event Macros](#event-macros)
4. [Query Builder](#query-builder)
5. [Event Middleware](#event-middleware)
6. [Health Checks](#health-checks)
7. [Offline Support](#offline-support)
8. [Module Integrations](#module-integrations)
9. [Testing](#testing)

---

## Metrics & Monitoring

Track streaming performance with built-in metrics:

```rust
use warp::database::{StreamMetrics, StreamStatistics};

let metrics = StreamMetrics::new();

// In your streaming code
metrics.record_event_sent(event_size_bytes);
metrics.record_batch_flushed(batch_size);
metrics.record_event_failed();

// Get statistics
let stats = metrics.get_stats();
println!("{}", stats.display());
println!("Success rate: {:.2}%", stats.success_rate());
println!("Avg batch size: {:.2}", stats.average_batch_size());
println!("Avg event size: {:.2}B", stats.average_event_size_bytes());
```

### Available Metrics
- `events_sent` - Total events queued
- `events_flushed` - Successfully stored in MongoDB
- `events_failed` - Failed insertions
- `events_pending` - In-flight events
- `batches_processed` - Number of flush operations
- `total_bytes_sent` - Data volume transmitted
- `last_flush_time` - Most recent flush timestamp

---

## Retry Logic & Circuit Breaker

Handle transient failures gracefully:

### Retry Policy

```rust
use warp::database::RetryPolicy;

let policy = RetryPolicy::new()
    .max_retries(5)
    .initial_backoff_ms(100)
    .max_backoff_ms(30000)
    .backoff_multiplier(2.0);

// Exponential backoff: 100ms → 200ms → 400ms → 800ms → 1600ms
```

### Circuit Breaker

```rust
use warp::database::CircuitBreaker;

let breaker = CircuitBreaker::new(
    5,    // failure_threshold
    2,    // success_threshold
    60    // timeout_secs
);

if breaker.is_closed() {
    // Attempt MongoDB operation
}

if let Err(e) = mongo_result {
    breaker.record_failure();
} else {
    breaker.record_success();
}

// States: Closed → Open → HalfOpen → Closed
```

### Dead Letter Queue

```rust
use warp::database::DeadLetterQueue;

let dlq = DeadLetterQueue::new(1000); // max 1000 events

// Add failed events
dlq.add_event(event_id)?;

// Retry failed events
while let Some((event_id, retry_count)) = dlq.get_next_event() {
    if retry_count < 3 {
        // Retry event
        dlq.retry_event(event_id, retry_count + 1)?;
    }
}

// Drain all pending
let failed_events = dlq.drain_all();
```

---

## Event Macros

Simplified event creation with macros:

### Basic Event Macro

```rust
// Long form
let event = DatabaseEvent::new(
    "terminal.command".to_string(),
    json!({"cmd": "cargo build"}),
    "terminal".to_string(),
);

// Short form
let event = event!("terminal.command", {"cmd": "cargo build"}, "terminal");
```

### Specialized Macros

```rust
// Terminal events
terminal_event!("command", {"cmd": "ls"})
terminal_event!("session_started", {})

// Editor events
editor_event!("file_saved", {"path": "main.rs"})
editor_event!("file_edited", {"lines": 50})

// Search events
search_event!("query", {"query": "fn main"})

// Command execution shorthand
command_executed!("cargo build", 0, 5000)
command_executed!("cargo test", 1, 3000, "output")

// File editing shorthand
file_edited!("src/main.rs", 15, 4230)

// Send event
send_event!(sender, event)
```

---

## Query Builder

Type-safe MongoDB query construction:

```rust
use warp::database::QueryBuilder;

// Single event type
let query = QueryBuilder::new()
    .event_type("terminal.command")
    .within_last_hours(24)
    .build();

// Multiple sources
let query = QueryBuilder::new()
    .source_in(vec!["terminal", "editor"])
    .after(start_date)
    .before(end_date)
    .build();

// With pagination
let opts = QueryBuilder::new()
    .event_type_regex(".*command.*")
    .success_only()
    .limit(100)
    .skip(50)
    .sort_by_timestamp_desc();

let (filter, limit, skip, sort) = opts.build();

// Query events
let results = client.query_events(filter).await?;
```

### Query Methods
- `.event_type(type)` - Exact match
- `.event_type_regex(pattern)` - Regex match
- `.source(name)` - Single source
- `.source_in(vec)` - Multiple sources
- `.after(datetime)` - Start time
- `.before(datetime)` - End time
- `.within_last_hours(n)` - Recent events
- `.within_last_days(n)` - Historical events
- `.between(start, end)` - Time range
- `.success_only()` - Successful events
- `.failed_only()` - Failed events
- `.data_contains(key, value)` - Data matching
- `.limit(n)` - Result limit
- `.skip(n)` - Pagination offset

---

## Event Middleware

Transform, filter, and validate events:

### Built-in Middleware

```rust
use warp::database::middleware::*;

// Validation
let validation = ValidationMiddleware;

// Logging
let logging = LoggingMiddleware::new("App");

// Sampling (1% sample rate)
let sampling = SamplingMiddleware::new(0.01);

// Metadata injection
let metadata = MetadataMiddleware::new();
metadata.add_metadata("app_version".into(), json!("1.0.0"));

// Filtering
let filter = FilterMiddleware::new(|event| {
    event.event_type.contains("command")
});

// Create pipeline
let pipeline = EventPipeline::new()
    .add_middleware(Arc::new(validation))
    .add_middleware(Arc::new(logging))
    .add_middleware(Arc::new(metadata));

// Apply before queue
pipeline.process_before_queue(&mut event).await?;
```

### Custom Middleware

```rust
use warp::database::middleware::EventMiddleware;
use async_trait::async_trait;

struct MyMiddleware;

#[async_trait]
impl EventMiddleware for MyMiddleware {
    async fn before_queue(&self, event: &mut DatabaseEvent) -> Result<(), String> {
        // Custom logic
        Ok(())
    }

    async fn before_flush(&self, event: &mut DatabaseEvent) -> Result<(), String> {
        // Pre-flush transformation
        Ok(())
    }

    async fn after_flush(&self, event: &DatabaseEvent) -> Result<(), String> {
        // Post-flush actions (analytics, etc)
        Ok(())
    }

    async fn on_error(&self, event: &DatabaseEvent, error: &str) -> Result<(), String> {
        // Error handling
        Ok(())
    }
}
```

---

## Health Checks

Monitor streaming health:

```rust
use warp::database::health::*;

let health_checker = HealthChecker::new(mongo_client.clone());

// Periodic health checks
let runner = HealthCheckRunner::new(health_checker.clone(), 30); // Every 30 seconds
tokio::spawn(async move {
    runner.start().await;
});

// On-demand check
let result = health_checker.check().await;
match result.status {
    HealthStatus::Healthy => println!("✓ All systems operational"),
    HealthStatus::Degraded(msg) => println!("⚠ {}", msg),
    HealthStatus::Unhealthy(msg) => println!("✗ {}", msg),
}

// Get last check
if let Some(last) = health_checker.get_last_check() {
    println!("MongoDB: {}", last.mongodb_connection);
    println!("Response time: {}ms", last.response_time_ms);
}

// Health endpoint
let health_response = HealthEndpointResponse {
    status: "healthy".to_string(),
    timestamp: Utc::now(),
    mongodb: health_checker.is_healthy(),
    response_time_ms: 45,
    uptime_secs: 3600,
};
println!("{}", health_response.to_json());
```

---

## Offline Support

Queue events when disconnected:

```rust
use warp::database::{OfflineQueue, OfflineSyncManager};
use std::path::PathBuf;

// Initialize offline queue
let offline_queue = std::sync::Arc::new(
    OfflineQueue::new(PathBuf::from("offline_events.db"))?
);

// Enqueue when offline
offline_queue.enqueue(&event)?;
println!("Queue size: {}", offline_queue.queue_size()?);

// Sync when back online
let sync_manager = OfflineSyncManager::new(offline_queue.clone());
let synced = sync_manager.sync_pending_events(&mongo_client).await?;
println!("Synced {} events", synced);

// Manual drain
let all_events = offline_queue.drain_all()?;

// Clear queue
offline_queue.clear()?;
```

---

## Module Integrations

Automatic event capture from Warp modules:

### Terminal Integration

```rust
use warp::database::TerminalIntegration;

let terminal = TerminalIntegration::new(sender.clone());

// Command execution
terminal.log_command_executed(
    "cargo build",
    0,              // exit code
    5234,           // duration_ms
    Some("output")
).await?;

// Session events
terminal.log_shell_initialized("bash").await?;
terminal.log_session_started().await?;
terminal.log_session_ended(3600).await?;
```

### Editor Integration

```rust
use warp::database::EditorIntegration;

let editor = EditorIntegration::new(sender.clone());

editor.log_file_opened("src/main.rs").await?;
editor.log_file_saved("src/main.rs", 150, 4230).await?;
editor.log_file_edited("src/main.rs", 15, 500).await?;
editor.log_file_closed("src/main.rs").await?;

editor.log_code_executed("rust", 50, true).await?;
```

### Search Integration

```rust
use warp::database::SearchIntegration;

let search = SearchIntegration::new(sender.clone());

search.log_search_query("fn main", 42, 234).await?;
search.log_regex_search(
    r"#\[test\]",
    5,
    vec!["src", "tests"]
).await?;
search.log_filter_applied("*.rs", 100, 25).await?;
```

### Build Integration

```rust
use warp::database::BuildIntegration;

let build = BuildIntegration::new(sender.clone());

build.log_build_started("release").await?;
build.log_build_completed(
    "release",
    true,           // success
    45000,          // duration_ms
    0,              // warnings
    0               // errors
).await?;
build.log_compilation_error(
    "src/main.rs",
    42,
    "expected type `String`, found `&str`"
).await?;
```

---

## Testing

Test utilities and mocks:

```rust
use warp::database::test_utils::*;

// Create test events
let event = create_test_event("test.event", "test_source");

// Assert event properties
EventAssertion::new(event)
    .assert_event_type("test.event")
    .assert_source("test_source")
    .assert_data_contains("test", "value")
    .assert_data_has_key("test")
    .print_event();

// Mock MongoDB client
let mock_client = mocks::MockMongoClient::new();
mock_client.set_fail(false);

mock_client.insert_event_mock(event).await?;
let inserted = mock_client.get_inserted_events();
assert_eq!(inserted.len(), 1);

mock_client.clear_events();
```

---

## Complete Example: Full Setup

```rust
use warp::database::*;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Initialize database
    let config = DatabaseConfig {
        connection_string: std::env::var("MONGO_CONNECTION_STRING")?,
        database_name: "warp_cli".to_string(),
        collection_name: "events".to_string(),
    };
    let mongo_client = Arc::new(MongoClient::new(config).await?);

    // 2. Setup streaming
    let streamer = StreamBuilder::new(mongo_client.clone())
        .batch_size(50)
        .flush_interval_ms(3000)
        .build();

    let sender = streamer.get_sender();

    // 3. Setup metrics
    let metrics = StreamMetrics::new();

    // 4. Setup retry policy
    let retry_policy = RetryPolicy::new()
        .max_retries(3)
        .initial_backoff_ms(100);

    // 5. Setup middleware
    let pipeline = EventPipeline::new()
        .add_middleware(Arc::new(ValidationMiddleware))
        .add_middleware(Arc::new(LoggingMiddleware::new("Warp")));

    // 6. Setup health checker
    let health_checker = HealthChecker::new(mongo_client.clone());
    let runner = HealthCheckRunner::new(health_checker.clone(), 30);
    tokio::spawn(async move {
        runner.start().await;
    });

    // 7. Setup offline queue
    let offline_queue = Arc::new(
        OfflineQueue::new(std::path::PathBuf::from("offline.db"))?
    );

    // 8. Setup integrations
    let terminal = TerminalIntegration::new(sender.clone());
    let editor = EditorIntegration::new(sender.clone());

    // 9. Start streaming
    let streamer_task = streamer.clone();
    tokio::spawn(async move {
        streamer_task.start_streaming().await;
    });

    // 10. Send events
    terminal.log_command_executed("cargo build", 0, 5000, None).await?;
    editor.log_file_saved("main.rs", 100, 2500).await?;

    // 11. Monitor
    let stats = metrics.get_stats();
    println!("{}", stats.display());

    Ok(())
}
```

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                     Application                             │
│  ┌────────────┬──────────────┬──────────────┬─────────────┐ │
│  │ Terminal   │ Editor       │ Search       │ Build       │ │
│  │ Integration│ Integration  │ Integration  │ Integration │ │
│  └──────┬─────┴──────┬───────┴──────┬───────┴────────┬────┘ │
└─────────┼────────────┼──────────────┼────────────────┼──────
          │            │              │                │
          ▼            ▼              ▼                ▼
┌────────────────────────────────────────────────────────────┐
│                Event Macros & Creation                      │
│    event!() terminal_event!() editor_event!() etc.         │
└──────────────────────────┬─────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│              Event Pipeline (Middleware)                   │
│  ┌──────────────┬──────────────┬───────────────┐           │
│  │ Validation   │ Logging      │ Metadata      │           │
│  │ Filtering    │ Sampling     │ Transform     │           │
│  └──────────────┴──────────────┴───────────────┘           │
└──────────────────────────┬─────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│              EventStreamer (Batching)                       │
│  ┌──────────────┬────────────────────┐                     │
│  │ Batch Buffer │ Time-based Flush   │                     │
│  └──────────────┴────────────────────┘                     │
└──────────────────────────┬─────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│         Retry & Circuit Breaker Layer                       │
│  ┌──────────────┬──────────────┬──────────────┐            │
│  │ Retry Policy │ Circuit      │ Dead Letter  │            │
│  │ (Backoff)    │ Breaker      │ Queue        │            │
│  └──────────────┴──────────────┴──────────────┘            │
└──────────────────────────┬─────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│              Offline Queue (SQLite)                        │
│        [Queue when offline, sync when online]             │
└──────────────────────────┬─────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                 MongoDB Client                             │
│   [Batch Insert, Query, Cleanup]                          │
└──────────────────────────┬─────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│            MongoDB Cloud Atlas                             │
│      [Real-time event storage & analysis]                 │
└────────────────────────────────────────────────────────────┘

Parallel Monitoring:
├── Health Checker (periodic)
├── Metrics Collector
└── Query Builder (on-demand analysis)
```

---

## Performance Tuning

| Setting | Small Apps | Medium Apps | Large Apps |
|---------|-----------|-----------|-----------|
| Batch Size | 50 | 100 | 500 |
| Flush Interval | 5000ms | 3000ms | 1000ms |
| Retry Max | 3 | 5 | 10 |
| Initial Backoff | 100ms | 50ms | 10ms |
| Max Backoff | 10s | 30s | 60s |
| Sampling Rate | 1.0 | 0.5 | 0.1 |

---

## Resources

- [MongoDB Rust Driver](https://docs.rs/mongodb/)
- [MongoDB Atlas](https://www.mongodb.com/cloud/atlas)
- [Tokio Async Runtime](https://tokio.rs/)
- [Serde JSON](https://docs.rs/serde_json/)

