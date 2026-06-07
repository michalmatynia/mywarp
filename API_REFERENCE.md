# MongoDB Streaming API Reference

Complete API documentation for the Warp database module. All types, methods, and examples for production integration.

## Table of Contents

- [Core Models](#core-models)
- [MongoClient API](#mongoclient-api)
- [Event Streaming](#event-streaming)
- [Metrics & Analytics](#metrics--analytics)
- [Retry & Resilience](#retry--resilience)
- [Middleware Pipeline](#middleware-pipeline)
- [Health Checks](#health-checks)
- [Offline Support](#offline-support)
- [Module Integrations](#module-integrations)
- [Query Builder](#query-builder)
- [Compression & Export](#compression--export)
- [Error Handling](#error-handling)

---

## Core Models

### `DatabaseEvent`

Root model for all streamed events.

```rust
pub struct DatabaseEvent {
    pub id: String,                                  // UUID, auto-generated
    pub event_type: String,                          // "terminal.command", "editor.save", etc
    pub source: String,                              // "Warp CLI", "VS Code", etc
    pub timestamp: chrono::DateTime<chrono::Utc>,   // Event time, auto-populated
    pub data: bson::Document,                        // Event-specific data
    pub metadata: bson::Document,                    // System metadata
    pub user_id: Option<String>,                     // Optional user identifier
    pub session_id: Option<String>,                  // Session tracking
}

impl DatabaseEvent {
    pub fn terminal_command(cmd: &str) -> Self { }
    pub fn editor_file_saved(path: &str) -> Self { }
    pub fn search_query(q: &str) -> Self { }
    pub fn build_event(target: &str) -> Self { }
    
    pub fn with_data(mut self, data: bson::Document) -> Self
    pub fn with_user_id(mut self, id: String) -> Self
    pub fn with_session_id(mut self, id: String) -> Self
}
```

### `DatabaseConfig`

Configuration for MongoDB connection.

```rust
pub struct DatabaseConfig {
    pub connection_string: String,   // "mongodb+srv://user:pass@cluster..."
    pub database_name: String,       // "warp_production"
    pub collection_name: String,     // "events"
}

// Load from environment
let config = DatabaseConfig {
    connection_string: env::var("MONGO_CONNECTION_STRING")?,
    database_name: env::var("MONGO_DATABASE")
        .unwrap_or_else(|_| "warp".to_string()),
    collection_name: env::var("MONGO_COLLECTION")
        .unwrap_or_else(|_| "events".to_string()),
};
```

### `StreamConfig`

Streaming configuration.

```rust
pub struct StreamConfig {
    pub batch_size: usize,            // 50-500 events (default 100)
    pub flush_interval_ms: u64,       // 1000-10000 ms (default 5000)
    pub max_queue_size: usize,        // 10000-100000 (default 50000)
    pub enable_compression: bool,     // Auto-compress >1KB payloads
    pub offline_persistence: bool,    // SQLite fallback
}

// Via builder pattern
let stream_config = StreamBuilder::new(mongo_client)
    .batch_size(200)
    .flush_interval_ms(3000)
    .build();
```

---

## MongoClient API

### Connection Lifecycle

```rust
// Initialize
let mongo_client = MongoClient::new(config).await?;

// Verify connection
mongo_client.ping().await?;

// Graceful shutdown
drop(mongo_client); // Automatically closes connection
```

### CRUD Operations

```rust
// Insert single event
mongo_client.insert_event(&event).await?;

// Batch insert (preferred for performance)
mongo_client.insert_events_batch(&events, None).await?;

// Query events
let query = bson::doc! {
    "event_type": "terminal.command",
    "timestamp": { "$gte": before_time }
};
let results = mongo_client.query_events(query).await?;

// Delete old events (TTL cleanup)
mongo_client.delete_old_events(retention_days).await?;

// Count events
let count = mongo_client.count_events(query).await?;
```

---

## Event Streaming

### `EventStreamer`

Core streaming engine with dual-trigger batch flushing.

```rust
let streamer = EventStreamer::new(
    mongo_client.clone(),
    batch_size,
    flush_interval_ms,
    queue_size,
);

// Get event sender for distribution
let tx = streamer.get_sender(); // Can be cloned

// Start background streaming
tokio::spawn(async move {
    streamer.start_streaming().await;
});

// Send events (non-blocking)
tx.send(event).await?;
tx.send_timeout(event, Duration::from_secs(5)).await?;
```

### `StreamBuilder` (Fluent API)

```rust
let streamer = StreamBuilder::new(mongo_client)
    .batch_size(100)                 // Events per batch
    .flush_interval_ms(5000)         // Max wait time
    .queue_size(50000)               // Max queued events
    .enable_compression(true)        // Auto-compress
    .build();
```

### Event Macros

Convenient shortcuts for common event types:

```rust
// Terminal events
event!(terminal_command, "cargo build", {"exit_code": 0});
terminal_event!("ls -la", 0, 234);
command_executed!("npm install", 0);

// Editor events
editor_event!("src/main.rs", "save");
file_saved!("src/lib.rs", 150, 5000);

// Search events
search_query!("fn main", 42, 150);
search_event!("async fn", 28);

// Build events
build_completed!("debug", true, 5000, 0, 0);
build_event!("release", false, 12000);
```

---

## Metrics & Analytics

### `StreamMetrics`

Real-time statistics (lock-free with atomic operations).

```rust
let metrics = StreamMetrics::new();

// Recording operations (called by streamer)
metrics.record_event_sent(size_bytes);
metrics.record_batch_flushed(event_count);
metrics.record_success();
metrics.record_failure();
metrics.record_flush_time(duration_ms);

// Querying metrics
let stats = metrics.get_stats();
println!("Events sent: {}", stats.events_sent);
println!("Success rate: {:.2}%", stats.success_rate);
println!("Throughput: {} events/sec", stats.throughput_events_per_sec);
println!("Bytes sent: {}", stats.total_bytes_sent);

// Display formatted
println!("{}", stats.display());
```

### `AggregationPipeline` (Analytics)

```rust
// Events by type (last 24 hours)
let events_by_type = AggregationPipeline::new()
    .events_by_type(24)
    .await?;

// Hourly aggregation
let hourly = AggregationPipeline::new()
    .events_per_hour(7)  // Last 7 days
    .await?;

// Success vs failure rate
let stats = AggregationPipeline::new()
    .success_vs_failure()
    .await?;

// Custom aggregation
let pipeline = AggregationPipeline::new()
    .add_stage(bson::doc! { "$match": { "event_type": "terminal.command" } })
    .add_stage(bson::doc! { "$group": { "_id": "$source", "count": { "$sum": 1 } } })
    .execute()
    .await?;
```

---

## Retry & Resilience

### `RetryPolicy`

Exponential backoff retry strategy.

```rust
let retry = RetryPolicy::new()
    .max_retries(3)                   // Default
    .initial_delay_ms(100)            // Start at 100ms
    .max_delay_ms(10_000)             // Cap at 10s
    .multiplier(2.0);                 // Double each time

// Usage
let result = retry.execute(|| async {
    mongo_client.insert_event(&event).await
}).await;
```

### `CircuitBreaker`

3-state fault tolerance pattern.

```rust
let breaker = CircuitBreaker::new(
    failure_threshold: 5,             // Fail count to open
    timeout_secs: 60,                 // Open→HalfOpen delay
    success_threshold: 2,             // HalfOpen→Closed count
);

// Record attempts
match operation().await {
    Ok(v) => breaker.record_success(),
    Err(e) => breaker.record_failure(),
}

// Check state
match breaker.state() {
    CircuitState::Closed => { /* normal */ },
    CircuitState::Open => { /* reject calls */ },
    CircuitState::HalfOpen => { /* test recovery */ },
}
```

### `DeadLetterQueue`

Failed event storage and recovery.

```rust
let dlq = DeadLetterQueue::new(1000);  // Max 1000 events

// Events end up here after all retries exhausted
dlq.enqueue(failed_event, retry_count)?;

// Process later
while let Some(event) = dlq.dequeue()? {
    if should_retry(&event) {
        retry.execute(|| async {
            mongo_client.insert_event(&event).await
        }).await?;
    }
}

// Monitor
let pending = dlq.pending_count()?;
println!("Dead letter queue: {} events", pending);
```

---

## Middleware Pipeline

### `EventPipeline`

Extensible event processing middleware.

```rust
let pipeline = EventPipeline::new()
    .add_middleware(Arc::new(ValidationMiddleware))
    .add_middleware(Arc::new(LoggingMiddleware::new("Warp")))
    .add_middleware(Arc::new(SamplingMiddleware::new(0.1)))  // 10% sample
    .add_middleware(Arc::new(MetadataMiddleware::new()))
    .add_middleware(Arc::new(FilterMiddleware::new(|e| {
        e.event_type.starts_with("terminal")
    })));

// Process event through pipeline
match pipeline.process(event).await {
    Ok(processed) => sender.send(processed).await?,
    Err(e) => eprintln!("Pipeline error: {}", e),
}
```

### Built-in Middleware

```rust
// Validation: ensures non-empty event_type and source
ValidationMiddleware

// Logging: logs all events
LoggingMiddleware::new("component_name")

// Sampling: keep N% of events (for cost reduction)
SamplingMiddleware::new(0.5)  // Keep 50%

// Metadata: inject system info
MetadataMiddleware::new()  // Adds hostname, version, etc

// Filtering: drop events matching predicate
FilterMiddleware::new(|event| event.event_type != "debug")
```

### Custom Middleware

```rust
#[async_trait]
pub struct MyMiddleware;

#[async_trait]
impl EventMiddleware for MyMiddleware {
    async fn before_queue(&self, event: &mut DatabaseEvent) -> Result<(), String> {
        // Modify or validate before queuing
        Ok(())
    }
    
    async fn before_flush(&self, events: &[DatabaseEvent]) -> Result<(), String> {
        // Batch processing before flush
        Ok(())
    }
    
    async fn after_flush(&self, count: usize) -> Result<(), String> {
        // Post-flush cleanup
        Ok(())
    }
    
    async fn on_error(&self, error: &str) -> Result<(), String> {
        eprintln!("Error in pipeline: {}", error);
        Ok(())
    }
}

pipeline.add_middleware(Arc::new(MyMiddleware));
```

---

## Health Checks

### `HealthChecker`

Continuous system health monitoring.

```rust
let health_checker = HealthChecker::new(mongo_client.clone());

// Manual check
let result = health_checker.check().await;
match result.status {
    HealthStatus::Healthy => println!("✓ All systems operational"),
    HealthStatus::Degraded(msg) => println!("⚠ Warning: {}", msg),
    HealthStatus::Unhealthy(msg) => println!("✗ Critical: {}", msg),
}

// Automated monitoring
let runner = HealthCheckRunner::new(health_checker, 60);  // Check every 60s
tokio::spawn(async move {
    runner.start().await;
});
```

---

## Offline Support

### `OfflineQueue`

SQLite persistence for events during connectivity loss.

```rust
let queue = OfflineQueue::new(
    std::path::PathBuf::from("/var/lib/warp/offline.db")
)?;

// Auto-queued on send failure
queue.enqueue(&event)?;

// Check queue status
let size = queue.queue_size()?;
println!("Offline queue: {} events", size);

// Drain and sync
while let Some(event) = queue.dequeue()? {
    mongo_client.insert_event(&event).await?;
}
```

### `OfflineSyncManager`

Background synchronization.

```rust
let sync_manager = OfflineSyncManager::new(offline_queue.clone());

// Manual sync
let count = sync_manager.sync_pending_events(&mongo_client).await?;
println!("Synced {} events", count);

// Automatic periodic sync
tokio::spawn(async move {
    let mut interval = tokio::time::interval(Duration::from_secs(300));
    loop {
        interval.tick().await;
        let _ = sync_manager.sync_pending_events(&mongo_client).await;
    }
});
```

---

## Module Integrations

### `TerminalIntegration`

```rust
let terminal = TerminalIntegration::new(event_sender.clone());

terminal.log_command_executed(
    "cargo build",      // command
    0,                  // exit_code
    5234,               // duration_ms
    None,               // metadata
).await?;
```

### `EditorIntegration`

```rust
let editor = EditorIntegration::new(event_sender.clone());

editor.log_file_saved(
    "src/main.rs",      // filepath
    150,                // lines
    4230,               // bytes
).await?;
```

### `SearchIntegration`

```rust
let search = SearchIntegration::new(event_sender.clone());

search.log_search_query(
    "fn main",          // query
    42,                 // result_count
    234,                // duration_ms
).await?;
```

### `BuildIntegration`

```rust
let build = BuildIntegration::new(event_sender.clone());

build.log_build_completed(
    "debug",            // profile
    true,               // success
    5000,               // duration_ms
    0,                  // warnings
    0,                  // errors
).await?;
```

---

## Query Builder

### Fluent Query API

```rust
let query = QueryBuilder::new()
    .event_type("terminal.command")
    .source("Warp")
    .within_last_hours(24)
    .with_exit_code(0)
    .build();

let results = mongo_client.query_events(query).await?;

// Alternative: complex queries
let query = QueryBuilder::new()
    .event_type("editor.save")
    .within_last_days(7)
    .min_duration_ms(100)
    .max_duration_ms(5000)
    .build();

// Count matching events
let count = mongo_client.count_events(query).await?;
```

---

## Compression & Export

### `EventCompressor`

Automatic gzip + base64 compression for large payloads.

```rust
let compressor = EventCompressor::new();

let (payload, is_compressed) = compressor.compress(
    &event.data
)?;

let event_with_compression = CompressedEvent {
    event_id: event.id,
    original_size: event.data.len(),
    compressed_size: payload.len(),
    is_compressed,
    payload,
};

// Auto-decompression handled by loader
let decompressed = compressor.decompress(&compressed_data)?;
```

### `EventExporter`

Export to JSON, JSONL, or CSV.

```rust
// Export to JSONL (one event per line)
EventExporter::export_events(
    events,
    ExportFormat::JSONL,
    Path::new("/tmp/events.jsonl")
).await?;

// Export to CSV
EventExporter::export_events(
    events,
    ExportFormat::CSV,
    Path::new("/tmp/events.csv")
).await?;

// Import from JSONL
let events = EventExporter::import_events(
    Path::new("/tmp/events.jsonl"),
    ExportFormat::JSONL
).await?;
```

---

## Error Handling

### Error Types

```rust
// All operations return Result<T, Box<dyn std::error::Error>>

match mongo_client.insert_event(&event).await {
    Ok(_) => println!("✓ Event recorded"),
    Err(e) => eprintln!("✗ Failed: {}", e),
}

// Specific error types:
// - Connection errors (MongoDB unavailable)
// - Serialization errors (BSON conversion failed)
// - Validation errors (Invalid event data)
// - Timeout errors (Operation exceeded deadline)
// - Queue errors (OfflineQueue full)
```

### Resilience Patterns

```rust
// Pattern 1: Retry + Circuit Breaker
let retry = RetryPolicy::new().max_retries(3);
let breaker = CircuitBreaker::new(5, 60, 2);

let result = retry.execute(|| async {
    match breaker.state() {
        CircuitState::Open => Err("Circuit open".into()),
        _ => {
            match operation().await {
                Ok(v) => { breaker.record_success(); Ok(v) },
                Err(e) => { breaker.record_failure(); Err(e) },
            }
        }
    }
}).await;

// Pattern 2: Offline fallback
match mongo_client.insert_event(&event).await {
    Ok(_) => { },
    Err(_) => {
        offline_queue.enqueue(&event)?;
        println!("Event queued offline");
    }
}

// Pattern 3: Dead Letter Queue
if retries_exhausted {
    dead_letter_queue.enqueue(event, retry_count)?;
    alert_admin("Event moved to DLQ")?;
}
```

---

## Configuration Examples

### Development

```rust
StreamBuilder::new(mongo_client)
    .batch_size(10)
    .flush_interval_ms(1000)
    .build()
```

### Production

```rust
StreamBuilder::new(mongo_client)
    .batch_size(200)
    .flush_interval_ms(5000)
    .build()
    
// Plus monitoring:
let health_checker = HealthChecker::new(mongo_client);
let metrics = StreamMetrics::new();
```

### High-Throughput

```rust
StreamBuilder::new(mongo_client)
    .batch_size(500)
    .flush_interval_ms(1000)
    .build()
    
// Plus compression
EventPipeline::new()
    .add_middleware(Arc::new(CompressionMiddleware::new(1024)))
```

---

## Best Practices

1. **Always use batch operations** when inserting multiple events
2. **Enable compression** for events >1KB to save bandwidth
3. **Use middleware pipeline** for cross-cutting concerns
4. **Monitor metrics** periodically to detect issues early
5. **Configure retry policy** based on expected failure rates
6. **Use circuit breaker** with health checks for production
7. **Enable offline queue** to handle brief connectivity losses
8. **Set up dead letter queue** monitoring for failed events
9. **Use sampling middleware** in high-throughput scenarios
10. **Run health checks** at least every 60 seconds

