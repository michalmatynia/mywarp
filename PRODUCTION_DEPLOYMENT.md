# Production Deployment Guide: MongoDB Streaming for Warp

Complete guide for deploying MongoDB streaming to production with best practices.

## Table of Contents
1. [Pre-Deployment Checklist](#pre-deployment-checklist)
2. [MongoDB Atlas Setup](#mongodb-atlas-setup)
3. [Application Configuration](#application-configuration)
4. [Performance Tuning](#performance-tuning)
5. [Monitoring & Observability](#monitoring--observability)
6. [Security Best Practices](#security-best-practices)
7. [Disaster Recovery](#disaster-recovery)
8. [Scaling Strategies](#scaling-strategies)

---

## Pre-Deployment Checklist

### Infrastructure Requirements
- [ ] MongoDB Atlas account with appropriate tier
- [ ] Network connectivity (whitelist IP addresses)
- [ ] Database user with collection-level permissions
- [ ] Backup and disaster recovery plan
- [ ] Monitoring tools setup (Datadog, New Relic, etc.)
- [ ] Log aggregation (ELK, CloudWatch, etc.)

### Application Requirements
- [ ] All modules compiled and tested
- [ ] Environment variables configured
- [ ] Secrets management system in place
- [ ] Health checks implemented
- [ ] Metrics collection enabled
- [ ] Error tracking setup (Sentry, etc.)

### Code Quality
- [ ] Unit tests passing
- [ ] Integration tests passing
- [ ] Load tests completed
- [ ] Code review completed
- [ ] Security audit completed

---

## MongoDB Atlas Setup

### 1. Cluster Configuration

**Recommended Tiers:**

| Scale | Tier | Memory | Storage | Use Case |
|-------|------|--------|---------|----------|
| Development | M0 (Free) | 512MB | 512MB | Testing |
| Small | M2 | 2GB | 10GB | 10K events/day |
| Medium | M5 | 8GB | 200GB | 1M events/day |
| Large | M10 | 16GB | 1TB | 100M events/day |
| Enterprise | M30+ | 64GB+ | Unlimited | 1B+ events/day |

**Configuration for Production:**

```javascript
// MongoDB Atlas - Cluster Configuration
{
  "autoScaling": {
    "compute": {
      "enabled": true,
      "scaleDownEnabled": true
    },
    "storage": {
      "enabled": true
    }
  },
  "backupEnabled": true,
  "backupSchedule": {
    "frequencyInterval": 24,  // Daily backups
    "retentionDays": 30
  },
  "replication": {
    "minimum": 3,  // 3-node replica set
    "regions": ["US-EAST", "EU-WEST", "APAC"]
  }
}
```

### 2. Database & Collection Setup

```javascript
// Create database
use warp_production

// Create collection with validation
db.createCollection("events", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["event_type", "source", "timestamp"],
      properties: {
        event_type: {
          bsonType: "string",
          maxLength: 256
        },
        source: {
          bsonType: "string",
          maxLength: 128
        },
        timestamp: {
          bsonType: "date"
        },
        data: {
          bsonType: "object"
        }
      }
    }
  }
})

// Create performance indexes
db.events.createIndex({ "event_type": 1 })
db.events.createIndex({ "source": 1 })
db.events.createIndex({ "timestamp": 1 })
db.events.createIndex({ "event_type": 1, "timestamp": -1 })
db.events.createIndex({ "source": 1, "timestamp": -1 })

// TTL index - auto-delete after 90 days
db.events.createIndex(
  { "timestamp": 1 },
  { expireAfterSeconds: 7776000 }
)

// Enable compression (Atlas feature)
db.events.createIndex(
  { "timestamp": 1 },
  { "storageEngine": { "wiredTiger": { "configString": "compression=zlib" } } }
)
```

### 3. Network Security

```yaml
# MongoDB Atlas - Network Access
ip_whitelist:
  - name: "Production Servers"
    ip: "YOUR.PROD.IP.ADDRESS/32"
  - name: "Application Servers"
    ip: "YOUR.APP.IP.ADDRESS/32"
  - name: "Monitoring Systems"
    ip: "YOUR.MONITORING.IP.ADDRESS/32"

# VPC Peering (for high security)
vpc_peering:
  enabled: true
  peer_vpc_id: "vpc-xxxxx"
  peer_region: "us-east-1"
```

### 4. User & Authentication

```javascript
// Create database user with minimal privileges
db.createUser({
  user: "warp_app",
  pwd: "SECURE_PASSWORD_HERE",
  roles: [
    {
      role: "readWrite",
      db: "warp_production"
    }
  ]
})

// Create read-only user for analytics
db.createUser({
  user: "warp_analytics",
  pwd: "SECURE_PASSWORD_HERE",
  roles: [
    {
      role: "read",
      db: "warp_production"
    }
  ]
})

// Create monitoring user
db.createUser({
  user: "warp_monitor",
  pwd: "SECURE_PASSWORD_HERE",
  roles: [
    {
      role: "clusterMonitor",
      db: "admin"
    }
  ]
})
```

---

## Application Configuration

### 1. Environment Variables

```bash
# MongoDB Connection
MONGO_CONNECTION_STRING=mongodb+srv://warp_app:PASSWORD@cluster.mongodb.net/warp_production?retryWrites=true&w=majority&ssl=true
MONGO_DATABASE=warp_production
MONGO_COLLECTION=events

# Streaming Configuration
STREAMING_BATCH_SIZE=100
STREAMING_FLUSH_INTERVAL_MS=5000

# Retry Configuration
RETRY_MAX_ATTEMPTS=5
RETRY_INITIAL_BACKOFF_MS=100
RETRY_MAX_BACKOFF_MS=30000

# Health Check
HEALTH_CHECK_INTERVAL_SECS=60

# Offline Queue
OFFLINE_QUEUE_PATH=/var/lib/warp/offline_events.db
OFFLINE_QUEUE_MAX_SIZE=10000

# Monitoring
METRICS_ENABLED=true
METRICS_EXPORT_INTERVAL_SECS=60
SENTRY_DSN=https://xxxxx@sentry.io/yyyyy

# Logging
LOG_LEVEL=INFO
LOG_FORMAT=json
```

### 2. Secrets Management

**Using HashiCorp Vault:**

```rust
use vault::client::VaultClient;

async fn load_secrets() -> Result<DatabaseConfig, Box<dyn std::error::Error>> {
    let client = VaultClient::new("https://vault.company.com", "TOKEN")?;
    
    let secret = client.get_secret("secret/data/warp/mongodb").await?;
    
    Ok(DatabaseConfig {
        connection_string: secret.data["connection_string"].as_str()?.to_string(),
        database_name: "warp_production".to_string(),
        collection_name: "events".to_string(),
    })
}
```

**Using AWS Secrets Manager:**

```rust
use aws_sdk_secretsmanager::Client;

async fn load_secrets() -> Result<DatabaseConfig, Box<dyn std::error::Error>> {
    let client = Client::new(&aws_config::load_from_env().await);
    
    let secret = client
        .get_secret_value()
        .secret_id("warp/mongodb-production")
        .send()
        .await?;
    
    let json: serde_json::Value = serde_json::from_str(
        &secret.secret_string().unwrap_or("")
    )?;
    
    Ok(DatabaseConfig {
        connection_string: json["connection_string"].as_str()?.to_string(),
        database_name: "warp_production".to_string(),
        collection_name: "events".to_string(),
    })
}
```

---

## Performance Tuning

### 1. Connection Pooling

```rust
use mongodb::options::PoolOptions;

let mut client_options = ClientOptions::parse(connection_string).await?;

// Configure connection pool
client_options.pool_options = Some(PoolOptions::builder()
    .max_pool_size(Some(100))      // Max connections
    .min_pool_size(Some(10))       // Min connections
    .build());

let client = Client::with_options(client_options)?;
```

### 2. Batch Size Optimization

```rust
// Small throughput (< 1K events/day)
StreamBuilder::new(client)
    .batch_size(10)
    .flush_interval_ms(10000)
    .build()

// Medium throughput (10K - 1M events/day)
StreamBuilder::new(client)
    .batch_size(100)
    .flush_interval_ms(5000)
    .build()

// High throughput (> 1M events/day)
StreamBuilder::new(client)
    .batch_size(500)
    .flush_interval_ms(1000)
    .build()

// Very high throughput (> 10M events/day)
StreamBuilder::new(client)
    .batch_size(1000)
    .flush_interval_ms(500)
    .build()
```

### 3. Query Optimization

```rust
// Bad - scans entire collection
db.events.find({})

// Good - uses indexes
db.events.find({
  timestamp: { $gte: ISODate("2026-01-01") },
  event_type: "terminal.command"
})

// Better - compound index
db.events.createIndex({ event_type: 1, timestamp: -1 })
db.events.find({
  event_type: "terminal.command",
  timestamp: { $gte: ISODate("2026-01-01") }
})
```

### 4. Index Strategy

```javascript
// Primary indexes
db.events.createIndex({ "event_type": 1 })
db.events.createIndex({ "source": 1 })
db.events.createIndex({ "timestamp": 1 })

// Compound indexes for common queries
db.events.createIndex({ "event_type": 1, "timestamp": -1 })
db.events.createIndex({ "source": 1, "timestamp": -1 })

// Covering indexes (for projection-heavy queries)
db.events.createIndex(
  { "event_type": 1, "timestamp": -1, "source": 1 },
  { "sparse": true }
)

// TTL index (automatically delete old data)
db.events.createIndex(
  { "timestamp": 1 },
  { "expireAfterSeconds": 7776000 }  // 90 days
)
```

---

## Monitoring & Observability

### 1. Metrics Collection

```rust
use warp::database::StreamMetrics;

let metrics = StreamMetrics::new();

// Periodically export metrics
tokio::spawn(async move {
    let mut interval = tokio::time::interval(
        std::time::Duration::from_secs(60)
    );
    
    loop {
        interval.tick().await;
        let stats = metrics.get_stats();
        
        // Export to monitoring system
        datadog::gauge("warp.streaming.events_sent", stats.events_sent as f64);
        datadog::gauge("warp.streaming.events_flushed", stats.events_flushed as f64);
        datadog::gauge("warp.streaming.success_rate", stats.success_rate());
    }
});
```

### 2. Health Checks

```rust
use warp::database::health::*;

let checker = HealthChecker::new(mongo_client.clone());

// Periodic health endpoint
tokio::spawn(async move {
    loop {
        let result = checker.check().await;
        
        match result.status {
            HealthStatus::Healthy => {
                info!("✓ System healthy")
            },
            HealthStatus::Degraded(msg) => {
                warn!("⚠ System degraded: {}", msg)
            },
            HealthStatus::Unhealthy(msg) => {
                error!("✗ System unhealthy: {}", msg)
            }
        }
    }
});
```

### 3. Alert Configuration

**Datadog Monitors:**

```yaml
monitors:
  - name: "MongoDB Connection Failed"
    type: "metric alert"
    query: "avg:warp.streaming.mongo_connected < 1"
    threshold: 0
    alert_message: "MongoDB connection lost!"
    
  - name: "High Event Failure Rate"
    type: "metric alert"
    query: "avg:warp.streaming.success_rate < 95"
    threshold: 95
    alert_message: "Event failure rate above 5%"
    
  - name: "Event Queue Growing"
    type: "metric alert"
    query: "avg:warp.streaming.events_pending > 1000"
    threshold: 1000
    alert_message: "Event queue backlog detected"
    
  - name: "High Latency"
    type: "metric alert"
    query: "avg:warp.streaming.avg_flush_time_ms > 5000"
    threshold: 5000
    alert_message: "Flush latency above 5 seconds"
```

### 4. Logging

```rust
use slog::{o, Logger, Drain};
use slog_json_2 as json;

let decorator = slog_term::PlainSyncDecorator::new(std::io::stderr());
let drain = json::Json::new(decorator).build().fuse();
let drain = slog_async::Async::new(drain).build().fuse();

let root = slog::Logger::root(drain, o!("app" => "warp"));

info!(root, "Event streamed"; 
    "event_type" => "terminal.command",
    "source" => "terminal",
    "duration_ms" => 234
);
```

---

## Security Best Practices

### 1. Connection Security

```rust
// Enable TLS/SSL
let mut client_options = ClientOptions::parse(connection_string).await?;
client_options.tls_options = Some(TlsOptions::builder()
    .build());

// Client certificates (mutual TLS)
let tls_options = TlsOptions::builder()
    .cert_key_file_path("/path/to/client.pem")
    .ca_file_path("/path/to/ca.pem")
    .build();
client_options.tls_options = Some(tls_options);
```

### 2. Data Encryption

```rust
// Encrypt sensitive fields
use warp::database::encryption::FieldEncryptor;

let encryptor = FieldEncryptor::new("encryption_key_from_vault")?;

let mut event = DatabaseEvent::new(
    "user.login".to_string(),
    json!({"username": "alice"}),
    "auth".to_string(),
);

// Encrypt sensitive field
event.data["username"] = 
    json!(encryptor.encrypt(&event.data["username"].as_str().unwrap())?);

mongo_client.insert_event(event).await?;
```

### 3. Audit Logging

```rust
// Log all data modifications
let audit_event = DatabaseEvent::new(
    "audit.data_modified".to_string(),
    json!({
        "user_id": "alice",
        "action": "inserted_events",
        "count": 100,
        "timestamp": chrono::Utc::now(),
        "ip_address": "192.168.1.1"
    }),
    "audit".to_string(),
);

mongo_client.insert_event(audit_event).await?;
```

### 4. Rate Limiting

```rust
use governor::{Quota, RateLimiter};
use std::num::NonZeroU32;

let rate_limiter = RateLimiter::direct(Quota::per_second(
    NonZeroU32::new(10000).unwrap()
));

if rate_limiter.check().is_ok() {
    mongo_client.insert_event(event).await?;
} else {
    error!("Rate limit exceeded");
}
```

---

## Disaster Recovery

### 1. Backup Strategy

```javascript
// Automated daily backups (Atlas feature)
// Backup Schedule Configuration:
{
  "frequency": "daily",
  "time": "02:00 UTC",
  "retention_days": 30,
  "backup_type": "incremental",
  "snapshot_backup": true
}

// Point-in-time recovery enabled
// Oplog retention: 7 days
```

### 2. Backup Testing

```rust
async fn test_recovery(backup_path: &str) -> Result<(), Box<dyn std::error::Error>> {
    // Restore from backup to test database
    let restore_config = DatabaseConfig {
        connection_string: "mongodb+srv://test.mongodb.net".to_string(),
        database_name: "warp_test".to_string(),
        collection_name: "events".to_string(),
    };
    
    let test_client = MongoClient::new(restore_config).await?;
    
    // Verify data integrity
    let count = test_client.query_events(doc! {}).await?;
    println!("Restored {} events", count.len());
    
    Ok(())
}
```

### 3. Failover Configuration

```yaml
# MongoDB Atlas Failover Settings
failover:
  autoFailover: true
  minimumMembers: 3
  electionTimeoutMillis: 10000
  prioritySettings:
    - node: primary
      priority: 3
    - node: secondary1
      priority: 2
    - node: secondary2
      priority: 1
```

---

## Scaling Strategies

### 1. Horizontal Scaling

```rust
// Sharding configuration for massive scale
// Pattern: Shard by event_type + timestamp

db.events.createIndex({ event_type: 1, timestamp: 1 })
db.adminCommand({
  enableSharding: "warp_production"
})

db.adminCommand({
  shardCollection: "warp_production.events",
  key: { 
    event_type: 1,
    timestamp: 1
  }
})
```

### 2. Read Replicas

```rust
// Route analytics queries to read replicas
let analytics_client = MongoClient::new(DatabaseConfig {
    connection_string: "mongodb+srv://analytics.mongodb.net".to_string(),
    // Read preference: secondary
    database_name: "warp_production".to_string(),
    collection_name: "events".to_string(),
})?;

// Heavy queries on secondary
let stats = AnalyticsQueries::events_by_type();
let results = analytics_client.query_events_aggregation(stats).await?;
```

### 3. Archiving Old Data

```rust
// Archive events older than 1 year to cold storage
async fn archive_old_events(
    client: &MongoClient,
    days_old: i32,
) -> Result<(), Box<dyn std::error::Error>> {
    let cutoff = chrono::Utc::now() - chrono::Duration::days(days_old as i64);
    
    // Query old events
    let filter = doc! {
        "timestamp": { "$lt": cutoff.to_rfc3339() }
    };
    
    let old_events = client.query_events(filter).await?;
    
    // Archive to S3
    archive_to_s3(&old_events).await?;
    
    // Delete from main collection
    client.delete_old_events(days_old).await?;
    
    Ok(())
}
```

---

## Pre-Launch Checklist

- [ ] MongoDB cluster provisioned and configured
- [ ] Indexes created
- [ ] Backups enabled and tested
- [ ] Network security configured
- [ ] Database users created with minimal privileges
- [ ] TLS/SSL certificates installed
- [ ] Connection pooling configured
- [ ] Metrics collection enabled
- [ ] Alerting configured
- [ ] Health checks operational
- [ ] Offline queue configured
- [ ] Rate limiting enabled
- [ ] Encryption keys secured
- [ ] Audit logging enabled
- [ ] Documentation updated
- [ ] Team trained
- [ ] Load testing passed
- [ ] Security audit completed

---

## Rollback Procedure

```bash
#!/bin/bash

# If production deployment fails:

# 1. Stop streaming
systemctl stop warp-streaming

# 2. Restore from backup
mongorestore --archive=/backups/latest.archive \
  --oplogReplay \
  --uri="mongodb+srv://restore-user@cluster.mongodb.net"

# 3. Point to previous version
systemctl start warp-streaming-v1.0

# 4. Verify
curl http://localhost:8080/health

# 5. Investigate issue
tail -f /var/log/warp/streaming.log
```

---

## Support & Troubleshooting

### Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| Connection timeout | IP not whitelisted | Add IP to MongoDB Atlas network access |
| Auth failed | Wrong credentials | Verify username/password, check URL encoding |
| Slow inserts | Undersized cluster | Scale up MongoDB tier or add shards |
| High latency | Network distance | Use MongoDB region closest to app |
| Data loss | No backups | Enable automatic backups immediately |

### Getting Help

- MongoDB Support: https://support.mongodb.com
- Warp Issues: https://github.com/warpdotdev/warp/issues
- Community Forum: https://community.mongodb.com

