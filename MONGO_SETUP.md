# MongoDB Cloud Integration Setup

This guide helps you set up MongoDB Cloud streaming for your Warp CLI.

## Step 1: Create MongoDB Cloud Account

1. Go to [MongoDB Cloud](https://www.mongodb.com/cloud/atlas)
2. Create a free account or log in
3. Create a new project
4. Create a cluster (M0 free tier recommended for development)

## Step 2: Get Connection String

1. In MongoDB Atlas, go to "Database" > "Deployments"
2. Click "Connect" button
3. Select "Drivers" connection method
4. Copy the connection string
5. Replace `<password>` with your database user password

Format: `mongodb+srv://username:password@cluster.mongodb.net/myFirstDatabase?retryWrites=true&w=majority`

## Step 3: Configure Environment Variables

Create a `.env` file in your Warp project root:

```env
MONGO_CONNECTION_STRING=mongodb+srv://user:password@cluster.mongodb.net/?retryWrites=true&w=majority
MONGO_DATABASE=warp_cli
MONGO_COLLECTION=terminal_events
```

## Step 4: Initialize in Your Application

Add this to your main application initialization:

```rust
use warp::database::{MongoClient, DatabaseConfig, streaming::StreamBuilder};
use std::sync::Arc;
use std::env;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load config from environment
    let config = DatabaseConfig {
        connection_string: env::var("MONGO_CONNECTION_STRING")
            .unwrap_or_else(|_| "mongodb://localhost:27017".to_string()),
        database_name: env::var("MONGO_DATABASE")
            .unwrap_or_else(|_| "warp_cli".to_string()),
        collection_name: env::var("MONGO_COLLECTION")
            .unwrap_or_else(|_| "terminal_events".to_string()),
    };

    // Initialize database
    let mongo_client = Arc::new(MongoClient::new(config).await?);

    // Create event streamer
    let streamer = StreamBuilder::new(mongo_client.clone())
        .batch_size(50)
        .flush_interval_ms(5000)
        .build();

    let sender = streamer.get_sender();

    // Spawn streaming background task
    tokio::spawn(async move {
        streamer.start_streaming().await;
    });

    // Your application code here
    // Send events via sender.send(event).await?

    Ok(())
}
```

## Step 5: Send Events

Example of sending various events:

```rust
use warp::database::DatabaseEvent;

// Terminal command execution
let event = DatabaseEvent::new(
    "terminal.command".to_string(),
    serde_json::json!({
        "command": "cargo build",
        "exit_code": 0,
        "duration_ms": 5234,
    }),
    "terminal".to_string(),
);
sender.send(event).await?;

// Code execution
let event = DatabaseEvent::new(
    "code.executed".to_string(),
    serde_json::json!({
        "language": "rust",
        "lines": 150,
        "result": "success",
    }),
    "editor".to_string(),
);
sender.send(event).await?;

// Search operation
let event = DatabaseEvent::new(
    "search.executed".to_string(),
    serde_json::json!({
        "query": "fn main",
        "results_count": 42,
        "duration_ms": 234,
    }),
    "search".to_string(),
);
sender.send(event).await?;
```

## Step 6: Monitor in MongoDB Atlas

1. Go to MongoDB Atlas Dashboard
2. Select your collection
3. Click "Browse Collections"
4. View real-time events as they stream in

## MongoDB Event Schema

Events are stored with the following structure:

```json
{
  "_id": ObjectId("..."),
  "event_type": "terminal.command",
  "timestamp": "2026-06-07T02:32:38.954Z",
  "data": "{\"command\":\"cargo build\",\"exit_code\":0}",
  "source": "terminal"
}
```

## Querying Events

### Find recent commands
```javascript
db.terminal_events.find({
  event_type: "terminal.command",
  timestamp: { $gte: new Date(ISODate().getTime() - 3600000) }
})
```

### Aggregate by source
```javascript
db.terminal_events.aggregate([
  { $group: { _id: "$source", count: { $sum: 1 } } }
])
```

### Find errors
```javascript
db.terminal_events.find({
  data: { $regex: '"exit_code":1' }
})
```

## Troubleshooting

### Connection Refused
- Check MongoDB cluster status in Atlas
- Verify connection string is correct
- Add your IP to network access list in Atlas

### Authentication Failed
- Verify database user credentials
- Ensure password special characters are URL-encoded
- Check user has database access

### Slow Inserts
- Increase batch_size in StreamBuilder
- Increase flush_interval_ms
- Add indexes to frequently queried fields

## Resources

- [MongoDB Rust Driver Docs](https://docs.rs/mongodb/latest/mongodb/)
- [MongoDB Atlas Documentation](https://docs.atlas.mongodb.com/)
- [BSON Format](https://bsonspec.org/)
