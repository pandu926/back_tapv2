use chrono::{Utc, Duration};
use scylla::client::session::{Session};
use scylla::client::session_builder::SessionBuilder;
use scylla::statement::prepared::PreparedStatement;
use scylla::value::CqlTimestamp;
use scylla::{DeserializeRow};
use scylla::statement::batch::{Batch, BatchType};
use scylla::client::{Compression, PoolSize};


use std::num::NonZeroUsize;
use std::sync::Arc;
use tracing::{info, warn};
use tokio::sync::Semaphore;
use std::time::Duration as StdDuration;

use crate::{
    errors::{AppError, Result},
    models::{UserScoreUpdate, TapEventLog},
};

#[derive(Clone)]
pub struct ScyllaService {
    session: Arc<Session>,
    // Prepared statements for better performance
    upsert_score_stmt: Arc<PreparedStatement>,
    insert_tap_event_stmt: Arc<PreparedStatement>,
    get_user_stmt: Arc<PreparedStatement>,
    get_leaderboard_stmt: Arc<PreparedStatement>,
   
    create_player_stmt: Arc<PreparedStatement>,
    get_tap_events_stmt: Arc<PreparedStatement>,
    get_total_taps_stmt: Arc<PreparedStatement>,  
    cleanup_events_stmt: Arc<PreparedStatement>,
    // Connection pool semaphore for limiting concurrent operations
    connection_semaphore: Arc<Semaphore>,
}

impl ScyllaService {
    pub async fn new() -> Result<Self> {
        let scylla_hosts = std::env::var("SCYLLA_HOSTS")
            .unwrap_or_else(|_| "127.0.0.1:9042".to_string());
        
        let keyspace = std::env::var("SCYLLA_KEYSPACE")
            .unwrap_or_else(|_| "tap_game".to_string());

        // Parse multiple hosts
        let hosts: Vec<&str> = scylla_hosts.split(',').collect();
        
        // Configure session for high concurrency
        let mut session_builder = SessionBuilder::new();
        
        for host in hosts.iter() {
            session_builder = session_builder.known_node(host);
        }
        
        let session: Session = session_builder
            .connection_timeout(StdDuration::from_secs(10))
            .pool_size(PoolSize::PerHost(NonZeroUsize::new(32).unwrap())) // 32 connections per host
            .tcp_keepalive_interval(StdDuration::from_secs(30))
            .tcp_nodelay(true)
            .compression(Some(Compression::Lz4))
            .build()
            .await
            .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to create Scylla session: {}", e)))?;

        // Create keyspace and tables if they don't exist
        Self::setup_schema(&session, &keyspace).await?;

        // Use the keyspace
        session.use_keyspace(&keyspace, false).await
            .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to use keyspace: {}", e)))?;

        // Prepare all statements for better performance
        let upsert_score_stmt = Arc::new(
            session.prepare(
                "UPDATE players SET score = ?, last_seen = ? WHERE user_id = ?"

            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare upsert statement: {}", e)))?
        );

        let insert_tap_event_stmt = Arc::new(
            session.prepare(
                "INSERT INTO tap_events (user_id, event_time, tap_count) VALUES (?, ?, ?)"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare insert tap event statement: {}", e)))?
        );

        let get_user_stmt = Arc::new(
            session.prepare(
                "SELECT user_id, score, energy, last_seen FROM players WHERE user_id = ?"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare get user statement: {}", e)))?
        );

        let get_leaderboard_stmt = Arc::new(
            session.prepare(
                "SELECT user_id, score, energy, last_seen FROM players_by_score LIMIT ?"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare leaderboard statement: {}", e)))?
        );

 

        let create_player_stmt = Arc::new(
            session.prepare(
                "INSERT INTO players (user_id, score, energy, last_seen) VALUES (?, 0, 1000, ?) IF NOT EXISTS"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare create player statement: {}", e)))?
        );

        let get_tap_events_stmt = Arc::new(
            session.prepare(
                "SELECT event_time, user_id, tap_count FROM tap_events WHERE user_id = ? ORDER BY event_time DESC LIMIT ?"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare get tap events statement: {}", e)))?
        );

        let get_total_taps_stmt = Arc::new(
            session.prepare(
                "SELECT SUM(tap_count) FROM tap_events WHERE user_id = ? AND event_time >= ?"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare total taps statement: {}", e)))?
        );

        let cleanup_events_stmt = Arc::new(
            session.prepare(
                "DELETE FROM tap_events WHERE user_id = ? AND event_time < ?"
            ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to prepare cleanup statement: {}", e)))?
        );

        // Semaphore to limit concurrent operations (prevent overwhelming ScyllaDB)
        let connection_semaphore = Arc::new(Semaphore::new(1000)); // Allow 1000 concurrent operations

        info!("ScyllaDB connection established with {} hosts", hosts.len());
        
        Ok(Self {
            session: Arc::new(session),
            upsert_score_stmt,
            insert_tap_event_stmt,
            get_user_stmt,
            get_leaderboard_stmt,
          
            create_player_stmt,
            get_tap_events_stmt,
            get_total_taps_stmt,
            cleanup_events_stmt,
            connection_semaphore,
        })
    }

    async fn setup_schema(session: &Session, keyspace: &str) -> Result<()> {
        // Create keyspace with replication factor suitable for production
            let create_keyspace = format!(
            "CREATE KEYSPACE IF NOT EXISTS {} WITH REPLICATION = {{
                'class': 'SimpleStrategy',
                'replication_factor': 1
            }} AND DURABLE_WRITES = true
            AND TABLETS = {{'enabled': false}}",
            keyspace
        );

        
        session.query_unpaged(create_keyspace, &[]).await
            .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to create keyspace: {}", e)))?;

        // Use the keyspace
        session.use_keyspace(keyspace, false).await
            .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to use keyspace: {}", e)))?;

        // Create players table - partitioned by user_id for even distribution
        session.query_unpaged(
            "CREATE TABLE IF NOT EXISTS players (
                user_id bigint PRIMARY KEY,
                score bigint,
                energy int,
                last_seen timestamp
            ) WITH gc_grace_seconds = 864000
            AND compaction = {'class': 'IncrementalCompactionStrategy'}",
            &[]
        ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to create players table: {}", e)))?;

        // Create materialized view for leaderboard (sorted by score)
        session.query_unpaged(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS players_by_score AS
            SELECT user_id, score, energy, last_seen
            FROM players
            WHERE user_id IS NOT NULL AND score IS NOT NULL
            PRIMARY KEY (score, user_id)
            WITH CLUSTERING ORDER BY (user_id ASC)
            AND gc_grace_seconds = 864000",
            &[]
        ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to create leaderboard view: {}", e)))?;

        // Create tap_events table - partitioned by user_id and clustered by event_time
        session.query_unpaged(
            "CREATE TABLE IF NOT EXISTS tap_events (
                user_id bigint,
                event_time timestamp,
                tap_count int,
                PRIMARY KEY (user_id, event_time)
            ) WITH CLUSTERING ORDER BY (event_time DESC)
            AND gc_grace_seconds = 604800
            AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': 1}",
            &[]
        ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to create tap_events table: {}", e)))?;

        info!("ScyllaDB schema setup completed");
        Ok(())
    }

    pub async fn bulk_upsert_scores(&self, updates: &[UserScoreUpdate]) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }

        let now = CqlTimestamp(Utc::now().timestamp_millis());
        
        // Log sample for monitoring
        for u in updates.iter().take(10) {
            info!("User {}: +{} score", u.user_id, u.score_increment);
        }
        info!("...total {} users flushed to ScyllaDB", updates.len());

        // Process in parallel batches for better performance
        const BATCH_SIZE: usize = 100;
        let chunks: Vec<_> = updates.chunks(BATCH_SIZE).collect();
        
        // Create futures for parallel processing
        let futures: Vec<_> = chunks.into_iter().map(|chunk| {
            let session = self.session.clone();
            let stmt = self.upsert_score_stmt.clone();
            let semaphore = self.connection_semaphore.clone();
            let now = now.clone();
            
            async move {
                let _permit = semaphore.acquire().await.unwrap();
                
                // Use batch statement for better performance
                let mut batch: Batch = Batch::new(BatchType::Logged);
                
                for _ in chunk {
                   batch.append_statement((*stmt).clone());
                }
                
                let values: Vec<_> = chunk.iter().map(|update| {
                    (update.score_increment, now, update.user_id)
                }).collect();
                
                session.batch(&batch, values).await
            }
        }).collect();

        // Execute all batches concurrently  
        let results = futures::future::join_all(futures).await;
        
        // Check for errors
        for result in results {
            result.map_err(|e| AppError::Internal(anyhow::anyhow!("Batch upsert failed: {}", e)))?;
        }

        Ok(())
    }

    pub async fn log_tap_event(&self, log: &TapEventLog) -> Result<()> {
        let _permit = self.connection_semaphore.acquire().await.unwrap();
        
        let timestamp = CqlTimestamp(log.event_time.timestamp_millis());
        
        self.session.execute_unpaged(
            &self.insert_tap_event_stmt,
            (log.user_id, timestamp, log.tap_count)
        ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to log tap event: {}", e)))?;

        Ok(())
    }

    pub async fn bulk_copy_logs(&self, logs: &[TapEventLog]) -> Result<()> {
        if logs.is_empty() {
            return Ok(());
        }

        // Process in parallel batches
        const BATCH_SIZE: usize = 200;
        let chunks: Vec<_> = logs.chunks(BATCH_SIZE).collect();
        
        let futures: Vec<_> = chunks.into_iter().map(|chunk| {
            let session = self.session.clone();
            let stmt = self.insert_tap_event_stmt.clone();
            let semaphore = self.connection_semaphore.clone();
            
            async move {
                let _permit = semaphore.acquire().await.unwrap();
                
                let mut batch = Batch::new(BatchType::Logged);
                
                for _ in chunk {
                    batch.append_statement((*stmt).clone());
                }
                
                let values: Vec<_> = chunk.iter().map(|log| {
                    (log.user_id, CqlTimestamp(log.event_time.timestamp_millis()), log.tap_count)
                }).collect();
                
                session.batch(&batch, values).await
            }
        }).collect();

        let results = futures::future::join_all(futures).await;
        
        for result in results {
            result.map_err(|e| AppError::Internal(anyhow::anyhow!("Bulk log insert failed: {}", e)))?;
        }

        info!("Bulk inserted {} tap events to ScyllaDB", logs.len());
        Ok(())
    }

pub async fn get_user_by_id(&self, user_id: i64) -> Result<Option<PlayerRecord>> {
    let _permit = self.connection_semaphore.acquire().await.unwrap();

    let result = self.session.execute_unpaged(&self.get_user_stmt, (user_id,))
        .await
        .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to get user: {}", e)))?;

    let rows_result = result.into_rows_result()
        .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to convert to rows: {}", e)))?;

    let mut rows = rows_result.rows::<PlayerRecord>()?;

    if let Some(row) = rows.next() {
        let record = row.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to parse user record: {}", e)))?;
        return Ok(Some(record));
    }

    Ok(None)
}


pub async fn get_leaderboard(&self, limit: i64, _offset: i64) -> Result<Vec<PlayerRecord>> {
    let _permit = self.connection_semaphore.acquire().await.unwrap();

    let result = self.session.execute_unpaged(&self.get_leaderboard_stmt, (limit,))
        .await
        .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to get leaderboard: {}", e)))?;

    let rows_result = result.into_rows_result()
        .map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to convert to rows: {}", e)))?;

    let mut records = Vec::new();

    for row_res in rows_result.rows::<PlayerRecord>()? {
        let record = row_res.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to parse leaderboard record: {}", e)))?;
        records.push(record);
    }

    Ok(records)
}


// pub async fn get_user_rank(&self, user_id: i64) -> Result<Option<i64>> {
//     // Ambil skor user
//     let user_score = match self.get_user_by_id(user_id).await? {
//         Some(u) => u.score,
//         None => return Ok(None),
//     };

//     let _permit = self.connection_semaphore.acquire().await.unwrap();

//     let result = self
//         .session
//         .execute_unpaged(&self.get_user_rank_stmt, (user_score,))
//         .await
//         .map_err(|e| AppError::Internal(e.into()))?;

//     let rows_res = result
//         .into_rows_result()
//         .map_err(|e| AppError::Internal(e.into()))?;

//     let mut rows_iter = rows_res.rows::<(i64,)>()?; // ambil sebagai tuple (i64,)

//     if let Some(row_res) = rows_iter.next() {
//         let (count,): (i64,) = row_res.map_err(|e| AppError::Internal(e.into()))?;
//         Ok(Some(count + 1))
//     } else {
//         Ok(None)
//     }
// }


    pub async fn create_or_update_player(&self, user_id: i64) -> Result<()> {
        let _permit = self.connection_semaphore.acquire().await.unwrap();
        
        let now = CqlTimestamp(Utc::now().timestamp_millis());
        
        self.session.execute_unpaged(
            &self.create_player_stmt,
            (user_id, now)
        ).await.map_err(|e| AppError::Internal(anyhow::anyhow!("Failed to create/update player: {}", e)))?;

        Ok(())
    }

pub async fn get_tap_events_for_user(&self, user_id: i64, limit: i32) -> Result<Vec<TapEventRecord>> {
    let result = self.session.execute_unpaged(&self.get_tap_events_stmt, (user_id, limit)).await?;
    let rows_res = result.into_rows_result()
        .map_err(|e| AppError::Internal(e.into()))?;

    let mut events = Vec::new();
    for row_res in rows_res.rows::<TapEventRecord>()? {
        let deco: TapEventRecord = row_res
            .map_err(|e| AppError::Internal(e.into()))?;
        events.push(deco);
    }
    Ok(events)
}




 pub async fn get_total_taps_last_24h(&self, user_id: i64) -> Result<i64> {
    let _permit = self.connection_semaphore.acquire().await.unwrap();

    let twenty_four_hours_ago = CqlTimestamp((Utc::now() - Duration::hours(24)).timestamp_millis());

    let result = self.session
        .execute_unpaged(&self.get_total_taps_stmt, (user_id, twenty_four_hours_ago))
        .await
        .map_err(|e| AppError::Internal(e.into()))?;

    let rows_res = result
        .into_rows_result()
        .map_err(|e| AppError::Internal(e.into()))?;

    let mut rows_iter = rows_res.rows::<(Option<i64>,)>()
        .map_err(|e| AppError::Internal(e.into()))?;

    if let Some(row_result) = rows_iter.next() {
        let (total_opt,): (Option<i64>,) = row_result
            .map_err(|e| AppError::Internal(e.into()))?;
        Ok(total_opt.unwrap_or(0))
    } else {
        Ok(0)
    }
}

    pub async fn cleanup_old_events(&self, days_to_keep: i32) -> Result<u64> {
        // ScyllaDB cleanup is more complex due to its distributed nature
        // This is a simplified version - in production you'd use TTL or time-based compaction
        warn!("ScyllaDB cleanup not fully implemented - consider using TTL on table creation");
        Ok(0)
    }

    pub async fn health_check(&self) -> Result<DatabaseHealth> {
        let start = std::time::Instant::now();
        
        let _result = self.session.query_unpaged("SELECT now() FROM system.local", &[]).await
            .map_err(|e| AppError::Internal(anyhow::anyhow!("Health check failed: {}", e)))?;
            
        let response_time = start.elapsed();

        Ok(DatabaseHealth {
            is_healthy: true,
            response_time_ms: response_time.as_millis() as u64,
            active_connections: 0, // ScyllaDB driver doesn't expose this easily
            idle_connections: 0,
        })
    }
}

#[derive(Debug, DeserializeRow)]
pub struct PlayerRecord {
    pub user_id: i64,
    pub score: i64,
    pub energy: i32,
    pub last_seen: CqlTimestamp,
}

#[derive(Debug, DeserializeRow)]
pub struct TapEventRecord {
    pub event_time: CqlTimestamp,
    pub user_id: i64,
    pub tap_count: i32,
}

#[derive(Debug, serde::Serialize)]
pub struct DatabaseHealth {
    pub is_healthy: bool,
    pub response_time_ms: u64,
    pub active_connections: u32,
    pub idle_connections: u32,
}