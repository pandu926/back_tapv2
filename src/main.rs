use axum::{routing::post, Router};
use socket2::{Domain, Socket, Type};
use tokio::time::{ Duration};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tower::ServiceBuilder;
use tower_http::compression::CompressionLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tracing::{info, error, warn};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::RwLock;
use tokio::net::TcpListener;

mod middleware;
mod routes;
mod services;
mod models;
mod errors;

use services::{RedisService, ScyllaService};

#[derive(Clone)]
pub struct AppState {
    pub redis_service: RedisService,
    pub scylla_service: ScyllaService,
    pub bot_token: String,
    pub metrics: Arc<RwLock<AppMetrics>>,
}

#[derive(Debug, Default)]
pub struct AppMetrics {
    pub active_connections: u64,
    pub total_requests: u64,
    pub tap_events_processed: u64,
    pub database_writes: u64,
    pub redis_operations: u64,
    pub last_flush_duration_ms: u64,
}

fn main() -> anyhow::Result<()> {
    // Highly optimized runtime for 100k concurrent users
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(6) // 2x CPU cores for optimal performance
        .thread_stack_size(8 * 1024 * 1024) // 8MB stack for complex operations
        .thread_keep_alive(Duration::from_secs(600)) // 10 minute keep-alive
        .thread_name("tap-game-worker")
        .enable_all()
        .build()?;
        
    runtime.block_on(async {
        // Production-optimized tracing
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_target(false)
            .json() // JSON format for better parsing in production
            .init();

        dotenvy::dotenv().ok();
        
        // Parallel service initialization with connection pooling
        let (redis_service, scylla_service) = tokio::try_join!(
            RedisService::new(),
            ScyllaService::new()
        )?;
        
        let bot_token = std::env::var("BOT_TOKEN").expect("BOT_TOKEN must be set");
        
        let metrics = Arc::new(RwLock::new(AppMetrics::default()));
        
        let app_state = AppState {
            redis_service,
            scylla_service,
            bot_token,
            metrics: metrics.clone(),
        };
        
        // Start multiple background workers for better load distribution
        let num_workers = std::env::var("BACKGROUND_WORKERS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(4); // Default 4 workers
            
        for worker_id in 0..num_workers {
            let worker_state = app_state.clone();
            tokio::spawn(async move {
                background_worker(worker_state, worker_id).await;
            });
        }
        
        // Start metrics collector
        let metrics_state = app_state.clone();

        // Start health monitor
        let health_state = app_state.clone();
        tokio::spawn(async move {
            health_monitor(health_state).await;
        });
        
        // Create high-performance router with optimized middleware stack
        let middleware_stack = ServiceBuilder::new()
            .layer(RequestBodyLimitLayer::new(16 * 1024))
            .layer(CompressionLayer::new())
            .layer(TraceLayer::new_for_http())
            .layer(CorsLayer::permissive());

        let app = Router::new()
            .route("/api/v1/tap", post(routes::handle_tap_batch))
            .route("/api/v1/health", axum::routing::get(routes::health_check))
            .route("/api/v1/metrics", axum::routing::get(routes::get_metrics))
            .layer(middleware_stack)
            // Auth validation harus di luar ServiceBuilder (langsung ke Router)
            .layer(axum::middleware::from_fn_with_state(
                app_state.clone(),
                middleware::dummy_user_id_auth,
            ))
            .with_state(app_state);


        
        // Optimized TCP listener with socket options
            let address: SocketAddr = "0.0.0.0:3001".parse()?;
            let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
            socket.set_reuse_address(true)?;
            socket.set_reuse_port(true)?;
            socket.bind(&address.into())?;
            socket.listen(1024)?;
            socket.set_nonblocking(true)?;
        let listener = TcpListener::from_std(socket.into())?;
        // Start server with optimized configuration
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>()
        )
        .with_graceful_shutdown(shutdown_signal())
        .await?;
        
        Ok::<(), anyhow::Error>(())
    })?;
    
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to install CTRL+C signal handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    
    info!("🛑 Graceful shutdown initiated");
}

async fn background_worker(state: AppState, worker_id: usize) {
    let base_interval = Duration::from_millis(1000); // More aggressive for 100k users
    let mut current_interval = base_interval;
    let mut consecutive_empty = 0;
    const MAX_EMPTY_RUNS: u32 = 3; // Faster adaptation
    
    info!("🔧 Background worker {} started with high-concurrency mode", worker_id);
    
    loop {
        tokio::time::sleep(current_interval).await;
        
        // Estimate workload with worker-specific shard
        let estimated_dirty = match state.redis_service.estimate_dirty_count().await {
            Ok(count) => count / 4, // Distribute among workers
            Err(e) => {
                warn!("Worker {}: Failed to estimate dirty count: {}", worker_id, e);
                0
            }
        };
        
        if estimated_dirty == 0 {
            consecutive_empty += 1;
            current_interval = std::cmp::min(
                Duration::from_secs(10),
                base_interval * 2_u32.pow(consecutive_empty.min(2))
            );
            continue;
        }
        
        // Aggressive batch sizes for 100k concurrent users
        let batch_size = match estimated_dirty {
            0..=100 => 200,
            101..=500 => 1000,
            501..=2000 => 2500,
            _ => 5000,
        };
        
        let flush_start = std::time::Instant::now();
        let flush_future = flush_dirty_users(&state, batch_size, worker_id);
        let timeout_duration = Duration::from_secs(30); // Increased timeout for large batches
        
        match tokio::time::timeout(timeout_duration, flush_future).await {
            Ok(Ok(count)) => {
                let flush_duration = flush_start.elapsed();
                
             
                if count > 0 {
                    info!("Worker {}: Flushed {} users in {}ms", 
                        worker_id, count, flush_duration.as_millis());
                    consecutive_empty = 0;
                    current_interval = base_interval;
                } else {
                    consecutive_empty += 1;
                }
            }
            Ok(Err(e)) => {
                error!("Worker {}: Flush operation failed: {}", worker_id, e);
                consecutive_empty = 0;
                current_interval = Duration::from_secs(5); // Quick retry for errors
            }
            Err(_) => {
                error!("Worker {}: Flush operation timed out after {:?}", worker_id, timeout_duration);
                consecutive_empty = 0;
                current_interval = Duration::from_secs(3); // Aggressive retry
            }
        }
        
        // Adaptive interval for high concurrency
        if consecutive_empty >= MAX_EMPTY_RUNS {
            current_interval = Duration::from_secs(5); // Stay responsive even when idle
        }
    }
}

async fn flush_dirty_users(state: &AppState, batch_size: usize, worker_id: usize) -> anyhow::Result<usize> {
    // Get dirty users with worker-specific batching
    let dirty_users = state.redis_service.get_dirty_users_batch(batch_size).await?;
    
    if dirty_users.is_empty() {
        return Ok(0);
    }
    
    // Highly parallel score fetching with optimal chunk sizes
    let chunk_size = std::cmp::min(100, dirty_users.len()); // Larger chunks for better throughput
    let score_futures: Vec<_> = dirty_users
        .chunks(chunk_size)
        .enumerate()
        .map(|(chunk_id, chunk)| {
            let redis_service = state.redis_service.clone();
            let chunk_vec = chunk.to_vec();
            tokio::spawn(async move {
                let result = redis_service.get_scores_batch(&chunk_vec).await;
                (chunk_id, result)
            })
        })
        .collect();
    
    // Collect results with enhanced error handling
    let mut all_updates = Vec::new();
    let mut failed_chunks = 0;
    
    for future in score_futures {
        match future.await {
            Ok((chunk_id, Ok(updates))) => all_updates.extend(updates),
            Ok((chunk_id, Err(e))) => {
                warn!("Worker {}: Batch {} score fetch failed: {}", worker_id, chunk_id, e);
                failed_chunks += 1;
            }
            Err(e) => {
                warn!("Worker {}: Score fetch task panicked: {}", worker_id, e);
                failed_chunks += 1;
            }
        }
    }
    
    if all_updates.is_empty() {
        return Ok(0);
    }
    
    // High-throughput database operations with ScyllaDB
    let db_chunk_size = std::cmp::min(1000, all_updates.len()); // Larger chunks for ScyllaDB
    let mut total_processed = 0;
    
    // Process chunks in parallel for maximum throughput
    let db_futures: Vec<_> = all_updates
        .chunks(db_chunk_size)
        .enumerate()
        .map(|(chunk_id, chunk)| {
            let scylla_service = state.scylla_service.clone();
            let redis_service = state.redis_service.clone();
            let chunk_vec = chunk.to_vec();
            let worker_id = worker_id;
            
            tokio::spawn(async move {
                let mut retry_count = 0;
                const MAX_RETRIES: u32 = 2; // Reduced retries for faster processing
                
                loop {
                    match scylla_service.bulk_upsert_scores(&chunk_vec).await {
                        Ok(_) => {
                            // Clear successfully processed scores
                            let user_ids: Vec<_> = chunk_vec.iter().map(|u| u.user_id).collect();
                            if let Err(e) = redis_service.clear_scores_batch(&user_ids).await {
                                warn!("Worker {}: Failed to clear scores batch {}: {}", worker_id, chunk_id, e);
                            }
                            return Ok(chunk_vec.len());
                        }
                        Err(e) => {
                            retry_count += 1;
                            if retry_count >= MAX_RETRIES {
                                error!("Worker {}: ScyllaDB write failed after {} retries for chunk {}: {}", 
                                    worker_id, MAX_RETRIES, chunk_id, e);
                                
                                // Move failed batch to DLQ
                                if let Err(dlq_err) = redis_service.move_to_dlq(&chunk_vec).await {
                                    error!("Worker {}: Failed to move chunk {} to DLQ: {}", worker_id, chunk_id, dlq_err);
                                } else {
                                    warn!("Worker {}: Moved {} updates from chunk {} to DLQ", 
                                        worker_id, chunk_vec.len(), chunk_id);
                                }
                                return Err(e);
                            }
                            
                            // Exponential backoff with jitter for retries
                            let base_delay = Duration::from_millis(50 * 2_u64.pow(retry_count));
                            let jitter = Duration::from_millis(fastrand::u64(0..=25));
                            tokio::time::sleep(base_delay + jitter).await;
                            
                            warn!("Worker {}: ScyllaDB write retry {} for chunk {} ({} updates)", 
                                worker_id, retry_count, chunk_id, chunk_vec.len());
                        }
                    }
                }
            })
        })
        .collect();
    
    // Wait for all database operations to complete
    let db_results = futures::future::join_all(db_futures).await;
    
    for (chunk_id, result) in db_results.into_iter().enumerate() {
        match result {
            Ok(Ok(processed)) => total_processed += processed,
            Ok(Err(e)) => warn!("Worker {}: Database chunk {} failed: {}", worker_id, chunk_id, e),
            Err(e) => warn!("Worker {}: Database task {} panicked: {}", worker_id, chunk_id, e),
        }
    }
    
    Ok(total_processed)
}






async fn health_monitor(state: AppState) {
    let mut interval = tokio::time::interval(Duration::from_secs(60));
    
    loop {
        interval.tick().await;
        
        // Check Redis health
        match state.redis_service.health_check().await {
            Ok(redis_health) => {
                if redis_health.response_time_ms > 100 {
                    warn!("⚠️  Redis response time high: {}ms", redis_health.response_time_ms);
                }
            }
            Err(e) => error!("❌ Redis health check failed: {}", e),
        }
        
        // Check ScyllaDB health
        match state.scylla_service.health_check().await {
            Ok(scylla_health) => {
                if scylla_health.response_time_ms > 50 {
                    warn!("⚠️  ScyllaDB response time high: {}ms", scylla_health.response_time_ms);
                }
            }
            Err(e) => error!("❌ ScyllaDB health check failed: {}", e),
        }
        
        // Check DLQ size
        match state.redis_service.get_dlq_size().await {
            Ok(dlq_size) => {
                if dlq_size > 10000 {
                    error!("🚨 DLQ size critical: {} items", dlq_size);
                } else if dlq_size > 1000 {
                    warn!("⚠️  DLQ size high: {} items", dlq_size);
                }
            }
            Err(e) => warn!("Failed to check DLQ size: {}", e),
        }
    }
}