use axum::{
    extract::{ State},
    http::{HeaderMap, StatusCode},
    response::Json,
};
use serde::{Deserialize, Serialize};
use tracing::{info, warn, error};


use crate::{AppState, models::TapEventLog};

#[derive(Debug, Deserialize)]
pub struct TapBatchRequest {
    pub taps: Vec<TapEvent>,
    pub timestamp: i64,
}

#[derive(Debug, Deserialize)]
pub struct TapEvent {
    pub count: i32,
    pub energy_cost: i32,
}

#[derive(Debug, Serialize)]
pub struct TapBatchResponse {
    pub success: bool,
    pub processed_taps: u32,
    pub current_score: i64,
    pub current_energy: i32,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: String,
    pub timestamp: i64,
    pub services: ServiceHealth,
    pub metrics: SystemMetrics,
}

#[derive(Debug, Serialize)]
pub struct ServiceHealth {
    pub redis: bool,
    pub scylla: bool,
    pub redis_response_time_ms: u64,
    pub scylla_response_time_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct SystemMetrics {
    pub active_connections: u64,
    pub total_requests: u64,
    pub tap_events_processed: u64,
    pub database_writes: u64,
    pub redis_operations: u64,
}


use crate::errors::AppError;

fn extract_user_id_from_headers(headers: &HeaderMap) -> Result<i64, AppError> {
    if let Some(user_id_header) = headers.get("x-user-id") {
        if let Ok(user_id_str) = user_id_header.to_str() {
            if let Ok(user_id) = user_id_str.parse::<i64>() {
                return Ok(user_id);
            }
        }
    }

    Err(AppError::Authentication("Missing or invalid x-user-id".into()))
}


// High-performance tap batch handler optimized for 100k concurrent users
pub async fn handle_tap_batch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<TapBatchRequest>,
) -> Result<Json<TapBatchResponse>, StatusCode> {
    let start_time = std::time::Instant::now();
    
    // Extract user ID from headers (already validated by middleware)
    let user_id = match extract_user_id_from_headers(&headers) {
        Ok(id) => id,
        Err(_) => return Err(StatusCode::UNAUTHORIZED),
    };
    
    // Validate request
    if request.taps.is_empty() || request.taps.len() > 50 {
        return Ok(Json(TapBatchResponse {
            success: false,
            processed_taps: 0,
            current_score: 0,
            current_energy: 1000,
            message: "Invalid tap batch size".to_string(),
        }));
    }
    
    // Calculate total taps and energy cost
    let total_taps: i32 = request.taps.iter().map(|t| t.count).sum();
    let total_energy_cost: i32 = request.taps.iter().map(|t| t.energy_cost).sum();
    
    if total_taps <= 0 || total_taps > 1000 {
        return Ok(Json(TapBatchResponse {
            success: false,
            processed_taps: 0,
            current_score: 0,
            current_energy: 1000,
            message: "Invalid tap count".to_string(),
        }));
    }
    
    // Process taps asynchronously for better performance
    let (score_result, energy_result, log_result) = tokio::join!(
        // Update score in Redis
        process_score_update(&state, user_id, total_taps as i64),
        // Update energy in Redis
        process_energy_update(&state, user_id, -total_energy_cost),
        // Log tap event (fire and forget for performance)
        log_tap_event_async(&state, user_id, total_taps, request.timestamp)
    );
    
    // Handle results
    let current_score = score_result.unwrap_or(0);
    let current_energy = energy_result.unwrap_or(1000);
    
    if let Err(e) = log_result {
        warn!("Failed to log tap event for user {}: {}", user_id, e);
    }
    
    // Update metrics
    let mut metrics = state.metrics.write().await;
    metrics.tap_events_processed += total_taps as u64;
    metrics.redis_operations += 3; // score update, energy update, dirty user tracking

    let processing_time = start_time.elapsed();
    if processing_time.as_millis() > 100 {
        warn!("Slow tap processing for user {}: {}ms", user_id, processing_time.as_millis());
    }
    
    Ok(Json(TapBatchResponse {
        success: true,
        processed_taps: total_taps as u32,
        current_score,
        current_energy,
        message: format!("Processed {} taps successfully", total_taps),
    }))
}

async fn process_score_update(state: &AppState, user_id: i64, score_increment: i64) -> Result<i64, anyhow::Error> {
    // Process tap batch with optimized Redis operations
    let batch = vec![(user_id, score_increment)];
    state.redis_service.process_tap_batch_optimized(batch).await?;
    
    // Get updated score
    let score = state.redis_service.get_user_score(user_id).await?;
    Ok(score)
}

async fn process_energy_update(state: &AppState, user_id: i64, energy_delta: i32) -> Result<i32, anyhow::Error> {
    let energy = state.redis_service.update_user_energy(user_id, energy_delta).await?;
    Ok(energy)
}

async fn log_tap_event_async(state: &AppState, user_id: i64, tap_count: i32, timestamp: i64) -> Result<(), anyhow::Error> {
    // Create tap event log
    let event_time = chrono::DateTime::from_timestamp(timestamp, 0)
        .unwrap_or_else(chrono::Utc::now);
    
    let tap_log = TapEventLog {
        event_time,
        user_id,
        tap_count,
    };
    
    // Log asynchronously to ScyllaDB (non-blocking for better performance)
    tokio::spawn({
        let scylla_service = state.scylla_service.clone();
        let tap_log = tap_log;
        
        async move {
            if let Err(e) = scylla_service.log_tap_event(&tap_log).await {
                error!("Failed to log tap event to ScyllaDB: {}", e);
            }
        }
    });
    
    Ok(())
}

// Comprehensive health check endpoint
pub async fn health_check(State(state): State<AppState>) -> Result<Json<HealthResponse>, StatusCode> {
    let start_time = std::time::Instant::now();
    
    // Parallel health checks for better performance
    let (redis_health, scylla_health) = tokio::join!(
        state.redis_service.health_check(),
        state.scylla_service.health_check()
    );
    
    let (redis_ok, redis_time) = match redis_health {
        Ok(health) => (health.is_healthy, health.response_time_ms),
        Err(_) => (false, 0),
    };
    
    let (scylla_ok, scylla_time) = match scylla_health {
        Ok(health) => (health.is_healthy, health.response_time_ms),
        Err(_) => (false, 0),
    };
    
    // Get current metrics
    let metrics_guard = state.metrics.read().await;

    let metrics = SystemMetrics {
        active_connections: metrics_guard.active_connections,
        total_requests: metrics_guard.total_requests,
        tap_events_processed: metrics_guard.tap_events_processed,
        database_writes: metrics_guard.database_writes,
        redis_operations: metrics_guard.redis_operations,
    };

    
    let overall_healthy = redis_ok && scylla_ok;
    let status = if overall_healthy { "healthy" } else { "unhealthy" };
    
    let health_check_time = start_time.elapsed();
    info!("Health check completed in {}ms - Redis: {}ms, ScyllaDB: {}ms", 
        health_check_time.as_millis(), redis_time, scylla_time);
    
    let response = HealthResponse {
        status: status.to_string(),
        timestamp: chrono::Utc::now().timestamp(),
        services: ServiceHealth {
            redis: redis_ok,
            scylla: scylla_ok,
            redis_response_time_ms: redis_time,
            scylla_response_time_ms: scylla_time,
        },
        metrics,
    };
    
    if overall_healthy {
        Ok(Json(response))
    } else {
        Err(StatusCode::SERVICE_UNAVAILABLE)
    }
}

// Metrics endpoint for monitoring
pub async fn get_metrics(State(state): State<AppState>) -> Result<Json<SystemMetrics>, StatusCode> {
    let metrics_guard = state.metrics.read().await;

    let metrics = SystemMetrics {
        active_connections: metrics_guard.active_connections,
        total_requests: metrics_guard.total_requests,
        tap_events_processed: metrics_guard.tap_events_processed,
        database_writes: metrics_guard.database_writes,
        redis_operations: metrics_guard.redis_operations,
    };

    Ok(Json(metrics))
}

// Leaderboard endpoint with pagination