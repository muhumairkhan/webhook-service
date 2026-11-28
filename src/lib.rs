use axum::{
    error_handling::HandleErrorLayer,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    BoxError, Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use std::time::Duration;
use tower::{buffer::BufferLayer, limit::RateLimitLayer, timeout::TimeoutLayer, ServiceBuilder};
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub api_token: String,
}

#[derive(Deserialize)]
pub struct CreateSubscriptionReq {
    pub target_url: String,
    pub secret: String,
    pub event_type: String,
}

#[derive(Serialize, FromRow)]
pub struct Subscription {
    pub id: Uuid,
    pub target_url: String,
    pub event_type: String,
}

#[derive(Deserialize)]
pub struct IngestEventReq {
    pub event_type: String,
    pub payload: serde_json::Value,
}

#[derive(Serialize, FromRow)]
pub struct Delivery {
    pub id: Uuid,
    pub subscription_id: Uuid,
    pub event_type: String,
    pub status: String,
    pub attempts: i32,
    pub last_error: Option<String>,
}

pub fn create_router(state: AppState) -> Router {
    let protected_routes = Router::new()
        .route("/subscriptions", post(create_subscription))
        .route("/events", post(ingest_event))
        .route("/deliveries/:id", get(get_delivery))
        .layer(middleware::from_fn_with_state(state.clone(), auth_middleware));

    Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .merge(protected_routes)
        .layer(
            ServiceBuilder::new()
                .layer(HandleErrorLayer::new(|err: BoxError| async move {
                    if err.is::<tower::timeout::error::Elapsed>() {
                        (StatusCode::REQUEST_TIMEOUT, "Request timed out")
                    } else {
                        (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded")
                    }
                }))
                .layer(BufferLayer::new(1024))
                .layer(RateLimitLayer::new(100, Duration::from_secs(1)))
                .layer(TimeoutLayer::new(Duration::from_secs(10))),
        )
        .with_state(state)
}

async fn auth_middleware(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: axum::extract::Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let auth_header = headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let expected = format!("Bearer {}", state.api_token);
    if auth_header != expected {
        return Err(StatusCode::UNAUTHORIZED);
    }

    Ok(next.run(request).await)
}

async fn create_subscription(
    State(state): State<AppState>,
    Json(req): Json<CreateSubscriptionReq>,
) -> Result<(StatusCode, Json<Subscription>), StatusCode> {
    let id = Uuid::new_v4();
    let sub = sqlx::query_as::<_, Subscription>(
        "INSERT INTO subscriptions (id, target_url, secret, event_type)
         VALUES ($1, $2, $3, $4)
         RETURNING id, target_url, event_type",
    )
    .bind(id)
    .bind(&req.target_url)
    .bind(&req.secret)
    .bind(&req.event_type)
    .fetch_one(&state.db)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok((StatusCode::CREATED, Json(sub)))
}

async fn ingest_event(
    State(state): State<AppState>,
    Json(req): Json<IngestEventReq>,
) -> Result<impl IntoResponse, StatusCode> {
    let subs: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT id FROM subscriptions WHERE event_type = $1",
    )
    .bind(&req.event_type)
    .fetch_all(&state.db)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut delivery_ids = Vec::with_capacity(subs.len());

    for (sub_id,) in subs {
        let delivery_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO deliveries (id, subscription_id, event_type, payload, next_attempt_at)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(delivery_id)
        .bind(sub_id)
        .bind(&req.event_type)
        .bind(&req.payload)
        .bind(Utc::now())
        .execute(&state.db)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        delivery_ids.push(delivery_id);
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "queued_deliveries": delivery_ids })),
    ))
}

async fn get_delivery(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<Delivery>, StatusCode> {
    let delivery = sqlx::query_as::<_, Delivery>(
        "SELECT id, subscription_id, event_type, status, attempts, last_error
         FROM deliveries WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&state.db)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(delivery))
}
