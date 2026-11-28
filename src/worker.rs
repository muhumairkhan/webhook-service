use chrono::{Duration as ChronoDuration, Utc};
use hmac::{Hmac, Mac};
use reqwest::Client;
use sha2::Sha256;
use sqlx::{FromRow, PgPool};
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

#[derive(FromRow)]
struct PendingJob {
    id: Uuid,
    event_type: String,
    payload: serde_json::Value,
    attempts: i32,
    max_attempts: i32,
    target_url: String,
    secret: String,
}

pub fn sign_payload(secret: &str, timestamp: i64, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key size");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

pub async fn run_worker(db: PgPool) {
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("Failed to build HTTP client");

    loop {
        if let Err(e) = process_batch(&db, &client).await {
            error!("Worker batch error: {:?}", e);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

pub async fn process_batch(db: &PgPool, client: &Client) -> anyhow::Result<usize> {
    let mut tx = db.begin().await?;

    let jobs = sqlx::query_as::<_, PendingJob>(
        "SELECT d.id, d.event_type, d.payload, d.attempts, d.max_attempts,
                s.target_url, s.secret
         FROM deliveries d
         JOIN subscriptions s ON d.subscription_id = s.id
         WHERE d.status = 'pending' AND d.next_attempt_at <= NOW()
         ORDER BY d.next_attempt_at ASC
         LIMIT 20
         FOR UPDATE OF d SKIP LOCKED",
    )
    .fetch_all(&mut *tx)
    .await?;

    let count = jobs.len();

    for job in jobs {
        let body = serde_json::to_vec(&job.payload)?;
        let timestamp = Utc::now().timestamp();
        let signature = sign_payload(&job.secret, timestamp, &body);

        let res = client
            .post(&job.target_url)
            .header("Content-Type", "application/json")
            .header("X-Webhook-Event", &job.event_type)
            .header("X-Webhook-Timestamp", timestamp.to_string())
            .header("X-Webhook-Signature", format!("sha256={}", signature))
            .body(body)
            .send()
            .await;

        let new_attempts = job.attempts + 1;

        match res {
            Ok(resp) if resp.status().is_success() => {
                sqlx::query(
                    "UPDATE deliveries
                     SET status = 'delivered', attempts = $1, last_error = NULL
                     WHERE id = $2",
                )
                .bind(new_attempts)
                .bind(job.id)
                .execute(&mut *tx)
                .await?;
                info!("Delivered webhook {}", job.id);
            }
            other => {
                let err_msg = match other {
                    Ok(r) => format!("HTTP {}", r.status()),
                    Err(e) => e.to_string(),
                };

                if new_attempts >= job.max_attempts {
                    sqlx::query(
                        "UPDATE deliveries
                         SET status = 'failed', attempts = $1, last_error = $2
                         WHERE id = $3",
                    )
                    .bind(new_attempts)
                    .bind(&err_msg)
                    .bind(job.id)
                    .execute(&mut *tx)
                    .await?;
                    warn!("Webhook {} permanently failed: {}", job.id, err_msg);
                } else {
                    // Exponential backoff: 2^attempts seconds (2s, 4s, 8s, 16s...)
                    let backoff_secs = 2_i64.pow(new_attempts as u32);
                    let next_try = Utc::now() + ChronoDuration::seconds(backoff_secs);

                    sqlx::query(
                        "UPDATE deliveries
                         SET attempts = $1, next_attempt_at = $2, last_error = $3
                         WHERE id = $4",
                    )
                    .bind(new_attempts)
                    .bind(next_try)
                    .bind(&err_msg)
                    .bind(job.id)
                    .execute(&mut *tx)
                    .await?;
                }
            }
        }
    }

    tx.commit().await?;
    Ok(count)
}
