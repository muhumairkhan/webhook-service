use reqwest::Client;
use serde_json::json;
use sqlx::PgPool;
use tokio::net::TcpListener;
use webhook_service::{create_router, worker::process_batch, AppState};
use wiremock::{
    matchers::{header_exists, method, path},
    Mock, MockServer, ResponseTemplate,
};

#[sqlx::test]
async fn test_webhook_delivery_and_retry(db: PgPool) {
    // 1. Start mock subscriber server
    let mock_server = MockServer::start().await;

    // First attempt returns 500, second returns 200
    Mock::given(method("POST"))
        .and(path("/hook"))
        .and(header_exists("X-Webhook-Signature"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/hook"))
        .and(header_exists("X-Webhook-Signature"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock_server)
        .await;

    // 2. Boot API server on random local port
    let state = AppState {
        db: db.clone(),
        api_token: "test-token".into(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, create_router(state)).await.unwrap();
    });

    let client = Client::new();
    let base_url = format!("http://{}", addr);

    // 3. Reject unauthorized request
    let unauth = client
        .post(format!("{}/events", base_url))
        .json(&json!({"event_type": "order.created", "payload": {}}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // 4. Register subscription
    let sub_res = client
        .post(format!("{}/subscriptions", base_url))
        .bearer_auth("test-token")
        .json(&json!({
            "target_url": format!("{}/hook", mock_server.uri()),
            "secret": "whsec_12345",
            "event_type": "order.created"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sub_res.status(), 201);

    // 5. Ingest event
    let event_res = client
        .post(format!("{}/events", base_url))
        .bearer_auth("test-token")
        .json(&json!({
            "event_type": "order.created",
            "payload": { "order_id": 42 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(event_res.status(), 202);
    let body: serde_json::Value = event_res.json().await.unwrap();
    let delivery_id = body["queued_deliveries"][0].as_str().unwrap();

    // 6. Run worker batch 1 -> fails with 500 and schedules backoff
    process_batch(&db, &client).await.unwrap();

    let status_res: serde_json::Value = client
        .get(format!("{}/deliveries/{}", base_url, delivery_id))
        .bearer_auth("test-token")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status_res["status"], "pending");
    assert_eq!(status_res["attempts"], 1);

    // Fast-forward next_attempt_at so we don't wait 2s in CI
    sqlx::query("UPDATE deliveries SET next_attempt_at = NOW()")
        .execute(&db)
        .await
        .unwrap();

    // 7. Run worker batch 2 -> succeeds with 200
    process_batch(&db, &client).await.unwrap();

    let final_res: serde_json::Value = client
        .get(format!("{}/deliveries/{}", base_url, delivery_id))
        .bearer_auth("test-token")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(final_res["status"], "delivered");
    assert_eq!(final_res["attempts"], 2);
}
