use sqlx::postgres::PgPoolOptions;
use std::env;
use tokio::net::TcpListener;
use tracing::info;
use webhook_service::{create_router, worker::run_worker, AppState};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let db_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/webhooks".to_string());
    let api_token = env::var("API_TOKEN").unwrap_or_else(|_| "secret-dev-token".to_string());

    let db = PgPoolOptions::new()
        .max_connections(10)
        .connect(&db_url)
        .await?;

    sqlx::migrate!("./migrations").run(&db).await?;

    // Spawn background delivery worker
    let worker_db = db.clone();
    tokio::spawn(async move {
        run_worker(worker_db).await;
    });

    let state = AppState { db, api_token };
    let app = create_router(state);

    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    info!("Listening on 0.0.0.0:3000");
    axum::serve(listener, app).await?;

    Ok(())
}
