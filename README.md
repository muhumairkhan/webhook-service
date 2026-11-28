# Reliable Webhook Delivery Service

An event-ingestion and webhook delivery service built in Rust using **Axum**, **Tower**, **SQLx**, and **PostgreSQL**.

## Features

- **Event Ingestion & Subscription API**: Register webhook subscribers for specific event types and ingest JSON payloads asynchronously.
- **Reliable Background Worker**: Polls pending deliveries concurrently using PostgreSQL `FOR UPDATE SKIP LOCKED` to avoid duplicate dispatches across worker instances.
- **HMAC-SHA256 Payload Signing**: Signs every outgoing request (`X-Webhook-Signature: sha256=<hex>`) using the subscriber's secret and timestamp (`X-Webhook-Timestamp`) to prevent replay attacks and verify authenticity.
- **Exponential Backoff Retries**: Automatically retries failed deliveries (`2^attempts` seconds backoff) up to `max_attempts` before marking a delivery as `failed`.
- **Tower Middleware Stack**: Includes Bearer token authentication, request rate limiting (`100 req/s`), buffering, and global request timeouts (`10s`).
- **Docker & CI Ready**: Ships with a multi-stage `Dockerfile`, `docker-compose.yml`, integration tests powered by `wiremock` and `#[sqlx::test]`, and a GitHub Actions workflow.

---

## Architecture

```text
+-------------+       POST /events        +------------------+
|  Producer   | ------------------------> |   Axum HTTP API  |
+-------------+                           |  (Tower Layers)  |
                                          +--------+---------+
                                                   | Insert pending deliveries
                                                   v
+-------------+   HMAC Signed POST        +------------------+
| Subscriber  | <------------------------ | Background Worker|
|  Endpoint   |   (Exponential Backoff)   | (SKIP LOCKED)    |
+-------------+                           +------------------+
                                                   ^
                                                   | Poll due jobs
                                          +--------+---------+
                                          |    PostgreSQL    |
                                          +------------------+
```

---

## Getting Started

### Run with Docker Compose

```bash
docker compose up --build
```

The API will be available at `http://localhost:3000` with default bearer token `secret-dev-token`.

### Run Locally

1. Start a PostgreSQL instance and set environment variables:
   ```bash
   export DATABASE_URL="postgres://postgres:postgres@localhost:5432/webhooks"
   export API_TOKEN="secret-dev-token"
   ```
2. Run the server (migrations apply automatically on startup):
   ```bash
   cargo run
   ```

---

## API Usage

### 1. Health Check

```bash
curl -i http://localhost:3000/health
```

### 2. Create a Subscription

```bash
curl -X POST http://localhost:3000/subscriptions \
  -H "Authorization: Bearer secret-dev-token" \
  -H "Content-Type: application/json" \
  -d '{
    "target_url": "https://webhook.site/your-unique-id",
    "secret": "whsec_super_secret_key",
    "event_type": "order.created"
  }'
```

### 3. Ingest an Event

```bash
curl -X POST http://localhost:3000/events \
  -H "Authorization: Bearer secret-dev-token" \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "order.created",
    "payload": {
      "order_id": 1001,
      "amount": 4999,
      "currency": "USD"
    }
  }'
```

### 4. Inspect Delivery Status

```bash
curl http://localhost:3000/deliveries/<DELIVERY_UUID> \
  -H "Authorization: Bearer secret-dev-token"
```

---

## Verifying Webhook Signatures

Each outgoing webhook includes the following headers:

- `X-Webhook-Event`: The event type (e.g., `order.created`)
- `X-Webhook-Timestamp`: Unix timestamp (seconds) when the attempt was signed
- `X-Webhook-Signature`: `sha256=<hmac_hex>`

To verify on the receiving server:

1. Concatenate `<X-Webhook-Timestamp>.<raw_request_body>`.
2. Compute the HMAC-SHA256 digest using your subscription `secret`.
3. Compare the hex-encoded result with the value in `X-Webhook-Signature` using a constant-time comparison.

---

## Running Integration Tests

Ensure `DATABASE_URL` points to a running PostgreSQL server, then run:

```bash
cargo test
```
