# Distributed Shelter Needs Board (Gaza)

A fault-tolerant distributed system built with **Python, FastAPI, PostgreSQL, RabbitMQ, Docker Compose, and Toxiproxy**. Displacement shelters report daily needs using lightweight messages and safe idempotent retries, while relief organizations subscribe to categories and claim needs without double-covering.

## Architecture & Services
- **shelter-gateway (`:8000`)**: Public REST API gateway (`/docs`), applies timeouts (`2.0s`) and retries with exponential backoff (`tenacity`), and forwards `Idempotency-Key`.
- **needs-board (`:8011-8015` host / `:8001` internal)**: Stateless service backed by PostgreSQL; enforces idempotent creation (`pg_advisory_xact_lock`), prevents double-claiming (`409 Conflict`), and publishes events to RabbitMQ.
- **notification-service (`:8002`)**: Stateless service managing subscriptions and asynchronously consuming `need.created` events from RabbitMQ (`needs_events`).
- **toxiproxy (`:8474` / `:18001`)**: Network fault-injection proxy between `shelter-gateway` and `needs-board`.

## How to Run
```powershell
docker compose up --build
```
- Swagger UI (`/docs`): `http://localhost:8000/docs`
- RabbitMQ Management Dashboard: `http://localhost:15672` (`guest` / `guest`)

## Scaling & Failure Tests
1. **Stateless Scaling (2 Replicas):**
   ```powershell
   docker compose up --scale needs-board=2
   ```
2. **Concurrent Claim Conflict Test:**
   ```powershell
   python tests/test_conflict.py
   ```
3. **Latency & Benchmark Test (`p50` / `p95`):**
   ```powershell
   python tests/run_benchmarks.py
   ```
4. **Container Stop Failure Test:**
   ```powershell
   docker compose stop notification-service
   # Create needs via /docs -> still succeeds (201), events wait in RabbitMQ
   docker compose start notification-service
   # Check GET /notifications -> queued notifications are delivered
   ```