# Distributed Shelter Needs Board (Gaza)

A fault-tolerant distributed microservices prototype built with **Python, FastAPI, PostgreSQL, RabbitMQ, Docker Compose, and Toxiproxy**. Displacement shelters submit lightweight daily need reports with idempotent retries, while humanitarian organizations subscribe to categories and claim needs with strict consistency.

**Group Members:**
- Hala Zuhair Zaid
- Fatma Khaled Awad
- Balsam Ebrahim Al baz

---

## Architecture Overview
- **`shelter-gateway` (`:8000`)**: Public stateless FastAPI gateway (`/docs`). Applies `2.0s` timeouts and `3` retries with exponential backoff (`tenacity`), and forwards `Idempotency-Key`.
- **`needs-board` (`:8011-8015` host / `:8001` internal)**: Stateless FastAPI service backed by PostgreSQL. Enforces idempotent writes (`pg_advisory_xact_lock`), prevents double-claiming (`409 Conflict`), and publishes `need.created` / `need.claimed` events to RabbitMQ.
- **`notification-service` (`:8002`)**: Stateless FastAPI service + background RabbitMQ consumer (`needs_events` durable queue) managing category subscriptions and storing alerts in PostgreSQL.
- **`toxiproxy` (`:8474` admin / `:18001` proxy)**: TCP fault-injection proxy between `shelter-gateway` and `needs-board`.
- **`postgres` (`:5432`) & `rabbitmq` (`:5672` / `:15672`)**: Shared persistent storage and durable message broker.

---
```mermaid
flowchart TB
    Clients["Clients: Shelters & Relief Orgs (REST/JSON)"]
    subgraph Docker["Docker Compose Network"]
        GW["shelter-gateway :8000 (Stateless)<br/>Timeouts + Retries"]
        TP["Toxiproxy :18001 / :8474<br/>Fault Injection"]
        NB["needs-board :8001 (Stateless, xN)<br/>Idempotency + Atomic Claim"]
        NS["notification-service :8002 (Stateless)<br/>Async Consumer"]
        RMQ[("RabbitMQ :5672 / :15672<br/>Queue: needs_events")]
        DB[("PostgreSQL :5432<br/>Shared State")]
    end
    Clients --> GW
    GW --> TP --> NB
    GW --> NS
    NB --> DB
    NS --> DB
    NB -. "need.created / need.claimed" .-> RMQ -.-> NS
```

## REST API Summary
| Service | Method & Path | Purpose | Status Codes |
| :--- | :--- | :--- | :--- |
| `shelter-gateway` | `POST /needs` | Submit shelter need (requires `Idempotency-Key` header) | `201`, `422`, `503` |
| `shelter-gateway` | `GET /needs` | List needs (optional `?status=&category=`) | `200`, `503` |
| `shelter-gateway` | `POST /needs/{need_id}/claim` | Atomically claim an `OPEN` need (`{org_id}`) | `200`, `404`, `409`, `503` |
| `shelter-gateway` | `POST /subscriptions` | Subscribe an organization to a category (`{org_id, category}`) | `201`, `503` |
| `shelter-gateway` | `GET /notifications` | Fetch generated alerts (optional `?org_id=`) | `200`, `503` |
| `needs-board` | `POST /needs`, `GET /needs`, `POST /needs/{id}/claim` | Core domain persistence, idempotency & atomic claim locking | `200`, `201`, `404`, `409` |
| `notification-service` | `POST /subscriptions`, `GET /notifications` | Subscription storage & alert retrieval | `200`, `201` |

*(Interactive Swagger docs for all endpoints: `http://localhost:8000/docs`)*

---

## How to Run the System
1. Make sure **Docker Desktop** is running.
2. Start all services with a single command:
   ```powershell
   docker compose up --build
   ```
3. Open:
   - **API Docs (`/docs`):** `http://localhost:8000/docs`
   - **RabbitMQ Management UI:** `http://localhost:15672` (`guest` / `guest`)

---

## Test Scenarios (Main Flow, Consistency & Fault Tolerance)

### 1. Main Scenario & Idempotency
1. Subscribe an organization via `POST /subscriptions`: `{"org_id": "Org-Alpha", "category": "water"}` → `201`.
2. Report a need via `POST /needs` with header `Idempotency-Key: req-001` → `201` (`id: 1`).
3. Retry `POST /needs` with the **same** `Idempotency-Key: req-001` → returns the exact same `id: 1` without creating a duplicate.
4. Check `GET /notifications` → alert delivered asynchronously via RabbitMQ (`200`).

### 2. Concurrency Conflict Prevention (`409 Conflict`)
```powershell
python tests/test_conflict.py
```
Fires two simultaneous `claim` requests (`Org-Alpha` and `Org-Beta`) on the same need; exactly one succeeds (`200`) and the other receives `409 Conflict`.

### 3. Stateless Horizontal Scaling (2 Replicas)
```powershell
docker compose up --scale needs-board=2
```
Runs two stateless `needs-board` containers sharing PostgreSQL state cleanly.

### 4. Container Failure Test (`notification-service` Stopped)
```powershell
docker compose stop notification-service
# POST /needs still succeeds (201); events queue safely in RabbitMQ (needs_events)
docker compose start notification-service
# GET /notifications shows queued alerts processed automatically upon recovery
```

### 5. Network Latency & Benchmarks (`Toxiproxy`, `p50` & `p95`)
```powershell
python tests/run_benchmarks.py
```
Measures `p50` and `p95` latencies under Normal Load (`0 ms`), moderate latency (`+300 ms`), and severe latency (`+2500 ms` exceeding the `2.0 s` gateway timeout and triggering retries + `503`).