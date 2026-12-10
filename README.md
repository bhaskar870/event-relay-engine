# Event Relay Engine

A fault-tolerant webhook ingestion and asynchronous delivery service built with **FastAPI**, **PostgreSQL**, and **Python**. Designed to ensure at-least-once delivery, prevent duplicate event ingestion, cryptographically sign outbound payloads, and handle downstream outages gracefully with exponential backoff.

---

## Architecture Overview

```text
  Producer Client
        │
        │  POST /events/{endpoint_id}
        │  Header: Idempotency-Key
        ▼
┌───────────────────┐       Atomic Insert        ┌─────────────────────┐
│   FastAPI Server  │ ─────────────────────────► │     PostgreSQL      │
│     (main.py)     │  ON CONFLICT DO NOTHING    │  - endpoints        │
└───────────────────┘                            │  - events           │
                                                 │  - delivery_attempts│
                                                 └──────────┬──────────┘
                                                            │
                                          Poll Due Events   │
                                     (FOR UPDATE SKIP LOCKED)
                                                            ▼
┌───────────────────┐    POST + HMAC-SHA256      ┌─────────────────────┐
│  Target Webhook   │ ◄───────────────────────── │  Background Worker  │
│  Endpoint (HTTPS) │    X-Relay-Signature       │     (worker.py)     │
└───────────────────┘                            └─────────────────────┘
```

---

## Key Engineering Features

* **Atomic Idempotency (`ON CONFLICT DO NOTHING`):** Protects against duplicate network retries by enforcing a composite `UNIQUE (endpoint_id, idempotency_key)` constraint in PostgreSQL, returning the original event record without double-processing.
* **Concurrency-Safe Worker Queue (`FOR UPDATE SKIP LOCKED`):** Allows multiple background worker instances to poll due events concurrently without locking contention or duplicate deliveries.
* **Cryptographic Payload Signing (`HMAC-SHA256`):** Signs the exact serialized JSON payload with each endpoint's 32-byte secret key and attaches `X-Relay-Signature: sha256=<digest>` so receivers can verify authenticity.
* **Exponential Backoff & Dead-Letter State:** Automatically retries transient `5xx` or network failures with increasing delays (`10s` -> `30s`) before transitioning exhausted events to `failed`.
* **Observability & Manual Replay:** Exposes `GET /events/{event_id}` for full attempt audit logs and `POST /events/{event_id}/retry` to safely replay failed events.

---

## Project Structure

```text
event-relay-engine/
├── main.py             # FastAPI ingestion, inspection, and replay endpoints
├── worker.py           # Asynchronous polling worker with HMAC signing & backoff retries
├── receiver.py         # Mock webhook consumer demonstrating HMAC signature verification
├── schema.sql          # PostgreSQL tables, constraints, and composite indexes
├── requirements.txt    # Pinned Python dependencies
├── .env.example        # Environment variable template
└── .gitignore          # Excludes .env, venv/, and __pycache__/
```

---

## Local Setup & Running

### 1. Database Setup (PostgreSQL)
Create the database and load the schema:
```bash
psql -U postgres -c "CREATE DATABASE event_relay;"
psql -U postgres -d event_relay -f schema.sql
```

### 2. Python Environment & Configuration
```bash
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Copy `.env.example` to `.env` and fill in your local PostgreSQL credentials:
```env
DB_NAME=event_relay
DB_USER=postgres
DB_PASSWORD=your_postgres_password
DB_HOST=localhost
DB_PORT=5432
```

### 3. Run the API Server and Worker
Start the FastAPI server (Terminal 1):
```bash
python -m uvicorn main:app --reload
```

Start the background delivery worker (Terminal 2):
```bash
python worker.py
```

Open interactive API documentation at **`http://127.0.0.1:8000/docs`**.

---

## API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/endpoints` | Register a destination `target_url` and generate a 32-byte hex `secret_key` |
| `POST` | `/events/{endpoint_id}` | Ingest an event idempotently using the `Idempotency-Key` header |
| `GET` | `/events/{event_id}` | Inspect event status and chronological `delivery_attempts` audit logs |
| `POST` | `/events/{event_id}/retry` | Reset a `failed` event back to `pending` for immediate replay |