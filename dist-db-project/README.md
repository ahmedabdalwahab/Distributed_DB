# Distributed Ticket Booking System (CockroachDB v23.1 + HAProxy + Psycopg 3 + Locust)

A fault-tolerant **Ticket Booking System** built on a **3-node CockroachDB `v23.1.28` cluster** behind **HAProxy `3.4`**, with a **Flask + Psycopg 3 REST API** and **Locust** load testing.

## Architecture Overview

- **3 CockroachDB Nodes (`roach1`, `roach2`, `roach3`)** — Raft consensus (replication factor 3), survives any single-node failure.
- **HAProxy `3.4`** (`localhost:26257`) — round-robin load balancing with HTTP `/health?ready=1` checks; stats UI at `http://localhost:8404`.
- **Flask + Psycopg 3 API** (`http://localhost:5000`) — implements:
  - **Retry on failed serialization** (`SQLSTATE 40001` with exponential backoff + full jitter)
  - **Idempotent sends** (client-generated `booking_id` / `Idempotency-Key` + `ON CONFLICT (id) DO NOTHING`)
  - **Connection failover** (`psycopg_pool` health checks + automatic retry on dropped connections)
  - **No double-booking** (`SERIALIZABLE` transactions + partial unique index `idx_bookings_active_seat`)
- **Schema & ERD:** [db/schema.sql](db/schema.sql), [db/seed.sql](db/seed.sql), [docs/ERD.md](docs/ERD.md)

## Quick Start

### 1. Start the 3-node CockroachDB cluster + HAProxy
```powershell
cd dist-db-project
docker compose up -d
```

Useful cluster UIs:
- HAProxy Stats: `http://localhost:8404`
- CockroachDB Admin UIs: `http://localhost:8080` (`roach1`), `http://localhost:8081` (`roach2`), `http://localhost:8082` (`roach3`)

### 2. Install Python dependencies & initialize schema + seed data
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r app/requirements.txt
python scripts/init_db.py
```

### 3. Start the REST API
```powershell
python app/api.py
```
Verify health: `curl http://127.0.0.1:5000/health`

### 4. Run Load Testing with Locust
**Web UI mode** (open `http://127.0.0.1:8089`):
```powershell
locust -f loadtest/locustfile.py --host http://127.0.0.1:5000
```

**Headless mode** (30 concurrent users for 30 seconds):
```powershell
locust -f loadtest/locustfile.py --host http://127.0.0.1:5000 --headless -u 30 -r 5 -t 30s
```

### 5. Run Mandatory Stress Tests
```powershell
# Run both Concurrent Insertions + Live Node Failure stress tests
python scripts/stress_tests.py --test all

# Or run individually:
python scripts/stress_tests.py --test concurrent
python scripts/stress_tests.py --test failover
```

## Stop / Reset Cluster
```powershell
docker compose down      # stop containers, keep data
docker compose down -v   # stop containers and wipe all data
```
