# Distributed Ticket Booking System — Final Project Report

**Course:** Distributed Database Systems (Fall 2026)  
**Institution:** Faculty of Computers and Data Sciences, Alexandria University  
**Professor:** Dr. Hatem  
**Teaching Assistants:** Eng. Zeina Sherif, Eng. Aly Sewelam  
**Topic:** Ticket Booking System  
**Team Members:** _[Add Team Member Names & IDs Here]_  
**GitHub Repository:** _[Add Repository URL Here]_

---

## 1. Overview & System Architecture

This project implements a fault-tolerant **Distributed Ticket Booking System** built on a **3-node CockroachDB `v23.1.28` cluster** behind **HAProxy `3.4`**, exposed through a **Python Flask + Psycopg 3 REST API**, and validated using **Locust** and automated concurrency/failover stress tests.

### Architecture Components

```mermaid
flowchart LR
    Client["Clients / Locust Load Tester / Stress Tests"] --> API["Flask REST API (Python 3.13 + Psycopg 3 Pool)"]
    API --> HAProxy["HAProxy 3.4 (Port 26257 Round-Robin, /health?ready=1)"]
    HAProxy --> R1["roach1 (CockroachDB v23.1.28)"]
    HAProxy --> R2["roach2 (CockroachDB v23.1.28)"]
    HAProxy --> R3["roach3 (CockroachDB v23.1.28)"]
    R1 <-->|Raft Consensus| R2
    R2 <-->|Raft Consensus| R3
    R1 <-->|Raft Consensus| R3
```

- **Database Cluster (`roach1`, `roach2`, `roach3`):** 3 CockroachDB `v23.1.28` nodes running in Docker Compose with Raft consensus (default 3x replication), allowing the system to survive the loss of any single node while maintaining `SERIALIZABLE` isolation.
- **Load Balancer (`haproxy:3.4`):** Distributes SQL connections across all 3 database nodes via round-robin on port `26257`, runs HTTP readiness checks (`GET /health?ready=1` every 2s on each node's port `8080`), automatically ejects unhealthy nodes, and provides a live statistics dashboard on port `8404`.
- **Application Layer (`app/api.py` & `app/db.py`):** Thread-safe Flask REST API backed by `psycopg_pool.ConnectionPool` (`min_size=3`, `max_size=40`, `max_lifetime=30s`, `check=ConnectionPool.check_connection`). Short connection lifetimes ensure connections rotate evenly through HAProxy across all active nodes.

---

## 2. Distributed Database Schema & ERD

### Entity-Relationship Diagram (ERD)

```mermaid
erDiagram
    USERS ||--o{ BOOKINGS : "places"
    EVENTS ||--|{ SEATS : "contains"
    EVENTS ||--o{ BOOKINGS : "has"
    SEATS ||--o{ BOOKINGS : "reserved_by (max 1 CONFIRMED)"

    USERS {
        UUID id PK "DEFAULT gen_random_uuid()"
        STRING full_name "NOT NULL"
        STRING email UK "NOT NULL, UNIQUE"
        TIMESTAMPTZ created_at "DEFAULT now()"
    }

    EVENTS {
        UUID id PK "DEFAULT gen_random_uuid()"
        STRING title "NOT NULL"
        STRING venue "NOT NULL"
        TIMESTAMPTZ event_time "NOT NULL"
        INT4 total_seats "CHECK (> 0)"
        TIMESTAMPTZ created_at "DEFAULT now()"
    }

    SEATS {
        UUID id PK "DEFAULT gen_random_uuid()"
        UUID event_id FK "REFERENCES events(id)"
        STRING section "VIP / STANDARD"
        STRING seat_number "UNIQUE with event_id"
        INT4 price_cents "CHECK (>= 0)"
        STRING status "AVAILABLE | BOOKED"
    }

    BOOKINGS {
        UUID id PK "Client-generated UUID (Idempotency Key)"
        UUID user_id FK "REFERENCES users(id)"
        UUID event_id FK "REFERENCES events(id)"
        UUID seat_id FK "Partial UNIQUE WHERE status='CONFIRMED'"
        STRING status "CONFIRMED | CANCELLED"
        INT4 total_cents "CHECK (>= 0)"
        TIMESTAMPTZ created_at "DEFAULT now()"
        TIMESTAMPTZ updated_at "DEFAULT now()"
    }
```

### Why This Schema Is Suited for a Distributed Database

1. **UUID Primary Keys (`gen_random_uuid()`) Eliminate Write Hotspots:** CockroachDB partitions tables into lexicographically sorted Raft ranges. Using random UUIDs instead of sequential `SERIAL` integers spreads inserts uniformly across ranges and nodes rather than bottlenecking a single leaseholder node.
2. **Client-Generated Idempotency Key (`bookings.id`):** Clients generate a UUID (`booking_id` / `Idempotency-Key` header) before sending a booking request. Combining this primary key with `INSERT ... ON CONFLICT (id) DO NOTHING` guarantees that retries after serialization errors or ambiguous network drops never create duplicate bookings.
3. **Database-Enforced No-Double-Booking Invariant:** The partial unique index `idx_bookings_active_seat` (`CREATE UNIQUE INDEX ON bookings (seat_id) WHERE status = 'CONFIRMED'`) enforces at the storage/consensus layer that at most one confirmed booking can exist for any seat, while still permitting a seat to be re-booked after a cancellation.
4. **UUID-Led Covering Secondary Indexes:** `idx_seats_event_status (event_id, status) STORING (section, seat_number, price_cents)` and `idx_bookings_user_created (user_id, created_at DESC) STORING (...)` partition secondary index keys by high-cardinality UUIDs and avoid cross-node index-to-primary-table lookups.

---

## 3. Application & Fault-Tolerant Transaction Design

### REST API Endpoints

| Method & Path | Purpose | Fault-Tolerance / Distributed Behavior |
|---|---|---|
| `GET /health` | Cluster health & gateway node ID | Queries `crdb_internal.node_id()` and `crdb_internal.gossip_nodes` |
| `GET /metrics` | Live retry, failover & per-node hit counters | Proves cluster utilization and retry recovery |
| `GET / POST /users` | List or register users | Idempotent via `ON CONFLICT (email) DO NOTHING` |
| `GET / POST /events` | List events with live seat counts / create event | Atomic event + seat generation; idempotent by `event_id` |
| `GET /events/<id>/seats` | Browse `AVAILABLE` or `BOOKED` seats | Backed by covering index `idx_seats_event_status` |
| `POST /bookings` | Reserve a specific or auto-assigned seat | `SERIALIZABLE`, `FOR UPDATE SKIP LOCKED`, idempotent via `booking_id` |
| `POST /bookings/<id>/cancel` | Cancel booking and release seat | Atomic update + idempotent replay if already cancelled |

### Failed Transaction Handling

1. **Retry on Failed Serialization (`SQLSTATE 40001`):** Every database operation runs inside `run_transaction()` in `app/db.py`. When CockroachDB raises `psycopg.errors.SerializationFailure`, the transaction rolls back cleanly, sleeps using **exponential backoff with full jitter** (`min(2.0s, 0.05 * 2^attempt)`), and retries up to 8 times on a fresh transaction.
2. **Idempotent Sends:** `POST /bookings` checks for an existing `bookings.id` at the start of the transaction and uses `ON CONFLICT (id) DO NOTHING`. Replaying the exact same `booking_id` returns HTTP `200` with `"idempotent_replay": true` and the original booking record—zero duplicate rows or double charges.
3. **Connection Failover:** The `ConnectionPool` connects through HAProxy with `check=ConnectionPool.check_connection` and `max_lifetime=30s`. If a node dies mid-transaction (`OperationalError`, `InterfaceError`, `AdminShutdown`, `CrashShutdown`, `CannotConnectNow`, `QueryCanceled`, or `InternalError: context canceled`), `run_transaction()` immediately closes and discards the dead connection and retries on a healthy node routed by HAProxy.

---

## 4. Load Testing & Stress Test Verification

### 4.1 Locust Load Test (Multi-Node Utilization)

Using **Locust 2.48.0** (`loadtest/locustfile.py`), we simulated **20 concurrent users** (spawn rate `5 users/s` for `10s`) executing mixed reads (`GET /events`, `GET /events/:id/seats`), concurrent bookings (`POST /bookings`), 20% intentional idempotent replays, cancellations (`POST /bookings/:id/cancel`), and concurrent user insertions (`POST /users`).

| Endpoint | Requests | Failures | Avg (ms) | Median (ms) | RPS |
|---|---:|---:|---:|---:|---:|
| `GET /events` | 97 | 0 (0.00%) | 181 | 95 | 10.11 |
| `GET /events/:id/seats` | 62 | 0 (0.00%) | 106 | 44 | 6.46 |
| `POST /bookings` | 151 | 0 (0.00%) | 147 | 100 | 15.74 |
| `POST /bookings (idempotent replay)` | 27 | 0 (0.00%) | 56 | 48 | 2.81 |
| `POST /bookings/:id/cancel` | 49 | 0 (0.00%) | 95 | 71 | 5.11 |
| `POST /users (concurrent insert)` | 28 | 0 (0.00%) | 85 | 57 | 2.92 |
| **Aggregated Total** | **414** | **0 (0.00%)** | **132** | **80** | **43.14** |

**Cluster Utilization & Retry Proof (`/metrics`):**
- **Total / Succeeded / Failed Transactions:** `414` / `414` / `0`
- **Serialization Retries (`SQLSTATE 40001`):** `11` (all recovered automatically without failing any client request)
- **Idempotent Replays Verified:** `27` (`idempotent_replay: true`, zero duplicate rows)
- **Gateway Node Distribution:** **Node 1:** `115` hits · **Node 2:** `125` hits · **Node 3:** `185` hits — confirming all 3 CockroachDB nodes actively processed requests.

### 4.2 Stress Test 1 — Concurrent Insertions, Contention & Idempotency

Executed via `python scripts/stress_tests.py --test concurrent`:

- **1A. Same-Seat Race Condition (25 concurrent threads racing for seat `S-0001`):**
  - Result: **1** request succeeded (`201 Created`), **24** cleanly rejected (`409 Conflict`). **Zero double-bookings.**
- **1B. Idempotent Replay Storm (10 concurrent threads sending the identical `booking_id` for seat `S-0002`):**
  - Result: **1** initial creation (`201 Created`), **9** idempotent replays (`200 OK`), all returning the exact same `booking_id`. **Zero duplicate bookings.**
- **1C. Concurrent Bulk Insertions (60 users + 60 bookings across 20 parallel workers):**
  - Result: All **60 users** and **60 bookings** committed with **0 failures** and **9 automatic serialization retries** (`SQLSTATE 40001`).
  - Gateway Node Distribution: **Node 1:** `40` · **Node 2:** `67` · **Node 3:** `59`.

### 4.3 Stress Test 2 — Live Node Failure & Automatic Failover

Executed via `python scripts/stress_tests.py --test failover` with 4 concurrent workers continuously booking tickets:

| Phase | Cluster State | Successful Bookings | Client-Visible Errors | Active Gateway Nodes |
|---|---|---:|---:|---|
| Phase 1 (5s) | All 3 nodes UP | 8 | 0 | Node 1 (`1`), Node 2 (`4`), Node 3 (`3`) |
| Phase 2 (10s) | `roach2` STOPPED (`docker compose stop roach2`) | 8 | 0 | Node 1 (`4`), Node 3 (`4`) |
| Phase 3 (5s) | `roach2` RESTARTED (`docker compose start roach2`) | 16 | 0 | Node 1 (`8`), Node 3 (`8`) |
| **Total** | **Full outage + recovery cycle** | **32** | **0** | **Automatic failover verified (4 serialization retries recovered)** |

The application continued booking tickets with **zero client-visible errors** while `roach2` was offline, and `roach2` rejoined the Raft cluster cleanly upon restart.

---

## 5. Challenges Faced & Solutions

### Challenge 1: CockroachDB v23.1 System Catalog Column Mismatch on `/health`
- **Problem:** During initial stress-test verification, `GET /health` returned HTTP `500` with `psycopg.errors.UndefinedColumn: column "address" does not exist`. The endpoint queried `crdb_internal.gossip_liveness`, which does not expose node addresses in CockroachDB `v23.1`.
- **Solution:** Inspected the CockroachDB `v23.1.28` internal catalog directly and updated the health check in `app/api.py` to query `crdb_internal.gossip_nodes` (`SELECT node_id, address, is_live FROM crdb_internal.gossip_nodes ORDER BY node_id`), accurately reporting live status and address for all 3 nodes.

### Challenge 2: ~2-Second Per-Request Latency Under Load Testing (`localhost` IPv6 Fallback Delay)
- **Problem:** In our first headless Locust benchmark against `http://localhost:5000`, every endpoint averaged **~2,077 ms** (limiting throughput to `5.56 req/s`) despite database queries completing in under 50 ms. On Windows, `localhost` resolves to IPv6 (`::1`) first, waits ~2 seconds for TCP refusal because the Flask server (`0.0.0.0`) binds IPv4, and only then falls back to IPv4 `127.0.0.1`.
- **Solution:** Updated the default database DSN and API/load-test base URLs from `localhost` to explicit IPv4 `127.0.0.1` across `app/db.py`, `scripts/init_db.py`, `scripts/stress_tests.py`, and `loadtest/locustfile.py`. Median latency dropped immediately from **2,100 ms to 80 ms**, and throughput increased nearly **8×** (from `5.56 req/s` to **43.14 req/s** with 0% failures).

### Challenge 3: Concurrent Write Contention (`SQLSTATE 40001`), Double-Booking Risk & Idempotent Retries
- **Problem:** Under heavy concurrent booking traffic (such as 25 threads competing for the same seat or 20 active Locust users), CockroachDB's strict `SERIALIZABLE` isolation produces write-contention serialization failures (`SQLSTATE 40001`). Additionally, naive retries after ambiguous network failures risk creating duplicate bookings or overselling seats.
- **Solution:**
  - Enforced **UUID primary keys** and a **partial unique index** (`idx_bookings_active_seat` where `status = 'CONFIRMED'`) in `db/schema.sql` to eliminate write hotspots and make double-booking structurally impossible.
  - Added **client-generated `booking_id` idempotency keys** with `ON CONFLICT (id) DO NOTHING` in `app/api.py` so replayed requests return the original booking rather than duplicating writes.
  - Implemented `run_transaction()` in `app/db.py` with **exponential backoff + full jitter** on `SerializationFailure`, `OperationalError`, `InterfaceError`, and `QueryCanceled`/`context canceled`, paired with `FOR UPDATE SKIP LOCKED` for auto-assigned seats. Verified 0 double-bookings, 0 duplicate bookings, and automatic recovery across all contention and failover tests.

---

## 6. Conclusion

The Distributed Ticket Booking System satisfies all functional, architectural, and resilience goals of the project: a CockroachDB-native distributed schema with ERD, a 3-node replicated cluster behind HAProxy, complete failed-transaction handling (serialization retries, idempotent sends, and automatic connection failover), balanced multi-node utilization verified via Locust, and zero-error survival during live node failure and high-concurrency insertion stress tests.
