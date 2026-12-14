# Ticket Booking System — Entity-Relationship Diagram (ERD)

```mermaid
erDiagram
    USERS ||--o{ BOOKINGS : "places"
    EVENTS ||--|{ SEATS : "contains"
    EVENTS ||--o{ BOOKINGS : "has"
    SEATS ||--o{ BOOKINGS : "reserved_by (at most 1 CONFIRMED)"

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

## Why This Schema Is Suited for CockroachDB (Distributed DB)

1. **No Sequential Write Hotspots (`UUID` Primary Keys):** Every table uses `UUID` keys (`gen_random_uuid()` or client-supplied UUIDs) instead of `SERIAL` / auto-incrementing integers. In CockroachDB, keys are sorted lexicographically across Raft-replicated ranges; random UUIDs distribute writes uniformly across all 3 nodes rather than funneling all inserts to a single hot leaseholder range.
2. **Idempotent Writes via Client-Generated Primary Key (`bookings.id`):** Clients supply a UUID `booking_id` (or `Idempotency-Key` header). If a retry occurs after an ambiguous network drop or serialization retry (`SQLSTATE 40001`), the transaction checks for the existing `booking_id` and uses `ON CONFLICT (id) DO NOTHING`, preventing duplicate bookings.
3. **Database-Enforced No-Double-Booking Invariant:** Under CockroachDB's `SERIALIZABLE` isolation, booking atomically updates `seats.status = 'BOOKED' WHERE status = 'AVAILABLE'` and inserts into `bookings`. The partial unique index `idx_bookings_active_seat` (`UNIQUE (seat_id) WHERE status = 'CONFIRMED'`) acts as a hard guarantee against double-booking while still allowing cancelled seats to be booked again.
4. **Covering Secondary Indexes Keyed by UUID:** `idx_seats_event_status (event_id, status) STORING (...)` and `idx_bookings_user_created (user_id, created_at DESC) STORING (...)` avoid extra primary-key index joins across nodes and partition index keys by high-cardinality UUIDs.
