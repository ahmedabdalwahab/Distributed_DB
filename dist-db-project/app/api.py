import atexit
import os
import uuid
from datetime import datetime

from flask import Flask, jsonify, request
from psycopg import errors

from db import close_pool, get_metrics, open_pool, record_node_hit, reset_metrics, run_transaction

app = Flask(__name__)


class ApiError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


@app.errorhandler(ApiError)
def handle_api_error(err: ApiError):
    return jsonify({"error": err.message}), err.status_code


def _parse_uuid(value, field_name: str) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError):
        raise ApiError(f"Invalid UUID for '{field_name}'", 400)


def _serialize_row(row: dict) -> dict:
    out = {}
    for k, v in row.items():
        if isinstance(v, uuid.UUID):
            out[k] = str(v)
        elif isinstance(v, datetime):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


def _get_gateway_node(conn) -> int:
    node_id = conn.execute("SELECT crdb_internal.node_id() AS node_id").fetchone()["node_id"]
    record_node_hit(node_id)
    return node_id


@app.get("/health")
def health():
    def _tx(conn):
        row = conn.execute(
            "SELECT crdb_internal.node_id() AS node_id, version() AS version"
        ).fetchone()
        record_node_hit(row["node_id"])
        live_nodes = conn.execute(
            "SELECT node_id, address, is_live FROM crdb_internal.gossip_nodes ORDER BY node_id"
        ).fetchall()
        return row, live_nodes

    row, live_nodes = run_transaction(_tx)
    return jsonify(
        {
            "status": "ok",
            "gateway_node": row["node_id"],
            "version": row["version"],
            "cluster_nodes": [_serialize_row(n) for n in live_nodes],
            "metrics": get_metrics(),
        }
    )


@app.get("/metrics")
def metrics():
    return jsonify(get_metrics())


@app.post("/metrics/reset")
def metrics_reset():
    reset_metrics()
    return jsonify({"status": "reset"})


@app.get("/users")
def list_users():
    def _tx(conn):
        node_id = _get_gateway_node(conn)
        rows = conn.execute(
            "SELECT id, full_name, email, created_at FROM users ORDER BY created_at ASC LIMIT 100"
        ).fetchall()
        return node_id, rows

    node_id, rows = run_transaction(_tx)
    return jsonify({"gateway_node": node_id, "users": [_serialize_row(r) for r in rows]})


@app.post("/users")
def create_user():
    payload = request.get_json(silent=True) or {}
    full_name = (payload.get("full_name") or "").strip()
    email = (payload.get("email") or "").strip().lower()
    if not full_name or not email:
        raise ApiError("Fields 'full_name' and 'email' are required", 400)

    user_id = (
        _parse_uuid(payload["id"], "id")
        if payload.get("id")
        else (
            _parse_uuid(request.headers["Idempotency-Key"], "Idempotency-Key")
            if request.headers.get("Idempotency-Key")
            else str(uuid.uuid4())
        )
    )

    def _tx(conn):
        node_id = _get_gateway_node(conn)
        inserted = conn.execute(
            """
            INSERT INTO users (id, full_name, email)
            VALUES (%s, %s, %s)
            ON CONFLICT (email) DO NOTHING
            RETURNING id, full_name, email, created_at
            """,
            (user_id, full_name, email),
        ).fetchone()
        if inserted:
            return node_id, inserted, False

        existing = conn.execute(
            "SELECT id, full_name, email, created_at FROM users WHERE email = %s",
            (email,),
        ).fetchone()
        return node_id, existing, True

    node_id, user, replay = run_transaction(_tx)
    return (
        jsonify(
            {
                "gateway_node": node_id,
                "idempotent_replay": replay,
                "user": _serialize_row(user),
            }
        ),
        200 if replay else 201,
    )


@app.get("/events")
def list_events():
    def _tx(conn):
        node_id = _get_gateway_node(conn)
        rows = conn.execute(
            """
            SELECT
                e.id,
                e.title,
                e.venue,
                e.event_time,
                e.total_seats,
                count(s.id) FILTER (WHERE s.status = 'AVAILABLE') AS available_seats,
                count(s.id) FILTER (WHERE s.status = 'BOOKED')    AS booked_seats
            FROM events e
            LEFT JOIN seats s ON s.event_id = e.id
            GROUP BY e.id, e.title, e.venue, e.event_time, e.total_seats
            ORDER BY e.event_time ASC
            """
        ).fetchall()
        return node_id, rows

    node_id, rows = run_transaction(_tx)
    return jsonify({"gateway_node": node_id, "events": [_serialize_row(r) for r in rows]})


@app.post("/events")
def create_event():
    payload = request.get_json(silent=True) or {}
    title = (payload.get("title") or "").strip()
    venue = (payload.get("venue") or "").strip()
    event_time = payload.get("event_time")
    seat_count = int(payload.get("total_seats", 50))
    price_cents = int(payload.get("price_cents", 5000))

    if not title or not venue or not event_time:
        raise ApiError("Fields 'title', 'venue', and 'event_time' are required", 400)
    if seat_count < 1 or seat_count > 5000:
        raise ApiError("'total_seats' must be between 1 and 5000", 400)

    event_id = (
        _parse_uuid(payload["event_id"], "event_id")
        if payload.get("event_id")
        else (
            _parse_uuid(request.headers["Idempotency-Key"], "Idempotency-Key")
            if request.headers.get("Idempotency-Key")
            else str(uuid.uuid4())
        )
    )

    def _tx(conn):
        node_id = _get_gateway_node(conn)
        existing = conn.execute(
            "SELECT id, title, venue, event_time, total_seats, created_at FROM events WHERE id = %s",
            (event_id,),
        ).fetchone()
        if existing:
            return node_id, existing, True

        ev = conn.execute(
            """
            INSERT INTO events (id, title, venue, event_time, total_seats)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
            RETURNING id, title, venue, event_time, total_seats, created_at
            """,
            (event_id, title, venue, event_time, seat_count),
        ).fetchone()
        if not ev:
            ev = conn.execute(
                "SELECT id, title, venue, event_time, total_seats, created_at FROM events WHERE id = %s",
                (event_id,),
            ).fetchone()
            return node_id, ev, True

        conn.execute(
            """
            INSERT INTO seats (event_id, section, seat_number, price_cents, status)
            SELECT
                %s,
                'GENERAL',
                'S-' || lpad(n::STRING, 4, '0'),
                %s,
                'AVAILABLE'
            FROM generate_series(1, %s) AS g(n)
            ON CONFLICT (event_id, seat_number) DO NOTHING
            """,
            (event_id, price_cents, seat_count),
        )
        return node_id, ev, False

    node_id, ev, replay = run_transaction(_tx)
    return (
        jsonify(
            {
                "gateway_node": node_id,
                "idempotent_replay": replay,
                "event": _serialize_row(ev),
            }
        ),
        200 if replay else 201,
    )


@app.get("/events/<event_id>/seats")
def list_event_seats(event_id: str):
    event_id = _parse_uuid(event_id, "event_id")
    status_filter = request.args.get("status")
    limit = min(int(request.args.get("limit", 100)), 500)

    if status_filter and status_filter not in ("AVAILABLE", "BOOKED"):
        raise ApiError("Query param 'status' must be AVAILABLE or BOOKED", 400)

    def _tx(conn):
        node_id = _get_gateway_node(conn)
        if status_filter:
            rows = conn.execute(
                """
                SELECT id, event_id, section, seat_number, price_cents, status
                FROM seats
                WHERE event_id = %s AND status = %s
                ORDER BY seat_number ASC
                LIMIT %s
                """,
                (event_id, status_filter, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT id, event_id, section, seat_number, price_cents, status
                FROM seats
                WHERE event_id = %s
                ORDER BY seat_number ASC
                LIMIT %s
                """,
                (event_id, limit),
            ).fetchall()
        return node_id, rows

    node_id, rows = run_transaction(_tx)
    return jsonify({"gateway_node": node_id, "seats": [_serialize_row(r) for r in rows]})


@app.post("/bookings")
def create_booking():
    payload = request.get_json(silent=True) or {}
    if not payload.get("user_id") or not payload.get("event_id"):
        raise ApiError("Fields 'user_id' and 'event_id' are required", 400)

    user_id = _parse_uuid(payload["user_id"], "user_id")
    event_id = _parse_uuid(payload["event_id"], "event_id")
    seat_id = _parse_uuid(payload["seat_id"], "seat_id") if payload.get("seat_id") else None

    raw_booking_id = payload.get("booking_id") or request.headers.get("Idempotency-Key")
    booking_id = _parse_uuid(raw_booking_id, "booking_id") if raw_booking_id else str(uuid.uuid4())

    def _tx(conn):
        node_id = _get_gateway_node(conn)

        existing = conn.execute(
            """
            SELECT b.id, b.user_id, b.event_id, b.seat_id, s.seat_number, s.section,
                   b.status, b.total_cents, b.created_at, b.updated_at
            FROM bookings b
            JOIN seats s ON s.id = b.seat_id
            WHERE b.id = %s
            """,
            (booking_id,),
        ).fetchone()
        if existing:
            return node_id, existing, True

        if seat_id:
            claimed = conn.execute(
                """
                UPDATE seats
                SET status = 'BOOKED'
                WHERE id = %s AND event_id = %s AND status = 'AVAILABLE'
                RETURNING id, event_id, section, seat_number, price_cents
                """,
                (seat_id, event_id),
            ).fetchone()
            if not claimed:
                seat_exists = conn.execute(
                    "SELECT status FROM seats WHERE id = %s AND event_id = %s",
                    (seat_id, event_id),
                ).fetchone()
                if not seat_exists:
                    raise ApiError("Seat not found for this event", 404)
                raise ApiError("Seat is already booked", 409)
        else:
            candidate = conn.execute(
                """
                SELECT id
                FROM seats
                WHERE event_id = %s AND status = 'AVAILABLE'
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """,
                (event_id,),
            ).fetchone()
            if not candidate:
                ev_exists = conn.execute("SELECT 1 FROM events WHERE id = %s", (event_id,)).fetchone()
                if not ev_exists:
                    raise ApiError("Event not found", 404)
                raise ApiError("No available seats left for this event", 409)

            claimed = conn.execute(
                """
                UPDATE seats
                SET status = 'BOOKED'
                WHERE id = %s AND status = 'AVAILABLE'
                RETURNING id, event_id, section, seat_number, price_cents
                """,
                (candidate["id"],),
            ).fetchone()
            if not claimed:
                raise ApiError("Seat was claimed concurrently; please retry", 409)

        try:
            inserted = conn.execute(
                """
                INSERT INTO bookings (id, user_id, event_id, seat_id, status, total_cents)
                VALUES (%s, %s, %s, %s, 'CONFIRMED', %s)
                ON CONFLICT (id) DO NOTHING
                RETURNING id, user_id, event_id, seat_id, status, total_cents, created_at, updated_at
                """,
                (booking_id, user_id, event_id, claimed["id"], claimed["price_cents"]),
            ).fetchone()
        except errors.ForeignKeyViolation:
            raise ApiError("Referenced user_id or event_id does not exist", 404)
        except errors.UniqueViolation:
            raise ApiError("Seat is already booked", 409)

        if not inserted:
            existing = conn.execute(
                """
                SELECT b.id, b.user_id, b.event_id, b.seat_id, s.seat_number, s.section,
                       b.status, b.total_cents, b.created_at, b.updated_at
                FROM bookings b
                JOIN seats s ON s.id = b.seat_id
                WHERE b.id = %s
                """,
                (booking_id,),
            ).fetchone()
            return node_id, existing, True

        inserted["seat_number"] = claimed["seat_number"]
        inserted["section"] = claimed["section"]
        return node_id, inserted, False

    node_id, booking, replay = run_transaction(_tx)
    return (
        jsonify(
            {
                "gateway_node": node_id,
                "idempotent_replay": replay,
                "booking": _serialize_row(booking),
            }
        ),
        200 if replay else 201,
    )


@app.get("/bookings/<booking_id>")
def get_booking(booking_id: str):
    booking_id = _parse_uuid(booking_id, "booking_id")

    def _tx(conn):
        node_id = _get_gateway_node(conn)
        row = conn.execute(
            """
            SELECT b.id, b.user_id, b.event_id, b.seat_id, s.seat_number, s.section,
                   b.status, b.total_cents, b.created_at, b.updated_at
            FROM bookings b
            JOIN seats s ON s.id = b.seat_id
            WHERE b.id = %s
            """,
            (booking_id,),
        ).fetchone()
        if not row:
            raise ApiError("Booking not found", 404)
        return node_id, row

    node_id, booking = run_transaction(_tx)
    return jsonify({"gateway_node": node_id, "booking": _serialize_row(booking)})


@app.get("/users/<user_id>/bookings")
def list_user_bookings(user_id: str):
    user_id = _parse_uuid(user_id, "user_id")

    def _tx(conn):
        node_id = _get_gateway_node(conn)
        rows = conn.execute(
            """
            SELECT b.id, b.user_id, b.event_id, b.seat_id, s.seat_number, s.section,
                   b.status, b.total_cents, b.created_at, b.updated_at
            FROM bookings b
            JOIN seats s ON s.id = b.seat_id
            WHERE b.user_id = %s
            ORDER BY b.created_at DESC
            LIMIT 100
            """,
            (user_id,),
        ).fetchall()
        return node_id, rows

    node_id, rows = run_transaction(_tx)
    return jsonify({"gateway_node": node_id, "bookings": [_serialize_row(r) for r in rows]})


@app.post("/bookings/<booking_id>/cancel")
def cancel_booking(booking_id: str):
    booking_id = _parse_uuid(booking_id, "booking_id")

    def _tx(conn):
        node_id = _get_gateway_node(conn)
        updated = conn.execute(
            """
            UPDATE bookings
            SET status = 'CANCELLED', updated_at = now()
            WHERE id = %s AND status = 'CONFIRMED'
            RETURNING id, user_id, event_id, seat_id, status, total_cents, created_at, updated_at
            """,
            (booking_id,),
        ).fetchone()
        if updated:
            conn.execute(
                "UPDATE seats SET status = 'AVAILABLE' WHERE id = %s",
                (updated["seat_id"],),
            )
            return node_id, updated, False

        existing = conn.execute(
            """
            SELECT id, user_id, event_id, seat_id, status, total_cents, created_at, updated_at
            FROM bookings
            WHERE id = %s
            """,
            (booking_id,),
        ).fetchone()
        if not existing:
            raise ApiError("Booking not found", 404)

        return node_id, existing, True

    node_id, booking, replay = run_transaction(_tx)
    return jsonify(
        {
            "gateway_node": node_id,
            "idempotent_replay": replay,
            "booking": _serialize_row(booking),
        }
    )


def main():
    open_pool()
    atexit.register(close_pool)
    port = int(os.getenv("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
