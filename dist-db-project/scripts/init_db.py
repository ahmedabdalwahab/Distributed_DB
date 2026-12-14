import os
from pathlib import Path
import time

import psycopg

ROOT_DIR = Path(__file__).resolve().parent.parent
BOOTSTRAP_DSN = os.getenv(
    "BOOTSTRAP_DATABASE_URL",
    "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable",
)


def wait_for_cluster(dsn: str, timeout_s: int = 60) -> None:
    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            with psycopg.connect(dsn, connect_timeout=3) as conn:
                node_id = conn.execute("SELECT crdb_internal.node_id()").fetchone()[0]
                print(f"[init_db] Connected to CockroachDB via HAProxy (gateway node {node_id})")
                return
        except Exception as e:
            last_err = e
            time.sleep(1.5)
    raise RuntimeError(f"CockroachDB cluster not reachable after {timeout_s}s: {last_err}")


def apply_sql_file(conn: psycopg.Connection, path: Path) -> None:
    sql = path.read_text(encoding="utf-8")
    print(f"[init_db] Applying {path.name}...")
    conn.execute(sql)


def main() -> None:
    wait_for_cluster(BOOTSTRAP_DSN)
    with psycopg.connect(BOOTSTRAP_DSN, autocommit=True) as conn:
        apply_sql_file(conn, ROOT_DIR / "db" / "schema.sql")
        apply_sql_file(conn, ROOT_DIR / "db" / "seed.sql")

        counts = conn.execute(
            """
            SELECT
                (SELECT count(*) FROM ticket_booking.users)    AS users,
                (SELECT count(*) FROM ticket_booking.events)   AS events,
                (SELECT count(*) FROM ticket_booking.seats)    AS seats,
                (SELECT count(*) FROM ticket_booking.bookings) AS bookings
            """
        ).fetchone()
        print(
            f"[init_db] Done! users={counts[0]}, events={counts[1]}, "
            f"seats={counts[2]}, bookings={counts[3]}"
        )


if __name__ == "__main__":
    main()
