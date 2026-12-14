from collections import Counter
import os
import random
import threading
import time

import psycopg
from psycopg import errors
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://root@127.0.0.1:26257/ticket_booking?sslmode=disable",
)

pool = ConnectionPool(
    DSN,
    min_size=3,
    max_size=40,
    max_lifetime=30,
    max_idle=15,
    timeout=15,
    check=ConnectionPool.check_connection,
    kwargs={"row_factory": dict_row, "connect_timeout": 5},
    open=False,
)

SERIALIZATION_ERRORS = (errors.SerializationFailure,)
FAILOVER_ERRORS = (
    psycopg.OperationalError,
    psycopg.InterfaceError,
    errors.AdminShutdown,
    errors.CrashShutdown,
    errors.CannotConnectNow,
    errors.QueryCanceled,
    PoolTimeout,
)
RETRYABLE = SERIALIZATION_ERRORS + FAILOVER_ERRORS


def _is_retryable(exc: Exception) -> tuple[bool, bool]:
    if isinstance(exc, SERIALIZATION_ERRORS):
        return True, True
    if isinstance(exc, FAILOVER_ERRORS):
        return True, False
    if isinstance(exc, errors.InternalError) and "context canceled" in str(exc).lower():
        return True, False
    return False, False

_metrics_lock = threading.Lock()
_metrics = {
    "total_transactions": 0,
    "succeeded_transactions": 0,
    "failed_transactions": 0,
    "serialization_retries": 0,
    "connection_failover_retries": 0,
    "node_hits": Counter(),
}


def record_node_hit(node_id: int) -> None:
    with _metrics_lock:
        _metrics["node_hits"][str(node_id)] += 1


def get_metrics() -> dict:
    with _metrics_lock:
        return {
            "total_transactions": _metrics["total_transactions"],
            "succeeded_transactions": _metrics["succeeded_transactions"],
            "failed_transactions": _metrics["failed_transactions"],
            "serialization_retries": _metrics["serialization_retries"],
            "connection_failover_retries": _metrics["connection_failover_retries"],
            "node_hits": dict(_metrics["node_hits"]),
        }


def reset_metrics() -> None:
    with _metrics_lock:
        _metrics["total_transactions"] = 0
        _metrics["succeeded_transactions"] = 0
        _metrics["failed_transactions"] = 0
        _metrics["serialization_retries"] = 0
        _metrics["connection_failover_retries"] = 0
        _metrics["node_hits"].clear()


def open_pool() -> None:
    pool.open(wait=True, timeout=30)


def close_pool() -> None:
    pool.close()


def run_transaction(fn, max_retries: int = 8, base_delay: float = 0.05, max_delay: float = 2.0):
    with _metrics_lock:
        _metrics["total_transactions"] += 1

    attempt = 0
    while True:
        try:
            with pool.connection() as conn:
                try:
                    with conn.transaction():
                        result = fn(conn)
                except FAILOVER_ERRORS:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    raise
            with _metrics_lock:
                _metrics["succeeded_transactions"] += 1
            return result
        except Exception as e:
            retryable, is_serialization = _is_retryable(e)
            if not retryable:
                with _metrics_lock:
                    _metrics["failed_transactions"] += 1
                raise

            attempt += 1
            with _metrics_lock:
                if is_serialization:
                    _metrics["serialization_retries"] += 1
                else:
                    _metrics["connection_failover_retries"] += 1

            if attempt > max_retries:
                with _metrics_lock:
                    _metrics["failed_transactions"] += 1
                raise

            delay = min(max_delay, base_delay * (2 ** attempt))
            time.sleep(random.uniform(0, delay))
            kind = "serialization" if is_serialization else "failover"
            print(f"[retry {attempt}/{max_retries} ({kind})] {type(e).__name__}: {e}", flush=True)


if __name__ == "__main__":
    open_pool()
    info = run_transaction(
        lambda c: c.execute("SELECT crdb_internal.node_id() AS node_id, version() AS version").fetchone()
    )
    print(info)
    close_pool()
