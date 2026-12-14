import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import subprocess
import threading
import time
import uuid

import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
API_BASE = "http://127.0.0.1:5000"
USER_IDS = [
    "11111111-1111-1111-1111-111111111101",
    "11111111-1111-1111-1111-111111111102",
    "11111111-1111-1111-1111-111111111103",
    "11111111-1111-1111-1111-111111111104",
    "11111111-1111-1111-1111-111111111105",
]


def _create_fresh_event(title: str, total_seats: int = 120) -> str:
    resp = requests.post(
        f"{API_BASE}/events",
        json={
            "title": title,
            "venue": "Stress Test Arena",
            "event_time": "2027-02-01T18:00:00+02:00",
            "total_seats": total_seats,
            "price_cents": 7500,
        },
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["event"]["id"]


def test_concurrent_insertions() -> None:
    print("\n============================================================")
    print("STRESS TEST 1: Concurrent Insertions, Contention & Idempotency")
    print("============================================================")
    requests.post(f"{API_BASE}/metrics/reset", timeout=5)

    event_id = _create_fresh_event(f"Concurrency Test {uuid.uuid4().hex[:6]}", total_seats=120)
    seats = requests.get(f"{API_BASE}/events/{event_id}/seats?status=AVAILABLE&limit=120", timeout=10).json()["seats"]
    target_seat = seats[0]
    replay_seat = seats[1]

    print(f"\n[1A] Same-seat contention: 25 concurrent threads racing for seat {target_seat['seat_number']}...")
    barrier = threading.Barrier(25)

    def race_worker(i: int):
        barrier.wait()
        bid = str(uuid.uuid4())
        r = requests.post(
            f"{API_BASE}/bookings",
            json={
                "booking_id": bid,
                "user_id": USER_IDS[i % len(USER_IDS)],
                "event_id": event_id,
                "seat_id": target_seat["id"],
            },
            timeout=20,
        )
        return r.status_code, r.json()

    statuses = Counter()
    with ThreadPoolExecutor(max_workers=25) as ex:
        for code, _ in [f.result() for f in [ex.submit(race_worker, i) for i in range(25)]]:
            statuses[code] += 1

    print(f"     HTTP status breakdown: {dict(statuses)}")
    assert statuses[201] == 1, f"DOUBLE BOOKING DETECTED! Expected 1 winner, got {statuses[201]}"
    assert statuses[409] == 24, f"Expected 24 conflicts, got {statuses[409]}"
    print("     PASS: Exactly 1 booking won, 24 rejected with 409 Conflict (zero double-booking).")

    print(f"\n[1B] Idempotent replay storm: 10 threads sending the exact same booking_id for {replay_seat['seat_number']}...")
    shared_booking_id = str(uuid.uuid4())
    barrier_idem = threading.Barrier(10)

    def idem_worker(_):
        barrier_idem.wait()
        r = requests.post(
            f"{API_BASE}/bookings",
            json={
                "booking_id": shared_booking_id,
                "user_id": USER_IDS[0],
                "event_id": event_id,
                "seat_id": replay_seat["id"],
            },
            headers={"Idempotency-Key": shared_booking_id},
            timeout=20,
        )
        return r.status_code, r.json()

    idem_statuses = Counter()
    booking_ids_seen = set()
    with ThreadPoolExecutor(max_workers=10) as ex:
        for code, body in [f.result() for f in [ex.submit(idem_worker, i) for i in range(10)]]:
            idem_statuses[code] += 1
            if "booking" in body:
                booking_ids_seen.add(body["booking"]["id"])

    print(f"     HTTP status breakdown: {dict(idem_statuses)}, unique booking IDs returned: {len(booking_ids_seen)}")
    assert idem_statuses[201] == 1, f"Expected exactly 1 initial creation (201), got {dict(idem_statuses)}"
    assert idem_statuses[200] == 9, f"Expected 9 idempotent replays (200), got {dict(idem_statuses)}"
    assert booking_ids_seen == {shared_booking_id}
    print("     PASS: 1 created + 9 idempotent replays; zero duplicate bookings.")

    print("\n[1C] Concurrent bulk insertions: 60 users + 60 bookings across 20 parallel workers...")
    node_hits = Counter()

    def bulk_worker(i: int):
        uid = str(uuid.uuid4())
        u_resp = requests.post(
            f"{API_BASE}/users",
            json={"id": uid, "full_name": f"Stress User {i}", "email": f"stress_{uid[:10]}@test.local"},
            timeout=20,
        )
        u_resp.raise_for_status()
        node_hits[u_resp.json()["gateway_node"]] += 1

        bid = str(uuid.uuid4())
        b_resp = requests.post(
            f"{API_BASE}/bookings",
            json={"booking_id": bid, "user_id": uid, "event_id": event_id},
            headers={"Idempotency-Key": bid},
            timeout=20,
        )
        b_resp.raise_for_status()
        node_hits[b_resp.json()["gateway_node"]] += 1
        return bid

    created_bookings = []
    with ThreadPoolExecutor(max_workers=20) as ex:
        futures = [ex.submit(bulk_worker, i) for i in range(60)]
        for f in as_completed(futures):
            created_bookings.append(f.result())

    assert len(set(created_bookings)) == 60
    metrics = requests.get(f"{API_BASE}/metrics", timeout=5).json()
    print(f"     Inserted 60 users + 60 bookings cleanly (0 failures).")
    print(f"     Gateway node distribution: {dict(sorted(node_hits.items()))}")
    print(f"     API metrics: {metrics}")
    print("     PASS: Concurrent insertions succeeded across the distributed cluster.")


def test_node_failure() -> None:
    print("\n============================================================")
    print("STRESS TEST 2: Live Node Failure & Automatic Failover")
    print("============================================================")
    requests.post(f"{API_BASE}/metrics/reset", timeout=5)

    event_id = _create_fresh_event(f"Failover Test {uuid.uuid4().hex[:6]}", total_seats=300)
    stop_flag = threading.Event()
    results = {"ok": 0, "errors": [], "nodes_before": Counter(), "nodes_during": Counter(), "nodes_after": Counter()}
    phase = {"name": "before"}
    lock = threading.Lock()

    def continuous_booking_worker(worker_idx: int):
        while not stop_flag.is_set():
            bid = str(uuid.uuid4())
            try:
                r = requests.post(
                    f"{API_BASE}/bookings",
                    json={
                        "booking_id": bid,
                        "user_id": USER_IDS[worker_idx % len(USER_IDS)],
                        "event_id": event_id,
                    },
                    headers={"Idempotency-Key": bid},
                    timeout=15,
                )
                if r.status_code in (200, 201):
                    node = r.json()["gateway_node"]
                    with lock:
                        results["ok"] += 1
                        results[f"nodes_{phase['name']}"][node] += 1
                else:
                    with lock:
                        results["errors"].append((phase["name"], r.status_code, r.text))
            except Exception as e:
                with lock:
                    results["errors"].append((phase["name"], "EXC", str(e)))
            time.sleep(0.15)

    threads = [threading.Thread(target=continuous_booking_worker, args=(i,), daemon=True) for i in range(4)]
    for t in threads:
        t.start()

    try:
        print("\n[Phase 1] Running live bookings with all 3 nodes UP (5s)...")
        time.sleep(5)

        print("[Phase 2] Stopping node `roach2` while traffic is running (`docker compose stop roach2`)...")
        with lock:
            phase["name"] = "during"
        subprocess.run(["docker", "compose", "stop", "roach2"], cwd=ROOT_DIR, check=True)

        print("          Continuing live bookings for 10s with `roach2` DOWN...")
        time.sleep(10)

        print("[Phase 3] Restarting `roach2` (`docker compose start roach2`) and running 5s more...")
        subprocess.run(["docker", "compose", "start", "roach2"], cwd=ROOT_DIR, check=True)
        with lock:
            phase["name"] = "after"
        time.sleep(5)
    finally:
        stop_flag.set()
        for t in threads:
            t.join(timeout=10)

        subprocess.run(["docker", "compose", "start", "roach2"], cwd=ROOT_DIR, check=False)

    metrics = requests.get(f"{API_BASE}/metrics", timeout=10).json()
    print(f"\n     Total successful bookings across failure : {results['ok']}")
    print(f"     Client-visible errors                    : {len(results['errors'])}")
    if results["errors"]:
        print(f"     Error samples                            : {results['errors'][:5]}")
    print(f"     Nodes serving BEFORE failure             : {dict(sorted(results['nodes_before'].items()))}")
    print(f"     Nodes serving DURING roach2 outage       : {dict(sorted(results['nodes_during'].items()))}")
    print(f"     Nodes serving AFTER recovery             : {dict(sorted(results['nodes_after'].items()))}")
    print(f"     API failover & retry metrics             : {metrics}")

    assert results["ok"] > 0, "No bookings succeeded!"
    assert len(results["errors"]) == 0, f"Expected 0 client-visible errors during failover, got {results['errors']}"
    assert sum(results["nodes_during"].values()) > 0, "No bookings succeeded while roach2 was down!"
    print("     PASS: App stayed online with zero client-visible errors while `roach2` was down.")


def main():
    parser = argparse.ArgumentParser(description="Distributed Ticket Booking System Stress Tests")
    parser.add_argument("--test", choices=["concurrent", "failover", "all"], default="all")
    args = parser.parse_args()

    health = requests.get(f"{API_BASE}/health", timeout=10).json()
    print(f"API healthy via gateway node {health['gateway_node']} | cluster nodes: {len(health['cluster_nodes'])}")

    if args.test in ("concurrent", "all"):
        test_concurrent_insertions()
    if args.test in ("failover", "all"):
        test_node_failure()


if __name__ == "__main__":
    main()
