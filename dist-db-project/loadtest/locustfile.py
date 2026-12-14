import random
import uuid

from locust import HttpUser, between, events, task
import requests

SEEDED_USERS = [
    "11111111-1111-1111-1111-111111111101",
    "11111111-1111-1111-1111-111111111102",
    "11111111-1111-1111-1111-111111111103",
    "11111111-1111-1111-1111-111111111104",
    "11111111-1111-1111-1111-111111111105",
]

SEEDED_EVENTS = [
    "22222222-2222-2222-2222-222222222201",
    "22222222-2222-2222-2222-222222222202",
    "22222222-2222-2222-2222-222222222203",
]


@events.test_start.add_listener
def on_test_start(environment, **kwargs):
    if environment.host:
        try:
            requests.post(f"{environment.host}/metrics/reset", timeout=5)
        except Exception:
            pass


@events.test_stop.add_listener
def on_test_stop(environment, **kwargs):
    if environment.host:
        try:
            resp = requests.get(f"{environment.host}/metrics", timeout=5)
            if resp.ok:
                m = resp.json()
                print("\n=== CockroachDB Cluster & Fault-Tolerance Metrics ===")
                print(f"  Total transactions          : {m.get('total_transactions')}")
                print(f"  Succeeded transactions      : {m.get('succeeded_transactions')}")
                print(f"  Failed transactions         : {m.get('failed_transactions')}")
                print(f"  Serialization retries (40001): {m.get('serialization_retries')}")
                print(f"  Connection failover retries : {m.get('connection_failover_retries')}")
                print(f"  Per-node gateway hits       : {m.get('node_hits')}")
                print("=====================================================\n")
        except Exception as e:
            print(f"[locust] Could not fetch /metrics: {e}")


class TicketBookingUser(HttpUser):
    wait_time = between(0.1, 0.4)

    def on_start(self):
        self.my_bookings = []

    @task(3)
    def browse_events(self):
        self.client.get("/events", name="GET /events")

    @task(2)
    def browse_available_seats(self):
        event_id = random.choice(SEEDED_EVENTS)
        self.client.get(
            f"/events/{event_id}/seats?status=AVAILABLE&limit=25",
            name="GET /events/:id/seats",
        )

    @task(5)
    def book_ticket(self):
        booking_id = str(uuid.uuid4())
        user_id = random.choice(SEEDED_USERS)
        event_id = random.choice(SEEDED_EVENTS)
        payload = {
            "booking_id": booking_id,
            "user_id": user_id,
            "event_id": event_id,
        }
        with self.client.post(
            "/bookings",
            json=payload,
            headers={"Idempotency-Key": booking_id},
            name="POST /bookings",
            catch_response=True,
        ) as resp:
            if resp.status_code in (200, 201):
                resp.success()
                self.my_bookings.append(booking_id)

                if random.random() < 0.2:
                    with self.client.post(
                        "/bookings",
                        json=payload,
                        headers={"Idempotency-Key": booking_id},
                        name="POST /bookings (idempotent replay)",
                        catch_response=True,
                    ) as replay:
                        if replay.status_code == 200 and replay.json().get("idempotent_replay") is True:
                            replay.success()
                        else:
                            replay.failure(f"Expected idempotent_replay=true, got {replay.status_code}: {replay.text}")
            elif resp.status_code == 409:
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}: {resp.text}")

    @task(3)
    def cancel_own_booking(self):
        if not self.my_bookings:
            return
        booking_id = self.my_bookings.pop(0)
        with self.client.post(
            f"/bookings/{booking_id}/cancel",
            name="POST /bookings/:id/cancel",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                resp.success()
            else:
                resp.failure(f"Cancel failed {resp.status_code}: {resp.text}")

    @task(1)
    def concurrent_user_insert(self):
        uid = str(uuid.uuid4())
        self.client.post(
            "/users",
            json={"id": uid, "full_name": f"Load User {uid[:8]}", "email": f"user_{uid[:12]}@loadtest.local"},
            name="POST /users (concurrent insert)",
        )
