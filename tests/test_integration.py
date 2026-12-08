"""Opt-in test of the actual Compose infrastructure and running worker.

SMS_INTEGRATION=1 enables this test. Never use a production database.
"""

import hashlib
import json
import os
import time
import subprocess
from datetime import datetime, timezone
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("SMS_INTEGRATION") != "1", reason="Requires running Compose infrastructure"
)


def db():
    import psycopg

    return psycopg.connect(
        os.environ.get(
            "SMS_TEST_DATABASE_URL", "postgresql://sms:sms_local_password@localhost:5433/sms"
        ),
        connect_timeout=5,
    )


def create_requests(count=1):
    result = []
    with db() as conn:
        for i in range(count):
            uid = uuid4()
            text = (
                "Meeting tomorrow at six"
                if i % 2 == 0
                else "Claim your free cash prize now call today"
            )
            conn.execute(
                "INSERT INTO requests(request_id,idempotency_key,text,payload_hash) VALUES(%s,%s,%s,%s)",
                (uid, uuid4(), text, hashlib.sha256(text.encode()).hexdigest()),
            )
            result.append(
                {
                    "schema_version": 1,
                    "request_id": str(uid),
                    "text": text,
                    "submitted_at": datetime.now(timezone.utc).isoformat(),
                }
            )
    return result


def publish(events):
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": os.environ.get("SMS_TEST_BROKER", "localhost:9094")})
    failures = []

    def delivered(error, _):
        if error:
            failures.append(str(error))

    for event in events:
        producer.produce(
            "sms.requests", key=event["request_id"], value=json.dumps(event), callback=delivered
        )
    assert producer.flush(20) == 0 and not failures


def wait_completed(events, timeout=120):
    ids = [e["request_id"] for e in events]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with db() as conn:
            n = conn.execute(
                "SELECT count(*) FROM requests WHERE request_id = ANY(%s::uuid[]) AND status='completed'",
                (ids,),
            ).fetchone()[0]
        if n == len(ids):
            with db() as conn:
                assert conn.execute(
                    "SELECT count(*) FROM predictions WHERE request_id = ANY(%s::uuid[])", (ids,)
                ).fetchone()[0] == len(ids)
            return
        time.sleep(0.5)
    raise AssertionError(f"Only {n}/{len(ids)} requests completed")


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, timeout=120, capture_output=True)


def test_transaction_rolls_back_on_invalid_prediction():
    import psycopg
    from contracts.messages import RequestEvent
    from services.worker.app import persist

    event = RequestEvent.model_validate(create_requests()[0])
    with pytest.raises(psycopg.errors.CheckViolation):
        with db() as conn:
            persist(
                conn,
                event,
                {"label": "ham", "score": 2, "threshold": 0.5, "model_version": "test"},
                1,
            )
    with db() as conn:
        assert (
            conn.execute(
                "SELECT status FROM requests WHERE request_id=%s", (event.request_id,)
            ).fetchone()[0]
            == "queued"
        )
        assert (
            conn.execute(
                "SELECT count(*) FROM predictions WHERE request_id=%s", (event.request_id,)
            ).fetchone()[0]
            == 0
        )
    publish([event.model_dump(mode="json")])
    wait_completed([event.model_dump(mode="json")])


def test_batch_and_replay():
    events = create_requests(100)
    publish(events)
    wait_completed(events)
    publish(events)
    wait_completed(events)


def test_invalid_event_reaches_dlq_and_does_not_block():
    from confluent_kafka import Consumer, Producer, TopicPartition, OFFSET_BEGINNING

    broker = os.environ.get("SMS_TEST_BROKER", "localhost:9094")
    consumer = Consumer(
        {"bootstrap.servers": broker, "group.id": str(uuid4()), "enable.auto.commit": False}
    )
    consumer.assign([TopicPartition("sms.dead_letter", p, OFFSET_BEGINNING) for p in range(3)])
    producer = Producer({"bootstrap.servers": broker})
    delivered = []
    producer.produce(
        "sms.requests",
        partition=0,
        value=b"not-json",
        callback=lambda error, msg: delivered.append((error, msg.offset())),
    )
    assert producer.flush(15) == 0 and delivered and delivered[0][0] is None
    target_offset = delivered[0][1]
    try:
        deadline = time.monotonic() + 60
        found = False
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is not None and not message.error():
                value = json.loads(message.value())
                if value["partition"] == 0 and value["offset"] == target_offset:
                    assert value["reason"] == "invalid_event" and "text" not in value
                    found = True
                    break
        assert found, "Invalid record did not reach DLQ"
    finally:
        consumer.close()
    events = create_requests()
    publish(events)
    wait_completed(events)


def test_metrics_endpoint():
    import urllib.request

    with urllib.request.urlopen("http://localhost:8001/metrics", timeout=10) as response:
        content = response.read().decode()
        assert response.status == 200
    assert "sms_worker_processing_seconds" in content
    assert "sms_worker_processed_total" in content


@pytest.mark.skipif(
    os.environ.get("SMS_FAILURE_TESTS") != "1", reason="Stops project containers temporarily"
)
def test_worker_stop_and_resume():
    compose("stop", "worker")
    try:
        events = create_requests(10)
        publish(events)
        with db() as conn:
            assert (
                conn.execute(
                    "SELECT status FROM requests WHERE request_id=%s", (events[0]["request_id"],)
                ).fetchone()[0]
                == "queued"
            )
    finally:
        compose("start", "worker")
    wait_completed(events)


@pytest.mark.skipif(
    os.environ.get("SMS_FAILURE_TESTS") != "1", reason="Stops project containers temporarily"
)
def test_database_stop_and_recovery():
    events = create_requests(5)
    compose("stop", "postgres")
    try:
        publish(events)
        time.sleep(8)
    finally:
        compose("start", "postgres")
    for _ in range(30):
        try:
            with db():
                break
        except Exception:
            time.sleep(1)
    wait_completed(events)


@pytest.mark.skipif(
    os.environ.get("SMS_FAILURE_TESTS") != "1", reason="Restarts project broker temporarily"
)
def test_broker_restart_and_recovery():
    compose("restart", "kafka")
    compose("up", "-d", "--wait", "kafka")
    events = create_requests(5)
    publish(events)
    wait_completed(events)


@pytest.mark.skipif(
    os.environ.get("SMS_INTEGRATION") != "1", reason="Requires running Compose infrastructure"
)
def test_real_worker_and_duplicate_delivery():
    import psycopg
    from confluent_kafka import Producer

    database = os.environ.get(
        "SMS_TEST_DATABASE_URL", "postgresql://sms:sms_local_password@localhost:5433/sms"
    )
    producer = Producer({"bootstrap.servers": os.environ.get("SMS_TEST_BROKER", "localhost:9094")})
    request_id = uuid4()
    text = "Meeting tomorrow at six please confirm"
    with psycopg.connect(database) as conn:
        conn.execute(
            "INSERT INTO requests(request_id,idempotency_key,text,payload_hash) VALUES(%s,%s,%s,%s)",
            (request_id, uuid4(), text, hashlib.sha256(text.encode()).hexdigest()),
        )
    event = {
        "schema_version": 1,
        "request_id": str(request_id),
        "text": text,
        "submitted_at": "2026-12-08T12:00:00Z",
    }
    delivery_errors = []

    def delivered(error, _):
        if error:
            delivery_errors.append(str(error))

    try:
        for _ in range(2):
            producer.produce(
                "sms.requests", key=str(request_id), value=json.dumps(event), callback=delivered
            )
        assert producer.flush(15) == 0 and not delivery_errors
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            with psycopg.connect(database) as conn:
                row = conn.execute(
                    "SELECT status FROM requests WHERE request_id=%s", (request_id,)
                ).fetchone()
            if row[0] == "completed":
                break
            time.sleep(0.5)
        assert row[0] == "completed"
        with psycopg.connect(database) as conn:
            assert (
                conn.execute(
                    "SELECT count(*) FROM predictions WHERE request_id=%s", (request_id,)
                ).fetchone()[0]
                == 1
            )
    finally:
        # Retain this synthetic record: deleting it can race with the duplicate replay.
        producer.flush(5)
