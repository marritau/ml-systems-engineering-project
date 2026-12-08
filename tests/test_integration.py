"""Opt-in test of the actual Compose infrastructure and running worker.

SMS_INTEGRATION=1 enables this test. Never use a production database.
"""

import hashlib
import json
import os
import time
from uuid import uuid4

import pytest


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
