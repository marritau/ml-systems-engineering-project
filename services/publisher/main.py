"""Publish outbox rows to Kafka and mark them only after the broker confirms.

A broker outage increments attempts and backs off. It does not drop an accepted
request: max_attempts is a warning threshold, not a terminal state.
"""

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

import asyncpg
from aiokafka import AIOKafkaProducer
from prometheus_client import Counter, Gauge, start_http_server

logger = logging.getLogger("publisher")
DSN = os.environ.get("DATABASE_URL", "postgresql://sms:sms_local_password@postgres:5432/sms")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.environ.get("KAFKA_REQUESTS_TOPIC", "sms.requests")

OUTBOX_LAG_SECONDS = Gauge(
    "outbox_oldest_unpublished_seconds",
    "Age of the oldest unpublished outbox row",
)
EVENTS = Counter("sms_publisher_events_total", "Outbox publish attempts", ["result"])


def configure_logging():
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if logger.handlers:
        return
    directory = Path(os.environ.get("LOG_DIR", "logs"))
    directory.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter("%(message)s")
    file_handler = RotatingFileHandler(
        directory / "publisher.log", maxBytes=2_000_000, backupCount=3, encoding="utf-8"
    )
    stream_handler = logging.StreamHandler()
    file_handler.setFormatter(formatter)
    stream_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)


def log_event(event, **fields):
    payload = {"ts": datetime.now(timezone.utc).isoformat(), "event": event}
    payload.update(fields)
    logger.info(json.dumps(payload, ensure_ascii=True))


def payload_bytes(payload):
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return json.dumps(payload).encode("utf-8")


async def monitor_outbox_age(pool):
    while True:
        try:
            async with pool.acquire() as conn:
                row = await conn.fetchrow(
                    """SELECT EXTRACT(EPOCH FROM (now() - MIN(r.submitted_at))) AS age
                       FROM outbox o JOIN requests r USING (request_id)
                       WHERE o.published_at IS NULL"""
                )
                OUTBOX_LAG_SECONDS.set(float(row["age"]) if row and row["age"] is not None else 0.0)
        except Exception as exc:
            log_event("outbox_age_failed", error_type=type(exc).__name__)
        await asyncio.sleep(5)


async def publish_batch(conn, producer):
    rows = await conn.fetch(
        """SELECT event_id, request_id, payload, attempts, max_attempts
           FROM outbox
           WHERE published_at IS NULL
           ORDER BY event_id
           LIMIT 100
           FOR UPDATE SKIP LOCKED"""
    )
    published = 0
    failed = 0
    for row in rows:
        request_id = str(row["request_id"])
        try:
            await producer.send_and_wait(
                TOPIC,
                key=request_id.encode("utf-8"),
                value=payload_bytes(row["payload"]),
            )
            await conn.execute(
                """UPDATE outbox
                   SET published_at = now(), last_error = NULL
                   WHERE event_id = $1""",
                row["event_id"],
            )
            published += 1
            EVENTS.labels("published").inc()
            log_event("published", request_id=request_id)
        except Exception as exc:
            failed += 1
            EVENTS.labels("error").inc()
            await conn.execute(
                """UPDATE outbox
                   SET attempts = attempts + 1, last_error = $2
                   WHERE event_id = $1""",
                row["event_id"],
                type(exc).__name__[:200],
            )
            log_event(
                "publish_failed",
                request_id=request_id,
                error_type=type(exc).__name__,
                attempts=int(row["attempts"]) + 1,
            )
            if int(row["attempts"]) + 1 >= int(row["max_attempts"]):
                log_event("publish_over_threshold", request_id=request_id)
    return published, failed


async def main():
    configure_logging()
    start_http_server(8002)
    log_event("started")
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")
    await producer.start()
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=10)
    monitor = asyncio.create_task(monitor_outbox_age(pool))
    delay = 0.5
    try:
        while True:
            async with pool.acquire() as conn:
                published, failed = await publish_batch(conn, producer)
            if failed and published == 0:
                delay = min(delay * 2, 30.0)
            else:
                delay = 0.5
            await asyncio.sleep(0.05 if published else delay)
    finally:
        monitor.cancel()
        await producer.stop()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
