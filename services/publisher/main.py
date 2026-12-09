import asyncio
import logging
import os
import asyncpg
from aiokafka import AIOKafkaProducer
from prometheus_client import Gauge, start_http_server

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DSN = os.environ.get("DATABASE_URL", "postgresql://sms:sms_local_password@postgres:5432/sms")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "sms.requests"
POLL_INTERVAL = 0.5

OUTBOX_LAG_SECONDS = Gauge(
    "outbox_oldest_unpublished_seconds", "Возраст самого старого неопубликованного события"
)


async def monitor_outbox_age(pool):
    while True:
        try:
            async with pool.acquire() as conn:
                row = await conn.fetchrow(
                    """SELECT EXTRACT(EPOCH FROM (now() - MIN(r.submitted_at))) AS age 
                       FROM outbox o JOIN requests r USING (request_id) WHERE o.published_at IS NULL"""
                )
                OUTBOX_LAG_SECONDS.set(float(row["age"]) if row and row["age"] else 0.0)
        except Exception as e:
            logger.error("Failed to monitor outbox age: %s", e)
        await asyncio.sleep(5)


async def main():
    start_http_server(8002)
    logger.info("Prometheus metrics server started on :8002")

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")
    await producer.start()
    logger.info("Kafka producer started")

    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=10)
    logger.info("Database pool created")
    asyncio.create_task(monitor_outbox_age(pool))

    try:
        while True:
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    """SELECT event_id, request_id, payload, attempts, max_attempts 
                       FROM outbox WHERE published_at IS NULL ORDER BY event_id LIMIT 100 FOR UPDATE SKIP LOCKED"""
                )
                for r in rows:
                    if r["attempts"] >= r["max_attempts"]:
                        logger.error("Max attempts exceeded for event_id=%s", r["event_id"])
                        await conn.execute(
                            "UPDATE outbox SET last_error = 'max_attempts_exceeded' WHERE event_id = $1",
                            r["event_id"],
                        )
                        continue

                    try:
                        await producer.send_and_wait(
                            TOPIC, key=str(r["request_id"]).encode(), value=r["payload"].encode()
                        )
                        await conn.execute(
                            "UPDATE outbox SET published_at = now() WHERE event_id = $1",
                            r["event_id"],
                        )
                    except Exception as e:
                        logger.exception("Failed to publish event_id=%s", r["event_id"])
                        await conn.execute(
                            "UPDATE outbox SET attempts = attempts + 1, last_error = $2 WHERE event_id = $1",
                            r["event_id"],
                            str(e),
                        )
            await asyncio.sleep(POLL_INTERVAL)
    finally:
        await producer.stop()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
