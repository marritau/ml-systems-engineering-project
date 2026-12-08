"""Sequential per-partition consumer: persist first, commit offset second."""

import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import signal
import time

from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Histogram, start_http_server
import psycopg

from contracts.messages import RequestEvent
from ml.scorer import Scorer

PROCESSED = Counter("sms_worker_processed_total", "Confirmed predictions", ["label"])
FAILURES = Counter("sms_worker_errors_total", "Processing errors", ["kind"])
DURATION = Histogram("sms_worker_processing_seconds", "Inference and persistence duration")
logger = logging.getLogger("worker")


def persist(connection, event, result, duration_ms):
    with connection.transaction():
        row = connection.execute(
            "SELECT text, status FROM requests WHERE request_id=%s FOR UPDATE", (event.request_id,)
        ).fetchone()
        if row is None:
            raise ValueError("unknown_request")
        if row[0] != event.text:
            raise ValueError("payload_mismatch")
        if row[1] != "queued":
            return False
        connection.execute(
            """INSERT INTO predictions
            (request_id,label,score,threshold,model_version,processing_ms)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (request_id) DO NOTHING""",
            (
                event.request_id,
                result["label"],
                result["score"],
                result["threshold"],
                result["model_version"],
                duration_ms,
            ),
        )
        connection.execute(
            "UPDATE requests SET status='completed',error_code=NULL WHERE request_id=%s",
            (event.request_id,),
        )
    return True


def dead_letter(producer, topic, message, reason):
    errors = []

    def delivered(error, _):
        if error:
            errors.append(str(error))

    # Do not copy message text into logs or dead-letter payloads.
    producer.produce(
        topic,
        value=json.dumps(
            {
                "schema_version": 1,
                "reason": reason,
                "source_topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
            }
        ).encode(),
        callback=delivered,
    )
    remaining = producer.flush(15)
    if remaining or errors:
        raise RuntimeError("Dead-letter delivery not confirmed")


def handle(message, consumer, producer, scorer, connect, dlq):
    try:
        event = RequestEvent.model_validate_json(message.value())
    except ValueError:
        dead_letter(producer, dlq, message, "invalid_event")
        consumer.commit(message=message, asynchronous=False)
        FAILURES.labels("invalid_event").inc()
        return
    start = time.perf_counter()
    result = scorer.predict([event.text])[0]
    try:
        with connect() as connection:
            inserted = persist(connection, event, result, (time.perf_counter() - start) * 1000)
    except ValueError as exc:
        dead_letter(producer, dlq, message, str(exc))
        consumer.commit(message=message, asynchronous=False)
        FAILURES.labels("contract").inc()
        return
    consumer.commit(message=message, asynchronous=False)
    DURATION.observe(time.perf_counter() - start)
    if inserted:
        PROCESSED.labels(result["label"]).inc()
    logger.info(
        json.dumps(
            {
                "event": "completed",
                "request_id": str(event.request_id),
                "model_version": scorer.version,
                "duplicate": not inserted,
            }
        )
    )


def main():
    Path("logs").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        handlers=[
            logging.StreamHandler(),
            RotatingFileHandler("logs/worker.log", maxBytes=2_000_000, backupCount=3),
        ],
    )
    scorer = Scorer(os.environ.get("MODEL_DIR", "models"))
    broker = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": os.environ.get("KAFKA_GROUP_ID", "sms-worker-v1"),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    producer = Producer({"bootstrap.servers": broker, "enable.idempotence": True})
    consumer.subscribe([os.environ.get("KAFKA_REQUESTS_TOPIC", "sms.requests")])
    start_http_server(8001)
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def connect():
        return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5)

    try:
        while running:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                FAILURES.labels("broker").inc()
                time.sleep(1)
                continue
            try:
                handle(
                    message,
                    consumer,
                    producer,
                    scorer,
                    connect,
                    os.environ.get("KAFKA_DLQ_TOPIC", "sms.dead_letter"),
                )
            except Exception:
                FAILURES.labels("retry").inc()
                logger.error(
                    json.dumps(
                        {
                            "event": "restart_for_replay",
                            "partition": message.partition(),
                            "offset": message.offset(),
                        }
                    )
                )
                # Restart the consumer rather than blocking poll through a rebalance.
                # The uncommitted record is replayed after the service restarts.
                time.sleep(2)
                raise
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
