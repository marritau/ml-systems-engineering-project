import hashlib
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from prometheus_client import Counter, Gauge, generate_latest, CONTENT_TYPE_LATEST
from pydantic import BaseModel, Field, field_validator
from starlette.responses import Response

from contracts.messages import RequestEvent

DB_DSN_DEFAULT = "postgresql://sms:sms_local_password@postgres:5432/sms"
logger = logging.getLogger("api")
pool = None
_metrics_error_logged = False

SUBMISSIONS = Counter("sms_api_submissions_total", "Submit outcomes", ["result"])
HTTP_RESPONSES = Counter("sms_api_http_responses_total", "HTTP responses", ["route", "status"])
QUEUE_DEPTH = Gauge("sms_queue_depth", "Requests still queued")
OUTBOX_UNPUBLISHED = Gauge("sms_outbox_unpublished", "Outbox rows not confirmed by Kafka")
BACKLOG_AGE = Gauge(
    "sms_backlog_oldest_age_seconds",
    "Max age of a queued request or an unpublished outbox row",
)
ETL_AGE = Gauge(
    "sms_etl_success_age_seconds",
    "Seconds since the last successful mart publish; 100000 means there is none",
)


def configure_logging():
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if logger.handlers:
        return
    directory = Path(os.environ.get("LOG_DIR", "logs"))
    directory.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter("%(message)s")
    file_handler = RotatingFileHandler(
        directory / "api.log", maxBytes=2_000_000, backupCount=3, encoding="utf-8"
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


configure_logging()


def route_label(path):
    known = {
        "/v1/requests",
        "/v1/history",
        "/v1/analytics",
        "/health/live",
        "/health/ready",
        "/metrics",
        "/docs",
        "/openapi.json",
        "/redoc",
    }
    if path in known:
        return path
    if path.startswith("/v1/requests/") and path.endswith("/feedback"):
        return "/v1/requests/{id}/feedback"
    if path.startswith("/v1/requests/"):
        return "/v1/requests/{id}"
    return "other"


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    dsn = os.environ.get("DATABASE_URL", DB_DSN_DEFAULT)
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=10)
    log_event("started")
    yield
    await pool.close()


app = FastAPI(
    title="SMS Spam Filter API",
    version="1.0.0",
    summary="Асинхронная предварительная проверка англоязычных SMS",
    description=(
        "Модератор отправляет текст. API сохраняет запрос и outbox в одной транзакции "
        "и возвращает 202. Предсказание появляется после ML worker. "
        "score — оценка класса spam, не калиброванная вероятность. "
        "Сервис не удаляет сообщения."
    ),
    lifespan=lifespan,
)


@app.middleware("http")
async def count_responses(request, call_next):
    response = await call_next(request)
    HTTP_RESPONSES.labels(route_label(request.url.path), str(response.status_code)).inc()
    if response.status_code >= 500:
        log_event("http_error", route=route_label(request.url.path), status=response.status_code)
    return response


class SubmitRequest(BaseModel):
    text: str = Field(..., min_length=1, max_length=2000)

    @field_validator("text")
    @classmethod
    def nonblank(cls, value):
        if not value.strip():
            raise ValueError("Text must not be blank")
        return value


class FeedbackRequest(BaseModel):
    label: str = Field(..., pattern="^(spam|ham)$")


class PredictionOut(BaseModel):
    label: str
    score: float
    threshold: float
    model_version: str


class FeedbackOut(BaseModel):
    label: str
    updated_at: str | None = None


class RequestOut(BaseModel):
    request_id: str
    status: str
    text: str | None = None
    submitted_at: str | None = None
    error_code: str | None = None
    prediction: PredictionOut | None = None
    feedback: FeedbackOut | None = None


class SubmitOut(BaseModel):
    request_id: str
    status: str


class HistoryOut(BaseModel):
    items: list[RequestOut]
    total: int


def get_db():
    return pool


def _parse_ts(value, name):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"Invalid {name}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _jsonable(value):
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _request_item(row):
    item = {
        "request_id": str(row["request_id"]),
        "status": row["status"],
        "text": row["text"],
        "submitted_at": _jsonable(row["submitted_at"]),
        "error_code": row["error_code"],
    }
    if row["label"] is not None:
        item["prediction"] = {
            "label": row["label"],
            "score": float(row["score"]),
            "threshold": float(row["threshold"]),
            "model_version": row["model_version"],
        }
    if row["corrected_label"] is not None:
        item["feedback"] = {
            "label": row["corrected_label"],
            "updated_at": _jsonable(row["updated_at"]),
        }
    return item


REQUEST_COLUMNS = """
    r.request_id, r.status, r.text, r.submitted_at, r.error_code,
    p.label, p.score, p.threshold, p.model_version,
    f.corrected_label, f.updated_at
"""


@app.post("/v1/requests", status_code=202, response_model=SubmitOut)
async def submit_request(
    body: SubmitRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    db=Depends(get_db),
):
    try:
        uuid.UUID(idempotency_key)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid Idempotency-Key UUID") from exc

    payload_hash = hashlib.sha256(body.text.encode("utf-8")).hexdigest()

    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT request_id, payload_hash, status FROM requests WHERE idempotency_key = $1",
            idempotency_key,
        )
        if row:
            if row["payload_hash"] != payload_hash:
                SUBMISSIONS.labels("conflict").inc()
                log_event("conflict", request_id=str(row["request_id"]))
                raise HTTPException(
                    status_code=409, detail="Idempotency-Key conflict: different text"
                )
            SUBMISSIONS.labels("replay").inc()
            log_event("replay", request_id=str(row["request_id"]), status=row["status"])
            return {"request_id": str(row["request_id"]), "status": row["status"]}

        request_id = uuid.uuid4()
        submitted_at = datetime.now(timezone.utc)
        event = RequestEvent(
            schema_version=1, request_id=request_id, text=body.text, submitted_at=submitted_at
        )
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO requests
                   (request_id, idempotency_key, text, payload_hash, submitted_at, status)
                   VALUES ($1, $2, $3, $4, $5, 'queued')""",
                request_id,
                idempotency_key,
                body.text,
                payload_hash,
                submitted_at,
            )
            await conn.execute(
                """INSERT INTO outbox (event_id, request_id, payload, attempts, max_attempts)
                   VALUES ($1, $2, $3, 0, 10)""",
                uuid.uuid4(),
                request_id,
                event.model_dump_json(),
            )
    SUBMISSIONS.labels("accepted").inc()
    log_event("accepted", request_id=str(request_id), status="queued")
    return {"request_id": str(request_id), "status": "queued"}


@app.get(
    "/v1/requests/{request_id}",
    response_model=RequestOut,
    response_model_exclude_none=True,
)
async def get_request(request_id: str, db=Depends(get_db)):
    try:
        uuid.UUID(request_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid request_id UUID") from exc

    async with db.acquire() as conn:
        row = await conn.fetchrow(
            f"""SELECT {REQUEST_COLUMNS}
                FROM requests r
                LEFT JOIN predictions p ON r.request_id = p.request_id
                LEFT JOIN feedback f ON r.request_id = f.request_id
                WHERE r.request_id = $1""",
            request_id,
        )
        if not row:
            raise HTTPException(status_code=404, detail="Request not found")
        return _request_item(row)


@app.post("/v1/requests/{request_id}/feedback")
async def submit_feedback(request_id: str, body: FeedbackRequest, db=Depends(get_db)):
    try:
        uuid.UUID(request_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid request_id UUID") from exc

    async with db.acquire() as conn:
        row = await conn.fetchrow("SELECT status FROM requests WHERE request_id = $1", request_id)
        if not row:
            raise HTTPException(status_code=404, detail="Request not found")
        if row["status"] != "completed":
            raise HTTPException(
                status_code=409, detail="Feedback only allowed for completed requests"
            )
        await conn.execute(
            """INSERT INTO feedback (request_id, corrected_label, updated_at)
               VALUES ($1, $2, NOW())
               ON CONFLICT (request_id) DO UPDATE
               SET corrected_label = $2, updated_at = NOW()""",
            request_id,
            body.label,
        )
    log_event("feedback", request_id=request_id, label=body.label)
    return {"status": "ok"}


@app.get("/v1/history", response_model=HistoryOut, response_model_exclude_none=True)
async def get_history(
    label: str | None = Query(None),
    model_version: str | None = Query(None),
    from_time: str | None = Query(None, alias="from"),
    to_time: str | None = Query(None, alias="to"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db=Depends(get_db),
):
    if label and label not in {"ham", "spam"}:
        raise HTTPException(status_code=422, detail="label must be ham or spam")
    start = _parse_ts(from_time, "from")
    end = _parse_ts(to_time, "to")
    where_clauses = []
    params = []
    param_idx = 1
    if label:
        where_clauses.append(f"p.label = ${param_idx}")
        params.append(label)
        param_idx += 1
    if model_version:
        where_clauses.append(f"p.model_version = ${param_idx}")
        params.append(model_version)
        param_idx += 1
    if start:
        where_clauses.append(f"r.submitted_at >= ${param_idx}")
        params.append(start)
        param_idx += 1
    if end:
        where_clauses.append(f"r.submitted_at <= ${param_idx}")
        params.append(end)
        param_idx += 1
    where_sql = " AND ".join(where_clauses) if where_clauses else "TRUE"
    joins = """
        FROM requests r
        LEFT JOIN predictions p ON r.request_id = p.request_id
        LEFT JOIN feedback f ON r.request_id = f.request_id
    """
    async with db.acquire() as conn:
        count_row = await conn.fetchrow(
            f"SELECT COUNT(*) AS count {joins} WHERE {where_sql}",
            *params,
        )
        rows = await conn.fetch(
            f"""SELECT {REQUEST_COLUMNS}
                {joins}
                WHERE {where_sql}
                ORDER BY r.submitted_at DESC
                LIMIT ${param_idx} OFFSET ${param_idx + 1}""",
            *params,
            limit,
            offset,
        )
    return {"items": [_request_item(row) for row in rows], "total": count_row["count"]}


def _row(row):
    if row is None:
        return None
    return {key: _jsonable(value) for key, value in dict(row).items()}


@app.get("/v1/analytics")
async def get_analytics(
    from_time: str | None = Query(None, alias="from"),
    to_time: str | None = Query(None, alias="to"),
    db=Depends(get_db),
):
    """Marts from the latest successful ETL. from/to filter hourly and quality rows.

    The queue snapshot is the operational point at data_cutoff and is not sliced by from/to.
    precision, recall and coverage stay null when their denominator is zero.
    """
    start = _parse_ts(from_time, "from")
    end = _parse_ts(to_time, "to")
    if start and end and start > end:
        raise HTTPException(status_code=422, detail="from is after to")
    empty = {"last_successful_etl": None, "data_cutoff": None, "row_count": None, "marts": {}}
    try:
        async with db.acquire() as conn:
            run = await conn.fetchrow(
                """SELECT completed_at, data_cutoff, row_count
                   FROM etl_runs WHERE status = 'success'
                   ORDER BY completed_at DESC LIMIT 1"""
            )
            hourly = await conn.fetch(
                """SELECT hour_utc, model_version, prediction_count, flagged_count, flagged_share,
                          latency_avg_ms, latency_p50_ms, latency_p95_ms, e2e_avg_ms
                   FROM mart_hourly_predictions
                   WHERE ($1::timestamptz IS NULL OR hour_utc >= $1)
                     AND ($2::timestamptz IS NULL OR hour_utc <= $2)
                   ORDER BY hour_utc DESC LIMIT 168""",
                start,
                end,
            )
            quality = await conn.fetch(
                """SELECT period_start, period_end, model_version, prediction_count, labeled_count,
                          tp, fp, tn, fn, precision, recall, feedback_coverage
                   FROM mart_review_quality
                   WHERE ($1::timestamptz IS NULL OR period_end > $1)
                     AND ($2::timestamptz IS NULL OR period_start <= $2)
                   ORDER BY period_start DESC LIMIT 31""",
                start,
                end,
            )
            features = await conn.fetch(
                """SELECT hour_utc, model_version, message_count, avg_char_length,
                          digit_share, url_like_count
                   FROM mart_hourly_text_features
                   WHERE ($1::timestamptz IS NULL OR hour_utc >= $1)
                     AND ($2::timestamptz IS NULL OR hour_utc <= $2)
                   ORDER BY hour_utc DESC LIMIT 168""",
                start,
                end,
            )
            queue = await conn.fetchrow(
                """SELECT snapshot_at, queued_count, failed_count, completed_count,
                          oldest_queued_age_seconds, unpublished_outbox_count,
                          oldest_unpublished_age_seconds
                   FROM mart_queue_snapshot ORDER BY snapshot_at DESC LIMIT 1"""
            )
    except (asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError):
        return empty
    return {
        "last_successful_etl": _jsonable(run["completed_at"]) if run else None,
        "data_cutoff": _jsonable(run["data_cutoff"]) if run else None,
        "row_count": run["row_count"] if run else None,
        "marts": {
            "hourly_predictions": [_row(item) for item in hourly],
            "review_quality": [_row(item) for item in quality],
            "text_features": [_row(item) for item in features],
            "queue": _row(queue),
        },
    }


@app.get("/health/live")
async def health_live():
    return {"status": "alive"}


@app.get("/health/ready")
async def health_ready():
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ready"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Database not ready") from exc


async def refresh_ops_metrics():
    global _metrics_error_logged
    if pool is None:
        ETL_AGE.set(100000)
        return
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT
                     (SELECT count(*) FROM requests WHERE status = 'queued') AS queued,
                     (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS unpublished,
                     (SELECT EXTRACT(EPOCH FROM (now() - min(submitted_at)))
                        FROM requests WHERE status = 'queued') AS queued_age,
                     (SELECT EXTRACT(EPOCH FROM (now() - min(r.submitted_at)))
                        FROM outbox o JOIN requests r USING (request_id)
                        WHERE o.published_at IS NULL) AS outbox_age,
                     (SELECT EXTRACT(EPOCH FROM (now() - max(completed_at)))
                        FROM etl_runs WHERE status = 'success') AS etl_age"""
            )
    except Exception as exc:
        if not _metrics_error_logged:
            log_event("metrics_unavailable", error_type=type(exc).__name__)
            _metrics_error_logged = True
        ETL_AGE.set(100000)
        return
    ages = [float(value) for value in (row["queued_age"], row["outbox_age"]) if value is not None]
    QUEUE_DEPTH.set(float(row["queued"] or 0))
    OUTBOX_UNPUBLISHED.set(float(row["unpublished"] or 0))
    BACKLOG_AGE.set(max(ages) if ages else 0.0)
    ETL_AGE.set(float(row["etl_age"]) if row["etl_age"] is not None else 100000.0)


@app.get("/metrics")
async def metrics():
    await refresh_ops_metrics()
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
