import hashlib
import uuid
import logging
from datetime import datetime, timezone
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException, Header, Depends, Query
from pydantic import BaseModel, Field, field_validator
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

from contracts.messages import RequestEvent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DB_DSN = "postgresql://sms:sms_local_password@postgres:5432/sms"
pool = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await asyncpg.create_pool(DB_DSN, min_size=2, max_size=10)
    yield
    await pool.close()


app = FastAPI(title="SMS Spam Filter API", version="1.0.0", lifespan=lifespan)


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


def get_db():
    return pool


@app.post("/v1/requests", status_code=202)
async def submit_request(
    body: SubmitRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    db=Depends(get_db),
):
    try:
        uuid.UUID(idempotency_key)
    except ValueError:
        raise HTTPException(status_code=422, detail="Invalid Idempotency-Key UUID")

    payload_hash = hashlib.sha256(body.text.encode("utf-8")).hexdigest()

    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT request_id, payload_hash, status FROM requests WHERE idempotency_key = $1",
            idempotency_key,
        )
        if row:
            if row["payload_hash"] != payload_hash:
                raise HTTPException(
                    status_code=409, detail="Idempotency-Key conflict: different text"
                )
            return {"request_id": str(row["request_id"]), "status": row["status"]}

        request_id = uuid.uuid4()
        submitted_at = datetime.now(timezone.utc)

        event = RequestEvent(
            schema_version=1, request_id=request_id, text=body.text, submitted_at=submitted_at
        )

        async with conn.transaction():
            await conn.execute(
                """INSERT INTO requests (request_id, idempotency_key, text, payload_hash, submitted_at, status)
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

    return {"request_id": str(request_id), "status": "queued"}


@app.get("/v1/requests/{request_id}")
async def get_request(request_id: str, db=Depends(get_db)):
    try:
        uuid.UUID(request_id)
    except ValueError:
        raise HTTPException(status_code=422, detail="Invalid request_id UUID")

    async with db.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT r.request_id, r.status, r.text, r.submitted_at,
                      p.label, p.score, p.threshold, p.model_version
               FROM requests r LEFT JOIN predictions p ON r.request_id = p.request_id
               WHERE r.request_id = $1""",
            request_id,
        )
        if not row:
            raise HTTPException(status_code=404, detail="Request not found")

        result = {
            "request_id": str(row["request_id"]),
            "status": row["status"],
            "text": row["text"],
            "submitted_at": row["submitted_at"].isoformat() if row["submitted_at"] else None,
        }
        if row["status"] == "completed" and row["label"]:
            result["prediction"] = {
                "label": row["label"],
                "score": row["score"],
                "threshold": row["threshold"],
                "model_version": row["model_version"],
            }
        return result


@app.post("/v1/requests/{request_id}/feedback")
async def submit_feedback(request_id: str, body: FeedbackRequest, db=Depends(get_db)):
    try:
        uuid.UUID(request_id)
    except ValueError:
        raise HTTPException(status_code=422, detail="Invalid request_id UUID")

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
               ON CONFLICT (request_id) DO UPDATE SET corrected_label = $2, updated_at = NOW()""",
            request_id,
            body.label,
        )
    return {"status": "ok"}


@app.get("/v1/history")
async def get_history(
    label: str | None = Query(None),
    model_version: str | None = Query(None),
    from_time: str | None = Query(None, alias="from"),
    to_time: str | None = Query(None, alias="to"),
    limit: int = Query(50, le=500),
    offset: int = Query(0, ge=0),
    db=Depends(get_db),
):
    async with db.acquire() as conn:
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
        if from_time:
            where_clauses.append(f"r.submitted_at >= ${param_idx}::timestamptz")
            params.append(from_time)
            param_idx += 1
        if to_time:
            where_clauses.append(f"r.submitted_at <= ${param_idx}::timestamptz")
            params.append(to_time)
            param_idx += 1

        where_sql = " AND ".join(where_clauses) if where_clauses else "TRUE"

        count_row = await conn.fetchrow(
            f"SELECT COUNT(*) FROM requests r LEFT JOIN predictions p ON r.request_id = p.request_id WHERE {where_sql}",
            *params,
        )

        rows = await conn.fetch(
            f"""SELECT r.request_id, r.status, r.text, r.submitted_at, p.label, p.score, p.threshold, p.model_version
                FROM requests r LEFT JOIN predictions p ON r.request_id = p.request_id
                WHERE {where_sql} ORDER BY r.submitted_at DESC LIMIT ${param_idx} OFFSET ${param_idx + 1}""",
            *params,
            limit,
            offset,
        )

        items = []
        for row in rows:
            item = {
                "request_id": str(row["request_id"]),
                "status": row["status"],
                "text": row["text"],
                "submitted_at": row["submitted_at"].isoformat() if row["submitted_at"] else None,
            }
            if row["label"]:
                item["prediction"] = {
                    "label": row["label"],
                    "score": row["score"],
                    "threshold": row["threshold"],
                    "model_version": row["model_version"],
                }
            items.append(item)

        return {"items": items, "total": count_row["count"]}


def _jsonable(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def _row(row):
    if row is None:
        return None
    return {key: _jsonable(value) for key, value in dict(row).items()}


@app.get("/v1/analytics")
async def get_analytics(db=Depends(get_db)):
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
                   FROM mart_hourly_predictions ORDER BY hour_utc DESC LIMIT 168"""
            )
            quality = await conn.fetch(
                """SELECT period_start, period_end, model_version, prediction_count, labeled_count,
                          tp, fp, tn, fn, precision, recall, feedback_coverage
                   FROM mart_review_quality ORDER BY period_start DESC LIMIT 31"""
            )
            features = await conn.fetch(
                """SELECT hour_utc, model_version, message_count, avg_char_length,
                          digit_share, url_like_count
                   FROM mart_hourly_text_features ORDER BY hour_utc DESC LIMIT 168"""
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
    global pool
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ready"}
    except Exception:
        raise HTTPException(status_code=503, detail="Database not ready")


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
