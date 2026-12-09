"""Submit a measured batch and record end-to-end latency from the database.

End-to-end here is predicted_at - submitted_at. It is not the worker histogram
and not the UI poll interval. Message text is not printed and not stored in the report.
"""

import argparse
import json
import os
import platform
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from services.ui.client import fetch_request, latency_summary, submit_request  # noqa: E402

HAM = "Meeting tomorrow at six please confirm"
SPAM = "Claim your free cash prize now call today"


def host_info():
    info = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
    }
    if sys.platform == "darwin":
        try:
            raw = subprocess.check_output(
                ["sysctl", "-n", "hw.memsize"], text=True, timeout=5
            ).strip()
            info["memory_bytes"] = int(raw)
        except (OSError, subprocess.SubprocessError, ValueError):
            info["memory_bytes"] = None
    return info


def docker_stats():
    names = subprocess.run(
        ["docker", "compose", "ps", "--format", "{{.Name}}"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout.split()
    if not names:
        return []
    raw = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}",
            *names,
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=40,
    ).stdout
    rows = []
    for line in raw.splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            rows.append({"name": parts[0], "cpu": parts[1], "memory": parts[2]})
    return rows


def fetch_rows(ids):
    literals = []
    for value in ids:
        literals.append("'" + str(uuid.UUID(value)) + "'")
    sql = (
        "SELECT r.request_id::text, r.status, "
        "COALESCE((EXTRACT(EPOCH FROM (p.predicted_at - r.submitted_at)) * 1000)::text, ''), "
        "COALESCE(p.model_version, ''), "
        "COALESCE(EXTRACT(EPOCH FROM r.submitted_at)::text, ''), "
        "COALESCE(EXTRACT(EPOCH FROM p.predicted_at)::text, '') "
        "FROM requests r LEFT JOIN predictions p USING (request_id) "
        f"WHERE r.request_id IN ({','.join(literals)})"
    )
    result = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "sms",
            "-d",
            "sms",
            "-A",
            "-F",
            ",",
            "-t",
            "-c",
            sql,
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    rows = []
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        request_id, status, e2e_ms, model_version, submitted, predicted = line.split(",")
        rows.append(
            {
                "request_id": request_id,
                "status": status,
                "e2e_ms": float(e2e_ms) if e2e_ms else None,
                "model_version": model_version or None,
                "submitted_epoch": float(submitted) if submitted else None,
                "predicted_epoch": float(predicted) if predicted else None,
            }
        )
    return rows


def run(count, rate, base_url, timeout, output):
    if count < 1 or rate <= 0:
        raise SystemExit("count must be >= 1 and rate must be positive")
    interval = 1.0 / rate
    accepted = []
    accept_errors = 0
    visible_ms = []
    pending = {}
    started = time.perf_counter()
    for index in range(count):
        target = started + index * interval
        pause = target - time.perf_counter()
        if pause > 0:
            time.sleep(pause)
        text = HAM if index % 2 == 0 else SPAM
        code, body = submit_request(base_url, text, str(uuid.uuid4()), timeout=15)
        sent_at = time.perf_counter()
        if code != 202 or "request_id" not in body:
            accept_errors += 1
        else:
            accepted.append(body["request_id"])
            pending[body["request_id"]] = sent_at
    submit_finished = time.perf_counter()
    stats = []
    try:
        stats = docker_stats()
    except (OSError, subprocess.SubprocessError):
        stats = []
    deadline = time.perf_counter() + timeout
    while pending and time.perf_counter() < deadline:
        done = []
        for request_id, sent_at in pending.items():
            code, body = fetch_request(base_url, request_id, timeout=10)
            if code == 200 and body.get("status") in {"completed", "failed"}:
                visible_ms.append((time.perf_counter() - sent_at) * 1000)
                done.append(request_id)
        for request_id in done:
            pending.pop(request_id, None)
        if pending:
            time.sleep(0.4)
    wall_s = time.perf_counter() - started
    db_rows = fetch_rows(accepted) if accepted else []
    e2e_values = [row["e2e_ms"] for row in db_rows if row["e2e_ms"] is not None]
    submitted = [row["submitted_epoch"] for row in db_rows if row["submitted_epoch"] is not None]
    predicted = [row["predicted_epoch"] for row in db_rows if row["predicted_epoch"] is not None]
    span = max(predicted) - min(submitted) if submitted and predicted else None
    drain = max(predicted) - max(submitted) if submitted and predicted else None
    summary = latency_summary(e2e_values)
    visible = latency_summary(visible_ms)
    completed = sum(1 for row in db_rows if row["status"] == "completed")
    failed = sum(1 for row in db_rows if row["status"] == "failed")
    report = {
        "measured_at": datetime.now(timezone.utc).isoformat(),
        "definition": "e2e_ms = predictions.predicted_at - requests.submitted_at, milliseconds",
        "client_visible_definition": "time from HTTP 202 until the paced batch has been submitted and a later poll sees a terminal status; this includes the remaining send window and is not the per-request UI latency",
        "conditions": host_info(),
        "target_rate_per_s": rate,
        "requested": count,
        "accepted": len(accepted),
        "accept_errors": accept_errors,
        "completed": completed,
        "failed": failed,
        "still_pending": len(pending),
        "submit_window_s": round(submit_finished - started, 3),
        "wall_clock_s": round(wall_s, 3),
        "completed_per_s": None if not span or span <= 0 else round(completed / span, 4),
        "queue_drain_s": None if drain is None else round(drain, 4),
        "e2e_ms": {
            key: None if value is None else round(value, 3) for key, value in summary.items()
        },
        "client_visible_ms": {
            key: None if value is None else round(value, 3) for key, value in visible.items()
        },
        "goal_p95_under_5s_at_1_rps": bool(
            rate == 1
            and summary["p95_ms"] is not None
            and summary["p95_ms"] <= 5000
            and completed == count
        ),
        "model_versions": sorted({row["model_version"] for row in db_rows if row["model_version"]}),
        "container_stats": stats,
        "texts_recorded": False,
    }
    destination = Path(output)
    if not destination.is_absolute():
        destination = ROOT / destination
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(report, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
    printable = {
        key: report[key]
        for key in (
            "accepted",
            "completed",
            "failed",
            "still_pending",
            "accept_errors",
            "completed_per_s",
            "queue_drain_s",
            "e2e_ms",
            "goal_p95_under_5s_at_1_rps",
            "model_versions",
        )
    }
    print(json.dumps(printable, indent=2, ensure_ascii=True))
    print(f"wrote {destination}")
    return 0 if completed == len(accepted) and accept_errors == 0 and not pending else 1


def main():
    parser = argparse.ArgumentParser(description="Measure SMS accept-to-prediction latency")
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--rate", type=float, default=1.0)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--output", default="reports/e2e-benchmark.json")
    args = parser.parse_args()
    raise SystemExit(run(args.count, args.rate, args.base_url, args.timeout, args.output))


if __name__ == "__main__":
    main()
