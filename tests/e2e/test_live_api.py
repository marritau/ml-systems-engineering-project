"""Full path through the running stack: API, outbox, Kafka, worker, feedback, Grafana.

SMS_E2E=1 enables this module. It does not start or stop containers.
"""

import base64
import json
import os
import time
import urllib.parse
import urllib.request
import uuid

import pytest

from services.ui.client import (
    fetch_analytics,
    fetch_history,
    fetch_request,
    parse_messages_csv,
    submit_feedback,
    submit_request,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("SMS_E2E") != "1", reason="Requires the Compose stack"
)

API = os.environ.get("API_BASE_URL", "http://localhost:8000")
HAM = "Meeting tomorrow at six please confirm"
SPAM = "Claim your free cash prize now call today"


def wait_done(request_id, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        code, body = fetch_request(API, request_id)
        last = (code, body)
        if code == 200 and body.get("status") in {"completed", "failed"}:
            return code, body
        time.sleep(0.5)
    raise AssertionError(f"request stayed unfinished: {last}")


def auth_json(url, timeout=10):
    token = base64.b64encode(b"admin:admin").decode()
    request = urllib.request.Request(url, headers={"Authorization": f"Basic {token}"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.status, json.loads(response.read().decode())


def retry(action, timeout=60):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            return action()
        except Exception as exc:
            last = exc
            time.sleep(2)
    raise AssertionError(last)


def test_single_request_is_scored_once_and_can_be_corrected():
    key = str(uuid.uuid4())
    code, created = submit_request(API, HAM, key)
    assert code == 202
    replay_code, replay = submit_request(API, HAM, key)
    assert replay_code == 202
    assert replay["request_id"] == created["request_id"]
    conflict_code, _ = submit_request(API, HAM + " changed", key)
    assert conflict_code == 409

    code, done = wait_done(created["request_id"])
    assert code == 200
    assert done["status"] == "completed"
    assert done["prediction"]["label"] in {"ham", "spam"}
    assert done["prediction"]["model_version"].startswith("sms-v1-")
    assert 0 <= done["prediction"]["score"] <= 1
    assert done["text"] == HAM

    feedback_code, _ = submit_feedback(API, created["request_id"], "ham")
    assert feedback_code == 200
    _, again = fetch_request(API, created["request_id"])
    assert again["feedback"]["label"] == "ham"
    label = again["prediction"]["label"]
    other = "spam" if label == "ham" else "ham"
    _, matched = fetch_history(
        API, {"label": label, "model_version": again["prediction"]["model_version"], "limit": 100}
    )
    _, unmatched = fetch_history(API, {"label": other, "limit": 100})
    assert any(item["request_id"] == created["request_id"] for item in matched["items"])
    assert all(item["request_id"] != created["request_id"] for item in unmatched["items"])


def test_obvious_spam_example_and_sample_batch():
    code, created = submit_request(API, SPAM, str(uuid.uuid4()))
    assert code == 202
    _, done = wait_done(created["request_id"])
    assert done["status"] == "completed"
    assert done["prediction"]["label"] == "spam"

    texts = parse_messages_csv((Path_sample()).read_bytes())
    assert 1 < len(texts) <= 1000
    ids = []
    for text in texts[:3]:
        status, body = submit_request(API, text, str(uuid.uuid4()))
        assert status == 202
        ids.append(body["request_id"])
    for request_id in ids:
        _, body = wait_done(request_id)
        assert body["status"] == "completed"
        assert body["prediction"]["model_version"]


def Path_sample():
    from pathlib import Path

    return Path(__file__).resolve().parents[2] / "services/ui/sample_messages.csv"


def test_analytics_and_docs_and_metrics():
    code, body = fetch_analytics(API)
    assert code == 200
    assert "marts" in body
    docs = urllib.request.urlopen(API + "/docs", timeout=10)
    page = docs.read().decode()
    assert docs.status == 200
    assert "SMS Spam Filter API" in page
    metrics = urllib.request.urlopen(API + "/metrics", timeout=10).read().decode()
    assert "sms_backlog_oldest_age_seconds" in metrics
    assert "sms_etl_success_age_seconds" in metrics


def test_prometheus_and_grafana_are_provisioned():
    def prometheus_ready():
        url = "http://localhost:9095/api/v1/query?" + urllib.parse.urlencode(
            {"query": "sms_queue_depth"}
        )
        with urllib.request.urlopen(url, timeout=10) as response:
            payload = json.loads(response.read().decode())
        assert payload["status"] == "success"
        assert payload["data"]["result"]
        return payload

    retry(prometheus_ready, timeout=45)

    def grafana_ready():
        status, dashboards = auth_json("http://localhost:3002/api/search?type=dash-db")
        assert status == 200
        titles = {item["title"] for item in dashboards}
        assert "SMS operations" in titles
        assert "SMS quality" in titles
        _, rules = auth_json("http://localhost:3002/api/v1/provisioning/alert-rules")
        uids = {item["uid"] for item in rules}
        assert "sms-stuck-queue" in uids
        assert "sms-stale-marts" in uids
        _, datasources = auth_json("http://localhost:3002/api/datasources")
        by_uid = {item["uid"]: item["type"] for item in datasources}
        assert by_uid.get("prometheus") == "prometheus"
        # Grafana 11 reports the bundled Postgres plugin under this id.
        assert by_uid.get("postgres") in {"postgres", "grafana-postgresql-datasource"}
        _, postgres_health = auth_json("http://localhost:3002/api/datasources/uid/postgres/health")
        assert "OK" in json.dumps(postgres_health)

    retry(grafana_ready, timeout=90)
