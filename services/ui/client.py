"""HTTP and CSV helpers shared by the Streamlit UI and the end-to-end checks.

Message text is sent to the API and is not written to logs from this module.
"""

import csv
import io
import json
import urllib.error
import urllib.parse
import urllib.request

BATCH_LIMIT = 1000
TEXT_MAX = 2000


def join_url(base, path, params=None):
    query = {
        key: value for key, value in (params or {}).items() if value is not None and value != ""
    }
    url = base.rstrip("/") + path
    if query:
        return url + "?" + urllib.parse.urlencode(query)
    return url


def format_error(body):
    detail = body.get("detail") if isinstance(body, dict) else body
    if isinstance(detail, list):
        parts = []
        for item in detail:
            if isinstance(item, dict):
                message = str(item.get("msg") or "invalid request")
                location = ".".join(str(part) for part in item.get("loc") or [])
                parts.append(f"{location}: {message}" if location else message)
            else:
                parts.append(str(item))
        return "; ".join(parts) or "request failed"
    if detail:
        return str(detail)
    return "request failed"


def request_json(method, url, payload=None, headers=None, timeout=15):
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request_headers = {"Accept": "application/json"}
    if payload is not None:
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    request = urllib.request.Request(url, data=data, headers=request_headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            body = json.loads(raw) if raw else {}
            return response.status, body
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            body = {"detail": "API returned a non-JSON error"}
        return exc.code, body
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", exc)
        return 0, {"detail": f"API unavailable: {reason}"}


def submit_request(base_url, text, idempotency_key, timeout=15):
    return request_json(
        "POST",
        join_url(base_url, "/v1/requests"),
        {"text": text},
        headers={"Idempotency-Key": idempotency_key},
        timeout=timeout,
    )


def fetch_request(base_url, request_id, timeout=15):
    return request_json("GET", join_url(base_url, f"/v1/requests/{request_id}"), timeout=timeout)


def submit_feedback(base_url, request_id, label, timeout=15):
    return request_json(
        "POST",
        join_url(base_url, f"/v1/requests/{request_id}/feedback"),
        {"label": label},
        timeout=timeout,
    )


def fetch_history(base_url, params, timeout=15):
    return request_json("GET", join_url(base_url, "/v1/history", params), timeout=timeout)


def fetch_analytics(base_url, params=None, timeout=15):
    return request_json("GET", join_url(base_url, "/v1/analytics", params), timeout=timeout)


def parse_messages_csv(raw, limit=BATCH_LIMIT):
    """Return message texts. Raises ValueError with a stable code prefix.

    The error text never includes the message body.
    """
    if isinstance(raw, str):
        raw = raw.encode("utf-8")
    try:
        decoded = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError("encoding: Файл должен быть в UTF-8") from exc
    first_line = decoded.splitlines()[0] if decoded.splitlines() else ""
    delimiter = ";" if first_line.count(";") > first_line.count(",") else ","
    try:
        reader = csv.DictReader(io.StringIO(decoded), delimiter=delimiter)
        if not reader.fieldnames:
            raise ValueError("missing_column: В CSV нужна строка заголовка с колонкой text")
        cleaned = [name.strip() if name else "" for name in reader.fieldnames]
        if "text" not in cleaned:
            raise ValueError("missing_column: В CSV нужна колонка text")
        text_key = reader.fieldnames[cleaned.index("text")]
        rows = list(reader)
    except csv.Error as exc:
        raise ValueError("encoding: CSV не разобран") from exc
    if len(rows) > limit:
        raise ValueError(f"too_many: В пакете больше {limit} строк. Лимит демонстрации — {limit}")
    if not rows:
        raise ValueError("empty: В CSV нет строк с сообщениями")
    texts = []
    bad_rows = []
    for offset, row in enumerate(rows, start=2):
        value = row.get(text_key)
        if value is None or not str(value).strip() or len(str(value)) > TEXT_MAX:
            bad_rows.append(offset)
            continue
        texts.append(str(value))
    if bad_rows:
        shown = ", ".join(str(number) for number in bad_rows[:8])
        extra = "" if len(bad_rows) <= 8 else f" и ещё {len(bad_rows) - 8}"
        raise ValueError(
            "invalid_row: Пустой или слишком длинный текст в строках "
            f"{shown}{extra}. Текст сообщения в ошибку не копируется"
        )
    return texts


def latency_summary(values_ms):
    """Linear percentile between sorted samples. Empty input has no percentile."""
    samples = sorted(float(value) for value in values_ms)
    count = len(samples)

    def pick(quantile):
        if count == 0:
            return None
        if count == 1:
            return samples[0]
        position = (count - 1) * quantile
        lower = int(position)
        upper = min(lower + 1, count - 1)
        weight = position - lower
        return samples[lower] * (1 - weight) + samples[upper] * weight

    return {
        "count": count,
        "min_ms": samples[0] if samples else None,
        "p50_ms": pick(0.50),
        "p95_ms": pick(0.95),
        "max_ms": samples[-1] if samples else None,
    }
