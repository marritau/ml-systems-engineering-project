from services.ui.client import format_error, join_url, latency_summary, parse_messages_csv
import pytest


def test_csv_reads_text_column_and_keeps_commas():
    texts = parse_messages_csv('text,note\n"hello, team",x\nsecond,y\n'.encode())
    assert texts == ["hello, team", "second"]


def test_csv_accepts_semicolon_and_bom():
    raw = "\ufefftext;note\nhello;x\n".encode("utf-8")
    assert parse_messages_csv(raw) == ["hello"]


def test_csv_rejects_missing_column_blank_rows_and_overflow_without_echoing_text():
    with pytest.raises(ValueError, match="missing_column"):
        parse_messages_csv(b"message\nsecret-body\n")
    with pytest.raises(ValueError, match="invalid_row") as blank:
        parse_messages_csv("text\nsuper-secret-phrase\n   \n".encode())
    assert "super-secret-phrase" not in str(blank.value)
    with pytest.raises(ValueError, match="too_many"):
        parse_messages_csv(b"text\na\nb\n", limit=1)
    with pytest.raises(ValueError, match="empty"):
        parse_messages_csv(b"text\n")
    with pytest.raises(ValueError, match="encoding"):
        parse_messages_csv("text\nпривет".encode("utf-16"))


def test_history_query_encodes_time_filter():
    url = join_url(
        "http://api:8000/",
        "/v1/history",
        {"label": "spam", "from": "2026-12-09T00:00:00Z", "empty": ""},
    )
    assert url.startswith("http://api:8000/v1/history?")
    assert "label=spam" in url
    assert "from=2026-12-09T00%3A00%3A00Z" in url
    assert "empty=" not in url


def test_format_error_uses_message_not_raw_input():
    body = {
        "detail": [{"loc": ["body", "text"], "msg": "Text must not be blank", "input": "secret"}]
    }
    rendered = format_error(body)
    assert "Text must not be blank" in rendered
    assert "secret" not in rendered


def test_latency_summary_interpolates_and_stays_empty():
    summary = latency_summary([10, 30, 20])
    assert summary["count"] == 3
    assert summary["p50_ms"] == 20
    assert summary["p95_ms"] == pytest.approx(29)
    assert latency_summary([])["p95_ms"] is None
