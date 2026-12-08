from unittest.mock import Mock, patch

import pytest

from contracts.messages import RequestEvent
from services.worker.app import dead_letter, handle, persist


def request():
    return RequestEvent.model_validate(
        {
            "schema_version": 1,
            "request_id": "8c27ca77-0c44-4e42-9ba9-95d657d9dcc1",
            "text": "hello",
            "submitted_at": "2026-12-08T12:00:00Z",
        }
    )


def test_persist_duplicate_skips_insert():
    conn = Mock()
    conn.transaction.return_value = Mock(__enter__=Mock(), __exit__=Mock(return_value=False))
    conn.execute.return_value.fetchone.return_value = ("hello", "completed")
    assert persist(conn, request(), {}, 0) is False
    assert conn.execute.call_count == 1


def test_persist_writes_result_and_status():
    conn = Mock()
    conn.transaction.return_value = Mock(__enter__=Mock(), __exit__=Mock(return_value=False))
    conn.execute.return_value.fetchone.return_value = ("hello", "queued")
    result = dict(label="ham", score=0.1, threshold=0.5, model_version="test")
    assert persist(conn, request(), result, 1) is True
    assert conn.execute.call_count == 3


def test_delivery_failure_never_commits():
    message = Mock()
    message.value.return_value = request().model_dump_json().encode()
    consumer = Mock()
    scorer = Mock()
    scorer.predict.return_value = [{}]
    with pytest.raises(ConnectionError):
        handle(message, consumer, Mock(), scorer, Mock(side_effect=ConnectionError), "dlq")
    consumer.commit.assert_not_called()


def test_commit_happens_after_connection_exit():
    events = []
    message = Mock()
    message.value.return_value = request().model_dump_json().encode()
    context = Mock(
        __enter__=Mock(return_value=Mock()),
        __exit__=Mock(side_effect=lambda *_: events.append("persisted")),
    )
    consumer = Mock()
    consumer.commit.side_effect = lambda **_: events.append("committed")
    scorer = Mock()
    scorer.predict.return_value = [{}]
    scorer.version = "test"
    with patch("services.worker.app.persist", return_value=False):
        handle(message, consumer, Mock(), scorer, lambda: context, "dlq")
    assert events == ["persisted", "committed"]


def test_invalid_event_commits_only_after_dlq():
    message = Mock()
    message.value.return_value = b"not json"
    message.topic.return_value = "requests"
    message.partition.return_value = 0
    message.offset.return_value = 1
    consumer = Mock()
    producer = Mock()
    producer.flush.return_value = 1
    with pytest.raises(RuntimeError):
        handle(message, consumer, producer, Mock(), Mock(), "dlq")
    consumer.commit.assert_not_called()
    producer.flush.return_value = 0
    handle(message, consumer, producer, Mock(), Mock(), "dlq")
    consumer.commit.assert_called_once()


def test_dlq_contains_no_raw_text():
    producer = Mock()
    producer.flush.return_value = 0
    message = Mock()
    message.topic.return_value = "requests"
    message.partition.return_value = 0
    message.offset.return_value = 1
    dead_letter(producer, "dlq", message, "invalid_event")
    assert b"text" not in producer.produce.call_args.kwargs["value"]
