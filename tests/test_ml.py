import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from contracts.messages import RequestEvent
from ml.scorer import Scorer
from training.train import parse

ROOT = Path(__file__).resolve().parents[1]


def event(**changes):
    value = {
        "schema_version": 1,
        "request_id": "8c27ca77-0c44-4e42-9ba9-95d657d9dcc1",
        "text": "Meeting tomorrow",
        "submitted_at": "2026-12-08T12:00:00Z",
    }
    return value | changes


@pytest.mark.parametrize(
    "changes",
    [
        {"text": " "},
        {"text": "x" * 2001},
        {"schema_version": 2},
        {"request_id": "invalid"},
        {"submitted_at": "2026-12-08T12:00:00"},
        {"unexpected": True},
    ],
)
def test_invalid_contract(changes):
    with pytest.raises(ValidationError):
        RequestEvent.model_validate(event(**changes))


def test_contract_preserves_text():
    assert RequestEvent.model_validate(event(text=' "Hello" ')).text == ' "Hello" '


def test_parser_quotes_are_not_csv():
    rows, clean = parse(b'ham\t"Hello\nham\tWorld"\nspam\tWin now\n')
    assert len(rows) == len(clean) == 3
    assert rows[0][1] == '"Hello'


def test_parser_deduplication():
    rows, clean = parse(b"ham\tHello world\nham\tHELLO  world\n")
    assert len(rows) == 2 and len(clean) == 1


def test_conflicting_labels():
    with pytest.raises(ValueError):
        parse(b"ham\tHello\nspam\thello\n")


def test_exported_model_batch_and_single():
    scorer = Scorer(ROOT / "models")
    texts = ["Meeting at six tomorrow", "Claim your free cash prize now call today"]
    batch = scorer.predict(texts)
    assert batch == [scorer.predict([t])[0] for t in texts]
    assert all(0 <= p["score"] <= 1 for p in batch)
    assert batch[0]["label"] == "ham" and batch[1]["label"] == "spam"
    assert scorer.predict([]) == []


@pytest.mark.parametrize("texts", [[""], ["\n"], [None], ["a" * 2001]])
def test_model_rejects_bad_input(texts):
    with pytest.raises(ValueError):
        Scorer(ROOT / "models").predict(texts)


def test_artifact_integrity(tmp_path):
    (tmp_path / "manifest.json").write_bytes((ROOT / "models/manifest.json").read_bytes())
    (tmp_path / "pipeline.joblib").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        Scorer(tmp_path)


def test_splits_disjoint():
    report = json.loads((ROOT / "reports/evaluation.json").read_text())
    splits = [set(report["split_hashes"][s]) for s in ["train", "validation", "test"]]
    assert not (splits[0] & splits[1] or splits[0] & splits[2] or splits[1] & splits[2])
    assert sum(map(len, splits)) == report["normalized_unique"]


def test_merged_conflicts_are_removed():
    from training.datasets import merge_rows

    clean, audit = merge_rows([("ham", "Hello"), ("spam", "HELLO"), ("spam", "Win now")])
    assert clean == [("spam", "Win now")]
    assert audit["conflicting_text_groups_removed"] == 1
    assert audit["conflicting_rows_removed"] == 2


def test_imc_checksum_rejected():
    from training.datasets import load_imc

    with pytest.raises(ValueError, match="checksum"):
        load_imc(b"invalid")


def test_imc_language_and_label_filter(monkeypatch):
    import hashlib
    from training import datasets

    raw = b"language,scam_type,text\nEnglish,banking,Account warning\nFrench,spam,Bonjour\nEnglish,,Unknown\n"
    monkeypatch.setattr(datasets, "IMC_SHA256", hashlib.sha256(raw).hexdigest())
    rows, audit = datasets.load_imc(raw)
    assert rows == [("spam", "Account warning")]
    assert audit["raw_rows"] == 3
