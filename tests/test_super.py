import hashlib
import json

import pytest

from ml.scorer import Scorer
from training import datasets
from training.datasets import load_super, repair_encoding, template_key
from training.train import ROOT


def test_encoding_preserves_unicode_and_repairs_legacy_bytes():
    assert repair_encoding("café".encode() + b"\x92\x00") == "café’ "


def test_super_cleaning(monkeypatch):
    raw = b"SMSes,Labels\nHello,0\nWin,1\nMissing,\n,0\n" + b"a" * 2001 + b",1\n"
    monkeypatch.setattr(datasets, "SUPER_SHA256", hashlib.sha256(raw).hexdigest())
    rows, audit = load_super(raw)
    assert rows == [("ham", "Hello"), ("spam", "Win")]
    assert audit["rejected"] == {"invalid_label": 1, "empty_text": 1, "over_2000_chars": 1}


def test_super_checksum():
    with pytest.raises(ValueError, match="checksum"):
        load_super(b"changed")


def test_template_masks_variable_fields():
    assert template_key("Call 123 now https://a.example/one") == template_key(
        "CALL 987 now https://b.example/two"
    )
    assert template_key("Meet tomorrow") != template_key("Free cash now")


def test_super_artifact_and_group_split():
    scorer = Scorer(ROOT / "models/super_sms")
    assert scorer.manifest["dataset"] == "super_sms"
    assert 0 <= scorer.predict(["Please confirm our meeting"])[0]["score"] <= 1
    report = json.loads((ROOT / "reports/super_sms/evaluation.json").read_text())
    for field in ["split_hashes", "template_group_hashes"]:
        parts = [set(report[field][name]) for name in ["train", "validation", "test"]]
        assert not (parts[0] & parts[1] or parts[0] & parts[2] or parts[1] & parts[2])
    assert sum(report["split_sizes"].values()) == report["normalized_unique"]
