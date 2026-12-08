import hashlib
import subprocess
import sys

import pytest

from training import datasets
from training.stress_test import independent_messages, wilson
from training.train import ROOT, key


def test_stress_excludes_all_reference_texts_and_deduplicates(monkeypatch):
    raw = b"language,scam_type,text\nEnglish,banking,Known\nEnglish,delivery,New\nEnglish,spam,NEW\nFrench,spam,Bonjour\nEnglish,,Unknown\n"
    monkeypatch.setattr(datasets, "IMC_SHA256", hashlib.sha256(raw).hexdigest())
    excluded = {hashlib.sha256(key("Known").encode()).hexdigest()}
    rows, audit = independent_messages(raw, excluded)
    assert rows == [("New", "delivery")]
    assert audit["overlapping_uci_text_groups_removed"] == 1
    assert audit["independent_unique_texts"] == 1


@pytest.mark.parametrize("success,total", [(0, 10), (5, 10), (10, 10)])
def test_interval_contains_observed_rate(success, total):
    low, high = wilson(success, total)
    assert 0 <= low <= success / total <= high <= 1


def test_empty_interval():
    assert wilson(0, 0) is None


def test_mixed_training_requires_explicit_opt_in():
    result = subprocess.run(
        [sys.executable, "-m", "training.train", "--dataset", "super_sms"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 2
    assert "--experimental" in result.stderr


def test_stress_rejects_model_trained_on_imc():
    from training.stress_test import evaluate

    with pytest.raises(ValueError, match="leak"):
        evaluate(b"not read", ROOT / "models/super_sms", ROOT / "reports/evaluation.json")
