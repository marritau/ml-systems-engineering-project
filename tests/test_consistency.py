"""Detect stale exported contracts and model comparison reports."""

import json

from contracts.messages import RequestEvent
from training.train import ROOT


def test_exported_schema_matches_python_contract():
    schema = json.loads((ROOT / "contracts/request.schema.json").read_text())
    assert schema == RequestEvent.model_json_schema()


def test_comparison_matches_shipped_models_and_common_sample():
    report = json.loads((ROOT / "reports/super_sms/comparison.json").read_text())
    for name, folder in [("uci", "models"), ("super_sms", "models/super_sms")]:
        manifest = json.loads((ROOT / folder / "manifest.json").read_text())
        entry = report["models"][name]
        assert entry["version"] == manifest["model_version"]
        assert entry["sha256"] == manifest["sha256"]
        assert entry["threshold"] == manifest["threshold"]
        (tn, fp), (fn, tp) = entry["metrics"]["confusion_matrix"]
        assert tn + fp == report["ham"]
        assert fn + tp == report["spam"]
        assert tn + fp + fn + tp == report["rows"]
