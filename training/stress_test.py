"""Frozen UCI model evaluation on independent reported spam, without fitting."""

import argparse
import csv
import io
import json
import math
from pathlib import Path
import urllib.request

from ml.scorer import Scorer
from training.datasets import IMC_URL, load_imc
from training.train import ROOT, key
import hashlib


def wilson(successes, total):
    if not total:
        return None
    z = 1.959963984540054
    p = successes / total
    denominator = 1 + z * z / total
    center = (p + z * z / (2 * total)) / denominator
    radius = z * math.sqrt(p * (1 - p) / total + z * z / (4 * total * total)) / denominator
    return [
        0.0 if successes == 0 else max(0.0, center - radius),
        1.0 if successes == total else min(1.0, center + radius),
    ]


def independent_messages(raw, excluded_hashes):
    _, audit = load_imc(raw)
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    unique = {}
    excluded = set()
    eligible = 0
    for row in rows:
        text = row["text"]
        if (
            row["language"] != "English"
            or not row["scam_type"]
            or not text.strip()
            or len(text) > 2000
        ):
            continue
        eligible += 1
        digest = hashlib.sha256(key(text).encode()).hexdigest()
        if digest in excluded_hashes:
            excluded.add(digest)
        else:
            unique.setdefault(digest, (text, row["scam_type"]))
    return list(unique.values()), audit | {
        "eligible_rows": eligible,
        "overlapping_uci_text_groups_removed": len(excluded),
        "independent_unique_texts": len(unique),
    }


def evaluate(raw, model_dir, reference_report):
    scorer = Scorer(model_dir)
    if scorer.manifest.get("dataset", "uci") != "uci":
        raise ValueError(
            "Stress evaluation requires UCI-only model; alternatives need a separate leakage audit"
        )
    reference = json.loads(Path(reference_report).read_text())
    if reference.get("dataset", "uci") != "uci":
        raise ValueError("Expected UCI reference split")
    excluded = {digest for part in reference["split_hashes"].values() for digest in part}
    messages, audit = independent_messages(raw, excluded)
    if not messages:
        raise ValueError("No independent records left")
    groups = {}
    detected = 0
    for start in range(0, len(messages), 256):
        batch = messages[start : start + 256]
        predictions = scorer.predict([text for text, _ in batch])
        for (_, category), prediction in zip(batch, predictions):
            caught = int(prediction["label"] == "spam")
            detected += caught
            counts = groups.setdefault(category, {"total": 0, "detected": 0})
            counts["total"] += 1
            counts["detected"] += caught
    total = len(messages)
    for counts in groups.values():
        counts["recall"] = counts["detected"] / counts["total"]
    return {
        "protocol": "UCI-only frozen model; deduplicated IMC English reported spam; all UCI splits excluded",
        "model_version": scorer.version,
        "model_sha256": scorer.manifest["sha256"],
        "threshold": scorer.threshold,
        "source_audit": audit,
        "total": total,
        "detected": detected,
        "missed": total - detected,
        "recall": detected / total,
        "false_negative_rate": 1 - detected / total,
        "recall_wilson_95": wilson(detected, total),
        "by_reported_category": groups,
        "unavailable_metrics": ["precision", "false_positive_rate", "accuracy", "ROC-AUC"],
        "limitations": [
            "No ham class: cannot evaluate false alarms or full classifier quality",
            "User-reported labels and OCR may contain errors",
            "Near-duplicate campaign templates remain correlated; Wilson interval is descriptive, not campaign-independent uncertainty",
            "No threshold/model tuning on this external evaluation; further development requires a new holdout",
            "Publication 2025 does not mean all messages collected in 2025",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path)
    parser.add_argument("--model-dir", type=Path, default=ROOT / "models")
    parser.add_argument("--reference-report", type=Path, default=ROOT / "reports/evaluation.json")
    args = parser.parse_args()
    if args.source:
        raw = args.source.read_bytes()
    else:
        with urllib.request.urlopen(IMC_URL, timeout=60) as response:
            raw = response.read()
    report = evaluate(raw, args.model_dir, args.reference_report)
    (ROOT / "reports/external-stress.json").write_text(json.dumps(report, indent=2) + "\n")
    print(
        json.dumps(
            {k: report[k] for k in ["total", "detected", "missed", "recall", "recall_wilson_95"]},
            indent=2,
        )
    )
