"""Compare frozen models on Super SMS test texts absent from every UCI split."""

import argparse
import hashlib
import json
from pathlib import Path
import urllib.request

import numpy as np
from ml.scorer import Scorer
from training.datasets import SUPER_URL, load_super, merge_rows
from training.train import ROOT, key, metrics


def compare(raw):
    rows, audit = load_super(raw)
    clean, _ = merge_rows(rows)
    reference = json.loads((ROOT / "reports/evaluation.json").read_text())
    candidate = json.loads((ROOT / "reports/super_sms/evaluation.json").read_text())
    uci = {h for part in reference["split_hashes"].values() for h in part}
    test = set(candidate["split_hashes"]["test"])
    selected = [
        (label, text)
        for label, text in clean
        if (digest := hashlib.sha256(key(text).encode()).hexdigest()) in test and digest not in uci
    ]
    y = np.array([int(label == "spam") for label, _ in selected])
    if set(y) != {0, 1}:
        raise ValueError("Common holdout needs both classes")
    output = {
        "protocol": "Frozen thresholds; Super SMS grouped test minus all normalized UCI texts; neither model refitted",
        "source_sha256": audit["sha256"],
        "rows": len(selected),
        "ham": int(sum(y == 0)),
        "spam": int(sum(y == 1)),
        "models": {},
        "limitations": [
            "Original UCI may contain near-templates of common holdout; exclusion is normalized exact only",
            "Source/year identifiers are absent; this is not a temporal test",
            "Evaluation is not a reason to retune thresholds on the test",
        ],
    }
    texts = [text for _, text in selected]
    for name, folder in [("uci", ROOT / "models"), ("super_sms", ROOT / "models/super_sms")]:
        scorer = Scorer(folder)
        scores = np.concatenate(
            [
                scorer.pipeline.predict_proba(texts[i : i + 256])[:, 1]
                for i in range(0, len(texts), 256)
            ]
        )
        output["models"][name] = {
            "version": scorer.version,
            "sha256": scorer.manifest["sha256"],
            "threshold": scorer.threshold,
            "metrics": metrics(y, scores, scorer.threshold),
        }
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path)
    args = parser.parse_args()
    if args.source:
        raw = args.source.read_bytes()
    else:
        with urllib.request.urlopen(SUPER_URL, timeout=60) as response:
            raw = response.read()
    result = compare(raw)
    (ROOT / "reports/super_sms/comparison.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"rows": result["rows"], "models": result["models"]}, indent=2))
