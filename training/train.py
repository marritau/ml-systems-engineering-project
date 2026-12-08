"""Download, audit, split, select on validation, evaluate test, export artifact."""

import argparse
import collections
import hashlib
import json
from pathlib import Path
import urllib.request
import zipfile
import io

import joblib
import numpy as np
import sklearn
from sklearn.dummy import DummyClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
)
from sklearn.model_selection import train_test_split
from sklearn.naive_bayes import MultinomialNB
from sklearn.pipeline import Pipeline

URL = "https://archive.ics.uci.edu/static/public/228/sms+spam+collection.zip"
CHECKSUM = "7d039a24a6083ed9ef0f806ebad56bbb976e3aeb8de05669173bfdc4996c239d"
ROOT = Path(__file__).resolve().parents[1]


def key(text):
    return " ".join(text.casefold().split())


def parse(raw):
    # Each record is label TAB text. Quotes belong to SMS text, not CSV quoting.
    rows = [line.split("\t", 1) for line in raw.decode("utf-8-sig").splitlines() if line.strip()]
    if any(len(r) != 2 or r[0] not in {"ham", "spam"} or not r[1].strip() for r in rows):
        raise ValueError("Invalid source record")
    groups = collections.defaultdict(list)
    for label, text in rows:
        groups[key(text)].append((label, text))
    if any(len({r[0] for r in group}) != 1 for group in groups.values()):
        raise ValueError("Conflicting labels")
    return rows, [v[0] for v in groups.values()]


def metrics(y, scores, threshold):
    pred = scores >= threshold
    tn, fp, fn, tp = confusion_matrix(y, pred, labels=[0, 1]).ravel()
    return {
        "precision": float(precision_score(y, pred, zero_division=0)),
        "recall": float(recall_score(y, pred, zero_division=0)),
        "f1": float(f1_score(y, pred, zero_division=0)),
        "average_precision": float(average_precision_score(y, scores)),
        "fpr": float(fp / (tn + fp)),
        "confusion_matrix": [[int(tn), int(fp)], [int(fn), int(tp)]],
    }


def train(source):
    if hashlib.sha256(source).hexdigest() != CHECKSUM:
        raise ValueError("Source checksum mismatch")
    rows, clean = parse(source)
    texts = np.array([r[1] for r in clean])
    y = np.array([int(r[0] == "spam") for r in clean])
    indices = np.arange(len(clean))
    tr, rest = train_test_split(indices, test_size=0.4, random_state=42, stratify=y)
    va, te = train_test_split(rest, test_size=0.5, random_state=42, stratify=y[rest])
    results = {}
    candidates = []
    for name, classifier in [
        ("dummy", DummyClassifier(strategy="prior")),
        ("naive_bayes", MultinomialNB()),
        ("logistic", LogisticRegression(class_weight="balanced", max_iter=1000, random_state=42)),
    ]:
        pipe = Pipeline(
            [("tfidf", TfidfVectorizer(ngram_range=(1, 2), min_df=2)), ("classifier", classifier)]
        )
        pipe.fit(texts[tr], y[tr])
        scores = pipe.predict_proba(texts[va])[:, 1]
        options = [(float(t), metrics(y[va], scores, t)) for t in np.arange(0.1, 0.901, 0.01)]
        eligible = [
            (t, m)
            for t, m in options
            if m["precision"] >= 0.9 and m["recall"] >= 0.85 and m["fpr"] <= 0.02
        ]
        t, m = max(
            eligible or options,
            key=lambda x: (x[1]["recall"], x[1]["precision"])
            if eligible
            else (x[1]["f1"], x[1]["precision"]),
        )
        results[name] = {
            "threshold": round(t, 6),
            "validation": m,
            "passes_validation_gate": bool(eligible),
        }
        if eligible:
            candidates.append((m["recall"], m["precision"], name, t, pipe))
    if not candidates:
        raise ValueError("No candidate passed validation quality gate")
    _, _, name, threshold, pipe = max(candidates, key=lambda x: x[:3])
    report = {
        "source": URL,
        "source_sha256": CHECKSUM,
        "parser": "label TAB raw text; no CSV quote interpretation",
        "raw_rows": len(rows),
        "raw_classes": dict(collections.Counter(r[0] for r in rows)),
        "exact_duplicates": len(rows) - len(set(map(tuple, rows))),
        "normalized_unique": len(clean),
        "seed": 42,
        "split_sizes": {"train": len(tr), "validation": len(va), "test": len(te)},
        "split_hashes": {
            n: [hashlib.sha256(key(texts[i]).encode()).hexdigest() for i in ids]
            for n, ids in [("train", tr), ("validation", va), ("test", te)]
        },
        "candidates": results,
        "selected": name,
        "test": metrics(y[te], pipe.predict_proba(texts[te])[:, 1], threshold),
        "limitations": [
            "Historical English SMS, not current production data",
            "Exact normalized deduplication does not remove all similar templates",
            "No timestamps: stratified split, not temporal validation",
            "Test is reported after validation selection; no threshold tuning on test",
        ],
    }
    models = ROOT / "models"
    models.mkdir(exist_ok=True)
    reports = ROOT / "reports"
    reports.mkdir(exist_ok=True)
    joblib.dump(pipe, models / "pipeline.joblib", compress=3)
    digest = hashlib.sha256((models / "pipeline.joblib").read_bytes()).hexdigest()
    manifest = {
        "model_version": "sms-v1-" + digest[:12],
        "sha256": digest,
        "sklearn_version": sklearn.__version__,
        "threshold": float(threshold),
        "source_sha256": CHECKSUM,
        "selected": name,
        "classes": ["ham", "spam"],
    }
    (models / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    (reports / "evaluation.json").write_text(json.dumps(report, indent=2) + "\n")
    print(
        json.dumps(
            {k: report[k] for k in ["raw_rows", "normalized_unique", "selected", "test"]}, indent=2
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path)
    args = parser.parse_args()
    if args.source:
        raw = args.source.read_bytes()
    else:
        with urllib.request.urlopen(URL, timeout=60) as response:
            archive = response.read()
        with zipfile.ZipFile(io.BytesIO(archive)) as z:
            raw = z.read("SMSSpamCollection")
    train(raw)
