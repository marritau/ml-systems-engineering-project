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
from sklearn.model_selection import train_test_split, StratifiedGroupKFold
from sklearn.naive_bayes import MultinomialNB
from sklearn.pipeline import Pipeline
from training.datasets import merge_rows, load_super, template_key, SUPER_URL, SUPER_SHA256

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


def train(source, dataset="uci"):
    source_info = None
    conflict_info = {"conflicting_text_groups_removed": 0, "conflicting_rows_removed": 0}
    if dataset == "super_sms":
        rows, source_info = load_super(source)
        clean, conflict_info = merge_rows(rows)
    else:
        if hashlib.sha256(source).hexdigest() != CHECKSUM:
            raise ValueError("Source checksum mismatch")
        rows, clean = parse(source)
    texts = np.array([r[1] for r in clean])
    y = np.array([int(r[0] == "spam") for r in clean])
    indices = np.arange(len(clean))
    groups = [template_key(t) for t in texts]
    if dataset == "super_sms":
        folds = [
            test
            for _, test in StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=42).split(
                indices, y, groups
            )
        ]
        tr, va, te = np.concatenate(folds[:3]), folds[3], folds[4]
    else:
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
        destination = ROOT / "reports" / dataset
        destination.mkdir(parents=True, exist_ok=True)
        (destination / "rejected.json").write_text(
            json.dumps(
                {
                    "candidates": results,
                    "source_audit": source_info,
                    "reason": "No candidate passed validation quality gate; no model exported",
                },
                indent=2,
            )
        )
        raise ValueError("No candidate passed validation quality gate; see rejection report")
    _, _, name, threshold, pipe = max(candidates, key=lambda x: x[:3])
    report = {
        "dataset": dataset,
        "additional_source": source_info,
        "merge_audit": conflict_info,
        "source": SUPER_URL if dataset == "super_sms" else URL,
        "source_sha256": SUPER_SHA256 if dataset == "super_sms" else CHECKSUM,
        "parser": "Audited Super SMS CSV with mixed-encoding repair"
        if dataset == "super_sms"
        else "label TAB raw text; no CSV quote interpretation",
        "raw_rows": len(rows),
        "raw_classes": dict(collections.Counter(r[0] for r in rows)),
        "exact_duplicates": len(rows) - len(set(map(tuple, rows))),
        "normalized_unique": len(clean),
        "seed": 42,
        "split_protocol": "StratifiedGroupKFold: fixed URL/email/number template groups, folds 0-2 train, 3 validation, 4 test"
        if dataset == "super_sms"
        else "Stratified random split after normalized exact dedup",
        "template_group_hashes": {
            n: sorted({hashlib.sha256(groups[i].encode()).hexdigest() for i in ids})
            for n, ids in [("train", tr), ("validation", va), ("test", te)]
        }
        if dataset == "super_sms"
        else None,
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
            "Super SMS historical multi-source corpus; row source and timestamps unavailable"
            if dataset == "super_sms"
            else "UCI only",
            "Template grouping is heuristic, not a guarantee of campaign independence",
            "No timestamps: split is not temporal validation",
            "Test is reported after validation selection; no threshold tuning on test",
        ],
    }
    models = ROOT / "models"
    reports = ROOT / "reports"
    if dataset != "uci":
        models = models / dataset
        reports = reports / dataset
    models.mkdir(parents=True, exist_ok=True)
    reports.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipe, models / "pipeline.joblib", compress=3)
    digest = hashlib.sha256((models / "pipeline.joblib").read_bytes()).hexdigest()
    manifest = {
        "dataset": dataset,
        "usage": "experimental" if dataset != "uci" else "baseline",
        "model_version": "sms-v1-" + digest[:12],
        "sha256": digest,
        "sklearn_version": sklearn.__version__,
        "threshold": float(threshold),
        "source_sha256": SUPER_SHA256 if dataset == "super_sms" else CHECKSUM,
        "selected": name,
        "classes": ["ham", "spam"],
    }
    report["test_acceptance_passed"] = (
        report["test"]["precision"] >= 0.9
        and report["test"]["recall"] >= 0.85
        and report["test"]["fpr"] <= 0.02
    )
    manifest["test_acceptance_passed"] = report["test_acceptance_passed"]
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
    parser.add_argument("--dataset", choices=["uci", "super_sms"], default="uci")
    parser.add_argument(
        "--experimental",
        action="store_true",
        help="Acknowledge source bias of the mixed-source dataset",
    )
    args = parser.parse_args()
    if args.dataset != "uci" and not args.experimental:
        parser.error(
            "Alternative training is experimental; add --experimental after reading docs/DATASETS.md"
        )
    if args.source:
        raw = args.source.read_bytes()
    elif args.dataset == "super_sms":
        with urllib.request.urlopen(SUPER_URL, timeout=60) as response:
            raw = response.read()
    else:
        with urllib.request.urlopen(URL, timeout=60) as response:
            archive = response.read()
        with zipfile.ZipFile(io.BytesIO(archive)) as z:
            raw = z.read("SMSSpamCollection")
    train(raw, args.dataset)
