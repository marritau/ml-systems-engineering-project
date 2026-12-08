"""Pinned optional data sources; downloaded corpora are never committed."""

import collections
import csv
import hashlib
import io
import urllib.request
import re
import unicodedata

SUPER_REVISION = "a0889f36fb59e23a7f853a6932485d93d18b8afc"
SUPER_URL = f"https://raw.githubusercontent.com/smspamresearch/spstudy/{SUPER_REVISION}/Data/super_sms_dataset.csv"
SUPER_SHA256 = "ba825b468b59fb229cc56c15a6c2d14d593a88051d54ea2f402166bf2ab894d3"


def repair_encoding(raw):
    text = raw.decode("utf-8-sig", errors="surrogateescape")
    result = []
    for char in text:
        if 0xDC80 <= ord(char) <= 0xDCFF:
            byte = bytes([ord(char) - 0xDC00])
            try:
                char = byte.decode("cp1252")
            except UnicodeDecodeError:
                char = byte.decode("latin1")
        if unicodedata.category(char) == "Cc" and char not in "\r\n\t":
            char = " "
        result.append(char)
    return "".join(result)


def template_key(text):
    text = unicodedata.normalize("NFKC", text).casefold()
    text = re.sub(r"(?:https?://|www\.)\S+", " url ", text)
    text = re.sub(r"\b[\w.+-]+@[\w.-]+\b", " email ", text)
    text = re.sub(r"\d+", " number ", text)
    return " ".join(re.findall(r"\w+", text))


def load_super(raw):
    if hashlib.sha256(raw).hexdigest() != SUPER_SHA256:
        raise ValueError("Super SMS checksum mismatch")
    records = list(csv.DictReader(io.StringIO(repair_encoding(raw))))
    selected = []
    rejected = collections.Counter()
    for row in records:
        if row.get("Labels") not in {"0", "1"}:
            rejected["invalid_label"] += 1
        elif not row.get("SMSes", "").strip():
            rejected["empty_text"] += 1
        elif len(row["SMSes"]) > 2000:
            rejected["over_2000_chars"] += 1
        else:
            selected.append(("spam" if row["Labels"] == "1" else "ham", row["SMSes"]))
    return selected, {
        "url": SUPER_URL,
        "revision": SUPER_REVISION,
        "sha256": SUPER_SHA256,
        "raw_rows": len(records),
        "rejected": dict(rejected),
        "encoding": "UTF-8 preserved; invalid bytes decoded as Windows-1252; undefined control bytes replaced by space",
        "license_status": "Repository has no explicit dataset license file; authors release for research and request citation; redistribution terms require clarification",
        "publication": "Salman, Ikram, Kaafar, IEEE Access 2024, DOI 10.1109/ACCESS.2024.3364671",
        "dates": "Historical mixed sources including volunteers 2021-2023; no row timestamps/source IDs in CSV",
    }


IMC_REVISION = "a6175560b57387199871e51fbef6bc523d2516b4"
IMC_URL = f"https://raw.githubusercontent.com/reportsmishing/Smishing-Dataset-IMC25/{IMC_REVISION}/dataset/final_dataset_output.csv"
IMC_SHA256 = "1bbd1e9e82c3ea023112207b80da268a5c4a07d2353c2b0898360ab037fa9a64"


def load_imc(raw=None):
    if raw is None:
        with urllib.request.urlopen(IMC_URL, timeout=60) as response:
            raw = response.read()
    if hashlib.sha256(raw).hexdigest() != IMC_SHA256:
        raise ValueError("IMC dataset checksum mismatch")
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    english = [r for r in rows if r["language"] == "English" and r["scam_type"]]
    selected = [
        ("spam", r["text"]) for r in english if r["text"].strip() and len(r["text"]) <= 2000
    ]
    return selected, {
        "url": IMC_URL,
        "revision": IMC_REVISION,
        "sha256": IMC_SHA256,
        "raw_rows": len(rows),
        "languages": dict(collections.Counter(r["language"] for r in rows)),
        "selected_english_rows": len(selected),
        "label_mapping": "All selected reported smishing/spam messages -> spam; no ham supplied",
        "collection_dates": "Historical mixed dates; publication year 2025 is not collection year",
    }


def merge_rows(rows):
    groups = collections.defaultdict(list)
    for label, text in rows:
        groups[" ".join(text.casefold().split())].append((label, text))
    conflicts = [group for group in groups.values() if len({r[0] for r in group}) > 1]
    clean = [group[0] for group in groups.values() if len({r[0] for r in group}) == 1]
    return clean, {
        "conflicting_text_groups_removed": len(conflicts),
        "conflicting_rows_removed": sum(map(len, conflicts)),
    }
