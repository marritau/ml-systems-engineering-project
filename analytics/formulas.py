"""Reference formulas for the SQL marts in database/003_analytics.sql."""

from datetime import timedelta, timezone


def hour_utc(value):
    value = value.astimezone(timezone.utc)
    return value.replace(minute=0, second=0, microsecond=0)


def day_utc(value):
    value = value.astimezone(timezone.utc)
    return value.replace(hour=0, minute=0, second=0, microsecond=0)


def percentile_cont(values, quantile):
    ordered = sorted(values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return float(ordered[0])
    position = quantile * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def ratio(numerator, denominator):
    if denominator == 0:
        return None
    return numerator / denominator


def _included(rows, cutoff):
    return [row for row in rows if row["predicted_at"] <= cutoff]


def _labeled(row, cutoff):
    updated = row.get("feedback_updated_at")
    label = row.get("corrected_label")
    return label is not None and updated is not None and updated <= cutoff


def hourly_predictions(rows, cutoff):
    grouped = {}
    for row in _included(rows, cutoff):
        grouped.setdefault((hour_utc(row["predicted_at"]), row["model_version"]), []).append(row)
    result = []
    for (hour, version), items in sorted(grouped.items()):
        flagged = sum(item["label"] == "spam" for item in items)
        count = len(items)
        latencies = [item["processing_ms"] for item in items]
        e2e = [
            (item["predicted_at"] - item["submitted_at"]).total_seconds() * 1000 for item in items
        ]
        result.append(
            {
                "hour_utc": hour,
                "model_version": version,
                "prediction_count": count,
                "flagged_count": flagged,
                "flagged_share": flagged / count,
                "latency_avg_ms": sum(latencies) / count,
                "latency_p50_ms": percentile_cont(latencies, 0.5),
                "latency_p95_ms": percentile_cont(latencies, 0.95),
                "e2e_avg_ms": sum(e2e) / count,
            }
        )
    return result


def review_quality(rows, cutoff):
    grouped = {}
    for row in _included(rows, cutoff):
        grouped.setdefault((day_utc(row["predicted_at"]), row["model_version"]), []).append(row)
    result = []
    for (period_start, version), items in sorted(grouped.items()):
        labeled = [row for row in items if _labeled(row, cutoff)]
        tp = sum(row["label"] == "spam" and row["corrected_label"] == "spam" for row in labeled)
        fp = sum(row["label"] == "spam" and row["corrected_label"] == "ham" for row in labeled)
        tn = sum(row["label"] == "ham" and row["corrected_label"] == "ham" for row in labeled)
        fn = sum(row["label"] == "ham" and row["corrected_label"] == "spam" for row in labeled)
        result.append(
            {
                "period_start": period_start,
                "period_end": period_start + timedelta(days=1),
                "model_version": version,
                "prediction_count": len(items),
                "labeled_count": len(labeled),
                "tp": tp,
                "fp": fp,
                "tn": tn,
                "fn": fn,
                "precision": ratio(tp, tp + fp),
                "recall": ratio(tp, tp + fn),
                "feedback_coverage": ratio(len(labeled), len(items)),
            }
        )
    return result


def text_features(rows, cutoff):
    grouped = {}
    for row in _included(rows, cutoff):
        grouped.setdefault((hour_utc(row["predicted_at"]), row["model_version"]), []).append(row)
    result = []
    for (hour, version), items in sorted(grouped.items()):
        texts = [item["text"] for item in items]
        total_length = sum(len(text) for text in texts)
        digits = sum(sum(char in "0123456789" for char in text) for text in texts)
        result.append(
            {
                "hour_utc": hour,
                "model_version": version,
                "message_count": len(items),
                "avg_char_length": total_length / len(items),
                "digit_share": ratio(digits, total_length),
                "url_like_count": sum(_url_like(text) for text in texts),
            }
        )
    return result


def _url_like(text):
    lowered = text.lower()
    return "http://" in lowered or "https://" in lowered or "www." in lowered
