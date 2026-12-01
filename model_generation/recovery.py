"""Read-only checkpoint recovery, including results not yet merged by a parent."""

import json
from pathlib import Path

from experiment_planning.storage import content_hash


GENERATION_TERMINAL = {"completed", "failed", "invalid", "timeout"}
METRIC_TERMINAL = {"completed", "error", "model_unavailable", "timeout"}


def load_info(base):
    path = Path(base)/"records/run_info.json"
    return json.loads(path.read_text()) if path.exists() else {}


def model_valid(row, base):
    if row.get("discovery_status") != "completed":
        return False
    path = Path(base)/row["model_file"] if row.get("model_file") else Path(row.get("model_path") or "/nonexistent")
    try:
        return path.is_file() and content_hash(path) == row.get("model_hash")
    except OSError:
        return False


def generation_rows(base, info=None):
    base = Path(base)
    info = info if info is not None else load_info(base)
    rows = {r["experiment_id"]: dict(r) for r in info.get("model_index", info.get("experiments", []))}
    latest = {}
    for path in (base/"records").glob(".work-*/attempts/*/*.json"):
        try:
            row = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        key = row["experiment_id"]
        if key not in latest or (row.get("recorded_at", ""), row.get("record_id", "")) > (
                latest[key].get("recorded_at", ""), latest[key].get("record_id", "")):
            latest[key] = row
    for key, row in latest.items():
        if not model_valid(rows.get(key, {}), base):
            rows[key] = row
    for row in rows.values():
        if row.get("model_file"):
            row["model_path"] = str((base/row["model_file"]).resolve())
    return rows


def metric_rows(base, info=None):
    base = Path(base)
    info = info if info is not None else load_info(base)
    metrics = {(r["experiment_id"], name): value for r in info.get("experiments", [])
               for name, value in r.get("metrics", {}).items()}
    for path in (base/"records").glob(".work-evaluation-*/metrics/*/*.json"):
        try:
            row = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        key = (row["experiment_id"], row["metric"])
        existing = metrics.get(key, {})
        if existing.get("status") in METRIC_TERMINAL:
            continue
        if key not in metrics or row.get("finished_at", row.get("started_at", "")) >= existing.get("finished_at", existing.get("started_at", "")):
            metrics[key] = row
    return metrics
