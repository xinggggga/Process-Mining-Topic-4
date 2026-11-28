"""Readable models and two public records files for each experiment run."""

import csv
import hashlib
import io
import json
from pathlib import Path
import re

from experiment_planning.storage import content_hash
from experiment_planning.validation import require
from model_evaluation.io import atomic_json, atomic_write


PARAMETER_NAMES = {"noise_threshold": "noise", "disable_fallthroughs": "fallthroughs",
    "dependency_threshold": "dependency", "and_threshold": "and", "loop_two_threshold": "loop2",
    "minimize_or_joins": "minimizeOR"}


def safe_name(value):
    value = str(value)
    cleaned = re.sub(r"[^A-Za-z0-9_.-]", "_", value).strip(".") or "unnamed"
    if cleaned != value:
        cleaned += "_" + hashlib.sha256(value.encode()).hexdigest()[:8]
    return cleaned


def model_relative_path(experiment):
    parts = [safe_name(experiment["algorithm_id"])]
    if experiment.get("variant"):
        parts.append(safe_name(experiment["variant"]))
    for key, value in sorted(experiment["hyperparameters"].items()):
        value = str(value).lower() if isinstance(value, bool) else str(value)
        parts.append(safe_name(PARAMETER_NAMES.get(key, key)) + "-" + safe_name(value))
    name = "__".join(parts)
    if len(name) > 210:
        name = name[:190] + "__" + hashlib.sha256(name.encode()).hexdigest()[:16]
    return Path("models")/safe_name(experiment["dataset_id"])/(name+".pnml")


def materialize_models(base, rows):
    """Copy only after verifying hashes; return records pointing at readable files."""
    base = Path(base).resolve()
    names = {}
    results = []
    for row in rows:
        row = dict(row)
        if row.get("discovery_status") == "completed":
            source = Path(row["model_path"])
            require(content_hash(source) == row["model_hash"], f"Model hash mismatch: {source}")
            relative = model_relative_path(row)
            identity = (row["algorithm_id"], row.get("variant"), json.dumps(row["hyperparameters"], sort_keys=True))
            require(relative not in names or names[relative] == identity, f"Model filename collision: {relative}")
            names[relative] = identity
            target = base/relative
            if source.resolve() != target:
                atomic_write(target, source.read_bytes())
            row["model_path"] = str(target)
            row["model_file"] = relative.as_posix()
        else:
            row["model_file"] = None
        results.append(row)
    return results


def write_report(base, metadata, rows):
    """CSV is the readable table; JSON retains exact inputs and metric details."""
    from model_evaluation import METRICS
    base = Path(base).resolve()
    (base/"models").mkdir(parents=True, exist_ok=True)
    records = base/"records"
    # Internal process bookkeeping and paths have no meaning after cleanup.
    rows = [{key: value for key, value in row.items() if key not in (
        "log_path", "worker_identity", "readable_model_root", "record_id", "recorded_at")}
        for row in rows]
    rows.sort(key=lambda row: (row["dataset_id"], row["algorithm_id"], json.dumps(row["hyperparameters"], sort_keys=True)))
    for row in rows:
        if row.get("discovery_status") == "completed" and row.get("model_path"):
            path = Path(row["model_path"]).resolve()
            if path.is_relative_to(base):
                row["model_file"] = path.relative_to(base).as_posix()
    info_path = records/"run_info.json"
    # Keep generation associations even when an evaluation selects only a subset.
    # Otherwise disabling then re-enabling an algorithm would lose its model lookup.
    previous = json.loads(info_path.read_text()) if info_path.exists() else {}
    index = {row["experiment_id"]: row for row in previous.get("model_index", previous.get("experiments", []))}
    index.update({row["experiment_id"]: {key: value for key, value in row.items()
                  if key not in ("metrics", "evaluation_id")} for row in rows})
    atomic_json(info_path, {"schema_version": 2, "run": metadata, "experiments": rows,
                           "model_index": list(index.values())})
    fields = ["dataset", "algorithm", "variant", "parameters", "model_file", "discovery_runtime_seconds",
        "conversion_runtime_seconds", "total_runtime_seconds", "worker_process_runtime_seconds", "status", "error",
        "dataset_hash", "model_hash"]
    has_evaluation = any("metrics" in row for row in rows)
    if has_evaluation:
        for metric in METRICS:
            fields += [metric, metric+"_runtime_seconds", metric+"_status", metric+"_error"]
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=fields)
    writer.writeheader()
    for row in rows:
        values = {
            "dataset": row["dataset_id"], "algorithm": row["algorithm_id"], "variant": row.get("variant"),
            "parameters": json.dumps(row["hyperparameters"], sort_keys=True, ensure_ascii=False),
            "model_file": row.get("model_file"), "discovery_runtime_seconds": row.get("discovery_runtime"),
            "conversion_runtime_seconds": row.get("conversion_runtime"), "total_runtime_seconds": row.get("total_runtime"),
            "worker_process_runtime_seconds": row.get("worker_process_runtime"), "status": row.get("discovery_status"),
            "error": row.get("error_message"), "dataset_hash": row.get("dataset_content_hash"), "model_hash": row.get("model_hash")}
        if has_evaluation:
            for metric in METRICS:
                result = row.get("metrics", {}).get(metric, {})
                values.update({metric: result.get("value"), metric+"_runtime_seconds": result.get("runtime"),
                    metric+"_status": result.get("status", "pending"), metric+"_error": result.get("error")})
        writer.writerow(values)
    atomic_write(records/"results.csv", stream.getvalue().encode("utf-8"))
    return info_path
