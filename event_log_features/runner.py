"""Content-addressed, locked extraction cache and dataset-level exports."""

import csv
from datetime import datetime, timezone
import fcntl
import io
import json
import math
from pathlib import Path
from time import perf_counter
from xml.etree.ElementTree import ParseError

from experiment_planning.configuration import load_yaml
from experiment_planning.storage import content_hash, stable_id
from model_evaluation.io import atomic_json, atomic_write
from . import (EXTRACTOR_VERSION, FEATURE_DEFINITIONS, REFERENCES,
               extract_features, iter_xes_traces)


def _valid(record, identity):
    if not isinstance(record, dict):
        return False
    if record.get("identity") != identity or record.get("status") != "success":
        return False
    unsigned = {k: v for k, v in record.items() if k != "record_hash"}
    try:
        if record.get("record_hash") != stable_id("record", unsigned):
            return False
        features = record["features"]
        if set(features) != set(FEATURE_DEFINITIONS):
            return False
        if not all(type(v) in (int, float) and math.isfinite(v) for v in features.values()):
            return False
        if features["num_traces"] <= 0 or not 1 <= features["num_variants"] <= features["num_traces"]:
            return False
        return (type(record["extraction_runtime_seconds"]) in (int, float)
                and math.isfinite(record["extraction_runtime_seconds"])
                and record["extraction_runtime_seconds"] >= 0
                and record["feature_definitions"] == FEATURE_DEFINITIONS
                and record["references"] == REFERENCES)
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def extract_file(path, cache, activity_key="concept:name"):
    """Reuse only complete, intact results matching content and semantics.

    A per-content lock prevents duplicate extraction by concurrent runners.
    Hash verification reads bytes, but does not parse/traverse the log again.
    """
    path, cache = Path(path), Path(cache)
    cache.mkdir(parents=True, exist_ok=True)
    started = perf_counter()
    identity = {"dataset_content_hash": content_hash(path), "extractor_version": EXTRACTOR_VERSION,
                "activity_key": activity_key, "event_order": "xes_document_order"}
    key = stable_id("features", identity)
    target = cache / f"{key}.json"
    with (cache / f"{key}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            record = json.loads(target.read_text())
        except (OSError, ValueError):
            record = None
        reused = _valid(record, identity)
        if not reused:
            record = extract_features(iter_xes_traces(path, activity_key))
            if content_hash(path) != identity["dataset_content_hash"]:
                raise ValueError("Input XES changed during extraction; result was not cached")
            record.update(identity=identity, status="success",
                          extracted_at=datetime.now(timezone.utc).isoformat(),
                          feature_definitions=FEATURE_DEFINITIONS, references=REFERENCES,
                          runtime_scope="shared XES parsing, variant and DFG counting and all 17 feature calculations; excludes hashing, locks and persistence")
            record["record_hash"] = stable_id("record", record)
            atomic_json(target, record)
    return record | {"cache_reused": reused, "cache_file": str(target),
                     "request_runtime_seconds": perf_counter() - started}


def run(config, root, output, dataset_ids=None, activity_key="concept:name"):
    root, output = Path(root), Path(output)
    entries = load_yaml(config, "datasets")["datasets"]
    known = [entry["dataset_id"] for entry in entries]
    if len(known) != len(set(known)):
        raise ValueError("Duplicate dataset IDs in dataset configuration")
    if dataset_ids and set(dataset_ids) - set(known):
        raise ValueError(f"Unknown dataset IDs: {sorted(set(dataset_ids) - set(known))}")
    selected = [entry for entry in entries if entry["enabled"]
                and (not dataset_ids or entry["dataset_id"] in dataset_ids)]
    if dataset_ids and set(dataset_ids) - {entry["dataset_id"] for entry in selected}:
        raise ValueError("Requested datasets must be enabled in the configuration")
    rows = []
    for entry in selected:
        row = {"dataset_id": entry["dataset_id"], "file_path": entry["file_path"]}
        try:
            if not entry["file_path"]:
                raise ValueError("Enabled dataset has no XES path")
            result = extract_file(root / entry["file_path"], output / "cache", activity_key)
            row.update(result["features"], status="success", error="",
                       dataset_content_hash=result["identity"]["dataset_content_hash"],
                       extraction_runtime_seconds=result["extraction_runtime_seconds"],
                       request_runtime_seconds=result["request_runtime_seconds"],
                       cache_reused=result["cache_reused"], cache_file=result["cache_file"])
        except (OSError, ValueError, ParseError) as error:
            row.update(status="failed", error=f"{type(error).__name__}: {error}")
        rows.append(row)
        # Publish after every log so an interrupted run retains completed work.
        atomic_json(output / "results.json", {"extractor_version": EXTRACTOR_VERSION,
                    "feature_definitions": FEATURE_DEFINITIONS, "references": REFERENCES, "results": rows})
        stream = io.StringIO(newline="")
        fields = ["dataset_id", "file_path", "status", "error", *FEATURE_DEFINITIONS,
                  "dataset_content_hash", "extraction_runtime_seconds", "request_runtime_seconds",
                  "cache_reused", "cache_file"]
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
        atomic_write(output / "results.csv", stream.getvalue().encode())
        print(f"{entry['dataset_id']}: {row['status']}"
              + (f" (cache_reused={row['cache_reused']})" if row["status"] == "success" else f" {row['error']}"), flush=True)
    return rows
