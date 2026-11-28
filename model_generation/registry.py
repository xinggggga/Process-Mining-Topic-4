"""Separate experiment history and all-model inventory, without discovery."""

from collections import Counter
import csv
import io
import json

from .legacy import decision_for
from .models import valid_record
from .runner import Engine
from .store import publish, read_json


def refresh_registry(root, manifest, store, policy=None):
    engine = Engine(root, manifest, store, policy)
    audit = engine.prepare()
    store = engine.store
    attempts = store.rows("attempts")
    active = engine.experiments
    experiments = []
    for key in sorted(set(active) | {row["experiment_id"] for row in attempts}):
        row = engine.state(key) if key in active else store.latest(key)
        experiments.append(row | {"active": key in active})
    candidates = {}
    for row in store.rows("legacy_inventory") + audit["candidates"]:
        candidates[row["candidate_id"]] = row
    legacy_candidates = []
    models = {}

    def add(row, association, usable):
        if not row.get("model_id"):
            return
        model_id = row["model_id"]
        valid, error = valid_record(row)
        if model_id not in models:
            models[model_id] = {key: row.get(key) for key in ("model_id", "model_hash", "model_path", "places", "transitions", "arcs")}
            models[model_id].update(usable=False, associations=[], validation_error=error)
        if usable and valid:
            models[model_id].update(usable=True, model_path=row["model_path"], validation_error=None)
        association["file_valid"] = valid
        model = models[model_id]
        existing = next((old for old in model["associations"] if old["association_id"] == association["association_id"]), None)
        if existing:
            ids = sorted(set(existing["experiment_ids"]) | set(association["experiment_ids"]))
            existing.update(association)
            existing["experiment_ids"] = ids
        else:
            model["associations"].append(association)

    for row in candidates.values():
        decision = decision_for(store, row["candidate_id"])
        status = row["verification_status"]
        if decision and status != "incompatible":
            status = decision["verification_status"]
        legacy_candidates.append(row | {"verification_status": status, "decision": decision})
        add(row, {"association_id": row["candidate_id"], "experiment_ids": [], "dataset_id": row["dataset_id"],
                  "algorithm": row.get("algorithm_id"), "algorithm_variant": row.get("variant"),
                  "configuration_id": row.get("configuration_id"), "hyperparameters": row.get("hyperparameters"),
                  "result_source": "legacy", "role": row["role"], "verification_status": status,
                  "historical_dataset_hash": row["historical_dataset_hash"],
                  "discovery_implementation_version": row["historical_implementation_version"],
                  "pm4py_version": row["observed_pm4py_version"], "decision": decision}, False)
    for row in store.rows("legacy_associations"):
        add(row, {"association_id": row["candidate_id"], "experiment_ids": row["experiment_ids"],
                  "dataset_id": row["dataset_id"], "algorithm": row["algorithm"],
                  "algorithm_variant": row["algorithm_variant"], "hyperparameters": row["hyperparameters"],
                  "result_source": "legacy", "role": row["role"], "verification_status": row["verification_status"],
                  "accepted_dataset_hash": row["accepted_dataset_hash"],
                  "historical_dataset_hash": row["historical_dataset_hash"],
                  "discovery_implementation_version": row["historical_implementation_version"],
                  "pm4py_version": row["pm4py_version"], "decision": row["decision"],
                  "discovery_runtime": row.get("discovery_runtime"),
                  "execution_timestamp": row.get("execution_timestamp")}, True)
    for row in attempts:
        if row["discovery_status"] == "completed" and row.get("result_source") == "newly_generated":
            add(row, {"association_id": row["attempt_id"], "experiment_ids": [row["experiment_id"]],
                      "dataset_id": row["dataset_id"], "dataset_hash": row["dataset_content_hash"],
                      "algorithm": row["algorithm_id"], "algorithm_variant": row["variant"],
                      "configuration_id": row["configuration_id"], "hyperparameters": row["hyperparameters"],
                      "pm4py_version": row["pm4py_version"],
                      "discovery_implementation_version": row["discovery_implementation_version"],
                      "discovery_runtime": row["discovery_runtime"], "execution_timestamp": row["execution_timestamp"],
                      "verification_status": "verified", "result_source": "newly_generated"}, True)
    counts = Counter(row["discovery_status"] for row in experiments if row["active"])
    for status in ("planned", "running", "completed", "failed", "timeout", "invalid", "stale", "interrupted", "unverified"):
        counts.setdefault(status, 0)
    counts["reused"] = sum(row.get("result_source") == "legacy" and row["discovery_status"] == "completed" for row in experiments if row["active"])
    counts["newly_generated"] = sum(row.get("result_source") == "newly_generated" and row["discovery_status"] == "completed" for row in experiments if row["active"])
    counts["manually_accepted"] = sum(row["verification_status"] == "manually_accepted" for row in legacy_candidates)
    counts["verified_legacy"] = sum(row["verification_status"] == "verified" for row in legacy_candidates)
    counts["usable_models"] = sum(row["usable"] for row in models.values())
    counts["legacy_model_observations"] = len(legacy_candidates)
    counts["unverified_legacy"] = sum(row["verification_status"] == "unverified" for row in legacy_candidates)
    counts["reused_legacy_models"] = sum(row["usable"] and any(
        association["result_source"] == "legacy" and association["verification_status"] in ("verified", "manually_accepted")
        and association["file_valid"] for association in row["associations"]) for row in models.values())
    counts["newly_generated_models"] = sum(row["usable"] and any(
        association["result_source"] == "newly_generated" and association["file_valid"]
        for association in row["associations"]) for row in models.values())
    counts["duplicate_models"] = sum(max(0, len(row["associations"]) - 1) for row in models.values())
    counts["discovery_calls"] = len(store.files("discovery_calls"))
    payload = {"schema_version": 1, "manifest_version": manifest["manifest_version"], "counts": dict(counts),
               "experiments": experiments, "models": [models[key] for key in sorted(models)],
               "legacy_candidates": sorted(legacy_candidates, key=lambda row: row["candidate_id"]),
               "metrics_only": audit["metrics_only"]}
    path = store.snapshot("registry", payload)
    return payload, path


def save_run_registry(manifest, store, results, *, run_metadata=None):
    """Index only this invocation; never scan historical records or models."""
    models = {}
    for row in results:
        if row.get("discovery_status") == "completed" and row.get("model_id"):
            model = models.setdefault(row["model_id"], {
                key: row[key] for key in ("model_id", "model_path", "model_hash")})
            model.setdefault("experiment_ids", []).append(row["experiment_id"])
    payload = {
        "schema_version": 1,
        "run": run_metadata,
        "manifest_version": manifest["manifest_version"],
        "counts": dict(Counter(row["discovery_status"] for row in results)),
        "experiments": results,
        "models": list(models.values()),
    }
    path = store.snapshot("registry", payload)
    fields = ["run_id", "attempt_id", "experiment_id", "dataset_id", "dataset_content_hash",
        "algorithm_id", "variant", "configuration_id", "hyperparameters", "discovery_status",
        "discovery_runtime", "conversion_runtime", "log_load_runtime", "total_runtime",
        "worker_process_runtime", "hostname", "cpu_model", "physical_core_count", "logical_cpu_count",
        "cpu_affinity", "memory_total_bytes", "memory_available_bytes", "load_average", "slurm",
        "execution_config", "software", "model_id", "model_path", "error_message"]
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=fields)
    writer.writeheader()
    for result in results:
        values = result | result.get("hardware", {})
        row = {key: values.get(key) for key in fields}
        for key, value in row.items():
            if isinstance(value, (dict, list)):
                row[key] = json.dumps(value, sort_keys=True, ensure_ascii=False)
        writer.writerow(row)
    publish(path.with_suffix(".csv"), stream.getvalue().encode("utf-8"))
    return path
