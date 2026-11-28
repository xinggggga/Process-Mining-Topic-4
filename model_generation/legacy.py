"""Read-only legacy audit, explicit researcher decisions, idempotent imports."""

from collections import Counter
import csv
import json
import math
from pathlib import Path
import re

from experiment_planning.adapters import effective_parameters, effective_variant
from experiment_planning.storage import content_hash, stable_id
from experiment_planning.validation import require
from .models import import_model, inspect_model, valid_record
from .store import lock, now, publish, publish_json, read_json


def _metadata(root, directory, path, rows):
    relative = str(path.relative_to(root))
    row = next((item for item in rows if item.get("pnml_file") == relative), None)
    if row:
        return dict(row), "primary"
    sidecar = path.with_suffix(".json")
    return (read_json(sidecar) if sidecar.is_file() else {}), "remeasured" if "discovery_remeasurement" in path.parts else "additional"


def _configuration(path, metadata):
    stem = path.stem
    if stem.startswith("inductive_threshold_"):
        algorithm, parameter = "inductive", "noise_threshold"
    elif stem.startswith("heuristics_threshold_"):
        algorithm, parameter = "heuristics", "dependency_threshold"
    elif stem.startswith("ilp_alpha_"):
        algorithm, parameter = "ilp", "alpha"
    elif stem == "alpha":
        algorithm, parameter = "alpha", None
    elif stem == "split_default":
        algorithm, parameter = "split", None
    else:
        raise ValueError(f"Unknown legacy model name: {stem}")
    variant = "auto" if algorithm == "inductive" else "classic"
    parameters = metadata.get("parameters") or {}
    if isinstance(parameters, str):
        parameters = json.loads(parameters)
    parameters = dict(parameters)
    stated_variant = parameters.pop("variant", None)
    require(stated_variant in (None, "classic"), "Legacy variant is incompatible")
    if parameter and parameter not in parameters:
        parameters[parameter] = float(metadata.get("threshold") or re.search(r"([0-9]+\.[0-9]+)$", stem).group(1))
    if parameter:
        from_filename = float(re.search(r"([0-9]+\.[0-9]+)$", stem).group(1))
        require(float(parameters[parameter]) == from_filename, "Legacy parameter contradicts model filename")
    require(not metadata.get("miner") or metadata["miner"] == algorithm, "Legacy algorithm contradicts model filename")
    parameters = effective_parameters(algorithm, variant, parameters)
    identity = {"algorithm_id": algorithm, "variant": effective_variant(algorithm, variant, parameters),
                "hyperparameters": parameters}
    return identity | {"configuration_id": stable_id("cfg", identity)}


def _runtime(value):
    try:
        value = float(value)
        return value if math.isfinite(value) and value >= 0 else None
    except (TypeError, ValueError):
        return None


def audit_legacy(root, manifest, store):
    root = Path(root).resolve()
    # Retain mappings to historical configurations too, but only when every
    # identity field matches. A tentative match is never completion evidence.
    experiments = {row["experiment_id"]: row for row in manifest["experiments"]}
    for path in (root / "planning_artifacts/experiment_manifest").glob("*.json"):
        for row in read_json(path).get("experiments", []):
            experiments.setdefault(row["experiment_id"], row)
    candidates, metrics_only = [], []
    for dirname, dataset in (("process_models", "sepsis_cases"), ("process_models_BPI", "bpi_2012")):
        directory = root / dirname
        summary = directory / "model_summary.csv"
        rows = list(csv.DictReader(summary.open())) if summary.is_file() else []
        run_file = directory / "run_manifest.json"
        run = read_json(run_file) if run_file.is_file() else {}
        pnml_paths = sorted(directory.rglob("*.pnml"))
        model_stems = {path.stem for path in pnml_paths}
        for path in pnml_paths:
            metadata_error = None
            try:
                metadata, role = _metadata(root, directory, path, rows)
            except (ValueError, OSError) as error:
                metadata, role = {}, "additional"
                metadata_error = str(error)
            provenance_path = path.with_suffix(".provenance.json")
            try:
                provenance = read_json(provenance_path) if provenance_path.is_file() else {}
            except (ValueError, OSError) as error:
                provenance, metadata_error = {}, str(error)
            candidate = {"source_path": str(path.relative_to(root)), "dataset_id": dataset,
                         "role": role, "result_source": "legacy", "metadata": metadata,
                         "observed_provenance": provenance,
                         "observed_pm4py_version": provenance.get("pm4py_version", run.get("pm4py_version")),
                         "historical_dataset_hash": provenance.get("dataset_content_hash"),
                         "historical_implementation_version": provenance.get("discovery_implementation_version"),
                         "historical_execution_status": provenance.get("discovery_status", "unknown"),
                         "discovery_checkpoint_present": (directory / "checkpoints" / f"{path.stem}.discovery.json").is_file(),
                         "discovery_runtime": _runtime(metadata.get("discovery_seconds")),
                         "file_valid": False, "verification_status": "unverified", "issues": []}
            if metadata_error:
                candidate["issues"].append(f"Cannot parse source metadata: {metadata_error}")
            try:
                candidate.update(inspect_model(path))
                candidate["file_valid"] = True
                candidate.update(_configuration(path, metadata))
            except Exception as error:
                candidate["issues"].append(f"{type(error).__name__}: {error}")
                candidate["verification_status"] = "incompatible"
            matches = [row for row in experiments.values()
                       if row["dataset_id"] == dataset and row["configuration_id"] == candidate.get("configuration_id")]
            known_hash = provenance.get("dataset_content_hash")
            if known_hash:
                matches = [row for row in matches if row["dataset_content_hash"] == known_hash]
            candidate["candidate_experiment_ids"] = sorted(row["experiment_id"] for row in matches)
            active = {row["experiment_id"] for row in manifest["experiments"]}
            candidate["active_candidate_experiment_ids"] = sorted(active & set(candidate["candidate_experiment_ids"]))
            complete_fields = ("dataset_id", "dataset_content_hash", "configuration_id", "algorithm_id", "variant",
                               "hyperparameters", "pm4py_version", "discovery_implementation_version", "model_hash", "discovery_status")
            complete = all(key in provenance for key in complete_fields)
            if candidate["file_valid"] and complete:
                matching = [row for row in matches if all(provenance[key] == row[key] for key in (
                    "dataset_id", "dataset_content_hash", "configuration_id", "algorithm_id", "variant",
                    "hyperparameters", "pm4py_version", "discovery_implementation_version"))]
                if matching and provenance["model_hash"] == candidate["model_hash"] and provenance["discovery_status"] == "completed":
                    candidate["verification_status"] = "verified"
                else:
                    candidate["verification_status"] = "incompatible"
                    candidate["issues"].append("Recorded provenance contradicts the model or experiment identity")
            elif candidate["file_valid"]:
                candidate["issues"].append("No complete discovery-time dataset hash/version/model provenance")
            # Known contradictory evidence cannot be overridden by manual approval.
            if candidate["file_valid"]:
                if provenance.get("model_hash") not in (None, candidate["model_hash"]) or provenance.get("dataset_id") not in (None, dataset):
                    candidate["verification_status"] = "incompatible"
                    candidate["issues"].append("Explicit model hash or dataset identity mismatch")
                matching_versions = [row for row in matches if
                                     candidate["observed_pm4py_version"] in (None, row["pm4py_version"]) and
                                     candidate["historical_implementation_version"] in (None, row["discovery_implementation_version"])]
                if matches and not matching_versions:
                    candidate["verification_status"] = "incompatible"
                    candidate["issues"].append("Explicit discovery version mismatch")
                current_hashes = {row["dataset_content_hash"] for row in manifest["experiments"] if row["dataset_id"] == dataset}
                if known_hash and current_hashes and known_hash not in current_hashes:
                    candidate["verification_status"] = "incompatible"
                    candidate["issues"].append("Recorded dataset hash differs from the current dataset; preserve as historical inventory")
            evidence = {"source_path": candidate["source_path"], "model_hash": candidate.get("model_hash"),
                        "metadata": metadata, "provenance": provenance,
                        "observed_pm4py_version": candidate["observed_pm4py_version"]}
            candidate["candidate_id"] = stable_id("legacy", evidence)
            candidates.append(candidate)
        for path in sorted(directory.rglob("*.csv")):
            if path.name not in ("evaluation_summary.csv", "alignment_summary.csv"):
                continue
            for row in csv.DictReader(path.open()):
                name = row.get("model")
                if name and name not in model_stems:
                    metrics_only.append({"source_path": str(path.relative_to(root)), "model_name": name,
                                         "dataset_id": dataset, "status": "metrics_only", "metrics": row})
    payload = {"schema_version": 1, "manifest_version": manifest["manifest_version"],
               "candidates": candidates, "metrics_only": metrics_only,
               "counts": dict(Counter(row["verification_status"] for row in candidates))}
    payload["audit_id"] = stable_id("audit", payload)
    report = store.snapshot("audits", payload)
    lines = ["# 历史模型审计报告", "", f"审计 ID：`{payload['audit_id']}`", "",
             f"模型文件：{len(candidates)}；来源状态：{payload['counts']}；仅指标记录：{len(metrics_only)}。", "",
             "未确认模型不会自动重算，也不会视为已完成。人工确认与 verified 分开记录。", "",
             "| Candidate ID | 数据集 | 角色 | 算法 | 文件有效 | 证据状态 | 当前匹配数 | 文件 |",
             "| --- | --- | --- | --- | --- | --- | ---: | --- |"]
    for row in candidates:
        lines.append(f"| {row['candidate_id']} | {row['dataset_id']} | {row['role']} | {row.get('algorithm_id', '?')} | {row['file_valid']} | {row['verification_status']} | {len(row['active_candidate_experiment_ids'])} | {row['source_path']} |")
    publish(report.with_suffix(".md"), ("\n".join(lines) + "\n").encode())
    return payload, report


def decision_for(store, candidate_id):
    return max(store.rows(f"decisions/{candidate_id}"), key=lambda row: row["recorded_at"], default=None)


def accept_candidate(store, audit, candidate_id, *, reviewer, reason, dataset_hash):
    require(bool(reviewer.strip()) and bool(reason.strip()), "Reviewer and reason are required")
    candidate = next((row for row in audit["candidates"] if row["candidate_id"] == candidate_id), None)
    require(candidate is not None, "Candidate is not in this audit")
    require(candidate["file_valid"] and candidate["verification_status"] != "incompatible",
            "Incompatible or invalid candidates cannot be manually accepted")
    require(valid_record(candidate)[0], "Legacy file changed since audit; generate a fresh audit")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", dataset_hash) is not None, "Provide the confirmed dataset SHA-256")
    require(candidate["historical_dataset_hash"] in (None, dataset_hash), "Confirmed hash contradicts recorded historical hash")
    row = {"candidate_id": candidate_id, "verification_status": "manually_accepted", "reviewer": reviewer,
           "reason": reason, "accepted_dataset_hash": dataset_hash, "recorded_at": now(),
           "audit_id": audit["audit_id"], "model_hash": candidate["model_hash"]}
    previous = decision_for(store, candidate_id)
    if previous and all(previous.get(key) == row[key] for key in ("reviewer", "reason", "accepted_dataset_hash", "verification_status")):
        return previous
    row["decision_id"] = stable_id("decision", row)
    publish_json(store.base / "decisions" / candidate_id / f"{row['decision_id']}.json", row)
    return row


def import_legacy(store, audit, manifest):
    experiments = {row["experiment_id"]: row for row in manifest["experiments"]}
    imported = []
    for candidate in audit["candidates"]:
        # This inventory includes non-active configurations and separate remeasurements.
        store.snapshot("legacy_inventory", candidate)
        decision = decision_for(store, candidate["candidate_id"])
        status = candidate["verification_status"]
        if decision and status != "incompatible" and candidate["file_valid"]:
            status = decision["verification_status"]
        if status not in ("verified", "manually_accepted"):
            continue
        source = Path(candidate["model_path"])
        require(content_hash(source) == candidate["model_hash"], "Legacy model changed since audit; audit again")
        model = import_model(store, source)
        dataset_hash = (decision["accepted_dataset_hash"] if status == "manually_accepted"
                        else candidate["historical_dataset_hash"])
        association = {"candidate_id": candidate["candidate_id"], "dataset_id": candidate["dataset_id"],
                       "accepted_dataset_hash": dataset_hash, "verification_status": status,
                       "decision": decision, "result_source": "legacy", "role": candidate["role"],
                       "observed_provenance": candidate["observed_provenance"],
                       "historical_dataset_hash": candidate["historical_dataset_hash"],
                       "historical_implementation_version": candidate["historical_implementation_version"],
                       "pm4py_version": candidate["observed_pm4py_version"],
                       "discovery_implementation_version": candidate["historical_implementation_version"],
                       "hyperparameters": candidate["hyperparameters"], "algorithm": candidate["algorithm_id"],
                       "algorithm_variant": candidate["variant"], "configuration_id": candidate["configuration_id"],
                       "source_path": candidate["source_path"], "experiment_ids": [], **model}
        association["discovery_runtime"] = candidate["discovery_runtime"]
        association["execution_timestamp"] = candidate["observed_provenance"].get("execution_timestamp")
        for experiment in experiments.values():
            if (experiment["dataset_id"] == candidate["dataset_id"] and
                    experiment["dataset_content_hash"] == dataset_hash and
                    experiment["configuration_id"] == candidate["configuration_id"]):
                # A remeasurement is a separate model observation, never the original timing.
                association["experiment_ids"].append(experiment["experiment_id"])
                with lock(store.base / "locks" / f"{experiment['experiment_id']}.lock") as fd:
                    record_id = stable_id("import", {"candidate": candidate["candidate_id"],
                                                     "experiment": experiment["experiment_id"], "decision": decision})
                    prior = store.latest(experiment["experiment_id"])
                    already_imported = (store.base / "attempts" / experiment["experiment_id"] / f"{record_id}.json").is_file()
                    if fd is not None and not already_imported and (prior is None or prior["discovery_status"] != "completed"):
                        store.record(experiment, "completed", record_id=record_id,
                                     attempt_id=record_id, result_source="legacy", verification_status=status,
                                     candidate_id=candidate["candidate_id"], legacy_role=candidate["role"],
                                     legacy_source_path=candidate["source_path"], discovery_runtime=candidate["discovery_runtime"],
                                     execution_timestamp=candidate["observed_provenance"].get("execution_timestamp"),
                                     historical_dataset_hash=candidate["historical_dataset_hash"],
                                     observed_discovery_implementation_version=candidate["historical_implementation_version"],
                                     observed_pm4py_version=candidate["observed_pm4py_version"],
                                     provenance=association["observed_provenance"], acceptance=decision, **model)
        store.snapshot("legacy_associations", association)
        imported.append(association)
    return imported
