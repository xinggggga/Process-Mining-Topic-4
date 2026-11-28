"""Phase 1 planning and Phase 2 process model assets."""

from collections import Counter
from importlib.metadata import version
import json
import os
from pathlib import Path

from dagster import (AssetExecutionContext, ConfigurableResource, Definitions,
                     AssetSelection, MetadataValue, TableRecord, asset, define_asset_job, multiprocess_executor)

from . import GENERATOR_VERSION, IMPLEMENTATION_VERSION
from .adapters import check_installed_contracts
from .configuration import algorithm_configurations as generate_configurations
from .configuration import dataset_registry as load_registry, load_yaml
from .planner import ROOT, experiment_manifest as generate_manifest
from .storage import canonical, persist_snapshot
from .validation import require


class PlanningPaths(ConfigurableResource):
    root: str = str(ROOT)
    config_dir: str = str(ROOT / "config")
    artifact_dir: str = str(ROOT / "planning_artifacts")
    model_artifact_dir: str = str(ROOT / "model_artifacts")


def preview(rows, columns):
    if not rows:
        return MetadataValue.md("No rows in this planning snapshot.")
    records = []
    for row in rows[:25]:
        values = {}
        for column in columns:
            value = row.get(column)
            values[column] = json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value
        records.append(TableRecord(values))
    return MetadataValue.table(records)


@asset(group_name="experiment_planning", description="Logical dataset registry with SHA-256 content versions; no XES parsing.")
def dataset_registry(context: AssetExecutionContext, paths: PlanningPaths):
    result = load_registry(Path(paths.config_dir) / "datasets.yaml", paths.root)
    artifact = persist_snapshot(paths.artifact_dir, "dataset_registry", result["registry_version"], result)
    rows = result["datasets"]
    context.add_output_metadata({
        "validation": "passed", "total_datasets": len(rows),
        "enabled_datasets": sum(row["enabled"] for row in rows),
        "disabled_datasets": sum(not row["enabled"] for row in rows),
        "available_datasets": sum(row["available"] for row in rows),
        "missing_datasets": sum(not row["available"] for row in rows),
        "training_logs": sum(row["split"] == "train" for row in rows),
        "test_logs": sum(row["split"] == "test" for row in rows),
        "enabled_training_logs": sum(row["enabled"] and row["split"] == "train" for row in rows),
        "enabled_test_logs": sum(row["enabled"] and row["split"] == "test" for row in rows),
        "registry_version": result["registry_version"], "artifact": MetadataValue.path(str(artifact)),
        "dataset_preview": preview(rows, ["dataset_id", "dataset_family", "split", "enabled", "available", "file_path"]),
    })
    return result


@asset(group_name="experiment_planning", description="Validated defaults, grid or LHS configurations, deduplicated and versioned.")
def algorithm_configurations(context: AssetExecutionContext, paths: PlanningPaths):
    result = generate_configurations(Path(paths.config_dir) / "algorithms.yaml")
    artifact = persist_snapshot(paths.artifact_dir, "algorithm_configurations", result["configuration_version"], result)
    variant_counts = Counter((row["algorithm_id"], row["variant"]) for row in result["configurations"])
    context.add_output_metadata({
        "validation": "passed", "pm4py_version": result["pm4py_version"],
        "discovery_implementation_version": result["discovery_implementation_version"],
        "enabled_algorithms": sum(row["enabled"] for row in result["algorithms"]),
        "configuration_count": len(result["configurations"]),
        "duplicate_count": sum(row["duplicate_count"] for row in result["algorithms"]),
        "configuration_version": result["configuration_version"],
        "artifact": MetadataValue.path(str(artifact)),
        "algorithm_preview": preview(result["algorithms"], ["algorithm_id", "variant", "enabled", "sampling_strategy",
                                                            "sampling_budget", "configuration_count", "duplicate_count", "excluded_count"]),
        "variant_counts": preview([{"algorithm_id": key[0], "variant": key[1], "configuration_count": value}
                                   for key, value in sorted(variant_counts.items())],
                                  ["algorithm_id", "variant", "configuration_count"]),
        "configuration_preview": preview(result["configurations"], ["algorithm_id", "variant", "hyperparameters", "sources"]),
    })
    return result


@asset(group_name="experiment_planning", description="Active content-aware experiment plan. Materialization never means experiment completion.")
def experiment_manifest(context: AssetExecutionContext, paths: PlanningPaths,
                        dataset_registry, algorithm_configurations):
    # A user may materialize just this asset with cached upstream outputs. Refuse
    # stale configuration/content instead of publishing an obsolete active plan.
    current_registry = load_registry(Path(paths.config_dir) / "datasets.yaml", paths.root)
    require(current_registry["registry_version"] == dataset_registry["registry_version"],
            "Dataset configuration or content changed; rematerialize all three planning assets")
    current_algorithms = load_yaml(Path(paths.config_dir) / "algorithms.yaml", "algorithms")
    require(canonical(current_algorithms) == canonical(algorithm_configurations["source_configuration"]),
            "Algorithm configuration changed; rematerialize all three planning assets")
    environment = {"pm4py_version": check_installed_contracts(),
                   "discovery_implementation_version": IMPLEMENTATION_VERSION,
                   "generator_version": GENERATOR_VERSION,
                   "scipy_version": version("scipy"), "numpy_version": version("numpy")}
    require(all(algorithm_configurations[key] == value for key, value in environment.items()),
            "Planning environment or implementation changed; rematerialize all three planning assets")
    result = generate_manifest(dataset_registry, algorithm_configurations)
    artifact = persist_snapshot(paths.artifact_dir, "experiment_manifest", result["manifest_version"], result)
    from model_generation import PARTITIONS_NAME
    context.instance.add_dynamic_partitions(PARTITIONS_NAME, [row["experiment_id"] for row in result["experiments"]])
    context.add_output_metadata({
        "validation": "passed", "total_planned_experiments": len(result["experiments"]),
        "manifest_version": result["manifest_version"],
        "artifact": MetadataValue.path(str(artifact)),
        "experiment_preview": preview(result["experiments"], ["experiment_id", "dataset_id", "split", "algorithm_id",
                                                              "variant", "hyperparameters", "status"]),
    })
    return result


ASSETS = [dataset_registry, algorithm_configurations, experiment_manifest]
from model_generation.dagster_assets import (GENERATE_JOB, REGISTRY_JOB, RETRY_JOB,
    pending_experiments_sensor, process_model_registry, process_models)

ALL_ASSETS = ASSETS + [process_models, process_model_registry]
PLANNING_JOB = define_asset_job("plan_experiments", selection=AssetSelection.assets(*ASSETS))
_root = Path(os.environ.get("PROCESS_MINING_ROOT", ROOT)).resolve()
defs = Definitions(assets=ALL_ASSETS,
                   jobs=[PLANNING_JOB, GENERATE_JOB, RETRY_JOB, REGISTRY_JOB],
                   sensors=[pending_experiments_sensor],
                   executor=multiprocess_executor.configured({"max_concurrent": 2}),
                   resources={"paths": PlanningPaths(
    root=str(_root),
    config_dir=os.environ.get("PROCESS_MINING_CONFIG_DIR", str(_root / "config")),
    artifact_dir=os.environ.get("PROCESS_MINING_ARTIFACT_DIR", str(_root / "planning_artifacts")),
    model_artifact_dir=os.environ.get("PROCESS_MINING_MODEL_ARTIFACT_DIR", str(_root / "model_artifacts")),
)})
