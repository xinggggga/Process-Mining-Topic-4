"""Dataset-content-aware experiment manifests and standalone orchestration."""

from pathlib import Path

from .configuration import algorithm_configurations, dataset_registry
from .storage import content_hash, persist_snapshot, stable_id
from .validation import require


ROOT = Path(__file__).resolve().parents[1]


def experiment_manifest(registry, configurations):
    experiments = []
    for dataset in registry["datasets"]:
        if not dataset["enabled"]:
            continue
        require(dataset["available"] and dataset["dataset_content_hash"],
                f"{dataset['dataset_id']}: no content hash available")
        for configuration in configurations["configurations"]:
            identity = {
                "dataset_id": dataset["dataset_id"],
                "dataset_content_hash": dataset["dataset_content_hash"],
                "configuration_id": configuration["configuration_id"],
                "pm4py_version": configurations["pm4py_version"],
                "discovery_implementation_version": configurations["discovery_implementation_version"],
            }
            experiments.append(identity | {
                "experiment_id": stable_id("exp", identity),
                "dataset_family": dataset["dataset_family"], "split": dataset["split"],
                "file_path": dataset["file_path"], "algorithm_id": configuration["algorithm_id"],
                "variant": configuration["variant"], "hyperparameters": configuration["hyperparameters"],
                "configuration_version": configurations["configuration_version"], "status": "planned",
            })
    payload = {
        "schema_version": 1, "validation": "passed", "registry_version": registry["registry_version"],
        "configuration_version": configurations["configuration_version"],
        "pm4py_version": configurations["pm4py_version"],
        "discovery_implementation_version": configurations["discovery_implementation_version"],
        "experiments": sorted(experiments, key=lambda row: row["experiment_id"]),
    }
    return payload | {"manifest_version": stable_id("manifest", payload)}


def verify_dataset_contents(registry, root):
    """Catch stale upstream asset snapshots before publishing a new manifest."""
    for dataset in registry["datasets"]:
        if dataset["enabled"]:
            path = Path(root) / dataset["file_path"]
            require(path.is_file() and content_hash(path) == dataset["dataset_content_hash"],
                    f"{dataset['dataset_id']}: content changed since dataset_registry; regenerate all assets")


def plan(root=ROOT, config_dir=None, artifact_dir=None, persist=True):
    root = Path(root)
    config_dir = Path(config_dir) if config_dir is not None else root / "config"
    artifact_dir = Path(artifact_dir) if artifact_dir is not None else root / "planning_artifacts"
    registry = dataset_registry(config_dir / "datasets.yaml", root)
    configurations = algorithm_configurations(config_dir / "algorithms.yaml")
    verify_dataset_contents(registry, root)
    manifest = experiment_manifest(registry, configurations)
    result = {"dataset_registry": registry, "algorithm_configurations": configurations,
              "experiment_manifest": manifest}
    if persist:
        for kind, version_key in [("dataset_registry", "registry_version"),
                                  ("algorithm_configurations", "configuration_version"),
                                  ("experiment_manifest", "manifest_version")]:
            persist_snapshot(artifact_dir, kind, result[kind][version_key], result[kind])
    return result
