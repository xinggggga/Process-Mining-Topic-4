import json

import pytest
import yaml
from dagster import (AssetKey, DagsterInstance, Definitions, build_asset_context,
                     execute_job, materialize)
from dagster._core.definitions.reconstruct import ReconstructableRepository

from experiment_planning.definitions import ALL_ASSETS, ASSETS, PlanningPaths, defs, experiment_manifest
from experiment_planning.planner import ROOT, plan
from experiment_planning.validation import ConfigurationError


def test_definitions_load_five_assets_and_planning_dependencies():
    Definitions.validate_loadable(defs)
    assert {next(iter(asset.keys)) for asset in ASSETS} == {
        AssetKey("dataset_registry"), AssetKey("algorithm_configurations"), AssetKey("experiment_manifest")}
    assert {next(iter(asset.keys)) for asset in ALL_ASSETS} == {
        AssetKey(name) for name in ("dataset_registry", "algorithm_configurations", "experiment_manifest", "process_models", "process_model_registry")}
    manifest = next(asset for asset in ASSETS if AssetKey("experiment_manifest") in asset.keys)
    assert manifest.asset_deps[AssetKey("experiment_manifest")] == {
        AssetKey("dataset_registry"), AssetKey("algorithm_configurations")}
    for asset in ASSETS:
        key = next(iter(asset.keys))
        if key != AssetKey("experiment_manifest"):
            assert asset.asset_deps[key] == set()


def test_all_assets_materialize_with_real_logs_metadata_and_immutable_json(tmp_path):
    resources = {"paths": PlanningPaths(root=str(ROOT), config_dir=str(ROOT / "config"),
                                        artifact_dir=str(tmp_path / "artifacts"))}
    result = materialize(ASSETS, resources=resources)
    assert result.success
    events = {event.asset_key.to_user_string(): event for event in result.get_asset_materialization_events()}
    assert len(events) == 3
    datasets = events["dataset_registry"].event_specific_data.materialization.metadata
    assert datasets["enabled_datasets"].value == 2
    entries = yaml.safe_load((ROOT / "config/datasets.yaml").read_text())["datasets"]
    missing = sum(not (row["file_path"] and (ROOT / row["file_path"]).is_file()) for row in entries)
    assert datasets["missing_datasets"].value == missing
    assert len(datasets["dataset_preview"].records) == 19
    configurations = events["algorithm_configurations"].event_specific_data.materialization.metadata
    assert configurations["configuration_count"].value == 55
    assert configurations["duplicate_count"].value == 2
    manifest = events["experiment_manifest"].event_specific_data.materialization.metadata
    assert manifest["total_planned_experiments"].value == 110
    assert len(manifest["experiment_preview"].records) == 25
    artifacts = list((tmp_path / "artifacts").rglob("*.json"))
    assert len(artifacts) == 3
    persisted = json.loads(next((tmp_path / "artifacts/experiment_manifest").glob("*.json")).read_text())
    assert {row["status"] for row in persisted["experiments"]} == {"planned"}
    assert all(row["dataset_content_hash"].startswith("sha256:") for row in persisted["experiments"])
    before = {path: path.stat().st_mtime_ns for path in artifacts}
    assert materialize(ASSETS, resources=resources).success
    assert all(path.stat().st_mtime_ns == modified for path, modified in before.items())


@pytest.mark.parametrize("change", ["dataset_content", "dataset_disabled", "algorithm_disabled", "implementation_version"])
def test_manifest_asset_rejects_stale_upstream_snapshots(tmp_path, change, monkeypatch):
    config = tmp_path / "config"
    config.mkdir()
    (tmp_path / "one.xes").write_text("first content")
    datasets = {"schema_version": 1, "datasets": [{
        "dataset_id": "one", "dataset_family": "family", "domain": "example",
        "file_path": "one.xes", "split": "train", "enabled": True,
    }]}
    dataset_path = config / "datasets.yaml"
    dataset_path.write_text(yaml.safe_dump(datasets))
    algorithm_path = config / "algorithms.yaml"
    algorithm_path.write_text((ROOT / "config/algorithms.yaml").read_text())
    upstream = plan(tmp_path, persist=False)
    if change == "dataset_content":
        (tmp_path / "one.xes").write_text("different content")
    elif change == "dataset_disabled":
        datasets["datasets"][0]["enabled"] = False
        dataset_path.write_text(yaml.safe_dump(datasets))
    elif change == "algorithm_disabled":
        algorithms = yaml.safe_load(algorithm_path.read_text())
        algorithms["algorithms"][0]["enabled"] = False
        algorithm_path.write_text(yaml.safe_dump(algorithms))
    else:
        monkeypatch.setattr("experiment_planning.definitions.IMPLEMENTATION_VERSION", "changed")
    paths = PlanningPaths(root=str(tmp_path), config_dir=str(config), artifact_dir=str(tmp_path / "artifacts"))
    with build_asset_context(resources={"paths": paths}) as context:
        with pytest.raises(ConfigurationError, match="rematerialize all three"):
            experiment_manifest(context, dataset_registry=upstream["dataset_registry"],
                                algorithm_configurations=upstream["algorithm_configurations"])
    assert not (tmp_path / "artifacts").exists()


def test_parallel_upstream_workers_and_manifest_barrier(tmp_path):
    repository = ReconstructableRepository.for_module("experiment_planning.definitions", "defs")
    job = repository.get_reconstructable_job("plan_experiments")
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        with execute_job(job, instance=instance, run_config={
            "resources": {"paths": {"config": {"artifact_dir": str(tmp_path / "artifacts")}}},
        }) as result:
            assert result.success
            events = result.all_events
    assert len(list((tmp_path / "artifacts").rglob("*.json"))) == 3
    roots = {"algorithm_configurations", "dataset_registry"}
    launched = {event.step_key: index for index, event in enumerate(events)
                if event.event_type_value == "STEP_WORKER_STARTING" and event.step_key in roots}
    completed = {event.step_key: index for index, event in enumerate(events)
                 if event.event_type_value == "STEP_SUCCESS"}
    manifest_start = next(index for index, event in enumerate(events)
                          if event.event_type_value == "STEP_START" and event.step_key == "experiment_manifest")
    assert set(launched) == roots
    # Both independent workers are dispatched before either root completes.
    assert max(launched.values()) < min(completed[key] for key in roots)
    assert max(completed[key] for key in roots) < manifest_start
