from dagster import (AssetKey, DagsterInstance, DefaultSensorStatus, Definitions, build_sensor_context,
                     materialize, partition_loading_context)

from experiment_planning.definitions import ALL_ASSETS, ASSETS, PlanningPaths
from model_generation import PARTITIONS_NAME
from model_generation.dagster_assets import GENERATE_JOB, pending_experiments_sensor
from model_generation.runner import Engine
from model_generation.store import Store

# Share small-log fixtures, not the real BPI datasets.
from test_model_generation import project2, legacy, manifest


def paths(root):
    (root / "instance").mkdir(exist_ok=True)
    return PlanningPaths(root=str(root), config_dir=str(root / "config"),
                         artifact_dir=str(root / "planning_artifacts"), model_artifact_dir=str(root / "artifacts"))


def test_dynamic_partitions_single_experiment_reuse_and_registry_only_refresh(project2):
    legacy(project2, provenance=True)
    resources = {"paths": paths(project2)}
    with DagsterInstance.local_temp(str(project2 / "instance")) as instance:
        assert materialize(ASSETS, resources=resources, instance=instance).success
        keys = instance.get_dynamic_partitions(PARTITIONS_NAME)
        assert len(keys) == 3
        key = next(row["experiment_id"] for row in manifest(project2)["experiments"] if row["algorithm_id"] == "alpha")
        for _ in range(2):
            result = materialize(ALL_ASSETS, selection=["process_models"], resources=resources,
                                 instance=instance, partition_key=key)
            assert result.success
            event = result.get_asset_materialization_events()[0]
            metadata = event.event_specific_data.materialization.metadata
            assert metadata["action"].value == "skipped_completed"
            assert metadata["result_source"].value == "legacy"
        registry = materialize(ALL_ASSETS, selection=["process_model_registry"], resources=resources, instance=instance)
        assert registry.success
        assert len(registry.get_asset_materialization_events()) == 1
        assert not Store(project2 / "artifacts").files("discovery_calls")


def test_unverified_partition_is_paused_and_explicit_retry_runs_single_tiny_experiment(project2):
    resources = {"paths": paths(project2)}
    m = manifest(project2)
    key = next(row["experiment_id"] for row in m["experiments"] if row["algorithm_id"] == "alpha")
    source = legacy(project2)
    store = Store(project2 / "artifacts")
    with DagsterInstance.local_temp(str(project2 / "instance")) as instance:
        instance.add_dynamic_partitions(PARTITIONS_NAME, list(row["experiment_id"] for row in m["experiments"]))
        result = materialize(ALL_ASSETS, selection=["process_models"], resources=resources,
                             instance=instance, partition_key=key, raise_on_error=False)
        assert not result.success
        assert not store.files("discovery_calls")
        # An explicit failed record requires explicit retry; retain the legacy source.
        store.record(next(row for row in m["experiments"] if row["experiment_id"] == key),
                     "failed", attempt_id="previous", result_source="newly_generated", error_message="test")
        retry = materialize(ALL_ASSETS, selection=["process_models"], resources=resources,
            instance=instance, partition_key=key, run_config={"ops": {"process_models": {"config": {"retry_failed": True}}}})
        assert retry.success
        assert len(store.files("discovery_calls")) == 1
        assert source.is_file()
        again = materialize(ALL_ASSETS, selection=["process_models"], resources=resources,
                            instance=instance, partition_key=key)
        assert again.success and len(store.files("discovery_calls")) == 1


def test_pending_sensor_is_opt_in_and_creates_bounded_requests_without_discovery(project2):
    resources = {"paths": paths(project2)}
    repository = Definitions(assets=ALL_ASSETS, jobs=[GENERATE_JOB], sensors=[pending_experiments_sensor],
                             resources=resources).get_repository_def()
    with DagsterInstance.local_temp(str(project2 / "instance")) as instance:
        with build_sensor_context(instance=instance, instance_ref=instance.get_ref(),
                                  resources=resources, repository_def=repository) as context:
            with partition_loading_context(dynamic_partitions_store=instance):
                result = pending_experiments_sensor.evaluate_tick(context)
        assert len(result.run_requests) == 2
        assert len(result.dynamic_partitions_requests[0].partition_keys) == 3
        assert pending_experiments_sensor.default_status == DefaultSensorStatus.STOPPED
    assert not Store(project2 / "artifacts").files("discovery_calls")
