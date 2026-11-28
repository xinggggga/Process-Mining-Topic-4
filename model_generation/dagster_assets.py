"""Dynamic experiment partitions and registry refresh, with opt-in batching."""

from pathlib import Path

from dagster import (AllPartitionMapping, AssetDep, AssetExecutionContext, AssetKey,
                     AssetSelection, Config, DefaultSensorStatus, DynamicPartitionsDefinition,
                     Failure, MetadataValue, ResourceParam, RetryPolicy, RunRequest, SensorResult,
                     asset, define_asset_job, sensor)

from experiment_planning.planner import plan
from . import PARTITIONS_NAME
from .registry import refresh_registry
from .runner import Engine
from .store import Store, read_json


EXPERIMENT_PARTITIONS = DynamicPartitionsDefinition(name=PARTITIONS_NAME)


class ExecutionOptions(Config):
    retry_failed: bool = False
    regenerate_stale: bool = False
    force: bool = False
    manifest_path: str = ""


def selected_manifest(instance, paths, override=""):
    if override:
        return read_json(override)
    event = instance.get_latest_materialization_event(AssetKey("experiment_manifest"))
    if event:
        metadata = event.asset_materialization.metadata
        return read_json(metadata["artifact"].value)
    # Useful for initial standalone registry refresh; this never executes discovery.
    return plan(paths.root, config_dir=paths.config_dir, persist=False)["experiment_manifest"]


@asset(group_name="process_generation", partitions_def=EXPERIMENT_PARTITIONS,
       deps=[AssetDep("experiment_manifest")], required_resource_keys={"paths"},
       retry_policy=RetryPolicy(max_retries=0),
       description="One persistent, locked discovery attempt per experiment. Completed PNML is validated and reused.")
def process_models(context: AssetExecutionContext, config: ExecutionOptions):
    paths = context.resources.paths
    manifest = selected_manifest(context.instance, paths, config.manifest_path)
    engine = Engine(paths.root, manifest, Store(paths.model_artifact_dir))
    try:
        row = engine.execute(context.partition_key, retry_failed=config.retry_failed,
                             regenerate_stale=config.regenerate_stale, force=config.force)
    except Exception as error:
        raise Failure(f"Process discovery could not be started: {error}") from error
    metadata = {"experiment_id": context.partition_key, "discovery_status": row["discovery_status"],
                "verification_status": row.get("verification_status", "unverified"),
                "result_source": row.get("result_source", "none"), "action": row.get("action", "attempt_finished"),
                "error_message": row.get("error_message") or "", "attempt_id": row.get("attempt_id", "none"),
                "discovery_runtime": row.get("discovery_runtime"), "model_id": row.get("model_id") or "none"}
    if row.get("model_path"):
        metadata["model_path"] = MetadataValue.path(row["model_path"])
    if row.get("log_path"):
        metadata["log_path"] = MetadataValue.path(row["log_path"])
    context.add_output_metadata(metadata)
    context.log.info(f"{context.partition_key}: {row['discovery_status']} ({metadata['action']})")
    if row["discovery_status"] != "completed":
        raise Failure(f"Discovery state: {row['discovery_status']}: {metadata['error_message']}", metadata=metadata)
    return row


@asset(group_name="process_generation", required_resource_keys={"paths"},
       deps=[AssetDep(process_models, partition_mapping=AllPartitionMapping())],
       description="Read persistent attempts and all legacy models. Refresh never invokes discovery.")
def process_model_registry(context: AssetExecutionContext):
    paths = context.resources.paths
    manifest = selected_manifest(context.instance, paths)
    result, artifact = refresh_registry(paths.root, manifest, Store(paths.model_artifact_dir))
    from experiment_planning.definitions import preview
    context.add_output_metadata({
        **result["counts"], "artifact": MetadataValue.path(str(artifact)),
        "experiment_preview": preview(result["experiments"], ["experiment_id", "dataset_id", "algorithm_id",
                                                              "discovery_status", "verification_status", "active"]),
        "model_preview": preview(result["models"], ["model_id", "model_path", "usable", "associations"]),
        "legacy_preview": preview(result["legacy_candidates"], ["candidate_id", "dataset_id", "role", "verification_status"]),
    })
    return result


GENERATE_JOB = define_asset_job("generate_process_models", selection=AssetSelection.assets(process_models))
RETRY_JOB = define_asset_job("retry_process_models", selection=AssetSelection.assets(process_models), config={
    "ops": {"process_models": {"config": {"retry_failed": True}}},
})
REGISTRY_JOB = define_asset_job("refresh_model_registry", selection=AssetSelection.assets(process_model_registry))


@sensor(job=GENERATE_JOB, minimum_interval_seconds=30,
        default_status=DefaultSensorStatus.STOPPED,
        description="Opt-in pending discovery; persistent records determine eligibility. Initial filter: Sepsis only.")
def pending_experiments_sensor(context, paths: ResourceParam[object]):
    manifest = selected_manifest(context.instance, paths)
    engine = Engine(paths.root, manifest, Store(paths.model_artifact_dir))
    keys = list(engine.experiments)
    pending = engine.pending(batch_filter=True)[:engine.policy.max_batch_size]
    return SensorResult(dynamic_partitions_requests=[EXPERIMENT_PARTITIONS.build_add_request(keys)],
        run_requests=[RunRequest(partition_key=key,
            run_key=f"{manifest['manifest_version']}:{key}:{len(engine.store.records(key))}") for key in pending])
