"""Evaluate generated models using the currently enabled dataset/algorithm configs."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from experiment_planning.planner import ROOT, plan
from experiment_planning.validation import ConfigurationError, require
from model_generation.metadata import THREAD_LIMITS, hardware_snapshot, software_snapshot
from model_generation.runner import stop_group
from model_generation.reporting import materialize_models
from model_generation.recovery import load_info, metric_rows, METRIC_TERMINAL
from model_generation.store import Store, now, read_json
from model_evaluation import METRICS
from model_evaluation.io import atomic_json, save_summary


def select_models(root, source):
    """Select solely by YAML; missing generated models remain explicit error rows."""
    planned = plan(root, persist=False)
    source = Path(source).resolve()
    require(source.is_dir(), f"Model run directory does not exist: {source}")
    selected = []
    store = Store(source)
    compact_path = source/"records/run_info.json"
    compact = read_json(compact_path) if compact_path.exists() else {}
    records = {row["experiment_id"]: row for row in compact.get("model_index", compact.get("experiments", []))}
    for expected in planned["experiment_manifest"]["experiments"]:
        recorded = records.get(expected["experiment_id"]) if compact else store.latest(expected["experiment_id"])
        row = expected | (recorded or {"discovery_status": "missing"})
        if row.get("model_file"):
            row["model_path"] = str(source/row["model_file"])
        selected.append(row)
    return selected, planned


def run_evaluation(root=ROOT, *, models, output=None, workers=2, dry_run=False, on_progress=None, available_only=False, resume=False, metric_timeout_seconds=None):
    require(type(workers) is int and workers > 0, "workers must be a positive integer")
    require(metric_timeout_seconds is None or (type(metric_timeout_seconds) in (int, float)
            and 0 < metric_timeout_seconds < float("inf")), "metric timeout must be positive and finite")
    root = Path(root).resolve()
    source = Path(models).resolve()
    output = Path(output).resolve() if output else source
    previous = load_info(output) if resume else {}
    if resume:
        require(bool(previous.get("run", {}).get("evaluation")), "恢复需要已有的评估结果目录")
        experiments = [dict(row) for row in previous["experiments"]]
        for row in experiments:
            if row.get("model_file"):
                row["model_path"] = str(output/row["model_file"])
        planned = previous["run"]["evaluation"]["resolved_plan"]
    else:
        experiments, planned = select_models(root, source)
    configured_count = len(experiments)
    if available_only:
        experiments = [row for row in experiments if row.get("discovery_status") == "completed"]
    evaluation_id = "evaluation_" + uuid.uuid4().hex
    metadata = {"evaluation_id": evaluation_id, "started_at": now(), "models_directory": str(source),
        "hardware": hardware_snapshot(), "software": software_snapshot(), "resolved_plan": planned,
        "settings": {"workers": workers, "time_limit_seconds": metric_timeout_seconds,
            "time_limit_scope": "worker_process_including_loading",
            "available_only": available_only, "configured_experiment_count": configured_count, "thread_limits": THREAD_LIMITS,
            "pm4py_internal_threading": False, "fitness_aggregation": "log_fitness",
            "alignment_fitness_variant": "VERSION_STATE_EQUATION_A_STAR",
            "alignment_precision_variant": "ALIGN_ETCONFORMANCE", "token_precision_variant": "ETCONFORMANCE_TOKEN",
            "token_fitness_consider_remaining": True, "token_fitness_consider_unknown_activities": True}}
    recovered_metrics = metric_rows(output, previous) if resume else {}
    selected_ids = {row["experiment_id"] for row in experiments}
    finished_metrics = {key: row for key, row in recovered_metrics.items()
                        if key[0] in selected_ids and key[1] in METRICS and row.get("status") in METRIC_TERMINAL}
    if resume:
        history = list(previous["run"]["evaluation"].get("resume_history", []))
        history.append({key: previous["run"]["evaluation"].get(key) for key in (
            "evaluation_id", "started_at", "finished_at", "hardware", "settings", "batch_runtime_seconds")})
        metadata["resume_history"] = history
    if dry_run:
        return {"experiment_count": len(experiments), "metric_count": len(experiments)*len(METRICS),
                "available_models": sum(row.get("discovery_status")=="completed" for row in experiments), "dry_run": True,
                "remaining_metric_count": len(experiments)*len(METRICS)-len(finished_metrics)}
    source_info = source/"records/run_info.json"
    metadata["discovery_run"] = (previous["run"] if resume else
        read_json(source_info).get("run", {}) if source_info.exists() else {})
    experiments = materialize_models(output, experiments)
    (output/"records").mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".work-evaluation-", dir=output/"records") as temporary:
        work = Path(temporary)
        metrics = dict(finished_metrics)
        jobs = []
        for experiment in experiments:
            for metric in METRICS:
                key = (experiment["experiment_id"], metric)
                if key in finished_metrics:
                    continue
                if experiment.get("discovery_status") != "completed":
                    result = {"evaluation_id": evaluation_id, "experiment_id": key[0], "metric": metric,
                        "status": "model_unavailable", "value": None, "runtime": None,
                        "error": f"Discovery status: {experiment.get('discovery_status')}"}
                    metrics[key] = result
                    atomic_json(work/"metrics"/key[0]/f"{metric}.json", result)
                else:
                    jobs.append((experiment, metric))
        save_summary(output, metadata, experiments, metrics)
        cancelled = threading.Event()
        environment = {**os.environ, **THREAD_LIMITS, "PYTHONUNBUFFERED": "1",
            "PM4PY_DEFAULT_IS_THREADING_MANAGEMENT_ENABLED": "False",
            "PYTHONPATH": str(ROOT)+os.pathsep+os.environ.get("PYTHONPATH", "")}

        def execute(job):
            experiment, metric = job
            result_path = work/"metrics"/experiment["experiment_id"]/f"{metric}.json"
            request_path = work/"requests"/experiment["experiment_id"]/f"{metric}.json"
            request = {"evaluation_id": evaluation_id, "root": str(root), "experiment": experiment,
                "metric": metric, "result_path": str(result_path), "settings": metadata["settings"]}
            atomic_json(request_path, request)
            log_path = work/"logs"/experiment["experiment_id"]/f"{metric}.log"
            log_path.parent.mkdir(parents=True, exist_ok=True)
            process = None
            worker_started = time.perf_counter()
            try:
                if cancelled.is_set():
                    raise InterruptedError("Evaluation cancelled")
                with log_path.open("wb") as logfile:
                    process = subprocess.Popen([sys.executable, "-m", "model_evaluation.worker", str(request_path)],
                        cwd=root, env=environment, stdout=logfile, stderr=subprocess.STDOUT, start_new_session=True)
                while process.poll() is None:
                    if metric_timeout_seconds is not None and time.perf_counter()-worker_started >= metric_timeout_seconds:
                        stopped_at = time.perf_counter()
                        stop_group(process)
                        result = read_json(result_path) if result_path.exists() else {}
                        # Completion may have been committed immediately before exit.
                        if result.get("status") != "completed":
                            metric_started = result.pop("metric_started_monotonic", None)
                            result.update(evaluation_id=evaluation_id, experiment_id=experiment["experiment_id"], metric=metric,
                                status="timeout", value=None,
                                runtime=max(0, stopped_at-metric_started) if metric_started is not None else None,
                                total_runtime=time.perf_counter()-worker_started,
                                time_limit_seconds=metric_timeout_seconds, finished_at=now(),
                                settings=metadata["settings"],
                                error=f"Metric worker exceeded {metric_timeout_seconds}s including initialization/loading; process group terminated")
                            atomic_json(result_path, result)
                        return (experiment["experiment_id"], metric), result
                    if cancelled.wait(0.1):
                        raise InterruptedError("Evaluation cancelled")
                stop_group(process)
                require(result_path.is_file(), f"Worker exited {process.returncode} without a result")
                result = read_json(result_path)
                require(process.returncode == 0 and result["status"] != "running", f"Worker exited {process.returncode} before finishing")
                return (experiment["experiment_id"], metric), result
            except Exception as error:
                if process is not None:
                    stop_group(process)
                result = read_json(result_path) if result_path.exists() else {}
                result.update(evaluation_id=evaluation_id, experiment_id=experiment["experiment_id"], metric=metric,
                    status="interrupted" if cancelled.is_set() else "error", value=None,
                    error=f"{type(error).__name__}: {error}")
                atomic_json(result_path, result)
                return (experiment["experiment_id"], metric), result

        batch_started = time.perf_counter()
        try:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(execute, job) for job in jobs]
                try:
                    for future in as_completed(futures):
                        key, result = future.result()
                        metrics[key] = result
                        save_summary(output, metadata, experiments, metrics)
                        if on_progress:
                            on_progress(key, result)
                except BaseException:
                    cancelled.set()
                    for future in futures:
                        future.cancel()
                    raise
        finally:
            # Collect all finished metric files before removing temporary bookkeeping,
            # including results completed just as the user interrupted the parent.
            for path in (work/"metrics").rglob("*.json"):
                result = read_json(path)
                metrics[(result["experiment_id"], result["metric"])] = result
            metadata.update(finished_at=now(), batch_runtime_seconds=time.perf_counter()-batch_started,
                status="interrupted" if cancelled.is_set() else "finished")
            save_summary(output, metadata, experiments, metrics)
        return {"output": str(output), "experiment_count": len(experiments), "metric_count": len(experiments)*len(METRICS),
            "completed_metrics": sum(row["status"]=="completed" for row in metrics.values()), "dry_run": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description="四项 conformance 指标及 runtime，可选逐项处理超时")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--models", type=Path, required=True, help="生成结果目录，如 model_artifacts/slurm-234748")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--metric-timeout", type=float, help="每项指标工作进程的最大秒数，含加载；超时跳过，默认不限时")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", action="store_true", help="仅恢复原评估中未完成的指标，保留已完成和明确报错的结果")
    parser.add_argument("--available-only", action="store_true", help="仅评估当前配置中已有完成记录的模型")
    args = parser.parse_args(argv)
    try:
        def progress(key, result):
            print(f"{key[0]} / {key[1]}: {result['status']} value={result.get('value')} runtime={result.get('runtime')}s", flush=True)
        result = run_evaluation(args.root, models=args.models, output=args.output, workers=args.workers,
                                dry_run=args.dry_run, on_progress=progress, available_only=args.available_only,
                                resume=args.resume or int(os.environ.get("SLURM_RESTART_COUNT", "0")) > 0,
                                metric_timeout_seconds=args.metric_timeout)
    except (ConfigurationError, OSError, ValueError) as error:
        parser.exit(2, f"评估错误：{error}\n")
    except KeyboardInterrupt:
        parser.exit(130, "评估已中断，已完成的单项结果保留。\n")
    print(result, flush=True)
    return 0 if result["dry_run"] or result["completed_metrics"] == result["metric_count"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
