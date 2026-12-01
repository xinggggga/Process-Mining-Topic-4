"""Generate models selected by config/datasets.yaml and config/algorithms.yaml."""

import argparse
from collections import Counter
from dataclasses import asdict
import hashlib
import os
import tempfile
import threading
import time
import uuid
from pathlib import Path

from experiment_planning.planner import ROOT, plan
from experiment_planning.validation import ConfigurationError
from model_generation.reporting import write_report
from model_generation.recovery import load_info, generation_rows, model_valid, GENERATION_TERMINAL
from model_generation.runner import Engine, Policy
from model_generation.store import Store, now
from model_generation.metadata import THREAD_LIMITS, hardware_snapshot, software_snapshot


def run_from_config(root=ROOT, *, output=None, dry_run=False, policy=None, on_plan=None, resume=False):
    """Execute every YAML-selected combination on every invocation."""
    root = Path(root).resolve()
    policy = policy or Policy()
    previous = load_info(output) if resume and output else {}
    if resume:
        if not previous:
            raise ConfigurationError("恢复需要 --output 指向已有的 records/run_info.json")
        planned = previous["run"]["resolved_plan"]
    else:
        planned = plan(root, persist=False)
    manifest = planned["experiment_manifest"]
    summary = {
        "datasets": [row["dataset_id"] for row in planned["dataset_registry"]["datasets"] if row["enabled"]],
        "algorithms": [row for row in planned["algorithm_configurations"]["algorithms"] if row["enabled"]],
        "experiment_count": len(manifest["experiments"]),
        "worker_limits": {"ilp": policy.max_ilp_workers, "other_algorithms": policy.max_parallel_workers,
                          "total": policy.max_ilp_workers + policy.max_parallel_workers},
        "manifest_version": manifest["manifest_version"],
        "dry_run": dry_run, "results": [], "actual_discovery_calls": 0,
    }
    recovered = generation_rows(output, previous) if resume else {}
    reusable = {key: row for key, row in recovered.items() if row.get("discovery_status") in GENERATION_TERMINAL
                and (row.get("discovery_status") != "completed" or model_valid(row, output))}
    summary["resume"] = resume
    summary["remaining_experiment_count"] = sum(row["experiment_id"] not in reusable for row in manifest["experiments"])
    if on_plan is not None:
        on_plan(summary)
    if dry_run:
        return summary
    context = {
        "run_id": "run_" + uuid.uuid4().hex,
        "hardware": hardware_snapshot(), "software": software_snapshot(),
        "execution_config": asdict(policy) | {"thread_limits": THREAD_LIMITS, "worker_limits": summary["worker_limits"]},
    }
    base = Path(output or root / "model_artifacts" / context["run_id"]).resolve()
    context["readable_model_root"] = str(base/"models")
    configs = previous.get("run", {}).get("config_files", {}) if resume else {}
    if not resume:
        for name in ("datasets", "algorithms"):
            data = (root / "config" / f"{name}.yaml").read_bytes()
            configs[name] = {"yaml": data.decode("utf-8"), "sha256": hashlib.sha256(data).hexdigest()}
    metadata = {key: value for key, value in context.items() if key != "readable_model_root"}
    metadata.update(started_at=now(), config_files=configs, resolved_plan=planned, output_directory=str(base))
    if resume:
        history = list(previous["run"].get("resume_history", []))
        history.append({key: previous["run"].get(key) for key in (
            "run_id", "started_at", "finished_at", "hardware", "execution_config", "batch_runtime_seconds")})
        metadata["resume_history"] = history
        metadata["resumed_from_run_id"] = previous["run"].get("run_id")
    rows = {row["experiment_id"]: reusable.get(row["experiment_id"], row | {"discovery_status": "planned"})
            for row in manifest["experiments"]}
    report_path = write_report(base, metadata, list(rows.values()))
    batch_started = time.perf_counter()
    report_lock = threading.Lock()
    with tempfile.TemporaryDirectory(prefix=".work-", dir=base/"records") as temporary:
        store = Store(temporary, context=context)
        pending_manifest = manifest | {"experiments": [row for row in manifest["experiments"] if row["experiment_id"] not in reusable]}
        engine = Engine(root, pending_manifest, store, policy=policy)
        def record_result(row):
            with report_lock:
                rows[row["experiment_id"]] = row
                write_report(base, metadata, list(rows.values()))
        try:
            engine.run_selected(on_result=record_result)
            summary["results"] = list(rows.values())
        finally:
            for key in rows:
                latest = store.latest(key)
                if latest:
                    rows[key] = latest
            metadata.update(finished_at=now(), batch_runtime_seconds=time.perf_counter()-batch_started,
                actual_discovery_calls=len(store.files("discovery_calls")))
            report_path = write_report(base, metadata, list(rows.values()))
    summary.update(run_id=context["run_id"], run_metadata_path=str(report_path), registry_path=str(report_path),
        csv_path=str(base/"records/results.csv"), model_directory=str(base/"models"),
        batch_runtime_seconds=metadata["batch_runtime_seconds"], actual_discovery_calls=metadata["actual_discovery_calls"])

    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="根据 datasets.yaml 和 algorithms.yaml 生成流程模型")
    parser.add_argument("--root", type=Path, default=ROOT, help="项目根目录，默认使用当前项目")
    parser.add_argument("--output", type=Path, help="模型与执行记录目录，默认 model_artifacts/")
    parser.add_argument("--dry-run", action="store_true", help="仅预览两个 YAML 选中的组合，不执行、不写文件")
    parser.add_argument("--resume", action="store_true", help="从已有输出恢复原任务清单，仅执行未完成部分")
    parser.add_argument("--workers", type=int, default=8, help="非 ILP 算法的合计并发数，默认 8；ILP 固定为 1")
    args = parser.parse_args(argv)
    # Slurm may requeue the *old spooled script*, which lacks a --resume flag.
    # Detect scheduler restarts here so that such scripts cannot reset results.
    resume = args.resume or int(os.environ.get("SLURM_RESTART_COUNT", "0")) > 0
    def show_plan(result):
        print("数据集：" + (", ".join(result["datasets"]) or "无"), flush=True)
        for row in result["algorithms"]:
            print(f"算法：{row['algorithm_id']}，采样：{row['sampling_strategy']}，配置数：{row['configuration_count']}", flush=True)
        print(f"实验组合数：{result['experiment_count']}", flush=True)
        if result["resume"]:
            print(f"恢复运行：待执行 {result['remaining_experiment_count']} 个组合", flush=True)
        limits = result["worker_limits"]
        print(f"并发上限：ILP={limits['ilp']}，其他算法合计={limits['other_algorithms']}，总计最多={limits['total']}", flush=True)
        if not args.dry_run:
            print("开始生成配置选中的全部模型，结果保存在 models/ 和 records/ 中。", flush=True)
    try:
        result = run_from_config(args.root, output=args.output, dry_run=args.dry_run,
            policy=Policy(max_parallel_workers=args.workers),
            on_plan=show_plan, resume=resume)
    except (ConfigurationError, OSError, ValueError) as error:
        parser.exit(2, f"配置或执行错误：{error}\n")
    except KeyboardInterrupt:
        parser.exit(130, "执行已中断，已保存进度。\n")
    if args.dry_run:
        print("仅预览：未执行 Discovery，未写入任何产物。")
        return 0
    for row in result["results"]:
        detail = row.get("action") or row.get("error_message") or row.get("model_path") or ""
        seconds = row.get("discovery_runtime")
        runtime = f" discovery={seconds:.3f}s" if seconds is not None else ""
        print(f"{row['dataset_id']} / {row['algorithm_id']}: {row['discovery_status']}{runtime} {detail}")
    print("状态统计：" + str(dict(Counter(row["discovery_status"] for row in result["results"]))))
    print(f"本次实际 Discovery 调用：{result['actual_discovery_calls']}")
    print(f"模型目录：{result['model_directory']}")
    print(f"批量执行耗时：{result['batch_runtime_seconds']:.3f} 秒")
    print(f"结果索引：{result['registry_path']}")
    print(f"结果 CSV：{result['csv_path']}")
    blocked = {"failed", "timeout", "invalid", "stale", "unverified", "interrupted"}
    return 1 if any(row["discovery_status"] in blocked for row in result["results"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
