"""Generate models selected by config/datasets.yaml and config/algorithms.yaml."""

import argparse
from collections import Counter
from pathlib import Path

from experiment_planning.planner import ROOT, plan
from experiment_planning.validation import ConfigurationError
from model_generation.registry import refresh_registry
from model_generation.runner import Engine, Policy
from model_generation.store import Store


def run_from_config(root=ROOT, *, output=None, dry_run=False, policy=None,
                    retry_failed=False, regenerate_stale=False, force=False, on_plan=None):
    """Read fresh YAML every time. No manifest selection or dataset allowlist."""
    root = Path(root).resolve()
    policy = policy or Policy()
    planned = plan(root, persist=not dry_run)
    manifest = planned["experiment_manifest"]
    summary = {
        "datasets": [row["dataset_id"] for row in planned["dataset_registry"]["datasets"] if row["enabled"]],
        "algorithms": [row for row in planned["algorithm_configurations"]["algorithms"] if row["enabled"]],
        "experiment_count": len(manifest["experiments"]),
        "manifest_version": manifest["manifest_version"],
        "dry_run": dry_run, "results": [], "actual_discovery_calls": 0,
    }
    if on_plan is not None:
        on_plan(summary)
    if dry_run:
        return summary
    store = Store(output or root / "model_artifacts")
    engine = Engine(root, manifest, store, policy=policy)
    before = len(store.files("discovery_calls"))
    # Include all YAML-selected combinations; the engine validates caches and
    # reports paused states without performing unnecessary discovery.
    summary["results"] = engine.run(list(engine.experiments), retry_failed=retry_failed,
                                    regenerate_stale=regenerate_stale, force=force)
    summary["actual_discovery_calls"] = len(store.files("discovery_calls")) - before
    _, registry_path = refresh_registry(root, manifest, store, policy=policy)
    summary["registry_path"] = str(registry_path)
    summary["model_directory"] = str(store.base / "models")
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="根据 datasets.yaml 和 algorithms.yaml 生成流程模型")
    parser.add_argument("--root", type=Path, default=ROOT, help="项目根目录，默认使用当前项目")
    parser.add_argument("--output", type=Path, help="模型与执行记录目录，默认 model_artifacts/")
    parser.add_argument("--dry-run", action="store_true", help="仅预览两个 YAML 选中的组合，不执行、不写文件")
    parser.add_argument("--workers", type=int, default=2, help="最大并行发现数，默认 2")
    parser.add_argument("--timeout", type=float, default=120, help="单个任务超时秒数，默认 120")
    parser.add_argument("--retry-failed", action="store_true", help="允许重试选中范围内 failed/timeout/invalid 实验")
    parser.add_argument("--regenerate-stale", action="store_true", help="允许重新生成缺失或损坏的模型")
    parser.add_argument("--force", action="store_true", help="强制重算 YAML 选中的所有组合，保留旧模型与记录")
    args = parser.parse_args(argv)
    def show_plan(result):
        print("数据集：" + (", ".join(result["datasets"]) or "无"), flush=True)
        for row in result["algorithms"]:
            print(f"算法：{row['algorithm_id']}，采样：{row['sampling_strategy']}，配置数：{row['configuration_count']}", flush=True)
        print(f"实验组合数：{result['experiment_count']}", flush=True)
        if not args.dry_run:
            print("开始检查缓存并生成待执行模型，任务日志保存在输出目录的 logs/ 中。", flush=True)
    try:
        result = run_from_config(args.root, output=args.output, dry_run=args.dry_run,
            policy=Policy(discovery_timeout_seconds=args.timeout, max_parallel_workers=args.workers),
            retry_failed=args.retry_failed, regenerate_stale=args.regenerate_stale, force=args.force, on_plan=show_plan)
    except (ConfigurationError, OSError, ValueError) as error:
        parser.exit(2, f"配置或执行错误：{error}\n")
    except KeyboardInterrupt:
        parser.exit(130, "执行已中断，已保存进度。\n")
    if args.dry_run:
        print("仅预览：未执行 Discovery，未写入任何产物。")
        return 0
    for row in result["results"]:
        detail = row.get("action") or row.get("error_message") or row.get("model_path") or ""
        print(f"{row['dataset_id']} / {row['algorithm_id']}: {row['discovery_status']} {detail}")
    print("状态统计：" + str(dict(Counter(row["discovery_status"] for row in result["results"]))))
    print(f"本次实际 Discovery 调用：{result['actual_discovery_calls']}")
    print(f"模型目录：{result['model_directory']}")
    print(f"结果索引：{result['registry_path']}")
    blocked = {"failed", "timeout", "invalid", "stale", "unverified", "interrupted"}
    return 1 if any(row["discovery_status"] in blocked for row in result["results"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
