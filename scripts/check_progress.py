#!/usr/bin/env python3
"""Read-only progress summary for recovery targets and additional tracked jobs."""

from collections import Counter
from datetime import datetime
import getpass
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from model_evaluation import METRICS
from model_generation.recovery import METRIC_TERMINAL


def read(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def generation_counts(base, data):
    rows = {row["experiment_id"]: row for row in data["experiments"]}
    current = data["run"]["run_id"]
    latest = {}
    for path in (base/"records").glob(".work-*/attempts/*/*.json"):
        row = read(path)
        if not row or row.get("run_id") != current:
            continue
        key = row["experiment_id"]
        if key not in latest or (row.get("recorded_at", ""), row.get("record_id", "")) > (
                latest[key].get("recorded_at", ""), latest[key].get("record_id", "")):
            latest[key] = row
    rows.update({key: row for key, row in latest.items() if key in rows})
    return Counter(row.get("discovery_status", "planned") for row in rows.values()), len(rows)


def evaluation_counts(base, data):
    rows = data["experiments"]
    ids = {row["experiment_id"] for row in rows}
    metrics = {(row["experiment_id"], name): value for row in rows for name, value in row.get("metrics", {}).items()}
    current = data["run"]["evaluation"]["evaluation_id"]
    for path in (base/"records").glob(".work-evaluation-*/metrics/*/*.json"):
        value = read(path)
        if not value or value.get("evaluation_id") != current or value.get("experiment_id") not in ids:
            continue
        key = (value["experiment_id"], value["metric"])
        if metrics.get(key, {}).get("status") not in METRIC_TERMINAL:
            metrics[key] = value
    counts = Counter(metrics.get((row["experiment_id"], name), {}).get("status", "pending") for row in rows for name in METRICS)
    full = sum(all(metrics.get((row["experiment_id"], name), {}).get("status") == "completed" for name in METRICS) for row in rows)
    return counts, len(rows)*len(METRICS), full


def progress_targets(state):
    targets = list((state or {}).get("targets", []))
    # Display this job without enabling automatic recovery or changing watchdog state.
    extra = {
        "kind": "evaluation",
        "job_id": "235985",
        "node": "krater01",
        "output": str(ROOT/"model_artifacts/evaluation-existing-40min-20261129"),
        "metric_timeout_seconds": 2400,
        "progress_only": True,
    }
    if not any(Path(target["output"]).resolve() == Path(extra["output"]).resolve()
               for target in targets):
        targets.append(extra)
    return targets


def main():
    print(datetime.now().astimezone().isoformat(timespec="seconds"), flush=True)
    result = subprocess.run(["squeue", "-u", getpass.getuser(), "-o", "%.12i %.20j %.12T %.12M %N"], capture_output=True, text=True)
    print(result.stdout if result.returncode == 0 else "Slurm 查询失败："+result.stderr, flush=True)
    state = read(ROOT/"recovery/targets.json")
    for target in progress_targets(state):
        if not target.get("enabled", True) and target.get("status") == "stopped_by_user":
            print(f"{target['node']} / job {target['job_id']}：已手动停止，自动恢复关闭。", flush=True)
            continue
        base = Path(target["output"])
        data = read(base/"records/run_info.json")
        print(f"{target['node']} / {target['kind']} / job {target['job_id']}", flush=True)
        timeout = target.get("metric_timeout_seconds")
        if timeout:
            print(f"  单项限时：{timeout/60:g} 分钟")
        if not data:
            print("  结果尚未生成或暂不可读。")
            continue
        if target["kind"] == "generation":
            counts, total = generation_counts(base, data)
            errors = sum(counts[key] for key in ("failed", "invalid", "timeout", "interrupted"))
            waiting = counts["planned"]
        else:
            counts, total, full = evaluation_counts(base, data)
            errors = sum(counts[key] for key in ("error", "model_unavailable", "interrupted", "timeout"))
            waiting = counts["pending"]
            print(f"  四项全部成功的模型：{full}/{len(data['experiments'])}")
        percent = 100*counts["completed"]/total if total else 100
        print(f"  成功 {counts['completed']}/{total} ({percent:.1f}%) | 运行记录 {counts['running']} | 等待 {waiting} | 错误/中断 {errors}")
        if target.get("progress_only"):
            print("  仅查看进度，未登记自动恢复。")
        else:
            print(f"  监控最后检查：{target.get('last_checked_at', '未知')}（UTC）")
        print(f"  结果：{base/'records/results.csv'}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
