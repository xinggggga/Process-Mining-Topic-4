#!/usr/bin/env python3
"""Merge available models into a new evaluation checkpoint without mixing model versions."""

import argparse
import math
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from experiment_planning.planner import plan
from experiment_planning.validation import require
from model_evaluation import METRICS
from model_generation.recovery import load_info, generation_rows, metric_rows, model_valid, METRIC_TERMINAL
from model_generation.reporting import materialize_models, write_report
from model_generation.store import now


def prepare(root, model_dirs, evaluation_dirs, output, *, retry_timeouts=False, workers=4, metric_timeout_seconds=600):
    require(type(workers) is int and workers > 0, "workers must be a positive integer")
    require(isinstance(metric_timeout_seconds, (int, float)) and math.isfinite(metric_timeout_seconds)
            and metric_timeout_seconds > 0, "metric timeout must be positive and finite")
    output = Path(output).resolve()
    require(not output.exists(), "Use a new output directory; existing results are never overwritten")
    planned = plan(root, persist=False)
    selected = {row["experiment_id"] for row in planned["experiment_manifest"]["experiments"]}
    candidates = {}
    cache = {}
    source_infos = []
    def add(row, base, priority):
        key = (row["experiment_id"], row.get("model_hash"))
        if key[0] not in selected or not model_valid(row, base):
            return
        row = dict(row)
        if row.get("model_file"):
            row["model_path"] = str(Path(base).resolve()/row["model_file"])
        if key not in candidates or priority > candidates[key][1]:
            candidates[key] = (row, priority)
    for priority, directory in enumerate(model_dirs):
        directory = Path(directory).resolve()
        info = load_info(directory)
        require(bool(info), f"Missing model records: {directory}")
        source_infos.append(info)
        for row in generation_rows(directory, info).values():
            add(row, directory, priority)
    for directory in evaluation_dirs:
        directory = Path(directory).resolve()
        info = load_info(directory)
        require(bool(info), f"Missing evaluation records: {directory}")
        metrics = metric_rows(directory, info)
        for row in info["experiments"]:
            add(row, directory, -1)
            key = (row["experiment_id"], row.get("model_hash"))
            if key not in candidates:
                continue
            for metric in METRICS:
                value = metrics.get((row["experiment_id"], metric), {})
                if value.get("status") not in METRIC_TERMINAL or value.get("status") == "model_unavailable":
                    continue
                if value["status"] == "completed":
                    require(isinstance(value.get("value"), (int,float)) and math.isfinite(value["value"])
                        and 0 <= value["value"] <= 1, "Invalid cached metric value")
                    require(isinstance(value.get("runtime"), (int,float)) and math.isfinite(value["runtime"])
                        and value["runtime"] >= 0, "Invalid cached metric runtime")
                cache_key = (*key, metric)
                existing = cache.get(cache_key)
                if existing is None or (value["status"] == "completed" and existing["status"] != "completed"):
                    cache[cache_key] = value
    groups = {}
    for key, (row, priority) in candidates.items():
        completed = sum(cache.get((*key,m),{}).get("status") == "completed" for m in METRICS)
        terminal = sum((*key,m) in cache for m in METRICS)
        rank = (completed, terminal, priority)
        if key[0] not in groups or rank > groups[key[0]][0]:
            groups[key[0]] = (rank, row, key)
    rows = []
    retried_timeouts = 0
    for _, row, key in groups.values():
        row = dict(row)
        row["metrics"] = {metric: cache.get((*key,metric), {"status":"pending"}) for metric in METRICS}
        if retry_timeouts:
            for metric, value in row["metrics"].items():
                if value.get("status") == "timeout":
                    row["metrics"][metric] = {"status": "pending", "previous_attempt": dict(value)}
                    retried_timeouts += 1
        rows.append(row)
    require(bool(rows), "No valid generated models match the current config")
    rows = materialize_models(output, rows)
    metadata = dict(source_infos[-1]["run"])
    metadata.update(output_directory=str(output), resolved_plan=planned,
        preparation={"created_at":now(), "model_sources":[str(Path(p).resolve()) for p in model_dirs],
                     "evaluation_sources":[str(Path(p).resolve()) for p in evaluation_dirs],
                     "reuse_identity":"experiment_id + dataset_content_hash + exact PNML model_hash + metric",
                     "retry_timeouts":retry_timeouts, "retried_timeout_metrics":retried_timeouts})
    metadata["evaluation"] = {"evaluation_id":"prepared_"+uuid.uuid4().hex, "started_at":now(),
        "resolved_plan":planned, "settings":{"workers":workers,"time_limit_seconds":metric_timeout_seconds},
        "hardware":{},"software":{},"status":"prepared"}
    write_report(output, metadata, rows)
    complete = sum(v.get("status")=="completed" for row in rows for v in row["metrics"].values())
    terminal = sum(v.get("status") in METRIC_TERMINAL for row in rows for v in row["metrics"].values())
    return {"output":str(output),"models":len(rows),"total_metrics":len(rows)*len(METRICS),
            "reused_successful_metrics":complete,"reused_error_or_timeout_metrics":terminal-complete,
            "remaining_metrics":len(rows)*len(METRICS)-terminal, "retried_timeout_metrics":retried_timeouts}


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",type=Path,default=ROOT)
    parser.add_argument("--models",type=Path,nargs="+",required=True)
    parser.add_argument("--evaluations",type=Path,nargs="*",default=[])
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--retry-timeouts",action="store_true",help="Reset cached timeouts to pending in the new checkpoint; preserve previous attempts")
    parser.add_argument("--workers",type=int,default=4)
    parser.add_argument("--metric-timeout",type=float,default=600)
    args=parser.parse_args()
    print(prepare(args.root,args.models,args.evaluations,args.output, retry_timeouts=args.retry_timeouts,
                  workers=args.workers, metric_timeout_seconds=args.metric_timeout))
