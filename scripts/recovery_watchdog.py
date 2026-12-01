#!/usr/bin/env python3
"""Hourly Slurm recovery. No notifications, job cancellation or running-job timeout."""

import argparse
from datetime import datetime, timezone
import fcntl
import getpass
import json
from pathlib import Path
import re
import socket
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from model_evaluation import METRICS
from model_evaluation.io import atomic_json
from model_generation.recovery import (load_info, generation_rows, model_valid, metric_rows,
                                       GENERATION_TERMINAL, METRIC_TERMINAL)

STATE = ROOT/"recovery/targets.json"


def now():
    return datetime.now(timezone.utc).isoformat()


def command(arguments, timeout=45):
    return subprocess.run(arguments, capture_output=True, text=True, check=True, timeout=timeout).stdout


def queue():
    rows = {}
    output = command(["squeue", "--noheader", "--user", getpass.getuser(), "--format=%i|%T|%k"])
    for line in output.splitlines():
        job_id, state, comment = line.split("|", 2)
        rows[job_id.strip()] = {"state": state.strip(), "comment": comment.strip()}
    return rows


def accounting(job_id):
    output = command(["sacct", "-j", str(job_id), "--noheader", "--parsable2", "--format=JobIDRaw,State,ExitCode"])
    for line in output.splitlines():
        key, state, exit_code = line.split("|", 2)
        if key == str(job_id):
            return state.split()[0].rstrip("+"), exit_code
    return None, None


def unfinished(target):
    base = Path(target["output"])
    info = load_info(base)
    if not info:
        raise ValueError("No checkpoint; preserve state and require inspection")
    if target["kind"] == "generation":
        expected = info["run"]["resolved_plan"]["experiment_manifest"]["experiments"]
        rows = generation_rows(base, info)
        remaining = 0
        for experiment in expected:
            row = rows.get(experiment["experiment_id"], {})
            status = row.get("discovery_status")
            if status not in GENERATION_TERMINAL or (status == "completed" and not model_valid(row, base)):
                remaining += 1
        return remaining, len(expected)
    rows = info["experiments"]
    metrics = metric_rows(base, info)
    total = len(rows)*len(METRICS)
    done = sum(metrics.get((row["experiment_id"], name), {}).get("status") in METRIC_TERMINAL
               for row in rows for name in METRICS)
    return total-done, total


def submission_arguments(target):
    args = ["bash", str(ROOT/"scripts/submit_krater.sh"), "--resume", "--node", target["node"],
            "--workers", str(target["workers"]), "--cpus", str(target.get("cpus", 14)),
            "--output", target["output"], "--recovery-tag", target["tag"]]
    if target["kind"] == "evaluation":
        args += ["--evaluate", target["models"]]
        if target.get("available_only"):
            args += ["--available-only"]
        if target.get("metric_timeout_seconds") is not None:
            args += ["--metric-timeout", str(target["metric_timeout_seconds"])]
    return args


def check_target(target, queued, state_path, state, *, dry_run=False):
    job_id = str(target["job_id"])
    if target.get("enabled", True) is False:
        return "disabled"
    if job_id in queued:
        target["status"] = queued[job_id]["state"]
        return "active"
    # A prior monitor could have died after sbatch succeeded but before saving its ID.
    tagged = [key for key, value in queued.items() if value["comment"] == target["tag"]]
    if tagged:
        if len(tagged) != 1:
            raise ValueError("Multiple matching jobs; do not submit another")
        target["job_id"] = tagged[0]
        target["status"] = queued[tagged[0]]["state"]
        return "recovered_submission_id"
    job_state, exit_code = accounting(job_id)
    target["last_slurm_state"] = job_state
    if job_state is None:
        target["status"] = "accounting_not_ready"
        return "unknown"
    if job_state == "CANCELLED":
        target.update(status="cancelled_by_user_or_admin", enabled=False)
        return "cancelled"
    if job_state not in {"NODE_FAIL", "BOOT_FAIL", "FAILED", "OUT_OF_MEMORY", "TIMEOUT", "PREEMPTED", "COMPLETED"}:
        target["status"] = job_state
        return "waiting"
    remaining, total = unfinished(target)
    target.update(remaining=remaining, total=total)
    if remaining == 0:
        target.update(status="finished", enabled=False)
        return "finished"
    # Repeated infrastructure failures without progress should not submit forever.
    done = total-remaining
    no_progress = target.get("restarts_without_progress", 0) if done <= target.get("completed_at_restart", -1) else 0
    if no_progress >= 3:
        target["status"] = "needs_attention_after_repeated_failures"
        return "needs_attention"
    # Re-check immediately before submission: native Slurm requeue may have won.
    refreshed = queue()
    if job_id in refreshed or any(value["comment"] == target["tag"] for value in refreshed.values()):
        target["status"] = "scheduler_requeued"
        return "active"
    if dry_run:
        target["status"] = "would_resume"
        return "would_resume"
    target["status"] = "submitting_recovery"
    atomic_json(state_path, state)
    output = command(submission_arguments(target), timeout=240)
    match = re.search(r"^Submitted job: (\d+)\s*$", output, re.MULTILINE)
    if match is None:
        raise ValueError("Submission ID missing; next check will look up the scheduler tag")
    target.setdefault("history", []).append({"job_id": job_id, "state": job_state, "checked_at": now(), "remaining": remaining})
    target.update(job_id=match.group(1), status="recovery_submitted", completed_at_restart=done,
                  restarts_without_progress=no_progress+1, last_submitted_at=now())
    return "submitted"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=STATE)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    args.state.parent.mkdir(parents=True, exist_ok=True)
    with (args.state.parent/"watchdog.lock").open("a+") as lockfile:
        try:
            fcntl.flock(lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"{now()} another check is active", flush=True)
            return 0
        state = json.loads(args.state.read_text())
        # If scheduler queries fail, never interpret failure as an empty queue.
        queued = queue()
        state.update(last_checked_at=now(), monitor_host=socket.getfqdn())
        errors = 0
        for target in state["targets"]:
            try:
                action = check_target(target, queued, args.state, state, dry_run=args.dry_run)
                target["last_checked_at"] = now()
                print(f"{now()} {target['id']} job={target['job_id']} action={action} status={target.get('status')}", flush=True)
            except Exception as error:
                errors += 1
                target["last_error"] = f"{type(error).__name__}: {error}"
                print(f"{now()} {target['id']} {target['last_error']}", flush=True)
        if not args.dry_run:
            atomic_json(args.state, state)
        return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
