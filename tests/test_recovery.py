"""Recovery preserves finished work and does not restart cancelled/running jobs."""
import json
from pathlib import Path
import subprocess

import pytest
import yaml

import run
import evaluate
from model_generation.reporting import write_report
from model_generation.recovery import generation_rows, metric_rows
from model_generation.store import Store
from scripts import recovery_watchdog as watchdog
from test_model_generation import project2
from test_run import controlled_worker, only_alpha


def test_generation_resume_uses_frozen_selection_and_preserves_completed(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    first = run.run_from_config(project2)
    base = Path(first["model_directory"]).parent
    old = first["results"][0]
    path = project2/"config/algorithms.yaml"
    config = yaml.safe_load(path.read_text())
    for algorithm in config["algorithms"]:
        algorithm["enabled"] = False
    path.write_text(yaml.safe_dump(config))
    resumed = run.run_from_config(project2, output=base, resume=True)
    assert resumed["experiment_count"] == 1
    assert resumed["actual_discovery_calls"] == 0
    assert resumed["results"][0]["attempt_id"] == old["attempt_id"]
    assert resumed["results"][0]["discovery_runtime"] == old["discovery_runtime"]
    assert json.loads((base/"records/run_info.json").read_text())["run"]["resume_history"]


def test_generation_salvages_unmerged_worker_result(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    first = run.run_from_config(project2)
    base = Path(first["model_directory"]).parent
    data = json.loads((base/"records/run_info.json").read_text())
    row = first["results"][0]
    store = Store(base/"records/.work-crashed")
    # A worker completed and persisted its terminal record, then its parent died.
    store.record({k:v for k,v in row.items() if k not in ("discovery_status", "status", "record_id", "recorded_at")},
                 "completed", model_path=row["model_path"], model_hash=row["model_hash"])
    pending = dict(row, discovery_status="planned")
    write_report(base, data["run"], [pending])
    resumed = run.run_from_config(project2, output=base, resume=True)
    assert resumed["actual_discovery_calls"] == 0
    assert resumed["results"][0]["discovery_status"] == "completed"
    assert store.files("attempts")  # Old evidence is preserved.


def test_generation_resume_recreates_missing_completed_model(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    first = run.run_from_config(project2)
    base = Path(first["model_directory"]).parent
    Path(first["results"][0]["model_path"]).unlink()
    result = run.run_from_config(project2, output=base, resume=True)
    assert result["actual_discovery_calls"] == 1
    assert result["results"][0]["discovery_status"] == "completed"


def test_evaluation_resume_only_repeats_interrupted_metric(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    generated = run.run_from_config(project2)
    base = Path(generated["model_directory"]).parent
    first = evaluate.run_evaluation(project2, models=base, workers=2)
    assert first["completed_metrics"] == 4
    path = base/"records/run_info.json"
    data = json.loads(path.read_text())
    old_runtime = data["experiments"][0]["metrics"]["token_precision"]["runtime"]
    data["experiments"][0]["metrics"]["token_fitness"].update(status="running", value=None, runtime=None)
    path.write_text(json.dumps(data))
    original = evaluate.subprocess.Popen
    calls = []
    def launch(command, **kwargs):
        if "model_evaluation.worker" in command:
            calls.append(json.loads(Path(command[-1]).read_text())["metric"])
        return original(command, **kwargs)
    monkeypatch.setattr(evaluate.subprocess, "Popen", launch)
    resumed = evaluate.run_evaluation(project2, models=base, workers=2, resume=True)
    assert calls == ["token_fitness"]
    assert resumed["completed_metrics"] == 4
    result = json.loads(path.read_text())
    assert result["experiments"][0]["metrics"]["token_precision"]["runtime"] == old_runtime


def test_slurm_restart_enables_resume_for_old_spooled_scripts(monkeypatch, tmp_path):
    monkeypatch.setenv("SLURM_RESTART_COUNT", "1")
    captured = []
    def generate(*args, **kwargs):
        captured.append(kwargs["resume"])
        return {"dry_run": True}
    monkeypatch.setattr(run, "run_from_config", generate)
    assert run.main(["--dry-run", "--output", str(tmp_path)]) == 0
    assert captured == [True]
    captured.clear()
    monkeypatch.setattr(evaluate, "run_evaluation", generate)
    assert evaluate.main(["--dry-run", "--models", str(tmp_path)]) == 0
    assert captured == [True]


def target(tmp_path):
    return {"id": "test", "job_id": "11", "kind": "generation", "node": "krater35", "workers": 8,
            "output": str(tmp_path/"output"), "tag": "pm-recovery:test", "enabled": True}


def test_watchdog_leaves_running_jobs_alone(tmp_path, monkeypatch):
    t = target(tmp_path)
    monkeypatch.setattr(watchdog, "accounting", lambda *_: pytest.fail("Running job must not be restarted"))
    assert watchdog.check_target(t, {"11": {"state": "RUNNING", "comment": ""}}, tmp_path/"state.json", {}) == "active"


def test_watchdog_respects_manual_cancellation(tmp_path, monkeypatch):
    t = target(tmp_path)
    monkeypatch.setattr(watchdog, "accounting", lambda *_: ("CANCELLED", "0:15"))
    assert watchdog.check_target(t, {}, tmp_path/"state.json", {}) == "cancelled"
    assert not t["enabled"]


def test_watchdog_submits_resume_after_node_failure(tmp_path, monkeypatch):
    t = target(tmp_path)
    state = {"targets": [t]}
    calls = []
    monkeypatch.setattr(watchdog, "accounting", lambda *_: ("NODE_FAIL", "0:0"))
    monkeypatch.setattr(watchdog, "unfinished", lambda *_: (3, 10))
    monkeypatch.setattr(watchdog, "queue", lambda: {})
    def submit(args, **kwargs):
        calls.append(args)
        return "Submitted job: 22\n"
    monkeypatch.setattr(watchdog, "command", submit)
    assert watchdog.check_target(t, {}, tmp_path/"state.json", state) == "submitted"
    assert t["job_id"] == "22"
    assert "--resume" in calls[0]
    assert calls[0][calls[0].index("--output")+1] == t["output"]


def test_watchdog_recovers_submission_id_without_duplicate(tmp_path, monkeypatch):
    t = target(tmp_path)
    monkeypatch.setattr(watchdog, "accounting", lambda *_: pytest.fail("Must reuse tagged active job"))
    assert watchdog.check_target(t, {"22": {"state": "PENDING", "comment": t["tag"]}}, tmp_path/"state.json", {}) == "recovered_submission_id"
    assert t["job_id"] == "22"


def test_watchdog_does_not_retry_terminal_metric_errors(tmp_path, monkeypatch):
    t = target(tmp_path)
    monkeypatch.setattr(watchdog, "accounting", lambda *_: ("FAILED", "1:0"))
    monkeypatch.setattr(watchdog, "unfinished", lambda *_: (0, 10))
    assert watchdog.check_target(t, {}, tmp_path/"state.json", {}) == "finished"
    assert not t["enabled"]


def test_watchdog_failed_queue_query_never_submits(tmp_path, monkeypatch):
    state = tmp_path/"state.json"
    state.write_text(json.dumps({"targets": [target(tmp_path)]}))
    def unavailable():
        raise subprocess.CalledProcessError(1, ["squeue"])
    monkeypatch.setattr(watchdog, "queue", unavailable)
    monkeypatch.setattr(watchdog, "check_target", lambda *a, **k: pytest.fail("No submissions when scheduler unavailable"))
    with pytest.raises(subprocess.CalledProcessError):
        watchdog.main(["--state", str(state)])


def test_cron_install_is_idempotent_and_preserves_other_entries(tmp_path):
    from scripts.install_recovery_cron import render
    existing = "# personal task\n15 3 * * * /usr/bin/true\n"
    result = render(existing, root=tmp_path)
    assert existing.strip() in result
    assert "0 * * * *" in result
    assert render(result, root=tmp_path) == result
    assert result.count("recovery_watchdog.py") == 1
