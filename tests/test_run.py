"""Two-YAML entrypoint acceptance tests; no services or production BPI runs."""

from pathlib import Path
import sys

import pytest
import yaml

import run
from experiment_planning.planner import ROOT
from model_generation.runner import Engine, Policy
from test_model_generation import project2


def update(root, name, change):
    path = root / "config" / f"{name}.yaml"
    value = yaml.safe_load(path.read_text())
    change(value)
    path.write_text(yaml.safe_dump(value))


def only_alpha(root):
    update(root, "algorithms", lambda value: value["algorithms"][0].update(enabled=False))


def controlled_worker(monkeypatch):
    def factory(root, manifest, store, policy=None):
        return Engine(root, manifest, store, policy=policy,
                      worker_command=[sys.executable, str(ROOT / "tests/fixtures/phase2_worker.py")])
    monkeypatch.setattr(run, "Engine", factory)


def test_preview_only_reads_two_yaml_and_writes_nothing(project2):
    preview = run.run_from_config(project2, dry_run=True)
    assert preview["datasets"] == ["sepsis_cases"]
    assert preview["experiment_count"] == 3
    assert {row["algorithm_id"] for row in preview["algorithms"]} == {"alpha", "inductive"}
    assert preview["actual_discovery_calls"] == 0
    assert not (project2 / "model_artifacts").exists()
    assert not (project2 / "planning_artifacts").exists()


def test_enabled_dataset_and_algorithm_are_only_selection_controls(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    def select_other(value):
        row = value["datasets"][0]
        row["enabled"] = False
        value["datasets"].append(row | {"dataset_id": "billing_log", "enabled": True, "split": "test"})
    update(project2, "datasets", select_other)
    first = run.run_from_config(project2)
    assert first["datasets"] == ["billing_log"]
    assert first["experiment_count"] == 1
    assert first["actual_discovery_calls"] == 1
    assert {(row["dataset_id"], row["algorithm_id"]) for row in first["results"]} == {("billing_log", "alpha")}
    second = run.run_from_config(project2)
    assert second["actual_discovery_calls"] == 1
    assert second["results"][0]["discovery_status"] == "completed"
    assert second["results"][0]["attempt_id"] != first["results"][0]["attempt_id"]


def test_next_run_reads_changed_yaml_without_manual_manifest(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    first = run.run_from_config(project2)
    old_model = Path(first["results"][0]["model_path"])
    def switch(value):
        value["algorithms"][0]["enabled"] = True
        value["algorithms"][1]["enabled"] = False
    update(project2, "algorithms", switch)
    second = run.run_from_config(project2)
    assert second["experiment_count"] == 2
    assert second["actual_discovery_calls"] == 2
    assert {row["algorithm_id"] for row in second["results"]} == {"inductive"}
    assert old_model.is_file()


def test_empty_selection_is_valid_and_never_calls_discovery(project2):
    update(project2, "datasets", lambda value: value["datasets"][0].update(enabled=False))
    result = run.run_from_config(project2)
    assert result["experiment_count"] == 0
    assert result["results"] == [] and result["actual_discovery_calls"] == 0


def test_entrypoint_real_tiny_xes_regenerates_on_every_run(project2):
    only_alpha(project2)
    first = run.run_from_config(project2, policy=Policy(discovery_timeout_seconds=30))
    assert first["actual_discovery_calls"] == 1
    assert first["results"][0]["discovery_status"] == "completed"
    assert Path(first["results"][0]["model_path"]).is_file()
    assert first["results"][0]["log_load_runtime"] >= 0
    assert first["results"][0]["total_runtime"] >= first["results"][0]["discovery_runtime"]
    assert first["results"][0]["software"]["packages"]["pm4py"]
    assert first["results"][0]["hardware"]["hostname"]
    second = run.run_from_config(project2)
    assert second["actual_discovery_calls"] == 1
    assert second["results"][0]["discovery_status"] == "completed"
    assert second["results"][0]["attempt_id"] != first["results"][0]["attempt_id"]


def test_cli_preview_and_invalid_resource_options(project2, capsys):
    assert run.main(["--root", str(project2), "--dry-run"]) == 0
    assert "仅预览" in capsys.readouterr().out
    with pytest.raises(SystemExit) as error:
        run.main(["--root", str(project2), "--workers", "0", "--dry-run"])
    assert error.value.code == 2


def test_module_run_uses_same_yaml_entrypoint(project2, capsys):
    from model_generation.__main__ import main

    assert main(["run", "--root", str(project2), "--dry-run"]) == 0
    output = capsys.readouterr().out
    assert "sepsis_cases" in output
    assert "实验组合数：3" in output
    assert not (project2 / "model_artifacts").exists()
    assert not (project2 / "planning_artifacts").exists()


def test_history_and_legacy_models_never_filter_config(project2, monkeypatch):
    from test_model_generation import legacy
    from model_generation.store import Store
    from experiment_planning.planner import plan

    controlled_worker(monkeypatch)
    only_alpha(project2)
    legacy(project2)
    store = Store(project2 / "model_artifacts")
    experiment = plan(project2, persist=False)["experiment_manifest"]["experiments"][0]
    for status in ("failed", "timeout", "invalid", "stale", "unverified", "interrupted", "running"):
        store.record(experiment, status, attempt_id="old")
        result = run.run_from_config(project2)
        assert result["actual_discovery_calls"] == 1
        assert result["results"][0]["discovery_status"] == "completed"
    assert not (store.base / "audits").exists()
    assert not (store.base / "legacy_inventory").exists()
    assert not (store.base / "manifests").exists()


def test_old_broken_artifacts_do_not_block_generation(project2, monkeypatch):
    controlled_worker(monkeypatch)
    only_alpha(project2)
    root = project2 / "model_artifacts"
    for kind in ("legacy_inventory", "audits", "attempts/old", "registry"):
        directory = root / kind
        directory.mkdir(parents=True)
        (directory / "broken.json").write_text("not JSON")
    result = run.run_from_config(project2)
    assert result["results"][0]["discovery_status"] == "completed"
    assert result["actual_discovery_calls"] == 1


def test_results_record_runtime_hardware_and_exact_config(project2, monkeypatch):
    import csv
    import json
    controlled_worker(monkeypatch)
    only_alpha(project2)
    result = run.run_from_config(project2, policy=Policy(max_parallel_workers=1))
    row = result["results"][0]
    assert row["run_id"] == result["run_id"]
    assert row["discovery_runtime"] == 0.3
    assert row["worker_process_runtime"] >= row["discovery_runtime"]
    assert row["hardware"]["hostname"]
    assert row["hardware"]["logical_cpu_count"] > 0
    assert row["execution_config"]["max_parallel_workers"] == 1
    assert row["execution_config"]["max_ilp_workers"] == 1
    assert row["execution_config"]["worker_limits"] == {"ilp": 1, "other_algorithms": 1, "total": 2}
    assert row["execution_config"]["thread_limits"]["OMP_NUM_THREADS"] == "1"
    registry = json.loads(Path(result["registry_path"]).read_text())
    metadata = registry["run"]
    assert metadata["batch_runtime_seconds"] > 0
    assert metadata["config_files"]["algorithms"]["yaml"] == (project2 / "config/algorithms.yaml").read_text()
    assert metadata["resolved_plan"]["experiment_manifest"]["experiments"]
    assert json.loads(Path(result["run_metadata_path"]).read_text())["run"]["run_id"] == row["run_id"]
    with Path(result["csv_path"]).open() as stream:
        exported = list(csv.DictReader(stream))
    assert len(exported) == 1
    assert metadata["hardware"]["hostname"] == row["hardware"]["hostname"]
    assert json.loads(exported[0]["parameters"]) == row["hyperparameters"]
    assert exported[0]["algorithm"] == "alpha"
    base = Path(result["model_directory"]).parent
    assert (base/exported[0]["model_file"]).is_file()
    assert {p.name for p in base.iterdir()} == {"models", "records"}
    assert {p.name for p in (base/"records").iterdir()} == {"results.csv", "run_info.json"}


@pytest.mark.parametrize("status", ["failed", "timeout"])
def test_failed_result_still_has_hardware_config_and_process_runtime(project2, monkeypatch, status):
    from test_model_generation import controls, manifest
    controlled_worker(monkeypatch)
    only_alpha(project2)
    experiment = manifest(project2)["experiments"][0]
    controls(project2, {experiment["experiment_id"]: status})
    result = run.run_from_config(project2, policy=Policy(discovery_timeout_seconds=2))
    row = result["results"][0]
    assert row["discovery_status"] == status
    assert row["hardware"]["hostname"]
    assert row["execution_config"]["discovery_timeout_seconds"] == 2
    assert row["worker_process_runtime"] > 0
    assert row["discovery_runtime"] is None


def test_default_generation_has_no_deadline(project2, monkeypatch):
    import model_generation.runner as runner
    from model_generation.store import read_json
    controlled_worker(monkeypatch)
    only_alpha(project2)
    original = runner.subprocess.Popen
    captured = []
    def launch(command, **kwargs):
        if str(command[-1]).endswith(".json"):
            request = read_json(command[-1])
            assert "deadline" not in request
            captured.append(request)
        return original(command, **kwargs)
    monkeypatch.setattr(runner.subprocess, "Popen", launch)
    result = run.run_from_config(project2)
    assert len(captured) == 1
    assert result["results"][0]["discovery_status"] == "completed"
    assert result["results"][0]["execution_config"]["discovery_timeout_seconds"] is None


def test_cli_does_not_accept_discovery_time_limit(project2):
    with pytest.raises(SystemExit) as error:
        run.main(["--root", str(project2), "--timeout", "600"])
    assert error.value.code == 2
