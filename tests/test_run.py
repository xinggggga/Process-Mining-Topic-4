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
