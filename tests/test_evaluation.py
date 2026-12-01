import json
import math
from pathlib import Path

import pytest
import yaml

import evaluate
from experiment_planning.planner import plan
from model_evaluation import METRICS
from model_evaluation.metrics import compute_metric, UnlimitedTokenReplay
from model_evaluation.worker import evaluate_request
from model_generation.models import inspect_model
from model_generation.reporting import materialize_models, write_report
from model_generation.store import Store
from test_model_generation import project2


@pytest.fixture
def evaluation_source(project2):
    path = project2/"config/algorithms.yaml"
    value = yaml.safe_load(path.read_text())
    value["algorithms"][0]["enabled"] = False
    path.write_text(yaml.safe_dump(value))
    experiment = plan(project2, persist=False)["experiment_manifest"]["experiments"][0]
    store = Store(project2/"generated")
    model = inspect_model(project2/"template.pnml")
    row = store.record(experiment, "completed", attempt_id="discovery", **model)
    row = materialize_models(store.base, [row])[0]
    write_report(store.base, {"run_id": "fixture", "hardware": {}}, [row])
    import shutil
    shutil.rmtree(store.base/"attempts")
    return project2, store, row


def test_real_four_metrics_and_exports(evaluation_source):
    root, store, source = evaluation_source
    result = evaluate.run_evaluation(root, models=store.base, workers=2)
    assert result["completed_metrics"] == result["metric_count"] == 4
    output = Path(result["output"])
    assert (output/"records/results.csv").is_file()
    assert {p.name for p in output.iterdir()} == {"models", "records"}
    assert {p.name for p in (output/"records").iterdir()} == {"results.csv", "run_info.json"}
    table = json.loads((output/"records/run_info.json").read_text())
    assert table["run"]["evaluation"]["settings"]["time_limit_seconds"] is None
    row = table["experiments"][0]
    assert row["model_hash"] == source["model_hash"]
    for metric in METRICS:
        assert row["metrics"][metric]["status"] == "completed"
        assert 0 <= row["metrics"][metric]["value"] <= 1
        assert row["metrics"][metric]["runtime"] >= 0
        detail = row["metrics"][metric]
        assert detail["hardware"]["hostname"]
        assert detail["total_runtime"] >= detail["runtime"]
    assert row["metrics"]["alignment_fitness"]["value"] < 1
    # Preserve PM4Py's token-counter aggregation, which may ignore an unknown
    # activity in log_fitness even when trace_is_fit is false.
    assert row["metrics"]["token_fitness"]["value"] == 1
    detail = row["metrics"]["token_fitness"]
    assert detail["details"]["percentage_of_fitting_traces"] == 0


def test_preview_writes_nothing(evaluation_source):
    root, store, _ = evaluation_source
    output = root/"preview"
    result = evaluate.run_evaluation(root, models=store.base, output=output, dry_run=True)
    assert result["available_models"] == 1 and result["metric_count"] == 4
    assert not output.exists()


def test_missing_models_are_explicit_not_silently_filtered(evaluation_source):
    root, _, _ = evaluation_source
    source = root/"empty"
    source.mkdir()
    result = evaluate.run_evaluation(root, models=source)
    assert result["completed_metrics"] == 0
    assert result["metric_count"] == 4
    table = json.loads((Path(result["output"])/"records/run_info.json").read_text())
    assert all(table["experiments"][0]["metrics"][metric]["status"] == "model_unavailable" for metric in METRICS)


def test_alignment_refuses_partial_fitness(evaluation_source, monkeypatch):
    import pm4py
    from pm4py.algo.conformance.alignments.petri_net import algorithm
    root, _, row = evaluation_source
    log = pm4py.convert_to_event_log(pm4py.read_xes(str(root/"log.xes"), show_progress_bar=False))
    net, initial, final = pm4py.read_pnml(row["model_path"])
    def partial(*args, parameters, **kwargs):
        assert math.isinf(parameters["max_align_time"])
        assert math.isinf(parameters["max_align_time_trace"])
        return [None]
    monkeypatch.setattr(algorithm, "apply_log", partial)
    with pytest.raises(ValueError, match="Incomplete alignments"):
        compute_metric("alignment_fitness", log, net, initial, final)


def test_token_precision_injects_unlimited_replay(monkeypatch):
    from pm4py.algo.conformance.tokenreplay.variants import token_replay
    def replay(*args, parameters):
        assert math.isinf(parameters[token_replay.Parameters.THREAD_MAX_EX_TIME])
        return []
    monkeypatch.setattr(token_replay, "apply", replay)
    assert UnlimitedTokenReplay.apply([], None, None, None, parameters={}) == []


def test_metric_failure_is_saved_with_elapsed_runtime(evaluation_source):
    root, _, row = evaluation_source
    output = root/"failed.json"
    request = {"root": str(root), "experiment": row, "evaluation_id": "test",
               "metric": "alignment_precision", "result_path": str(output), "settings": {"time_limit_seconds": None}}
    def error(*args):
        raise ValueError("test metric error")
    result = evaluate_request(request, compute=error)
    assert result["status"] == "error" and result["value"] is None
    assert result["runtime"] >= 0
    assert "test metric error" in json.loads(output.read_text())["error"]


def test_changed_model_never_produces_a_label(evaluation_source):
    root, _, row = evaluation_source
    Path(row["model_path"]).write_text("corrupted")
    request = {"root": str(root), "experiment": row, "evaluation_id": "test", "metric": "token_fitness",
               "result_path": str(root/"mismatch.json"), "settings": {}}
    result = evaluate_request(request)
    assert result["status"] == "error" and result["value"] is None
    assert result["runtime"] is None
    assert "differs" in result["error"]


def test_empty_config_writes_empty_summary(evaluation_source):
    import csv
    root, store, _ = evaluation_source
    path = root/"config/datasets.yaml"
    value = yaml.safe_load(path.read_text())
    for dataset in value["datasets"]:
        dataset["enabled"] = False
    path.write_text(yaml.safe_dump(value))
    result = evaluate.run_evaluation(root, models=store.base)
    assert result["metric_count"] == result["completed_metrics"] == 0
    output = Path(result["output"])
    with (output/"records/results.csv").open() as stream:
        assert list(csv.DictReader(stream)) == []
    assert json.loads((output/"records/run_info.json").read_text())["experiments"] == []


def test_subset_evaluation_keeps_unselected_model_associations(evaluation_source):
    root, store, _ = evaluation_source
    path = root/"config/algorithms.yaml"
    value = yaml.safe_load(path.read_text())
    value["algorithms"][1]["enabled"] = False
    path.write_text(yaml.safe_dump(value))
    empty = evaluate.run_evaluation(root, models=store.base)
    assert empty["metric_count"] == 0
    value["algorithms"][1]["enabled"] = True
    path.write_text(yaml.safe_dump(value))
    preview = evaluate.run_evaluation(root, models=store.base, dry_run=True)
    assert preview["available_models"] == 1


def test_available_only_excludes_missing_models_explicitly(evaluation_source):
    root, store, row = evaluation_source
    path = root/"config/algorithms.yaml"
    value = yaml.safe_load(path.read_text())
    value["algorithms"][0]["enabled"] = True
    path.write_text(yaml.safe_dump(value))
    full = evaluate.run_evaluation(root, models=store.base, dry_run=True)
    selected = evaluate.run_evaluation(root, models=store.base, dry_run=True, available_only=True)
    assert full["experiment_count"] == 3
    assert selected["experiment_count"] == selected["available_models"] == 1
    assert selected["metric_count"] == 4


def test_metric_timeout_kills_process_tree_and_is_not_retried(evaluation_source,monkeypatch):
    import sys
    from experiment_planning.planner import ROOT
    root,store,_=evaluation_source
    original=evaluate.subprocess.Popen
    calls=[]
    def slow(command,**kwargs):
        if 'model_evaluation.worker' in command:
            calls.append(command)
            command=[sys.executable,str(ROOT/'tests/fixtures/slow_evaluation_worker.py'),command[-1]]
        return original(command,**kwargs)
    monkeypatch.setattr(evaluate.subprocess,'Popen',slow)
    result=evaluate.run_evaluation(root,models=store.base,workers=2,metric_timeout_seconds=0.5)
    data=json.loads((Path(result['output'])/'records/run_info.json').read_text())
    assert len(calls)==4
    for name in METRICS:
        metric=data['experiments'][0]['metrics'][name]
        assert metric['status']=='timeout' and metric['value'] is None
        assert metric['runtime'] is not None and metric['runtime']>=0
        pids=json.loads((root/f'timeout-{name}.json').read_text())
        for pid in pids.values():
            path=Path(f'/proc/{pid}/stat')
            assert not path.exists() or path.read_text().split()[2]=='Z'
    calls.clear()
    evaluate.run_evaluation(root,models=store.base,resume=True,workers=2,metric_timeout_seconds=0.5)
    assert calls==[]
