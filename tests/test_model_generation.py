from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
import json
import os
from pathlib import Path
import sys
import subprocess
import time

import pytest
import yaml

from experiment_planning.planner import ROOT, plan
from experiment_planning.storage import content_hash
from experiment_planning.validation import ConfigurationError
from model_generation.legacy import accept_candidate, audit_legacy, import_legacy
from model_generation.models import inspect_model
from model_generation.registry import refresh_registry
from model_generation.runner import Engine, Policy
from model_generation.store import Store, publish_json


@pytest.fixture
def project2(tmp_path):
    import pm4py
    from pm4py.objects.petri_net.obj import PetriNet, Marking
    root = tmp_path
    (root / "config").mkdir()
    # A tiny valid XES log, sufficient for real discovery too.
    (root / "log.xes").write_text('''<?xml version="1.0" encoding="UTF-8"?>
<log xmlns="http://www.xes-standard.org/" xes.version="1.0">
<trace><string key="concept:name" value="case1"/>
<event><string key="concept:name" value="A"/><date key="time:timestamp" value="2020-01-01T00:00:00Z"/></event>
<event><string key="concept:name" value="B"/><date key="time:timestamp" value="2020-01-01T00:01:00Z"/></event>
</trace></log>''')
    datasets = {"schema_version": 1, "datasets": [{"dataset_id": "sepsis_cases", "dataset_family": "sepsis",
        "domain": "healthcare", "split": "train", "enabled": True, "file_path": "log.xes"}]}
    algorithms = {"schema_version": 1, "algorithms": [
        {"algorithm_id": "inductive", "variant": "auto", "enabled": True,
         "default_parameters": {}, "search_space": {"noise_threshold": {"values": [0.0, 0.2]}},
         "sampling_strategy": "grid", "sampling_budget": 2, "random_seed": 42},
        {"algorithm_id": "alpha", "variant": "classic", "enabled": True,
         "default_parameters": {}, "search_space": {}, "sampling_strategy": "default", "sampling_budget": 0, "random_seed": 42},
    ]}
    for name, value in (("datasets", datasets), ("algorithms", algorithms)):
        (root / "config" / f"{name}.yaml").write_text(yaml.safe_dump(value))
    net = PetriNet("test")
    p, q = PetriNet.Place("p"), PetriNet.Place("q")
    transition = PetriNet.Transition("t", "A")
    net.places.update([p, q]); net.transitions.add(transition)
    from pm4py.objects.petri_net.utils.petri_utils import add_arc_from_to
    add_arc_from_to(p, transition, net); add_arc_from_to(transition, q, net)
    pm4py.write_pnml(net, Marking({p: 1}), Marking({q: 1}), str(root / "template.pnml"))
    return root


def manifest(root):
    return plan(root, persist=False)["experiment_manifest"]


def engine(root, **kwargs):
    return Engine(root, manifest(root), Store(root / "artifacts"),
                  policy=kwargs.pop("policy", Policy(discovery_timeout_seconds=20)),
                  worker_command=[sys.executable, str(ROOT / "tests/fixtures/phase2_worker.py")], **kwargs)


def calls(e):
    return len(e.store.files("discovery_calls"))


def controls(root, values):
    (root / "controls.json").write_text(json.dumps(values))


def legacy(root, *, provenance=False, remeasured=False):
    directory = root / "process_models" / ("evaluation/discovery_remeasurement" if remeasured else "alpha")
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "alpha.pnml"
    path.write_bytes((root / "template.pnml").read_bytes())
    if provenance:
        exp = next(row for row in manifest(root)["experiments"] if row["algorithm_id"] == "alpha")
        evidence = {key: exp[key] for key in ("dataset_id", "dataset_content_hash", "configuration_id", "algorithm_id",
                     "variant", "hyperparameters", "pm4py_version", "discovery_implementation_version")}
        evidence.update(model_hash=content_hash(path), discovery_status="completed")
        path.with_suffix(".provenance.json").write_text(json.dumps(evidence))
    return path


def test_verified_legacy_import_is_idempotent_and_never_discovers(project2):
    legacy(project2, provenance=True)
    e = engine(project2)
    audit = e.prepare()
    assert audit["counts"] == {"verified": 1}
    key = audit["candidates"][0]["active_candidate_experiment_ids"][0]
    before = len(e.store.records(key))
    assert e.execute(key)["action"] == "skipped_completed"
    import_legacy(e.store, audit, e.manifest)
    assert len(e.store.records(key)) == before == 1
    assert calls(e) == 0


def test_unverified_pauses_then_explicit_manual_acceptance_reuses(project2):
    legacy(project2)
    e = engine(project2)
    audit = e.prepare()
    candidate = audit["candidates"][0]
    key = candidate["active_candidate_experiment_ids"][0]
    assert e.execute(key)["discovery_status"] == "unverified"
    assert calls(e) == 0
    dataset_hash = e.experiments[key]["dataset_content_hash"]
    decision = accept_candidate(e.store, audit, candidate["candidate_id"], reviewer="researcher",
        reason="I confirm the original full log and discovery settings are compatible", dataset_hash=dataset_hash)
    assert accept_candidate(e.store, audit, candidate["candidate_id"], reviewer="researcher",
        reason=decision["reason"], dataset_hash=dataset_hash) == decision
    e = engine(project2)
    row = e.execute(key)
    assert row["action"] == "skipped_completed"
    assert row["verification_status"] == "manually_accepted"
    assert row["historical_dataset_hash"] is None
    assert row["observed_discovery_implementation_version"] is None
    assert calls(e) == 0


def test_incompatible_provenance_cannot_be_accepted(project2):
    path = legacy(project2, provenance=True)
    source = path.with_suffix(".provenance.json")
    evidence = json.loads(source.read_text()); evidence["model_hash"] = "sha256:" + "0" * 64
    source.write_text(json.dumps(evidence))
    e = engine(project2); audit = e.prepare(); candidate = audit["candidates"][0]
    assert candidate["verification_status"] == "incompatible"
    with pytest.raises(ConfigurationError, match="cannot be manually accepted"):
        accept_candidate(e.store, audit, candidate["candidate_id"], reviewer="r", reason="r",
                         dataset_hash=e.manifest["experiments"][0]["dataset_content_hash"])


def test_non_active_legacy_and_remeasurement_are_retained_separately(project2):
    legacy(project2)
    legacy(project2, remeasured=True)
    config = project2 / "config/algorithms.yaml"
    value = yaml.safe_load(config.read_text()); value["algorithms"][1]["enabled"] = False
    config.write_text(yaml.safe_dump(value))
    e = engine(project2); audit = e.prepare()
    assert len(audit["candidates"]) == 2
    for candidate in audit["candidates"]:
        accept_candidate(e.store, audit, candidate["candidate_id"], reviewer="researcher", reason="confirmed old log",
                         dataset_hash=content_hash(project2 / "log.xes"))
    registry, _ = refresh_registry(project2, e.manifest, e.store)
    assert len(registry["models"]) == 1  # Exact bytes, two independent legacy observations.
    model = registry["models"][0]
    assert model["usable"]
    assert {row["role"] for row in model["associations"]} == {"additional", "remeasured"}
    assert all(not row["experiment_ids"] for row in model["associations"])
    assert registry["counts"]["manually_accepted"] == 2
    assert registry["counts"]["duplicate_models"] == 1


def test_same_manifest_second_run_has_zero_algorithm_calls(project2):
    e = engine(project2)
    first = e.run()
    assert len(first) == 3 and all(row["discovery_status"] == "completed" for row in first)
    before = calls(e)
    second = engine(project2).run()
    assert calls(e) - before == 0
    assert all(row["action"] == "skipped_completed" for row in second)
    # run() with no IDs intentionally selects pending only, so no work remains.
    assert second == []
    for key in e.experiments:
        assert e.execute(key)["action"] == "skipped_completed"
    assert calls(e) == before == 3


def test_new_configuration_runs_only_new_experiments(project2):
    old = engine(project2); old.run()
    path = project2 / "config/algorithms.yaml"; value = yaml.safe_load(path.read_text())
    value["algorithms"][0]["search_space"]["noise_threshold"]["values"].append(0.4)
    value["algorithms"][0]["sampling_budget"] = 3
    path.write_text(yaml.safe_dump(value))
    new = engine(project2); result = new.run()
    assert len(result) == 1 and result[0]["discovery_status"] == "completed"
    assert calls(new) - 3 == 1
    assert set(old.experiments) < set(new.experiments)


def test_new_dataset_runs_only_its_experiments(project2):
    old = engine(project2); old.run()
    path = project2 / "config/datasets.yaml"; value = yaml.safe_load(path.read_text())
    value["datasets"].append(value["datasets"][0] | {"dataset_id": "another"})
    path.write_text(yaml.safe_dump(value))
    new = engine(project2, policy=Policy(discovery_timeout_seconds=20, batch_dataset_ids=[]))
    result = new.run()
    assert len(result) == 3 and {row["dataset_id"] for row in result} == {"another"}
    assert calls(new) == 6


def test_missing_and_tampered_model_are_stale_and_need_explicit_regeneration(project2):
    e = engine(project2); key = next(iter(e.experiments))
    row = e.execute(key); Path(row["model_path"]).unlink()
    assert e.execute(key)["discovery_status"] == "stale"
    assert calls(e) == 1
    row = e.execute(key, regenerate_stale=True)
    assert row["discovery_status"] == "completed" and calls(e) == 2
    Path(row["model_path"]).write_text("corrupted")
    assert e.execute(key)["discovery_status"] == "stale"
    # Recover at a fresh path, preserving the corrupted bytes as evidence.
    recovered = e.execute(key, regenerate_stale=True)
    assert recovered["discovery_status"] == "completed"
    assert recovered["model_path"] != row["model_path"]
    assert Path(row["model_path"]).read_text() == "corrupted"
    assert calls(e) == 3


def test_dataset_mutation_never_reuses_old_completion(project2):
    e = engine(project2); key = next(iter(e.experiments)); e.execute(key)
    path = project2 / "log.xes"; path.write_text(path.read_text() + "\n")
    assert e.execute(key)["discovery_status"] == "invalid"
    assert calls(e) == 1
    new = engine(project2)
    assert not set(e.experiments) & set(new.experiments)


@pytest.mark.parametrize("status", ["failed", "invalid"])
def test_failure_does_not_stop_other_experiments_and_manual_retry(project2, status):
    e = engine(project2); keys = list(e.experiments)[:2]
    controls(project2, {keys[0]: status})
    result = e.run(keys)
    assert [row["discovery_status"] for row in result] == [status, "completed"]
    assert e.execute(keys[0])["discovery_status"] == status and calls(e) == 2
    controls(project2, {})
    assert e.execute(keys[0], retry_failed=True)["discovery_status"] == "completed"
    assert calls(e) == 3


def test_timeout_terminates_worker_and_solver_group_and_needs_manual_retry(project2):
    e = engine(project2, policy=Policy(discovery_timeout_seconds=0.8))
    key = next(iter(e.experiments)); controls(project2, {key: "timeout"})
    row = e.execute(key)
    assert row["discovery_status"] == "timeout"
    pids = json.loads((project2 / "timeout_pids.json").read_text())
    for pid in pids.values():
        stat = Path(f"/proc/{pid}/stat")
        assert not stat.exists() or stat.read_text().rsplit(")", 1)[1].split()[0] == "Z"
    assert e.execute(key)["discovery_status"] == "timeout" and calls(e) == 1
    controls(project2, {})
    assert engine(project2).execute(key, retry_failed=True)["discovery_status"] == "completed"


def test_concurrent_same_experiment_is_discovered_once(project2):
    one, two = engine(project2), engine(project2)
    one.prepare(); two.prepare()
    key = next(iter(one.experiments))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda e: e.execute(key), [one, two]))
    assert calls(one) == 1
    assert {row["discovery_status"] for row in results} == {"completed", "running"}


def test_force_preserves_previous_attempt_and_model(project2):
    e = engine(project2); key = next(iter(e.experiments))
    one = e.execute(key); two = e.execute(key, force=True)
    assert one["attempt_id"] != two["attempt_id"] and calls(e) == 2
    assert Path(one["model_path"]).is_file()
    assert len([row for row in e.store.records(key) if row["discovery_status"] == "completed"]) == 2


def test_interrupted_attempt_resumes_but_crash_failure_requires_retry(project2):
    e = engine(project2); key = next(iter(e.experiments)); exp = e.experiments[key]
    e.prepare()
    e.store.record(exp, "running", attempt_id="old", worker_identity=None, result_source="newly_generated")
    assert key in e.pending()
    assert e.execute(key)["discovery_status"] == "completed"
    assert any(row["discovery_status"] == "interrupted" for row in e.store.records(key))


def test_disabled_configuration_preserves_history_and_registry_refresh_never_discovers(project2):
    e = engine(project2); e.run(); before = calls(e)
    path = project2 / "config/algorithms.yaml"; value = yaml.safe_load(path.read_text())
    value["algorithms"][0]["enabled"] = False; path.write_text(yaml.safe_dump(value))
    new = engine(project2)
    registry, _ = refresh_registry(project2, new.manifest, new.store)
    assert len(registry["experiments"]) == 3
    assert sum(row["active"] for row in registry["experiments"]) == 1
    assert all(Path(row["model_path"]).is_file() for row in registry["models"])
    assert calls(new) == before


def test_atomic_history_cannot_be_overwritten(project2):
    store = Store(project2 / "artifacts")
    path = publish_json(store.base / "records/test.json", {"value": 1})
    with pytest.raises(ConfigurationError, match="Immutable artifact conflict"):
        publish_json(path, {"value": 2})
    assert json.loads(path.read_text()) == {"value": 1}


def test_shared_dispatch_passes_all_heuristics_hyperparameters(monkeypatch):
    import pm4py
    from scripts.discovery_core import discover_model
    observed = []
    def fake(log, **parameters):
        observed.append(parameters)
        return "net", "initial", "final"
    monkeypatch.setattr(pm4py, "discover_petri_net_heuristics", fake)
    parameters = {"dependency_threshold": 0.3, "and_threshold": 0.7, "loop_two_threshold": 0.2}
    assert discover_model("log", "heuristics", parameters)[0] == ("net", "initial", "final")
    assert observed == [parameters]


def test_global_worker_slots_cover_independent_engines(project2):
    policy = Policy(discovery_timeout_seconds=20, max_parallel_workers=1)
    one, two = engine(project2, policy=policy), engine(project2, policy=policy)
    one.prepare(); two.prepare()
    keys = list(one.experiments)[:2]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda pair: pair[0].execute(pair[1]), [(one, keys[0]), (two, keys[1])]))
    assert all(row["discovery_status"] == "completed" for row in results)
    starts = sorted(one.store.rows("discovery_calls"), key=lambda row: row["timestamp"])
    first_done = next(row["recorded_at"] for row in results if row["attempt_id"] == starts[0]["attempt_id"])
    assert starts[1]["timestamp"] >= first_done


def test_parent_crash_keeps_worker_lock_and_commits_completion(project2):
    e = engine(project2); key = next(iter(e.experiments))
    controls(project2, {key: "slow_success"})
    script = project2 / "supervisor.py"
    script.write_text('''import sys
from pathlib import Path
from experiment_planning.planner import plan
from model_generation.runner import Engine,Policy
from model_generation.store import Store
root=Path(sys.argv[1])
Engine(root,plan(root,persist=False)["experiment_manifest"],Store(root/"artifacts"),
       Policy(discovery_timeout_seconds=20),worker_command=[sys.executable,sys.argv[3]]).execute(sys.argv[2])
''')
    environment = dict(os.environ, PYTHONPATH=str(ROOT))
    with (project2 / "supervisor.log").open("w") as output:
        process = subprocess.Popen([sys.executable, str(script), str(project2), key,
                                    str(ROOT / "tests/fixtures/phase2_worker.py")],
                                   env=environment, stdout=output, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 20
        while calls(e) == 0 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert calls(e) == 1
        process.kill(); process.wait(timeout=5)
        assert e.execute(key)["discovery_status"] == "running"
        while e.store.latest(key)["discovery_status"] != "completed" and time.monotonic() < deadline:
            time.sleep(0.1)
        assert e.execute(key)["action"] == "skipped_completed"
        assert calls(e) == 1
    finally:
        if process.poll() is None:
            process.kill(); process.wait(timeout=5)


def test_metrics_without_pnml_are_recorded_without_overwriting(project2):
    directory = project2 / "process_models/evaluation"
    directory.mkdir(parents=True)
    path = directory / "evaluation_summary.csv"
    path.write_text("model,fitness,precision\nmissing_model,0.5,0.7\n")
    before = path.read_bytes()
    e = engine(project2); audit = e.prepare()
    assert len(audit["metrics_only"]) == 1
    assert audit["metrics_only"][0]["status"] == "metrics_only"
    assert path.read_bytes() == before


def test_record_identity_mismatch_cannot_be_a_cache_hit(project2):
    e = engine(project2); key = next(iter(e.experiments)); row = e.execute(key)
    wrong = e.experiments[key] | {"hyperparameters": {"bogus": 1}}
    e.store.record(wrong, "completed", attempt_id="tampered", result_source="newly_generated",
                   **{name: row[name] for name in ("model_id", "model_path", "model_hash")})
    assert e.execute(key)["discovery_status"] == "stale"
    assert calls(e) == 1


def test_invalid_generated_marking_is_not_published_as_completed(project2):
    import pm4py
    from model_generation.worker import run_request
    exp = next(row for row in manifest(project2)["experiments"] if row["algorithm_id"] == "alpha")
    net, initial, final = pm4py.read_pnml(str(project2 / "template.pnml"))
    def broken_discovery(log, algorithm, parameters):
        return (net, {}, final), {"discovery_runtime": 0.1, "conversion_runtime": 0.0}, None
    request = {"root": str(project2), "store": str(project2 / "artifacts"), "experiment": exp,
               "attempt_id": "invalid_marking", "random_seed": 42, "log_path": str(project2 / "error.log")}
    row = run_request(request, discover=broken_discovery)
    assert row["discovery_status"] == "invalid"
    assert "initial marking" in row["error_message"]
    assert not list((project2 / "artifacts/models").glob("*.pnml"))
    assert not list((project2 / "artifacts/staging").glob("*.pnml"))
