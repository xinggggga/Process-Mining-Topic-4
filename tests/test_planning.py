from collections import Counter
from copy import deepcopy
from functools import wraps

import pytest
import yaml

from experiment_planning import adapters
from experiment_planning.configuration import dataset_registry
from experiment_planning.planner import ROOT, experiment_manifest, plan, verify_dataset_contents
from experiment_planning.storage import persist_snapshot, stable_id
from experiment_planning.validation import ConfigurationError


def write_yaml(path, value):
    path.write_text(yaml.safe_dump(value, sort_keys=False))


@pytest.fixture
def project(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    # Keep the original configuration as a fixed regression fixture; active
    # YAML can evolve without erasing coverage of the historical experiments.
    (config / "algorithms.yaml").write_text((ROOT / "tests/fixtures/historical_algorithms.yaml").read_text())
    # Tiny files suffice: Phase 1 hashes bytes and never parses event logs.
    (tmp_path / "one.xes").write_text('<log><trace name="one"/></log>')
    (tmp_path / "two.xes").write_text('<log><trace name="two"/></log>')
    datasets = {"schema_version": 1, "datasets": [
        {"dataset_id": "one", "file_path": "one.xes", "dataset_family": "family",
         "domain": "example", "split": "train", "enabled": True},
        {"dataset_id": "two", "file_path": "two.xes", "dataset_family": "family",
         "domain": "example", "split": "test", "enabled": True},
    ]}
    write_yaml(config / "datasets.yaml", datasets)
    return tmp_path


def edit_algorithms(project, edit):
    path = project / "config/algorithms.yaml"
    data = yaml.safe_load(path.read_text())
    edit(data["algorithms"])
    write_yaml(path, data)


def ids(result):
    return {row["experiment_id"] for row in result["experiment_manifest"]["experiments"]}


def test_initial_set_exactly_matches_historical_combinations(project):
    from scripts.bpi_pipeline import CONFIGS
    result = plan(project, persist=False)
    configurations = result["algorithm_configurations"]
    parameters = {"inductive": "noise_threshold", "heuristics": "dependency_threshold", "ilp": "alpha"}
    actual = {(row["algorithm_id"], row["hyperparameters"].get(parameters.get(row["algorithm_id"])))
              for row in configurations["configurations"]}
    assert actual == set(CONFIGS)
    assert Counter(row["algorithm_id"] for row in configurations["configurations"]) == {
        "inductive": 11, "heuristics": 11, "ilp": 4, "alpha": 1, "split": 1}
    assert len(ids(result)) == 56
    assert sum(row["duplicate_count"] for row in configurations["algorithms"]) == 3
    assert {row["status"] for row in result["experiment_manifest"]["experiments"]} == {"planned"}
    assert configurations["pm4py_version"] == "2.7.23.12"
    assert configurations["discovery_implementation_version"]
    assert {row["variant"] for row in configurations["configurations"] if row["algorithm_id"] == "inductive"} == {"IM", "IMf"}


def test_real_registry_contains_all_planned_logs():
    result = dataset_registry(ROOT / "config/datasets.yaml", ROOT)
    assert len(result["datasets"]) == 19
    assert Counter(row["split"] for row in result["datasets"]) == {"train": 13, "test": 6}
    entries = yaml.safe_load((ROOT / "config/datasets.yaml").read_text())["datasets"]
    available = sum(bool(row["file_path"] and (ROOT / row["file_path"]).is_file()) for row in entries)
    assert sum(row["available"] for row in result["datasets"]) == available
    assert sum(row["enabled"] for row in result["datasets"]) == 2


def test_active_heuristics_lhs_and_full_ilp_grid(project):
    historical = plan(project, persist=False)
    (project / "config/algorithms.yaml").write_text((ROOT / "config/algorithms.yaml").read_text())
    active = plan(project, persist=False)
    assert active == plan(project, persist=False)
    configurations = active["algorithm_configurations"]["configurations"]
    assert Counter(row["algorithm_id"] for row in configurations) == {
        "inductive": 11, "heuristics": 31, "ilp": 11, "alpha": 1, "split": 1}
    ilp = [row for row in configurations if row["algorithm_id"] == "ilp"]
    assert sorted(row["hyperparameters"]["alpha"] for row in ilp) == [i / 10 for i in range(11)]
    sampled = [row for row in configurations if row["algorithm_id"] == "heuristics" and "lhs" in row["sources"]]
    assert len(sampled) == 30
    for name in ("dependency_threshold", "and_threshold", "loop_two_threshold"):
        assert {int(row["hyperparameters"][name] * 30) for row in sampled} == set(range(30))
    assert len(ids(active)) == 110
    # Shared concrete settings still identify the same experiments.
    shared = {row["configuration_id"] for row in historical["algorithm_configurations"]["configurations"]} & {
        row["configuration_id"] for row in configurations}
    old_ids = {row["experiment_id"] for row in historical["experiment_manifest"]["experiments"]
               if row["configuration_id"] in shared}
    new_ids = {row["experiment_id"] for row in active["experiment_manifest"]["experiments"]
               if row["configuration_id"] in shared}
    assert old_ids == new_ids


def test_yaml_only_addition_and_disabling_preserve_history(project):
    initial = plan(project)
    history = {path: path.read_bytes() for path in (project / "planning_artifacts").rglob("*.json")}
    path = project / "config/datasets.yaml"
    document = yaml.safe_load(path.read_text())
    document["datasets"].append(document["datasets"][0] | {"dataset_id": "three"})
    write_yaml(path, document)
    expanded = plan(project)
    assert len(ids(expanded)) == 84
    assert ids(initial) < ids(expanded)
    document["datasets"][0]["enabled"] = False
    write_yaml(path, document)
    disabled = plan(project)
    assert all(row["dataset_id"] != "one" for row in disabled["experiment_manifest"]["experiments"])
    assert all(path.read_bytes() == contents for path, contents in history.items())


def test_explicit_configuration_addition_stable_ids(project):
    initial = plan(project)
    edit_algorithms(project, lambda entries: entries[0].update(configurations=[
        {"parameters": {"noise_threshold": 0.35, "disable_fallthroughs": True}, "enabled": True}]))
    expanded = plan(project)
    assert len(ids(expanded) - ids(initial)) == 2
    assert ids(initial) < ids(expanded)
    assert initial["algorithm_configurations"]["configuration_version"] != expanded["algorithm_configurations"]["configuration_version"]
    assert len(list((project / "planning_artifacts/algorithm_configurations").glob("*.json"))) == 2


def test_disabling_concrete_configuration_and_algorithm(project):
    original = plan(project)
    row = next(row for row in original["algorithm_configurations"]["configurations"]
               if row["algorithm_id"] == "ilp" and row["hyperparameters"]["alpha"] == 0.5)
    def edit(entries):
        entries[2]["configurations"] = [{"parameters": {"alpha": 0.5}, "enabled": False}]
        entries[3]["enabled"] = False
    edit_algorithms(project, edit)
    changed = plan(project)
    assert len(ids(changed)) == 52
    assert all(item["configuration_id"] != row["configuration_id"] and item["algorithm_id"] != "alpha"
               for item in changed["experiment_manifest"]["experiments"])
    assert len(list((project / "planning_artifacts/experiment_manifest").glob("*.json"))) == 2


def test_exclude_default_by_id(project):
    initial = plan(project, persist=False)
    row = next(row for row in initial["algorithm_configurations"]["configurations"] if row["algorithm_id"] == "alpha")
    edit_algorithms(project, lambda entries: entries[3].update(excluded_configuration_ids=[row["configuration_id"]]))
    assert len(ids(plan(project, persist=False))) == 54


def test_content_changes_only_reidentify_affected_dataset(project):
    old = plan(project)
    (project / "one.xes").write_text("changed XES content")
    new = plan(project)
    assert len(ids(old) & ids(new)) == 28
    assert old["experiment_manifest"]["manifest_version"] != new["experiment_manifest"]["manifest_version"]
    assert {row["dataset_id"] for row in new["dataset_registry"]["datasets"]} == {"one", "two"}
    with pytest.raises(ConfigurationError, match="content changed"):
        verify_dataset_contents(old["dataset_registry"], project)


def test_relocating_identical_file_preserves_experiment_ids(project):
    old = plan(project)
    (project / "one.xes").rename(project / "relocated.xes")
    path = project / "config/datasets.yaml"
    document = yaml.safe_load(path.read_text())
    document["datasets"][0]["file_path"] = "relocated.xes"
    write_yaml(path, document)
    relocated = plan(project)
    assert ids(old) == ids(relocated)
    assert old["experiment_manifest"]["manifest_version"] != relocated["experiment_manifest"]["manifest_version"]


def test_implementation_version_and_pm4py_are_part_of_experiment_identity(project):
    original = plan(project, persist=False)
    configurations = original["algorithm_configurations"]
    for key in ("pm4py_version", "discovery_implementation_version"):
        updated = deepcopy(configurations)
        updated[key] = "different"
        manifest = experiment_manifest(original["dataset_registry"], updated)
        assert not ids(original) & {row["experiment_id"] for row in manifest["experiments"]}


def test_repeated_plan_is_identical_and_does_not_overwrite(project):
    first = plan(project)
    paths = list((project / "planning_artifacts").rglob("*.json"))
    modified = {path: path.stat().st_mtime_ns for path in paths}
    assert first == plan(project)
    assert all(path.stat().st_mtime_ns == time for path, time in modified.items())
    assert len(paths) == 3


def test_historical_artifact_conflict_is_error(tmp_path):
    path = persist_snapshot(tmp_path, "history", "version", {"a": 1})
    path.write_text("corrupt or conflicting history")
    with pytest.raises(ConfigurationError, match="refusing to overwrite"):
        persist_snapshot(tmp_path, "history", "version", {"a": 1})
    assert path.read_text() == "corrupt or conflicting history"


def test_grid_budget_expansion_preserves_prefix(project):
    edit_algorithms(project, lambda entries: entries[0].update(sampling_budget=3))
    small = plan(project)
    edit_algorithms(project, lambda entries: entries[0].update(sampling_budget=7))
    large = plan(project)
    assert ids(small) < ids(large)


def test_lhs_multi_parameter_reproducibility_and_versioned_expansion(project):
    def edit(entries):
        entries[1].update(sampling_strategy="lhs", sampling_budget=8, search_space={
            "dependency_threshold": {"min": 0.0, "max": 1.0},
            "and_threshold": {"min": 0.2, "max": 0.9},
            "loop_two_threshold": {"values": [0.3, 0.7]},
        })
    edit_algorithms(project, edit)
    first = plan(project)
    assert first == plan(project)
    sampled = [row for row in first["algorithm_configurations"]["configurations"]
               if row["algorithm_id"] == "heuristics" and "lhs" in row["sources"]]
    assert len(sampled) == 8
    assert len({int(row["hyperparameters"]["dependency_threshold"] * 8) for row in sampled}) == 8
    assert all(0.2 <= row["hyperparameters"]["and_threshold"] <= 0.9 for row in sampled)
    edit_algorithms(project, lambda entries: entries[1].update(sampling_budget=12))
    expanded = plan(project)
    assert first["algorithm_configurations"]["configuration_version"] != expanded["algorithm_configurations"]["configuration_version"]
    assert len(list((project / "planning_artifacts/algorithm_configurations").glob("*.json"))) == 2


def test_lhs_seed_changes_samples(project):
    edit_algorithms(project, lambda entries: entries[2].update(sampling_strategy="lhs", sampling_budget=5,
                                                            search_space={"alpha": {"min": 0.0, "max": 1.0}}))
    original = plan(project, persist=False)
    edit_algorithms(project, lambda entries: entries[2].update(random_seed=123))
    assert ids(original) != ids(plan(project, persist=False))


def test_multi_parameter_grid_disabled_dimension_and_normalized_duplicates(project):
    def edit(entries):
        entries[1].update(sampling_budget=100, search_space={
            "dependency_threshold": {"values": [0, 0.0, 1]},
            "and_threshold": {"min": 0.0, "max": 1.0, "grid_points": 3},
            "loop_two_threshold": {"values": [0.1, 0.9], "enabled": False},
        })
    edit_algorithms(project, edit)
    result = plan(project, persist=False)["algorithm_configurations"]
    summary = next(row for row in result["algorithms"] if row["algorithm_id"] == "heuristics")
    assert summary["configuration_count"] == 7  # Six grid points plus the default.
    assert summary["duplicate_count"] == 3
    assert all(row["hyperparameters"]["loop_two_threshold"] == 0.5
               for row in result["configurations"] if row["algorithm_id"] == "heuristics")
    assert stable_id("test", {"a": 1, "b": 0.0}) == stable_id("test", {"b": 0, "a": 1.0})


@pytest.mark.parametrize("update, message", [
    ({"default_parameters": {"bogus": 0.2}}, "unsupported parameter"),
    ({"default_parameters": {"noise_threshold": 1.1}}, "expected a value in"),
    ({"default_parameters": {"noise_threshold": True}}, "finite number"),
    ({"default_parameters": {"noise_threshold": float("nan")}}, "finite number"),
    ({"default_parameters": {"disable_fallthroughs": 1}}, "true or false"),
    ({"variant": "unsupported"}, "unsupported variant"),
    ({"sampling_budget": -1}, "nonnegative integer"),
    ({"sampling_budget": True}, "nonnegative integer"),
    ({"random_seed": None}, "nonnegative integer"),
    ({"sampling_strategy": "random"}, "sampling_strategy"),
    ({"search_space": {"noise_threshold": {"min": 0.8, "max": 0.2}}}, "min must be less"),
    ({"search_space": {"noise_threshold": {"values": []}}}, "nonempty list"),
    ({"search_space": {"noise_threshold": {"min": 0, "max": 1}}}, "requires grid_points"),
    ({"search_space": {"noise_threshold": {"min": 0, "max": 1, "grid_points": 1}}}, "grid_points"),
    ({"typo": 3}, "unknown fields"),
    ({"configurations": [{"parameters": {"noise_threshold": 0.5}, "enabled": "false"}]}, "true or false"),
    ({"excluded_configuration_ids": ["cfg_typo"]}, "full configuration IDs"),
    ({"variant": "IM", "default_parameters": {"noise_threshold": 0.2}}, "must be 0"),
])
def test_invalid_algorithm_configurations(project, update, message):
    edit_algorithms(project, lambda entries: entries[0].update(update))
    with pytest.raises(ConfigurationError, match=message):
        plan(project, persist=False)


@pytest.mark.parametrize("update,message", [
    ({"enabled": "false"}, "true or false"),
    ({"file_path": None}, "no available XES"),
    ({"split": "validation"}, "train or test"),
    ({"file_path": "wrong.csv"}, "XES file"),
    ({"domain": ""}, "nonempty string"),
])
def test_invalid_datasets(project, update, message):
    path = project / "config/datasets.yaml"
    document = yaml.safe_load(path.read_text())
    document["datasets"][0].update(update)
    write_yaml(path, document)
    with pytest.raises(ConfigurationError, match=message):
        dataset_registry(path, project)


def test_duplicate_dataset_id_and_yaml_keys(project):
    path = project / "config/datasets.yaml"
    document = yaml.safe_load(path.read_text())
    document["datasets"].append(document["datasets"][0])
    write_yaml(path, document)
    with pytest.raises(ConfigurationError, match="Duplicate dataset_id"):
        dataset_registry(path, project)
    path.write_text("schema_version: 1\nschema_version: 1\ndatasets: []\n")
    with pytest.raises(ConfigurationError, match="Duplicate YAML key"):
        dataset_registry(path, project)


def test_unsupported_pm4py_upgrade_fails_closed(monkeypatch):
    monkeypatch.setattr(adapters, "version", lambda name: "different")
    with pytest.raises(ConfigurationError, match="review contracts"):
        adapters.check_installed_contracts()


def test_validate_only_writes_nothing(project):
    plan(project, persist=False)
    assert not (project / "planning_artifacts").exists()


def test_empty_active_plan(project):
    edit_algorithms(project, lambda entries: [entry.update(enabled=False) for entry in entries])
    result = plan(project)
    assert result["experiment_manifest"]["experiments"] == []
    assert result["algorithm_configurations"]["configurations"] == []


def test_no_discovery_function_is_called(project, monkeypatch):
    import pm4py
    for spec in adapters.SPECS.values():
        function = getattr(pm4py, spec["function"])

        @wraps(function)
        def forbidden(*args, **kwargs):
            raise AssertionError("Phase 1 must not invoke discovery")

        monkeypatch.setattr(pm4py, spec["function"], forbidden)
    assert len(ids(plan(project))) == 56


def test_concurrent_identical_snapshot_publication(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(lambda _: persist_snapshot(tmp_path, "history", "version", {"value": 42}), range(8)))
    assert len(set(paths)) == 1
    assert len(list(tmp_path.rglob("*.json"))) == 1


def test_cli_validation_and_error_exit(project, monkeypatch, capsys):
    from experiment_planning.__main__ import main
    monkeypatch.setattr("sys.argv", ["experiment_planning", "--root", str(project), "--validate-only"])
    assert main() == 0
    assert '"planned_experiments": 56' in capsys.readouterr().out
    assert not (project / "planning_artifacts").exists()
    edit_algorithms(project, lambda entries: entries[0].update(random_seed=-1))
    assert main() == 2
    assert "random_seed" in capsys.readouterr().err
