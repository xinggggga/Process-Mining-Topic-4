import csv
import json
from pathlib import Path

import pytest

from experiment_planning.planner import plan
from experiment_planning.storage import content_hash
from experiment_planning.validation import ConfigurationError
from model_generation.models import import_model
from model_generation.reporting import model_relative_path
from model_generation.store import Store
from scripts.simplify_results import simplify
from test_model_generation import project2


def test_readable_names_include_dataset_variant_and_exact_parameters():
    row = {"dataset_id": "sepsis_cases", "algorithm_id": "heuristics", "variant": "classic",
           "hyperparameters": {"dependency_threshold": 0.123456789012345, "and_threshold": 0.65}}
    name = model_relative_path(row)
    assert name.parent == Path("models/sepsis_cases")
    assert "heuristics__classic" in name.name
    assert "dependency-0.123456789012345" in name.name
    other = row | {"hyperparameters": row["hyperparameters"] | {"dependency_threshold": 0.123456789012346}}
    assert model_relative_path(other) != name


def test_migrate_preserves_model_bytes_runtime_and_failure(project2):
    base = project2/"old"
    store = Store(base)
    experiments = plan(project2, persist=False)["experiment_manifest"]["experiments"]
    model = import_model(store, project2/"template.pnml")
    old_path = Path(model["model_path"])
    rows = [store.record(experiments[0], "completed", **model, discovery_runtime=0.5),
            store.record(experiments[1], "timeout", error_message="time limit", total_runtime=120)]
    store.snapshot("registry", {"run": {"hardware": {"hostname": "test-node"}}, "experiments": rows})
    result = simplify(base)
    assert result["models"] == 1 and result["rows"] == 2
    assert {p.name for p in base.iterdir()} == {"models", "records"}
    assert not old_path.exists()
    data = json.loads((base/"records/run_info.json").read_text())
    completed = next(row for row in data["experiments"] if row["discovery_status"] == "completed")
    assert content_hash(base/completed["model_file"]) == model["model_hash"]
    assert completed["discovery_runtime"] == 0.5
    with (base/"records/results.csv").open() as stream:
        table = list(csv.DictReader(stream))
    assert {row["status"] for row in table} == {"completed", "timeout"}
    assert data["run"]["hardware"]["hostname"] == "test-node"
    # Safe to repeat after migration.
    assert simplify(base)["models"] == 1


def test_migration_refuses_active_run(project2):
    base = project2/"active"
    store = Store(base)
    experiment = plan(project2, persist=False)["experiment_manifest"]["experiments"][0]
    row = store.record(experiment, "running")
    store.snapshot("registry", {"run": {}, "experiments": [row]})
    with pytest.raises(ConfigurationError, match="unfinished"):
        simplify(base)
    assert (base/"attempts").exists()
    assert not (base/"records").exists()
