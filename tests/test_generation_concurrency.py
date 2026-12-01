"""Verify independent algorithm queues rather than merely counting executor settings."""
from collections import Counter
import threading
import time

import pytest

from experiment_planning.validation import ConfigurationError
from model_generation.runner import Engine, Policy
from model_generation.store import Store


def test_ilp_one_and_other_eight_run_without_queue_starvation(tmp_path, monkeypatch):
    experiments = [{"experiment_id": f"ilp-{i}", "algorithm_id": "ilp"} for i in range(5)]
    experiments += [{"experiment_id": f"other-{i}", "algorithm_id": "inductive"} for i in range(16)]
    engine = Engine(tmp_path, {"experiments": experiments}, Store(tmp_path/"store"))
    active = Counter()
    peak = Counter()
    lock = threading.Lock()
    all_started = threading.Event()
    def execute(key, cancellation):
        group = "ilp" if key.startswith("ilp-") else "other"
        with lock:
            active[group] += 1
            peak[group] = max(peak[group], active[group])
            assert active["ilp"] <= 1
            assert active["other"] <= 8
            if active["ilp"] == 1 and active["other"] == 8:
                all_started.set()
        assert all_started.wait(5), "One algorithm queue blocked the other queue"
        time.sleep(0.01)
        with lock:
            active[group] -= 1
        return {"experiment_id": key, "discovery_status": "completed"}
    monkeypatch.setattr(engine, "_execute_selected", execute)
    result = engine.run_selected()
    assert len(result) == len(experiments)
    assert peak == {"ilp": 1, "other": 8}
    assert [row["experiment_id"] for row in result] == [row["experiment_id"] for row in experiments]
    assert len(engine._slot_paths(experiments[0])) == 1
    assert len(engine._slot_paths(experiments[-1])) == 8


def test_ilp_limit_cannot_accidentally_be_raised():
    with pytest.raises(ConfigurationError, match="fixed at one"):
        Policy(max_ilp_workers=2)
