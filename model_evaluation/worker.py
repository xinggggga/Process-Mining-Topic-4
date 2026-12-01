"""One independent metric per process; its parent may enforce a process deadline."""

import os
from pathlib import Path
import sys
import time
import traceback

from experiment_planning.storage import content_hash
from experiment_planning.validation import require
from model_generation.metadata import hardware_snapshot, software_snapshot
from model_generation.store import now, read_json
from .io import atomic_json
from .metrics import compute_metric


def evaluate_request(request, compute=compute_metric):
    started = time.perf_counter()
    row = {"evaluation_id": request["evaluation_id"], "experiment_id": request["experiment"]["experiment_id"],
        "metric": request["metric"], "status": "running", "value": None, "runtime": None,
        "started_at": now(), "hardware": hardware_snapshot(), "software": software_snapshot(),
        "settings": request["settings"], "pid": os.getpid()}
    output = Path(request["result_path"])
    atomic_json(output, row)
    metric_started = None
    try:
        import pm4py
        from pm4py.util import constants
        from pm4py.util.lp import solver
        constants.DEFAULT_IS_THREADING_MANAGEMENT_ENABLED = False
        row["lp_solver"] = solver.DEFAULT_LP_SOLVER_VARIANT
        experiment = request["experiment"]
        log_path = Path(request["root"]) / experiment["file_path"]
        model_path = Path(experiment["model_path"])
        require(content_hash(log_path) == experiment["dataset_content_hash"], "Log content differs from discovery input")
        require(content_hash(model_path) == experiment["model_hash"], "Model content differs from discovery output")
        load_started = time.perf_counter()
        frame = pm4py.read_xes(str(log_path), show_progress_bar=False)
        log = pm4py.convert_to_event_log(frame)
        row["log_load_runtime"] = time.perf_counter() - load_started
        row["trace_count"] = len(log)
        row["event_count"] = sum(len(trace) for trace in log)
        require(len(log) > 0, "Cannot evaluate an empty event log")
        load_started = time.perf_counter()
        net, initial, final = pm4py.read_pnml(str(model_path))
        row["model_load_runtime"] = time.perf_counter() - load_started
        metric_started = time.perf_counter()
        row.update(stage="computing", metric_started_monotonic=metric_started)
        atomic_json(output, row)
        value, details = compute(request["metric"], log, net, initial, final)
        row.update(value=value, details=details, runtime=time.perf_counter()-metric_started)
        # Never associate a label with content modified while evaluation ran.
        require(content_hash(log_path) == experiment["dataset_content_hash"], "Log changed during evaluation")
        require(content_hash(model_path) == experiment["model_hash"], "Model changed during evaluation")
        row["status"] = "completed"
    except Exception as error:
        if metric_started is not None and row["runtime"] is None:
            row["runtime"] = time.perf_counter() - metric_started
        row.update(status="error", value=None, error=f"{type(error).__name__}: {error}")
        traceback.print_exc()
    row.pop("metric_started_monotonic", None)
    row.update(finished_at=now(), total_runtime=time.perf_counter()-started)
    atomic_json(output, row)
    return row


if __name__ == "__main__":
    evaluate_request(read_json(sys.argv[1]))
