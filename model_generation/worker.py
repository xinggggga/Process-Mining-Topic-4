"""One killable subprocess per attempt. This module performs no evaluation."""

from importlib.metadata import version
from pathlib import Path
import random
import os
import signal
import sys
import time
import traceback

from experiment_planning.validation import ConfigurationError
from .models import import_model
from .metadata import hardware_snapshot, software_snapshot
from .runner import validate_experiment
from .store import Store, now, publish_json, read_json


def run_request(request, discover=None):
    store = Store(request["store"], context=request.get("execution_context"))
    experiment = request["experiment"]
    attempt = request["attempt_id"]
    started = time.monotonic()
    base = {"attempt_id": attempt, "result_source": "newly_generated", "log_path": request["log_path"],
            "verification_status": "verified", "execution_timestamp": now(), "random_seed": request["random_seed"]}
    base.update(hardware=hardware_snapshot(), software=software_snapshot())
    # A second deadline guard survives an abrupt death of the supervising parent.
    # Enabled only in the dedicated worker process, not when tested in-process.
    if "deadline" in request and os.getpid() == os.getpgrp():
        def expire(signum, frame):
            latest = store.latest(experiment["experiment_id"])
            if not latest or latest["discovery_status"] != "completed" or latest.get("attempt_id") != attempt:
                store.record(experiment, "timeout", **(base | {"verification_status": "unverified"}),
                             total_runtime=time.monotonic() - started, error_message="Worker deadline expired; terminating its entire process group")
            os.killpg(os.getpgrp(), signal.SIGKILL)
        signal.signal(signal.SIGALRM, expire)
        signal.setitimer(signal.ITIMER_REAL, max(0.01, request["deadline"] - time.time()))
    try:
        import numpy as np
        import pm4py
        from scripts.discovery_core import discover_model
        validate_experiment(experiment, request["root"])
        random.seed(request["random_seed"])
        np.random.seed(request["random_seed"])
        load_started = time.perf_counter()
        log = pm4py.read_xes(str(Path(request["root"]) / experiment["file_path"]), show_progress_bar=False)
        base["log_load_runtime"] = time.perf_counter() - load_started
        # Durable invocation evidence is written only immediately before calling discovery.
        publish_json(store.base / "discovery_calls" / f"{attempt}.json", {
            "attempt_id": attempt, "experiment_id": experiment["experiment_id"],
            "algorithm": experiment["algorithm_id"], "timestamp": now()})
        result, timings, _ = (discover or discover_model)(log, experiment["algorithm_id"], experiment["hyperparameters"])
        net, initial, final = result
        staging = store.base / "staging" / f"{attempt}.pnml"
        staging.parent.mkdir(parents=True, exist_ok=True)
        try:
            pm4py.write_pnml(net, initial, final, str(staging))
            try:
                model = import_model(store, staging, experiment)
            except Exception as error:
                raise ConfigurationError(f"Generated PNML failed validation: {error}") from error
        finally:
            staging.unlink(missing_ok=True)
        # Detect a dataset edit during discovery, before committing completion.
        validate_experiment(experiment, request["root"])
        from pm4py.util.lp import solver
        return store.record(experiment, "completed", **base, **timings, **model,
            total_runtime=time.monotonic() - started, environment={"numpy": version("numpy"),
                "python": sys.version, "lp_solver": solver.DEFAULT_LP_SOLVER_VARIANT})
    except BaseException as error:
        traceback.print_exc()
        status = "invalid" if isinstance(error, ConfigurationError) else "failed"
        return store.record(experiment, status, **(base | {"verification_status": "unverified"}),
            total_runtime=time.monotonic() - started, error_message=f"{type(error).__name__}: {error}")


if __name__ == "__main__":
    run_request(read_json(sys.argv[1]))
