"""Controlled discovery substitute for process isolation/incremental tests only."""

import os
from pathlib import Path
import subprocess
import sys
import time

from model_generation.models import import_model
from model_generation.store import Store, now, publish_json, read_json


request = read_json(sys.argv[1])
store = Store(request["store"], context=request.get("execution_context"))
experiment = request["experiment"]
key = experiment["experiment_id"]
controls = Path(request["root"]) / "controls.json"
mode = read_json(controls).get(key, "success") if controls.exists() else "success"
attempt = request["attempt_id"]
publish_json(store.base / "discovery_calls" / f"{attempt}.json", {
    "experiment_id": key, "attempt_id": attempt, "timestamp": now(), "test_adapter": True})
base = {"attempt_id": attempt, "result_source": "newly_generated", "log_path": request["log_path"]}
if mode == "timeout":
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    publish_json(Path(request["root"]) / "timeout_pids.json", {"pid": os.getpid(), "child_pid": child.pid})
    time.sleep(60)
elif mode in ("failed", "invalid"):
    store.record(experiment, mode, **base, error_message="Controlled test failure")
elif mode == "crash":
    os._exit(9)
else:
    time.sleep(2 if mode == "slow_success" else 0.3)
    model = import_model(store, Path(request["root"]) / "template.pnml", experiment)
    store.record(experiment, "completed", **base, **model, verification_status="verified", discovery_runtime=0.3)
