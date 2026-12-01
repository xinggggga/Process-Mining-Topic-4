"""Atomic progress and summary files, readable during long evaluations."""

import json
import os
from pathlib import Path
import tempfile


def atomic_write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".partial-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def atomic_json(path, value):
    atomic_write(path, (json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2)+"\n").encode())


def save_summary(output, metadata, experiments, metrics):
    from . import METRICS
    from model_generation.reporting import write_report
    rows = []
    for experiment in experiments:
        row = dict(experiment)
        row["evaluation_id"] = metadata["evaluation_id"]
        row["metrics"] = {name: metrics.get((experiment["experiment_id"], name), {"status": "pending"})
                          for name in METRICS}
        rows.append(row)
    run = dict(metadata.get("discovery_run", {}))
    run.pop("evaluation", None)
    run["evaluation"] = {key: value for key, value in metadata.items() if key != "discovery_run"}
    return write_report(output, run, rows)
