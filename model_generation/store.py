"""Local immutable records and advisory locks; no database is required."""

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import tempfile
import uuid

from experiment_planning.storage import canonical, stable_id
from experiment_planning.validation import require


def now():
    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    return json.loads(Path(path).read_text())


def publish(path, data):
    """Atomically create an immutable file, or verify identical existing bytes."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".partial-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            require(path.read_bytes() == data, f"Immutable artifact conflict: {path}")
    finally:
        os.unlink(temporary)
    return path


def publish_json(path, value):
    return publish(path, (canonical(value) + "\n").encode())


@contextmanager
def lock(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield None
        else:
            try:
                yield stream.fileno()
            finally:
                fcntl.flock(stream, fcntl.LOCK_UN)


class Store:
    def __init__(self, directory, context=None):
        self.base = Path(directory).resolve()
        self.context = context or {}

    def files(self, kind):
        return sorted((self.base / kind).rglob("*.json"))

    def rows(self, kind):
        return [read_json(path) for path in self.files(kind)]

    def snapshot(self, kind, payload):
        key = stable_id(kind, payload)
        return publish_json(self.base / kind / f"{key}.json", payload)

    def records(self, experiment_id):
        return self.rows(f"attempts/{experiment_id}")

    def latest(self, experiment_id):
        return max(self.records(experiment_id), key=lambda row: (row["recorded_at"], row["record_id"]), default=None)

    def record(self, experiment, status, *, record_id=None, timestamp=None, **extra):
        row = self.context | experiment | {
            "record_id": record_id or uuid.uuid4().hex, "recorded_at": timestamp or now(),
            "execution_timestamp": extra.get("execution_timestamp", now()),
            "dataset_hash": experiment["dataset_content_hash"], "algorithm": experiment["algorithm_id"],
            "algorithm_variant": experiment["variant"], "discovery_status": status,
            "model_id": None, "model_path": None, "model_hash": None,
            "discovery_runtime": None, "error_message": None,
        } | extra
        publish_json(self.base / "attempts" / experiment["experiment_id"] / f"{row['record_id']}.json", row)
        return row
