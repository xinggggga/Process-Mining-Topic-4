"""Incremental discovery with persistent attempts, locks and killable workers."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid

from experiment_planning import IMPLEMENTATION_VERSION
from experiment_planning.adapters import check_installed_contracts, effective_parameters, effective_variant
from experiment_planning.storage import canonical, content_hash, stable_id
from experiment_planning.validation import require
from .legacy import audit_legacy, decision_for, import_legacy
from .models import valid_record
from .metadata import THREAD_LIMITS
from .store import Store, lock, now, publish_json


@dataclass(frozen=True)
class Policy:
    discovery_timeout_seconds: float | None = None
    max_parallel_workers: int = 8
    max_ilp_workers: int = 1
    automatic_retries: int = 0
    random_seed: int = 42

    def __post_init__(self):
        require(self.discovery_timeout_seconds is None or (
                type(self.discovery_timeout_seconds) in (int, float) and
                0 < self.discovery_timeout_seconds < float("inf")), "Timeout must be None or positive and finite")
        require(type(self.max_parallel_workers) is int and self.max_parallel_workers > 0,
                "max_parallel_workers must be a positive integer")
        require(type(self.max_ilp_workers) is int and self.max_ilp_workers == 1,
                "ILP concurrency is fixed at one worker")
        require(type(self.automatic_retries) is int and self.automatic_retries == 0,
                "Automatic retries are disabled; use explicit manual retry")
        require(type(self.random_seed) is int and self.random_seed >= 0, "random_seed must be nonnegative")


def validate_experiment(experiment, root):
    require(experiment["pm4py_version"] == check_installed_contracts(), "PM4Py version differs from manifest")
    require(experiment["discovery_implementation_version"] == IMPLEMENTATION_VERSION,
            "Discovery implementation differs from manifest")
    parameters = effective_parameters(experiment["algorithm_id"], experiment["variant"], experiment["hyperparameters"])
    require(canonical(parameters) == canonical(experiment["hyperparameters"]), "Manifest must contain full parameters")
    identity = {"algorithm_id": experiment["algorithm_id"],
                "variant": effective_variant(experiment["algorithm_id"], experiment["variant"], parameters),
                "hyperparameters": parameters}
    require(stable_id("cfg", identity) == experiment["configuration_id"], "Configuration ID does not match parameters")
    exp_identity = {key: experiment[key] for key in ("dataset_id", "dataset_content_hash", "configuration_id",
                                                   "pm4py_version", "discovery_implementation_version")}
    require(stable_id("exp", exp_identity) == experiment["experiment_id"], "Experiment ID does not match identity")
    path = Path(root) / experiment["file_path"]
    require(path.is_file() and content_hash(path) == experiment["dataset_content_hash"],
            "Dataset content differs from manifest; regenerate the plan")


def process_identity(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return {"pid": pid, "host": socket.gethostname(), "start_ticks": stat[19],
                "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
    except OSError:
        return None


def is_alive(identity):
    return bool(identity) and process_identity(identity["pid"]) == identity


def stop_group(process):
    for sig, timeout in ((signal.SIGTERM, 1), (signal.SIGKILL, 5)):
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=timeout)
            # The group can still contain solver children after the leader exits.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            return
        except subprocess.TimeoutExpired:
            continue
    raise RuntimeError("Could not reap discovery worker")


class Engine:
    def __init__(self, root, manifest, store, policy=None, worker_command=None):
        self.root = Path(root).resolve()
        self.manifest = manifest
        self.store = store if isinstance(store, Store) else Store(store)
        self.policy = policy or Policy()
        self.experiments = {row["experiment_id"]: row for row in manifest["experiments"]}
        self.worker_command = worker_command or [sys.executable, "-m", "model_generation.worker"]
        self.audit = None

    def run_selected(self, on_result=None):
        """Run all selected experiments without consulting prior state or legacy files."""
        cancellation = threading.Event()
        def execute(key):
            row = self._execute_selected(key, cancellation)
            if on_result is not None:
                on_result(row)
            return row
        # Separate queues: long ILP jobs must not occupy the other algorithms' workers.
        with ThreadPoolExecutor(max_workers=self.policy.max_ilp_workers) as ilp_pool, \
                ThreadPoolExecutor(max_workers=self.policy.max_parallel_workers) as other_pool:
            try:
                futures = []
                for key, experiment in self.experiments.items():
                    pool = ilp_pool if experiment["algorithm_id"] == "ilp" else other_pool
                    futures.append(pool.submit(execute, key))
                return [future.result() for future in futures]
            except BaseException:
                cancellation.set()
                raise

    def _slot_paths(self, experiment):
        ilp = experiment["algorithm_id"] == "ilp"
        count = self.policy.max_ilp_workers if ilp else self.policy.max_parallel_workers
        prefix = "ilp" if ilp else "other"
        return [self.store.base / "slots" / f"{prefix}-{slot}.lock" for slot in range(count)]

    def _execute_selected(self, experiment_id, cancellation):
        experiment = self.experiments[experiment_id]
        attempt = uuid.uuid4().hex
        # Wait for concurrent invocations instead of skipping selected work.
        while not cancellation.is_set():
            with lock(self.store.base / "locks" / f"{experiment_id}.lock") as experiment_fd:
                if experiment_fd is not None:
                    try:
                        validate_experiment(experiment, self.root)
                    except Exception as error:
                        return self.store.record(experiment, "invalid", attempt_id=attempt,
                            result_source="newly_generated", error_message=f"{type(error).__name__}: {error}")
                    while not cancellation.is_set():
                        for slot_path in self._slot_paths(experiment):
                            with lock(slot_path) as slot_fd:
                                if slot_fd is not None:
                                    return self._launch(experiment, attempt, experiment_fd, slot_fd, cancellation)
                        cancellation.wait(0.1)
            cancellation.wait(0.1)
        return experiment | {"discovery_status": "interrupted", "action": "cancelled_before_start"}

    def prepare(self):
        if self.audit is None:
            self.store.snapshot("manifests", self.manifest)
            self.audit, _ = audit_legacy(self.root, self.manifest, self.store)
            import_legacy(self.store, self.audit, self.manifest)
        return self.audit

    def state(self, experiment_id, *, check_model=True):
        row = self.store.latest(experiment_id)
        if row:
            if row["discovery_status"] == "completed" and check_model:
                expected = self.experiments[experiment_id]
                identity_keys = ("experiment_id", "dataset_id", "dataset_content_hash", "configuration_id",
                                 "algorithm_id", "variant", "hyperparameters", "pm4py_version", "discovery_implementation_version")
                if any(canonical(row.get(key)) != canonical(expected[key]) for key in identity_keys):
                    return row | {"discovery_status": "stale", "error_message": "Execution record identity differs from the selected experiment"}
                valid, error = valid_record(row)
                if not valid:
                    return row | {"discovery_status": "stale", "error_message": error}
            return row
        candidates = [candidate for candidate in self.prepare()["candidates"]
                      if experiment_id in candidate["candidate_experiment_ids"] and
                      candidate["verification_status"] != "incompatible"]
        unresolved = [candidate for candidate in candidates if not decision_for(self.store, candidate["candidate_id"])]
        if unresolved:
            return self.experiments[experiment_id] | {"discovery_status": "unverified",
                "error_message": "Legacy candidate requires explicit provenance verification or manual acceptance",
                "candidate_ids": [row["candidate_id"] for row in unresolved]}
        return self.experiments[experiment_id] | {"discovery_status": "planned"}

    def pending(self):
        self.prepare()
        result = []
        for key in self.experiments:
            state = self.state(key)
            status = state["discovery_status"]
            if status == "running":
                identity = state.get("worker_identity")
                if not identity or (identity["host"] == socket.gethostname() and not is_alive(identity)):
                    with lock(self.store.base / "locks" / f"{key}.lock") as fd:
                        if fd is not None:
                            result.append(key)
            elif status in ("planned", "interrupted"):
                result.append(key)
        return result

    def execute(self, experiment_id, *, retry_failed=False, regenerate_stale=False, force=False, cancel_event=None):
        require(experiment_id in self.experiments, "Experiment is not in the selected active manifest")
        self.prepare()
        experiment = self.experiments[experiment_id]
        with lock(self.store.base / "locks" / f"{experiment_id}.lock") as experiment_fd:
            if experiment_fd is None:
                # Completion is committed before the worker exits; it can be
                # safely reused during that short lock-release interval too.
                existing = self.state(experiment_id)
                if existing["discovery_status"] == "completed" and not force:
                    validate_experiment(experiment, self.root)
                    return existing | {"action": "skipped_completed"}
                return experiment | {"discovery_status": "running", "action": "already_running"}
            previous = self.state(experiment_id)
            status = previous["discovery_status"]
            if status == "completed" and not force:
                # Validate inputs as well as the actual PNML before a cache hit.
                try:
                    validate_experiment(experiment, self.root)
                except Exception as error:
                    return self.store.record(experiment, "invalid", attempt_id=uuid.uuid4().hex,
                        result_source=previous.get("result_source"), error_message=f"{type(error).__name__}: {error}")
                return previous | {"action": "skipped_completed"}
            if status == "running":
                identity = previous.get("worker_identity")
                if identity and (identity["host"] != socket.gethostname() or is_alive(identity)):
                    return previous | {"action": "already_running"}
                previous = self.store.record(experiment, "interrupted", attempt_id=previous.get("attempt_id"),
                    result_source="newly_generated", error_message="Previous worker exited without a terminal record")
                status = "interrupted"
            if status == "stale" and self.store.latest(experiment_id)["discovery_status"] != "stale":
                previous = self.store.record(experiment, "stale", attempt_id=previous.get("attempt_id"),
                    error_message=previous["error_message"], result_source=previous.get("result_source"))
            allowed = status in ("planned", "interrupted") or force or (
                retry_failed and status in ("failed", "timeout", "invalid")) or (regenerate_stale and status == "stale")
            if not allowed:
                return previous | {"action": "paused"}
            attempt = uuid.uuid4().hex
            try:
                validate_experiment(experiment, self.root)
            except Exception as error:
                return self.store.record(experiment, "invalid", attempt_id=attempt, result_source="newly_generated",
                                         error_message=f"{type(error).__name__}: {error}")
            if cancel_event is not None and cancel_event.is_set():
                return experiment | {"discovery_status": "interrupted", "action": "cancelled_before_start"}
            # Independent invocations share the same local slot locks.
            while True:
                for slot_path in self._slot_paths(experiment):
                    with lock(slot_path) as slot_fd:
                        if slot_fd is not None:
                            return self._launch(experiment, attempt, experiment_fd, slot_fd, cancel_event)
                if cancel_event is not None and cancel_event.wait(0.1):
                    return experiment | {"discovery_status": "interrupted", "action": "cancelled_before_start"}
                time.sleep(0.05)

    def _launch(self, experiment, attempt, experiment_fd, slot_fd, cancel_event):
        log_path = self.store.base / "logs" / experiment["experiment_id"] / f"{attempt}.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        request = {"experiment": experiment, "root": str(self.root), "store": str(self.store.base),
                   "attempt_id": attempt, "random_seed": self.policy.random_seed, "log_path": str(log_path),
                   "execution_context": self.store.context}
        if self.policy.discovery_timeout_seconds is not None:
            request["deadline"] = time.time() + self.policy.discovery_timeout_seconds
        request_path = self.store.base / "requests" / f"{attempt}.json"
        publish_json(request_path, request)
        self.store.record(experiment, "running", attempt_id=attempt, result_source="newly_generated",
                          log_path=str(log_path), execution_timestamp=now())
        environment = {**os.environ, "PYTHONHASHSEED": str(self.policy.random_seed),
                       **THREAD_LIMITS}
        environment["PYTHONPATH"] = str(Path(__file__).resolve().parents[1]) + os.pathsep + environment.get("PYTHONPATH", "")
        process = None
        started = time.monotonic()
        launched_at = now()
        try:
            with log_path.open("ab") as logfile:
                process = subprocess.Popen(self.worker_command + [str(request_path)], cwd=self.root,
                    stdout=logfile, stderr=subprocess.STDOUT, env=environment, start_new_session=True,
                    pass_fds=(experiment_fd, slot_fd))
            self.store.record(experiment, "running", attempt_id=attempt, result_source="newly_generated",
                              timestamp=launched_at, log_path=str(log_path), worker_identity=process_identity(process.pid))
            while process.poll() is None:
                if (self.policy.discovery_timeout_seconds is not None and
                        time.monotonic() - started > self.policy.discovery_timeout_seconds):
                    stop_group(process)
                    latest = self.store.latest(experiment["experiment_id"])
                    if latest["discovery_status"] == "completed" and valid_record(latest)[0]:
                        return latest
                    return self.store.record(experiment, "timeout", attempt_id=attempt, result_source="newly_generated",
                        log_path=str(log_path), total_runtime=time.monotonic() - started,
                        worker_process_runtime=time.monotonic() - started,
                        error_message=f"Worker process group exceeded {self.policy.discovery_timeout_seconds}s and was terminated")
                if cancel_event is not None and cancel_event.is_set():
                    raise KeyboardInterrupt("Discovery cancelled")
                time.sleep(0.05)
            stop_group(process)  # Reap any solver children remaining after a worker exit.
            latest = self.store.latest(experiment["experiment_id"])
            if latest.get("attempt_id") == attempt and latest["discovery_status"] in ("completed", "failed", "invalid", "timeout", "interrupted"):
                if not self.store.context:
                    return latest
                process_runtime = time.monotonic() - started
                # Append an enriched terminal record without changing the worker's measured runtime.
                enriched = {key: value for key, value in latest.items() if key not in (
                    "record_id", "recorded_at", "discovery_status", "status")}
                return self.store.record(experiment, latest["discovery_status"],
                    **(enriched | {"worker_process_runtime": process_runtime}))
            return self.store.record(experiment, "failed", attempt_id=attempt, result_source="newly_generated",
                log_path=str(log_path), worker_process_runtime=time.monotonic() - started,
                error_message=f"Worker exited with code {process.returncode} without a terminal record")
        except BaseException as error:
            if process is not None:
                stop_group(process)
            status = "interrupted" if isinstance(error, (KeyboardInterrupt, SystemExit)) else "failed"
            latest = self.store.latest(experiment["experiment_id"])
            if latest and latest["discovery_status"] == "completed" and valid_record(latest)[0]:
                return latest
            self.store.record(experiment, status, attempt_id=attempt, result_source="newly_generated",
                              log_path=str(log_path), worker_process_runtime=time.monotonic() - started,
                              error_message=f"{type(error).__name__}: {error}")
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise
            return self.store.latest(experiment["experiment_id"])

    def run(self, experiment_ids=None, **options):
        self.prepare()
        keys = list(experiment_ids) if experiment_ids is not None else self.pending()
        cancellation = options.get("cancel_event") or threading.Event()
        options["cancel_event"] = cancellation
        with ThreadPoolExecutor(max_workers=self.policy.max_parallel_workers) as pool:
            try:
                return list(pool.map(lambda key: self.execute(key, **options), keys))
            except BaseException:
                cancellation.set()
                raise
