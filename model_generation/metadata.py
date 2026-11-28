"""Best-effort local measurements; collecting metadata never launches external tools."""

from importlib.metadata import PackageNotFoundError, version
import os
from pathlib import Path
import platform
import socket
import sys


THREAD_LIMITS = {"OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1"}


def read_text(path):
    try:
        return Path(path).read_text()
    except OSError:
        return ""


def hardware_snapshot():
    processors = []
    for block in read_text("/proc/cpuinfo").strip().split("\n\n"):
        fields = dict(line.split(":", 1) for line in block.splitlines() if ":" in line)
        processors.append({key.strip(): value.strip() for key, value in fields.items()})
    physical = {(row["physical id"], row["core id"]) for row in processors
                if "physical id" in row and "core id" in row}
    memory = {}
    for line in read_text("/proc/meminfo").splitlines():
        key, value = line.split(":", 1)
        if key in ("MemTotal", "MemAvailable"):
            memory[key] = int(value.split()[0]) * 1024
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    try:
        load = list(os.getloadavg())
    except OSError:
        load = None
    # Keep the raw limits and membership: host topology is not an allocation.
    cgroup = {"membership": read_text("/proc/self/cgroup").strip(), "limits": {}}
    for entry in cgroup["membership"].splitlines():
        if entry.startswith("0::"):
            paths = [Path("/sys/fs/cgroup"), Path("/sys/fs/cgroup") / entry[3:].lstrip("/")]
            for base in paths:
                for name in ("cpu.max", "memory.max", "cpuset.cpus.effective"):
                    value = read_text(base / name).strip()
                    if value:
                        cgroup["limits"][str(base / name)] = value
    return {
        "hostname": socket.getfqdn(), "cpu_model": next((p["model name"] for p in processors if "model name" in p), platform.processor() or None),
        "machine": platform.machine(), "os": platform.platform(),
        "logical_cpu_count": os.cpu_count(), "physical_core_count": len(physical) or None,
        "cpu_affinity": affinity, "memory_total_bytes": memory.get("MemTotal"),
        "memory_available_bytes": memory.get("MemAvailable"), "load_average": load,
        "cgroup": cgroup,
        "slurm": {key: value for key, value in os.environ.items() if key in (
            "SLURM_JOB_ID", "SLURM_JOB_PARTITION", "SLURM_JOB_NODELIST", "SLURMD_NODENAME",
            "SLURM_CPUS_PER_TASK", "SLURM_CPUS_ON_NODE", "SLURM_JOB_CPUS_PER_NODE",
            "SLURM_MEM_PER_NODE", "SLURM_MEM_PER_CPU", "SLURM_NTASKS")},
    }


def software_snapshot():
    packages = {}
    for name in ("pm4py", "numpy", "pandas", "scipy", "PyYAML"):
        try:
            packages[name] = version(name)
        except PackageNotFoundError:
            packages[name] = None
    return {"python": sys.version, "executable": sys.executable, "packages": packages}
