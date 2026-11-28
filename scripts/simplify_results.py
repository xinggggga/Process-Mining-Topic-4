"""Migrate a finished legacy model run to readable models/ and records/."""

import argparse
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from experiment_planning.storage import content_hash
from experiment_planning.validation import require
from model_generation.reporting import materialize_models, write_report
from model_generation.store import read_json


LEGACY_DIRECTORIES = ("attempts", "audits", "discovery_calls", "legacy_inventory", "locks", "logs",
                      "manifests", "registry", "requests", "runs", "slots", "staging", "verification")


def simplify(base):
    base = Path(base).resolve()
    require(not (base/"evaluation").exists(), "Existing evaluation directory needs separate migration; preserve it")
    info = base/"records/run_info.json"
    if info.exists():
        data = read_json(info)
    else:
        registries = list((base/"registry").glob("*.json"))
        require(bool(registries), "No finished results registry found")
        data = read_json(max(registries, key=lambda p: p.stat().st_mtime_ns))
    rows = data["experiments"]
    require(all(row["discovery_status"] not in ("running", "planned") for row in rows),
            "Run has unfinished tasks; do not migrate active results")
    rows = materialize_models(base, rows)
    write_report(base, data["run"], rows)
    # Verify every public model before deleting any obsolete file.
    for row in rows:
        if row["discovery_status"] == "completed":
            require(content_hash(row["model_path"]) == row["model_hash"], "Migrated model hash mismatch")
    retained = {Path(row["model_path"]).resolve() for row in rows if row["discovery_status"] == "completed"}
    for path in (base/"models").glob("*.pnml"):
        if path.resolve() not in retained:
            path.unlink()
    for name in LEGACY_DIRECTORIES:
        directory = base/name
        if directory.is_dir():
            shutil.rmtree(directory)
    return {"models": len(retained), "rows": len(rows), "records": str(base/"records/results.csv")}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    print(simplify(args.directory))
