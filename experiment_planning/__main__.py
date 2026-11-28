"""Run with uv run python -m experiment_planning [--validate-only]."""

import argparse
import json
import sys

from .planner import ROOT, plan
from .validation import ConfigurationError


def main():
    parser = argparse.ArgumentParser(description="Validate and plan Phase 1 experiments; never run discovery")
    parser.add_argument("--root", default=ROOT)
    parser.add_argument("--config-dir")
    parser.add_argument("--artifact-dir")
    parser.add_argument("--validate-only", action="store_true", help="Validate and generate in memory; write nothing")
    args = parser.parse_args()
    try:
        result = plan(args.root, args.config_dir, args.artifact_dir, persist=not args.validate_only)
    except ConfigurationError as error:
        print(f"Configuration error: {error}", file=sys.stderr)
        return 2
    datasets = result["dataset_registry"]["datasets"]
    print(json.dumps({
        "validation": "passed", "enabled_datasets": sum(row["enabled"] for row in datasets),
        "missing_datasets": sum(not row["available"] for row in datasets),
        "configuration_version": result["algorithm_configurations"]["configuration_version"],
        "configurations": len(result["algorithm_configurations"]["configurations"]),
        "planned_experiments": len(result["experiment_manifest"]["experiments"]),
        "manifest_version": result["experiment_manifest"]["manifest_version"],
        "persisted": not args.validate_only,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
