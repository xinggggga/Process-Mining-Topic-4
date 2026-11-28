"""CLI: audit, explicit acceptance, import, incremental execution, registry."""

import argparse
import json
from pathlib import Path

from experiment_planning.planner import ROOT, plan
from experiment_planning.validation import ConfigurationError, require
from .legacy import accept_candidate, audit_legacy, import_legacy
from .registry import refresh_registry
from .runner import Engine
from .store import Store, read_json


def main():
    parser = argparse.ArgumentParser(description="Phase 2 process models; no feature extraction or evaluation")
    parser.add_argument("--root", default=str(ROOT))
    parser.add_argument("--store", help="Default: <root>/model_artifacts")
    parser.add_argument("--manifest", help="Explicit immutable Phase 1 experiment manifest; default: current YAML plan")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("audit")
    accept = sub.add_parser("accept")
    for name in ("audit", "candidate-id", "reviewer", "reason", "dataset-hash"):
        accept.add_argument("--" + name, required=True)
    sub.add_parser("import-legacy")
    sub.add_parser("registry")
    sub.add_parser("status")
    run = sub.add_parser("run")
    run.add_argument("--experiment-id", action="append")
    run.add_argument("--pending", action="store_true")
    run.add_argument("--retry-failed", action="store_true")
    run.add_argument("--regenerate-stale", action="store_true")
    run.add_argument("--force", action="store_true")
    args = parser.parse_args()
    try:
        root = Path(args.root).resolve()
        store = Store(args.store or root / "model_artifacts")
        manifest = read_json(args.manifest) if args.manifest else plan(root, persist=False)["experiment_manifest"]
        if args.command == "accept":
            result = accept_candidate(store, read_json(args.audit), args.candidate_id,
                reviewer=args.reviewer, reason=args.reason, dataset_hash=args.dataset_hash)
            print(json.dumps(result, indent=2, ensure_ascii=False))
        elif args.command in ("audit", "import-legacy"):
            audit, path = audit_legacy(root, manifest, store)
            imported = import_legacy(store, audit, manifest) if args.command == "import-legacy" else []
            print(json.dumps({"audit": str(path), "markdown": str(path.with_suffix('.md')),
                              "counts": audit["counts"], "imported_associations": len(imported)}, indent=2, ensure_ascii=False))
        elif args.command in ("registry", "status"):
            result, path = refresh_registry(root, manifest, store)
            print(json.dumps({"registry": str(path), "counts": result["counts"]}, indent=2, ensure_ascii=False))
        else:
            require(bool(args.experiment_id) != bool(args.pending), "Select explicit --experiment-id(s) OR --pending")
            require(not args.force or bool(args.experiment_id), "Force rerun requires explicit experiment IDs")
            engine = Engine(root, manifest, store)
            before = len(store.files("discovery_calls"))
            result = engine.run(args.experiment_id, retry_failed=args.retry_failed,
                                regenerate_stale=args.regenerate_stale, force=args.force)
            print(json.dumps({"results": [{key: row.get(key) for key in ("experiment_id", "discovery_status", "action", "error_message", "model_path")}
                                          for row in result],
                              "actual_discovery_calls": len(store.files("discovery_calls")) - before}, indent=2, ensure_ascii=False))
        return 0
    except (ConfigurationError, OSError, ValueError) as error:
        parser.exit(2, f"Phase 2 error: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
