"""Config-driven generation and optional historical model maintenance."""

import argparse
import json
import sys
from pathlib import Path

from experiment_planning.planner import ROOT, plan
from experiment_planning.validation import ConfigurationError
from .legacy import accept_candidate, audit_legacy, import_legacy
from .registry import refresh_registry
from .store import Store, read_json


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "run":
        from run import main as generate
        return generate(argv[1:])

    parser = argparse.ArgumentParser(
        description="Historical model maintenance; generate with python run.py",
        epilog="Generate from the two YAML files: python -m model_generation run [--dry-run]",
    )
    parser.add_argument("--root", default=str(ROOT))
    parser.add_argument("--store", help="Default: <root>/model_artifacts")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("audit")
    accept = sub.add_parser("accept")
    for name in ("audit", "candidate-id", "reviewer", "reason", "dataset-hash"):
        accept.add_argument("--" + name, required=True)
    sub.add_parser("import-legacy")
    sub.add_parser("registry")
    sub.add_parser("status")
    args = parser.parse_args(argv)
    try:
        root = Path(args.root).resolve()
        store = Store(args.store or root / "model_artifacts")
        manifest = plan(root, persist=False)["experiment_manifest"]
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
        return 0
    except (ConfigurationError, OSError, ValueError) as error:
        parser.exit(2, f"配置或执行错误：{error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
