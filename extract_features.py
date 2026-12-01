"""Extract event-log features independently of model generation/evaluation."""

import argparse
from pathlib import Path

from event_log_features.runner import run


def main(argv=None):
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--datasets", type=Path, default=root / "config/datasets.yaml")
    parser.add_argument("--dataset", action="append", help="Select an enabled dataset ID; repeatable")
    parser.add_argument("--output", type=Path, default=root / "feature_artifacts")
    parser.add_argument("--activity-key", default="concept:name")
    args = parser.parse_args(argv)
    try:
        rows = run(args.datasets, root, args.output.resolve(), args.dataset, args.activity_key)
    except (OSError, ValueError) as error:
        parser.exit(2, f"{error}\n")
    return int(any(row["status"] != "success" for row in rows))


if __name__ == "__main__":
    raise SystemExit(main())
