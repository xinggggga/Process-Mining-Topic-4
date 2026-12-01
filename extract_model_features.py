"""Compute 22 Petri-net features once per structure in a duplicate audit."""

import argparse
from pathlib import Path

from process_model_features.runner import run


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit', type=Path, required=True,
                        help='Directory containing duplicate-audit all_models.csv and summary.json')
    parser.add_argument('--output', type=Path, required=True, help='New feature output directory')
    args = parser.parse_args(argv)
    try:
        run(args.audit, args.output)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(2, f'{error}\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
