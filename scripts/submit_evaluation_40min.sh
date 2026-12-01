#!/usr/bin/env bash
# Prepared only: invoke with --test-only to validate scheduling without submission.
set -euo pipefail
TASK_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
exec bash "$TASK_ROOT/scripts/submit_krater.sh" \
  --resume --evaluate "$TASK_ROOT/model_artifacts/slurm-234947" --available-only \
  --output "$TASK_ROOT/model_artifacts/evaluation-existing-40min-20261129" \
  --node krater01 --cpus 2 --workers 2 --metric-timeout 2400 "$@"
