#!/usr/bin/env bash
# Submit from the repository; Slurm copies this same script for execution.
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: bash scripts/submit_krater.sh [options]

  --node NAME        Krater node (default: krater35)
  --cpus N           Slurm CPUs to request (default: 14)
  --workers N        Non-ILP discovery workers (default: 8); ILP fixed at 1
                     Evaluation mode: total metric workers (default: requested CPUs)
  --evaluate DIR     Evaluate generated models in DIR instead of discovery; no time limit
  --available-only   Evaluation: include only models with completed generation records
  --metric-timeout N Evaluation: per-metric process timeout in seconds; skip on timeout
  --resume           Resume the original checkpoint; generation requires --output
  --recovery-tag ID  Scheduler comment used by the hourly recovery monitor
  --output DIR       Result directory (default: model_artifacts/slurm-JOBID/)
  --test-only        Validate YAML and ask Slurm to test scheduling; submit no job
  -h, --help         Show help

Discovery has no processing time limit; evaluation optionally uses --metric-timeout. Slurm uses UNLIMITED.
Datasets and algorithms are selected ONLY by config/*.yaml.
The job reads those files again when execution starts.
EOF
}

# Internal entrypoint: the root is passed explicitly because Slurm spools scripts.
if [[ ${1:-} == --execute ]]; then
    [[ $# -ge 6 && $# -le 10 && -n ${SLURM_JOB_ID:-} ]] || { echo 'Invalid Slurm execution arguments.' >&2; exit 2; }
    TASK_ROOT=$2
    TASK_WORKERS=$3
    TASK_TIMEOUT=unlimited  # Reserved spool argument $4 is ignored; discovery has no deadline.
    TASK_OUTPUT=$5
    TASK_CPUS=$6
    TASK_MODELS=${7:-}
    TASK_AVAILABLE_ONLY=${8:-false}
    TASK_RESUME=${9:-false}
    TASK_METRIC_TIMEOUT=${10:-}
    cd -- "$TASK_ROOT"
    if [[ -z $TASK_OUTPUT ]]; then
        if [[ -n $TASK_MODELS ]]; then
            TASK_OUTPUT="$TASK_MODELS"
        else
            TASK_OUTPUT="$TASK_ROOT/model_artifacts/slurm-$SLURM_JOB_ID"
        fi
    fi
    # This cluster's /tmp/user/UID may not be writable. Use a job-local directory.
    TASK_TMP=$(mktemp -d "/tmp/process-mining-$SLURM_JOB_ID.XXXXXX")
    export TMPDIR="$TASK_TMP"
    trap 'rm -rf -- "$TASK_TMP"' EXIT
    export PYTHONUNBUFFERED=1
    printf 'Job: %s\nNode: %s\nCPUs: %s\nWorkers: %s\nPer-task timeout (seconds): %s\nOutput: %s\n' \
        "$SLURM_JOB_ID" "$(hostname)" "$TASK_CPUS" "$TASK_WORKERS" "$TASK_TIMEOUT" "$TASK_OUTPUT"
    if [[ -n $TASK_MODELS ]]; then
        TASK_COMMAND=("$TASK_ROOT/.venv/bin/python" -u "$TASK_ROOT/evaluate.py"
            --root "$TASK_ROOT" --workers "$TASK_WORKERS" --models "$TASK_MODELS" --output "$TASK_OUTPUT")
        if [[ $TASK_AVAILABLE_ONLY == true ]]; then TASK_COMMAND+=(--available-only); fi
        if [[ -n $TASK_METRIC_TIMEOUT ]]; then
            TASK_COMMAND+=(--metric-timeout "$TASK_METRIC_TIMEOUT")
            printf 'Per-metric timeout: %s seconds (including loading)\n' "$TASK_METRIC_TIMEOUT"
        fi
    else
        TASK_COMMAND=("$TASK_ROOT/.venv/bin/python" -u "$TASK_ROOT/run.py"
            --root "$TASK_ROOT" --workers "$TASK_WORKERS" --output "$TASK_OUTPUT")
    fi
    if [[ $TASK_RESUME == true ]]; then TASK_COMMAND+=(--resume); fi
    srun --ntasks=1 --cpus-per-task="$TASK_CPUS" --cpu-bind=cores --kill-on-bad-exit=1 "${TASK_COMMAND[@]}"
    exit $?
fi

TASK_SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
TASK_ROOT=$(cd -- "$TASK_SCRIPT_DIR/.." && pwd)
TASK_NODE=krater35
TASK_CPUS=14
TASK_WORKERS=
TASK_TIMEOUT=unlimited
TASK_TIME=UNLIMITED
TASK_OUTPUT=
TASK_TEST_ONLY=false
TASK_MODELS=
TASK_AVAILABLE_ONLY=false
TASK_RESUME=false
TASK_RECOVERY_TAG=
TASK_METRIC_TIMEOUT=
while (( $# )); do
    case "$1" in
        --node|--cpus|--workers|--output|--evaluate|--recovery-tag|--metric-timeout)
            [[ $# -ge 2 && -n $2 ]] || { echo "Missing value for $1" >&2; exit 2; }
            case "$1" in
                --node) TASK_NODE=$2 ;;
                --cpus) TASK_CPUS=$2 ;;
                --workers) TASK_WORKERS=$2 ;;
                --output) TASK_OUTPUT=$2 ;;
                --evaluate) TASK_MODELS=$2 ;;
                --recovery-tag) TASK_RECOVERY_TAG=$2 ;;
                --metric-timeout) TASK_METRIC_TIMEOUT=$2 ;;
            esac
            shift 2 ;;
        --resume) TASK_RESUME=true; shift ;;
        --available-only) TASK_AVAILABLE_ONLY=true; shift ;;
        --test-only) TASK_TEST_ONLY=true; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done
if [[ -n $TASK_METRIC_TIMEOUT && -z $TASK_MODELS ]]; then
    echo '--metric-timeout requires --evaluate DIR.' >&2
    exit 2
fi
if [[ $TASK_AVAILABLE_ONLY == true && -z $TASK_MODELS ]]; then
    echo '--available-only requires --evaluate DIR.' >&2
    exit 2
fi
if [[ -n $TASK_MODELS ]]; then
    TASK_WORKERS=${TASK_WORKERS:-$TASK_CPUS}
else
    TASK_WORKERS=${TASK_WORKERS:-8}
fi
[[ $TASK_NODE =~ ^krater(0[1-9]|[12][0-9]|3[0-9]|40)$ ]] || { echo 'Node must be krater01..krater40.' >&2; exit 2; }
for TASK_VALUE in "$TASK_CPUS" "$TASK_WORKERS"; do
    [[ $TASK_VALUE =~ ^[1-9][0-9]*$ && ${#TASK_VALUE} -le 6 ]] || { echo 'CPUs and workers must be positive integers.' >&2; exit 2; }
done
TASK_TOTAL_WORKERS=$TASK_WORKERS
if [[ -z $TASK_MODELS ]]; then TASK_TOTAL_WORKERS=$((TASK_WORKERS + 1)); fi
(( TASK_TOTAL_WORKERS <= TASK_CPUS )) || { echo 'Requested CPUs must cover workers (plus one ILP worker for discovery).' >&2; exit 2; }
[[ -x "$TASK_ROOT/.venv/bin/python" ]] || { echo 'Run uv sync --locked first.' >&2; exit 2; }
command -v sbatch >/dev/null || { echo 'sbatch is unavailable on this host.' >&2; exit 2; }
cd -- "$TASK_ROOT"

if [[ -n $TASK_OUTPUT && $TASK_OUTPUT != /* ]]; then
    TASK_OUTPUT="$TASK_ROOT/$TASK_OUTPUT"
fi
if [[ $TASK_RESUME == true && -z $TASK_MODELS && -z $TASK_OUTPUT ]]; then
    echo '--resume generation requires --output DIR.' >&2
    exit 2
fi
if [[ -n $TASK_RECOVERY_TAG && ! $TASK_RECOVERY_TAG =~ ^[A-Za-z0-9_.:-]+$ ]]; then
    echo 'Invalid recovery tag.' >&2
    exit 2
fi
# Validate selected tasks without executing metrics or writing artifacts.
if [[ -n $TASK_MODELS ]]; then
    if [[ $TASK_RESUME != true ]]; then TASK_MODELS=$(realpath -e -- "$TASK_MODELS"); fi
    TASK_PREVIEW=("$TASK_ROOT/.venv/bin/python" "$TASK_ROOT/evaluate.py" --root "$TASK_ROOT"
        --models "$TASK_MODELS" --workers "$TASK_WORKERS" --dry-run)
    if [[ $TASK_AVAILABLE_ONLY == true ]]; then TASK_PREVIEW+=(--available-only); fi
    if [[ -n $TASK_METRIC_TIMEOUT ]]; then TASK_PREVIEW+=(--metric-timeout "$TASK_METRIC_TIMEOUT"); fi
else
    TASK_PREVIEW=("$TASK_ROOT/.venv/bin/python" "$TASK_ROOT/run.py" --root "$TASK_ROOT"
        --workers "$TASK_WORKERS" --dry-run)
fi
if [[ -n $TASK_OUTPUT ]]; then TASK_PREVIEW+=(--output "$TASK_OUTPUT"); fi
if [[ $TASK_RESUME == true ]]; then TASK_PREVIEW+=(--resume); fi
"${TASK_PREVIEW[@]}"
TASK_LOG_DIR="$TASK_ROOT/slurm_logs"
TASK_JOB_NAME=process-models
TASK_LOG_PREFIX=model-generation
if [[ -n $TASK_MODELS ]]; then
    TASK_JOB_NAME=process-evaluation
    TASK_LOG_PREFIX=model-evaluation
fi
TASK_SUBMIT_ARGS=(--partition=Krater --nodelist="$TASK_NODE" --nodes=1 --ntasks=1
    --cpus-per-task="$TASK_CPUS" --exclusive --mem=0 --time="$TASK_TIME"
    --job-name="$TASK_JOB_NAME" --chdir="$TASK_ROOT" --export=ALL
    --output="$TASK_LOG_DIR/$TASK_LOG_PREFIX-%j.out" --error="$TASK_LOG_DIR/$TASK_LOG_PREFIX-%j.err")
if [[ -n $TASK_RECOVERY_TAG ]]; then TASK_SUBMIT_ARGS+=(--comment="$TASK_RECOVERY_TAG"); fi
if $TASK_TEST_ONLY; then
    sbatch --test-only "${TASK_SUBMIT_ARGS[@]}" "$TASK_SCRIPT_DIR/submit_krater.sh" \
        --execute "$TASK_ROOT" "$TASK_WORKERS" "$TASK_TIMEOUT" "$TASK_OUTPUT" "$TASK_CPUS" "$TASK_MODELS" "$TASK_AVAILABLE_ONLY" "$TASK_RESUME" "$TASK_METRIC_TIMEOUT"
else
    mkdir -p -- "$TASK_LOG_DIR"
    TASK_JOB_ID=$(sbatch --parsable "${TASK_SUBMIT_ARGS[@]}" "$TASK_SCRIPT_DIR/submit_krater.sh" \
        --execute "$TASK_ROOT" "$TASK_WORKERS" "$TASK_TIMEOUT" "$TASK_OUTPUT" "$TASK_CPUS" "$TASK_MODELS" "$TASK_AVAILABLE_ONLY" "$TASK_RESUME" "$TASK_METRIC_TIMEOUT")
    TASK_JOB_ID=${TASK_JOB_ID%%;*}
    printf 'Submitted job: %s\nNode: %s\nLogs: %s/%s-%s.out\n' "$TASK_JOB_ID" "$TASK_NODE" "$TASK_LOG_DIR" "$TASK_LOG_PREFIX" "$TASK_JOB_ID"
    if [[ -z $TASK_OUTPUT ]]; then
        if [[ -n $TASK_MODELS ]]; then
            TASK_OUTPUT="$TASK_MODELS"
        else
            TASK_OUTPUT="$TASK_ROOT/model_artifacts/slurm-$TASK_JOB_ID"
        fi
    fi
    printf 'Results: %s\n' "$TASK_OUTPUT"
    printf 'Check: squeue -j %s\nCancel: scancel %s\n' "$TASK_JOB_ID" "$TASK_JOB_ID"
fi
