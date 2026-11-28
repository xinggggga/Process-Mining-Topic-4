# Process Mining experiment planning (Phase 1)

Phase 2 is now available: historical provenance audit, manual acceptance,
incremental PNML generation and dynamic Dagster partitions. See
[Phase 2 中文使用说明](PHASE2_使用说明.md) for the audit report, explicit acceptance,
single-experiment execution, retries, registry refresh and verification evidence.
No legacy model or metric file is overwritten, and batching is opt-in with an
initial Sepsis-only filter.

This project now has a configuration and planning layer alongside its existing
notebooks and experiment scripts. Planning never discovers models, parses XES
events, evaluates conformance, or trains models. Existing notebooks, model
exports, and evaluation results are not modified or treated as completed work
by the planner.

## Quick start

Run from the project root with the existing uv environment:

```bash
uv sync --locked
uv run python -m experiment_planning --validate-only
uv run python -m experiment_planning
uv run pytest -q
uv run dagster dev -m experiment_planning.definitions
```

Open http://localhost:3000. The `experiment_planning` group contains exactly
three assets: `dataset_registry`, `algorithm_configurations`, and
`experiment_manifest`. Select all three and choose **Materialize selected**.
The manifest depends on the other two assets. Review each materialization's
metadata for counts, validation results, JSON artifact paths, and table previews.
Previews show up to 25 rows; the JSON files contain every row. Materializing the
assets generates plans only; every experiment remains `planned`.

The UI uses an explicit multiprocess executor with concurrency 2. When all
three assets are selected in one run, `algorithm_configurations` and
`dataset_registry` are eligible to run in parallel. `experiment_manifest` starts
only after both succeed. Asset list order does not determine execution order;
use the asset graph and run timeline to see dependencies and worker activity.
The standalone CLI and the `materialize()` unit-test helper run sequentially.

Dagster's local development instance supplies its usual run/event storage;
Phase 1 planning history itself consists only of versioned JSON files. To keep
Dagster UI history across server restarts, optionally set `DAGSTER_HOME` to an
existing absolute directory such as `$PWD/.dagster` before starting the server.

The initial registry lists 19 logical logs (13 train, 6 test). Two available
training logs are enabled: Sepsis Cases and BPI 2012. The other 17 entries have
null paths and are disabled. The active set contains **55 configurations**:
11 Inductive, 31 Heuristics (30 LHS samples plus the default), 11 ILP, 1 Alpha,
and 1 Split. This produces **110 planned experiments**. Heuristics jointly samples
`dependency_threshold`, `and_threshold`, and `loop_two_threshold` over [0, 1],
with budget 30 and seed 42. ILP retains every alpha from 0.0 through 1.0 in
steps of 0.1. Two duplicate default/grid candidates are reported and removed.
The original 28-configuration, 56-experiment plan remains in historical JSON.

## Adding or disabling a dataset

Local datasets are stored together under `datasets/`, including their original
metadata and auxiliary exports:

```text
datasets/
  Sepsis Cases - Event Log_1_all/
    Sepsis Cases - Event Log.xes
  BPI Challenge 2012_1_all/
    BPI_Challenge_2012.xes
```

Edit `config/datasets.yaml`; no Python changes are needed. Each entry requires:

```yaml
- dataset_id: my_log
  file_path: datasets/my_existing_log.xes
  dataset_family: my_family
  domain: manufacturing
  split: train
  enabled: true
```

The example path must be replaced with an existing local XES path. Relative
paths resolve from the project root, independently of the working directory.
Absolute paths are also accepted. Logical IDs and family IDs use lowercase
letters, digits, and underscores, beginning with a letter. IDs must be unique;
related individual logs should share a family. Split is `train` or `test`.

For a missing dataset, use `file_path: null` and `enabled: false`. Enabling an
unavailable file is a validation error; files are never downloaded. Set
`enabled: false` or remove the entry to exclude it from future active manifests.
Earlier JSON snapshots remain present.

`dataset_id` identifies the logical log. `dataset_content_hash` is SHA-256 over
the exact XES file bytes, streamed without loading the whole file into memory.
Changing the file's contents creates new experiment IDs for that dataset.
Moving the identical file preserves experiment IDs. Even XML formatting changes
produce a new content version. Hashing applies to available disabled logs too,
so the registry describes their content accurately.

## Editing algorithm configurations

Edit `config/algorithms.yaml`. Each registered algorithm has a variant, enabled
flag, default overrides, search space, sampling strategy, sampling budget, and
nonnegative random seed. Additional supported parameters can be combined in
the same search space. For example, replace the Heuristics search settings with:

```yaml
search_space:
  dependency_threshold: {min: 0.0, max: 1.0, grid_points: 11}
  and_threshold: {values: [0.4, 0.65, 0.8]}
  loop_two_threshold: {values: [0.3, 0.5], enabled: false}
sampling_strategy: lhs
sampling_budget: 30
random_seed: 42
```

Supported strategies:

- `default`: only the effective default and enabled explicit configurations.
- `grid`: Cartesian product of `values` lists or inclusive `min`/`max` ranges
  with `grid_points >= 2`. Dimensions are ordered by parameter name, and the
  budget takes the first N Cartesian combinations. Increasing the budget with
  the same search space retains the earlier prefix. Grid sampling is
  deterministic and does not use the seed.
- `lhs`: seeded SciPy Latin Hypercube sampling. Numeric ranges are continuous;
  `values` lists are selected by bins, allowing boolean or discrete dimensions.
  Categorical projection can produce duplicates. Increasing the budget changes
  the stratification and can replace sample points; it creates a new immutable
  configuration set version. Earlier sets are retained.

The budget counts sampled candidates **before** deduplication. Defaults and
explicit configurations are additional candidates. A zero budget produces no
sampled candidates. A search dimension with `enabled: false` leaves that
parameter at its effective default. Omitted parameters receive adapter defaults.
An algorithm with `enabled: false` generates no active configurations.

To add a particular combination, include:

```yaml
configurations:
  - parameters: {dependency_threshold: 0.45, and_threshold: 0.7}
    enabled: true
```

Set an explicit combination's `enabled` flag to false to exclude that same
effective combination, including when it also comes from the default or a
sampler. Alternatively, copy a `configuration_id` from an artifact into:

```yaml
excluded_configuration_ids:
  - cfg_REPLACE_WITH_THE_FULL_CONFIGURATION_HASH
```

Exclusion wins over all candidate sources. IDs allow precise exclusions across
set versions. Explicit partial parameters are resolved against current defaults;
use the full parameter mapping or the configuration ID when excluding a
historical setting after changing defaults.

The original settings reproduced `scripts.bpi_pipeline.CONFIGS` and the Sepsis
notebook combinations and remain in `tests/fixtures/historical_algorithms.yaml`
for regression tests. The active YAML now uses Heuristics LHS and the expanded
ILP grid described above; legacy discovery scripts retain their original settings.
When switching strategies or changing ranges,
keep any desired earlier combinations as explicit configurations to retain them
in the new active set. Historical set files always remain available.

## Supported algorithm contracts

Algorithm-specific validation lives in `experiment_planning/adapters.py`,
separately from YAML loading and generic sampling. Current public API contracts:

| Algorithm | Variants | Hyperparameters and accepted ranges |
| --- | --- | --- |
| Inductive | `auto`, `IM`, `IMf` | `noise_threshold` [0, 1], `disable_fallthroughs` boolean |
| Heuristics | `classic` | `dependency_threshold` [-1, 1], `and_threshold` [0, 1], `loop_two_threshold` [0, 1] |
| ILP | `classic` | `alpha` [0, 1] |
| Alpha | `classic` | None |
| Split | `classic` | `epsilon` [0, 1], `eta` [0, 1], `minimize_or_joins` boolean |

For Inductive, `auto` records effective variant `IM` at threshold zero and `IMf`
above zero, matching the existing PM4Py wrapper. Explicit `IM` requires zero;
explicit `IMf` requires a positive threshold. Split `sm2` is intentionally not
registered because its parameter semantics differ and it is not used by the
historical experiments. Public Heuristics parameter names differ from internal
PM4Py enum names; only the public names above are accepted.

PM4Py 2.7.23.12 is pinned. Validation checks its installed version and public
signatures without invoking discovery. Other versions require reviewing these
contracts. Adding a new algorithm requires a planning adapter here; changing
ranges or strategies within a supported algorithm requires only YAML edits.
Adapter semantic changes require bumping `IMPLEMENTATION_VERSION` in
`experiment_planning/__init__.py`. Generator semantic changes require bumping
`GENERATOR_VERSION`. Keep `uv.lock` for the complete environment; snapshots also
record PM4Py, SciPy, NumPy, generator, and discovery implementation versions.

## Identity and immutable history

Generated snapshots are stored under:

```text
planning_artifacts/
  dataset_registry/datasets_<sha256>.json
  algorithm_configurations/configset_<sha256>.json
  experiment_manifest/manifest_<sha256>.json
```

The CLI prints the active manifest and configuration versions. Dagster metadata
links the corresponding files. Every manifest contains **only currently enabled
dataset/configuration pairs**. Prior snapshots are historical, rather than a
second source of active settings. There is no mutable `latest.json` pointer.

Configuration IDs hash algorithm ID, effective variant, and fully resolved,
normalized hyperparameters. Numeric `1` and `1.0` have the same identity; finite
floats retain full round-trip precision. Configuration IDs exclude sampling
strategy, budget, seed, and set version, so identical concrete configurations
keep their IDs across sets. Set versions hash the validated configuration,
generator/environment versions, diagnostics, and resulting concrete set.

Experiment IDs hash logical dataset ID, dataset content hash, configuration ID,
PM4Py version, and discovery implementation version. They exclude set version,
file location, row order, and orchestration state. Adding configurations leaves
existing experiment IDs stable. The manifest stores family, split, variant,
parameters, configuration version, path, and status alongside each identity.

Files are published atomically with exclusive creation. Repeated identical runs
reuse identical snapshots without rewriting them. A conflicting/corrupt file at
the same version path raises an error rather than being replaced. Generation
does not import legacy completion state, and Dagster materialization does not
mark any experiment complete.

After editing YAML or changing dataset bytes, regenerate with the CLI or
materialize **all three assets**. Manifest-only materialization rejects stale
upstream snapshots if the current YAML, dataset content, planning environment,
or implementation version differs.

## Paths, tests, and limits

The CLI accepts `--root`, `--config-dir`, and `--artifact-dir` overrides.
`--validate-only` generates in memory and writes no artifacts. Relative override
arguments are relative to the current working directory; dataset paths remain
relative to `--root`. Dagster accepts `PROCESS_MINING_ROOT`,
`PROCESS_MINING_CONFIG_DIR`, and `PROCESS_MINING_ARTIFACT_DIR` at startup.

`uv run pytest -q` tests historical settings, reproducibility, multi-parameter
grid/LHS sampling, identity stability, content changes, enabling/disabling,
validation failures, immutable history, definitions loading, metadata, and real
materialization of all three assets.

Phase 1 checks file availability and bytes, not XES validity. Keep input files
unchanged during planning; they are checked again before manifest publication,
but external file edits cannot be locked out. No discovery or evaluation work
is performed. Missing datasets remain disabled until supplied locally. JSON
history has no automatic pruning or database index; consumers should use the
manifest version printed by their planning run or linked by Dagster metadata.
