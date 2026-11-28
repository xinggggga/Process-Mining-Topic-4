# Process Mining：由两个 YAML 控制模型生成

编辑配置后，运行一个命令：

```bash
uv sync --locked
uv run python run.py
```

- `config/datasets.yaml`：用 `enabled` 选择数据集，`file_path` 指向本地日志。
- `config/algorithms.yaml`：用 `enabled` 选择算法，设置参数、搜索范围与采样方式。

**每次运行都执行所有启用数据集 × 所有启用算法的参数配置。**
已经生成过、之前失败或存在历史模型，都不会跳过或暂停本次任务。
不需要 `--force`、重试参数、实验 ID 或手动指定 Manifest。
日常运行不扫描 `process_models/` 和 `process_models_BPI/`，也不生成历史审计清单。
Dagster 配置、资产和依赖已移除。

## 选择数据集

在 `config/datasets.yaml` 中设置：

```yaml
- dataset_id: sepsis_cases
  file_path: datasets/Sepsis Cases - Event Log_1_all/Sepsis Cases - Event Log.xes
  dataset_family: sepsis
  domain: healthcare
  split: train
  enabled: true
```

`enabled: false` 表示不运行。路径相对于项目根目录，也支持绝对路径。
新增数据集只需增加一项；启用的数据文件必须存在。
`split: train/test` 是说明字段，不影响执行选择。

## 选择算法和参数

在 `config/algorithms.yaml` 中启用需要的算法，其余设为 `enabled: false`。

| 算法 ID | 当前参数配置 | 数量 |
| --- | --- | ---: |
| `inductive` | `noise_threshold` 为 0.0～1.0，步长 0.1 | 11 |
| `heuristics` | 三参数 LHS 采样 30 组，加默认组合 | 31 |
| `ilp` | `alpha` 为 0.0～1.0，步长 0.1 | 11 |
| `alpha` | classic 默认参数 | 1 |
| `split` | classic 默认参数 | 1 |

共 5 种算法、55 个具体参数配置。当前启用 Sepsis 和 BPI 2012，共 110 个任务。

只需要默认参数时，保留条目的算法 ID、版本和启用设置，将采样部分设为：

```yaml
sampling_strategy: default
search_space: {}
sampling_budget: 0
random_seed: 42
```

`default_parameters` 控制具体默认参数。网格使用 `sampling_strategy: grid`，
搜索空间示例为 `alpha: {values: [0.0, 0.5, 1.0]}`，预算应覆盖网格。
LHS 使用 `sampling_strategy: lhs`，搜索空间用 `{min: 0.0, max: 1.0}`；
`sampling_budget` 控制采样数量，默认组合额外加入，重复参数组合去重。
相同配置和随机种子可复现采样。

## 预览和运行参数

```bash
uv run python run.py --dry-run
uv run python run.py --workers 2 --timeout 120
uv run python run.py --output model_artifacts
```

| 参数 | 用途 |
| --- | --- |
| `--dry-run` | 预览启用的数据集、算法及组合数，不执行、不写文件 |
| `--workers N` | 最大并行任务数，默认 2 |
| `--timeout 秒` | 单任务超时，默认 120 秒，超时后终止工作进程组 |
| `--output 路径` | 输出目录，默认项目下 `model_artifacts/` |
| `--root 路径` | 指定包含 `config/` 的项目目录 |

`uv run python -m model_generation run` 使用同一个配置驱动入口。
并发启动多个命令时，同一实验会等待锁再执行，不会因为其他进程在运行而跳过。
配置错误会停止运行；单任务失败或超时会记录结果，其他任务继续执行。
退出码：0 为全部完成或空计划，1 为存在未完成任务，2 为配置或文件错误，130 为用户中断。

## 输出文件

```text
model_artifacts/
├── models/           # 实际流程模型：PNML，含 Petri Net 和初始、终止标识
├── registry/         # 每次运行的结果索引，包含数据集、算法、参数与模型路径
├── attempts/         # 每次任务的状态、耗时和错误记录
├── logs/             # 算法输出和报错
├── discovery_calls/  # 实际调用算法的记录
├── requests/         # 工作进程的请求参数
├── locks/、slots/    # 并发控制
└── staging/          # 写入模型时的临时目录

planning_artifacts/   # 自动保存的配置与任务快照
```

重复运行会重新调用发现算法，并保存新执行记录。
内容完全相同的 PNML 共用模型文件，但不会因此省略算法执行。
旧输出不会决定本次是否执行。停止所有运行后，可以删除整个 `model_artifacts/` 从空目录开始；
它会在下次运行时自动创建，无需清理原始数据或旧模型目录。

原始数据、研究脚本和 notebook 保留。`docs/history/` 是旧阶段说明，
其中的缓存、人工确认和 Dagster 操作不适用于当前日常入口。
历史模型审计工具仍可独立调用，但不参与 `run.py` 的执行流程。

## 测试

```bash
uv run pytest -q
```

PM4Py 固定为 2.7.23.12。目前生成流程模型，不在此入口中执行模型评估或特征提取。
