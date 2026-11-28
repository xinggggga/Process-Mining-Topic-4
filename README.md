# Process Mining：通过两个 YAML 生成流程模型

现在只需要编辑两个文件，再运行一个命令：

```text
config/datasets.yaml   → 选择哪些数据集
config/algorithms.yaml → 选择算法、参数组合和采样方式
                       ↓
                uv run python run.py
                       ↓
              model_artifacts/models/*.pnml
```

已移除 Dagster 的资产、作业、传感器、分区、入口配置和依赖。
不需要启动服务、访问 UI、选择 Experiment ID 或先手动生成 Manifest。
原始数据、已有模型和历史执行记录继续保留。

## 1. 使用方法

```bash
uv sync --locked

# 先预览配置，完全不执行发现，也不写入产物
uv run python run.py --dry-run

# 按两个 YAML 的当前内容生成模型
uv run python run.py
```

每次运行都会重新读取 YAML。实际范围是：**所有启用数据集 × 所有启用算法生成的配置**。
没有“只跑 Sepsis”的额外白名单，也没有第三个运行配置文件。
`split: train/test` 只记录划分，不影响是否执行；是否执行由 `enabled` 决定。

当前 YAML 仍保持你的选择：Sepsis 和 BPI 2012 启用，交通罚款日志禁用；
五种算法共 55 个配置，总计 110 个实验组合。普通运行会检查每个组合的持久化状态，
只有符合执行条件的实验才真正调用发现算法。

## 2. 选择数据集

编辑 `config/datasets.yaml`：

```yaml
- dataset_id: sepsis_cases
  file_path: datasets/Sepsis Cases - Event Log_1_all/Sepsis Cases - Event Log.xes
  dataset_family: sepsis
  domain: healthcare
  split: train
  enabled: true
```

- `enabled: true`：选中；`enabled: false`：不执行。
- 每个日志使用唯一 `dataset_id`，相关日志共享 `dataset_family`。
- `file_path` 相对于项目根目录，也支持绝对路径；启用的文件必须存在。
- 新增数据集只需在这个列表增加一项，不用修改 Python。
- 缺失数据集保持 `file_path: null`、`enabled: false`，不会自动下载。

例如只想跑 Sepsis，就把其他数据集设为 `enabled: false`。
想跑 BPI 或交通罚款日志，就提供实际文件路径并将对应项启用。

## 3. 选择算法与参数

编辑 `config/algorithms.yaml`。只运行某一种算法时，将其设为 `enabled: true`，其他算法禁用。

| 算法 ID | 主要参数 | 当前配置 |
| --- | --- | --- |
| `inductive` | `noise_threshold`、`disable_fallthroughs` | 阈值 0.0～1.0、步长 0.1，共 11 个 |
| `heuristics` | `dependency_threshold`、`and_threshold`、`loop_two_threshold` | 三参数 LHS 30 次，加默认配置，共 31 个 |
| `ilp` | `alpha` | 0.0～1.0、步长 0.1，全部 11 个保留 |
| `alpha` | 无发现超参数 | 默认配置 1 个 |
| `split` | `epsilon`、`eta`、`minimize_or_joins` | classic 默认配置 1 个 |

### 单个默认配置

```yaml
sampling_strategy: default
default_parameters: {alpha: 0.5}
search_space: {}
sampling_budget: 0
random_seed: 42
```

以上是 ILP 条目中的设置部分；其余必填字段如 `algorithm_id`、`variant`、`enabled` 保留。

### 网格配置

```yaml
search_space:
  alpha:
    values: [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0]
sampling_strategy: grid
sampling_budget: 11
random_seed: 42
```

可以搜索多个参数，使用其笛卡尔积。连续网格也可以写为
`{min: 0.0, max: 1.0, grid_points: 11}`。
预算应覆盖希望保留的网格；预算不足时只取按参数名排序后的前 N 个候选。

### LHS 配置

```yaml
search_space:
  dependency_threshold: {min: 0.0, max: 1.0}
  and_threshold: {min: 0.0, max: 1.0}
  loop_two_threshold: {min: 0.0, max: 1.0}
sampling_strategy: lhs
sampling_budget: 30
random_seed: 42
```

预算统计采样候选项，默认配置额外加入，最后去重。相同配置与种子可复现采样。
更改 LHS 预算会形成新配置集版本；旧记录保留，相同具体参数的配置 ID 不变。
需要固定某个具体组合时，可将其设为 `default_parameters` 并使用 `default` 策略。

## 4. 输出和重复执行

```text
model_artifacts/
├── models/                    # PNML：包含 Petri Net、Initial/Final Marking
├── attempts/<experiment_id>/  # 状态、参数、版本、耗时、模型哈希和错误
├── logs/<experiment_id>/      # 每次实际任务的日志
├── registry/                  # 模型和实验结果索引 JSON
├── discovery_calls/           # 实际调用算法的凭证
└── audits/、decisions/ 等      # 历史模型检查与人工确认记录

planning_artifacts/            # 自动生成的配置和清单快照，不需要手工编辑
```

运行结束会显示每个选中组合的状态、本次实际 Discovery 调用次数、模型目录及结果索引路径。
已有完成记录且 PNML 哈希、读取校验通过时直接跳过；不因为再次运行命令而重新计算。
数据内容改变会生成新的实验身份。禁用数据集或配置不会删除旧模型。

历史模型仍遵守已建立的来源保护：完整验证或人工确认后可复用；
匹配但尚未确认的历史候选显示 `unverified` 并暂停，程序会明确报告。
如果希望明确重新生成这些选中组合，可使用 `--force`，旧模型和 attempt 保留。

## 5. 可选运行参数

这些参数只控制执行资源或重试行为；选哪些数据集和算法始终由两个 YAML 决定。

```bash
uv run python run.py --workers 2 --timeout 120
uv run python run.py --retry-failed
uv run python run.py --regenerate-stale
uv run python run.py --force
```

| 参数 | 含义 |
| --- | --- |
| `--dry-run` | 只预览，零发现调用、零产物写入 |
| `--workers N` | 最大并行发现数，默认 2 |
| `--timeout 秒` | 每个任务的超时，默认 120 秒；真正终止整个工作进程组 |
| `--retry-failed` | 允许重试选中范围内 failed/timeout/invalid 实验 |
| `--regenerate-stale` | 允许重新生成模型缺失或损坏的实验 |
| `--force` | 明确重算两个 YAML 选中的全部组合，包括已完成的，保留旧记录 |
| `--output 路径` | 指定模型与执行记录目录，默认项目下 `model_artifacts/` |
| `--root 路径` | 指定包含 `config/` 的项目目录，默认本项目 |

退出码 0 表示选中任务已完成或已有任务正在运行；1 表示有失败、暂停或需手动处理的任务；
2 表示配置或文件错误；130 表示用户中断。未启用算法/数据集时允许空计划，不会执行发现。

## 6. 可选的历史模型维护

日常生成使用 `run.py`；`python -m model_generation run` 也调用同一个入口，
同样只读取两个 YAML，不再要求实验 ID 或手动指定 Manifest。
需要审查旧模型来源时，还保留这些独立维护命令：

```bash
uv run python -m model_generation audit
uv run python -m model_generation status
```

从审计 JSON 中选择候选，由研究人员明确确认后执行（替换占位符）：

```bash
uv run python -m model_generation accept \
  --audit <报告JSON路径> \
  --candidate-id <legacy_ID> \
  --reviewer "姓名" \
  --reason "具体确认依据" \
  --dataset-hash sha256:<确认的数据内容哈希>

uv run python -m model_generation import-legacy
```

人工确认始终为 `manually_accepted`，不会伪装成 `verified` 或补写未知历史版本。
不属于当前配置集的已确认模型也保留在模型索引中。

## 7. 项目结构与测试

```text
config/                  # 唯一两个 YAML 选择文件
run.py                   # 日常唯一运行入口
experiment_planning/     # 配置校验、采样、稳定 ID（入口自动调用）
model_generation/        # 发现、缓存、超时、历史与结果保存
scripts/discovery_core.py # 与旧实验脚本共用的 PM4Py 调用
scripts/、*.ipynb         # 保留的既有研究代码
datasets/               # 本地日志
docs/history/           # 旧阶段说明，已归档，不适用于当前入口
```

```bash
uv run pytest -q
```

本次完整测试：**75 项通过**。新入口另已验证真实极小日志生成与第二次零调用；
实际项目只执行了预览，没有批量运行 BPI。唯一 warning 是可选的 `r4pm` 加速依赖未安装。

保留增量、缓存、历史确认、超时和恢复测试，新增直接入口测试。
PM4Py 固定为 2.7.23.12；未来添加新算法需要在适配层注册。
模型去重按 PNML 原始字节 SHA-256，不比较图同构或行为等价。
目前只生成模型，不执行特征提取、fitness/precision 计算或机器学习。
