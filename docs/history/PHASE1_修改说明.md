> 历史版本文档，描述当时的实现，不适用于当前运行入口。
> 当前项目仅通过两个 YAML 与 `run.py` 使用，详见 [当前 README](../../README.md)。

# Phase 1 实现与修改说明

整理日期：2026-11-28。

> Phase 2 已实现：在原三个规划资产之外增加流程模型生成与模型注册表。
> 历史审计、人工确认、增量执行、动态分区及验收结果见 [PHASE2_使用说明.md](PHASE2_使用说明.md)。

> 当前活动配置已更新：Heuristics 使用 30 次三参数 LHS 采样加默认配置，
> ILP 使用 0.0～1.0、步长 0.1 的完整网格。现在共 55 个配置、110 个待执行实验。
> 下文的初始 28 个配置和 56 个实验描述首次实现的历史版本；最新设置见第 13 节。

## 1. 当前完成了什么

本次完成的是流程挖掘实验管理系统的第一阶段：**配置管理与实验规划**。

现在可以通过 YAML 集中管理数据集和算法参数，生成可复现的具体参数配置，再生成数据集与算法配置的实验组合。配置集和实验清单保存为不可覆盖的版本化 JSON，同时可以通过 Dagster 查看和物化三个规划资产。

此处“物化”仅表示执行配置读取、校验、规划及保存，不表示已经运行实验。所有生成的实验状态均为 `planned`。

目前尚未新增流程模型发现执行、特征提取、对齐评估、机器学习训练或自定义前端。

## 2. 新增和修改的文件

### 2.1 新增文件

| 文件或目录 | 用途 |
| --- | --- |
| `config/datasets.yaml` | 集中登记数据集及其启用状态、文件路径、家族、领域和训练/测试划分 |
| `config/algorithms.yaml` | 集中配置算法变体、默认参数、搜索空间、采样策略、预算和随机种子 |
| `experiment_planning/__init__.py` | 定义规划生成器版本和发现实现版本标识 |
| `experiment_planning/validation.py` | 通用配置校验和可读错误信息 |
| `experiment_planning/adapters.py` | 独立维护算法参数名称、类型、范围和 PM4Py 接口契约 |
| `experiment_planning/configuration.py` | 加载 YAML、登记数据集、生成默认/网格/LHS 参数组合并去重 |
| `experiment_planning/storage.py` | 参数规范化、稳定 ID、文件内容哈希和不可覆盖的 JSON 快照保存 |
| `experiment_planning/planner.py` | 生成实验清单，提供独立于 Dagster 的规划入口 |
| `experiment_planning/__main__.py` | 命令行入口，支持仅校验或生成并保存规划结果 |
| `experiment_planning/definitions.py` | 定义三个 Dagster 资产及其依赖、计数和表格预览 |
| `tests/test_planning.py` | 配置、采样、身份标识、历史保存和命令行测试 |
| `tests/test_dagster_assets.py` | Dagster 定义加载、资产依赖、元数据、物化和过期输入检测测试 |
| `README.md` | 英文使用说明和设计约定 |
| `.gitignore` | 忽略虚拟环境、Python 缓存、pytest 缓存和本地 Dagster 运行目录 |
| `planning_artifacts/` | 保存首次生成的数据集登记、算法配置集和实验清单 JSON 快照 |
| `PHASE1_修改说明.md` | 本中文说明文档 |

### 2.2 修改文件

| 文件 | 修改内容 |
| --- | --- |
| `pyproject.toml` | 增加 Dagster、Dagster Webserver、PyYAML 和 SciPy 直接依赖；增加 pytest 开发依赖；配置 pytest 导入路径和 Dagster 模块入口 |
| `uv.lock` | 通过现有 uv 依赖管理方式更新锁文件 |

### 2.3 复用和保留的内容

- 以现有 `scripts/bpi_pipeline.py` 的 `CONFIGS`、算法调用方式以及 Sepsis notebook 参数组合作为初始配置依据。
- 沿用项目现有 `pyproject.toml`、`uv.lock` 和 `.venv` 工作方式。
- JSON 持久化沿用项目已有的原子保存思路，增加独占发布和历史冲突检查。
- 第一阶段首次实现时没有修改现有 notebook、原有发现脚本、模型导出或评估结果。随后按要求统一迁移了数据集目录，并更新相关源代码路径，见第 12 节；历史运行输出未改写。

## 3. 数据集配置与当前数量

登记了计划中的 **19 个独立事件日志**，其中 **13 个训练日志、6 个测试日志**。

| 指标 | 当前数量 |
| --- | ---: |
| 已登记日志 | 19 |
| 训练日志 | 13 |
| 测试日志 | 6 |
| 本地可用且已启用日志 | 2 |
| 缺失且已禁用日志 | 17 |
| 已启用训练日志 | 2 |
| 已启用测试日志 | 0 |

当前启用的本地文件为：

- Sepsis Cases：`datasets/Sepsis Cases - Event Log_1_all/Sepsis Cases - Event Log.xes`
- BPI 2012：`datasets/BPI Challenge 2012_1_all/BPI_Challenge_2012.xes`

其他计划日志使用 `file_path: null` 和 `enabled: false`，未编造文件路径，也未自动下载数据。

`dataset_id` 是稳定的逻辑标识。对于可用文件，另外计算文件原始字节的 SHA-256，作为 `dataset_content_hash`。修改文件内容会改变相关实验 ID；仅移动路径而内容相同，不会改变实验 ID。

## 4. 算法配置与采样

初始配置保留了历史使用的 **28 个具体参数组合**。

| 算法 | 初始参数设置 | 去重后配置数 |
| --- | --- | ---: |
| Inductive Miner | `noise_threshold` 从 0 到 1，步长 0.1 | 11 |
| Heuristics Miner | `dependency_threshold` 从 0 到 1，步长 0.1 | 11 |
| ILP Miner | `alpha` 为 0.25、0.5、0.75、1.0 | 4 |
| Alpha Miner | classic 默认配置 | 1 |
| Split Miner | classic 默认配置 | 1 |
| 合计 | | 28 |

默认配置与初始网格中有 **3 个重复候选项**，系统会报告并去除重复，因此不会重复规划相同实验。

支持以下策略：

- `default`：生成有效默认配置及启用的显式配置。
- `grid`：支持多个参数的笛卡尔积；数值范围也可通过 `min`、`max` 和 `grid_points` 指定。
- `lhs`：使用指定随机种子的 Latin Hypercube Sampling，支持连续范围和离散取值。

参数校验单独放在 `adapters.py` 中，与通用配置生成器分离。目前针对实际安装的 **PM4Py 2.7.23.12** 校验版本和公开接口签名。

Inductive 的 `variant: auto` 与历史调用保持一致：阈值为 0 时记录实际变体 `IM`，大于 0 时记录 `IMf`。

## 5. 稳定身份与历史保护

### 配置 ID

`configuration_id` 由算法 ID、实际变体及完整规范化参数生成。参数值 `1` 和 `1.0` 视为相同设置。

相同具体配置在不同配置集版本中保持同一 ID；采样策略、预算或种子变化不会直接改变相同参数组合的 ID。

### 实验 ID

`experiment_id` 包含以下身份信息：

- 逻辑数据集 ID；
- 数据集文件内容哈希；
- 具体配置 ID；
- PM4Py 版本；
- 发现实现版本。

因此，增加新配置不会改变已有实验 ID，数据内容或发现实现版本变化则会生成新的实验身份，避免错误复用。

### 版本化 JSON

```text
planning_artifacts/
├── dataset_registry/
│   └── datasets_<哈希>.json
├── algorithm_configurations/
│   └── configset_<哈希>.json
└── experiment_manifest/
    └── manifest_<哈希>.json
```

保存采用原子发布和独占创建。重复生成完全相同的内容会复用已有文件，不重新写入；同一版本路径出现冲突或损坏时会报错，不会静默覆盖。

增加 LHS 采样预算可能改变样本点，因此会生成新的配置集版本，并保留旧版本。若希望旧采样组合继续出现在新的活动清单中，可以把它们加入显式配置。

禁用数据集、算法或具体配置，只会影响新生成的活动清单，不会删除历史 JSON。已有配置 ID 或 Dagster 物化成功均不会被视为实验完成。

首次生成的历史清单为：**2 个启用数据集 × 28 个配置 = 56 个实验，全部为 `planned`**。

## 6. Dagster 资产和界面

仅新增三个软件定义资产：

```text
dataset_registry ──────────┐
                           ├── experiment_manifest
algorithm_configurations ──┘
```

界面元数据包括：

- 可用与缺失、启用与禁用的数据集数量；
- 全部及启用日志的训练/测试划分；
- 算法变体、配置数量、采样策略和预算；
- 重复候选配置数量和排除数量；
- 规划实验总数、校验结果和对应 JSON 路径；
- 数据集、算法配置及实验清单的表格预览。

表格预览最多显示 25 行，完整内容保存在 JSON 文件中。

若只物化实验清单，但缓存的上游资产已经与当前 YAML、文件内容、环境或实现版本不一致，系统会拒绝发布过期清单，并提示重新物化三个资产。

## 7. 如何使用

在项目根目录执行以下命令。

### 安装锁定依赖

```bash
uv sync --locked
```

### 只校验，不保存文件

```bash
uv run python -m experiment_planning --validate-only
```

### 生成并保存规划结果

```bash
uv run python -m experiment_planning
```

输出会提供本次配置集版本、实验清单版本和规划数量，可用于定位对应历史快照。

### 启动 Dagster UI

```bash
uv run dagster dev -m experiment_planning.definitions
```

打开 <http://localhost:3000>，进入 `experiment_planning` 资产组，选中三个资产，点击 **Materialize selected**。

修改 YAML 或数据文件后，应重新物化全部三个资产。

### 运行测试

```bash
uv run pytest -q
```

## 8. 如何添加数据集

在 `config/datasets.yaml` 的 `datasets` 列表中增加条目：

```yaml
- dataset_id: my_log
  file_path: datasets/my_existing_log.xes
  dataset_family: my_family
  domain: manufacturing
  split: train
  enabled: true
```

以上路径仅为格式示例，必须替换为实际已存在的本地 XES 文件。相对路径相对于项目根目录解析，也支持绝对路径。

要求如下：

- `dataset_id` 必须唯一；逻辑 ID 和家族 ID 使用小写字母开头，后续可包含小写字母、数字和下划线。
- 每个独立日志使用不同 ID，相关日志使用相同的 `dataset_family`。
- `split` 为 `train` 或 `test`。
- 缺失文件保持禁用；设置 `enabled: false` 即可从新清单中排除。

修改完成后运行校验与规划命令，无需修改 Python。

## 9. 如何调整算法和多参数配置

在 `config/algorithms.yaml` 中修改相应算法条目，例如将 Heuristics 的搜索部分调整为：

```yaml
search_space:
  dependency_threshold: {min: 0.0, max: 1.0, grid_points: 11}
  and_threshold: {values: [0.4, 0.65, 0.8]}
  loop_two_threshold: {values: [0.3, 0.5], enabled: false}
sampling_strategy: lhs
sampling_budget: 30
random_seed: 42
```

这里同时搜索两个参数；第三个维度禁用后使用有效默认值。改为 `grid` 时，预算从按参数名排序的笛卡尔积中依次取候选项；相同搜索空间下增加预算会保留原有前缀。网格采样不使用随机种子。

采样预算统计的是**去重前的采样候选项**，默认配置和显式配置另计。

添加指定组合：

```yaml
configurations:
  - parameters: {dependency_threshold: 0.45, and_threshold: 0.7}
    enabled: true
```

将某个显式组合设为 `enabled: false`，会排除同一有效参数组合，即使它也来自网格或默认设置。也可将产物中的完整配置 ID 加入 `excluded_configuration_ids`。算法整体的 `enabled: false` 则排除该算法的全部配置。

修改现有受支持参数的范围和采样策略不需要改核心代码。新增算法需要在 `adapters.py` 中实现规划适配规范；改变适配语义时，应更新 `__init__.py` 中的实现版本标识。

## 10. 已完成的验证

以下是代码实现完成后的验证结果；本次中文说明整理没有修改业务代码，也未重复运行测试。

| 验证内容 | 结果 |
| --- | --- |
| 自动化测试 | **51 项通过** |
| 历史初始参数组合一致性 | 通过 |
| 数据集新增、禁用及配置新增后的 ID 稳定性 | 通过 |
| 多参数网格与 LHS、随机种子复现 | 通过 |
| 重复检测与无效配置报错 | 通过 |
| 数据内容变化、相同文件迁移后的身份处理 | 通过 |
| 不可覆盖历史、并发相同快照发布 | 通过 |
| PM4Py/实现版本与过期上游检测 | 通过 |
| 三个 Dagster 资产定义加载和物化 | 通过 |
| Dagster Web UI HTTP 检查 | 返回 200 |
| Web UI 后端加载资产 | 恰好加载三个指定资产 |
| 通过 UI 的 GraphQL 后端发起物化 | 最终状态 `SUCCESS` |
| `uv lock --check` | 通过 |
| `uv pip check` | 已安装依赖兼容 |

## 11. 当前边界与后续工作

- 其余 17 个计划日志仍需后续自行提供，当前未自动下载。
- 第一阶段验证文件可用性及字节内容，不验证 XES 内部结构或事件字段。
- 规划期间应保持输入文件不变；发布前会复核，但无法阻止外部程序同时修改文件。
- 适配规范目前针对 PM4Py 2.7.23.12；升级版本前需重新检查参数语义。
- JSON 历史暂不提供自动清理或数据库索引，也没有可变的 `latest.json`；应使用命令输出或 Dagster 元数据中的具体版本文件。
- 下一阶段可以在现有身份与清单基础上接入模型发现等流程；本次未执行这些后续任务。

## 12. 后续调整：统一数据集目录

已将原先位于项目根目录的两个完整数据集目录移动到 `datasets/` 下：

```text
datasets/
├── Sepsis Cases - Event Log_1_all/
│   ├── Sepsis Cases - Event Log.xes
│   └── readable_export/ 等原有附属文件
└── BPI Challenge 2012_1_all/
    ├── BPI_Challenge_2012.xes
    └── DATA.xml 等原有附属文件
```

同步更新了 `config/datasets.yaml`、`scripts/bpi_pipeline.py`、
`scripts/remeasure_sepsis_discovery.py`、`scripts/resume_extra_miners.py`、
`sepsis.ipynb` 和 `BPI.ipynb` 中的相关源代码路径，以及使用说明。

移动过程保留数据文件内容。重新生成的登记表和实验清单记录新路径；
数据内容哈希和实验 ID 保持不变。旧版规划 JSON、notebook 历史运行输出
和数据集内的历史导出元数据保持原样，其中可能仍显示迁移前的路径。

## 13. 后续调整：Heuristics 启用 LHS，扩展 ILP 网格

活动配置位于 `config/algorithms.yaml`，现调整为：

| 算法 | 当前策略及范围 | 去重后配置数 |
| --- | --- | ---: |
| Inductive | 原有 0.0～1.0、步长 0.1 的网格 | 11 |
| Heuristics | 三参数联合 LHS，30 个样本，另保留默认配置 | 31 |
| ILP | `alpha` 为 0.0、0.1、0.2、…、1.0 | 11 |
| Alpha | 默认配置 | 1 |
| Split | 默认配置 | 1 |
| 合计 | | 55 |

Heuristics 对 `dependency_threshold`、`and_threshold` 和
`loop_two_threshold` 同时在 `[0, 1]` 范围内采样，使用
`sampling_strategy: lhs`、`sampling_budget: 30`、`random_seed: 42`。
预算和范围可以继续在 YAML 中修改。

ILP 使用网格策略、预算 11，保证包含从 0.0 到 1.0 的全部 11 个指定值。
历史中的 0.25、0.75 配置仍保存在旧版本中，不包含在当前活动网格中。
Heuristics 原有单参数网格也只保留在历史版本中。

目前两个启用数据集共生成 **110 个实验计划**，均为 `planned`。
配置集与清单保存为新版本，旧历史不覆盖；相同具体配置和数据内容对应的
已有实验 ID 保持不变。原有 notebook 和发现执行脚本的历史参数不随本次
规划 YAML 修改。

历史算法 YAML 另外保存在 `tests/fixtures/historical_algorithms.yaml`，
用于持续验证历史配置兼容性。测试同时覆盖当前 LHS、ILP 完整网格和
新配置下三个 Dagster 资产的物化。

## 14. Dagster 执行顺序与并行

三个资产的依赖关系为：

```text
algorithm_configurations ──┐
                           ├── experiment_manifest
dataset_registry ──────────┘
```

`algorithm_configurations` 与 `dataset_registry` 互不依赖。现在显式设置
Dagster 多进程执行器的最大并发数为 2。在 UI 中同时选择三个资产并发起
同一次物化时，前两项可并行执行；两项均成功后才开始 `experiment_manifest`。
任一上游失败时，下游不会继续运行。

资产列表的显示排序不代表执行顺序，可以在资产图和 Run 时间线中查看依赖
与并行工作进程。只选择单个资产时不会自动重新计算全部上游；需要更新完整
计划时，应一起选择三个资产。

独立 CLI 与测试中调用的 `materialize()` 辅助函数采用顺序执行；它们生成
相同的规划结果。多进程测试另外验证了两个上游工作进程均先被派发，且清单
在两个上游成功后才开始。
