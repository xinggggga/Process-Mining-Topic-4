# Process Mining：配置驱动的模型生成与评估

只用两个 YAML 选择执行范围，每次运行重新计算，不根据历史状态跳过。

- `config/datasets.yaml`：数据集路径及 `enabled`。
- `config/algorithms.yaml`：算法、参数、采样方式及 `enabled`。

## 生成模型

```bash
uv sync --locked
uv run python run.py --dry-run
uv run python run.py --workers 8
```

执行范围为所有启用数据集 × 所有启用算法的具体参数配置。
生成任务使用两个独立队列：**ILP 固定并发 1，其他算法合计默认并发 8**，总计最多 9 个任务。
`--workers N` 调整非 ILP 算法的合计并发，ILP 始终最多 1 个；慢 ILP 不会占用其他算法的工作队列。
实际并发上限会写入 `run_info.json` 的 `execution_config.worker_limits`。
`split: train/test` 是说明字段，不控制是否执行。
默认生成独立目录 `model_artifacts/run_<ID>/`，也可用 `--output 路径` 指定。
不同运行使用独立目录，避免相同可读文件名覆盖以前的实验。
显式复用同一个输出目录时，同名模型和记录将更新，不按旧结果跳过。

每个实验目录只保留：

```text
一次实验/
├── models/
│   ├── sepsis_cases/
│   │   ├── inductive__IMf__fallthroughs-false__noise-0.1.pnml
│   │   ├── ilp__classic__alpha-0.5.pnml
│   │   └── heuristics__classic__and-0.65__dependency-0.5__loop2-0.5.pnml
│   └── road_traffic_fines/
│       └── ...
└── records/
    ├── results.csv
    └── run_info.json
```

PNML 包含 Petri Net 及初始、终止 marking。
文件名由算法、variant、参数组成，按数据集分目录。
参数保留完整数值；很长的文件名才会缩短并添加区别后缀，完整参数始终在记录中。
同一个模型即使由不同配置生成，也分别使用对应配置的可读名称。

`results.csv` 按数据集、算法、参数排序，每行一个组合：

| 字段 | 内容 |
| --- | --- |
| `dataset`、`algorithm`、`variant`、`parameters` | 数据集、算法和完整参数 |
| `model_file` | 相对本次实验目录的模型路径 |
| `discovery_runtime_seconds` | 算法发现耗时；Split Miner 不含后续转换 |
| `conversion_runtime_seconds` | Split Miner 的 BPMN 转 Petri Net，其余为 0 |
| `total_runtime_seconds` | 工作进程内部总耗时，包括初始化、校验、加载及保存 |
| `worker_process_runtime_seconds` | 父进程观察的进程执行及清理耗时，不含并发排队 |
| `status`、`error` | 成功、失败、超时等状态及错误 |
| `dataset_hash`、`model_hash` | 输入和模型内容 SHA-256 |

`run_info.json` 保存一次公共信息：运行日期、节点、CPU、内存、CPU 亲和性、负载、
Slurm/cgroup 资源、并发数、线程限制、随机种子、Python/PM4Py 等版本和两个 YAML 快照。
生成任务的 `discovery_timeout_seconds` 记录为 `null`，工作进程请求不包含 deadline。
同时保存每行的精确机器可读信息，供后续评估自动匹配。
主机总核心和内存不是独占配额，应结合 Slurm、亲和性和 cgroup 判断。
所有 runtime 单位为秒，均为经过时间；并行任务耗时之和不等于整批耗时。

运行时 `records/.work-*` 是临时进程文件，正常结束后自动清理。
模型和公开记录随任务完成更新；强制杀死进程时可能留下临时目录。
日常运行不扫描旧模型，不生成历史审计，也不再额外写 `planning_artifacts/`。

## 在 Krater 上提交

```bash
# 仅检查配置和 Slurm 调度资格
bash scripts/submit_krater.sh --test-only

# 正式生成模型
bash scripts/submit_krater.sh

# 指定节点和并发数
bash scripts/submit_krater.sh --node krater32 --workers 8
```

默认申请 `krater35`、14 个 Slurm CPU、独占 Slurm 节点分配、整节点内存；
ILP 最多同时执行 1 个任务，其他算法合计最多 8 个，总计最多 9 个；不设置单任务处理时间上限，Slurm 整批作业使用 `UNLIMITED`。
独占 Slurm 分配不保证没有交互用户或系统后台进程。
模型生成结果在 `model_artifacts/slurm-<JOBID>/models/` 与 `records/`。
作业级日志在 `slurm_logs/model-generation-<JOBID>.out` 和 `.err`。

脚本提交前校验两个 YAML，作业启动时重新读取它们；排队期间修改配置会影响执行。
使用共享目录中的 `.venv/bin/python`，不在计算节点安装依赖。

## 四项 fitness / precision 评估

```bash
# 指定已有模型生成目录，先预览
uv run python evaluate.py --models model_artifacts/slurm-234748 --dry-run

# 本地计算
uv run python evaluate.py --models model_artifacts/slurm-234748 --workers 2

# 在 Krater 上计算
bash scripts/submit_krater.sh --evaluate model_artifacts/slurm-234748 --test-only
bash scripts/submit_krater.sh --evaluate model_artifacts/slurm-234748
```

**评估直接更新同一实验目录中的 `records/results.csv` 和 `records/run_info.json`。**
不另建评估结果文件夹；模型保持原来的可读路径。
如需保留上一轮评估，可以用 `--output 新目录`，会复制对应模型并写新的两目录结果。

CSV 增加以下四组列，每组包含指标值、`_runtime_seconds`、`_status`、`_error`：

| 指标 | 定义 |
| --- | --- |
| `alignment_fitness` | State-equation A* alignments 的 `log_fitness` |
| `alignment_precision` | PM4Py Align-ETConformance |
| `token_fitness` | token replay 的 `log_fitness` |
| `token_precision` | token-based ETConformance |

四项分别在独立子进程计算；`--workers` 控制同时执行的指标任务数。
评估默认不限制处理时间，可以用 `--metric-timeout 600` 为每个指标进程设置 10 分钟上限（含初始化和加载）。
到时终止该进程组，指标值留空、状态记为 `timeout`，保存实际耗时并继续其他任务。
有计算开始标记时 `runtime` 是已执行的指标计算时间；加载阶段就超时则指标 runtime 留空，总耗时另记。
超时不是分数 0，也不会把 600 秒冒充已完成的指标耗时。
Krater 整批作业仍使用 `--time=UNLIMITED`，模型生成仍不限制处理时间。
外部集群管理策略仍由管理员控制。
PM4Py 内部额外线程并行关闭，BLAS/OMP 线程上限为 1。

每项完成后更新公开记录，临时工作文件自动清理。
单项原始聚合、加载时间、总耗时、硬件及错误详情保留在 `run_info.json` 的对应行中。
指标 runtime 包含指标函数和适用性检查，不含日志/模型加载、哈希校验和写文件。
每项计算前后验证输入和模型哈希。部分 trace 缺失时不生成完整 fitness 标签。
某项失败时保留空值、错误及已耗时间，其他项继续。

评估仍按当前两个 YAML 选择组合，再匹配指定目录里的生成记录。
缺失或生成失败的模型明确记录为 `model_unavailable`；不静默删除该行。
请等生成作业结束后再评估，不要同时向同一个实验目录运行多个生成/评估命令。
重复评估会重新计算全部选中项并更新同一张表，不根据旧分数跳过。

fitness 的 `log_fitness`、平均 trace fitness、拟合 trace 比例是不同定义。
JSON 同时保留库的原始聚合。token 计数聚合对模型未覆盖的活动可能仍得到 `log_fitness=1`，
即使 trace 被标为不拟合；本项目保留 PM4Py 指标原定义，不人为修改标签。

评估 Slurm 日志在 `slurm_logs/model-evaluation-<JOBID>.out` 和 `.err`。

## 整理旧结果

对已经结束且尚未评估的旧格式生成结果：

```bash
uv run python scripts/simplify_results.py model_artifacts/slurm-234748
```

迁移会先复制可读模型、校验哈希并保存记录，再删除旧的散落 JSON 和进程目录。
模型字节、runtime、硬件及失败记录保留，不重新计算。
脚本拒绝迁移仍有运行/计划任务的结果；已有旧格式评估目录时保留原状并明确报错。

## 状态与测试

```bash
squeue -u "$USER"
tail -f slurm_logs/model-generation-JOBID.out
scancel JOBID
uv run pytest -q
```

Dagster 代码、配置与依赖已移除。旧研究脚本保留，`docs/history/` 不代表当前入口。
PM4Py 固定为 2.7.23.12。ML 特征提取与模型训练尚未包含在这些入口中。

只计算旧记录中已生成完成的模型，可明确添加 `--available-only`：

```bash
bash scripts/submit_krater.sh --evaluate model_artifacts/slurm-234854 \
  --available-only --node krater03 --workers 4 \
  --output model_artifacts/evaluation-234854-krater03
```

此选项只取当前 YAML 范围与已完成模型的交集，避免为尚未生成的组合产生大量空评估行。
不添加时仍保留缺失模型的明确状态。独立输出目录保留旧模型及其记录。

## 每小时检查和重启后恢复

当前生成任务与四指标评估已登记在 `recovery/targets.json`。
系统 cron 在监控主机每小时整点运行 `scripts/recovery_watchdog.py`，
不依赖 SSH 会话或当前聊天窗口；监控主机离线期间无法检查，恢复在线后继续按小时执行。
监控日志在 `slurm_logs/recovery-watchdog.log`。

- Slurm 中仍在运行或排队：不干预，也不因耗时长而终止。
- 节点故障等原因导致作业退出且仍有未完成工作：使用原节点、原输出目录和原并发设置重新提交。
- 若 Slurm 已自动 requeue，监控不会再次提交；Python 入口识别 `SLURM_RESTART_COUNT` 并自动恢复。
- 用户或管理员明确取消作业：停止自动恢复，避免撤销手动取消的意图。
- 全部任务已处理完成：停用该目标。明确的算法错误、alignment 不适用等保留原状态，不反复重试。
- 连续三次恢复都没有取得新进展：暂停提交，状态标为 `needs_attention_after_repeated_failures`。

恢复使用原记录中的任务清单，而不是读取后来改动的 YAML 扩大运行范围。
完成模型会校验文件和哈希并保留原耗时；指标保留已完成分数及耗时。
尚未合并进公开表的工作进程终态记录也会被读取。
中断的单个算法/指标从头重新计算，不支持恢复 ILP 求解器内部状态。
重启后的硬件和运行设置另存为恢复历史，不将其冒充原任务的运行条件。
普通运行未加 `--resume` 时仍按配置全部重新计算。

可手动预览或恢复，但不要对还在运行的输出目录启动第二个计算：

```bash
# 只读检查当前监控状态
uv run python scripts/recovery_watchdog.py --dry-run

# 手动恢复生成（先确认原作业已经退出）
bash scripts/submit_krater.sh --resume --output model_artifacts/slurm-234947

# 手动恢复评估（先确认原作业已经退出）
bash scripts/submit_krater.sh --resume --evaluate model_artifacts/slurm-234854 \
  --available-only --node krater03 --workers 4 \
  --output model_artifacts/evaluation-234854-krater03
```

手动提交的新任务不会自动加入现有监控目标，需登记其作业 ID、输出和资源设置。
当前两个目标在自动恢复后会自行更新作业 ID，并保留提交历史。
监控使用共享文件锁和 Slurm recovery tag 避免重复提交；调度器查询失败时不会盲目补交任务。
节点暂时不可用时恢复作业会等待原节点，不自动换硬件。

安装或更新本项目的 cron 条目（保留其他 cron 任务）：

```bash
uv run python scripts/install_recovery_cron.py --dry-run
uv run python scripts/install_recovery_cron.py
crontab -l
```

## 一条命令查看进度

在项目根目录执行（只读，不会重跑或停止任务）：

```bash
.venv/bin/python scripts/check_progress.py

# 每 60 秒自动刷新；Ctrl+C 只退出查看，不会停止 Slurm 作业
watch -n 60 '.venv/bin/python scripts/check_progress.py'
```

脚本读取当前监控目标，并额外显示 40 分钟评估任务（job 235985）的进度，包含 Slurm 状态、成功/运行记录/等待/报错数量，以及完整四指标模型数。
40 分钟任务仅加入进度展示，不启用自动恢复。
只采纳当前运行 ID 的活动标记，避免把重启前的临时记录重复计入运行数量。
计算是否仍在执行以 Slurm 状态为准；节点故障后尚未恢复时，旧检查点的运行标记可能暂时存在。

## 汇总现有模型并复用旧指标，逐项限时评估

准备到全新目录，原结果不改动；同参数多版本模型优先使用已有成功指标的那一份。
复用按实验 ID、日志哈希和**精确 PNML 哈希**匹配，不把旧分数配给另一个模型：

```bash
uv run python scripts/prepare_evaluation.py \
  --models model_artifacts/slurm-234854 model_artifacts/slurm-234947 \
  --evaluations model_artifacts/evaluation-234854-krater03 \
  --output model_artifacts/evaluation-existing-10min-20261129

bash scripts/submit_krater.sh --resume \
  --evaluate model_artifacts/slurm-234947 --available-only \
  --output model_artifacts/evaluation-existing-10min-20261129 \
  --node krater03 --workers 4 --metric-timeout 600
```

新目录中已完成的分数、原 runtime 和明确报错会保留；只执行剩余指标。
每个指标算到进程总耗时上限即跳过，不影响其他指标。
恢复也跳过 `timeout` 状态，避免每小时自动重试相同超时；监控目标需保留 `metric_timeout_seconds: 600`。

## Event Log 特征提取

```bash
# 对 datasets.yaml 中所有 enabled 数据集提取，与模型生成和评估独立
uv run python extract_features.py

# 只选择某个启用日志；--dataset 可重复
uv run python extract_features.py --dataset sepsis_cases
```

默认输出 `feature_artifacts/results.csv`、`results.json` 和 `cache/`。
`--datasets` 可指定配置，`--output` 可指定结果及缓存目录。
每行对应一个日志，包含八个基础特征以及四个额外的 Trace 多样性特征，再加五个 DFG 特征，合计 **17 个独立特征**；
`variant_ratio` 在两个特征组中复用同一个值。

| Feature | Definition |
| --- | --- |
| `num_traces` | Trace 数量 N，包含长度为 0 的 Trace |
| `num_events` | Event 数量 E |
| `num_activities` | 不同 Activity 标签数量 |
| `num_variants` | 不同有序 Activity Sequence 数量 K |
| `variant_ratio` | K / N |
| `trace_length_mean` | E / N |
| `trace_length_min` | 最短 Trace 长度 |
| `trace_length_max` | 最长 Trace 长度 |
| `top_variant_share` | max(f_i) / N |
| `top_5pct_variants_share` | 降序频率前 int(K × 0.05) 项之和 / N |
| `top_10pct_variants_share` | 降序频率前 int(K × 0.10) 项之和 / N |
| `trace_entropy` | −Σ (f_i / N) log₂(f_i / N)，单位 bits |
| `dfg_num_edges` | 不同有向直接跟随关系数量 M，包含自环 |
| `dfg_density` | M / A²，A 为所有不同 Activity 数量，包含自环的可能位置 |
| `dfg_avg_degree` | 2M / A，无权入度与出度之和的平均值 |
| `dfg_max_degree` | 最大无权入度与出度之和 |
| `dfg_edge_entropy` | −Σ (w_e / W) log₂(w_e / W)，W 为关系出现总次数，单位 bits |

Activity 默认取 `concept:name`，可通过 `--activity-key` 修改。
读取 XES 时保留文件中的事件顺序，不按时间戳重新排序，不合并生命周期标签。
全局 Event 默认值有效；缺失 Activity 且没有默认值时记录失败。
所有特征共享一次日志遍历，同时统计 Variant 和 DFG 频率分布，流式解析避免加载整个 XML 树。
Top 比例严格向下取整，不强制至少选择一个 Variant，因此 K < 20 时 Top 5% 为 0，K < 10 时 Top 10% 为 0。
零 Trace 的日志记录 `failed` 和错误信息，不产生有效缓存；包含空 Trace 的非空日志正常计算。
单个日志失败后仍继续处理其他日志，最终命令返回非零状态。

`extraction_runtime_seconds` 是首次提取时整组特征的共享耗时，包括 XES 解析、Variant 统计、
DFG 统计、排序及特征计算，不包括内容哈希、等待锁或写盘；不将此共享耗时重复当成每个特征的独立耗时。
`request_runtime_seconds` 记录本次调用（包括缓存检查）的耗时，`cache_reused` 标记是否复用。
JSON 同时保存 Feature Definition、Reference、提取时间、版本、Activity key 和输入 SHA-256。

相同输入内容、提取版本、Activity key 与事件顺序规则只提取一次；不同数据集 ID 指向相同内容也复用。
重复执行应使用相同 `--output`。缓存使用文件锁防止并发重复提取，采用原子写入，
只复用校验完整性及元数据通过的成功记录。输入变化、版本变化、缓存缺失或损坏时重新提取；
命中缓存时保留原始提取时间与耗时。每完成一个日志便更新汇总结果，中断后重跑可复用已完成日志。
汇总只展示本次选中的数据集，历史成功缓存仍保留。

参考文献（公式与取整规则遵循本项目任务定义）：

- [Using Meta-learning to Recommend Process Discovery Methods (2021)](https://arxiv.org/abs/2103.12874)
- [ProReco: A Process Discovery Recommender System (2024)](https://doi.org/10.1007/978-3-031-61000-4_11)

DFG 仅统计同一 Trace 内相邻事件 `(activity_i, activity_{i+1})`，不连接不同 Trace，
不加入人工起点或终点。节点包含仅出现在单事件 Trace 中的孤立 Activity。
密度及度数使用不同边的数量，不按出现频率加权；边熵使用出现次数归一化后的概率。
DFG 按本项目明确约定处理自环：密度分母为 A²，自环对入度加出度贡献 2。
没有 Activity 时密度及度数为 0；没有直接跟随关系时边熵为 0。
`event_log_features.extract_dfg_features(activities, edge_frequencies)` 负责五个 DFG 特征，
由 `extract_features(traces)` 使用同次遍历收集的统计量调用。
提取器版本已升级为 2，旧版缺少 DFG 的缓存不会作为完整结果复用。

## 不重复 Process Model 的结构特征

基于已完成的结构查重报告，每个 `structural_group` 只选清单中第一份 PNML 计算一次。
原模型和生成/评估记录不改动；输出使用全新目录，已有结果不覆盖。

```bash
.venv/bin/python extract_model_features.py \
  --audit model_artifacts/duplicate-audit-433-20261129 \
  --output feature_artifacts/process_models-409-20261129
```

当前查重报告包含 433 个配置、409 个不同结构；提取结果为：

- `results.csv`：每个不同结构一行，包含 22 项特征及代表模型的路径、哈希、配置和组大小。
- `model_mapping.csv`：全部 433 个模型及其 `structural_group`、代表模型路径；可按组关联特征。
- `results.json`：同一特征表及逐项定义、计算约定、来源、提取时间、软件提取器版本和耗时。

| 类别 | 特征 |
| --- | --- |
| Size | `num_places`, `num_transitions`, `num_arcs`, `num_nodes` |
| Activity | `num_visible_transitions`, `num_silent_transitions`, `num_unique_labels`, `silent_transition_ratio`, `duplicate_label_ratio` |
| Connectivity | `model_density`, `connectivity_coefficient`, `avg_in_degree`, `max_in_degree`, `avg_out_degree`, `max_out_degree` |
| Branching | `num_place_splits`, `num_place_joins`, `num_transition_splits`, `num_transition_joins` |
| Complexity | `extended_cardoso` |
| Loop | `cyclic_node_ratio`, `num_cyclic_scc` |

可见变迁指 `label is not None`，重复标签比例为 `(可见变迁数 - 不同可见标签数) / 可见变迁数`。
密度为 `Arcs / (2 × Places × Transitions)`；度数按弧条数计，不按弧权重累加，包含孤立节点。
因此 `connectivity_coefficient`、`avg_in_degree`、`avg_out_degree` 按定义相等，仍分别保留用户要求的列。
比值分母为 0 时取 0，空集合的最大度数为 0。

`extended_cardoso` 遵循 [Lassen 与 van der Aalst 的 Definition 13](https://www.vdaalst.rwth-aachen.de/publications/p497.pdf)：
对每个 Place，取其直接后继 Transitions 各自输出的 Place 集合，统计这些集合的不同值数量，再对全部 Places 求和。
同一 Place 的多个后继 Transitions 若具有相同输出集合，只贡献一次；线性路径上的 Place 也参与求和。
集合忽略弧重数和权重；没有后继 Transition 的 Place 贡献 0，后继 Transition 的空输出集合贡献 1。

环特征在原始 Place–Transition 有向图上通过 SCC 计算，包含非连通、不可达节点；
多节点 SCC 或带自环的单节点 SCC 视为包含循环，不构造 marking 可达图。
初始/终止 marking 不进入这 22 项结构特征。

每行 `extraction_runtime_seconds` 是全部特征的共享计算耗时，不含 PNML 加载、哈希验证及写盘；
PNML 加载另记 `model_load_runtime_seconds`，不将共享耗时重复记为各个特征的独立耗时。
运行前后验证审计清单和全部模型哈希；不匹配则拒绝发布结果，需要先重新查重。
