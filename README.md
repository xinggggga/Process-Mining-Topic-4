# Process Mining：配置驱动的模型生成与评估

只用两个 YAML 选择执行范围，每次运行重新计算，不根据历史状态跳过。

- `config/datasets.yaml`：数据集路径及 `enabled`。
- `config/algorithms.yaml`：算法、参数、采样方式及 `enabled`。

## 生成模型

```bash
uv sync --locked
uv run python run.py --dry-run
uv run python run.py --workers 2
```

执行范围为所有启用数据集 × 所有启用算法的具体参数配置。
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
最多同时执行 14 个发现任务；不设置单任务处理时间上限，Slurm 整批作业使用 `UNLIMITED`。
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
**不设置评估处理超时**。Krater 评估模式使用 `--time=UNLIMITED`，拒绝 `--timeout` 和 `--time`，
模型生成同样不设置处理时间限制；外部集群管理策略仍由管理员控制。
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
