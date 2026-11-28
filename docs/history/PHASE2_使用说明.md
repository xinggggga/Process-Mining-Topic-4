> 历史版本文档，描述当时的实现，不适用于当前运行入口。
> 当前项目仅通过两个 YAML 与 `run.py` 使用，详见 [当前 README](../../README.md)。

# Phase 2：流程模型生成、历史复用与增量执行

## 1. 当前完成范围

在 Phase 1 的配置、内容哈希、稳定 ID 和不可覆盖 JSON 快照基础上，新增：

- 历史 PNML 审计与人工确认入口；
- 独立的实验执行记录与全部模型注册表；
- 增量模型发现、原子保存、读回校验和字节级去重；
- 跨执行进程的实验锁和资源槽位、真正终止进程组的超时、显式重试和中断恢复；
- Dagster 动态实验分区，以及单实验、重试、批量 Pending 和独立刷新注册表入口。

本阶段没有新增或执行特征提取、Token/Alignment 评估或机器学习，也不按模型质量筛选。

## 2. 文件与目录

| 路径 | 用途 |
| --- | --- |
| `model_generation/store.py` | 原子独占发布、不可覆盖执行记录和文件锁 |
| `model_generation/models.py` | PNML 读取及标识校验、模型内容哈希与导入 |
| `model_generation/legacy.py` | 历史审计、显式人工确认、幂等导入 |
| `model_generation/runner.py` | 增量判定、并发限制、子进程监督、超时、恢复 |
| `model_generation/worker.py` | 独立进程内发现、保存、读回校验与完成记录 |
| `model_generation/registry.py` | 汇总实验历史与所有模型，不执行 Discovery |
| `model_generation/dagster_assets.py` | 新资产、动态分区、生成/重试/刷新作业与 Pending 传感器 |
| `model_generation/__main__.py` | CLI 入口 |
| `model_generation/__init__.py` | 动态分区集合名称 |
| `config/process_generation.yaml` | 超时、并发、种子和批量筛选设置 |
| `scripts/discovery_core.py` | 从既有 BPI 脚本提取的共享 PM4Py 调用，无评估或输出副作用 |
| `scripts/bpi_pipeline.py` | 原 `discover()` 改用共享调用，保留旧参数、保存和可视化接口 |
| `experiment_planning/definitions.py` | 保留三个规划资产，增加两个生成资产与动态分区注册 |
| `tests/test_model_generation.py` | 历史复用、增量、超时、并发、恢复等验收测试 |
| `tests/test_model_generation_dagster.py` | 分区、单实验、暂停/重试、独立刷新及批量传感器测试 |
| `tests/fixtures/phase2_worker.py` | 仅测试使用的受控发现替身 |

`tests/test_dagster_assets.py` 也已适配五资产定义和明确的规划作业。
未引入额外依赖；继续使用现有 uv 环境、PM4Py 2.7.23.12 和 Dagster。
原始数据、旧 notebook、历史模型和指标文件均不覆盖。

默认新产物目录：

```text
model_artifacts/
├── audits/                    # 不可覆盖的 JSON + 中文 Markdown 审计报告
├── legacy_inventory/          # 所有历史模型观察，包括非当前配置和重新计时模型
├── decisions/<candidate_id>/  # 研究人员的人工确认记录
├── legacy_associations/       # 已确认历史模型与实验之间的关联
├── manifests/                 # 执行使用的清单快照
├── attempts/<experiment_id>/  # 每个实验的不可覆盖状态/attempt 记录
├── discovery_calls/           # 每次真正进入 Discovery 调用前的持久化凭证
├── models/                    # model_<PNML字节SHA256>.pnml
├── logs/<experiment_id>/      # 每个 attempt 的独立日志
├── requests/                  # 子进程输入参数
├── staging/                   # 未发布临时文件，不视为完成模型
├── locks/                     # 每实验锁
├── slots/                     # CLI 与 Dagster 共用的并发槽位
├── registry/                  # 实验/模型注册表 JSON 快照
└── verification/              # 真实 Sepsis 发现与零重复调用验证报告
```

## 3. 历史审计结果

本次首次审计共发现 **57 个历史 PNML**，全部可以读取，并含有效的非空 Initial/Final Marking：

| 来源 | 主模型 | 另行重新计时生成的模型 |
| --- | ---: | ---: |
| Sepsis | 28 | 4 |
| BPI 2012 | 25 | 0 |

首份报告中，57 条观察均为 `unverified`。其中 32 条模型观察对应当前
30 个实验候选；重新计时模型单独保留，因此观察数与实验数不同。
另有一些模型只属于旧配置集，仍保存在独立模型清单中。
未发现本次扫描的指标汇总中存在仅指标、无 PNML 的模型；该情况已实现并有测试覆盖。

原因：现有记录缺少完整的发现时 Dataset Content Hash 与实现版本证据。
BPI 的路径、文件大小、mtime 和 PM4Py 版本只作为现有证据记录，不冒充完整来源证明。
重新计时的发现耗时也不补写成原始评估模型的耗时。

首次实际审计文件：

- `model_artifacts/audits/audits_6e534180d823ff06e7138cad54d933aab61096a90f21083a420afa48de7a4745.md`
- 同名 `.json` 含完整参数、候选 ID、来源证据、缺失原因及候选实验 ID。

最终版本报告补充了执行状态字段和数值 Runtime，当前报告为：
`model_artifacts/audits/audits_922633c7af83ed4e2934f41808589f73e739aacf59dc8019b276dcd431d0df27.md`
及同名 JSON。旧报告继续保留。

## 4. 四种来源状态

| 状态 | 含义与默认行为 |
| --- | --- |
| `verified` | 完整来源证据与模型、身份一致，可以自动导入复用 |
| `manually_accepted` | 研究人员确认兼容，可以复用；始终保留独立状态和确认记录 |
| `unverified` | 证据不足且未确认；匹配的当前实验暂停，不自动重算 |
| `incompatible` | 模型、数据、参数或版本存在明确矛盾，不关联为匹配实验的完成结果 |

当前没有自动接受任何真实历史模型。测试中的人工确认都发生在临时测试目录。

人工确认只记录 **accepted_dataset_hash** 和研究人员的兼容性声明。
历史 `historical_dataset_hash`、`historical_implementation_version` 不明时继续为 null，
不会把当前值伪装为历史证据，也不会把人工确认变为 `verified`。

## 5. 历史复用与人工确认方法

在项目根目录执行：

```bash
uv run python -m model_generation audit
```

命令输出本次 JSON、Markdown 报告路径。先阅读 JSON 中某条候选的：

- `candidate_id`、`source_path` 和 `role`；
- `algorithm_id`、`variant`、`hyperparameters`；
- `model_hash`、`historical_dataset_hash`、`historical_implementation_version`；
- `observed_pm4py_version`、`issues` 和 `active_candidate_experiment_ids`。

研究人员确认某个模型可以用于指定数据内容后，再显式执行：

```bash
uv run python -m model_generation accept \
  --audit model_artifacts/audits/<本次报告>.json \
  --candidate-id <完整legacy_ID> \
  --reviewer "研究人员姓名" \
  --reason "确认原始完整日志及发现参数兼容；具体依据……" \
  --dataset-hash sha256:<明确确认的数据文件哈希>
```

不要原样粘贴占位符。当前可用数据的哈希可以在 Phase 1 数据集登记 JSON 中查看，
但是否等同于历史输入，需要研究人员根据掌握的证据作出确认。

随后导入已确认模型并刷新注册表：

```bash
uv run python -m model_generation import-legacy
uv run python -m model_generation registry
```

导入会复制已确认模型到新存储，保持原 PNML 字节和历史文件不变。
相同确认的重复导入不会重复创建完成记录，也不会调用发现算法。

完整的原始来源证据可以通过对应 PNML 旁的 `<模型名>.provenance.json` 提供。
自动验证要求其中明确包含数据集 ID、内容哈希、配置 ID、算法、实际变体、完整参数、
PM4Py 版本、发现实现版本、模型哈希与 `discovery_status: completed`，且检查一致。
此机制用于导入已有的真实证据，不应根据当前文件反向伪造历史证据。

## 6. 实验注册表与模型注册表的区别

实验执行记录位于 `attempts/<experiment_id>/`，管理当前计划及已停用实验的执行历史。
每次执行有独立 attempt ID，状态变化追加保存，旧记录不覆盖。

模型注册表位于 `registry/`，其中：

- `experiments`：实验状态及是否属于当前活动清单；
- `models`：按 PNML 字节哈希分组的所有模型与关联；
- `legacy_candidates`：所有历史观察及确认状态；
- `metrics_only`：仅指标来源；
- `counts`：各状态、复用、新生成、人工确认、重复模型及调用数量。

`reused` / `newly_generated` 统计当前完成实验；`reused_legacy_models` /
`newly_generated_models` 统计全部可用的唯一模型，包括非当前配置的历史模型。
`unverified` 是当前暂停实验数，`unverified_legacy` 是待确认历史模型观察数，两者不必相同。

Model ID 与 Experiment ID 分开。多个实验或重新计时观察可以关联相同 Model ID。
未出现在当前配置集的模型在确认后仍可标记 `usable: true`，即使没有匹配的当前实验。
没有匹配的完整身份时，不会人为制造 Experiment ID 关联。

字节完全一致才合并模型身份。PM4Py PNML 可能包含随机 UUID，因此两个结构等价的模型
仍可能有不同字节和 Model ID；本版不实现图同构或行为等价判断，也不根据节点数量去重。

## 7. 增量执行与手动重试

运行明确指定的单个实验：

```bash
uv run python -m model_generation run --experiment-id <完整exp_ID>
```

按持久化状态执行 Pending 实验：

```bash
uv run python -m model_generation run --pending
```

默认批量筛选仅包括 Sepsis；BPI 不会因执行该默认命令而启动。
待执行筛选包括尚未执行及已确认中断可恢复的实验，不包含 completed、failed、timeout、
invalid、stale、unverified。CLI 要求显式选择 ID 或 `--pending`，不隐式启动全量。

手动重试失败、超时或 invalid：

```bash
uv run python -m model_generation run --experiment-id <完整exp_ID> --retry-failed
```

对缺失或损坏模型重新生成：

```bash
uv run python -m model_generation run --experiment-id <完整exp_ID> --regenerate-stale
```

强制重算必须指定实验 ID：

```bash
uv run python -m model_generation run --experiment-id <完整exp_ID> --force
```

`--force` 也可用于研究人员明确决定重算的 unverified 实验，旧候选不会被删除或自动接受。
若托管模型路径遭到篡改，恢复结果写到 `models/recovered/` 新路径，保留损坏文件以供排查。

每次缓存命中都会检查完整实验身份、当前数据内容、模型哈希以及 PNML 可读性。
增加数据或参数只运行新增身份；停用配置保留原记录和模型。

## 8. 超时、并发与恢复

`config/process_generation.yaml` 当前默认值：

```yaml
schema_version: 1
discovery_timeout_seconds: 120
max_parallel_workers: 2
automatic_retries: 0
random_seed: 42
batch_dataset_ids: [sepsis_cases]
max_batch_size: 2
```

超时涵盖发现子进程的启动、日志读取、发现和保存全过程；发现 Runtime 单独计时，
Split 的转换时间另行记录。超时会终止整个进程组，包括同组求解器子进程，
并等待进程结束。独立 worker 自身还有截止时间保护，以应对监督进程突然退出。

不同 CLI、Dagster Run 使用相同存储目录的实验锁与槽位锁，防止重复执行并限制并发。
槽位与实验锁由 worker 继承，父进程突然退出不会立即允许第二个任务重复启动。
worker 在退出前自行提交终态。恢复还核对主机、PID、系统启动 ID 和进程开始标识。

这是面向当前 Linux 本机或同主机多进程的实现，不是分布式调度器。并发上限应在已有
任务结束后修改；不要让同一存储同时使用不一致的并发配置。远程主机的在途记录会保守暂停。

设置固定 Python/NumPy 随机种子及单线程数值库环境，并记录运行环境与求解器。
当前五种公开发现接口没有可配置的独立算法随机种子；LHS 种子仍属于 Phase 1 采样配置。
版本、依赖和执行种子保持一致有助于复现，但不承诺 PNML 字节相同；修改执行种子后，
如需比较新结果应明确使用 force，未来支持随机参数的适配器必须将其纳入配置身份。

## 9. Dagster UI 使用方法

建议为 Dagster 设置固定、持久的本地目录，避免服务重启后丢失动态分区和 UI 运行历史：

```bash
mkdir -p .dagster
export DAGSTER_HOME="$PWD/.dagster"
uv run dagster dev -m experiment_planning.definitions
```

打开 <http://localhost:3000>。现在共有五个资产：

```text
algorithm_configurations ──┐
                           ├── experiment_manifest
dataset_registry ──────────┘            │
                                       ▼
                         process_models[experiment_id]
                                       │
                                       ▼
                           process_model_registry
```

1. 先运行 **`plan_experiments`** 作业，或只选择三个 Phase 1 资产物化。
   这会登记当前 Experiment ID 动态分区，不启动 Discovery。
2. 打开 `process_models` 的分区页面，选择单个实验，物化；或者打开
   **`generate_process_models`** 作业，在 Launchpad 选择一个分区执行。
3. 对失败分区使用 **`retry_process_models`** 作业，选择同一分区。
   该作业显式设置 `retry_failed: true`。
4. stale 模型的再生成需在 Launchpad 中设置 `regenerate_stale: true`；
   强制重算需显式设置 `force: true`。普通物化不会自动执行这些操作。
5. 独立刷新总表时，只运行 **`refresh_model_registry`** 作业，或只物化
   `process_model_registry`。它不运行任何上游 Discovery。

批量入口为 **`pending_experiments_sensor`**，初始为 **STOPPED**。
可以先在 UI 测试传感器，检查将发起的分区，再按需启用；默认每轮最多提交
2 个 Pending Sepsis 实验。传感器会持续补充符合条件的 Pending 任务，
因此不要为了查看状态而直接启用它。BPI 需先明确调整批量筛选配置。

分区的 Dagster 物化成功表示模型可用，但生成、复用和人工确认状态以输出元数据及
持久化记录为准。对于 unverified 或失败状态，分区 Run 会明确报错/暂停，不会伪装成
成功物化；注册表仍提供实际业务状态。历史分区保留，已停用实验默认不再调度。

修改路径可使用 `PROCESS_MINING_MODEL_ARTIFACT_DIR`；CLI 对应全局参数为
`--store`，还有 `--root` 和 `--manifest`。全局参数放在子命令之前，例如：

```bash
uv run python -m model_generation --store /tmp/my-model-check audit
```

`--manifest` / Launchpad 的 `manifest_path` 是显式选择执行快照；通常应先重新
生成 Phase 1 清单再运行，不要误选停用配置所在的旧快照。

## 10. 如何确认没有重复计算

- CLI `run` 输出 `actual_discovery_calls`，缓存命中返回 `action: skipped_completed`。
- `discovery_calls/<attempt_id>.json` 只在即将实际调用算法时创建，不因缓存命中新增。
- 每个成功模型都有路径、SHA-256、算法完整参数、版本和读回验证。
- `attempts/<experiment_id>/` 保留执行历史；重复命中不会创建新的发现 attempt。
- Dagster 的 `process_models` 元数据包含 action、状态、来源、attempt、Runtime、模型和日志路径。

本次两个真实 Sepsis Heuristics LHS 配置的验证结果：

| 执行 | 真实 Discovery 调用数 | 结果 |
| --- | ---: | --- |
| 首次明确运行两个实验 | 2 | 两个模型均完成、保存并读回验证 |
| 再次明确运行相同两个实验 | **0** | 两次均为 `skipped_completed` |

发现耗时分别约 0.159 秒、0.141 秒，不含子进程启动和 XES 读取时间。
完整凭证：`model_artifacts/verification/verification_bf9e0ed2d8814e147586e49cc4f7f8a06f09ba355fabc54c793e6e7732e49d06.json`。
未运行全部 110 个实验，也没有批量运行 BPI 2012。

自动化测试执行命令：

```bash
uv run pytest -q
```

测试使用临时小日志和可控发现替身验证增量、并发和超时；Dagster 手动重试测试
另外对极小合成日志执行一次真实 Alpha 发现，不接触 BPI。

最终完整测试结果：**79 passed，1 warning，耗时约 115.48 秒**。
唯一 warning 是 PM4Py 提示可选的 `r4pm` 加速依赖未安装，不影响 PNML 校验或测试通过。

覆盖的关键场景包括：

- 完整来源证据自动复用、人工确认保持独立状态、未确认暂停、矛盾证据拒绝接受；
- 重复导入幂等，非当前配置及重新计时模型保留，只有指标的记录不覆盖；
- 同一清单第二次实际调用为 0，新增配置/数据集只执行增量；
- 文件缺失/损坏及记录身份不一致识别为 stale，数据变更不错误复用；
- failed/timeout/invalid 不自动重试，显式重试和 force 保留历史；
- 相同实验并发只调用一次，不同 Engine 共享最大并发槽位；
- 超时终止 worker 和同组子进程，监督父进程被强制结束后 worker 锁仍有效并可提交完成；
- 无效 Initial Marking 不会发布为完成模型；
- 停用配置保留记录，独立刷新 Registry 不调用 Discovery；
- 五资产可加载、动态分区、单实验、手动重试及真实 daemon 路径的 sensor tick。

另已通过临时 Dagster Web UI 的 HTTP/GraphQL 端到端检查：HTTP 200，
加载五个资产和 110 个动态分区；`plan_experiments`、单个已完成分区的
`generate_process_models`、`refresh_model_registry` 均为 `SUCCESS`，
该次 UI 检查的真实 Discovery 调用增量为 **0**。完整凭证为：
`model_artifacts/verification/verification_70acb821ea805ef38afc6dccf2d7a940639a2d4055ec174d2e429ee7b9cca1b7.json`。

实际项目当前状态为：110 个活动实验中，**2 个 completed（newly_generated）、
78 个 planned、30 个 unverified**；57 条历史模型观察仍待研究人员确认。
真实数据中没有创建 BPI 的新 attempt，也没有自动创建人工确认决策。

## 11. 当前限制

- 真实历史模型仍需你逐项或按研究依据明确确认；系统不会替你作研究来源判断。
- 模型去重仅限 PNML 字节完全相同，不识别结构/行为等价。
- 单个 worker 独立读取 XES，没有引入跨实验共享内存或日志缓存基础设施。
- 注册表通过扫描本地 JSON 生成快照，适用于当前规模，暂无数据库索引与自动清理。
- 对未知文件来源、损坏元数据或不支持命名的历史模型，报告会保留问题，必要时需补充适配。
- 若机器仍出现 `inotify watch limit reached`，属于既有系统监听额度问题，需要释放监听
  或由管理员调整；本阶段没有修改系统参数。
