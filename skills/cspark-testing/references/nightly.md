# cspark nightly、单轮 TPC-DS 与选定 SQL trace

在当前 cspark checkout 工作。先读仓库 [AGENTS.md](../../../AGENTS.md) 和 [nightly owner](../../../docs/testing/runner.md#nightly-测试与显式归档)，涉及证据复用或产物清理时读[测试规则](../../../docs/testing/README.md)。命令模式、站点、规模、轮次、认证、报告口径和清理合同由 owner 与配置维护；不复制站点信息或凭据，不另写驱动。

## 判断本次操作

| 用户意图 | 执行边界 |
|---|---|
| 讨论流程、设计 skill、解释历史报告 | 只读；不因加载 skill 而预检远端或启动任务 |
| 检查能否运行 | 预览选择并按授权预检；远端预检会连接远端。用户要求离线时只检查本地资料，明确远端未核验 |
| 只跑 cspark 99 SQL 一次、无预热，用历史 Spark 比较 | 选择单轮专项；不启动 Spark，不把单轮结果归入完整 nightly 趋势 |
| 采集选定 TPC-DS SQL 的 RPC trace | 走 [runner 的 trace 专项](../../../docs/testing/runner.md#选定-sql-的-rpc-trace-诊断)，只运行选定 SQL 及同文件 DuckDB oracle |
| 运行 nightly | 先核验匹配制品；按当前 owner 完成必要准备与构建后完整执行；归档另行授权 |
| 准备／构建 nightly | 显式准备制品；仅准备请求不自动启动 SQL |
| 保存／保留／归档结果 | 确认指定的是哪次报告，核对后走独立归档入口；不重新测试 |

沿用会话内已明确的授权，不重复确认。运行 nightly 包含该次测试必要的环境准备与构建；先核验已登记制品，按当前 owner 复用或准备，不使用任意旧制品替代。用户要求只预检、只测试、不构建或指定准备目录时遵从该范围；制品不合格则报告，不自动替换。真实失败后的修复、重建或重跑按用户范围与已有授权判断，不自动进入无限修复循环。

## 选择共享或性能独占

普通功能、正确性、稳定性和修复验证默认共享，使用原命令，不加 `--nightly-exclusive`。请求“跑 nightly”、单轮对照、采集 trace、查看执行耗时，或加载性能 skill，本身不意味着要独占。不要根据 SQL 名称或报告中有性能表格自行升级为独占。

只有本次请求或已确认实验计划明确是性能测试、性能基准、性能对比测量或要求独占时，才给内置 nightly / 单轮 / trace 命令添加 `--nightly-exclusive`；该测试确实需要准备时，准备命令也传同一参数。仅分析历史报告或讨论性能不启动任务。含糊请求沿用默认共享；若必须据测量作性能结论，先说明共享数据的证据限制，再澄清是否开展性能测试。

例如，普通验证用 `python3 scripts/run_tests.py --nightly`；明确做性能测试用 `python3 scripts/run_tests.py --nightly --nightly-exclusive`。这些示例不省略 owner 要求的制品核验、必要准备和只读预检。动态资源分配、等待、独占边界与异常回收只引用 [runner owner](../../../docs/testing/runner.md#nightly-测试与显式归档)，不在 skill 另建调度规则。

报告核对申请模式与实际分配；共享环境耗时仅作参考，不能据此声称稳定性能收益或退化。独占也不自动证明可比，仍需核对硬件、CPU 拓扑、数据、预热和样本；历史 Spark 基线还必须满足既有兼容条件，不为取得比较结果放宽核验。

## 选择完整观测或单轮快照

保留两种独立模式，不用“快一点”自动改写用户要求的完整 nightly：

- **完整 nightly**：当前双引擎，SF10、99 SQL、R0 预热及 R1–R3，适合重新建立同期比较证据。
- **cspark 单轮**：SF10、全部 99 SQL 各执行一次，无独立预热；仍做同文件 DuckDB oracle，Spark 只复用历史原始结果。适合快速查看当前功能与相对历史基线的耗时，不是完整 nightly 或稳定性能验收。一次只测 cspark 不等于跳过 oracle 或删减 SQL。

单轮的唯一流程 owner 是[cspark 单轮专项](../../../docs/testing/runner.md#cspark-单轮专项)。先找用户指定或已有归档的 Spark 基线，说明所选时间、版本和来源；有多个不可替代的候选时再澄清。必须有完整原始证据目录，不能只传归档索引、HTML 或汇总 JSON；仓库中的归档页面不保证包含驱动所需全部原始文件。缺少或不兼容时报告缺项，不重新启动 Spark、不编造比较成绩。

命令示例（`/absolute/previous-nightly-directory` 替换为已核对的完整原始证据目录）：

```bash
python3 scripts/run_tests.py --tpcds-cspark-once --list
python3 scripts/run_tests.py --tpcds-cspark-once --spark-baseline /absolute/previous-nightly-directory --check-only
python3 scripts/run_tests.py --tpcds-cspark-once --spark-baseline /absolute/previous-nightly-directory
```

单轮执行消费当前输入匹配的已登记制品，也可用 `--nightly-prepared` 显式指定；不在单轮命令里隐式构建，不能和 `--nightly`、准备/构建或外部驱动混用。制品缺失先说明需要独立准备；用户限定只测试、不构建时停止并报告，不擅自补建。`--list` 不连接远端，`--check-only` 会连接远端；离线验证 skill 时只读本地实现和情景，不运行远端预检。

基线需要通过数据、资源、SQL 清单及环境兼容检查，并复制所需原始证据与摘要；当前实现的核验阶段见 runner 和报告实现，不能声称只读预检已经验证所有基线比较条件。报告重新比较本轮 cspark、历史 Spark 与 oracle，不沿用旧通过标记。历史 Spark R1–R3 与本轮无独立预热的一次采样存在时间、版本和冷热差异，耗时比值只作历史参考，不能声称同期加速或稳定性能提升。

只重新展示已存在的单轮结果时用 owner 的 `--render-cspark-once ... --spark-baseline ...`，不重新执行 SQL。输出保留本次 `nightly.html`、单轮原始记录和基线来源；单轮不走 `--retain-nightly`，不混入完整观测趋势。完整 nightly 仍按原独立授权归档。

## 执行与跟进

从仓库根目录使用 `python3 scripts/run_tests.py`。根据本次操作选择完整 nightly、99 条单轮或选定 SQL trace，按 [runner](../../../docs/testing/runner.md#nightly-测试与显式归档) 先执行相应 `--list`，再按授权处理独立准备、预检或运行。完整 nightly 遵守固定完整观测合同。时间紧、环境失效或局部修复均不授权缩小规模来冒充 nightly。

启动前说明本次操作、制品与证据范围。工具返回 session/cell 表示仍在运行：保持回合，按工具规则持续等待终态，约每分钟读取状态并在聊天中同步阶段、进度及异常。无新日志不等于完成，也不单独证明挂起；结合状态、进程及现有超时判断。状态文件 heartbeat 不替代聊天跟进。仅用户明确要求脱离跟进时交接。

失败或中断时定位到预检、环境准备、构建、执行、比较或清理阶段，保留本次报告。只处理本次所有权范围内的进程与产物，不接管其他活动运行。

## 读结果与交付

核对本次状态和实际逐 SQL 记录，分别报告执行失败、oracle 差异、缺少比较证据及清理异常。退出码成功不等于 SQL 全部正确；两引擎一致不等于独立 oracle 正确。性能仅按 owner 的正式轮、固定集合及可比条件解释，失败或未验证工作不能作为完成同等工作的速度证据。

交付包含：本次操作与制品范围、实际终态、SQL/比较结论或尚未执行说明、清理情况、剩余阻塞，以及可点击的本次 `nightly.html`（不可用时链接实际状态报告）。在可用时打开报告；历史报告不替代本次证据。明确是否归档；默认不归档，提交与推送另按授权。
