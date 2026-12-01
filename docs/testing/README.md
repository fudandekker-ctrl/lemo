# 测试选择与完整覆盖

本文维护测试架构、开发与集成的验证规则；实际注册和标签以 `CMakeLists.txt`、`cmake/TestLabels.cmake` 及统一入口为准。测试架构按 2026-11-02 本地源码（main `18e1004b` 及测试重整改动）核对，具体制品和运行范围以 runner 报告为准，不据分类声明整仓已通过。改变测试组织不改变产品架构、故障强度或支持范围。

远端打包测试按[三阶段入口](runner.md#nightly-测试与显式归档)依次编译打包、安装部署和执行测试，不增加独立预检；本地测试及工程检查通过 `python3 scripts/run_tests.py`。下文 CTest 命令解释内部选择语义，不作为调用者绕过统一预检的第二入口；并发和只读复用安装也必须通过脚本参数控制。

## 测试架构

### 产品承诺决定测试内容

测试保护[总体架构](../design/README.md)定义的批处理 OLAP SQL 产品及[实际支持范围](../development/capabilities.md)。先确定用户可观察的行为和内部正确性边界，再选择测试层次；不按源码文件数、历史缺陷数或 SQL 条数设覆盖目标。

| 产品承诺 | 必须观察的结果与边界 | 主要责任 |
|---|---|---|
| 查询语义正确 | 完整结果、重复次数、NULL、要求的顺序、公开类型及错误；跨分区计算与单机语义一致 | adapter、规划、Worker；语义基准见第 5 节 |
| 分布式计划合法并可执行 | 固定来源、完整输入域、分布要求、Exchange 和端口匹配；统计未知及可选优化关闭仍有合法保守计划 | 物理规划、Stage/Task、Worker 绑定 |
| 故障不破坏计算与输出选择 | 运行中重试、Worker/输出失效、迟到事件与未知回复遵守身份和 Attempt 选择；拒绝不支持的重启接管 | 调度、Registry、Shuffle、查询服务 |
| 表读取与写入符合各自契约 | 一次执行固定读取上下文；完整选中输出才提交，结果未知按原 operation 核对；回收不删除有效引用 | Catalog、transaction、外部表适配与存储 |
| 正式接口与生命周期可用 | PG 参数、权限、Describe/Portal、批次消费、取消及错误反馈一致；执行完成、消费完成和资源释放分别验证 | frontend、查询/结果服务、Worker |
| 服务运行与诊断可信 | 注册续租、容量接纳、关闭与资源释放符合所属预算；Console/诊断能表达真实状态 | Registry、Worker、结果服务、入口组合与 Console |

未实现目标不作为应当成功的测试要求。master 重启后查询接续、跨表一致快照、端到端统一资源预留和进程 RSS 硬隔离等边界以设计及能力文档为准；已有明确拒绝行为应检查错误和无副作用。表提交恢复与活查询恢复分别验证，不能互相替代。

### 按边界分层

| 层次 | 要回答的问题 | 夹具边界 | 断言与变体归属 |
|---|---|---|---|
| UT：模块契约 | 单个责任模块是否满足其输入、输出、不变量和状态转换？ | 直接调用生产实现，外部依赖用受控输入或窄替身；不隐式启动完整集群。模块自身依赖 DuckDB 时可用固定真实内核 | 合法/非法值、NULL/空输入、身份冲突、状态转换和局部错误的主要变体 |
| IT：真实交接 | 模块通过真实接口组合后是否保持契约？ | 使用生产调用方、被调用方及必要真实 transport/存储；只搭该交接所需组件。进程内组合须说明未覆盖跨进程问题 | 编解码后的语义、端口/布局、真实派发、输出选择、消费、提交及交接失败 |
| E2E：产品行为 | 用户能否经正式入口完成业务并得到正确反馈？ | 正式 PG/服务入口、生产规划与调度、注册 Worker、实际结果或提交读取；不以手工计划绕过被验收的链路 | 有代表性的查询、写入、权限、取消和结果生命周期；验证公开结果及必要的执行路径证据 |

故障、性能/容量、物理多机和外部系统互操作是专项维度，不是第四层。故障状态转换可在 UT 验证，运行中输出补算在 IT 验证，客户端观察失败与后续可用性在 E2E 验证。规模测试说明真实或模拟成员、实际计算负载和资源约束；本机多 Worker 不证明物理多机，模拟对象存储不证明真实服务互操作。

UT/IT/E2E 的划分取决于实际测试边界，不取决于目录、语言、进程数或耗时。测试框架、部署脚本、文档检查归工程保障，按其自身边界验证，不计作 SQL 产品行为覆盖。层次之外分别描述所属行为、故障/容量等专项、依赖环境及资源成本；现有标签不能表达的属性先在场景说明中明确，不假称已有自动选择能力。

### 断言所有权与夹具原则

同一契约的主要变体放在能够充分观察它的最低层，跨层测试保留独有的交接证据。UT 不替代真实交接，IT 不替代正式入口，E2E 也不要求重复底层全部组合。例如聚合的分布证明和非法输入归 UT，跨分区状态传递与最终行袋归 IT，PG 类型/参数到分布式结果的代表场景归 E2E。

每个具名场景应能说明保护哪项承诺、经过哪些生产接口、主要断言及失败边界。语义测试不能只用非空、行数或进程退出码代替完整结果；探活检查可以只验可达性，但不据此声明语义正确。结构断言只保护必要合同，不固定无关 Stage 数量或某个合法优化策略。

夹具只准备场景需要的数据和服务，拥有独立目录、端口、进程及清理责任。故障钩子只能控制被验收的故障边界，不另写执行算法或输出选择权威。兼容场景可共享不可变输入或批量摊薄启动，但需保留状态隔离、具名结果、单场景执行及异常清理；权限、连接、快照和恢复场景不因共享夹具失去前提。当前 resident 专项仍独立启动，批量执行是后续实现事项。

删除测试的依据是产品行为已退役，或有效断言已由相同前提、边界和判错能力的场景承接。相似 SQL、共用 helper、耗时较长或另一层已通过都不是充分依据；不为保留无生产消费者的测试维持第二套实现。性能与资源治理保留真实故障条件和断言，先消除重复准备与计算。

### 现有入口如何承接

现有入口已按实际跨越的生产边界归类；完整名单由 `cmake/TestLabels.cmake` 维护。混合入口按其真实交接归 IT，或按正式产品链路归 E2E，不因其中含值断言而归 UT。混合入口内部按行为逐步拆开；已经拆分的入口与断言归属见下表和夹具职责节，聚合语义、GROUPING、多参数计数兼容、分布式聚合执行，以及窗口/RANGE、标量计算/参数绑定/公开类型、外连接/计算键/多关系 Join、INTERSECT/EXCEPT、排序/截取、查询 Portal/取消、窗口值函数已各有独立 PG 入口；resident 语义入口的逐项归属见[入口说明](runner.md#resident-专项的夹具与公共检查)。

| 目标责任 | 当前入口示例 | 使用与迁移边界 |
|---|---|---|
| 模块契约 | `native_physical_contract`、`native_query_contract`、`task_protocol`、`dataset`、`stage_statistics`、`catalog`、`catalog_gc`、`executor`、`native_plan`、`console_diagnostics` / `console_ui`、`worker_input_budget`、`scheduler_offers` | 识别实际模块边界；codec 往返不证明跨进程兼容，状态机不证明真实故障恢复 |
| 规划与局部/分布式执行交接 | `native_physical_pipeline`、`native_physical_reuse`、`native_physical_adaptive`、`native_physical_optimizations`、`typed_execution`、`worker_execution`、`worker_input_binding`、`worker_output_contract`、`worker_shuffle_contract`、`partitioned_output_types` | 直接计划夹具验对应交接；不声称覆盖 PG 解析绑定。Immediate/Buffered Writer 各有责任，不因 helper 相同删除 |
| 网络、调度与生命周期交接 | `native_fragment_network`、`network_cluster`、`network_concurrent_recovery`、`scheduler_retry`、`cluster_service`、`master_control`、`cluster_registry` | 故障须达到实际运行边界；手工计划不算 SQL E2E，回复丢失不等于 master 重启恢复 |
| 正式入口产品行为 | `pg_resident`、`pg_resident_windows`、`pg_resident_relations`、`pg_resident_values`、`pg_resident_aqe`、`pg_resident_protocol`、`pg_native_query` / `pg_native_query_*`、`pg_native_lifecycle`、`pg_internal`、`pg_native_insert`、`pg_resident_catalog`、`console_resident` | 依据实际场景确认贯通路径；专项执行不等于 resident 全部通过，Console 测试不替代查询语义 |
| 存储/表格式互操作 | `s3_scan`、`s3_write`、`hdfs_scan`、`iceberg_scan`、`external_catalog`、独立 `iceberg_store` / `metadata_runtime` | 标明真实服务、模拟服务或本机 oracle 及使用的生产链路；原生提交确认与普通文件读写分别验收 |
| 环境专项 | `membership_remote`、`scheduler_remote`、`tpcds_remote`、`s3_cancel_remote`，以及 `pg_resident --case tpcds-local` | 显式选择并报告拓扑、规模、配置和逐项产品结果；观测完成不等于业务全部通过 |

### 运行集合与证据边界

运行集合是受影响行为的组合，不是必须逐层爬升的套餐：

| 场合 | 选择原则 | 可声明的证据 |
|---|---|---|
| 局部开发 | 受影响契约的 UT，加实际改变的 IT/E2E；已有等价证据按第 1 节复用 | 精确入口/场景及其行为范围 |
| 跨模块或正式入口验收 | 改变的交接、代表产品路径及相关失败边界的并集 | 已观察到的交接和用户行为，不外推无关专项 |
| 影响无法限定的完整回归 | 无名称过滤的默认 `all`，核对主工程、独立 metadata、辅助项的完整注册 | 默认环境集合；不含必须显式选择的远程检查及手动 case |
| 多机、容量、性能与外部环境验收 | 显式选择专项并满足其环境、负载与结果门槛 | 所测配置与规模；不替代默认功能回归 |

`--suite ut`、`--suite it`、`--suite e2e` 分别选择对应层次，`--suite tooling` 选择工程保障。`--tests` 在所选层次内精确过滤，任一名称不属于该层次即失败；不指定 suite 时默认 all，可跨层选择。旧 core/integration/system 标签及 system suite 已撤销，不将 system 作为 E2E 别名；原入口名称保留，可用 `--tests` 精确选择。`suite: all` 与具体名称过滤可以同时出现，报告必须检查 `selection`、`case`、实际结果和环境，不能仅凭 suite 字段或 runner 退出成功声称全仓或全部 SQL 通过。命令与报告字段由[统一入口说明](runner.md)维护。

层级、工程保障与资源分类已接入注册和统一入口；覆盖补齐、耗时优化及混合入口内部拆分后续逐步处理。测试清理和新增须取得与改动对应的运行证据，分类完成不构成所有产品承诺已有完整覆盖的声明。

## 当前回归证据与待恢复入口

历史记录中的产品名称、引擎字段和路径标签已统一为 Lemo；提交、计时、状态与原始摘要保持原证据含义。归一后的路径标签不表示原部署目录已改名；需要原始拼写和字节时查相应历史 Git 版本。名称整理不构成新制品的运行验证。

<a id="module-decoupling-20261127"></a>
### 八模块接口解耦与构建（2026-11-27）

制品来自基线 `ac9a1eae5` 叠加本轮接口解耦及必要编译修复；源码、依赖和实际制品摘要以 runner 报告为准。先完成解耦及独立静态审查，再通过 `prepare_dev.py` 构建主程序和 PG 前端，通过 runner 独立构建 C++23 metadata 服务，三类构建均通过。仅链接 Master 的 `cluster_membership_server_fixture` 也已实际链接通过。未升级固定依赖；Boost 目录身份补入原回执已检查的输入，旧目录保留，metadata 依赖包首次准备后正常命中。

构建报告：`runs/decoupling-native-build-4/report.json`、`runs/decoupling-metadata-build-3/report.json`；最终验证制品准备报告：`runs/decoupling-verification-prepare-2/report.json`。前序环境输入拒绝和源码编译失败分别保留，不将 runner 在准备阶段的 `environment-failure` 标签误报为机器故障或测试失败。

`runs/decoupling-final-verification/report.json` 的八项选择为 **6 过、2 失败**：模块边界、PG adapter、结果批次、结果游标、metadata runtime 和 documentation 通过；documentation 内部 12 项、194 篇 Markdown，0 errors / 0 review hints。两个真实运行失败保持原断言、规模和超时：

- `native_full_outer_broadcast_nested_loop_join_rdd_execution`：180 秒超时。Stage0 已完成两项选中输出，共 8 行、896 字节；Stage1 进入 running 后没有候选输出发布；两个 attempt 分别到达 60 秒 deadline。日志没有线程栈，也没有最终结果袋通过证据。
- `native_expand_rdd_execution`：在 `compile_expand` 的消费者 Region 结构断言失败，发生在 Worker 启动和网络结果比较之前。原报告未记录三个子条件的实际值，不能据此删减节点数、Format82 body 数或末节点 partition scope 的任一条件。测试编译修复使用公开的接收端计划恢复重证 Expand，恢复未抛异常且不会修改已解码的 const Region，原结构和结果断言均保留。

后续源码修正（未编译、未运行）：`compile_expand` 的 NULL 替换输出改用 fresh ExprId，避免谓词沿错误的子输出身份穿过 Expand；保留三项 Region 条件、袋断言、规模和超时，并加入身份不交叠断言。Full BNLJ NumberBuild 恢复原在外层 `RunFunctionInTransaction` 内调用同样获取连接锁的 ROW_NUMBER binder；固定 DuckDB 2.0.0 的 `ClientContext::LockContext` 使用非递归 mutex。现将 canonical ROW_NUMBER 在外层事务前绑定，事务内仍按完整表达式相等性及原输入/能力条件重证；matched-set 不新增绑定。补同连接及独立连接重复恢复断言源码。此静态缺陷可解释当前阻塞路径，历史超时的实际 PC 未取得；旧失败报告不改为通过，仍需未来获授权后的运行验收。

现有证据不足以将两项失败归因于本轮解耦，也不足以认定是历史问题：原对应测试源码存在编译错误，缺少同代码基线运行对照。历史失败现场及实际路径保留于原报告和诊断记录，当前源码修正仍待运行核验；原制品编译通过不等于运行验收通过。本轮未执行 nightly、全仓或真实多机验收，不把静态审查无 finding 外推为全仓正确。


### 规划职责与旧 EP 读取清理（2026-11-19）

实现检查点为 `d8a7aa4e`。本轮验证沿 LP/PP、必要准备、RDD/EP 和受限 AQE 的实际交接选择，未执行全仓或多机验收。测试夹具修复只补齐心跳中的 Worker 重启身份字段，不改变生产注册、调度或恢复合同，也未放宽超时、数据量或断言。

- 历史验证范围包括必要准备、EP 合同与模块边界，以及补充读取、映射、非等值 AQE、计划服务、共享 Shuffle、统计及任务定义。各次验证分别属于其实际制品，不能合并计作最终全仓通过。
- 补充报告中的 `native_physical_reuse` 超时已在同强度复核中通过（34.6 秒）；超时波动原因仍未确定。`native_physical_skew` 的容量等待在清理前基线也复现，修正测试夹具身份字段丢失后，原场景及新增字段往返断言所在的 `transport_rpc` 均通过。
- `native_join_choice_audit` 的前序 Join Hash 布局复用断言仍失败；`native_analysis` 仍触发普通 Join 单任务闭合的能力拒绝。两项均已在各自变更前基线复现，未在本轮修复，不能据此宣称整体回归通过。下一步分别核对实际布局证明与测试预期、闭合求值域与单任务准入；不通过放宽断言或恢复旧规划路径消除失败。

与远端 `main` 的 `e3246a68` 集成后，EP、Join、排序、聚合、边界、基础 AQE 及模块边界共 7 项通过；全局窗口及有序状态窗口 2 项通过。`native_physical_skew` 此时在规划阶段因 `complete global aggregate would gather input rows into one task` 被拒绝；远端 `e3246a68` 的独立源码快照原样运行也复现同一拒绝。主线新增的聚合完整域校验保持，不把较早制品的 skew 通过外推到合并结果；该入口仍待核对聚合阶段与测试形态，未通过削弱准入消除失败。

### 较早制品的回归记录（2026-11-04 起）

`native_physical_reuse` 在 2026-11-09 的 macOS Debug / 同一 DuckDB 2.0.0 SDK 下，于 `ExchangeRecoveryWorker` 的 `replay stale failures` 路径达到 200 次推进上限，报 `shared recovery did not converge`。区域封套延迟生成候选、恢复原始 master 区域编译三文件的主线 `7a9d5304`、以及候选复验均在同处失败；尚未定位为夹具或产品根因，不认定为本批新增回归，也不记该恢复入口通过。报告分别为 `runs/test-runner/20261109T100243Z-03fc4b36/report.json`、`runs/test-runner/20261109T100409Z-20042e8e/report.json`、`runs/test-runner/20261109T100452Z-1da20101/report.json`。候选其余 11 项所选检查通过；新旧四种完整编码计划指纹一致，不能替代恢复验证。未增加推进上限、跳过故障或修改调度机制。

本节部分历史报告位于未纳入版本管理的 `runs/`，不同 worktree 不一定保留。未经本轮重新核验的路径仅用于定位历史证据；缺失不代表原验证失败，也不作为当前制品已通过的证明。各条目分别说明实际核验的报告与限制。

`transport_rpc` 在 2026-11-06 的本地 Debug 验证中触发既有 60 秒整体超时：channel 修复制品报告（`runs/peer-channel-fix-20261106/report.json`） 的 60000 次串行 RPC 已在约 46.7 秒完成，后续入口仍未在总期限内结束；以原始 `10fb4b67` 源码、相同测试文件/依赖/Debug 配置和原期限独立构建对照，也在串行阶段触发整体超时，见原始代码对照（`runs/peer-channel-fix-20261106/original-rpc-control/report.json`）。超时原因尚未定案，不能据此认定本轮引入回归，也不能称完整 `transport_rpc` 已通过；未修改该期限或请求数。同轮 `transport_channel_cache`、`transport_channel_reuse`、`cluster_registry`、`transport_endpoint_reuse` 和模块边界检查通过，只证明所选引用/复用/回收与交接范围，不替代该大入口或远端容量验收。

`shuffle_materialization` 的 `worker_policy_contract` 分别验证显式文件输出和默认受管输出，每种介质覆盖 immediate/partitioned buffering。文件模式保留物理 Parquet 文件及 row-group 断言；受管模式以小负载不落盘、发布对象下载、摘要及下载后的 row-group 验证替代磁盘路径假设。两者均核对 Worker 构造后的进程设置变更不影响既有实例，以及查询关闭后结果租约的读取和释放；夹具退出恢复调用方环境。该覆盖不代表大负载 spill、跨主机容量或受管块的故障注入已验证。

`native_physical_joins` 的 Full Join 恢复夹具通过删除已选编号 build 的实际 Parquet 输出注入丢失。包含该场景时，两个真实 Worker 在构造期间显式采用 direct 文件输出并关闭受管输出内存，随后恢复调用方环境设置；否则默认受管块不保证存在该磁盘路径，故障可能尚未注入就失败。测试仍要求实际删除文件、重试生产者并与原 SQL oracle 对照。该场景验证文件输出的恢复，不代表默认受管块存储的失效注入已覆盖；后者需要独立的介质无关故障入口，不能以放宽删除断言或移除场景替代。

`native_physical_boundaries` 在 2026-11-09 的 macOS Debug / DuckDB 2.0.0 取消适配 SDK 验证中，在 `integer_series_nonnull_contracts()` 的 `ordinality` 公开 NOT NULL 证明处拒绝。节点复制候选与最新 main `a6c021cb` 的原始 C++ 实现、原始测试均在同一位置失败；原因尚未定位，不能认定本次复制优化引入回归，也不能将该入口及失败后的 CTE/边界场景记作通过。候选报告为 `runs/test-runner/20261109T081551Z-a5d3ad9b/report.json`，完整原始源码/测试对照为 `runs/test-runner/20261109T082526Z-1a8ce860/report.json`。本轮其余九项 C++/模块检查通过；未放宽非空断言、跳过场景或修复此独立问题。

`cluster_service` 的 `service-join` 在 macOS Debug 下覆盖 Join 后 COUNT 的 ExplainPlan 与完整查询执行，核对两 Worker 的结果与 DuckDB 参考值。公开 `n` 列的非空证明及此前在 Apple Silicon 上的动态库 RTTI 缺口见 [COUNT 状态最终化](../reference/aggregation.md#count-状态最终化的非空证明)。

`pg_native_query_counts` 已在 `34630fa3` 上复核通过（5 分区、2 个 Worker），报告为 `runs/test-runner/20261104T041935Z-b47ac85b/report.json`。旧浮点 STRUCT 复合键记录不再列作当前已复现的失败；此结果只覆盖现有 counts 场景，不外推任意内部 STRUCT 的传输或分发资格。

`hdfs_scan` 沿原生 HDFS 文件系统会话验证扫描、FileIO 与 Task 取消；`hdfs_transport` 保留 WebHDFS 传输、元信息校验及结果兼容路径，`hdfs_native` 显式验证默认 libhdfspp 后端（含未设置、空值及显式选择）。旧本机 HTTP bridge 专属监听/连接取消合同已随公开接口退役，不再将其历史修复作为当前 Task 路径的验证依据；当前范围见 [HDFS 指南](../guides/storage/hdfs.md#http-转接接口退役)。

此前 `partitioned_output_types`、`worker_output_contract`、`native_physical_aggregate_states` 首轮失败、复核通过，原因未定位。当前修改只影响容量测试夹具，复用其他入口已取得的相应制品证据；没有再次完整回归，也不能拼接不同版本结果宣称最终全仓通过。未放宽超时、规模、故障强度或语义断言，未新增跳过。

## 1. 选择规则

### 基本原则

默认运行“本次行为变化需要的新证据”，而非默认运行某个模块、某一整层或全仓库。按行为、调用链和跨模块契约分析，文件路径与标签只用于找候选，不能独自决定范围。慢测试若覆盖真实受影响边界仍须选入；未受影响的测试不因提交、交付或合并动作而追加。

一次选择应能回答：改变了什么行为、由哪个测试观察到、哪里可能受到连带影响，以及哪些已有证据仍然有效。没有实际变更或未解决的相关问题，不重复同一制品的同一测试。验证说明可在交付回复中完成，不要求为每次内部实验新增长期文档。

### 开发、交付与合并

| 时机 | 默认执行 | 何时追加 | 不自动执行 |
|---|---|---|---|
| 开发前预检 | 查看改动/依赖；构建受影响目标；确认所选入口及命令已注册 | CMake/依赖/注册变化时先重新配置；include/归属变化时做模块边界检查 | 引擎全量、整个模块所有标签 |
| 开发迭代 | 对应缺陷/新行为的具名场景，及本次改变契约所需的组件检查 | 同一行为的错误、NULL/空输入、重复值、跨分区等受影响边界 | 所有 UT、所有 SQL 专项、所有恢复测试 |
| 分支交付 | 核对最终改动与已有有效证据，补齐所选验收集合中的缺口 | 跨模块真实交接、相关 IT/E2E 专项；无法限定影响时完整回归 | 把开发阶段同制品已完成的验收再跑一次；独立的 quick/delivery 套餐 |
| 合并到 main | 分析最终合并结果相对已验收制品的新变化，复用有效证据 | 未验增量、冲突改变的行为、两侧变化的交互与相关恢复/兼容场景 | 因 merge commit、分支数或包含多个功能而直接全量 |
| 仅文档收尾 | 内容、本地链接与差异检查 | 命令/选择表修改做静态一致性核对 | 引擎、重新构建、为测试规则文字修改跑完整 CTest |

“具名场景”可为完整 CTest 入口，也可为已有脚本支持的 `--case`。直接运行子场景时保留完整命令、制品和结果，不把它报告为整个 CTest 入口通过。优先采用已注册专项；不为局部开发先运行包含该专项的 resident 大包。若现有大入口的其余行为也受影响，仍须追加，不凭名称相似认定覆盖。

### 影响范围与升级条件

| 变化 | 所选验收范围 |
|---|---|
| 单模块局部行为 | 直接观察该行为的 UT/专项，以及受影响的真实交接；不要求该模块所有 UT + IT |
| 跨模块交接 | 双方改变的契约及对应真实交接，按行为追加错误、取消、兼容和恢复；不要求双方所有测试 |
| 公共协议/类型、通用执行或依赖变化 | 先列消费者与失效证据，再选相应契约及真实路径；影响无法可靠限定才全量，不能只因改公共头文件直接全量 |
| 测试文档、标签或注册清单 | 文档/注册/标签/覆盖对应的静态检查；新增或命令变化的入口做必要聚焦运行；纯分类不全量 |
| 共享测试 helper、wrapper、fixture 或 runner | 按改变的行为列出调用场景类别，覆盖每个受影响类别及其错误检测/隔离路径；同一 helper 被多项调用不等于每项必跑。无法证明类别等价或影响范围时扩大到全部受影响调用者 |
| 范围受控的 CMake/构建变化 | 配置、目标依赖/编译/链接、注册检查及受影响入口；改变全局编译语义或依赖组合且影响不清楚时全量 |

新增测试或改变测试命令/断言时，新增/改变的实际入口必须取得运行证据；仅改文案、标签或注册引用不视作改变测试正文。测试计时等默认关闭的观测改动，应覆盖启用、默认关闭及受影响的正常/提前返回/异常清理类别，不必为未改变的每条 SQL 重跑所有消费者。

完整回归的触发条件是最终制品的行为影响无法可靠限定，例如基础执行语义/全局依赖广泛变化，或组合/冲突改变了多个机制而缺少可审查的影响边界。先记录分析与触发原因，不能把“更保险”“习惯上每次跑”作为唯一理由。完整回归指已核对注册的完整集合，不能用可选依赖漏注册来缩小范围；独立构建按第 4 节另选。

### 合并与证据复用

先确定分支已经验收的准确提交/制品，再检查合并结果相对它增加了哪些运行源码、构建、依赖和测试变化。分别处理：

1. 运行源码/构建/依赖及测试命令与已验收制品等价，额外仅文档：复用已有范围证据，只做文档/差异检查，不重跑引擎。
2. main 或分支有未被已有证据覆盖的增量：测试该增量及它与已合入行为的交互，取集合并去重。源码无冲突不代表无交互，存在冲突也不自动意味着全量；按冲突解决实际改变的行为选择。
3. 组合影响无法可靠限定：对最终整合制品完整回归一次。多个已授权切片可集中一个集成批次，不因此延迟用户明确要求的独立交付。

证据按测试逐项复用，不要求来源分支先做过无关的全仓回归。复用必须具备可核对的提交/制品、命令/场景、实际结果、相关依赖/配置和测试实现；这些因素的变化会使受影响证据失效，不能据整个 commit hash 不同就废弃所有证据。记录运行源码差异与交互分析，不能拼接不同版本的成功结果宣称最终制品全仓通过。

### 去重、停止与记录

- 最终所选集合 = 新增/改变行为的直接检查 + 受影响交接/边界 − 同制品或已证明等价制品上的有效覆盖。每个被排除的相关入口说明复用依据或不受影响原因；不必逐项列举全仓所有无关测试。
- 已完成的同名入口无需因进入“交付/合并”阶段再跑；不同名测试之间只有存在明确场景/断言覆盖映射时才可去重，不能假定 IT 自动覆盖所有 UT，也不能假定 resident 大包包含全部专项。
- 所选证据齐备后停止；提交、推送、PR 文案或文档收尾不触发重复 quick/acceptance/delivery。追加运行仅因制品/配置/测试实现变化、未解决的相关失败或新的具体风险。
- 环境/bootstrap 故障先修环境，再补缺失验证；保留首次结果。未通过/未运行不能作为成功证据。失败处理不属于测试选择规则的隐式扩展授权。

运行前在任务记录/交付说明中列出：基线与改动行为、精确选中入口或 `--case`、条件追加与排除原因、复用证据及注册核对。运行后补实际结果和未验证范围。实际报告由统一入口生成；交付说明只报告所选范围、结果与限制，不为开发小步新增长期文档。

### 测试产物的保留边界

已保留结果见 [Nightly 总览与历史趋势](nightly-history/index.html)及[归档索引](nightly-history/README.md)。基线为统一历史的第一条，后续明确保留的结果依次追加；采样可比性单独判断，不影响历史保留。

Nightly 完整观测默认只预览；明确要求保留后才进入测试文档和历史趋势，见 [Nightly 流程](runner.md#nightly-测试与显式归档)。此归档是显式选择的测试证据，不改变其他临时现场的清理规则。

验证证据通常指实际命令、源码/制品与依赖摘要、配置、结果报告及定位问题所需的日志；不等于每次运行的完整目录。成功测试的临时数据库、复制的模块、Worker 中间输出及可重新生成的输入不作长期证据保留。失败或中断时，仅为尚未解决的问题暂留必要现场；问题关闭后可以回收，不因曾经失败而永久保存。

共享依赖缓存也属于空间盘点范围，不只检查 checkout 内的 `runs/`、`build/`、`.deps/`。当前使用的包、传递依赖及实际回退窗口需要的材料继续保留；历史包和压缩包不因位于共享缓存而永久保留，也不按时间或数量直接淘汰。删除压缩包前核验替代安装及恢复用途，删除安装前核验所有关联工作区和包间引用。没有明确用途的历史副本应核查退出，不另作全量备份。具体操作见 [lemo-cleanup](../../skills/lemo-cleanup/SKILL.md)。

人工或代理集中清理时，先按以下边界保护 worktree 和分支；满足任一保留条件就跳过，不删除其内部的构建、依赖或测试产物：

- worktree 关联任一未归档聊天即整体保留；聊天 idle、notLoaded、执行完成或没有进程都不代表已归档。关联或归档状态无法核实时保留。
- 有未提交内容的 worktree 整体保留，包括 staged、unstaged、未跟踪文件及仍有实际用途的 ignored 数据；未确认用途的数据保留。不用 stash、临时提交或搬走文件来规避保护。
- 分支/HEAD 存在尚未推送、无法从当前远端引用恢复的提交时，分支和关联 worktree 保留；detached HEAD 同样核对。清理要求提交已发布，不要求合入 main、develop-spark 或其他集成分支：只要完整 tip 可从至少一个已实时核验、可取得历史的远端 Git 引用（如分支或标签）到达，就通过提交保护检查。记录实际远端地址、引用和提交身份；本地分支、归档引用、过期的 remote-tracking ref 或“以前 push 过”不能单独证明远端仍可恢复。若所有候选远端均不可核验或没有引用包含完整 tip，则保留；一个远端不可达不否定另一个远端的有效证明。
- 发布状态与功能集成状态分别判断。cherry-pick/squash 后内容等价，可以说明功能已集成，不能证明原始提交已发布；原 tip 无远端可恢复证明时仍保留。清理授权不包含替旧草稿提交、push 或合并来绕过保护。
- 其余对象可在用户授权范围内清理，仍须排除进程占用、共享依赖的直接/传递引用、明确归档、指定保留材料及未解决问题。共享缓存位于 worktree 外也须保护这些 worktree 引用的依赖；移除 worktree 与删除分支分别记录，远端分支删除需要明确授权。
- worktree 与本地 branch 独立退出。在本地分支删除授权内，worktree 移除后继续核验分支的远端可恢复性、关联聊天/任务、占用和 checkout 约束；满足条件的分支及时清理，不单为“便于追溯”留下本地分支或再建归档引用。恢复依据写入清理记录；尚未发布的原始提交或具名保留要求继续保护。只授权移除 worktree 时，不附带删除本地分支。

清理完成后报告范围、实际删除的 worktree/branch/产物、按删除项估计的回收量、同一文件系统清理前后的可用空间及净变化，并列出本次检查范围内所有未清理的 worktree/branch 及逐项理由。保留项写明实际使用者或关联问题、保留位置和退出条件；未知项说明证据缺口，不用“可能有用”无限期保留。说明硬链接、克隆或并行写入对估算的影响，链接清理记录；没有删除也报告当前空间及跳过原因。以下夹具在自己成功退出时的正常清理责任仍沿用原合同，不受集中清理的聊天归档门槛影响。

任务收尾时处理本任务产生的中间产物，按以下规则控制副本数量：

- 同一 worktree、同一用途的大体积临时副本默认只保留最新仍需使用的一份。按实际制品身份、用途和验证状态选择，目录修改时间只作定位线索。成功测试沿用下述夹具清理规则，临时数据库和复制模块可以全部退出。
- 已修复问题的旧复现输入、查询输出、spill、临时数据库、诊断可执行文件、重复源码包和临时审查副本，在核对使用情况后回收。保留结论所需的报告、命令、配置、制品摘要、补丁及必要日志，原始失败和后续复验分别保留可追溯证据。
- 未解决问题、仍需对照的基线、活动实验或用户明确要求保留的输入，按其实际用途保留，并说明原因和退出条件。性能结论依赖的原始样本和已明确归档的 nightly 继续遵守各自保留合同。
- 删除前核对关联聊天和任务状态、运行锁、进程、打开文件、引用及未提交工作。共享目录清理时持有对应的已有互斥锁。保留副本替代被删副本时核对内容和身份，并在清理记录中指出保留位置。记录删除范围、回收量及保留原因。

清理提交已发布且满足上述保护检查的 worktree 时，先核对未提交改动、活跃进程、在用安装与尚未解决的问题，再按需要保留上述轻量证据。保留方式按实际需要选择；将整个 `runs/`、`build/` 或 `.deps/` 搬回主工作区或压缩归档，不是默认交付步骤。worktree 退役需要另存证据时，选择报告、必要日志、配置和制品身份及无法重建的必要输入，记录原路径与新位置并核验副本；可重建的成功夹具和构建不随证据打包。未解决问题仍依赖整个工作区或无法确认最小现场时，保留该工作区并说明缺口。仍在使用的部署、共享依赖、用户数据和明确要求保留的复现输入不属于临时测试现场。

清理由创建现场的夹具负责，而不是 runner 扫描或备份整个目录。`pg_resident`（含共用该脚本的具名专项）、`pg_internal`、`pg_resident_catalog` 和 `console_resident` 在测试成功且进程清理完成后，通过 `test_fixture_cleanup.cleanup_frontend` 删除本次私有 frontend 的 `data/`、`modules/`，并在 `retained-config/` 保存 PG 配置、在 `fixture-cleanup.json` 标记实际移除项。存在 `postmaster.pid`、路径越界或目录为符号链接时拒绝删除；清理异常使入口失败，不能报告完整成功。正文失败、中断以及控制台 `--preview` 不删除现场。此行为不适用于普通部署或尚未接入的其他夹具，也不清理用户输入、Catalog/Worker 数据或安装目录；失败现场按实际诊断需要后续回收。聚焦边界检查入口为 `fixture_cleanup`。

### 常见选择示例

| 情况 | 选择方式 |
|---|---|
| 只改 PG adapter 的一种转换，wire、Worker、调度均未变 | `pg_adapter` + 对应 SQL 专项；没有额外交互证据时不追加 Hudi、全部窗口或全部恢复 |
| 分支已验收，main 之后只有文档变化 | 核对差异与依赖等价，复用分支所选证据，不因合并再跑同一集合 |
| 分支改规划，main 同期改 Worker 输入绑定 | 识别两侧交接契约，验证组合后的相应计划/Worker/真实网络场景；不能只复用各自分支结果，也不直接扩大到无关表格式 |
| 仅补充测试选择规则文字 | 文档、链接、命令/入口名静态核对，不运行测试体；不因规则文字变化运行测试体 |

## 2. 标签与命令

### 行为到测试的选择入口

下表用于开发聚焦与最终范围验收的选择，不是独立的 quick/acceptance/delivery 分级。局部改动不要求运行整层；表中入口按实际受影响行为取并集，未改变的路径可说明理由后复用原证据。表中斜线列出候选，按改变的契约选择；不因出现一个模块名就将整行或该模块全选。公共影响不能可靠限定时按第 1 节完整回归。专项选择按下方行为分类与统一入口的源码名单核对，不沿用历史批次的固定范围。

| 改动行为 | 直接检查入口 | 条件追加 |
|---|---|---|
| PG 解析后的语义转换、权限、参数 | `pg_adapter`、对应 `pg_*` 专项 | 网关/Portal 改变加 `pg_gateway`、`pg_custom_scan`、相关 resident 生命周期；计划/Worker 改变覆盖下两行 |
| NativeQuery、Dataset/RDD、物理规划 | `native_query_contract`、`native_fragment_codec`、`native_physical_pipeline`，复用、自适应和管线组合分别选 `native_physical_reuse` / `native_physical_adaptive` / `native_physical_optimizations`，按契约加 `native_physical_contract` / `typed_execution` | 对应 native 网络、PG SQL 专项；改变 Stage/Exchange 或 AQE 激活再选网络与恢复 |
| Worker 原生绑定、表达式、执行与输出 | 按输入/计算/输出/Shuffle 分别选 `worker_input_binding` / `worker_execution` / `worker_output_contract`（结果保留可独立选 `worker_result_store`） / `worker_shuffle_contract`，输入预算选`worker_input_budget`，受管输出页/spill/FD选择`worker_output_contract` / `block_store_descriptors`，按实现加 `native_plan` / `executor` / `worker_node` | 对应 SQL 专项、跨分区/跨 chunk 与错误路径；输出契约变化加真实网络交接、恢复或表写入 |
| 调度、资源预留、选中输出、Shuffle 失效 | 对应 `master_control` / `cluster_registry` / `scheduler_retry` / `worker_resources` | 共享调度或输出选择应覆盖`network_concurrent_recovery`的运行中失效/补算场景，受管输出再选`network_managed_recovery`的选中spill丢失/重算/目录回收；`network_cluster` 覆盖内存状态与提交回复丢失 |
| 内存查询状态、取消及结果生命周期 | 对应 `master_control` / `consumption` / `result_cursor` / `result_stream` | `network_cluster`、`cluster_service` 及受影响的 resident 生命周期；不选择旧查询重启恢复入口 |
| 深OFFSET候选规模 | `topn_offset_cost`：真实同进程Worker、固定3000行、分区/offset/优化开关矩阵、候选统计及结果算术/原生参考 | 候选字节不等于网络或资源峰值；单次execute耗时不构成性能收益，正式PG及排序合同由原有专项承接 |
| 多输入Shuffle调用线程参与 | `worker_input_budget`：文件/内存、并发通道、输入身份、取消/回调错误及额度归还；`worker_multi_fetch_cost`：回环小块成本样本 | `worker_shuffle_contract`、`worker_node`、`native_fragment_network` 承接异步预取、广播与真实交接；不等于SQL性能或整体活性证明 |
| 多查询候选身份对齐 | `master_offer_alignment`：真实宿主、合成成员、顺序/注册/可用性/占用断言及无阈值原始时间样本 | `master_control` / `master_control_recovery` 承接共享容量、成员与失败交接；元素宽度仅说明临时表示，不能推导RSS；不等于物理万机或SQL性能验证 |
| 远端结果发布前租约等待 | `master_result_prepublication`：真实控制链路、合成Worker元信息，固定声明总量、文件数/owner/受控延迟与原始样本 | 不执行payload/SQL或完整ResultStore生命周期，不设性能通过门槛；真实消费交接由 `consumption` 等承接 |
| Catalog、内部表、提交与回收 | 对应 `catalog` / `catalog_service` / `catalog_gc` / `internal_transaction` / `native_insert_contract` | `pg_internal`、`metadata_runtime`、`pg_resident_catalog` 及受影响的表原生提交场景，按交接选择 |
| 表格式、存储、外部原生提交 | 对应 `immutable_file` / `s3_write` / `hdfs_transport` | 相关 scan/write/外部目录 IT/E2E；外部原生目录与发布交接选择 `external_catalog` |
| Console/API 展示与服务组合 | `console_diagnostics`，对应 `console_resident` 场景 | 元信息/PG/查询生命周期变化追加其拥有模块的测试 |
| 公共协议/类型、通用 transport/common、依赖或全局构建 | 相应 codec/组件及真实消费者；先配置和构建预检 | 消费者及兼容/拒绝/恢复边界无法可靠限定时完整 CTest；独立 metadata 按第 4 节另验 |

执行前记录：制品与行为 → 选中入口及原因 → 条件追加/排除原因 → 注册快照 → 结果。具名选择应使用锚定测试名并先预览，避免正则误选；`--no-tests=error` 只防止零匹配，不能检测一个集合中部分入口缺失。需要将期望名单与注册 JSON 逐项比对。`ctest -N` 不会重新配置 CMake，旧 build 的注册不能代表当前源码；先核对依赖 provenance，重新配置成功后再检查 COMMAND/LABELS。

### 退役入口的断言归属

旧 `native_fragment` 与 `worker_local_plan` 入口及文件已退役，不恢复已删除的直接 Stage 或文本 RPC 夹具。有效断言按下表接入当前入口，过去报告中的旧名称仅表示当时制品的证据，不自动等价于新入口通过。

| 原检查范围 | 当前入口与处理 |
|---|---|
| 片段跨实例编解码、绑定/重复值、分批输入、聚合状态、损坏/身份拒绝、分布证明、原生规则开关 | `native_fragment_codec`，保留独立内核合同；Inner 左右广播均合法，非法端口组合仍拒绝 |
| 旧 `lower_native_query/aggregate/order` 直接 Stage 数量和旧开关断言 | 删除旧路径断言；生产结构、冻结计算及真实执行由 `native_physical_pipeline`、`native_physical_contract` 负责，不把旧 Stage 数量迁成新链要求 |
| 旧文件中的 owned Range、类型/标量、窗口、GroupingSets、集合及子查询组合场景 | 由现行 `native_physical_pipeline`、分组/CTE/求值合同头及对应 `pg_*` 专项维护；不再保留第二套已退役编译组合 |
| Worker 本地输入/类型/NULL/表达式、读写、Shuffle 摘要、缓存和读取预算、取消/资源及原子发布 | 按下方 Worker 场景所有权分配；计时回复使用当前 typed Worker RPC，不保留文本协议夹具 |
| 原 native 网络文件的 Worker/RPC 合同 | `native_fragment_network` 由 `modules/cluster/worker/tests/native_fragment_network_test.cpp` 拥有，保留两个独立进程、跨 chunk/重复/NULL、摘要与传输计量、同 Attempt 幂等/冲突、能力/忙碌拒绝、坏载荷/Schema 拒绝、重试、连接隔离、取消后复用与关闭，以及即时/缓冲 Writer 摘要 |
| 服务消费/固定来源分区 | `plan_service` 使用现行 compile_native_query，保持 132 行、两分区及消费预算/丢失结果不重算合同；固定来源分区与覆盖校验由现行物理计划合同测试维护，旧独立扫描策略测试已删除；规划取消夹具的状态观察只对类型化 `WorkerBusy` 在原截止时间内重试同一查询，普通错误和权威失败不吞掉；测试端点稳定注入 busy，检查恢复、截止和错误传播 |
| Buffered Writer 类型专项 | `partitioned_output_types` 名称和命令参数不变，改由 `worker_execution_test` 提供 |

2026-10-31 进一步撤销旧文件的 extended/subquery/table-output/adaptive/skew/join/range/scan/generator 九个网络别名，它们调用已删除的直接 Stage 构造或已退出的策略注入，不能作为当前链路验收入口。算子结构和行袋按 `native_physical_pipeline` / `native_physical_contract`、`native_fragment_codec`、`task_protocol` 和对应 PG 专项选择；故障后端及注册 Worker 夹具统一经共享 TaskSchedulerImpl 创建查询；无状态推送传输的 membership-only 夹具显式使用已支持的状态轮询，resident service 夹具覆盖带确认的状态通知。现行 AQE coalesce 值合同归 `dataset`；未接入正常入口的旧 Join AQE inspector、变换器及 `native_adaptive` 专属测试已删除。移除旧激活测试不代表新 PP 已恢复完整 AQE 网络激活或全部旧故障矩阵；运行中重试与 FetchFailed 继续由 `scheduler_retry` / `network_concurrent_recovery` 的实际覆盖场景验证。

`typed_execution` 使用固定 ExecutionPlan，核对端口/桶域、读组、共享生产者、表输出和结果、广播与文件读取、空分支及 AQE；生产结构与分区映射由 `native_physical_contract` / `native_physical_pipeline` 维护。`dataset` 核对物化代际、输出追踪及 AQE 合同。

### 层级、模块、专项与资源标签

每个主工程及独立 metadata 注册必须有且只有一个边界层标签、至少一个所属模块标签，以及一个资源分类；缺失或重复由 CMake 拒绝，runner 同时核对所选注册层级与源码名单一致。Python 辅助检查的层级由 runner 维护，可选依赖缺失不能隐去应注册的入口。

| 标签维度 | 值与含义 | 选择入口 |
|---|---|---|
| 边界层 | `ut` 模块契约、`it` 真实交接、`e2e` 正式产品行为、`engineering` 工程保障 | `--suite ut/it/e2e/tooling`；各层互斥 |
| 所属模块 | `master`、`worker`、`frontend`、`table`、`storage`、`plan`、`protocol`、`console`、`tooling` | 可重叠；按调用链选择精确 `--tests`，runner 暂无模块过滤参数 |
| 专项 | `recovery` 恢复、`capacity` 规模、`interop` 外部互操作 | 可跨层；按具名入口选择，未标记不表示没有任何相关断言 |
| 资源 | `resource_1`、`resource_2`、`resource_4` 表示既有资源槽位需求 | 由 `cmake/TestResources.cmake` 独立维护；实际占用按 `--jobs` 上限截断 |

分类不按快慢决定。含真实 RPC 或跨模块生产交接的入口归 IT；单模块使用 SQLite、DuckDB、本地文件或子进程不自动归 IT。`catalog` / `catalog_gc` 验 CatalogStore 的持久状态和引用规则，`executor` / `native_plan` 验 DuckDB 执行适配，均归 UT；resident PG 正式链路归 E2E；`pg_custom_scan` 只搭 PG 钩子夹具，归 IT。`console_diagnostics` 使用受控 PG/RPC 替身验证 Console 诊断与生命周期契约，归 UT；`console_resident` 使用真实服务验完整产品流程，归 E2E。文档、runner、部署 helper、来源绑定 helper、oracle 会话管理及离线计量 helper 属于工程保障；它们验证开发/测试工具，不冒充 SQL 产品链路。资源槽位、锁和已有 RUN_SERIAL 不随层级迁移改变。

数量按入口计，不等于内部断言或 SQL 条数。历史耗时不作为超时阈值或当前制品承诺；将配置/构建、准备、计算/校验和故障等待分开。注册与计时以当前源码及所选运行配置为准；模块标签只是候选定位，不能替代影响分析。

```sh
# 先只读预览，再运行该层的精确场景
python3 scripts/run_tests.py --suite ut --tests native_physical_contract task_protocol --list
python3 scripts/run_tests.py --suite ut --tests native_physical_contract task_protocol
python3 scripts/run_tests.py --suite it --tests master_control cluster_registry --list
python3 scripts/run_tests.py --suite e2e --tests pg_native_query --list
# 按当前已注册的运行状态/重试行为选择，不调用已退役的查询重启命令
python3 scripts/run_tests.py --tests network_cluster scheduler_retry
# 无过滤完整集合，包含独立 metadata 与辅助检查；先准备再统一执行
python3 scripts/run_tests.py --suite all --prepare-only
python3 scripts/run_tests.py --suite all
```

层级不是“quick 通过即可交付”的快捷规则。例：改变共享调度/输出选择，应按行为覆盖 network_cluster、scheduler_retry 与相应契约测试；改变外部原生目录或发布交接应选择 external_catalog。只有文档或局部独立组件改动才可据实际影响排除它们。

测试提速优先删除重复准备或重复计算，并保留断言、异常检测与故障条件；不要用无依据的缩短等待、降低数据量或跳过相关慢场景换取通过。并发由统一入口的资源槽位和 `--jobs / --build-jobs` 控制，保留原 RUN_SERIAL、故障等待与数据规模；依赖复用必须通过版本/源码摘要预检。层级耗时仅用于选择与诊断，不承诺 1～2 分钟完成。

## 3. 当前查询生命周期与测试边界

master 退出后未完成查询失败，不支持通过旧目录、持久任务回执或 AQE 修订链接管。旧 `network_resume_*`、`network_dag_recovery`、`typed_recovery` 和 `coordinator_checkpoint` 不在当前源码选择清单中，不作为必须运行的入口。旧重启恢复夹具和依赖已撤下命令的历史网络测试分支已删除；有效 AQE 候选及完整输入域校验通过 `dataset` 的内存状态入口验证，当前网络测试按注册场景运行。

`network_concurrent_recovery` 运行现有并发补算场景：固定四 Stage 图、2 亿行取模求和慢任务，删除生产者输出后验证补算在独立兄弟任务仍运行时完成，Attempt 数保持 2/2/1/1。计算载荷由生产绑定器和原生 codec 生成，不改故障钩子或依赖拓扑。Union 聚合使用完整输入合同，兄弟分支到汇合点的原单桶边显式标为 Gather，仍为单文件且不增加 Stage/Task；故障生产者到中间 Stage 的 Hash 边保持。该入口不提供 master 重启恢复。

运行期间的任务重试、Worker 失效、上游输出补算、取消与结果消费继续按对应行为验证；表格式原生提交恢复独立于查询生命周期。网络测试使用 owned 计划 fixture，SQL 解析/绑定由正式 resident PG 专项覆盖；`--native-query` 场景不代表 SQL 前端验证。

旧 `native_join_policy` 和 `native_auto_join_network` 随无生产消费者的 fixed-source selector 删除。现行自动广播的合法侧、阈值、未知统计与角色篡改在 `native_physical_contract` / `native_physical_pipeline` 验证；计算 lower 键、NULL 安全比较、Shuffle/Auto、重复/NULL 行袋场景保留在后者。现行计算键保持完整 Single Join，Auto 请求不代表该类键已经自动广播；测试分别验证结构和实际行袋。引用已退役 Stage/扫描接口的网络夹具已移除相应分支，当前独立 Worker 检查见上方断言归属表。

## 4. 环境预检与最终验证

先用统一入口 `--list` 核对源码选择；它不准备环境，也不证明实际 CTest 注册成功。需要构建时使用 `--prepare-only`，对已有准备结果使用 `--check-only` 校验来源、配置及注册快照，不直接调用 CMake、CTest、bootstrap 或 pip 绕过入口。

PG 安装的 Portal 补丁摘要必须匹配当前源码，不匹配时按[部署隔离](../guides/deployment/frontend.md#升级与部署隔离)准备新依赖目录。主工程与独立元信息服务按实际修改分别选择；默认完整 all 包含主测试、独立 metadata 和默认辅助检查；显式远程专项及手动 case 不自动加入。不能利用可选依赖漏注册缩小该默认集合。参数、隔离、资源槽位和报告含义由[统一入口说明](runner.md)维护。

最终制品只补齐所选集合缺少的证据；影响无法可靠限定才完整回归。环境准备失败与真实测试失败分开，修复后按变化和未解决问题重验。纯文档修改只做内容、链接和差异检查：先用 `--suite tooling --tests documentation --list` 预览，再运行同一选择；自动提示由人工审阅，最后检查 Git diff，不追加引擎回归。

## 5. 结果比较与故障场景

普通关系计算以固定 DuckDB 2.0.0 为独立基线，逐条保留 SQL、完整结果（含重复行和顺序）、公开类型及错误原因校验。PG oracle 用于协议、权限和明确保留的前端兼容语义；不能要求原生计算复现旧 PG 的惰性求值或 RANGE 边界。参考 SQL 只适配显式前端映射（如 PG NUMERIC 字面量、参数类型、COUNT 多参数/REGR_COUNT 的非 NULL 元组计数），不得从实际结果生成期望。当前明确不支持的前端输入继续校验具名错误，不据 DuckDB 单机支持推断已接通。

双向 EXCEPT ALL 检查额外行、缺失行、NULL 和重复次数；有 ORDER BY 要求时另按序列比较。expected 与 actual 可通过 MATERIALIZED CTE 各计算一次，避免 oracle 在同一比较中重复执行，不缓存跨场景结果。空结果不能单独证明非空数据的语义。

故障场景必须实际到达目标边界：运行中故障、终态交付失败、查询重新提交和表提交未知分别表达。暂停 Portal 不证明计算仍在运行；不得删除终态记录伪造可接管状态。既有强度、数据和等待不因提速或获得通过而减少。

<a id="native-advanced-oracle-fidelity"></a>
### Native advanced 的类型与行袋比较合同

[`pg_native_query_checks.py`](../../scripts/pg_native_query_checks.py) 的 `native_advanced_check` 从同一次固定DuckDB参考查询保留列类型和原生值，再比较实际PG文本结果。整数与DECIMAL精确比较，布尔/NULL按类型比较；只有参考类型为FLOAT/REAL/DOUBLE的列使用 `rel_tol=1e-9, abs_tol=1e-10`。此helper只接纳具名数值/布尔类型；不从actual文本推断列类型，不把整数或DECIMAL统一转成float，也不改变独立nightly及其他oracle的规则。

比较保持完整行袋和重复次数，NaN规范化后只与NaN匹配，NULL只与NULL匹配，无穷及有符号零保持浮点语义。先按精确列及浮点NULL/NaN位置分组；浮点容差不具传递性，因此不能依赖NaN排序、逐行排序配对、贪心匹配或先抵消相同行。只有完整袋精确相等时直接通过，否则在各组用增广路径检查一一匹配；实现为迭代搜索，避免递归深度限制。该比较器用于小规模参考fixture，不承诺大结果性能，也不提供ORDER BY顺序证明；有序结果仍由各自有序比较入口负责。

`native_query_oracle` 工程检查覆盖大整数单位变异、高精度DECIMAL末位差异、不同精确值被替换为重复行、NaN行袋换序、NULL/无穷、混合精确/浮点列、行宽/数量及非贪心匹配反例。真实 `pg_native_query_grouping_sets` 保留显式 `LEMO_AUDIT_ORACLE_MUTATIONS=1` 探针，以固定DuckDB SQL产生参考并只注入actual；此模式验证比较器拒绝错误及接纳等价行袋，不将注入错误归因于引擎。共享helper的GroupingSets、窗口值、RANGE、聚合和COUNT消费者分别由具名PG专项验证，不能凭单一绿测外推全部SQL。

<a id="legacy-recovery-storage-premise"></a>
### 恢复故障注入的存储前提

`network_concurrent_recovery` 的注册命令显式设置 `LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES=0`，删除选中生产者的旧文件输出；`network_managed_recovery` 显式设置1，按选中摘要删除唯一spill。两者都在子进程启动前固定后端，不依赖未设置时的产品默认值或调用环境。夹具仅接受这两个明确配置，在创建Worker前拒绝其他/缺省配置，避免在错误介质上执行看似有效的故障注入。

两场景保留真实Worker的生产者重算、下游重试期间无关sibling仍运行、原Attempt预算和最终完整结果断言。预算1只使本场景输出确定驻留磁盘，不代表默认512MiB受管输出的驻留/迁移故障已被穷尽；产品默认值保持。此修复是测试故障前提与注册同步，不改变Shuffle恢复或输出权威。

## 6. 按行为选择 SQL 专项

以下是候选入口，不是每次都要运行的整组；实际名称以统一入口 `--list` 为准。协议、规划或 Worker 同时变化时，按第 2 节追加相关契约与真实交接。

| 受影响行为 | 直接相关专项 |
|---|---|
| 标量基数、相关绑定与消费者 | `pg_native_subqueries`、`pg_domain_adoption`、`pg_native_set_scope` |
| EXISTS、ANY/ALL 与纯表达式相关键 | `pg_quantified_subquery`、`pg_boolean_exists`、`pg_comparison_exists`、`pg_compound_exists`、`pg_expression_exists` |
| 聚合/FILTER/HAVING 的错误需求 | `pg_aggregate_demand`、`pg_conditional_decimal_avg` |
| VALUES、公共类型与 CAST | `pg_native_values`、相关 `pg_resident_*` 类型专项 |
| 排名、偏移/取值函数及有限前缀 | `pg_fractional_ranking`、`pg_lag_lead`、`pg_lazy_offset`、`pg_window_values`、`pg_window_prefix` |
| 帧、日历表达式及初始化 | `pg_window_frames`、`pg_calendar_expression`、`pg_window_initialization` |
| 序列与生成器 | `pg_native_generators` |
| SQL 内联、ACL 与缓存生命周期 | `pg_sql_udf`、`pg_native_sql_udf`、`pg_extension_assessment`、`pg_native_lifecycle`；PG/Portal 变化按需追加 `pg_adapter` 与交接场景 |

专项覆盖的组合由测试源码与实际断言确定，不把名称相似当成覆盖，也不从历史通过数推导当前能力。未实现的扩展与明确拒绝边界仍需有零交付/无副作用反例。

<a id="7-其他私有-pg-重复准备"></a>
## 7. 夹具职责与重复计算

后端、扫描与表测试通过直接 owned 计划覆盖其合同；SQL 前端专项使用真实 resident PG，二者不能互相代替。普通文件、内部表、Hudi/Iceberg 与独立 oracle 的准备分别归对应夹具，不能为了减少进程而删掉隔离、快照或故障检查。

`pg_resident` 拥有公共绑定与代表查询检查，窗口、关系组合、值/参数及 live AQE 分别归 `pg_resident_windows`、`pg_resident_relations`、`pg_resident_values`、`pg_resident_aqe`；`pg_resident_protocol`（`--case resident-lifecycle`）拥有正式 PG 协议、类型 Describe、ACL、取消、Worker 替换、断连和 master 丢失的生命周期检查。各入口各自启动与清理 fixture，运行其中一项不代表其他项通过；其他专项保留自身场景。哪些具名 case 可省略 TPC-DS 数据、哪些必须准备公共夹具，以 `scripts/test_pg_resident.py` 的显式清单及输出 manifest 为准。Hudi oracle 的 session 复用必须保留新会话、缓存清理、deadline 和进程所有权；资源锁与并发由统一入口控制。

`physical_optimizer` 是独立链接的 PP 优化契约入口，广播选择断言从 `native_physical_contract` 迁入，保留阈值/显式策略/未知和关闭反例，并验证 Hash 选择记录及 Window 最小上界规则；后者继续拥有必要准备和物理合同，追加无证明不产生属性、过期/非法 Hash 选择记录拒绝。真实自动广播和 Exchange 复用仍由对应原生物理专项验证，不因独立 UT 通过而省略交接证据。

### 已拆分场景的断言所有权

| 入口 | 层次与唯一责任 | 夹具与原入口关系 |
|---|---|---|
| `worker_input_budget` | UT：输入预算、按 owner 接纳、取消等待、清理失败保留配额和重试释放 | 独立本地夹具，不启动网络；从 reader 大包移出 |
| `worker_input_binding` | IT：多文件输入、空/重复/NULL 行袋、坏 Schema 与范围输入绑定 | 生产片段绑定和 DuckDB，不启动集群 |
| `worker_execution` | IT：原生片段到 DuckDB 的表达式、窗口、子查询和融合计算 | 默认执行计算组，不再隐式包含输入、Writer、Shuffle 全组 |
| `worker_output_contract` / `partitioned_output_types` | IT：Immediate 完整输出合同与 Buffered 类型输出分别归属 | 共享构造 helper，原值比较、数据规模和发布/取消反例保留 |
| `worker_publication_cleanup` | IT：测试宿主编译真实Worker源码，固定发布/执行退出/删除交错，通过RPC观察槽位、回执、通知、文件与暂存lease | 故障仅在测试翻译单元；端口finish失败、rename后取消、原子批量发布冲突、慢删除/删除重试及后续任务推进；真实读者/文件系统错误由`worker_shuffle_contract`补充 |
| `worker_shuffle_contract` | IT：真实下载、镜像、摘要、缓存、读租约、取消清理和 typed 计时 RPC | 包含普通 Shuffle 摘要反例一次；删除原大包对同一函数的重复调用 |
| `native_physical_contract` | UT：原生类型/宽度与统计估计、闭合求值/完整输入、seed、公开结果合同 | 默认 core，仅使用 plan/准备/lowering 模块及受控 fragment 回调，不启动 Worker |
| `union_partition_traversal` | IT：生产ProjectSet生成器的NativeQuery→PP→RDD汇合形态及搜索访问界限 | 测试宿主计数；独立最短路径参考、128/129深度、长短路径顺序与Exchange截断，不代表SQL性能提升 |
| `native_physical_layout_contract` | UT：Union 各分支/重复输入、Narrow 隔离、输入/输出列映射 | `--group layout`，原非法端口/列身份/Schema/布局拒绝保留 |
| `native_physical_distribution_contract` | UT：Hash 属性保留、已选 Hash 复用的准备边界、Exchange writer 与有序局部属性 | `--group distribution`，只验证已选规格；优化决策仍由独立 `physical_optimizer` 负责 |
| `master_busy_admission` | IT：明确Busy后重选、同一未接纳身份与原期限、未知回复围栏及准备额度交接 | 独立准备管线、单/多目标、持续Busy、旧状态与取消；双Worker RPC夹具不执行计算 |
| `master_control` | IT：调度周期、offers/容量、就绪/分离、跨查询推进、FIFO 和关闭 | 默认仅 scheduling 组；原 global_progress 各模式保留 |
| `master_control_callbacks` | IT：异步派发、取消围栏、并行准备及结果读取/确认 | 独立准备管线的 gate、并发计数、错误和资源释放断言；不再提供旧有状态串行准备场景 |
| `master_control_status` | IT：推送/稀疏状态、重复/过期围栏、通知/接纳 deadline、索引状态查询 | `--group status`；旧 `--task-status-only` 仍仅跑原推送场景，不另在默认集合重复注册 |
| `master_control_recovery` | IT：DAG 各恢复模式、延迟验证/读取、成员失效/回收、选中 Worker 丢失和旧轮次退役 | `--group recovery`，保留原八种 DAG 情形与故障强度；受控远端 client，不冒充物理多机 |
| `native_physical_pipeline` | IT：基本读取/Filter/Project/空输入与双 Worker 结果行袋 | 默认 execution 仅拥有基础组，不再承接 Join、排序和聚合矩阵 |
| `native_physical_joins` | IT：等值/非等值/Broadcast/Outer Join、NULL 扩展、重复来源、Join 后聚合和未需求错误 | `--pipeline-group joins`，查询构造、场景物理证明与原 oracle 一起迁入 |
| `native_physical_ordering` | IT：全局排序/Range/Top-N、LIMIT/OFFSET/零需求、嵌套 Top-N Join | `--pipeline-group ordering`，保留顺序比较及无序 LIMIT 的行袋子集断言 |
| `native_physical_aggregates` | IT：完整分组/全局/空聚合、非空 COUNT 收尾、压缩键聚合 | `--pipeline-group aggregates`，保留原结果、NULL/空输入、非空证明和压缩键物理证明 |
| `native_physical_aggregate_states` | IT：GroupingSets 完整分组状态、统计驱动状态传输、显式分阶段与宽整数状态 | `--pipeline-group aggregate-states`，保留跨文件、10 万行 fact/重复维表、NULL/空/宽整数与非 Single 证明 |
| `native_physical_aggregate_finalize` | IT：分组/复合分组/全局/混合 DISTINCT 收尾 | `--pipeline-group aggregate-finalize`，NULL/空/宽整数、分组零需求及原物理收尾证明 |
| `native_physical_aggregate_demand` | IT：Limit/Offset 对最终 CAST 的需求、Join/共享 CTE 的完整或有限消费者 | `--pipeline-group aggregate-demand`，原闭合/共享物理证明、排序与未需求错误断言 |
| `native_physical_boundaries` | IT：owned Query→固定内核→PP/片段的独立类型/非空/行域、端口/作用域/需求、统计/广播选择和篡改拒绝 | `--pipeline-group boundaries`，不启动 Worker；重建原 input-read Join 前提，原能力拒绝仍保留。DISTINCT 分别验证复合 Hash 键/类型/比较描述宽度不一致的类型层拒绝，以及三者宽度一致但去重键集合改变的冻结编码层拒绝；不得以提前触发宽度检查代替冻结计算检查。Set 验证两侧完整元组的请求键数与缺键拒绝，按当前复合路由合同判错 |
| `native_state_codec` | IT：聚合状态与内部 HUGEINT/UHUGEINT/受控 STRUCT 的 pack/unpack、跨实例值及拒绝边界 | `--pipeline-group codec`，真实 DuckDB 实例；不声称网络或分布式聚合执行 |
| `native_partitioned_window` | IT：复合分区键、NULL 与重复键、窗口帧及桶域拒绝 | `--pipeline-group partitioned-window`，复用原双 Worker 窗口夹具，独立于来源映射场景执行 |
| `native_physical_mapping` | IT：异构 Union、结果/输入列置换/子集、Top-N 映射、必需列遗漏拒绝、Hash/Gather/Broadcast probe 读取 | `--pipeline-group mapping`，独立双 Worker；原物理修改、oracle 行袋/顺序与拒绝断言保留 |
| `native_physical_errors` | IT：聚合最终 CAST/正需求错误、Join 谓词 CAST 错误、Worker 拒绝伪造非等值载荷 | `--pipeline-group errors`，独立双 Worker；同时核对原 oracle 错误及产品反馈，不以规划拒绝替代执行错误 |
| `native_physical_reuse` / `native_physical_adaptive` / `native_physical_optimizations` | IT：分别拥有 Exchange/Hash 复用，coalesce/广播，窄管线/Union/计算键及组合 | 各自独立双 Worker fixture，原优化断言按组迁入，保持 60 秒超时；`native_window_group_limit` 独立 |
| `pg_resident_windows` / `pg_resident_relations` / `pg_resident_values` / `pg_resident_aqe` | E2E：分别拥有窗口、关系组合、值/参数及 live AQE | 从默认大包迁出，独立模块显式接收夹具；原断言、SQL、双 Worker/三分区和超时保留，逐项边界见[入口说明](runner.md#resident-专项的夹具与公共检查) |
| `pg_native_query` / `pg_native_query_*` | E2E：基础查询/Explain、标量参数、Join、作用域/集合、窗口、聚合各自拥有原生交接断言 | 各自独立的 fixture 会话，原双 Worker/五分区与 180 秒超时保留；缓存撤权随 Prepared Statement 归属迁移，公共 oracle/Explain helper 不执行其他场景；见[入口说明](runner.md#resident-专项的夹具与公共检查) |
| `pg_resident_protocol` | E2E：正式 PG 协议和故障生命周期 | `pg_resident_lifecycle.py` 拥有断言，调用方继续拥有进程/会话清理；连接替换同步到 query/failed helper |

`pg_native_query*` 的 E2E 只固定公开原生入口、编译/Explain/执行交接、精确结果与错误、Describe/缓存/权限/取消行为。移除固定 Stage 数/ID、片段 scope/protocol 编号和过时策略文案，也不把无 Gather 或共享 producer 数量当成所有合法优化配置的硬要求；这些内部合同由 `native_physical_contract`、`native_physical_pipeline`、`native_physical_reuse`、`native_physical_optimizations`、`native_fragment_codec`、`task_protocol` 及 Worker 合同按各自实际范围负责。取消场景从实际 Explain 读取 result-stage/task 身份后等待其真实派发，不用旧 Stage/task 编号推测。

PG 优化场景不再断言已无生产输出者的旧 `auto MapJoin build=... stored_bytes=...` 或优化器描述文字；正式入口保留原 SQL 行袋、当前 native 计划及显式开关验证，分布证明、统计和合法广播侧由物理管线的合同与自适应组维护。生命周期组显式准备原来由 SQL 大包提供的 oracle orders 视图，不依赖另一测试先运行。

拆解不新增产品能力。具名入口的旧报告只证明当时范围；今后不能用单独的 `worker_execution`、`native_physical_pipeline` 或 `pg_resident` 通过替代迁出场景。CMake 保留原超时和已有资源约束，新入口沿其来源的资源需求注册；验证选择按实际改变的行为取并集，不为拆文件重跑未改变的全仓测试。

## 8. resident 专项分段计时

显式计时不改变注册、断言或隔离，默认关闭：

```sh
LEMO_RESIDENT_TIMING=1 python3 scripts/run_tests.py --tests pg_sql_udf pg_window_initialization --list
LEMO_RESIDENT_TIMING=1 python3 scripts/run_tests.py --tests pg_sql_udf pg_window_initialization
```

每个入口在自身输出目录写 `timing.json`；正常返回及可捕获异常在清理后记录，SIGKILL/强制超时不保证生成。data_preparation、服务启动、frontend 初始化/启动、source_binding、oracle_start、scenario_execution 与 cleanup 分开计时；同阶段多次进入累计，正文包含准备、SQL 和校验，不是纯引擎时间。

计时不含 Python 启动/import 和计时文件写出，不能把与整项墙钟的差值全部归为解释器开销。`body_ok`、`cleanup_ok` 与实际测试结果分别判断，失败或未完成场景不能作为成功样本。

<a id="9-resident-来源绑定的进程开销"></a>
## 9. 来源绑定的辅助检查

resident fixture 的来源绑定复用只改变准备组织，仍保持原始 DDL、连接/事务、Schema、权限与错误检查。辅助入口为统一脚本中的 `resident_binding`，先 `--list` 再按实际影响执行；它不是未注册的手动脚本，也不代表整个 SQL 专项通过。来源绑定时间与测试/查询总耗时分开，不把减少子进程数直接视作引擎性能收益。

## 原生查询与故障夹具

PG adapter、原生算子/分析及来源布局测试使用 NativeQuery/SourceBinding。原生格式往返和拒绝合同归 `native_query_contract`；Parquet footer 统计归扫描测试；消费和固定快照场景调用生产原生编译器。计划说明与策略验证使用 master ExplainPlan、cluster-sql 和注册 Worker。SQL 解析由 PG 测试覆盖。

Worker 测试链接生产 `lemo_worker`。worker_server_fixture 提供资源与故障宿主，执行同一生产 Worker；资源脚本通过 `protocol_wire_fixture resource-task` 取得固定 constant/long/oom 场景。协议拒绝用例核对无效载荷，CloseQuery/Ack 核对队列、期限与取消，AttemptTimings 核对计时。

cluster_service 与跨主机调度场景提交有效 NativeQuery，通过测试 principal 选择故障形状；query_status/cluster-status 使用生产协议续租。活查询输出失效修复与 master 退出后查询失败分别验证。控制台预置数据由 metadata_seed_fixture 准备；传输/provider 单元测试不替代真实 HDFS/S3 服务验收。

原始 TPC-DS 本机观测入口 `pg_resident --case tpcds-local` 可用 `LEMO_TPCDS_AQE=on|off` 显式选择 AQE，默认仍为 off；结果须检查 observation/report.json 的逐查询执行与比较，runner passed 本身不表示全部 SQL 正确。

## 固定测试基线

首轮 SF10 单轮 lemo 与历史 Spark 的混合来源基线见[项目 README](../../README.md#第一轮测试基线)。它单独保留，不作为标准 nightly 完整轮次记录；原始被测版本及每个引擎的来源不得随最新 main 更新而改写。
