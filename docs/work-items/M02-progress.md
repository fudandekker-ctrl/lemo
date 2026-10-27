# M02 实施进度与验证证据

2026-10-22，基线 `5fe4f58`。本页按阶段保留历史实施进度，早期“尚未完成”描述属于当时状态；最终验收见 [M02 交付](M02-result.md)及[验证 JSON](M02-validation.json)。范围与完成标准仍见 [M02](M02-master-worker-compute.md)。

## 原生 DuckDB 入口

已加入 `DuckDBExecutor::query(DuckDBPlan)`。Worker 本地工厂在该任务连接上构造逻辑树，执行器解析根类型后交给 `LogicalPlanStatement → PendingQuery → ExecuteTask → Execute → Fetch`，保留共享实例、每任务连接、并发执行保护、永久停止及目标连接中断。工厂不跨网络发送。原有 SQL 入口保留，分布式主路径暂未迁移。

依赖仍为官方 v1.4.3 动态库。`bootstrap_duckdb.py --cpp` 另外校验源码归档 SHA-256 `b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`，只提取匹配头文件。原生接口明确依赖该版本 C API 内部的 `Connection*` 和 `DataChunk*` 句柄表示；不是稳定插件 ABI。当前编译、链接和运行证据仅覆盖 macOS ARM64、官方 universal 库；Linux 原生路径尚未验证。

聚焦用例 `native_plan`：真实 Parquet 扫描，由 Relation/TableFunction 对象绑定扫描元数据，直接构造原生 Filter、Project、Aggregate；局部计算不经 SQL 文本生成或解析。辅助 SQL 只准备 fixture 及检查连接健康。覆盖跨批次读取、NULL、空过滤、空 SUM、聚合函数本地绑定、错误输入类型、绑定异常、回调取消、长聚合计算中断、取消后复用及永久停止。输入稳定字段适配、生产 Worker 输出发布和多根执行尚待后续实施。

复现：

```sh
python3 scripts/bootstrap_duckdb.py --cpp
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build --target native_plan_test executor_test -j 4
ctest --test-dir build -R '^(native_plan|executor)$' --output-on-failure
python3 scripts/check_module_boundaries.py
```

开发中 `executor` 通过；`native_plan` 最终改动后的聚焦检查通过；模块边界检查通过。完整回归尚未运行，留到 M02 最终代码、文档和环境准备完成后。一次新用例失败来自测试期望值算错（排除 NULL 行后的 SUM 应为 49,499,945），修正断言后通过；不是 bootstrap 失败或引擎语义修改。

独立入口试验发现，在 `RunFunctionInTransaction` 内调用会自行绑定的 `TableFunction` 会重复获取连接锁而挂起；已将 Relation 初始化放到外层，再在事务中绑定 QueryNode。测试执行入口沿同一修复路径。不要在持有 ClientContext 锁时调用自动绑定接口。

## 类型化局部计划契约

新增 `protocol/local_plan.hpp`：局部输入端口、类型化节点、稳定字段引用、输出端口及必需性。支持描述 Input、Filter、Project、Aggregate、InnerJoin、UnionAll，允许多输入与多个真正输出根；不包含文件位置、Attempt、槽位或运行状态。表达式复用公共 `BoundExpression`，以子输入序号和稳定字段 ID 绑定，不使用 SQL 限定名。

`validate_local_plan` 校验版本、Schema、字段/类型/可空性、端口唯一性、节点依赖、环、算子输入输出数量及可达性；序列化为独立 `CSPARK_LOCAL_PLAN 1` 格式，限制负载、字符串、表达式深度与总项数，拒绝未知版本和尾随字段。`local_plan` 聚焦测试通过：双输入 Join 与聚合的双输出根往返，以及环、错误字段、输入序号、Schema、端口、孤立输入与协议版本拒绝。此时仍只是共享值契约，尚未嵌入 Task，也不代表 Worker 已执行这些节点。

## Worker 本地类型化适配

`worker/local_plan.hpp` 在 Worker 的本地任务连接中绑定输入端口，将局部节点转换为 DuckDB 原生逻辑算子。扫描通过对象接口绑定，表达式/函数在活动事务中本地绑定；各扫描使用共同父 Binder 分配表身份，字段以输入序号和稳定 ID 映射至原生 ColumnBinding。按声明输出根执行，多个根允许重复纯计算，不承诺缓存或共享执行。

`worker_local_plan` 聚焦测试通过：真实双侧 Parquet 的 Join 后 SUM、重复键与 NULL、空侧输入与空 SUM、分组聚合、精确类型算术投影、UnionAll、重复输入绑定拒绝及连接健康。局部计算未生成或解析计算 SQL。独立输入端口、输出根与 native root Schema 已核对，但 Task 网络协议及原子多端口发布尚未接入。DECIMAL 的完整溢出验收边界及源非空约束仍待主路径实现与验证，不能把这些聚焦测试写成 M02 最终语义验收。

开发发现并修复：标量函数的 Catalog 绑定需要活动事务；既有表达式工厂的算术结果可能提升为 DECIMAL，适配器显式保留其目标类型转换，不能假设 DuckDB 函数的默认返回类型与协议相同。

复现：`cmake --build build --target worker_local_plan_test -j 4`，`ctest --test-dir build -R '^worker_local_plan$' --output-on-failure`，`python3 scripts/check_module_boundaries.py`。

## Task v2、多端口发布与 Attempt 恢复

类型化 `TaskOperation::LocalPlan` 已接入 `execute_task`、WorkerServer 网络派发、结果登记和 Attempt 检查点。Task v2 声明输入端口索引和独立 Single/Hash 输出布局，Result v2 按端口与分区标识输出；v1 格式保留。Worker inventory 能力升级到 2，新 master 拒绝只支持 v1 的 Worker 注册。任务及协议格式见 [任务协议](../reference/protocols/task.md)。

原生结果流用 Appender 写到同一实例的独立任务临时表连接，避免生成计算 SQL；输入全部行在下游过滤前验证非空与 DECIMAL 契约，输出批次也检查根 Schema、非空及 DECIMAL 范围。输出分桶与 Parquet COPY 仍由固定 Hash 布局适配完成。计算与输出连接均登记到任务取消路径。临时表连接在该输出根结束后关闭，共享实例和 spill 保留。

`worker_local_plan` 聚焦验证已扩展：实际 Task v2 编解码与执行、两个输出端口分别使用 3 桶和 5 桶（8 个完整输出）、第二个根真实类型转换失败后无成功目录/临时目录、丢失必需块与跨端口输出拒绝、回环 WorkerServer 真实 RPC 执行及下载、Attempt reservation/request/selection 记录与加载、部分结果检查点拒绝、查询释放后所有端口对象不可读取。`task_protocol` 和 `cluster_registry` 受影响聚焦检查通过。

本轮发现并修复清理路径原先只匹配 `-part-` 前缀；类型化多端口改用独立 `-port-` 前缀并实测查询释放。Coordinator 远端结果和恢复校验已共用端口布局检查，但 ExecutionPlan/Stage 还未携带新字段，当前网络证据是直接任务 RPC，不能代替 Coordinator 主路径验收。

## 类型化 Stage、Coordinator 与同图修复

`PlanStage/PlanTask` 已接入类型化局部计划、端口读取、独立 Exchange 定义和输出布局；生产引用含输出端口，最终收集指定结果端口。`plan_task_spec` 为派发、Stage 统计和恢复校验提供同一个协议契约。类型化 Stage 不依赖旧 SQL 或单一 Schema 摘要，旧 v1/v2 计划保留原路径；新计划保存为 v3。端口化格式及拒绝边界见 [执行计划](../reference/protocols/execution-plan.md)。

Coordinator 依现有 Stage 轮次、Attempt 预算、镜像回退和取消机制执行新任务。输入块丢失时复用原 Stage/Task 重算和重绑定；远端输出键、镜像文件名、恢复下载暂存和输出统计均加入端口身份，避免相同桶号的端口覆盖。物化不可变检查也包含端口。

新增 `typed_execution` 用手工构造的四 Stage 图验证：两侧分别 Hash 3 桶，Join 后再 Hash 5 桶，最后按 key 聚合；源 Stage 同时执行普通行输出和 CountStar 输出。结果按指定端口收集，双向 EXCEPT ALL 与单机 DuckDB 一致（NULL、重复键、NULL 聚合参数）。测试通过资源回调在派发消费任务时删除上游数据与 master 镜像，确认真实 fetch 失败触发同图上游新 Attempt、端口重绑定和正确结果；加载完整 Coordinator 检查点及查询发布回执也通过。畸形端口、桶布局、Schema、覆盖及 Exchange 身份在派发前拒绝。

本切片聚焦 `typed_execution`、`coordinator_checkpoint`、`stage_statistics` 3/3 通过；模块边界检查通过。仍未运行最终完整回归。这是 Stage/Task 主路径证据，计算图到 Stage 的自动规划和 PG 入口仍待后续。

## Dataset/Operator 自动 Stage 规划

原 `DatasetGraph` 接口演进为 v2：Dataset 只记录 Schema、逻辑分区与固定源范围；Operator 独立持有类型化转换及输入/输出端口；Exchange 独立表达父 Dataset、布局及键字段。v1 SQL 构造辅助接口保留兼容分支，并拒绝混入 v2 字段。依赖默认一对一，也支持显式父分区集合、空父集合及多输入 Range 风格映射。

`master/planning/compute_graph.cpp` 递归收集窄依赖，按 Exchange 构造生产 Stage，将父分区映射展开到端口读取规格。普通 Filter/Project 与行级 Union 可融合并合并源范围；聚合/可能溢出的表达式、多输出完整验收，以及多父 Join 配对语义所需边界保留。发现某个任务需要非行级语义边界后，统一重建该 Stage 的所有任务片段，避免分区间计算形状不一致。只保留结果祖先工作，未引入缓存复用、AQE 或性能基线。

计算图校验覆盖生成关系唯一性、端口及 Schema、源分区覆盖、窄依赖/桶映射、Exchange 身份和环；Join 沿字段来源追踪已证明分布，拒绝两侧 Hash 桶数/消费映射不相容（即使各自覆盖完整）。局部计划也拒绝将聚合或可溢出节点直接接到可能掩盖错误的下游节点，要求先输出验收。

`typed_execution` 真实回环运行新增：自动三 Stage 的 Filter→Project 多输出源 / 双侧 Hash Join→同键 Aggregate、完整右侧 Broadcast Join、合并三个父 Join 分区并保持配对、源 Filter/Project 两父范围合一（仅一个 Stage）、带空父集合的多输入 Union（一个 Stage 三任务）。结果与手工 Stage 同样对照 DuckDB 袋语义；Join 后同键聚合没有机械增加 Exchange。畸形生成图、循环、不完整映射和不兼容 Join 布局在派发前拒绝。相关聚焦 `typed_execution`、`dataset`、`local_plan`、`worker_local_plan` 通过；模块边界检查通过。最终完整回归仍未运行。

## 公共单表 BoundPlan 原生主路径

`lower_bound_plan` 现在经 `build_bound_graph` 生成 v2 计算图并统一编译为类型化 Stage。移除了该主路径的聚合/投影计算 SQL 生成；公共 BoundPlan v1 单 SUM/投影和 v2 多聚合/HAVING 均使用原生执行。源 Schema、稳定字段及快照核对仍先于图构造。私有 `graph_builder.hpp` 只组合既有 Dataset/Operator/Exchange，不引入第二套运行模型。

局部 COUNT 使用原生 BIGINT 状态，最终 SUM 扩为 DECIMAL(38,0)，再用类型化 Coalesce(0) 与受检 BIGINT cast；原子输出验收位于 HAVING/裁剪之前。SUM 局部和合并精度由原生批次验收保持，底层 HUGEINT 溢出照常传播。安全的数值加宽与可能溢出的转换分开处理，避免常量提升制造额外验收 Stage。Coalesce 和宽类型 DECIMAL 整数字面量均显式校验/编码/绑定。

聚焦 `bound_plan`、`bound_plan_network`、`bound_aggregation_network`、`frontend` 和真实 `pg_aggregation` 全部通过。覆盖原生局部/全局/多聚合、NULL/空输入、隐藏 SUM/HAVING、HUGEINT 及 38 位状态溢出、合成 COUNT 状态的 BIGINT 最大值/溢出、真实 Worker SIGKILL 重试；真实 PG 还覆盖 TEXT Unicode、BOOL/DATE、内部/外部固定来源与 schema/type 对照。

原有 4 桶→2 消费任务和共享 FIFO 修复用例已迁至公共计算图构造器：故障由测试调用方在实际消费派发前删除生产块和镜像，保留 pending 同级任务、上游重算、Stage 轮次、物化 generation 与全局预留释放断言，不再靠注入计算 SQL 制造等待。旧 SQL 任务协议/恢复的独立兼容用例保留。

## 原生多来源 LogicalPlan 迁移

`lower_logical_plan` 已移除扫描、聚合及 Join 的计算 SQL 拼装，统一调用 GraphBuilder / DatasetGraph。支持 Hash/Broadcast Join 后 SUM/COUNT/MIN/MAX，多聚合复用同一套局部状态、最终合并和类型/溢出验收。源字段按关系身份与字段 ID 映射到稳定的内部字段，解决左右来源同名/同 ID；输出保持用户 Schema。

Join 后按等值键聚合时保留 Hash 分布；不同键及全局聚合分别补 Hash/Gather。Broadcast 右侧完整读取、左侧固定合并父范围，保留原 Auto 阈值和实际 probe 任务数。发现原有来源列表支持重复文件的袋语义后，将覆盖校验改为逻辑分区/输入索引身份，而不是用物理路径去重；网络读取仍按每个出现次数绑定/读取。

`typed_execution` 新增真实 Worker 验证：重复文件、多输入重复键/NULL、Hash/Broadcast Join 后多聚合、换键的第三次 Hash Exchange、全局聚合及空 Join 全局结果。以单机 DuckDB 双向 EXCEPT ALL 对照。另有两个可相互抵消的宽 DECIMAL 乘法参数，确认在逐行独立验收 Stage 失败，未进入后续 SUM。

聚焦 `typed_execution`、`bound_plan`、`frontend`、`bound_aggregation_network` 通过；受此主路径与字段契约变化影响的 `network_cluster` 广泛回归通过（约 197 秒，原有故障/取消/恢复场景保留）。一次新算术用例断言曾过度限定为适配层错误文本，实际由 DuckDB 自身先报 DECIMAL multiplication Overflow；已保留两个有效溢出来源并增加失败 Stage 身份及未发布结果断言后通过。不是环境/bootstrap 失败，也没有放宽时间限制。模块边界检查通过。

## 公共双来源 BoundPlan v3 契约

新增 `plan/bound_relational.cpp` 的有界文本编解码，公共 v3 保存两侧关系身份、Schema、固定快照和类型化 Join/Filter/Group/Projection；实际文件范围、对象位置和统计信息只能由 Master 解析。`build_logical_graph` 将已有多来源 lowering 暴露为统一计算图入口，公共 v3 与原生 LogicalPlan 复用该入口及策略诊断。没有复制 Stage 或执行逻辑。

补上公共表达式语义门：绑定的来源关系映射为局部 child ordinal 后复用现有表达式验证，拒绝错误参数个数、类型、NULL 声明和未知算子。`bound_plan` 覆盖 v3 往返、双固定快照、缺失/过期绑定、非连续字段 ID、禁止物理来源、畸形表达式和截断/尾随协议；`typed_execution` 的 Hash/Broadcast Join 后多聚合改由公共 v3 编解码及 Master 来源解析进入真实 Worker，继续以 DuckDB 双向 EXCEPT ALL 对照袋语义。

聚焦 `bound_plan`、`typed_execution`、`local_plan`、`dataset`、`frontend` 5/5 通过（约 31 秒），模块归属及 include 边界 128 文件检查通过。未运行最终完整回归。PG 双表导出、CLI 多快照注册仍未接通，当前只证明公共 C++ 绑定与执行入口。

## PG 双来源 SQL 主路径

`pg_frontend.c` 新增真实多来源 Plan/Expr 导出，解析 HashJoin、Hash、SeqScan、Agg/Sort 以及各自 OUTER_VAR/INNER_VAR；两侧关系身份（含自连接）与物理属性槽位映射回公共 v3。私有 PG 暂禁用 NestLoop/MergeJoin 取得当前支持的真实计划，未增加 parser 回退。`relational.py` 保留稳定来源字段/NULL 声明、采用的有界 SUM 类型及 COUNT/MIN/MAX 语义，并校验聚合结果类型与 NULL/空输入元数据。

C++ 绑定入口传一个或两个固定来源的 manifest，返回后核对每侧 Schema/快照。单来源仍使用原有 v1/v2 导出和 HAVING；双来源支持单等值 INNER JOIN 的投影及单键/全局多聚合。CLI 的显式 v3 支持各关系独立内部 Catalog revision / 外部 metadata pin；自连接重复绑定须一致。外连接、多等值键、Join HAVING、函数/子查询等当前未支持形状显式拒绝。

`pg_relational` 在真实 PG 和两个进程 Worker 验证 7 类查询的 Hash/Broadcast 两种策略、直接 SQL 两种策略及内部/外部双固定来源；DuckDB 双向 EXCEPT ALL 对照，包含重复键、NULL、空 Join、换键聚合和自连接。双来源表头都前进后，仍读取计划保存的旧快照。还覆盖篡改聚合结果类型/空输入语义的拒绝。

聚焦 `pg_relational`、`frontend` 2/2 通过（约 47 秒），`pg_bound_plan`、`pg_aggregation`、`typed_execution`、`bound_plan` 4/4 通过（约 34 秒），模块检查通过。一次真实前端兼容失败是新分支在分派单表前过早拒绝 HAVING；已将此限制限定到双来源，再运行 frontend 通过。该失败不是 bootstrap/环境故障。`iceberg_scan` 另发现空来源畸形协议的断言仍限定旧“empty source”措辞，新契约正确以“empty port”拒绝；调整为共同语义前缀并完善错误诊断，重跑通过（约 63 秒），未修改底层拒绝规则。新路径没有最终完整回归。

## 默认便利入口迁移

`master/planning/defaults.cpp` 将默认 `scan_plan`、`aggregate_plan`、`inner_join_plan` 转为类型化 LogicalPlan 并复用统一计算图；Coordinator、网络 `run-aggregate` / `run-join` 和本地 multiprocess 聚合自动进入新路径。保持固定 BIGINT 来源及原输出 Schema。旧 SQL 构造器归 `cspark::legacy`，仅显式兼容、写出或编辑 SQL 的故障 fixture 使用；非空自定义 `map_sql` 保留调用方显式指定的旧契约，空参数默认不走 SQL。旧保存计划恢复不调用新构造器重新规划。

测试补充默认入口的 ExecutionPlan v3/原生计算契约断言；保留旧格式统计和手工 SQL 故障用例，并将普通 Join 的协议断言迁到双输入端口。真实 Join Worker 中断用例从实际拓扑获取生产 Stage，不依赖旧编号。聚焦 `master_control`、`coordinator_checkpoint`、`stage_statistics`、`dataset`、`typed_execution`、`aggregation` 6/6 通过；`frontend` 和 `network_cluster` 2/2 通过，后者约 185 秒，包含默认执行、并发/容量、真实 Worker SIGKILL 的类型化 Join 重试，以及原 SQL 兼容恢复/预算/取消/迟到结果场景。模块归属及 include 方向 129 文件检查通过。最终完整回归仍未运行。

## 新格式进程中断与恢复

`typed_recovery_fixture` 只在测试 Coordinator 的资源预留回调中设门，等待实际生产者完整选择/镜像落盘、消费任务预留之前；生产 Worker 和执行器没有注入停顿或故障。Python 驱动 SIGKILL Coordinator 后调用正式 `resume-query`，断言保存的 ExecutionPlan v3 字节完全不变，并以 DuckDB 双向 EXCEPT ALL 校验结果。

四种情况：复用有效已选输出；同一 Worker 根目录重启（worker.id 不变、incarnation 改变）后复用镜像；重启且删除镜像后使原生产者 attempt 0 失效、按原图提交 attempt 1；原 max_attempts=1 时同样失效但不能分配 attempt 1，必须以原预算耗尽失败、保留 failed 围栏且不发布结果。成功路径校验临时镜像/depot 已释放。另从真实保存的 Task v2 请求构造独立任务，丢弃首次 submit 响应后重复提交相同契约，真实 Worker 报告 succeeded 且 executions=1，随后关闭查询。

`typed_recovery` 聚焦通过（约 2 秒），模块检查通过。早期用新 Worker 根目录的验证已加强为同一持久 Worker 身份真正重启；预算场景也检查精确的 lineage attempt-limit 错误和未产生越权预留，不能用任意失败代替预算证据。旧网络用例仍保留消费者在途时多次 Coordinator 中断、预算、迟到结果、取消和共享 FIFO 等验证。

## 最终验收

2026-10-22，M02 已完成。最终源码/测试版本 `af98363` 的全部 39 项 CTest 串行完整回归通过（520.50 秒，无失败/跳过），bootstrap、构建及模块边界预检通过；完整回归后的源码和二进制摘要与受测版本一致。逐项标准、限制和制品证据见 [交付](M02-result.md)与[验证 JSON](M02-validation.json)。

此前一次全量检查为 38/39，失败来自 cluster_service 仍要求已支持的自连接失败；保留原拒绝检查为未支持的 LEFT JOIN，新增真实集群 Join 后聚合袋语义正例，聚焦通过后针对最终制品完成上述完整回归。执行代码及超时未改，失败日志保留，未重复运行回归已覆盖的 quick。所有提交本地保存，未 push。
