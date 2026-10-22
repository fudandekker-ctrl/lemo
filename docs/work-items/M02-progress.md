# M02 实施进度与验证证据

2026-10-22，基线 `5fe4f58`。本页是实施进度，不是 M02 最终验收；范围与完成标准仍见 [M02](M02-master-worker-compute.md)。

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

类型化 `TaskOperation::LocalPlan` 已接入 `execute_task`、WorkerServer 网络派发、结果登记和 Attempt 检查点。Task v2 声明输入端口索引和独立 Single/Hash 输出布局，Result v2 按端口与分区标识输出；v1 格式保留。Worker inventory 能力升级到 2，新 master 拒绝只支持 v1 的 Worker 注册。任务及协议格式见 [任务协议](../task-protocol.md)。

原生结果流用 Appender 写到同一实例的独立任务临时表连接，避免生成计算 SQL；输入全部行在下游过滤前验证非空与 DECIMAL 契约，输出批次也检查根 Schema、非空及 DECIMAL 范围。输出分桶与 Parquet COPY 仍由固定 Hash 布局适配完成。计算与输出连接均登记到任务取消路径。临时表连接在该输出根结束后关闭，共享实例和 spill 保留。

`worker_local_plan` 聚焦验证已扩展：实际 Task v2 编解码与执行、两个输出端口分别使用 3 桶和 5 桶（8 个完整输出）、第二个根真实类型转换失败后无成功目录/临时目录、丢失必需块与跨端口输出拒绝、回环 WorkerServer 真实 RPC 执行及下载、Attempt reservation/request/selection 记录与加载、部分结果检查点拒绝、查询释放后所有端口对象不可读取。`task_protocol` 和 `cluster_registry` 受影响聚焦检查通过。

本轮发现并修复清理路径原先只匹配 `-part-` 前缀；类型化多端口改用独立 `-port-` 前缀并实测查询释放。Coordinator 远端结果和恢复校验已共用端口布局检查，但 ExecutionPlan/Stage 还未携带新字段，当前网络证据是直接任务 RPC，不能代替 Coordinator 主路径验收。

## 类型化 Stage、Coordinator 与同图修复

`PlanStage/PlanTask` 已接入类型化局部计划、端口读取、独立 Exchange 定义和输出布局；生产引用含输出端口，最终收集指定结果端口。`plan_task_spec` 为派发、Stage 统计和恢复校验提供同一个协议契约。类型化 Stage 不依赖旧 SQL 或单一 Schema 摘要，旧 v1/v2 计划保留原路径；新计划保存为 v3。端口化格式及拒绝边界见 [执行计划](../execution-plan.md)。

Coordinator 依现有 Stage 轮次、Attempt 预算、镜像回退和取消机制执行新任务。输入块丢失时复用原 Stage/Task 重算和重绑定；远端输出键、镜像文件名、恢复下载暂存和输出统计均加入端口身份，避免相同桶号的端口覆盖。物化不可变检查也包含端口。

新增 `typed_execution` 用手工构造的四 Stage 图验证：两侧分别 Hash 3 桶，Join 后再 Hash 5 桶，最后按 key 聚合；源 Stage 同时执行普通行输出和 CountStar 输出。结果按指定端口收集，双向 EXCEPT ALL 与单机 DuckDB 一致（NULL、重复键、NULL 聚合参数）。测试通过资源回调在派发消费任务时删除上游数据与 master 镜像，确认真实 fetch 失败触发同图上游新 Attempt、端口重绑定和正确结果；加载完整 Coordinator 检查点及查询发布回执也通过。畸形端口、桶布局、Schema、覆盖及 Exchange 身份在派发前拒绝。

本切片聚焦 `typed_execution`、`coordinator_checkpoint`、`stage_statistics` 3/3 通过；模块边界检查通过。仍未运行最终完整回归。这是 Stage/Task 主路径证据，计算图到 Stage 的自动规划和 PG 入口仍待后续。

## 尚未完成

带端口的 Dataset/Operator、Spark 风格窄依赖组合与自动 Stage 划分、既有聚合/Join 及 PG Join 后聚合入口迁移、真实 Worker 失联/重启与 Coordinator 中断续跑的新路径验证、完整语义验收和最终回归均未完成，不能据此宣称 master–worker 全链路达成。
