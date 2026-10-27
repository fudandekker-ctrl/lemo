# M02：类型化 master–worker 分布式计算

状态：已完成。最终版本 `af98363` 的完整回归 39/39 通过，耗时 520.50 秒，无跳过；源码及二进制摘要与受测版本一致。范围以 [M02 任务卡](M02-master-worker-compute.md)及[标准设计 9.1—9.6](../design/distributed-execution.md#91-分布式计算模型已确认决策)为准。

## 交付行为

PG 17.4 的实际 Plan/Expr 经公共 BoundPlan 适配进入带 Schema 的 Dataset/Operator 计算图；默认扫描、聚合、Hash/Broadcast Join 和 Join 后聚合共用该路径。窄依赖递归收集连续计算，Exchange 和必要语义验收划分 Stage，按逻辑分区展开端口化任务。每个 Exchange 独立保存桶数及键，物理任务读取范围与 Worker 槽位分开。

Worker 在任务连接本地绑定稳定字段、扫描与函数，构造 DuckDB v1.4.3 原生逻辑树，交给 `LogicalPlanStatement → PendingQuery → 优化/物理计划 → Executor`。计算不需要生成再解析 SQL；存储扫描配置、临时表承接、Parquet COPY 和 Hash 输出适配仍使用既有存储接口。共享实例预算及每任务连接保持不变。

多输入与真正多输出进入真实执行。全部派发输出在临时目录完成后统一发布与验收；一个根失败不能选择部分成功输出。Coordinator 根据保存的读取规格绑定完整有效 Attempt，输出丢失后沿同一 Stage/分区映射重算，保留轮次、预算、围栏、FIFO 与释放机制。

## 完成标准与证据映射

| 任务卡要求 | 实现入口 | 验证范围 |
|---|---|---|
| Dataset/Operator、稳定多端口、图/Schema/字段/覆盖/环校验 | `plan/dataset.hpp`、`plan/dataset_graph.cpp`、`protocol/local_plan.cpp` | `local_plan`、`dataset`、`typed_execution`、`bound_plan` 拒绝非法图和绑定 |
| Spark 风格父分区映射与窄依赖 Stage 收集 | `dependency_parents`、`master/planning/compute_graph.cpp` | Filter/Project 融合、Join→同键 Aggregate 共 Stage、两父范围合并、空父集合 Union；必要溢出验收仍分开 |
| 独立 Exchange/读取/任务布局 | `plan/typed_execution.cpp`、`master/planning/compute_graph.cpp` | 同图 3/5 桶 Exchange、多端口不同布局、不同桶合并、Join 配对约束和完整 Broadcast/Gather |
| Worker 直接原生执行与可重现依赖 | `worker/local_plan.cpp`、`executor/native_plan.cpp`、bootstrap/CMake | `native_plan`、`worker_local_plan`：真实扫描/Filter/Project/Aggregate、稳定字段、批次、NULL/空、错误、取消和后续健康连接 |
| 正常入口及跨 PG/DuckDB 语义 | `frontend/sql.cpp`、PG 导出器、`master/planning/{bound_plan,logical,defaults}.cpp` | `pg_relational`、`pg_aggregation`、`bound_plan_network`、`bound_aggregation_network`、`network_cluster`；双向 EXCEPT ALL，Hash/Broadcast、自连接、Join 后聚合、精度/溢出及 COUNT 边界 |
| 多输出真实运行及失败原子性 | Task v2、`worker/task_execution.cpp`、共享结果验收 | `worker_local_plan` 的双根 3/5 桶、第二根失败清理、部分选择拒绝；`typed_execution` 自动多输出 Stage |
| 同图修复及既有执行控制保持 | Coordinator、network scheduler、Stage/Attempt/checkpoint | `typed_execution` 删除生产块和镜像后修复；`typed_recovery` SIGKILL/resume、同身份 Worker 重启、镜像复用、预算/响应丢失；`network_cluster`、`cluster_service`、`scheduler_retry` 等保留在途取消、FIFO、真实进程故障及迟到结果 |
| 显式版本与旧资料兼容 | 计划/Task/Result/checkpoint 编解码与恢复 | `frontend`、`task_protocol`、`worker_local_plan`、`coordinator_checkpoint`、`dataset`、`network_cluster` 覆盖版本/旧格式恢复/畸形拒绝；未知格式先于恢复执行与清理拒绝 |
| 文档、制品及范围准确 | 标准设计、协议/Worker/执行计划/前端说明、本页与验证 JSON | 已记录实际测试、制品摘要、错误及限制；开发历史见 [进度](M02-progress.md) |

## 协议与依赖

- 公共单表 BoundPlan v1/v2 编码保持兼容；双来源新增 v3，保存每侧 Schema/固定快照及关系身份。Master 解析实际范围并检查来源，固定读取不跟随 latest。
- 局部计划为 `CSPARK_LOCAL_PLAN 1`；类型化 Task/Result v2；执行恢复为 `CSPARK_EXECUTION_PLAN 3`。远程封装保持 v5，新集群准入要求任务能力 2。旧 SQL 任务/计划仍按原契约恢复；显式 `cspark::legacy` 和非空自定义 `map_sql` 保留兼容。
- DuckDB v1.4.3 官方库及匹配源码头固定 checksum，源码归档 SHA-256 为 `b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`。PG 固定 17.4，Python/私有 PG 仍为编译运行依赖。

## 复现与验证记录

```sh
python3 scripts/bootstrap_duckdb.py --cpp
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j 4
python3 scripts/check_module_boundaries.py
ctest --test-dir build --output-on-failure -j 1 --output-junit /ABS/PATH/runs/m02-final-junit.xml
```

完整测试包含可选的 Python/Iceberg/S3 fixture；本次配置全部启用，不以仅 C++ 子集代替完整验收。可选依赖准备方法与配置见 README 及原扫描/存储测试说明。最终命令、39 项逐项结果、平台、提交及制品摘要见 [M02-validation.json](M02-validation.json)。完整回归原始记录位于 `runs/m02-final-regression.log` / `runs/m02-final-junit.xml`；完整成功输出另存于 `runs/m02-final-ctest-detail.log`，避免 JUnit 的 1024 字节裁剪丢失故障断言摘要（均为忽略的本机文件）。

此前一次全量检查为 38/39：集群服务仍断言已支持的自连接必须失败，实际查询成功。更新测试为真实集群 Join 后聚合正例和未支持的 LEFT JOIN 拒绝；聚焦检查通过后，针对最终测试制品重新运行一次完整回归并通过。没有修改执行逻辑、删除故障场景或放宽超时。没有 bootstrap 故障，原失败日志保留在 `runs/m02-pre-final-*`。

## 范围与限制

验证限本机 macOS ARM64、真实进程及回环 TCP；不是物理多主机、Linux 原生 ABI、Spark SQL 全兼容、规模容量或性能保证。标准设计仍是目标角色边界，当前入口在 Coordinator 内组合编译器，尚非独立 PG 协议 frontend。

PG SQL 支持单表及两来源单等值 INNER JOIN（含自连接）的列投影、单键/全局 SUM/COUNT/MIN/MAX；单表保留既有受限 HAVING。Join HAVING、外连接、多等值键、DECIMAL 来源/算术、INSERT SELECT、AVG、任意 UDF/子查询等仍明确拒绝。底层类型化表达式能力不自动扩大 SQL 范围。SUM 使用有界 DECIMAL 状态，局部超界即失败，即使其他分区可以抵消；COUNT 合并先验收 BIGINT 范围。合法数据下结果按袋语义校验，不承诺无 ORDER BY 的顺序。

多输出根允许重复执行纯计算，不承诺共享执行或缓存。保留 Coordinator 输出镜像作为恢复资产，Worker 正常直接读取生产者数据；未开展通用 Shuffle 服务重写。重启不会自动删除旧 Worker session 的恢复/诊断目录，当前查询槽位与 Coordinator 中间文件释放不等于全局旧目录垃圾回收。缓存复用、AQE、性能基线、推测执行、公平池、扩缩容、HA 均未加入本目标。表提交仍归原 TM/事务路径，不等同于 Task 成功。

实现基线 `5fe4f58`，实现提交从 `01feceb` 至 `8ee74cf`（12 个完整行为提交）；集群服务验收断言更新为 `af98363`；后续文档/验收提交单列。全部本地提交，未 push。
