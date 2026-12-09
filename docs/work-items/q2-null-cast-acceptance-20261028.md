# Q2 NULL 转换验收误触发（2026-10-28）

本文保留旧 LocalPlan 的 NULL CAST 误判与复验。后续逐值检查和强制物化的变更见[原生校验记录](worker-native-validation-20261028.md)，现行失败求值与类型边界见[语义参考](../reference/sql-semantics.md)。

## 问题和修复边界

内存态版本 Q2 的源 Stage5 仍约 7.35 秒。保存的 LocalPlan 中 Project11 含七个 CASE，ELSE 为 CAST(NULL DECIMAL(38,0) AS DECIMAL(7,2))。expression_requires_acceptance 将它认作可能失败的收窄，execute_local_output 因此物化完整聚合前投影为 checked Parquet，经 validate_chunk 逐值检查后再读入执行根 Aggregate12。此前独立 GDB 栈在 validate_chunk / ParquetOutputWriter::append / Value::ToString，属于抽样位置，不是 CPU 占比。

最小修复只在直接子节点为 Null 常量时，将 CAST 认作不需要错误验收。公共表达式和线格式不变；普通 nullable 列、非 NULL 常量收窄、可失败子表达式、非根聚合验收仍保留。此谓词也被关系优化规则使用，因此选择 LocalPlan 协议、Worker 真执行、BoundPlan 规划和类型化分布式执行四个验收入口，不扩为全仓回归。

## 固定上游源码证据

实际读取 `.deps/duckdb/v2.0.0-source.tar.gz` 的 DuckDB 2.0.0：

- src/function/cast/decimal_cast.cpp：DecimalScaleUpCheckOperator 等对非 NULL 数值检查精度与范围。
- src/include/duckdb/common/vector_operations/unary_executor.hpp：UnaryExecutor 将标量转换适配给 ScalarExecutor。
- src/include/duckdb/common/vector_operations/scalar_executor.hpp：常量 NULL 使结果为常量 NULL 并提前返回，不调用值转换操作。
- test/sql/cast/decimal_cast.test、decimal_constexpr_limits.test：缩小精度、舍入溢出和边界检查。

采用上游的 NULL 传播事实，适配到 lemo 的错误验收分类，不替换原生 cast，不整体关闭结果校验。未运行上游测试。上游测试没有据此被宣称覆盖本项目的融合路径；该路径由新增 Worker 测试单独验证。

## 验证和测量

新增协议测试区分 NULL 常量、CASE NULL fallback、nullable 列、非 NULL 收窄和可失败子表达式。新增 Worker 测试把临时路径设为普通文件，执行包含 NULL fallback 的 CASE→SUM，必须得到 3.75 且无中间物化；原隐藏中间聚合溢出测试保留。

迭代中 worker_local_plan 首次因旧“恢复远程结果”断言读取不存在查询 lock 失败。该断言属于上一轮已撤下能力，替换为远程结果标记仍可读且不生成 execution.context/tasks；下载摘要、清理和幂等释放断言不变。环境错误与产品错误另记，不把旧恢复验收算通过。

最终 Linux Release lemo SHA256 `6473d6d5cebd6265cc0529213160f984bc7b22bd1c9b22c559b3257a4665c295`，PG 扩展 `9838138d003417b0b98d08c219e6b813dcad25d745ae1c2e3d76fcc18e3a163c`，三节点核验一致，DuckDB 2.0.0 依赖未变。四项 Linux 验收最终通过；协议、BoundPlan、typed_execution 复用最终引擎的完整运行，Worker 因旧断言调整补跑。同步测试源与编译重叠曾使旧测试对象被复用，显式刷新该源的构建时间后重建 Worker 测试，最终通过（23.86 秒）；没有把先前失败改报通过。完整初次日志和 Worker 最终日志均保留。本地同四项也最终通过。未运行全仓回归。

同资源、SF10、相同本地 Parquet 与原始 Q2：

| 轮次 | C++ 秒 | Spark 秒 | 精确按序对照 |
|---|---:|---:|---|
| 首次观察 | 4.542 | 15.933 | 2513 行一致 |
| 预热1 | 3.652 | 3.247 | 2513 行一致 |
| 预热2 | 3.740 | 2.539 | 2513 行一致 |
| 预热3 | 3.664 | 2.221 | 2513 行一致 |

C++ 预热中位数从内存态基线 11.992 降至 3.664 秒，下降 69.4%；本轮 Spark 中位数 2.539 秒，C++/Spark=1.44。Stage5 销售源片段跨度中位数 7.352 → 0.651 秒，结束后剩余 Stage 时间 2.445 → 1.711 秒。每轮仍 148 任务，恢复记录写入/同步全 0；本轮没有修改分区数和 AQE 规则。源片段消除临时 Parquet 是新增测试和静态执行路径共同证明的行为，分时性能测量仍有宿主机负载和缓存波动，不能据此外推其他 SQL。

证据位于 `runs/q2-null-cast-20261028/`：四轮结果、592 个 Worker interval、协调器 trace、Spark event log、源码/制品摘要、构建/首次失败与最终测试记录、计划验收分类前后对照。HTML 预览 http://127.0.0.1:18771/report.html ，资源与数据量置顶。新建构建、Worker、协调器和 Spark 容器已停止，执行容器 OOM=false；旧数据、证据和其他进程保留。代码未提交、未推送。

模块边界、diff 和新增文档本地链接检查通过。

## 下一项的具体边界

Q2 Stage9 仍 24 任务且有一个 outgoing Exchange，片段是无分组 MIN/MAX 局部聚合。coalesce_stage_partitions 在 sink.exchanges 非空时直接拒绝；即使单独删除此门禁，无分组聚合也仍不满足当前键保持证明。它还限制单输入、公共片段、无 TopK/窗口/Join 和可证明的聚合键。不能直接删除条件：合并生产任务会改变下游 ProducerPartition 的任务/分区引用及选中输出域。

后续优先沿固定 Spark AQE shuffle partition spec 机制，先证实可将多个 shuffle bucket 合并为一个读取任务、同时保留输出 bucket 和下游引用；先覆盖单输入透传/Filter/Project 和键兼容聚合，再考虑复杂 Join。该机制尚未做上游源码核对和实现，本轮不宣称已经迁移。

逐值 DECIMAL 校验的后续方案是基于固定物理向量和有效性掩码做批量范围判断，避免 GetValue/ToString；需保持 declared precision、NULL 和已约定错误边界。先测量 NULL 误触发消除后的剩余占比，再决定是否实施，不整体移除校验。
