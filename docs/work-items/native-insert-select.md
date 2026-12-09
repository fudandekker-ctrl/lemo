# 原生 INSERT SELECT

本文记录 M4 INSERT 的实现和当时的端到端验证。当前标准 Iceberg 写入入口、提交与恢复见[内部表指南](../guides/tables/internal.md)。M4 整体切换记录见[迁移跟踪](native-planning-completion.md)。

## 实现合同

PG继续解析、绑定和检查原始INSERT及输入SELECT权限，adapter将输入SELECT交公共原生Analyzer，
独立保存固定目标binding。StatementPlan不把INSERT塞进查询图；目标Schema、snapshot与注册内部表资格
仍由既有入口和写入解析回调检查。Describe返回NoData，实际Execute沿原操作身份提交。

master的`plan_table_output`保留native_fragment计算签名和payload，不通过目标名称、ID或NOT NULL
重写计算语义。目标按位置检查精确类型/列数与合法字段ID，独立存入TableOutput；终端Task输出必须Single。
Worker恢复原生图并验证真实chunk，再由既有DuckDBShuffleWriter/ParquetOutputWriter写出目标名称与field IDs；
Immediate模式及目标NOT NULL验收与旧表输出一致，空结果仍有目标Schema文件。

native_fragment+table_output组合使用Task23，实际图继续格式1..15；普通SELECT及历史Task含义不变，
旧Worker22在派发前拒绝新组合。协议字段见[Task23](../reference/protocols/task.md#task-v23-原生片段表输出)。

不改变完整文件/Manifest发布、取消与Attempt选择权威。选中终端清单继续交
`InternalTransaction.prepare → seal → commit`，提交结果未知和冲突保持既有错误类别。
Worker的NativeTableWriter仍为Hudi已有Parquet完成后回调，不引入第二个chunk写入或事务权威。

## 源码依据与保留差异

固定PostgreSQL17.4：`src/backend/parser/analyze.c::transformInsertStmt`与
`src/backend/executor/execMain.c::ExecCheckPermissions`，采用原始目标/输入绑定和权限检查职责；
本项目业务Portal外部分派仍不运行PG ModifyTable/Executor。PG目标约束范围保持既有受限INSERT合同。

固定DuckDB2.0.0：已检查`modules/query/execution/src/physical_plan/plan_insert.cpp`、
`modules/query/execution/src/operator/persistent/physical_insert.cpp`及`test/sql/insert/test_insert_query.test`。
本批复用原生SELECT数据流、类型计算与已有Parquet写出，保留本项目分布式表提交；
不迁入DuckDB本地storage INSERT事务。没有名为NativeDuckDBBatchOutput的当前接口。

本项目调用链：`modules/frontend/postgres/src/pg/plan_adapter.c` → `modules/query/plan/src/statement.cpp` →
`modules/application/src/cluster.cpp`写入resolver → `modules/query/lowering/physical/src/output.cpp` →
`modules/cluster/protocol/src/task.cpp` → `modules/cluster/worker/src/fragment_execution.cpp` → 既有选中清单与内部事务。

## 验证状态

已验证协议组合roundtrip、降级/目标类型与宽度拒绝，及独立网络入口
`--table-output-only`的真实Worker重复/NULL、空结果、NOT NULL拒绝、目标名称/非连续field ID和旧Worker22派发前拒绝。
master上下文与PG适配测试同时覆盖保存计划、固定目标和缓存源查询重绑。

统一runner报告`20261029T202410Z-d83df480`中，`pg_native_insert`、旧`pg_internal`、
`native_analysis`、`pg_adapter`、`insert_context`、`task_protocol`、`cluster_registry`、
`native_table_output_network`和`pg_native_subqueries`通过，documentation检查通过。
覆盖NoData/行数、参数、Portal重放、权限撤销、提交重试、取消、提交未知及PG后端退出恢复。
该轮module检查遇到并行新增raw源尚未登记的中间状态；完成登记后，报告
`20261029T202701Z-4585a0f7`的模块检查通过，前一轮不能称整轮通过。

首次真实PG测试还暴露无typmod整数SUM的原生缺口；按既有有界SUM合同补齐最终公开结果的
checked DECIMAL(38,0)边界，内部HUGEINT仍不公开。空/NULL、超BIGINT精确结果、超38位报错及
派生表、scalar SubLink、窗口/HAVING组合已有所选证据，合同见[语义差异](../reference/type-semantics-differences.md)。
CLI 普通 SQL 入口和完整迁移矩阵超出该次验证范围。

最终本批准备报告`20261029T202855Z-f8f3d1ad`与交互报告
`20261029T202915Z-7407a357`通过；后者在端点独占修正后覆盖完整transport、旧typed执行、
原生INSERT、raw SQL与特殊子查询网络场景及模块/文档检查。上述证据为单机独立进程，
不外推物理多机、容量或全迁移完成。
