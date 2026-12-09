# 原生状态的列式 Shuffle 交接

## 问题与边界

此前将 pack/unpack 标量函数移到 Task 输入输出适配器后，仍为不支持的私有布局逐值创建单值 Vector、BinarySerializer/Deserializer 和 BLOB 信封。位置改变没有消除热路径 serde，违反[单机计算边界](../design/README.md#single-engine-execution-boundary)。该回退现已删除。Task 本身不构成序列化或物化理由，计算中间传输与物化归 Shuffle。

当前类型布局、NULL、完整身份与成本由[聚合状态参考](../reference/aggregation.md#native-io-performance-audit)维护，聚合片段与复合状态的版本门禁见[Task 协议](../reference/protocols/task.md)，下文 Task41 一节只讨论当时的跨版本拒绝和往返证据。原生标量、宽整数与可映射 STRUCT 沿既有列布局交接；不支持的私有布局不再静默进入逐值回退。可选部分聚合能力不足时保留完整组聚合，真实绑定/校验错误不作能力回退。

## 源码依据与保留差异

本次实际检查固定 DuckDB v2.0.0，源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/function/aggregate/distributive/count.cpp::GetCountStateType`：COUNT 导出为 BIGINT。
- `extension/core_functions/aggregate/algebraic/avg.cpp::AvgState`：均值原生状态为 count/value 的 STRUCT，状态组合继续由引擎实现。
- `src/function/aggregate_state_serialization.cpp::SerializeField`：引擎将状态批量导出为原生标量、STRUCT 或 LIST 向量；这是引擎自身的状态执行责任，不需要再套 lemo 逐值信封。
- `src/include/duckdb/function/aggregate_function.hpp::BoundAggregateFunction::GetStateType` 和 `aggregate_state_layout.hpp`：状态导出布局由已绑定原生函数提供。
- `modules/foundation/common/src/types/vector.cpp::Reinterpret`：共享向量缓冲区，并保留 dictionary 表示。
- `test/sql/aggregate/aggregate_state_export/count_export_state.test`：导出、合并、NULL 与状态身份的场景。
- `test/sql/copy/parquet/writer/parquet_empty_struct.test`：Parquet 明确拒绝顶层及嵌套空 STRUCT，不能以通用 serde 回退掩盖存储能力不足。

采用原生状态导出、向量引用和已有 Shuffle 列式存储。完整类型/函数/构建身份仍按文件校验；元数据和计划序列化不属于逐值数据 serde。宽整数的 UUID 载体、必要的批次复制及 STRUCT NULL 路由规范化继续由本项目适配，未修改 DuckDB 内核、Shuffle Attempt 选择或恢复权威。未运行上游测试，未审计全部 DuckDB 内部状态序列化，也未迁移 Spark 的 Shuffle 实现。

## 固定 Parquet 源直读

私有列不再通过第二个 Connection/QueryResultStream 获取数据；执行输入适配委托固定 DuckDB v2.0.0 的 `multi_file_function.hpp`、`multi_file_states.hpp`、Parquet extension 及 `TableFunctionRelation::GetQueryNode`，复用原生 global/local/scan 与线程上限。绑定只打开固定文件集合，不查询 latest；完整文件类型/构建元数据仍在投影前逐文件校验。编码类型的 UUID 物理排序不用于业务谓词下推，行号范围使用原生 BIGINT 比较。只转发实际使用的普通投影、安全过滤和扫描回调，未迁移全部复杂过滤、partition data 或优化统计。

补充阅读同一源码包的 `parquet_virtual_file_row_number.test` 完整多文件行号场景，`parquet_prefetch_projection.test` 的投影/过滤列组，以及 `test_parquet_filter_pushdown.test` 的整数范围、文本组合谓词场景。它们支持核对原生执行合同，不代表运行过上游测试；本项目新增多文件、半开行号范围和零列投影断言，并保留数据页损坏必须报错、随后干净输入可读的测试。

## 验证范围

项目测试针对列批次的 NULL、常量、dictionary、宽整数/STRUCT 生命周期与跨实例还原、SUM/AVG 合并、真实 Shuffle 读写及损坏拒绝。不支持布局的拒绝断言替代原空 STRUCT 的 BLOB 回退断言。运行结论以实际测试报告为准，不把历史制品结果算作当前版本通过，也不据删除逐值代码宣称端到端性能提升。

<a id="task41-verification"></a>
### Task41 协议验证

2026-11-13 按源码基线 `94fe02f4` 静态核对。[协议版本选择](../../modules/cluster/protocol/src/task.cpp)在来源或输出 Schema 含内部存储类型时应用 Task41 门禁，区域同时取内部片段的最高要求。[task_protocol 测试源码](../../modules/cluster/protocol/tests/task_test.cpp)覆盖嵌套 STRUCT 的文本和 Protobuf 往返、版本 40 不兼容与版本 41 兼容、伪装成 Task40 的文本拒绝、公共 Schema 拒绝内部 STRUCT，以及字段名与子类型数量不匹配时拒绝编码。

历史 runner 报告 `runs/test-runner/20261103T093009Z-6f6df460/report.json` 记录了 `task_protocol` 通过。尚未确认该报告的制品包含上述 Task41 断言，当前源码基线的 Task41 运行结果待核实。
