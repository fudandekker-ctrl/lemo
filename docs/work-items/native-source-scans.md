# 原生固定来源扫描配置与 Task25 行范围

本文保留历史 M5A 的范围协议依据和当时验收记录。旧扫描规划 helper、配置、类型与专属测试已删除；当前生产扫描边界见[扫描规划](../reference/scan-planning.md)。

历史 M5A：已实现并完成当时所选验收。范围仅固定来源文件分区与读取，不包含Broadcast、RangeSort、AQE或默认切换。

## 职责与复用

以下符号、路径与拒绝行为对应当时的 M5A 制品。当前 Task 输入协议见[任务协议](../reference/protocols/task.md)，现行扫描配置与范围交接由扫描规划参考维护。

master的`plan_source_partitions(TableDefinition,ScanPlanningOptions)`从原`rdd.cpp::split_source`提取纯扫描计算，
旧RDD调用同一helper；保留max_partition_bytes、open_cost_bytes、minimum_partitions、固定row-group、
未知大小保守fallback、重复文件、typed empty与file_row_number冲突行为，不复制算法。
`plan/native_scan.hpp`仅含groups/target_bytes/reason值；入口通过NativePlanningOptions.source_partitioner注入，
分析入口默认不执行该callback。算法属于master，native bridge不反向依赖角色模块。

bridge按固定文件/URI多重集核覆盖，重复路径不得去重；typed empty唯一。
range需known rows、连续完整row-group元数据、合法端点boundary；区间multiplicity必须等于固定文件出现次数扣除whole-file出现次数。
外来文件、缺口、重叠超额、producer伪装、非法empty拒绝。自动lower的rowlocal/partial/Join/完整Gather与outer fallback继承分区；
完整域flatten保留全部range。独立历史native_hash_join_stages(files,...)兼容API不消费本次callback。

Worker将LocalInputBinding.ranges传入NativeFileInput；restore逐文件核真实物理Schema，
range启用read_parquet(file_row_number=true)、半开区间过滤、投影回原列，并以balanced UNION ALL组合，保留重复。
普通多文件也逐文件核Schema，不能借第一文件类型对后续文件静默转换。
Task25是输入能力，不升graphformat，旧24拒绝，详见[协议](../reference/protocols/task.md#task-v25-原生文件行范围)。
不改变来源snapshot、Task/Attempt、完整文件/Manifest验收、调度恢复或提交权威；不宣称传输层只取范围字节。

## 固定上游依据与差异

实际检查Spark4.0.1官方`sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala`
的getFilePartitions/maxSplitBytes与`FileScanRDD.scala::compute`；
本轮补读官方`sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala`，
单/多partition、小文件pack、大文件split、open-cost/maxbytes的具体断言。
此前猜测FilePartitionSuite路径404，未将不存在或未读测试当证据。采用既有master算法，不搬入Spark文件系统/进程依赖。
本项目范围是固定Parquet row-group行区间，而非Spark通用文件字节切片。

实际检查DuckDB2.0.0 `extension/parquet/reader/row_number_column_reader.cpp`：行号跨row-group累计，过滤利用rowid统计；
`test/sql/copy/parquet/parquet_row_number.test`覆盖0base、多rowgroup及剪枝后行号，
`test/sql/multi_file/multi_file_file_row_number.test`明确每文件重新从0开始。
本项目复用`worker/local_plan.cpp`既有同机制，不引入另一套文件行号或自有扫描状态。

## 本批验证选择

master dataset单元补helper重复文件range、ordinal同名fallback、未知大小、非法row-group与typed empty；
协议补Task25 roundtrip、旧24降级拒绝及对象/range/表用途max能力组合。
`native_scan_network --scan-only`复用两个真实Worker，读取真实多row-group Parquet footer，覆盖重复文件/NULL、
row-local、分组COUNT、排序前缀、whole-file打包、旧24派发前拒绝及非法range/后续文件Schema不匹配。
`native_scan_cli`覆盖CLI --native-query配置与直接编译callback贯通；不切普通SQL默认入口。

## 本批验收证据

- `runs/test-runner/20261029T212205Z-81e90df3/report.json`：最终受影响制品prepare通过。
- `runs/test-runner/20261029T212249Z-0262f874/report.json`：native_scan_network、native_scan_cli、dataset、
  bound_plan、native_raw_query、native_analysis、native_fragment、cluster_registry、module_boundaries和documentation通过。
  该轮Task协议旧对象range负例失败，不称整轮全通过。
- 旧负例改为非法空区间，并将合法range保留Task25正例、补旧17/24降级拒绝后，
  `runs/test-runner/20261029T212458Z-ed421a29/report.json`的task_protocol、pg_native_generators与pg_native_subqueries均通过。

证据来自本机所选fixture及两个Worker交互，不是生产多机、带宽或容量验证。
本地RPC仍下载/缓存整文件，Worker的file-row-number过滤不代表网络范围读取。
callback只在编译入口执行，metadata Analyzer默认无callback；本批不扩大生成器准入。
剩余Broadcast、Hash扩型/computed keys、通用分布复用、RangeSort、原生AQE、raw CLI cutover、
M6/M7与main最终门槛见[整体跟踪](native-planning-completion.md)，不据M5A关闭。
