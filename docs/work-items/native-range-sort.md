# RangeSort 的 Shuffle 边界批次路由

本篇记录 Range 路由的原生批次交接及早期制品验证。当前 Range 的计算输出、存储布局和版本门禁见[Task 协议](../reference/protocols/task.md#原生-range-的计算输出与-shuffle-存储)。

## 范围与职责

`range_sort` 仅在既有资格证明成立的终端单键排序使用 Range 分区；默认值和开关由[部署手册](../guides/deployment/cluster.md)维护。不能证明的形状保留完整 Gather 与原生排序，有限 TopN 沿独立合同。MIN/MAX 与后续路由消费同一已经求值的完整数据袋，不重新计算 volatile/fallible 键。边界统计、本地排序继续由固定 DuckDB 执行。

Range 路由位于 `DuckDBShuffleWriter::append_range`：DuckDB 原生图仅投影数据列和 Broadcast 的低/高边界列。Writer 借用数据向量，调用 `range.cpp::route_native_range_batch` 生成一个 BIGINT 分区批次，消费后不再持有借用指针。Shuffle 存储为数据加桶列；边界两列不落盘。桶字段由 Shuffle 路由合同拥有，不在计算图伪造桶表达式或绑定。不存在私有范围桶标量函数或注册入口。

编译与 Worker 恢复严格核对上述原生输出、存储输出、边界来源、键类型与列序；既有 Stage 校验继续证明 Bounds/Route 同 bag、完整唯一 Broadcast、桶数/方向/NULL 一致以及下游每桶完整覆盖。终端结果按桶序及已选文件交付，不以 RPC 完成顺序代替行序。该历史切片以 `lemo-native-13` 围栏旧片段和文件，未改变当时的图格式 19 或 Task 字段。协议的宽度适配见 [Task Range](../reference/protocols/task.md#原生-range-的计算输出与-shuffle-存储)。

全局统计先在原始数据分区内用原生 MIN/MAX 生成两列，再 Gather 摘要并用 MIN(low)/MAX(high) 合并。Spark v4.0.1 `Partitioner.scala::RangePartitioner.sketch` 同样先在 mapPartitionsWithIndex 内形成统计再 collect；本实现保留既有精确极值策略，不迁移 reservoir sample 或采样分位点。DuckDB v2.0.0 `minmax.cpp` 的状态组合保留类型比较、NULL 和极值语义。未查到先尝试的 RangePartitionerSuite/PartitionerSuite 路径，不将其算作已读测试；既有 PartitioningSuite 对照范围保持。共享数据只求值一次；全局摘要返回前的同一数据回放属于 Range Shuffle，仍有缓冲/存储成本。

## 批次算法与成本

批次入口使用 DuckDB `UnifiedVectorFormat`，保留选择向量、NULL 与常量；业务列按引用交接，不逐值创建 Value、cast 表达式、字符串或序列化信封。路由仍须访问每个有效键并产生目的分区；Sequence/压缩向量可能由 DuckDB 展平，选中批次与 Parquet 编码仍有成本，不能称为全路径零拷贝。

| 键 | 批次读取与单调映射 |
|---|---|
| 有/无符号整数、BOOLEAN、FLOAT、DOUBLE、DECIMAL | 直接读取物理类型缓冲区，保留现有 DOUBLE 数值域及 long double 比例；DECIMAL 的 scale 按批次准备。精度平台可合桶，不提供精确等宽或均衡保证 |
| DATE、TIME、TIMESTAMP、TIMESTAMPTZ | 直接使用 days/micros；不重新解释时区 |
| VARCHAR、BLOB | 借用 string_t 的原始字节，边界公共前缀按批次准备，至多八字节的基数257 ordinal。VARCHAR 继续拒绝非默认 collation |
| UUID | 直接从原生两字整数读取有序字节，按固定 DuckDB 的最高位变换比较，不再转换 canonical text；与旧文本前缀映射的具体桶分布可能不同，但保持单调和同值同桶 |

NULL 独立进入首/末桶，不被 DESC 翻转。有效有限边界按比例截到 `[0,1]`，DESC 使用 `1-fraction`；相等/不可区分边界保持一个合法桶。非有限数值沿既有 atan/NaN 策略处理。每桶再由 DuckDB 用原类型排序，完整桶序拼接形成全局顺序。空批次不读取第0行，空桶仍由现有 Writer 发布带 Schema 文件。

## 实际检查的固定上游依据

- Spark **4.0.1**：[ShuffleExchangeExec.prepareShuffleDependency](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 在 Shuffle 准备/写出边界建立 RangePartitioner 和分区键提取器；[RangePartitioner.getPartition](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Partitioner.scala) 保证有序边界与升降序映射；[PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala) 覆盖相同键、分区边界和升降序。采用路由属于 Shuffle 的职责划分及确定性约束，保留 lemo 的 MIN/MAX 策略；不迁移采样分位点、JVM 行布局或 Spark Shuffle 实现。
- DuckDB **v2.0.0**，源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：`vector.hpp`/`vector.cpp::ToUnifiedFormat` 的 flat/constant/dictionary 读取及其他表示的原生展平；`uuid.cpp::BaseUUID::ToString/ToBlob` 的字节序与最高位变换；`hugeint.hpp` 的原生 DOUBLE 转换接口。采用原生缓冲区与选择/有效位，不改计算内核、内存或 spill。

取消、错误、候选输出、Attempt 选择及恢复仍归既有 Worker/Shuffle/master；没有第二份发布或重算权威。未运行上游测试，也未审计上游完整 spill/恢复机制。

## 验证边界

`native_physical_ordering` 包含全部已支持键的跨批次、dictionary/constant、升降序×NULL 次序、NaN/Infinity 及路由单调性/同值同桶断言；真实双 Worker 对文本、UUID、浮点、DECIMAL 和时间类型比较完整排序结果，包含跨文件重复与空输入，并检查没有旧私有函数和没有静默降级 Gather。`native_physical_boundaries` 保留冻结参数/端口拒绝；`worker_output_contract`、`partitioned_output` 保留非法桶、空桶、输出失败与 Immediate/Buffered 写入边界。具体制品运行结果以 runner 报告为准，不复用旧 factory 的历史通过数，也不声称均衡或端到端性能提升。
