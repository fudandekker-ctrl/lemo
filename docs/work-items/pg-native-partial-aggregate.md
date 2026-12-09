# PG 原生分段聚合与状态合并

2026-10-29，基线 `87b3f5d` 已提交分组 Hash 完整聚合，无推送。
用户授权接入 Partial Aggregate → Exchange → Final Aggregate，复用固定 DuckDB 状态机制，
不满足条件的查询保留前阶段完整组路径。PG 默认开关继续关闭。

下文的准入、开关与测试范围属于上述历史切片。现行完整组与可合并状态的资格见[聚合状态与结果参考](../reference/aggregation.md#原生规划的状态路径)。

## 实现范围与数据流

`native_planning/partial.cpp::try_native_partial_aggregate` 在已绑定原生图中查找单 Join
上方的普通 Aggregate。节点内每个调用都须为 plain COUNT/count_star、SUM、AVG、MIN/MAX，
并具备 state type 和 combine callback；DISTINCT、FILTER、聚合内排序、已有状态导出、
Grouping Sets/Grouping 函数和零聚合调用不进入此路径。当前公共类型范围内的数值 SUM/AVG
及固定宽度 MIN/MAX 可拆分；文本/BLOB 等变长 MIN/MAX 保留完整路径。
任一调用不符合条件时，整个 Aggregate 节点保留前阶段完整组 Hash/Gather，不混合两套
状态域，也不把执行错误当作选择另一条路径的依据。

```text
来源 Task → 两侧 Hash Exchange → Join + 局部 EXPORT_STATE 聚合
                                 → 分组键 + 类型化状态的 BLOB 列
                                 → Hash（分组）或 Gather（全局）
                                 → combine_aggr → finalize → 原 HAVING/Project
```

局部聚合融合进现有 Join 消费 Stage，不另加原始行物化 Stage。局部保留全部组键和完整
原生聚合状态；最终分组沿前阶段一个组键共同定位原则，未证明分组键时保守 Gather。
无 GROUP BY 的最终合并为单 Task Gather。原 Aggregate 的输出绑定通过
ColumnBindingReplacer 对应最终合并结果，保留隐藏聚合、HAVING、结果字段类型及输出顺序。
未生成业务 SQL 文本，也未将状态分析和合并交给 frontend。

各分区仅导出局部状态，不将 SUM/AVG 等最终标量当状态。AVG 使用 DuckDB 自身的
count/sum 等状态和 combine callback，不平均分区均值。最终结果类型仍须匹配 PG
声明签名；SUM/AVG 的显式 CAST 和固定 NUMERIC 输出限制保持，PG Query 值信封仍为 v3。
来源已被优化完全消去时继续使用前阶段单 Task 执行原图，保留全局空聚合一行与普通
分组空聚合零行区别。

目前依据能否安全导出/合并选择分段路径，没有按 NDV 或网络成本决定是否拆分。
低基数组可减少传输行数，高基数组不保证减少文件字节；未实现全键 Hash、倾斜拆分、
局部状态跨 Task 缓存或其他 AQE 规则。

## 状态交接、版本与权威

DuckDB 2.0.0 的导出状态是带聚合函数/参数身份的逻辑值，可能为结构体；它不等于可跨
进程复制的聚合器内存。`state.cpp` 注册私有 pack/unpack 标量函数，使用 DuckDB
BinarySerializer/Deserializer 保存状态类型签名与 Value，公共中间 Schema 仅增加已有的
BLOB 列，不新增 AGGREGATE_STATE 公共类型。

信封前缀为 `LEMO_STATE_1:` + 固定 `native_fragment_build_id` + `:`，序列化体上限
8 MiB。写端使用原始 BLOB 字节接口；读端取原始字节，核对版本/构建、大小、序列化类型
签名、完整消费和最终 Value 类型。状态别名在固定 DuckDB 中绑定恢复；读取 Value 时
提供绑定类型上下文。不同函数/参数/类型的状态不能互换，NULL 状态是有类型的序列化
值，缺失 BLOB 信封拒绝。此编码是固定引擎/构建的内部状态交接，不承诺跨 DuckDB
版本持久兼容或用户可提交的通用状态 ABI。

原生格式 3 标识图中使用状态 codec，Task v9 承载其生产与消费片段；最终合并即使为
Single 或 HashAggregate 也需要 v9。Worker restore 从实际图检查状态标记，不能改为普通
格式 2 规避能力要求。新增 PartialAggregate(4) 作用域由 EXPORT_STATE 图证明：融合 Join
时仍保留两侧 Hash 键和共同桶域；单来源的局部聚合无需此时按组共同定位。普通最终标量
聚合不能冒充局部状态。旧完整组格式 2/Task v8、普通原生 v6/v7 和旧 Single 保守兼容保持。

Worker 公布最大 Task 能力 9，Registry 接受兼容的 Task 5–9，Remote 仍为 7。
客户端在派发前检查最低能力，旧 Worker 明确拒绝，无降级重提；混合集群尚无能力感知
放置策略。Task v9/格式 3 不能通过更改版本号冒充旧版本。

状态输出继续由现有 ShuffleWriter、Manifest、OutputTracker 和选中 Attempt 链路交付，
最终消费所有合法上游贡献并沿用完整覆盖/唯一桶消费者校验。失败或失效输出不会成为
第二份可合并贡献。没有新增状态选择、重试账本、发布权威或 master 重启恢复机制。

## 实际源码依据与保留差异

项目实际检查前阶段原生 Query/fragment/split、Task/Stage 校验、Worker 状态与输出链，
本阶段实现集中在 `partial.cpp`、`state.cpp` 及原生图证明/协议能力适配。

- DuckDB 固定 2.0.0，归档 SHA-256
  `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：
  - `src/function/scalar/system/aggregate_export.cpp` 的
    ExportAggregateFunction::Bind/SetStateExport、combine_aggr 初始化、更新、合并、析构、
    状态 finalize 和类型绑定。采用上游原聚合 callback 和 logical state layout，不复制
    COUNT/SUM/AVG/MIN/MAX 算法或直接传递 state buffer。
  - `aggregate_state_serialization.cpp/.hpp` 的逻辑状态导入/导出，以及 BORROWED/OWNED
    变长数据所有权；导出逻辑值后再序列化，不传递源进程的内存地址。
  - `modules/foundation/common/src/types/value.cpp` 的 Value::Serialize/Deserialize、嵌套类型上下文和类型值
    检查，配合固定 Binder 恢复 AGGREGATE_STATE 别名。使用 BLOB 原始字节 API，避免
    将状态解释为转义文本。
  - 实际阅读 `aggregate_state_export/` 下的 count_export_state、sum_export_state、
    minmax_export_state、state_export_parquet、test_combine_aggr、test_aggregate_state_type、
    to_aggregate_state_argument_types、legacy_aggregate_state 和
    test_export_state_finalize_limits 测试。采用空输入/NULL、类型/函数身份及 combine/finalize
    约束；没有据这些上游测试声明本项目已支持所有状态类型和函数。
- Spark：固定目标 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
  AggUtils.planAggregateWithoutDistinct 本轮获取遇 TLS 握手超时，未重新读取，不把目标版本
  名称当作本轮源码证据。
  已实际读取本地 Spark 3.1.3 `d1f8a503a26bcfb4e466d9accc5fa241a7933667` 的 AggUtils：
  Partial 不要求先按组共同定位，Final 要求 grouping attributes 的分布，结果投影在最终
  聚合之后。采用局部状态/最终状态的职责分离；不复制 JVM aggregate buffer 或进程布局。

保留差异：只拆分已证明的有限函数/类型组合；状态使用固定 DuckDB 的类型化值和 callbacks，
不是 Spark buffer 协议。全局最终仍 Gather，分组仍采用一个键共同定位。未重新审计完整
Spark 恢复/AQE 或 DuckDB 全部 spill 机制；任务失败、数据失效和取消沿既有执行状态机。

## 验证范围、失败及最终制品

全部准备/注册/运行通过统一 runner；本树 build，固定只读 DuckDB/PG 依赖，build/jobs 各 4。
首次构建报告 `20261029T075834Z-429d1afe` 为 TYPE 构造漏调用括号；
`20261029T080922Z-b6fa4f08` 为误将 std::function 与函数指针比较，改为核对 bind callback。
两者为实现编译错误，虽在准备阶段报告 environment-failure，不属于依赖/bootstrap 故障。
`20261029T081105Z-ec8f09f0` 的 task_protocol 通过，native_fragment 的旧错误键 fixture
仍选择新布局里的正确字段，修正为确实错误的字段；未放松产品校验。

`20261029T081420Z-3f11447c` 的 native_fragment/task_protocol 通过，网络/PG 失败：
BLOB(string) 将二进制解释为转义文本，改用 BLOB_RAW。随后
`20261029T082700Z-26b529b5` 和 `20261029T083753Z-9baba786` 仍在状态读端失败；
读取 BLOB 的 GetValue<string> 会转成转义文本，最终使用 StringValue::Get 取原始字节。
同时按实际 Value 源码合同增加独立类型签名记录、别名重绑定及绑定类型反序列化上下文。
不通过修改引擎/协议错误处理掩盖数据问题。修正后真实 PG/双 Worker 2/2 通过，报告
`runs/test-runner/20261029T083926Z-61e7893c/report.json`。

用户授权后由子 agent 分担独立的网络/协议测试、跨实例 codec 测试和文档；实现与最终
runner 串行集成。新增边界后 `native_fragment native_fragment_network task_protocol
pg_native_query` 4/4 通过，报告 `20261029T084754Z-6b9de595`。
实际覆盖：

- producer 的所有连接、chunks 和数据库销毁后，在另一实例恢复 AVG/COUNT 状态；
  空 AVG=NULL、空 COUNT=0；错误函数/类型、坏前缀、截断、尾随与 state_codec 降级拒绝，
  错误后连接仍可继续执行。
- 两个独立 Worker 进程、多文件、分组/全局、NULL、空输入、重复行、多键/表达式组键、
  隐藏聚合、HAVING、参数重绑和原有取消/权限/Portal 行为，与单 DuckDB 袋语义对照。
  原有末端 CAST(SUM AS SMALLINT) 溢出及后续查询可用检查保留；不声称已压测所有
  累加器极限或任意精度 NUMERIC。
- 低基数 fixture 中 Stage 3 选中输出统计：全局局部状态行数不超过 5，布尔分组不超过
  10（5 个 Join Task），对照输入域超过万行；验证的是状态行数收缩，不是一般网络字节
  或性能承诺。状态列检查为 BLOB，不把最终标量伪装为状态。
- 在所有局部输出已选中、最终 Task 预留时，由测试 fixture 删除其自有 Worker 的一个
  局部状态输出文件。实际观察 FetchFailure、失效、重算及重新选择，最终 EXCEPT ALL
  对照无差异；没有向产品加入故障开关。
- MIN(VARCHAR)、MAX(BLOB) 保留格式 2 完整路径并验结果；Worker 7/8 在状态任务
  派发前拒绝；Task v9 往返、降级 v8、Partial 格式 2 拒绝。

最终一次范围回归 **11/11 通过**：native_fragment、native_fragment_network、task_protocol、
typed_execution、cluster_registry、worker_local_plan、pg_native_query、pg_network_frontend、
pg_adapter、pg_gateway、module_boundaries。覆盖新增跨进程载荷、真实消费者、更新的库存
断言及旧 PG 路径；未改 PG Query 值协议与默认 BoundPlan lowering，复用前阶段 bound_plan
证据。未改共享调度/恢复状态机，不重复全仓表格式/恢复回归。
报告 `runs/test-runner/20261029T085635Z-c7540791/report.json`，执行明细 `command-005.log`，
源码指纹 `12b0b2ce1399f4b2a51d252ce640946d5c3243fc64e9b6c194f0699d70d76d35`。
Python 语法、文档本地链接/围栏和 diff 检查通过；最终回归后仅更新文档。
未覆盖物理多机、生产容量、全类型/全函数兼容、混合集群自动放置或 master 崩溃恢复，
不据本阶段打开默认开关。本阶段随本记录提交，无推送。
