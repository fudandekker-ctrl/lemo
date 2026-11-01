# Task、LocalPlan、远端封装与结果协议

Worker 只执行 `TaskOperation::LocalPlan`（LocalPlan 或 NativeFragment），C++ 与 Protobuf 均保留该操作码原值 9。旧 SQL Task 操作与载荷已删除，Task v1、Result v1 和旧操作名明确拒绝；不存在测试专用 SQL Worker。Protobuf TaskSpec 字段 8 及旧操作名/编号保留为不可复用项，携带旧字段 8 的请求拒绝。


当前 Worker 只接纳并执行一个输出端口的 Task；该端口仍可包含多个 Hash/Range 桶。旧 LocalPlan 多输出载荷的文本与 Protobuf 解码、规范编码和完整结果校验保留用于历史核对，不表示仍可提交执行。
公共定义为 [TaskSpec / ResultManifest](../../../include/cspark/protocol/task.hpp)和[LocalPlan](../../../include/cspark/protocol/local_plan.hpp)；编码校验见 [task.cpp](../../../src/protocol/task.cpp)、[local_plan_codec.cpp](../../../src/protocol/local_plan_codec.cpp)。本文规定协议对象与兼容边界，SQL 能力见[能力矩阵](../../development/capabilities.md)。

表达式构造统一使用 `arithmetic_expression`；旧 `add_expression` / `multiply_expression` 构造接口已删除，已有保存 LocalPlan 的表达式解码与校验保持不变。

内部 RPC 使用生成的 Protobuf TaskSpec、LocalPlan、RemoteTask、ResultManifest；方法定义见[transport](transport.md)。以下版本号描述独立保存格式及 inventory 的能力门禁，不是网络文本信封。

## 协议对象和版本

| 对象 | 当前最高版本 | 职责 |
|---|---|---|
| Task | v30 | Query/Stage/Task/Attempt 身份、输入、LocalPlan 或原生片段、输出端口和布局 |
| LocalPlan | v70 | 类型化任务内关系与表达式；独立于 Task 外壳版本 |
| Remote | v8 | 输入定位、来源分类、全部 Exchange 摘要和独立缓存资格；历史发布目标只供恢复解码 |
| Result | v3 | 完整 Attempt 输出清单与表输出用途；数据结果也可保持 v2 |

当前 Worker 广告 Task 30 / Remote 8；托管集群接受 Task 5..30 / Remote 8 及固定 DuckDB。
原生格式 1 提交前须确认 Task 至少 6；格式 2/Hash 要求至少 7，不降回 LocalPlan/SQL。
同 incarnation 不得更改计算协议能力，见[Registry 校验](../../../src/master/cluster/registry.cpp)。
编码器按实际字段选用兼容版本，原 LocalPlan 任务仍编码 v2–v5；
未知能力必须拒绝。此兼容检查不等于一般混合版本滚动部署验收。

下文逐版条目中的Remote7描述其引入时基线；当前匹配网络采用Remote8类型化交接，仍保原Attempt和输出权威，不混用旧RPC。

旧 SQL Task 专属的 compute-profile 文件、Profile RPC 和 master 自动收集回调已删除；AttemptTimings 与选中输出统计继续沿现有接口提供。

## 身份与发布

Worker 接纳后的行为与本地成功条件见[执行功能契约](../../design/worker.md#task-execution-contract)，LocalPlan 到单机 engine 的组件链路及代码问题见[执行架构](../../design/worker.md#task-execution-architecture)。

当前 Task/Attempt 的请求快照、结果选择和 Stage 轮次只保存在 master 内存。正常执行不写恢复回执，也不从目录重建查询；编码与结果验收仍适用。[当前边界](../../design/master.md#45-aqe-的持续迁移与验证边界)。

`query/stage/task/attempt` 标识执行，Worker incarnation 和注册关系区分进程实例。相同 Attempt 和规范描述重发幂等；不同描述不能复用身份。只有关闭完整文件并生成成功清单后才报告成功，调度器验收并选择一个完整 Attempt；失败/迟到输出不参与结果。

数据端口、目标 Schema、分区编号、文件大小及摘要按相应格式校验。输出清单不授权表提交；表适配收到选中候选并确认原生提交后，才能报告写入成功。

## Task 外壳兼容

| 版本 | 新增内容 |
|---|---|
| v1 | 已退役，拒绝解码；不保留 SQL Task 或旧模分区规则 |
| v2 | `local_plan`、多端口类型化输出和原生计算 |
| v3 | 输入的单文件半开行号范围 `[begin,end)`；空输入不带范围 |
| v4 | 表输出端口与目标 Schema，使用目标字段 ID 写 Parquet |
| v5 | Range 分布及有界直接桶号路由 |
| v6 | 与 LocalPlan 互斥的 DuckDB 原生逻辑片段，仍使用 local_plan 操作及既有 Attempt/Result |
| v7 | 原生格式 2 的分区执行合同与 Hash 输出；原有 LocalPlan 编码不变 |

字符串使用 `std::quoted`，不是 JSON。路径、计数、输入范围、Schema、版本、输出覆盖和尾随内容由 codec 与验收层拒绝检查；不能忽略范围后读取整个文件。源文件行号属于各文件，不能当作多文件全局行号。

### Task v6 原生片段

值定义为 [NativeTaskFragment](../../../include/cspark/protocol/native_fragment.hpp)，
不包含 DuckDB C++ 类型。前缀及身份后依次保存 `operation local_plan`、`table_output 0`、
`output_directory`、`native_fragment FORMAT ENGINE BUILD HEX_PAYLOAD`、`native_sources N`，
逐来源 `native_source PORT IDENTITY` / `native_schema`，然后 `native_output`、
已有 input_ports/output_ports/inputs。每个输入仍显式编码 `range 0`。
原生二进制逐字节转成小写 hex 后再引用，不以 NUL 结尾、不使用 SQL 或修改旧 LocalPlan codec。

格式 1 使用引擎 v2.0.0，build identity 固定源归档 SHA-256 和 cspark 原生接口版本；
不匹配在解码/执行前拒绝。原生 payload 最多 1 MiB（hex 2 MiB），来源最多 128，
port 限于 1..128，identity 非空、无 NUL、最多 4096 字节；Schema 沿公共合同校验。
接收后还须由原生 codec 检查实际函数、来源标签、输入类型/列序及结果签名。
它使用已有受信任 Task 通信边界，不是向任意客户端开放 DuckDB 原生反序列化接口。

首个网络实现只支持完整已暂存 Parquet 文件或有类型 empty；不接受 URI、range、
Hash/Range 输出、表输出、legacy 计算或同时提供 LocalPlan。只有一个 port=0、Single 输出。
来源/输出身份、文件传输、资源、取消和 Manifest 发布继续使用既有流程；
原生片段不自行选择 Attempt 或回读 latest。格式 1 保留以上限制。
后续格式 2 见下节；首片证据见[网络片段记录](../../work-items/duckdb-native-network.md)。

### Task v7 原生分区合同

原生格式 2 保留 v6 字段，在 `native_output` 后新增
`native_partition scope key_count`，然后每个键为 `native_key port field_id`。
scope 为 Single(0)、RowLocal(1)、HashJoin(2)；Single/RowLocal 无键，
RowLocal 必须一个来源；HashJoin 必须两个不同来源、两个同类型整数键。
字段使用来源 Schema 的字段 ID，不是 DuckDB 表索引或输出序号。
Worker 在输入替换前从实际原生图重新推导合同并比较，拒绝不符载荷。

输出仍只有 port=0；可为 Single 或 Hash，Hash 桶数 1..4096、partition=0、
键必须存在于输出 Schema。使用既有 ShuffleWriter/DuckDB Hash，空桶也发布带 Schema 文件。
不增加 URI/range、Range、表输出或任务内第二套发布路径。
Task v6 只接受格式 1，v7 只接受格式 2；客户端须确认 Worker Task 能力至少 7。
Stage 端还需证明任务数、输入域、分区覆盖与成对 Join 布局，见
[执行图格式](execution-plan.md#原生-stage)和[实现记录](../../work-items/duckdb-native-hash-stage.md)。

### Task v8 分组聚合分区合同

原生格式 2 新增 scope HashAggregate(3)：必须恰有一个来源和一个来源字段键；
键使用完整公共类型，Worker 从实际普通 Aggregate 的分组表达式和来源绑定重新推导。
只有普通完整分组集、可证明的直接输入键才允许该合同；全局聚合、多个 grouping sets、
未证明的键保持 Single。多键分组可用其中一个键共同定位，组内完整比较由 DuckDB 执行。
表达式键由规划桥接在 Exchange 输出边界物化，不传递 SQL 或 PG 指针。

原生格式 2 的 HashAggregate 使用 Task v8，v7/v8 不能更改版本号相互重解释；
不含状态 codec 的原 Single/RowLocal/HashJoin 仍编码为 v6/v7，不改变已有 wire。
客户端在派发格式 2 HashAggregate 前要求能力至少 8，旧 Worker 明确拒绝，无降级重提。
状态格式和当前 Worker 最大能力见下节。

Worker 保留旧完整 Gather 聚合片段声明 Single 的兼容：实际图可证明 HashAggregate 时，
Single 是更强的完整域要求；仅允许此保守兼容。RowLocal、错误分组字段、全局聚合伪装
HashAggregate 等其他不符声明仍拒绝。输入完整性和桶归属由 Stage 校验承担，
HashAggregate 的多任务输入必须为匹配键的 Shuffle，沿用完整覆盖和唯一桶消费者约束。
实际源码与验证见[分组 Hash 记录](../../work-items/pg-native-grouped-hash.md)。

### Task v9 聚合状态片段

原生格式 3 沿用格式 2 的字段布局，表示载荷含固定 DuckDB 状态值 codec；所有该格式的
生产/消费 Task 均要求 v9，包括 scope 为 Single 或 HashAggregate 的最终合并片段。
当前 Worker 最大 Task 能力为 14，Remote 仍为 7，Registry 接受 Task 5..14。
客户端按片段格式/作用域检查最低能力，旧 Worker 在接收状态任务前拒绝，不降级重提。
Task v9 只接受格式 3；更改版本号冒充 v6/v7/v8 拒绝，旧片段仍按原版本读取。

新增 PartialAggregate(4) 作用域，只允许格式 3。单来源的局部聚合可以无 Hash 键；
融合在 Join 上方的局部聚合必须携带两个来源的成对 Join Hash 键，沿用同类型整数键、
一致桶域和完整覆盖检查。局部分组不要求此时同组共同定位，最终合并端仍须满足
HashAggregate 或全局 Single 完整域。Worker 从真实图的 EXPORT_STATE 聚合重新推导
作用域，不能用普通最终标量聚合冒充局部状态。

STATE_EXPORT 描述原生函数结果类型，不独立授权分布式 Partial。已选 CompleteAggregate 的导出聚合仍声明 HashAggregate（无组为 Single），发送和接收端均由真实聚合组键/输入来源证明完整域；显式 Partial/Merge/Final 才沿 PartialAggregate 作用域执行。该语义修正与新值 codec 同属 native-2 构建，未新增 Task 字段或优化规则。

公共 Schema 的状态列为 BLOB，组键仍保留原类型。状态值以
`CSPARK_STATE_1:`、固定 `native_fragment_build_id` 和分隔符开头，之后为 DuckDB
BinarySerializer 编码的状态类型签名及值。单状态序列化体上限 8 MiB；解码核对版本/构建、
大小、类型签名、值类型和完整消费，拒绝 NULL 信封、尾随字节和错配函数/类型。
NULL 聚合状态是有类型的序列化值，与缺失 BLOB 信封分开。

内部 HUGEINT/UHUGEINT 另用 `cspark_native_value_pack_v1/unpack_v1`、`CSPARK_VALUE_1:` 和相同的完整类型/值序列化校验；PP 标为 NativeValue，不冒充 AggregateState 或公共 BLOB。沿已有 codec 片段标记和字段传输，原生构建身份升为 `cspark-native-2`；native-1 Worker 在执行前因 build 不符拒绝。它不开放公共宽整数/PG 映射。对固定宽整数类型，规范信封相等当且仅当原生值相等（含有类型 NULL），可用现有 BLOB Hash 保证等值分组共同定位；消费端仍恢复原生值比较，不宣称 Hash 数值等同原生整数 Hash，亦不允许按信封字节排序。

LP→PP 对 DuckDB 已生成的状态也使用同一信封。PP 的 AggregateState 角色、完整原生类型签名和聚合 Spec 随冻结模板/Stage 请求校验；不把状态视为可比较的业务 BLOB，不允许状态作为分区/排序键或公共结果。纯 Exchange/SharedRead 保持信封，普通计算输入恢复原生类型、输出再封装；纯导出沿现有 PartialAggregate，混合状态与标量输出仍遵循原分组完整域。此交接不新增 Task wire 字段；已有支持状态 codec 的格式/作用域继续校验真实图，其他能力组合不因此自动开放。

状态是 DuckDB 导出的逻辑值，包含结构体时仍序列化其值，不复制进程内状态布局或指针。
类型别名和状态参数按固定 DuckDB 绑定恢复；仅在已匹配引擎/构建的内部编译片段之间使用，
不承诺跨 DuckDB 版本的持久状态兼容。Worker 还核对格式 3 标记与图中的 codec 使用一致，
不能将状态图降为普通格式 2。实现与验证见
[分段聚合记录](../../work-items/pg-native-partial-aggregate.md)。

### Task v10 Join 分布复用的完整聚合

原生格式 4 沿用格式 2 字段布局，不含状态 codec，仅用于 HashJoinAggregate(5)。
格式 4 的该作用域使用 Task v10；旧格式 1/2/3 与 Task v6/v7/v8/v9 合同保持，不能通过
修改版本号相互重解释。客户端在派发前检查最低能力，Worker 最大能力 11，
Registry 接受兼容的 Task 5..14，Remote 能力仍为 7。

片段保留完整 Aggregate/HAVING/Project，两个输入仍是成对 Join Hash 端口。Worker
从实际原生图重新证明普通分组键继承同一个 INNER Join Hash 等值键，再提取两侧
同类型整数输入键；computed/cast、外连接、全局及未证明分组形状不获此作用域。
Stage 仍核对相同桶数、键类型和完整生产者覆盖，不凭载荷声明跳过检查。
此格式不新增输出分区事实，也不开放 Narrow 边；详见
[Exchange 复用记录](../../work-items/native-exchange-reuse.md)。

## LocalPlan

普通执行使用 Worker 原生逻辑计划，PG OID、SQL 文本和后端对象布局不进入片段。LocalPlan 的版本门禁同时约束节点、表达式、参数向量与输出类型。

重要兼容节点包括 v31 多参数聚合、v35 有类型 Empty/零输入、v38/v39 内部组合 Hash 与 Range、v40–v44 新类型、v45 WindowOffset（LAG/LEAD）。v40 旧 LAG/LEAD 分支布局不是合并后的 v45 契约，不能仅因旧分支名称相同就解释为兼容；见[算子集成记录](../../work-items/operator-extension-main-integration.md)。

任务内节点由固定 DuckDB 统一优化执行，不为可失败表达式或非根聚合增加临时物化验收。允许 DuckDB 裁剪未消费计算，实际执行的计算错误由原生执行器传播，全部必需输出成功后才能发布。计算语义见[参考](../sql-semantics.md)。

## LocalPlan 编码与版本字段

源码核对：2026-10-27，运行源码基线 `c01c4db`。`CSPARK_LOCAL_PLAN VERSION` 后依次是 `inputs`（端口 ID 与 Schema）、`nodes` 和 `outputs`。每个 node 先记录 ID/kind/input_port/children，再记录结果 Schema、可选 predicate、expressions、aggregates 和以下版本条件字段：

| 最低版本 | 固定顺序中的附加字段 |
|---|---|
| v2 | sort key 的方向/NULL 顺序与表达式，随后 limit 标志/值及 offset |
| v3 | 每个 aggregate 在 kind/argument 标志后增加 distinct 标志 |
| v12 | aggregates 后依次写 grouping_sets 和 grouping_functions 两个 `grouping` 列表 |
| v18 | grouping 后写 `rankings`，保留同 spec 的排名类型 |
| v19 | rankings 后写可选 `rows_frame` 与首尾边界/偏移 |
| v31 | 每个 aggregate 的可选单 argument 后再写 `arguments` 向量；由 kind 校验实际参数元数 |
| v45 | rows_frame 后、sort 之前写 `offset_windows`；每项保存 lead 标志及 value/offset/default 三个表达式 |

Schema 按 field ID、名称、type kind/precision/scale 和 nullable 编码。表达式采用递归 `expression kind type nullable relation column name integer children...`；内部枚举值按稳定编号而非名字推断，作用域和字段绑定由语义验证器核对。outputs 逐项保存输出 ID、根 node 和 required 标志。

LocalPlan payload 最多 8 MiB，单个列表最多 10000、累计计数最多 100000、表达式深度小于 64、字符串最多 16384 字节；拒绝 NUL、尾随内容和不被当前版本允许的节点/类型/表达式。Task 外壳最多 16 MiB，Result 最多 8 MiB；嵌套在 BoundPlan 或 submit 消息中还须满足更小的外层上限，不把局部上限当作端到端可提交保证。

## Task 与 Result 字段顺序

当前[Task codec](../../../src/protocol/task.cpp)按字段顺序解析，不能忽略未知字段。类型化 Task 在前缀、执行身份和 operation 后编码表输出信息（若有）、output_directory、引号 LocalPlan、input_ports、output_ports 和 inputs。输入为本地 input/path/bytes、object/URI 或 empty；object URI 可为 S3/HDFS 或显式共享本地 file:///（[部署契约](../scan-planning.md#显式共享本地文件)），共享本地不携带网络源；v3 起每项再写 range 标志。v4 的 `table_output PORT` 自带目标 Schema；v5 则先写 table_output 0/1，可选 `table_port`/table_schema，再进入共同字段。

Result 前缀和相同执行身份后是 operation、可选 table_output 标志、`status succeeded` 与 outputs。v1 每项为 partition/path/rows/bytes；v2/v3 在 partition 前增加 port，v3 要求 LocalPlan 操作且 table_output=1。普通 LocalPlan 与原生片段的 SHA-256 随最终 Parquet 字节写出计算，成功关闭后通过 Worker 本地回执交给发布；摘要覆盖 footer，写失败/取消不发布。每文件采用 DuckDB 的 CONCURRENT_SEQUENTIAL 队列，按逻辑偏移顺序更新摘要，保留实际定位写入的并发；全部写入关闭成功后才采用回执。合并存储在已有复制循环中核对并保留逐块摘要，历史写出路径仍在发布前计算一次；旧原生写入和 S3 新任务发布回调已删除，历史发布副本只保留回执协调与释放。普通输出元数据 RPC 读取绑定成功 Attempt 的摘要并检查文件大小，不重新扫描内容；下游下载、损坏回退和结果保留的实际内容校验保持。普通成功清单本身不包含 SHA-256；摘要由输出元数据/选中回执和发布契约绑定，不能仅凭清单字节大小认定内容相同。清单需要结合 Task 完整布局验收，不能从 Result 解码成功推断已选中或已提交。

写出摘要依据 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DiskBlockObjectWriter::initialize/commitAndGet`、`BypassMergeSortShuffleWriter::write` 及 `BypassMergeSortShuffleWriterSuite` 的 checksum 文件对照测试：随最终字节更新、关闭/提交成功才采用，部分写失败不发布。保留本项目 SHA256、Attempt/布局绑定及下游摘要失败回退，不采用 Spark 默认 ADLER32，也不将其诊断用途等同于本项目全部输入校验。DuckDB 依据固定 2.0.0 源码的 `ParquetWriter::Finalize`、`AsyncFileWriter::Close` 和 `ManagedAsyncWriteStreamQueue`：等待全部写出（含 footer）成功，以现有 CONCURRENT_SEQUENTIAL 模式保持摘要接纳顺序和后端写并发，等待时响应取消/失败；文件系统按实例注册一次，路径登记按 Writer 释放。上游测试仅阅读，未执行；未迁移 Spark spill/加密或 push-based Shuffle 机制。

## Remote v8 输入证明与缓存资格

Remote v8 的 input_sha256 保存所有 Exchange 输入索引和选中完整块 SHA-256；broadcast_inputs 仅决定缓存资格，且必须与对应输入摘要一致。广播标记要求完整 Exchange 文件，不与 URI、empty 或 range 混用。Worker 下载后核对字节与摘要，失败按对应索引报告 FetchFailed。恢复对全部输入摘要核对选中回执，对广播资格另外核对原消费端口。网络使用 `Worker.SubmitTaskRequest` 的结构化 RemoteTask/TaskSpec/LocalPlan；本节文本编码仅用于本地保存与检查点。

有证明且具有缓存资格的完整 payload 才可按既有容量和生命周期规则复用；普通 Exchange 即使不缓存，也必须下载后核对选中摘要。旧保存格式的解码不构成匹配新网络服务的执行保证。

## 旧格式明细与证据

历史 v1 文本示例、逐版本节点布局和验收入口保留在[协议历史快照](../../history/task-protocol-snapshot-2026-10-27.md)。其中旧 Task 4 准入、Gather 限制和“未验证”描述属于对应基线；当前门禁以上表和源码为准。验证选择见[测试规则](../../testing/README.md)。

## SQL 基础能力格式兼容

v46–v66增加分数排名、量化比较、窗口帧/按需参数、VALUES、时间范围、IntegerSeries、延迟初始化及truth-only Mark等门禁。具体字段以codec及[详细执行契约](../sql-foundations.md)为准；未知布局拒绝，不以Task外壳版本推断LocalPlan能力。v63序列仍保存三字面值，v64日历表达式、v65初始化表达式、v66 Mark真值模式必须贯通片段版本；旧reader不能忽略新字段。

### LocalPlan v59 日历RANGE偏移

v59在每个节点既有range_frame段之后追加两行`calendar_offset PRESENT [MONTHS DAYS MICROS INFINITY]`，依次表示start/end；无RANGE帧也写两个0。MONTHS/DAYS为有检查的有符号int32、MICROS为int64，INFINITY仅-1/0/+1且非零时有限分量必须全零。只有WindowRange、恰好一个DATE/TIMESTAMP排序键、PRECEDING/FOLLOWING对应有偏移的形状准入；与numeric offsets及ROWS/GROUPS互斥。v1–v58布局及类型枚举不变，旧版本不能携带日历偏移，新接收端继续按原版本解码。

master新造片段保留最低59，AQE严格比较包括四分量和两端存在性；保存计划记录自有分量，任务内原生回调和窗口变体不进入wire。BoundPlan/Task/ExecutionPlan/Remote外层版本不变，须部署匹配frontend/master/Worker，未验证混合版本滚动升级。不是公共INTERVAL列存储能力，参见[标准设计](../sql-foundations.md#calendar-range-v59)。

### LocalPlan v60 TIME RANGE

v60复用v59的两条calendar_offset段，新增TIME排序键的INTERVAL偏移准入；字段数、符号范围、互斥与端点约束不变，TIME版本不足60拒绝。月/日保留原值供严格计划身份比较，但TIME边界只使用微秒/无穷分量；执行规则见[标准设计](../sql-foundations.md#time-range-v60)。master新片段、持久图及恢复保持最低60，旧接收端拒绝未知版本，不降级为普通TIME加法或静默改成按日回绕。公共19类型、BoundPlan/Task/ExecutionPlan/Remote版本不变，未验证混合部署。

### LocalPlan v61 REGR_COUNT参数对守卫

v61复用Scalar载荷和v59/v60的帧字节布局，准入私有`__cspark_regr_pair`：恰好两个DOUBLE参数、nullable BIGINT结果，完整递归校验原字段/类型及最小版本。前端将其置于Count向量首项，后两项为原DOUBLE值的非NULL填充；非NULL pair的计数和DISTINCT身份保持，NULL pair仅由守卫排除。执行及版本兼容见[标准设计](../sql-foundations.md#regr-count)。旧接收端拒绝未知v61，v60不得携带新函数；未携带守卫的旧Count保持旧含义，不从类型/参数个数猜测PG原始函数身份。master新造片段递归保留守卫版本，BoundPlan、Task及ExecutionPlan外层版本不变。

### LocalPlan v62 TIMESTAMPTZ纯微秒RANGE

v62沿v59–61原布局准入TIMESTAMPTZ排序键的calendar_offset；月份/天数必须均为0，微秒/无穷字段与互斥约束不变。旧版本不得携带该排序键/日历偏移组合；新decoder仍按旧版本原含义读取。图转换及master新片段保留最低62，接收端未知版本拒绝，Task/BoundPlan/ExecutionPlan外壳不变。执行只取时间点，不以Worker时区CAST；月/日偏移需要自有会话时区上下文，不能静默换成微秒，详见[标准设计](../sql-foundations.md#instant-range-v62)。

### LocalPlan v63 IntegerSeries

v63追加IntegerSeries节点种类，复用既有Schema及expressions段，不增加帧或节点外壳字段。节点无输入，三个Integer/Null参数严格同INTEGER/BIGINT输出类型；第一输出NOT NULL，可选ordinality严格BIGINT NOT NULL。零步长不在解码/绑定时执行，NULL参数零行，完整原生域有INT64_MAX索引上限；其余字段按非聚合/非窗口节点严格拒绝。旧版本保留原节点取值上限，未知v63或篡改版本后携带新节点仍拒绝。master完整输入与单一输出、保存重放、PG原函数权限和零需求规则见[标准设计](../sql-foundations.md#integer-series-v63)，未验证混合二进制部署。

### LocalPlan v58 标量基数守卫的普通消费者

现有`__cspark_scalar_value`表示扩至普通SELECT等消费者，仍为v58最低版本，无新字段或版本。adapter对可证明不会抛表达式错误的多行RHS收集MIN/COUNT，在实际消费者检查基数；有限独占投影用既有Limit节点保存全局前缀。旧保存图中的ScalarSubquery仍保持原含义，不自动猜测改写；受影响SQL重新编译取得新需求域。整个可失败RHS与有限Filter掩码仍门禁，见[标准契约](../sql-foundations.md#deferred-scalar-v58)。

### LocalPlan v64 日历帧算术树

每个节点的旧calendar_offset段之后写两行calendar_expression PRESENT；存在时递归写calendar_tree OP MONTHS DAYS MICROS INFINITY CHILDREN FACTOR，再写可选typed因子及孩子。树根四分量须与旧头一致；空段必须与无calendar_offset相符。OP0字面量、1NULL、2加、3减、4负、5乘、6除，孩子0/0/2/2/1/1/1；仅乘除带DOUBLE因子。递归深度64、计数及字节结构按原Reader围栏。旧布局不变，旧版本拒绝新表达式；外层Task/BoundPlan/ExecutionPlan不变，混合版本部署未验证。Worker初始化计算后复用旧边界，[语义与限制](../sql-foundations.md#calendar-expression-v64)。

### LocalPlan v65 窗口初始化状态

在v64 calendar_expression段之后，每节点追加frame_initialization_only BOOL及两端row_offset_expression PRESENT/typed-expression。存在整数表达式须有ROWS/GROUPS帧及相应PRECEDING/FOLLOWING边界，固定偏移必须0，表达式不引用输入、结果为BIGINT/INTEGER/SMALLINT。初始化标记只准无聚合的WindowAggregate、LAG/LEAD/NTILE及可选排名，帧互斥；旧版本拒绝新状态，v1–v64布局不变。保存图保持表达式，Worker初始化后在本地副本解析偏移；RANGE仍维护检查。外层协议与19种公共行类型不变，须匹配部署；[契约](../sql-foundations.md#window-initialization-v65)。

### LocalPlan v66 truth-only Mark

每节点在v65 frame初始化/row_offset_expression段之后追加mark_true_only BOOL。true仅准LeftMarkJoin，右Schema非空、谓词为左右输入分离的比较AND，末列BOOLEAN NOT NULL；其他节点不能携带，v65以前拒绝。false仍为原单列/单比较、可空BOOLEAN的v15/v47 Mark。没有新的行类型或外层协议，v1–v65布局不变；保存图保留新模式，混合版本部署未验证。新模式只承诺TRUE匹配，不把复合UNKNOWN当作可空Mark结果暴露，见[契约](../sql-foundations.md#compound-exists-v66)。


### LocalPlan v67 切片边界消费守卫

v67新增标量函数`__cspark_slice_bounds(value, limit, offset)`，后两参数必须BIGINT、允许NULL；结果类型与NULL性仅来自value。消费该表达式时先检查OFFSET再检查LIMIT，负值分别报错；NULL边界不报错，value本身包括NULL原样透传。未消费CASE分支或空外层输入不得提前检查。它负责边界校验，不负责取行，也不把NULL LIMIT变成0。value生产者仍遵循原消费域；PG接入还须遮蔽无效边界造成的提前基数/算术错误，不能据此宣称任意value计算的错误优先级已解决。

节点布局沿v66，新增表达式能力要求v67，v66及更早计划拒绝携带此函数。当前完成Worker、编解码与PG签名转换桥；直接守卫的Portal参数、custom/generic缓存及撤权已验证，受控的纯等值相关LIMIT $1/OFFSET $2改写已接入并验证空域、消费需求及generic/custom缓存；其余行相关/可失败边界仍受控，也不复用标量基数错误伪装切片错误。


### LocalPlan v68 延迟错误状态消费

v68新增`__cspark_deferred_error(value, state)`。state必须是非NULL BIGINT，枚举0为无错误、1为标量多行、2为负OFFSET、3为负LIMIT；未知状态（包括运行时NULL）报invalid deferred error state。0原样透传value，包括NULL；结果类型与NULL性仅来自value。此枚举是类别标识，不是错误优先级，不能按编号MAX/MIN选择错误。CASE未选分支及空输入不调用消费守卫。

候选值与错误状态应由生产者分别构建，在实际消费域恢复错误。守卫本身不隔离任意可失败子表达式，也不选择多个生产者的首个错误；一般嵌套转换必须另外保留条件需求和顺序，不能据此放开。节点布局沿v67，函数要求v68，旧版本编码及伪装旧前缀解码均拒绝。外层Task/BoundPlan/ExecutionPlan与19种行类型不变，混合版本部署未验证。

PG 的 `cspark_deferred_error(anyelement,bigint)` 仅作 VOLATILE 转换签名，其 C 函数体拒绝业务计算；新部署建立签名，旧部署不自动迁移。PG 私有对象和指针不进入 LocalPlan；master 的生成状态与需求降低规则见[SQL 需求契约](../sql-foundations.md#按需消费延迟错误与缓存)。本协议只规定状态函数、类型、版本门禁和拒绝规则，不维护各 SQL 组合的转换算法。

### LocalPlan v69 窗口输出过滤的有限消费

v69不新增节点或载荷字段，标记已开放的窗口输出依赖Filter→同序有限LIMIT/OFFSET能力。frontend保留原消费、排序和表达式，master核对独占消费、纯过滤及字段依赖证明，并在需要该能力时提升版本；旧reader拒绝v69，新的Worker也拒绝用v68描述该消费形状。

v69 的有序扫描、有限消费者、共享生产域与错误需求由[窗口消费契约](../sql-foundations.md#窗口函数与有限消费者)定义。任务私有 Filter/StreamingLimit 适配不进入公共载荷，不保存其本地运行状态。该版本不开放任意失败谓词、不同排序或一般异常捕获。

### LocalPlan v70 ProjectSet 零步长错误状态

v70 不改变节点载荷，新增 `__cspark_deferred_error` 状态 4（series zero step）。
master 在 ProjectSet 原消费位置检查该状态，空 seed 或 LIMIT 0 不初始化生成器；
非空 seed 必须报零步长错误，即使系列范围本身为空。状态不是普通常量折叠错误，
沿现有显式守卫的原生 VOLATILE 属性执行。新计划标为 v70，旧 reader 明确拒绝；
v1–v69 的原状态含义不变，v69 的字面状态 4 也拒绝。

### Task v11 局部 Top-N 候选配对

原生格式 5 沿用分区合同字段，在 `native_partition` / `native_key` 后增加：

```text
native_topn role limit offset state_codec key_count
native_order_key column_index descending nulls_first
...
```

role 为 Local(0) 或 Global(1)。limit 必须为正，limit/offset 及其和不超过 INT64_MAX；
keys 非空且最多 10000。列为已核验候选 Schema 内零基位置：Local 使用完整 output_schema，
Global 使用唯一输入 source.schema。方向与 NULL 顺序必须与真实 TopN 的直接列绑定匹配。
显式 state_codec 标志与真实图核对，支持局部候选包住原有状态合并/解码图；
旧格式 3 仍按原隐式状态格式读取，不能向旧格式添加显式标志或新元数据。

Local 必须 offset=0，保留底层 RowLocal/HashJoin/HashAggregate/HashJoinAggregate scope 与 keys；
不能用 PartialAggregate 或 Single。Worker 要求 Local 根为有限 TopN、无 unpruned_offset，
剥去该根后重新推导底层合同；Global 可有上层投影，但真实 TopN 的 limit/offset/orders 必须
对应单输入代理及声明，分区合同仍为 Single。同形节点的用途由显式角色和 Stage 配对共同证明。

两种角色均使用 Task v11；当前 Worker 最大能力为 14、Remote 仍为 7，旧格式 1..4 编码不变。
ExecutionPlan 禁止 Local 成为结果、表输出或旁路输入，只能经唯一 Gather 交给唯一终端 Global
Task；候选 Schema/keys 相同且 local.limit=global.limit+global.offset，完整生产者覆盖继续严格校验。
见[执行图](execution-plan.md#原生-stage)与[验证记录](../../work-items/native-local-topn.md)。


### Task v12 完整域查询组合

原生格式 6 在分区字段后增加 `native_composition 1 STATE_CODEC`，标记允许含
LogicalUnion、LogicalDistinct、非递归 LogicalMaterializedCTE/LogicalCTERef 的固定 DuckDB 图。
只有 `Single`、无分区键、无局部/全局候选元数据的完整域片段可使用该格式；不扩大 RowLocal、
HashJoin 或聚合分区证明。保留显式状态 codec 位供完整域中的状态函数使用。
图编解码与 Worker 重建核对实际组合算子和 capability 标志，不能通过旧格式隐式开放算子。
所有该片段输入均须通过单 Task 的完整 Source/Gather 域校验；共享 CTE 的 producer/ref 保留在
同一原生片段内，执行一次的保证限每个 Attempt，不表示失败重试时只计算一次。

格式 6 要求 Task v12；Worker 广告最大能力 14，Registry 保留 5..13 准入，Remote 仍为 7。
派发时按片段要求核对能力，旧 Worker 11 不会收到组合任务；旧格式 1..5 与 Task 6..11 编码不变。
来源固定、有效 Attempt 选择、输出发布和恢复权威均不改变。见[查询组合记录](../../work-items/native-query-composition.md)。


### Task v13 分布式 DISTINCT

原生格式 7 沿用格式 6 的 `native_composition 1 STATE_CODEC`，分区 scope 新增 HashDistinct(6)。
此格式严格要求一个输入来源、一个实际 DISTINCT 等价键的 Hash 路由证明，composition=true，
state_codec=false 且无 Top-N 元数据。重复行的全部 DISTINCT 键相等必然使所选路由键相等；
Worker 重建时核对真实 DISTINCT 目标与键绑定，再由 DuckDB 比较完整元组去重，Hash 碰撞不替代比较。
每个消费桶须读取全部生产 Task 的对应桶，不能只在任意文件或任意子集内去重。
旧格式 6 继续只允许 Single 完整域；不能用格式 6 降级携带 HashDistinct。
格式 7 要求 Task13，Task12 Worker 派发前拒绝。Remote 仍为 7，旧 Task 编码保持不变。

native RowLocal 片段可通过既有 Narrow 逐分区读取上游；`read_group` 仅在该组合下标记分支来源，
同组只能引用同一生产 Stage/端口且必须完整、无重复覆盖其输出。此读取不新增 Worker 算子或 Task 字段。
UNION ALL 保留所有分支分区，重复引用仍保持袋次数；共享 CTE 的多个消费域相互独立，
不把不同消费者的过滤/投影合并成一份计算。见[分布式组合记录](../../work-items/native-composition-distribution.md)。


### Task v14 原生窗口

原生格式 8 在分区字段后保存 `native_window 1 COMPOSITION STATE_CODEC`。
window 标志必须为真，composition 独立反映实际图是否同时包含 CTE/集合/去重结构；旧格式 1..7
不得携带窗口图。格式 8 允许 Single 无键完整域，或新 HashWindow(7) 单来源、单分发键证明。
HashWindow 禁止 composition、状态 codec 和 Top-N 候选元数据，Single 可保留完整区域所需状态 codec。
Worker 从真实 LogicalWindow、窗口分区表达式及来源绑定重新核对 window/分区能力，不能按声明跳过证明。

普通窗口分区的完整元组相等必然使选中的实际分区键相等，因此可按一个真实键分发，
桶内 DuckDB 仍按全部 PARTITION BY 和 ORDER BY 字段计算；每个桶须读取全部生产任务的对应块。
无分区或无法证明的窗口使用完整 Gather，不能按文件独立执行全局排名/窗口聚合。
同一片段中的窗口必须具备一致分区域；不同规格的切分或 Single 回退由 master 决定，Worker 不重选全局分布。

格式 8 要求 Task14，旧 Worker13 在派发前拒绝；Remote 仍为7，旧窗口之外的编码和 scope 不变。
局部排序/窗口缓冲/聚合计算仍归固定 DuckDB，不增加调度、Attempt 或恢复权威。
见[窗口实施记录](../../work-items/native-window.md)。


### Task v15 原生窗口帧与分数排名

原生格式 9 沿格式 8 的 `native_window 1 COMPOSITION STATE_CODEC`，随后增加
`native_window_frames 1`。此标志由实际图推导：分数排名、非默认 peer RANGE/GROUPS
或 EXCLUDE 需要它，旧格式 8 不得夹带新能力。UP..UF 等语义无差别的完整分区及
无排序默认完整 RANGE 仍可使用旧能力；旧排名在无 EXCLUDE 时帧独立，也保留旧能力。不能仅凭前端版本决定 Worker 最低版本。
格式 9 仍只允许 Single 或 HashWindow，状态/组合及 Top-N 限制沿格式 8。
Task14 Worker 在派发前拒绝该片段，Task15 不改变 Remote7 或 Attempt/输出恢复权威。
帧边界、排除和函数由固定 DuckDB 执行，完整分区需求保持，见[实施记录](../../work-items/native-window-frames.md)。


### Task v16 完整域任意条件 Join

原生格式10在分区字段后保存
`native_any_join ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`，ANY必须为1，其他位反映实际图。
仅实际LogicalAnyJoin需要新能力；普通comparison Join无Hash资格完整域执行仍沿既有格式。
格式10强制Single无键、单Task完整输入，不带Top-N候选；可同时保留窗口/帧/CTE/状态codec标志，
WINDOW_FRAMES不能脱离WINDOW。旧格式不得夹带ANY图，新格式不能仅声明空能力而无实际ANY图。
Worker恢复时重验真实图标志与Single分区合同；Task15及以下在派发前拒绝格式10，不降级。
完整域Join不新增状态权威，沿原有生产/完整Gather/Attempt输出及丢失重算；Remote仍7。
见[Join完整域记录](../../work-items/native-complete-join.md)。


### Task v17 原生固定对象输入

原生片段的实际输入含精确object URI时，外壳使用Task17，片段format与计算能力保持原值。
编码器与客户端按`required_task_protocol(TaskSpec)`同时计算图能力和对象输入能力，旧Worker16
在派发前拒绝；解码Task17必须确实含原生URI输入，旧Task6..16不得夹带URI后静默升级。
仍沿既有`object URI`及`range 0`编码，Remote7沿已有对象来源标记，不新建下载协议。
URI须精确、无glob；path/bytes/empty不能同时携带，不接受range。纯本地文件原生Task维持原版本。
Worker按既有输入配置解析共享file、S3与HDFS，再把明确locations绑定至原生scan；不能枚举新对象。
来源URI不进入原生计算载荷，EXPLAIN报告每Stage真实最低Task能力。
见[固定对象接入](../../work-items/native-object-sources.md)。


### Task v18 INTERSECT / EXCEPT

原生格式11在分区字段后保存
`native_set_operations SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`。
SET与COMPOSITION必须为1，其余位从实际图推导，WINDOW_FRAMES依赖WINDOW。
实际INTERSECT/EXCEPT图仅允许Single无键完整域，无Top-N候选；同一图可保留ANY/窗口/状态codec，
不能仅修改旧format冒充支持新集合节点。旧Worker17在派发前拒绝。

最低Task版本同时覆盖计算图与对象输入，故集合图含URI仍为Task18，不能降为Task17。
Remote仍7；输出、Attempt与恢复权威不变。原生逻辑集合的ALL次数与NULL等价由固定DuckDB执行。
见[集合记录](../../work-items/native-set-operations.md)。


### Task v19 窗口取值与 FILTER

原生格式12保存
`native_window_values VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`。
VALUES与WINDOW必须为1，其他位反映实际图；实际LAG/LEAD、FIRST/LAST/NTH、NTILE、
窗口FILTER或新增统计/布尔窗口需要该能力，Query v15被优化消去窗口后不强制升档。
窗口保留Single完整输入或HashWindow完整分区域；HashWindow不得混入组合/状态/ANY/集合图。
组合集合仍要求Single及COMPOSITION，ANY仍要求Single，无Top-N候选元数据。

旧Worker18在Submit前拒绝。Task19同时保留对象输入、帧、组合等已有能力，不降为Task17。
Worker恢复重验真实图标志和分区域；Remote7及Attempt/输出选择、取消和重算权威保持。
详见[原生窗口](../../work-items/native-window.md#窗口取值与-filter)。


### Task v20 有类型 RANGE 偏移

原生格式13保存
`native_window_ranges RANGE VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC`。
RANGE、WINDOW、WINDOW_FRAMES必须为1，其他位反映实际图。实际EXPR_PRECEDING_RANGE/
EXPR_FOLLOWING_RANGE需要新能力；消去的新窗口按实际剩余图选择旧能力。
分区域沿Single完整输入或干净HashWindow，集合/ANY仍只允许完整Single；不携带Top-N候选元数据。

Worker重验单个ORDER键、实际字段身份/原生加减、offset类型与初始化期属性；
可用SQL origin/cast作为旁证，不将缺失的SQL导出信息判为无效执行图。
零偏移和typed NULL优化仍按固定内核合同保留。旧Worker19在派发前拒绝，
对象URI与其他图能力同时保留，Remote7和Attempt/选中输出权威保持。
详见[有类型RANGE](../../work-items/native-window-frames.md#有类型range偏移)。

### Task v21 原生 VALUES 图

原生格式14新增内部 `LogicalExpressionGet` 能力，保存：

```text
native_values VALUES RANGE WINDOW_VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC
```

VALUES 必须为 1，其他位反映实际图能力，沿用原来源、Schema、分区和 payload 字段。
格式14要求 Single 完整输入域，不携带 Top-N 候选元数据；不将 VALUES 复制到每个来源分区。
纯 VALUES 图可为零来源、零输入的完整 Task，混合来源沿既有完整 Gather 交接。
实际图若已消去 ExpressionGet，则根据剩余图选择原格式，不由 Query18 强制升档。

Worker 恢复时重新核对真实图的 VALUES 标志、单 child、列类型/行宽，以及最多10000行、
10000列和10000单元格预算；逐单元表达式沿已有类型化原生检查。
该门槛只开放 LogicalExpressionGet，不因名字相近放开任意 ChunkGet、TableFunction 或相关输入。
旧 Worker20 在派发前拒绝，不能降级删标记；对象输入及窗口/集合等实际图能力同时保留。
Task21 不改变 Remote7、Attempt 选择、完整输出验收、取消和恢复权威。
PG 值描述与 Describe 类型交接见[原生 VALUES 协议](frontend-master.md#原生-values-与-pg-类型交接)，
实现证据见[整体迁移记录](../../work-items/native-planning-completion.md#原生-values-接入)。

### Task v22 闭合子查询图

原生格式15新增：

```text
native_subqueries SUBQUERIES VALUES RANGE WINDOW_VALUES SET ANY WINDOW WINDOW_FRAMES COMPOSITION STATE_CODEC
```

SUBQUERIES 必须为1，其余位反映实际图。实际 Mark/Single Join、DelimJoin/DelimGet，
以及固定内核标量 FIRST/cardinality-error 图需要该能力；整个依赖域为 Single 完整输入，
无分区键或 Top-N 候选元数据，不能拆开相关域后向每个来源分区复制子查询。
Query20 若已去关联成普通 SEMI/ANTI 等现有图，继续沿该图原有 Hash/完整域证明和协议，
不因前端版本强制 Task22。

Worker 恢复时核对真实能力、Mark/Single Join 签名，DelimJoin 的域侧及去重列，
DelimGet 必须位于匹配类型的闭合祖先域内；不接受游离 DelimGet。
尚未降低的 BoundSubquery 或 depth>0 的相关列不得进入 Task，固定 scalar FIRST 与
cardinality guard 的签名/身份也须重验，不顺带开放任意 error 函数或逐行 Apply。
旧 Worker21 在派发前拒绝，VALUES/窗口/集合/状态等实际能力位不能被降级删除。
Remote7、Attempt 选择、输入覆盖、取消与完整输出验收继续沿原合同，不新增恢复权威。
Query 值和词法关系见[SubLinks 协议](frontend-master.md#原生-sublinks-与词法作用域)，
实现及选定证据见[迁移记录](../../work-items/native-planning-completion.md#原生-sublinks-首批接入)。

### Task v23 原生片段表输出

Task23 仅新增 `native_fragment` 与 `table_output` 的组合，不新增原生图格式；
图继续按实际算子使用格式1..15。普通原生 SELECT 仍按实际图及对象输入选择原协议，
Task17 仍表示原生对象输入兼容能力，不表示表写出。组合任务必须在派发前确认 Worker 能力至少23；
Task22及更旧 Worker 拒绝，不能降级成普通查询输出。

外壳保存 `table_output 1`、`table_port 0` 与 `table_schema`，随后为已有原生片段和输入输出字段。
只允许一个 port=0 的 Single 文件输出；目标列数、逐位置精确类型与合法字段 ID 必须匹配。
`native_output` 保留真实计算列名、字段 ID、类型及可空性，目标 Schema 独立保存；
不能通过修改计算签名伪装目标类型或 NOT NULL。
Worker先恢复并验证原生图和计算chunk，再由既有 Parquet writer 按位置写目标名称和字段 ID，
使用 Immediate 模式；目标 NOT NULL 在写出验收。空结果仍生成带目标 Schema 的完整文件。

Result仍使用表用途的v3，Remote仍v7；完整文件与Manifest发布、取消、Attempt选择及内部表
prepare/seal/commit权威均不变。无提交方的旧 Hudi `NativeTableWriter` 回调已删除；
该类型化表输出继续沿现有 Parquet 输出与内部表发布链执行。
实现及待验证项目见[原生 INSERT SELECT](../../work-items/native-insert-select.md)。

### Task v24 流式整数生成器

实际保留固定DuckDB builtin integer generate_series in-out图时，使用格式16与Task24。
`native_generators`依次保存generators、subqueries、values、window_ranges、window_values、
set_operations、any_join、window、window_frames、composition、state_codec。
格式16要求generators=true、完整Single域且无Top-N片段元数据；旧格式拒绝该标志。
Worker按真实图校验固定builtin身份、三BIGINT输入、seed子树和函数状态合同，不能仅凭函数名称放通。

只有实际图触发新能力；Query22或被优化消除的生成器不强制Task24。
若同时有table_output则要求max(Task23,实际图能力)，生成器写表仍为Task24。
旧Worker23在派发前拒绝，Remote7/Result/Attempt/提交权威不变。
本批Task24组合已完成所选验收；范围和证据见[整数生成器迁移](../../work-items/native-generators.md)。

### Task v25 原生文件行范围

Task25承载原生片段输入的既有`range 1 BEGIN END`，区间为每个物理文件的零起始半开行号，
不是多文件全局行号。不新增原生graph format；要求max(实际图能力、table intent的23、对象输入的17、range的25)。
无range仍沿已有选择规则，旧Worker24及以下派发前拒绝有range的原生任务；伪降级不能绕过解码后的精确版本校验。

range必须非空、begin<end<=INT64_MAX，不能用于empty或producer Exchange文件。
编译器以固定来源元数据核完整row-group边界和多重集覆盖；Worker逐location保留range，
独立核各文件物理列名/类型，再启用DuckDB file_row_number过滤并投影原Schema；混合/多range输入按UNION ALL保留重复。
公开来源列与file_row_number同名时不生成range，手工伪造range也拒绝，不能隐藏真实列。

完整文件传输、选中Attempt、取消及Shuffle重算权威不变；range是文件内读取范围，不宣称字节网络Range读取。
实现及已完成的本批所选验收见[原生扫描配置](../../work-items/native-source-scans.md)。

### Task v26 原生 Join 分布合同

实际Broadcast Join或新增普通直接同型宽键Hash资格使用图格式17/Task26；
已有整数Hash、窗口/Distinct宽键不因前端版本或Worker库存机械升级。
`native_join_keys`依次保存join_keys、build_port、probe_port、generators、subqueries、values、
window_ranges、window_values、set_operations、any_join、window、window_frames、composition、state_codec。
格式17要求join_keys=true。无Broadcast两port均0；BroadcastJoin追加scope8，携带两个实际Join键和不同的合法build/probe端口。
历史scope0..7不变。Task能力取max(实际图、range25、table23、object17)，旧Worker25派发前拒绝。

Broadcast首批仅普通等值INNER/LEFT/SEMI/ANTI的合法right build；特殊Generator/Mark/Delim仍完整Single。
right保留原SQL右侧身份；Worker恢复时核实际Join类型、左右来源与声明角色，不能凭标志换算法。
旧saved Single及已有Window/Distinct宽键不按新分布资格重新解释。
Stage要求probe为无Exchange的Narrow，每个生产块在全Stage恰好一次；
build为Broadcast，每个消费者读取完整已选生产块集合。来源Schema、完整覆盖和选中Attempt证明沿原合同，
不能以Source/Table文件伪装已物化build。

新宽键仍直接同型公共标量；不开放任意复合/不透明类型或computed key，不重解释旧Hash合同。
实现及已完成的本批所选验收见[原生 Join 策略](../../work-items/native-join-strategies.md)。


### Task v27 原生倾斜 Join 资格

图格式18新增scope9 `SkewJoin`，复用有序的两个实际键，`join_keys=true`，无Broadcast角色；其它scope不使用格式18。
接收端严格恢复后只接受Project/Filter包裹的普通Inner等值Join及两独立row-local来源；不能把可含外连接的HashJoin资格直接用于拆分。
计算payload、来源、输出和固定内核身份不变；新增的是接收端必须验证的分区资格，旧Worker26派发前拒绝。
实际Task能力仍取图/行范围/表写入/对象输入的最大值，旧图不机械升级。

首批仅终端、无外发Exchange、Single输出、每Task同一桶。
单侧probe子集在Stage中恰好覆盖全部块，build复制完整同桶块；双侧对子集组做完整Cartesian配对覆盖，缺对或重复对均拒绝。
只复用已选完整物化，保留generation和未启动任务激活门禁，不能通过改写Manifest冒充倾斜统计。
实现与验证范围见[原生AQE工作项](../../work-items/native-adaptive-planning.md)。

### Task v29 分区非等值 Inner Join

原生格式 20 使用独立 scope `PartitionedNestedLoopJoin(12)`，固定左侧 streamed、右侧完整复制，两个来源端口必须不同，`keys` 为空，不携带等值 Join 的 `join_keys` 或其他图能力。格式复用 `native_join_keys` 行中的角色字段，但其布尔值必须为 0；它不是格式 17 的等值 Hash 合同。接收端必须重新解码实际 LP，核对普通 Inner comparison Join、非空且不含等值/NULL 等值条件、无易变/副作用、两侧独立 row-local 来源与固定左右角色；伪造为非等值的等值 payload 必须由 Worker 拒绝。

PP 冻结完整谓词和 streamed/replicated 角色，streamed 侧分布要求为 Any，继承其已有分区域，不强制插入 Hash Exchange；右侧沿已有 Broadcast Exchange 交接。Stage/RDD 保留 streamed 分区域，逐任务验证其唯一消费及右侧完整复制，不能重复消费 streamed 分区或只读取复制侧子集。输出只保留仍可证明的 streamed 分布，不新增顺序；后续 Exchange 仍须满足消费者自己的合同。计算可直接按既定输出合同写 Shuffle 桶，不要求中间普通文件；格式 20 / Task 29 不变。取消、重试、Attempt 选择和完整输出发布复用原路径。

Task 最低能力为 29，格式 20 不能降为 Task 28 或伪装其他 scope；Protobuf 分区枚举新增值 12，旧 Worker 在派发前被能力门禁拒绝。普通等值广播、Range 和既有格式的最低版本不变。首期不支持 Outer/Semi/Anti/Cross、任意三输入组合或自动成本选择。

## 格式21：直接输出列来源与 Task30

在可利用 Hash 属性的 Filter/Project 和 Inner Join 片段中，`output_lineage` 按输出字段记录直接输入 `(port, field)`，只保留类型不变的直接列；不是对任意表达式或外连接的等价声明。格式21要求非空、唯一且类型匹配的来源，保存文本及 Protobuf 字段22携带相同内容。Task校验沿 Narrow 来源追到真实 HashExchange，对照键和逐任务桶归属；Worker恢复原生树后重新推导来源并精确核验。缺失/伪造证明、错误桶归属或降为Task29均拒绝。格式21最低Task30，旧格式的最低能力保持不变。开关边界见[优化器合同](../optimizer-framework.md#已有单键-hash-分区利用)。

## 格式22：窄依赖 Map 与 Task31

格式22以 scope13（MapPipeline）声明一个逐分区 probe 和多个完整广播 build；`native_map` / `native_build` 保存角色，Protobuf 的 partitioning 字段4、5传递相同值。角色必须互斥、无重复且完整覆盖全部来源。Worker 恢复实际原生树后逐层验证普通等值广播 Join 的合法 build 侧、唯一 probe 来源及每个 build 叶子；允许末端已拆分的 partial aggregate，不把完整聚合放宽成逐分区求值。聚合状态仍由既有 state_codec 及实际原生树一致性检查约束。Task31 是最低派发能力；旧 Worker 不接收这类计算。

ExecutionPlan15 在 Stage 内保存去重的原生计算变体，每个 Task 选择一个变体，所有变体输出 Schema 相同。Union 拼接 Task 编号与父逻辑分区身份分别保存；Hash 来源证明按父分区身份核对，不能以拼接后的 Task 编号推断原桶。各分支的 read_group 分别进行完整覆盖和唯一桶归属验证，不能混合不同父数据域。变体只在派发前解析为既有 TaskSpec，不增加 Worker 运行时执行分支或第二套 Attempt 权威。历史编码仍按各自格式读取；当前运行验证范围见[执行区域](../../design/physical-plan.md#窄依赖与-mapreduce-执行区域)。

## 格式23：多输入 UNION ALL 与 Task32

scope14（UnionLocal）只用于不同来源端口各出现一次的扫描／确定性投影／过滤／UNION ALL 树；必须有 composition 能力、至少两个来源且无全局算子或其他能力混用。RowLocal 仍严格只允许一个来源。格式23通过现有 native_join_keys 能力段携带标志，无 Map 角色字段；最低 Task32，Worker32 才声明接纳，旧格式和最低版本不变。原生树恢复后重新推导证明，声明 scope 不能替代实际树校验。

本阶段 ExecutionPlan 只接纳互相独立的 Source 端口，不接纳 read_group、Narrow／Shuffle／Gather，也不据此接通共享菱形图。端口、显式空输入与来源 Schema 沿既有 TaskSpec 和原生恢复路径校验。该证明不改变主规划器已有逐分支拼域、Task 变体或恢复权威。

## 格式24：共享分组袋局部证明与 Task33

scope15（GroupedUnionLocal）与格式24／Task33一一对应；仍使用既有 composition 能力和来源列表，不改 RowLocal、UnionLocal 或旧格式。恢复原生树后，按来源槽规范化各端口的扫描／投影／过滤链，再用固定 DuckDB Expression::Equals 比较计算链多重集，保留重复次数和链内顺序。只接纳各来源完整物理名称／类型一致、链多重集对称的纯 UNION ALL 树；拒绝相关／参数／聚合／窗口／易变／可能报错表达式和预算外树，CTE及其他算子不进入证明。格式24不得套入Task23／25等历史信封，旧Worker32不接收；Worker和注册能力上限同步为33，旧任务最低版本不变。

ExecutionPlan 首批只允许一个共享 read_group：全部端口为 Shuffle，来自同一父Stage／输出端口／Hash Exchange，Schema精确一致。每个Task完整读取一个桶，全部桶由互不重复的Task覆盖；不允许跨桶、缺块、重复块、分组混用、变体／物理读取修订或额外消费端Exchange，输出保持单端口Single。已有read_group及ProducerPartition编码继续负责来源身份，派发不增加第二套恢复状态。
