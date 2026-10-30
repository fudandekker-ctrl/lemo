# Task、LocalPlan、远端封装与结果协议

公共定义为 [TaskSpec / ResultManifest](../../../include/cspark/protocol/task.hpp)和[LocalPlan](../../../include/cspark/protocol/local_plan.hpp)；编码校验见 [task.cpp](../../../src/protocol/task.cpp)、[local_plan_codec.cpp](../../../src/protocol/local_plan_codec.cpp)。本文规定协议对象与兼容边界，SQL 能力见[能力矩阵](../../development/capabilities.md)。

内部 RPC 使用生成的 Protobuf TaskSpec、LocalPlan、RemoteTask、ResultManifest；方法定义见[transport](transport.md)。以下版本号描述独立保存格式及 inventory 的能力门禁，不是网络文本信封。

## 协议对象和版本

| 对象 | 当前最高版本 | 职责 |
|---|---|---|
| Task | v5 | Query/Stage/Task/Attempt 身份、输入、计算片段、输出端口和布局 |
| LocalPlan | v70 | 类型化任务内关系与表达式；独立于 Task 外壳版本 |
| Remote | v8 | 输入定位、来源分类、发布目标、全部 Exchange 摘要和独立缓存资格 |
| Result | v3 | 完整 Attempt 输出清单与表输出用途；数据结果也可保持 v2 |

当前托管集群准入要求 Task 5 / Remote 8 及固定 DuckDB 版本，见[Registry 校验](../../../src/master/cluster/registry.cpp)。编码器按实际字段选用兼容版本，不把最高版本当作所有消息的固定前缀；未知能力必须拒绝，不能降级重提为另一输出用途。混合版本滚动部署没有由兼容 reader 自动得到验证。

## 身份与发布

当前 Task/Attempt 的请求快照、结果选择和 Stage 轮次只保存在 master 内存。正常执行不写恢复回执，也不从目录重建查询；编码与结果验收仍适用。[当前边界](../../design/master.md#45-aqe-的持续迁移与验证边界)。

`query/stage/task/attempt` 标识执行，Worker incarnation 和注册关系区分进程实例。相同 Attempt 和规范描述重发幂等；不同描述不能复用身份。只有关闭完整文件并生成成功清单后才报告成功，调度器验收并选择一个完整 Attempt；失败/迟到输出不参与结果。

数据端口、目标 Schema、分区编号、文件大小及摘要按相应格式校验。输出清单不授权表提交；表适配收到选中候选并确认原生提交后，才能报告写入成功。

## Task 外壳兼容

| 版本 | 新增内容 |
|---|---|
| v1 | 显式历史 SQL Task；旧操作和模分区规则按原意义读取 |
| v2 | `local_plan`、多端口类型化输出和原生计算 |
| v3 | 输入的单文件半开行号范围 `[begin,end)`；空输入不带范围 |
| v4 | 表输出端口与目标 Schema，使用目标字段 ID 写 Parquet |
| v5 | Range 分布及有界直接桶号路由 |

字符串使用 `std::quoted`，不是 JSON。路径、计数、输入范围、Schema、版本、输出覆盖和尾随内容由 codec 与验收层拒绝检查；不能忽略范围后读取整个文件。源文件行号属于各文件，不能当作多文件全局行号。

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

Result 前缀和相同执行身份后是 operation、可选 table_output 标志、`status succeeded` 与 outputs。v1 每项为 partition/path/rows/bytes；v2/v3 在 partition 前增加 port，v3 要求 LocalPlan 操作且 table_output=1。普通 LocalPlan 的 SHA-256 随最终 Parquet 字节写出计算，成功关闭后通过 Worker 本地回执交给发布；摘要覆盖 footer，写失败/取消不发布。每文件采用 DuckDB 的 CONCURRENT_SEQUENTIAL 队列，按逻辑偏移顺序更新摘要，保留实际定位写入的并发；全部写入关闭成功后才采用回执。合并存储在已有复制循环中核对并保留逐块摘要，历史写出路径仍在发布前计算一次；带原生写入或发布回调的输出保留原按需读取摘要及确认顺序，不套用普通输出缓存。普通输出元数据 RPC 读取绑定成功 Attempt 的摘要并检查文件大小，不重新扫描内容；下游下载、损坏回退和结果保留的实际内容校验保持。普通成功清单本身不包含 SHA-256；摘要由输出元数据/选中回执和发布契约绑定，不能仅凭清单字节大小认定内容相同。清单需要结合 Task 完整布局验收，不能从 Result 解码成功推断已选中或已提交。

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
