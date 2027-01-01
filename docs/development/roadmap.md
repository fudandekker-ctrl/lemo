# 研发路线图

目标职责和不变量以[标准设计](../design/README.md)为准；本页维护阶段、依赖与验收条件，[研发入口](README.md)提供活动问题导航，[能力矩阵](capabilities.md)维护当前支持范围。具体实现顺序由用户指定范围和源码差距确定，候选项不自动构成实施授权。

Result action 同链/远端寿命与 controller ID 的限定验证范围以原 AQE owner 为准；[AQE 空关系传播](../reference/spark-aqe.md#aqe-propagate-empty-relation)已补齐 DeserializeToObject 根重分区保护并取得限定规则及 PG 代表读验证。最新远端整合版按用户要求跳过编译和测试，不将既有局部证据外推为整合验收。默认 Result factory 已按批准范围接入原生读路径，尚未编译测试；完整 AQE 重规划/回链、原三个注册失败及最终集成验收尚未关闭。

发布整合：`develop-spark` 合并已更新 `origin/main` 的 `d078f17a6` 与本迁移提交（含 `40e26cf2a`）。保留 main 的 Lemo 命名/配置、运行时过滤、类型化分区等改动，同时迁移新增头文件/命名空间/构建目标；protobuf `lemo.wire`、native 私有标识/计算 ABI 和独立 cppgc 包目标维持各自原合同。冲突中保留原迁移修正的调度旧 Attempt/容量阈值等断言及 main 的新增独立测试，不以选一侧覆盖实现。正式 模块边界检查通过，Python 入口静态语法核对通过；**未构建最终 C++ 整合版、未跑完整回归、未作新增独立审查**。此前 collector 报告只证明对应历史制品，不能推导命名整合后通过。默认 factory 基础接线已实现但未编译测试，接续从原 AQE owner 和本表剩余关闭条件继续。

本轮独立接续原浮点归一化WIP `6971196fe`：LIST/MAP与原三份夹具适配owner/Member/显式Root；generic STRUCT、固定ARRAY、完整聚合代表值及DISTINCT生产证明仍按[原owner](../reference/catalyst-rules.md#normalize-floating-numbers)界定，未构建验证，不升级模块完成状态。未触及其他聊天工作区。

该整合批次中的 gRPC 配方及 PG 构建入口修正属于环境准备。正式九项 r2 验证中断，未执行产品测试；独立组件缓存更新 `d5495fc94` 合入后只做了静态核对。LIST/MAP 已接入浮点归一化的局部实现，原拒绝用例改为同输入的正向资格检查。STRUCT、固定 ARRAY、未知附件及原错误门槛保留；±0 代表值与 DISTINCT 的生产证明仍归[浮点归一化参考](../reference/catalyst-rules.md#normalize-floating-numbers)。

显式 Spark RDD 组合的源码与未运行边界见[能力矩阵](capabilities.md#spark-rdd-组合的源码边界)及其原 owner；模块状态不因未编译、未运行的实现扩展升级。

<a id="fragment-design-validation"></a>
## develop-execute 的主路径与迁移顺序

[规划目标](../design/planning.md#duckdb-distributed-planning)、[片段图](../design/physical-plan.md#fragment-dag)与[分区展开](../design/planning/compilation.md#fragment-task-mapping)已完成[固定来源读查询实验](develop-execute.md#execution-acceptance)。[默认 DuckDB Frontend 的实际绑定结果](develop-execute.md#exec-09)已在测试 Master 上接通固定单表隔离读。[片段展开和 Job 校验](develop-execute.md#exec-10)已脱离原关系块。[Master 默认读路径](develop-execute.md#exec-11)对普通读与 EXPLAIN 优先采用符合条件的固定单表片段。[片段读已跳过标准规划准备](develop-execute.md#exec-12)。[单表 LP 跨实例实验](develop-execute.md#exec-13)已从恢复 LP 独立展开任务图并完成 Worker 交付，已抽出不依赖关系树的准入条件，仍需核对 LP 表达式资格和优化后未接纳时的同请求处理。后续按[分支整体计划](develop-execute.md#overall-progress)扩大覆盖。每批把已验证的能力接入默认入口，同时移除失去调用方的兼容代码。下列条件用于判断能否简化规划链。现有 Spark 迁移的进度与测试不能代替新链路的验证。

| 要回答的问题 | 需要的证据 |
|---|---|
| DuckDB LP 能否独立承载关系计算？ | 在不同实例恢复固定的扫描、过滤、投影与表达式，核对重复列、别名、NULL、类型、方言和错误。环境或来源身份不符时必须拒绝。用零 Exchange 的多 Pipeline 查询验证无需逐算子分布式包装。 |
| 交换边界能否保证正确性？ | 先用按键分组对照已共置与随机分片，覆盖空分区、重复键、空输入、全 NULL 和关闭预聚合。再对照广播与双侧重分布、连接键改变后的再聚集、全局 TopN。核对实际读取映射、行袋与有序结果。 |
| 分区依赖能否独立于算子树？ | 验证共享生产者、多消费者、合并桶与任务重试。注入选中 Shuffle 丢失、旧 Attempt 迟到和取消，核对重算范围、无重复贡献、回收与 AQE 修订前后的输入覆盖。 |
| 哪些优化仍需全局关系信息？ | 对多表 Join、共享 CTE、关联子查询和窗口核对 DuckDB 优化前后的列绑定、求值次数与切分合法性。记录无法局部处理的反例，再决定有限扩展和成本决策位置。 |

比较时固定输入、方言和参数，以等价单机查询和现行生产链交叉核对。若片段图无法表达必要的分区或恢复信息，保留对应执行描述。简化程度以实际消除的重复表示及新功能所需改动衡量，运行收益需另作同条件测量。

## 阶段与依赖

| 阶段/方向 | 状态与范围 | 依赖与验收条件 |
|---|---|---|
| DuckDB 片段与兼容规划 | Master 默认优先展开受支持的单表片段，未接纳查询和写入输入保留 C++ Spark 规划。新功能优先复用 DuckDB 关系表示和执行图 | 兼容链合同见[规划框架设计](../design/planning/spark-framework.md)，依赖与退出条件见[下方迁移计划](#spark-framework-migration) |
| 远端结果存储 | S3/HDFS 归档后可按原 Query ID 跨重启打开结果。进一步将远端文件生命周期控制交给 Master 仍待职责决策，见[结果存储设计](../design/master.md#result-storage-modes) | 当前配置见[存储模式指南](../guides/deployment/cluster.md#远端结果存储)；后续先决定清理所有权与故障收尾，再确定实现及验收，跨重启范围以[持久归档契约](../reference/result-storage.md)为准 |
| 关系优化与分布属性 | 持续演进候选：属性满足、Exchange选择、更多Join与子查询形状 | 先证明身份、完整计算域、分布/排序要求和求值边界，再改写；在 DuckDB LP 上决定切分和分布，逐步将分区依赖和 AQE 修订迁到受检 DAG |
| SQL能力扩展 | 按能力矩阵选择类型、内置函数、窗口、统计状态及UDF完整切片 | 按固定DuckDB默认语义及兼容迁移清单贯通前端、协议、规划、Worker及结果，分布式机制参考 Spark 的语义和约束；未知能力不批量放行 |
| 共享与复用扩展 | 一般自动子计划复用等候选方向 | 复用须证明确定性、生产者身份、消费者映射、物化布局、失效及释放；组合AQE与故障恢复分别验证 |
| 固定来源任务粒度 | 现行行组分片、小文件打包与独立回退合同归[扫描规划](../reference/scan-planning.md)，本页只维护后续依赖 | 配置开放依赖参数治理；资源择优依赖并行度/打开成本标定；远端故障和真实规模性能分别验收，不从本地Task数推导收益 |
| 性能与超时 | 独立专项，按实际瓶颈选择切片 | 先固定制品、输入、配置与计时口径；优化不得放松正确性、预算或发布契约；实验分支证据不自动计入main |
| 表与事务、部署验证 | 按对应模块和平台另定范围 | 保持Catalog、事务与原生表系统权威；按接口验证提交/恢复；Linux、物理多机和容量需各自实测，不从回环结果外推 |

上述后续方向没有排定日期或隐含优先级。共同基础契约先于依赖它的优化与组合能力；独立专项可在范围明确后分别推进。

<a id="spark-sql-compatibility"></a>
## Spark SQL 前端兼容性

兼容目标固定在 Spark 4.0.1 的提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。
当前实现见[能力矩阵](capabilities.md)，前端与后端交接见[查询协议](../reference/protocols/frontend-master.md)。
本节维护产品范围内批处理 SQL 的兼容基线和验收顺序；不以覆盖全部 Spark 语法、API、连接器或运行器为关闭条件。具体范围沿[算子迁移边界](../design/planning/spark-framework.md#算子迁移范围)判断。

| 验收范围 | 固定源证据和实施前置 |
|---|---|
| 查询语法和名称绑定 | [SqlBaseParser.g4](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseParser.g4) 的入口覆盖语句、表达式、标识符、类型及脚本。沿查询块验收 FROM/JOIN、别名及歧义、CTE、派生表、相关子查询、集合操作。先确认多来源授权与列身份，再增加依赖同一作用域的组合。 |
| 分析、表达式和查询结果 | [Analyzer](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala) 分阶段解析关系、函数和引用。验收类型与隐式转换、函数、聚合、窗口、生成器、NULL、时区、排序及错误条件。先核对已有类型与函数合同，再决定 adapter 映射或必须的后端调整。 |
| 会话和命令 | 从固定 grammar 的语句和 SET/RESET 入口追到实际 Session、目录与命令实现。按命令核实命名空间、配置、临时对象、参数、元数据查询、DDL/DML 和目录 provider 的副作用与失败行为。普通 SET 和查询变量引用的范围见[变量命令边界](../reference/catalyst-logical-plan.md#removed-variable-commands)。 |
| 端到端参照 | [SQLQueryTestSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SQLQueryTestSuite.scala) 为输入配执行黄金文件及单独分析黄金文件；用例可导入其他文件，带会话配置和配置组合。兼容清单以固定来源的文件、用例位置及配置为键，执行侧分别核对类型、结果、顺序或行袋、错误和副作用。按功能补上该 suite 之外的解析、Analyzer、目录、命令及 provider 测试。 |

集合运算的时间戳合并仍有缺口。固定 Spark 的 ANSI `WidenSetOperationTypes` 对 DATE/LTZ 和 NTZ/LTZ 均选择 LTZ。
本地 `spark_sql_values` 实验将此规则接到分支投影后，`DATE '1969-12-31'` 在与
`TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00'` 做 UNION ALL 时输出 `1969-12-30 16:00:00`，
与当前 Spark SQL CLI 的 UTC 预期 `1969-12-31 00:00:00` 相差八小时。
同一个 LTZ 字面量与 `TIMESTAMP_NTZ '1970-01-01 00:00:00'` 做 INTERSECT 时，
规划器报 `native read set operation requires qualified actual result keys`。
原生集合键资格和 NULL-safe Join 默认值均显式排除 `TIMESTAMP_TZ`。
当前 adapter 给本地时间字段附加显式 UTC 偏移，再走现有 LTZ 转换。共享连接时区无需调整。
`spark_sql_values` 验证 DATE 和 NTZ 显式转 LTZ，以及三种类型混合的 UNION ALL，覆盖负年份、NULL 和微秒精度。
同一用例集验证 VALUES 列、CASE 结果分支和 COALESCE 参数采用 LTZ 公共类型，并覆盖未选中的无效转换。
`spark_sql_temporal` 验证 DATE/LTZ 和 NTZ/LTZ 的 UTC 比较，覆盖带偏移的等价时刻、微秒排序和 NULL。
`spark_sql_case` 验证 `NULLIF` 的 Spark 比较提升与左值返回类型，包括 DATE/LTZ、STRING/LTZ 和 STRING/BOOLEAN。
DATE 提升经 NTZ 午夜转换，再附加 UTC 偏移，使查询执行和 `DESCRIBE QUERY` 都能绑定。混合类型路径复用普通 CASE，
未验证 Spark `With(left)` 的求值次数语义。参见
[Spark NullIf](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/nullExpressions.scala#L146)。
若要开放 LTZ 的去重和比较路径，待确认的最小后端变更是在现有集合键资格与原生比较路径内验证并启用该类型，
覆盖 UTC 等价时刻、NULL 与真实零值、重复行、跨 Worker 哈希一致性和 PG 回归。
对照 [ANSI 类型提升](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiTypeCoercion.scala#L73)
和 [时间类型合并](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercionHelper.scala#L228)。

ANSI 的字符串提升将 STRING 与时间戳的共同类型定为对应时间戳类型。
`spark_sql_temporal` 对照 `typeCoercion/native/binaryComparison.sql` 的等值结果，并验证字符串字面量比较的偏移、NTZ 微秒顺序、NULL 和无效转换。
运行时字符串日期转换支持 DATE。动态字符串到 NTZ 或 LTZ 仍缺实现。
NTZ CAST 和比较中的字符串字面量支持校验并丢弃数字偏移与 `Z`，保留原本的时间字段。NTZ 类型字面量仍拒绝时区后缀。
`spark_sql_temporal` 覆盖紧凑偏移、带冒号的偏移、`Z`、微秒和无效偏移。带秒的输入也支持 Java 固定时区别名
`UTC`、`GMT`、`UT` 及其数字偏移。数字偏移支持 `±HHMMSS` 与 `±HH:MM:SS`，
集合覆盖跨日换算、微秒保留和超过 ±18 小时的失败。区域时区与 LTZ 仅时间输入仍待补齐。
参见 [ANSI 字符串提升](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiStringPromotionTypeCoercion.scala#L81)、
[NTZ CAST](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/DateTimeUtils.scala#L79) 和
[时间戳解析](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkDateTimeUtils.scala#L553)。

时间类 `TRY_CAST` 仍需接线。Spark 的 `try_cast.sql.out` 对有效 DATE/TIMESTAMP 返回值，对非法格式返回对应类型的 NULL。
当前前端 `ExpressionKind::Cast` 由 `bind_common_scalar` 构造普通 Catalyst Cast。内部 `CastMode::Try` 已在时间旅行时间戳绑定中使用，
但前端表达式缺少请求该模式的合同。待确认的最小后端方案是为现有 Cast 表达式增加可选模式并约定旧请求的默认值，
将合法输入的范围、偏移解析和 Spark 的 NULL 语义分别验证。需覆盖前端计划编解码、分析、Task 求值与 PG 普通 CAST 回归。

### SQLQueryTestSuite 证据口径

以固定提交的 `sql/core/src/test/resources/sql-tests/` 为基准，用输入相对路径、展开后的语句位置及有效会话配置识别用例。按上游 runner 解析导入和显式分隔符，按文件保留语句顺序与会话状态，并展开配置维度的组合。运行结果与 Analyzer 输出分别匹配各自的黄金文件。文件存在或语句能解析只提供清单或入口证据。没有对应黄金文件的场景须明确记录，按对应上游专项或可复现 Spark 结果验证。

逐条回放从匹配的 analyzer 黄金树读取排序约束，按全局排序逐行比较或按行袋比较，并记录 `comparison_order`。
分析输出缺失或被遮盖时，成功查询不计为已匹配。该分类用于比较输出，Lemo 的分析树本身仍需单独验收。
参见 [Spark SQLQueryTestHelper](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SQLQueryTestHelper.scala#L118)。
固定 `order-by-ordinal.sql` 通过 `hive.cli.errors.ignore=true` 在同一会话完成回放，12 条中 10 条匹配，包含三条预期越界错误。
`SET` 输出按行对照，类型按 CLI `SettingRows` 的两列字符串合同核对，报告标明类型证据来源。两条 `SORT BY` 尚未接入。
固定 `using-join.sql` 前两条创建语句完成，第一条内联临时视图间的 LEFT OUTER JOIN
在 Stage 实际集合域校验处拒绝，后续排序与连接用例尚未运行。
固定 `typeCoercion/native/concat.sql` 在同一会话回放 10/14 匹配。混合 BINARY/STRING 与
旧 `spark.sql.function.concatBinaryAsString` 在当时回放中已覆盖，现已移除；该历史匹配数不代表当前候选的回放结果。第 2 条尚缺 DOUBLE 到 STRING 的转换，
第 12 条数组 VALUES 解析失败，导致第 13、14 条无法解析其临时视图。
数组夹具同时含嵌套数组、结构和 map。[公共逻辑类型](capabilities.md#public-scalar-types)目前只开放标量，Task 的内部 List/Struct 存储标记不能提供 Spark 公共嵌套类型及逐层空值属性。
该缺口需要先确定公共类型和 Arrow 结果合同。DOUBLE 到 STRING 需要对照 Spark 的 JVM 格式，特别是指数表示、负零和极值。

Spark 的 [ToBinary](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/stringExpressions.scala#L3009) 在分析时求值格式参数，再选用严格 HEX、UTF-8 或严格 Base64 解码；[TryToBinary](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/TryEval.scala#L243) 复用同一解码表达式并捕获求值错误。当前 `spark_sql_binary_overlay` 验证 UTF-8 字面量格式、TRY 的 HEX 解码和部分格式诊断。格式列被拒绝，非字面量可折叠格式仍待支持。
Lemo 的适配层先绑定 `VALUES` 表达式，再交由原生规划求值；仅用现有 `VALUES` 入口无法在适配层选择解码分支时取得常量。可评估在原生 ingress 复用现有的常量资格检查和求值器，再生成解码表达式。现有 `UNHEX` 的正则保护会将非法 HEX 转为 NULL，严格路径需要保留转换错误。共享表达式入口如需扩展，须先确认其计划兼容性，并验证列值、可折叠格式、直接与 TRY 的错误传播及 PG 行为。

固定 `try-string-functions.sql` 回放 `20261211T045828Z-dc37dbe7` 中 18/35 匹配。第 34 条验证 TRY 的整数格式经字符串转换后返回 NULL。第 16、29 条另以 HEX 验证原始字节 `2020`、`0ABC`，原始黄金文本比较仍保留差异。其余未匹配包含 12 条 Base64 和 3 条可折叠格式表达式。
[Spark 严格 Base64 校验](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/stringExpressions.scala#L2749) 允许省略末尾填充，并按 Java 的空白分类及填充状态校验。[DuckDB 固定版本](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/common/types/blob.cpp#L201) 的 `Blob::FromBase64Size` 要求输入长度为四的倍数。候选最小改动在共享标量入口接入 Spark 的严格校验和规范化，补齐所需填充后复用 DuckDB 解码，并保留严格模式与 TRY 的错误边界。共享入口扩展待确认。验收需覆盖固定回放、逐行非字面量输入、填充及空白边界、已存计划读取和 PG 标量回归。

固定 `bitwise.sql` 回放 `20261211T050744Z-08dde2e2` 中 5/46 匹配。已通过空输入和全 NULL 的 `BIT_XOR`、不同整数宽度及 DISTINCT、HAVING 中的 `BIT_AND`。原生 [BitwiseGet 和 BitwiseCount 编译](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp#L1521) 已包含边界报错、NULL 传播和按 BIGINT 符号扩展计数。Spark SQL 仍缺从共享表达式入口到这些节点的绑定，移位和按位操作符还需接入正确优先级。
第 27 条 `BIT_XOR(...) OVER (PARTITION BY ... ORDER BY ...)` 已进入原生规划。其拒绝点在 [窗口片段能力校验](../../modules/query/spark_task/src/native_rdd_planning_compile.cpp#L687)，会分别约束带分组键的扩展框架和完整单分区窗口。尚需核对该用例实际生成的框架及 Hash 片段元数据，不能依据报错解除保护。验证需覆盖分组与排序、重复排序键、NULL、跨 Worker 的分区输入及 PG 窗口回归。

Spark 的 `AstBuilder.withQueryResultClauses` 将 `SORT BY` 生成 `Sort(global = false)`，只约束分区内顺序。
Lemo 的 NativeQueryBlock 仅承载排序键，`catalyst_query_blocks.cpp` 在普通绑定和计数重写路径均显式构造全局 Sort。
后续最小接缝是在现有查询块编码中增加可选的排序范围，旧请求仍按全局解释，绑定时将分区内范围交给现有 Sort 和 SortExec。
该共享合同变更待确认。验证需覆盖双 Worker 分区内次序、无全局排序 Shuffle、`LIMIT` 组合、黄金回放以及已有 PG 排序和旧计划解码。
参见 [Spark AstBuilder](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/parser/AstBuilder.scala#L1162)
和 [Lemo 分区内排序执行说明](../reference/spark-plan.md)。

运行 `python3 scripts/spark_sql_inventory.py <Spark 源码目录>` 可生成 JSON，记录 SQL 序列、文件指令配置组合和未解析的导入。执行及 Analyzer 黄金文件的语句顺序与输入一致时，`expectations` 按同一顺序保存每条语句的 schema（如有）、输出或 Analyzer 快照。提供 `--file-index <固定 Git 树索引 JSON>` 时，文件集合、Git blob 哈希、导入和语句顺序均须通过核对。清单标注 UDF 执行变体和预置表夹具，并按 suite 配置、文件类型会话设置、文件指令的顺序生成初始有效配置组合；同键以后设置的值为准。该字段记录 runner 显式设置的配置。Spark 其余隐式默认值和语句执行后的会话状态由运行对照取得。清单阶段不运行 SQL。

| 入口 | 当前证据和验收缺口 |
|---|---|
| 只读查询 | CLI 使用部署授权的固定来源，将查询块交给现有计划入口。`spark_sql_session` 对照固定版本的部分字面量、注释和排序序号黄金用例，覆盖结果、类型元数据或拒绝行为。排序序号用等价内联数据，越界诊断在 CLI 消息中包含 Spark 条件名和 SQLSTATE，以及序号与列数。Spark 的结构化错误参数和语句位置仍待对齐。全清单尚缺逐条执行证据。 |
| SET、RESET、命名空间与临时对象 | [CLI 指南](../guides/deployment/frontend.md#spark-sql-本地-cli)列出已接入的会话配置。`spark_sql_session` 覆盖配置对后续语句生效及重置。仍需核对 Spark 配置清单、查询间隔离、当前命名空间及临时对象生命周期。 |
| DDL、DML、元数据与 provider | `spark_sql_session` 覆盖按名读取列元数据和默认查询 EXPLAIN，包含授权失败。目录枚举、DDL/DML 及其 provider 差异仍待验收，需核对权限、表状态变化和失败后的可观察状态。 |
| 多语句输入 | CLI 支持分号分隔的语句，按[会话规则](../guides/deployment/frontend.md#spark-sql-本地-cli)核对语句间状态、默认遇错停止和显式忽略错误时的行为。[SQL 脚本控制流与动态 SQL](../reference/catalyst-logical-plan.md#legacy-sql-scripting)在当前批处理范围外，不计入验收。 |
| 显式事务语句 | 固定 Spark 将 `START TRANSACTION`、`COMMIT` 和 `ROLLBACK` 归入 `unsupportedHiveNativeCommands`，由 `visitFailNativeCommand` 报无效语句。对照项为错误条件及无副作用。表提供者的单语句原子提交、失败恢复及并发可见性仍按各 DDL/DML 命令分别验收。`spark_sql_session` 已覆盖三条语句的 CLI 错误条件、SQLSTATE 和批次遇错停止。结构化错误参数和语句位置仍待对照。见 [Spark grammar](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseParser.g4#L425) 和 [SparkSqlParser](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkSqlParser.scala#L393)。 |

Spark CLI 的 `TIMESTAMP_LTZ` 转 `TIMESTAMP_NTZ` 或 `DATE` 需要显式使用会话时区。受管 Iceberg 写入复现中，`2024-03-01 00:01:02.123456+02:00` 在 CLI 的 UTC 会话应得到 `2024-02-29 22:01:02.123456` 和 `2024-02-29`，直接依赖原生 cast 却写入 `2024-03-01 06:01:02.123456` 和 `2024-03-01`。该路径已撤回。待评估的最小接缝是为 adapter 暴露一个带显式时区参数的受限表达式，复用现有原生 `timezone` 调用绑定，保留共享执行环境配置。需验证带偏移字面量、持久列、跨日、微秒、NULL 以及已有 PG 时间行为。见 [Spark Cast](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala#L632)。

`INSERT OVERWRITE` 在 Spark 的静态模式下对无分区子句的写入使用恒真覆盖条件，动态模式使用独立的分区覆盖计划。Lemo 的目录事务已有非分区受管表整表覆盖及目标 head 冲突检查。分区表的整表替换仍需单独核对目录事务边界。前端共享写入入口的 `StatementPlan` 目前只传递追加与分区覆盖范围，提交准备仅在收到分区范围时设置覆盖意图。整表覆盖的最小接缝是在共享语句编码中增加显式整表覆盖意图，在协调端校验覆盖授权与目标布局后映射到现有目录事务，并保留旧语句的追加语义。已有类型化分区范围只携带值，接入 Spark 的命名静态分区还需要把声明的列绑定到固定 Iceberg identity 分区字段后再提交。两项共享边界变更待确认。验收须覆盖覆盖有数据的表、零行清空、并发 head 变更时拒绝及原表保持、回执重放和 PG 追加及分区覆盖回归。见 [Spark ResolveInsertInto](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala#L1189)。

`SHOW TABLES` 的固定上游实现按当前或指定命名空间枚举目录，支持模式过滤，返回命名空间、表名和临时对象标记。
Spark 的 `SessionCatalog.listTables` 在 `global_temp` 枚举共享全局视图，再附加当前会话的局部临时视图。
Spark 将全局视图管理器放在应用的 `SharedState` 中。Lemo CLI 当前仅有单次调用的局部临时视图，
`SHOW TABLES IN global_temp` 已接入这部分输出。全局临时视图需要明确共享会话的身份、授权和生命周期。
CLI 的未知命名空间诊断含 `42704 / SCHEMA_NOT_FOUND`，`SHOW COLUMNS` 的已解析名称冲突含
`42K05 / SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE` 和两侧命名空间。Spark 错误对象的结构化参数及语句位置仍待对照。
参见 [Spark SessionCatalog](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/catalog/SessionCatalog.scala#L1028) 和
[Spark SharedState](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/internal/SharedState.scala#L163)。
Lemo 的 `ReadContext` 接收角色和非空的已知名称列表；`Sources` 是无角色参数的运维入口，包含已配置来源的端点信息。两者均未提供按角色和命名空间枚举的结果合同。
待确认的最小后端接缝是由现有目录权威返回角色可见的表标识，前端处理模式过滤和输出；会话临时对象由会话合并。验收须覆盖显式与默认命名空间、不可见表、空结果、模式及临时视图。
[Spark V1 实现](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/command/tables.scala#L850)、
[Spark V2 实现](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowTablesExec.scala#L36)、
[Lemo Master 接口](../../modules/query/runtime/master/src/query/query_service.cpp)。

**托管表 CREATE TABLE。** 固定 Spark 的 `CreateTableExec` 将标识、列、分区转换和表属性交给已解析的目录。目录报告同名表时，普通 CREATE 报错，`IF NOT EXISTS` 允许成功；后者也处理查重与提交之间的并发同名创建。
Lemo 的 [QuerySchemaControl](../../modules/query/integration/src/query_write_preparation.cpp#L156) 已负责请求鉴权和托管目标映射。[PG 网关](../../modules/frontend/postgres/src/pg_gateway.cpp#L338)在创建映射中提供命名空间身份和所有者身份，[Iceberg 事务服务](../../modules/catalog/transaction/src/iceberg/service.cpp#L2733)要求两者非零，并以请求来源及操作标识恢复既有事务。
候选接入是先核实部署目录能否为 Spark 会话提供可验证的命名空间及所有者映射，再复用该入口和既有提交生命周期。若现有目录无法提供映射，需先审议由目录解析身份的最小合同调整。验收需覆盖有权与无权角色、重复及并发创建、`IF NOT EXISTS`、提交失败后的状态和 PG 原路径。当前依据为源码，尚未验证 Spark 建表接入。
[Spark V2 CreateTableExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CreateTableExec.scala#L28)。

首个关系绑定增量验收两张已登记表的 INNER JOIN、等值 ON 和限定列引用，
同时覆盖自连接、歧义列、NULL 键、重复键和未授权来源。
现有 `read_context` 接受唯一来源名列表并按请求顺序返回固定绑定。前端须先检查所有来源权限，
同名来源的自连接共享来源描述，各 SQL 出现位置独立保留关系和列身份。
后续 JOIN 形态按上游 grammar 和分析行为逐项验收，包括 USING/NATURAL、外连接、半连接、反连接和 LATERAL。

已知差异：

**TRY 聚合溢出。** `try_aggregates.sql` 本地回放 `20261210T234137Z-4ecbc2a3` 匹配 8/32，包含普通整数、全 NULL 和最终 BIGINT 溢出。前端复用宽累加后安全收窄，Spark [Sum](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Sum.scala#L129) 则在累加及合并状态区分空值与已溢出。中间已溢出而后续抵消的行为仍需核对；DECIMAL、区间及操作数自身错误的差异均未关闭。

**内联表的全局数值窗口。** 本地 `20261210T233625Z-0f28e157` 的 `SELECT SUM(f) OVER (), SUM(d) OVER () FROM VALUES (1.25F, 1.25BD), (2.00F, 2.00BD) AS t(f,d)` 在 Stage 校验报 `parallel collection Stage must cover its actual standalone RDD domain`。同次运行的普通数值 SUM 已输出正确结果及类型。已登记来源的分区窗口复测 `20261210T233704Z-be7f830b` 通过；内联表的全局窗口仍需沿该 Stage 的 RDD 域定位。

**TRY_CAST 执行合同。** Spark 的 `Cast` 按目标类型和求值模式区分不合法的类型组合、输入值转换失败与子表达式错误。Lemo [NativeQuery 表达式](../../modules/foundation/common/include/lemo/common/expression.hpp#L6)只有普通 Cast 描述，[查询入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp#L279)据此构建默认模式的 Cast。[本地执行绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp#L1958)已接收 `is_try_cast()` 并传给原生引擎。
Spark 前端目前对若干整数、布尔和浮点路径用已有表达式显式校验。动态日期和时间戳的范围、地区时区等失败需在原生转换处变为 NULL；候选最小接缝是让 NativeQuery 传递转换模式，保留普通 CAST 默认值，并验证子表达式失败继续传播及 PG 原路径。公开合同调整待讨论，区间类型还需单独核对公开表示。
[Spark Cast](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala)。

**嵌套 CTE 与外层列。** 固定 Spark 的 `ResolveSubquery` 在父计划上下文中分析子查询，`resolveOuterRef` 绑定外层属性。上游 `cte-nested.sql` 第 4、5 条分别在未引用 CTE 和标量子查询投影中引用外层 `id`；Lemo 回放 `20261210T225846Z-fd4a48f1` 均报未知列。第 6、23、24 条确认不可见 CTE 未被误绑定，但当前 CLI 报来源未授权，与 Spark 的关系不存在错误不同。
Spark SQL 适配层按子块先于父块的顺序绑定，创建子查询表达式时才在 `bind_subquery` 登记父块。共享 [NativeQuery](../../modules/query/plan/src/native_values.cpp#L224) 已有外层引用标记。候选前端改动是在绑定子查询前准备外层列作用域，再复用现有捕获标记，验证本地列优先、歧义、外层身份以及未引用 CTE 的分析行为。不可见关系的错误映射需保留已登记与无权来源之间的授权边界。尚未修改运行代码。
[Spark Analyzer](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala#L2218)。

**共享路径的 PG 回归证据。** 本地运行 `20261210T230020Z-41c1d57e` 的 `pg_native_query_scalars` 通过，`pg_native_query_scopes` 在纯常量递归 CTE 的 `lemo_compile` 调用报 `0A000`。HEAD `f7256d1f4` 的 [PG 入口](../../modules/frontend/postgres/src/pg/resident.c#L108)与[测试断言](../../scripts/pg_native_query_scopes.py#L90)已包含这处合同冲突，当前工作树两个文件均无差异；未执行独立 HEAD 构建。后续 `20261210T230133Z-530579cd` 的 PG 聚合执行在自连接分组查询中报 `XX000`，诊断来自 [NativeReadSession::activate](../../modules/query/integration/src/native_read_session.cpp#L615) 的线程上下文检查。Master 失败制品 `pg-resident-2hadxxkj/master/logs/failures/*-15/failure.txt` 与 `coordinator.log` 显示查询已进入 execution，随后在该查询第一个 Stage 事件前失败；前一条查询成功交付结果。Master 在此窗口先从执行定义提取并创建 Result action，再执行 action。[普通 Result action](../../modules/query/integration/src/native_result_stage.cpp#L108)与 [来源 AQE Result action](../../modules/query/integration/src/native_adaptive_result_action.cpp#L385)均有显式请求上下文恢复入口。应先观察该查询选择的 factory 和实际调用线程，再定位未被上下文覆盖的调用；失败制品没有调用栈，尚不能选定修复位置。PG 聚合回归目前没有通过证据。

当前工作树的 PG 标量用例通过。协议用例在取消查询后的下一条请求返回 `53300`，单独重跑通过（`20261211T043934Z-83114ce3`、`20261211T044042Z-c74bcdc7`）。集合操作的独立重跑 `20261211T044132Z-c3878772` 中，`INTERSECT DISTINCT` 和链式 `EXCEPT DISTINCT` 通过，`EXCEPT ALL` 外层聚合复现上述 `ThreadContext` 检查。该结果将影响范围扩到集合操作与聚合的组合，仍缺足以识别具体回调的调用栈，也未验证干净基线。

诊断运行 `20261211T045100Z-9d98c2de` 的堆栈确认，Shuffle 观察器在规划线程初始化时规范化一个物理计划，复制节点时激活原生会话触发检查。观察器现已在规划线程回调中恢复捕获的 `ThreadContext`。复测 `20261211T045259Z-7019424e` 越过原先失败的 `EXCEPT ALL` 聚合及结果断言，`spark_sql_values` 通过。PG 集合操作套件随后在 `EXPLAIN (FORMAT JSON) EXECUTE` 的泛型计划处报 Range Exchange 缺少准备 Job 执行器。
[Master ExplainPlan](../../modules/query/runtime/master/src/query/query_service.cpp#L1199) 使用不带准备任务执行器的解析入口。[Range 准备](../../modules/query/integration/src/native_read_planning.cpp#L1226) 需要运行真实采样 Job，[现有展示合同](../reference/protocols/execution-plan.md#explain-display-boundary) 要求展示前校验完整执行计划。可选方案是单独展示尚未采样的物理计划并明确待定的分区边界。该方案涉及扩展展示合同，待确认。现有验收仍要求精确可执行计划，未放宽。

**TIMESTAMP 类型、时区和扩展年份。** 固定 Spark 的 `AstBuilder.visitTypeConstructor` 按会话 `spark.sql.timestampType` 解析不带修饰的 TIMESTAMP，并区分显式 LTZ 和 NTZ。LTZ 的文字解析使用会话时区；NTZ 的本地字段保持独立。固定黄金输入 `datetime-special.sql` 包含负年份、五位年份、仅年份字面量和 `make_timestamp`。
本地回放 `20261210T222557Z-9389c89d` 匹配前两条扩展 DATE 和第三条默认 TIMESTAMP 字面量；第四条 `make_timestamp` 仍缺。当前 [Spark SQL CLI](../guides/deployment/frontend.md#spark-sql-本地-cli)支持日期、显式 NTZ 和 UTC 会话的 LTZ 字面量，LTZ 支持 Z 和小时分钟偏移。会话设置 `spark.sql.timestampType=TIMESTAMP_NTZ` 时，裸 TIMESTAMP 字面量和 CAST 类型也使用 NTZ。`spark_sql_temporal` 验证显式 NTZ 字面量和常量转换的负年份、零年及五位年份，并核对 CLI 输出。
现有 [NativeQuery 编解码夹具](../../modules/query/plan/tests/native_query_test.cpp#L435)已表示 `Timestamp` 和 `TimestampTz`，而[结果流](../../modules/engine/executor/tests/result_stream_test.cpp#L60)对后者输出 UTC 文本，含偏移量和 BC 后缀。应先沿既有类型合同核对 Spark 会话时区如何参与字面量求值和 CLI 输出，再验收无时区、数值偏移、地区时区、跨日、DST、负年份与上下界。共享标量对带时区输入另有限制；需逐个操作确认接缝。现有证据尚未验证 Spark 时区配置、带时区构造函数或非 UTC 会话的 LTZ 行为。
[Spark AstBuilder](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/parser/AstBuilder.scala#L3112)。

**MAKE_TIMESTAMP 构造语义。** Spark 对年月日时分执行 INT 转换，秒参数为 `DECIMAL(16,6)`。恰好 60 秒进位到下一分钟，带小数的 60 秒按无效输入处理。LTZ 先将本地字段按显式或会话时区转换为瞬间，NTZ 直接保留本地字段。无效日期在 ANSI 模式报错，非 ANSI 模式返回 NULL。
Lemo 已有 [MAKE_DATE 的共享绑定](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp#L1053)和两种时间戳结果类型。当前共享入口没有六字段时间戳构造的绑定。候选接缝需验证任务内原生函数签名能否保留精确微秒，并核对进位、NULL、ANSI 失败与带时区构造。单独拼接字符串并转换无法同时证明这些规则。已核对 runner 采用的 DuckDB 2.0.0 源归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）。`extension/core_functions/scalar/date/make_date.cpp` 的六参重载接收五个 BIGINT 和一个 DOUBLE，浮点小数舍入为微秒，返回无时区 TIMESTAMP；日期和时间越界抛转换异常。单 BIGINT 重载接收 epoch 微秒，拒绝无穷哨兵。`test/sql/function/timestamp/make_date.test` 覆盖六参往返、各位置 NULL 和可表示上界。候选最小接缝是通过现有标量绑定接入原生构造，以 Spark 的十进制规则先量化秒，并单独验证 60 秒进位、错误模式及 LTZ 转换；当前公开 NativeQuery 标量合同只允许 `make_date`，新增签名需按协议变更约定先讨论。
[Spark MakeTimestamp](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala#L2640)。

**查询时钟。** Spark 的 `ComputeCurrentTime` 采样一次瞬间，替换整棵计划中 `CURRENT_TIMESTAMP` 与 `NOW()` 的引用；`LOCALTIMESTAMP` 从同一瞬间按查询时区得到本地值。固定 `inline-table.sql` 含重复调用去重用例。Lemo [分析设置](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_settings.cpp#L206)已有查询时钟实现和快照表达式接缝，当前 Spark CLI 及公开计划标量入口尚无对应语义。应优先复用共享规划时钟，核对是否需要新增表达式标记，再验证同查询一致、跨语句重新采样、视图展开及多 Worker 一致性。
[Spark ComputeCurrentTime](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/finishAnalysis.scala#L101)。

**EXPLAIN 模式。** 固定 Spark 的 `QueryExecution.explainString` 对 `EXTENDED` 输出解析、分析、优化和物理计划，对 `COST` 输出逻辑计划统计和物理计划，对 `FORMATTED` 输出物理树与节点明细，对 `CODEGEN` 输出执行计划的 JVM 代码生成信息。
[Lemo ExplainPlan](../../modules/query/runtime/master/src/query/query_service.cpp#L1199) 复用带角色的计划解析并返回编译后快照的文本；[响应](../../modules/query/api/protocol/schema/transport_submit_plan_request.proto.inc#L10)只提供该文本和错误字段，Spark CLI 与 PG 共用此入口。
前端目前可输出默认计划，并按 Spark 条件拒绝 `EXPLAIN LOGICAL`。实现其余模式前，先核实能否复用规划阶段已有快照和统计，再确定是否需要公开额外数据。需分别验证四个模式的输出内容、缺失统计、授权失败和无查询执行，并明确 Lemo 的本地执行诊断如何对应 Spark 的 JVM 代码生成输出。
[Spark QueryExecution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L293)。

**显式半连接与反连接。** Spark 的 LEFT SEMI 和 LEFT ANTI 输出左侧列，右侧只参与匹配。普通等值半连接与反连接分别保留有匹配和无匹配的左侧行，右侧重复键不增加输出行数。
Lemo 的 Catalyst 分析和优化允许 `LeftSemi` 与 `LeftAnti`，当前 [NativeQuery 入口枚举](../../modules/query/plan/include/lemo/plan/native_query.hpp)只表示 Inner、Left、Right、Full，且 [解码入口](../../modules/query/plan/src/native_values.cpp)将 Join kind 限制在 0 至 3。
候选接缝是扩展该描述并确保 JOIN 条件仍看见右侧，后续投影和连接只能看见左侧输出。待核对既有 EXISTS/NOT EXISTS 降低是否能全量保留双侧条件作用域，再决定是否调整前端协议。
验收需涵盖 NULL 安全比较、空侧、重复行、USING/NATURAL、后续连接和右侧授权。
[Spark Join 类型](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/joinTypes.scala)、
[Lemo Analyzer 校验](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_read.cpp)。

**精确 DECIMAL 除法。** 固定 Spark 的 `Divide.resultDecimalType` 根据两侧 precision 和 scale 推导目标类型，再按配置检查结果精度。官方 `decimalArithmeticOperations.sql` 中，
`12345678912345.123456789123 / 0.000000012345678` 在允许精度调整时返回 `decimal(38,9)` 的 `1000000073899961059796.725866332`，关闭调整时按对应目标精度报溢出。
[共享绑定入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)的 Divide 目前只接受公开整数或 DOUBLE 结果，带精确 DECIMAL 结果的 `/` 由 Spark adapter 拒绝。后续接入需要原生精确商、目标 scale 舍入和溢出检查的合同证据。同一缺口影响 DECIMAL AVG，固定 Spark [Average](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala#L61) 的和状态使用 `DECIMAL(p+10,s)`（有界），结果使用有界 `DECIMAL(p+4,s+4)`，以精确和与计数求商。前端浮点与数值字符串 AVG 则使用现有 DOUBLE 聚合路径。
[Spark Divide 源码](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala#L702)。

**动态除法表达式的规划栈。** 在 macOS 本地双 Worker 夹具中，
下列合法查询进入 Master 的 planning 后 CLI 收到 `Socket closed`：

```sql
SELECT x / y / z, x / (y / z), (x / y) / (z / y)
FROM VALUES (24, 6, 2), (24, 6, NULL) AS t(x,y,z);
```

按 Spark 的 DOUBLE 除法规则，首行应为 `2.0, 8.0, 12.0`，第二行三列均为 NULL。
系统崩溃报告标记线程栈耗尽，触发栈反复进入
[Builder::scalar_value](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)。
动态除数的 ANSI 零除检查由 CASE 组成，增加了交给该递归绑定器的表达式深度。
同一夹具、同一构建的单层动态除法和已知非零整数除数的连续除法通过。
复现报告位于本次测试运行目录 `20261210T205938Z-569287c0`。
本地 arm64 测试构建中，该绑定 lambda 的函数入口先保存 32 字节寄存器，再为每次进入预留 46,288 字节固定栈空间。现将常见表达式与扩展函数分派到独立绑定函数，在诊断和条目计数后选取所需路径。绑定规则和查询协议沿用原合同。
`spark_sql_temporal` 保留原查询，并检查零除与 NULL 求值顺序。共享绑定路径的兼容性由 `pg_native_query_scalars` 验证。
其他扩展函数的递归栈边界需按对应输入验收。

**本地集合的隐藏排序键与 LIMIT。** 双 Worker CLI 验收中，
`SELECT b FROM VALUES (2,'a'), (NULL,'n'), (1,'b') AS t(a,b) ORDER BY a DESC NULLS FIRST LIMIT 2`
在 `ep.regions` 被拒绝，期望仅输出 `n`、`a` 两行。去掉 LIMIT 的同一排序已在
`spark_sql_session` 验收通过。定向诊断确认 TakeOrderedAndProject 候选 Stage 使用格式 78，
2 个实际分片对应 2 个 Task，无变体和表输出。拒绝条件为该 Stage 持有一个由下游读取登记的 Gather Exchange。
[Spark TakeOrderedAndProjectExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala)
的分区执行先保留各片候选，多片经单分区 Shuffle 汇集后全局选取，再应用 offset 与投影。
typed Stage 校验允许完整覆盖源分片的格式 78 本地 TopK 候选发布单桶 Gather，
复用现有 Worker 恢复和通用 Gather 覆盖校验。双 Worker `spark_sql_session`
已验证原 SQL及带过滤和非零 OFFSET 的结果。独立审查发现，格式 78
未携带常规 TopN 的候选/全局配对描述，typed Stage 校验尚未独立证明
重建计划中的消费方与候选使用相同排序及匹配的截断边界，仍待补齐。
PG 的 `pg_distributed_limit` 在 `sorted` 场景期望分布式候选 Stage。
同一工作区仅撤掉格式 78 校验变更后，仍在同一断言失败，归一化夹具路径后的计划一致。
两次均为格式 26 的来源 Stage 经 Gather 交给格式 5 的全局 TopN。PG 该场景的计划断言仍待核实。

[上游 Sum](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Sum.scala)
对整数采用 BIGINT，现有 Spark SQL CLI 的整数 SUM 使用公开 DECIMAL(38,0)。
当前 CLI 的 DuckDB 结果对照只证明 Lemo 行为，Spark 兼容仍须核对结果类型和溢出策略。
验收时保留已有 PG 接口和现有 CLI 行为的回归证据，并记录每项差异。
语法通过、内部节点存在、显式拒绝和单个配置成功各自只说明对应层次，完整支持须有终端证据。

<a id="spark-framework-migration"></a>
## C++ Spark 规划框架迁移计划

**适用范围。** 以下顺序、模块状态和历史验收记录描述 C++ Spark 兼容链。对 `develop-execute`，按[当前迁移顺序](develop-execute.md#overall-progress)扩大 DuckDB 片段覆盖。已经接管的计算无需再补齐等价的 Catalyst、SparkPlan 或 RDD 实现。仍被查询、写入或恢复依赖的机制按其现有合同维护。

本节拥有移植顺序、依赖和验收；架构及永久接口归[设计](../design/planning/spark-framework.md)，固定模块/源码/测试对应及完整目录归[移植清单](../reference/spark-porting.md)。目标已按固定 Spark 4.0.1 原模块移植恢复实施：不是先自行设计简化框架再补成功能相似版本。框架合同与算子覆盖分别验收；每模块实施前核对固定源码、类、关键合同、实际测试及必要适配。

<a id="spark-trunk-priority"></a>
### 推进与闭合口径

质量优先，按固定 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 原模块及依赖移植 LP→EP；包含 Analyzer/CheckAnalysis、Optimizer、统计/CBO、Planner/SparkPlan、分布排序、执行准备、QueryExecution、AQE 和必要 Stage/Task 生成接缝。必要支撑也纳入，不把已有结构当最终架构。PG 替换前端，DuckDB 拥有类型/函数/UDF/转换及完整 Task 内读写、计算、内存/spill；保留现有 Shuffle、集群、元信息、Attempt、输出和事务的唯一权威，经对应核查后适配；其接缝与正确性验证属于本目标，已有内部实现不计作待重新移植的工作。

必要依赖必须补齐；非阻塞函数、类型、算子分支留在原 owner，注明影响和完成条件，明确拒绝未支持路径。不能以空规则、静默旧链回退、非必要 Gather 或普通算子间强制物化掩盖缺口。确需偏离核心机制时，先说明具体不兼容点、最小适配和影响再讨论。可暂缓不等于从最终目标移除，目标内待办仍须最终完成。

状态只有五级：**未开始**（尚无实质核对/移植）、**核对完成**（对应范围、合同、依赖及适配已核清，未表示实现）、**移植中**、**模块闭合**、**集成闭合**。模块闭合须有核心机制、必要内部组合和范围匹配验证；集成闭合还须上下游真实接入并验证交接。默认批次仍拒绝、核心消费者未接或身份/作用域/分布/错误/生命周期关键合同缺失，均不能升级为闭合。单个限定合同闭合可以记录在“已完成”栏，不能据此提升整个模块；不按函数/规则数、类名、代码量或源码文件量计算进度。

<a id="spark-module-progress"></a>
### 唯一模块进度总表

本表是现有迁移目标的唯一模块进度摘要；详细源码对应、合同、待办与验证仍归所链接 owner，不新建目标、进度文件或重复台账。范围映射覆盖[23 个源码核对分组](../reference/spark-porting.md#模块总览)，将 QueryExecution、执行准备、PG 入口及 native Task 接缝单列，以免隐藏不同闭合门槛；这些行是职责导航，不是完成率分母。本次不报告总百分比。

**首次核实基线：2026-11-22 当前 worktree，包含未提交/未跟踪实现。** 已读取各组关键入口、实际消费者及具名报告；不是全模块逐行审计。基础组中的“闭合待核实”表示尚缺完整合同/组合与当前制品配对的认证证据，**不是已确认实现缺陷**。有明确默认拒绝或未接消费者的行则直接注明。无法确认的范围保留“待核实”，不推测完成。

证据约定：**历史聚焦**只证明链接报告中具名 result 当时通过，尚未逐行核对其历史制品与当前源码的完整一致性，不拼成当前整模块/整链通过；报告 `suite: all` 也不改变实际 selection。**本批代码聚焦**指各具名批次实现/测试与其已审冻结源码一致，后续仅文档更新另做文档检查；它仍不证明生产调度。测试/抽象 Session/Planner、显式边界夹具与真正生产消费者分别标明。各行日期表示最近状态摘要核实，不能替代测试日期或扩大验证范围。

| 模块及固定 Spark 对应范围 | 当前状态 | 明确闭合条件 | 已完成合同及真实消费者 | 主要阻塞 → 下一步 | 可暂缓待办 / 原 owner | 复现入口与验证边界 | 最近核实 | 必要合同与实现深度（固定验收范围） |
|---|---|---|---|---|---|---|---|---|
| 固定基线与源码/测试导航；tag/commit、LICENSE/NOTICE、清单 | 核对完成（来源定位） | 固定归档、Git tree、逐文件 blob/摘要与范围一致；语义移植另验 | 固定源索引及来源校验已有，供各模块核对使用 | 不是模块语义完成；新增依赖仍须先核固定源 | [固定清单](../reference/spark-porting.md)；范围外依赖逐项补核 | 当前索引为23组、3426项（1592源码、1834测试/资源），来源证据见固定清单；已补入SqlApiConf/Helper、LegacyBehaviorPolicy及本批ExperimentalMethods必要源文件并与固定Git tree核对blob；数量与索引一致，未重新核验全部文件摘要；不证明所有正文/测试已读或已运行 | 2026-11-23 | 依赖/接缝，不计核心完成量；所阻塞核心合同见本行闭合条件及下一步。 |
| trees：TreeNode/TreePattern/Origin/QueryContext | 移植中（闭合待核实） | 原树复制、遍历/改写、tag/结构比较及必要特殊形状/上下文组合有完整证据 | 永久 TreeNode 已由 Expression、QueryPlan 家族实际内部消费 | 本轮未发现该执行主干的确定缺口；完整特殊形状/缓存组合与制品配对待核实 | [树 owner](../reference/catalyst-trees.md)；语言栈/诊断差异可暂缓 | `catalyst_trees`；局部树合同，不认证整组闭合。 | 2026-11-23 | LP-T：遍历/改写/剪枝/元信息身份已有内部消费者；完整组合证据待核实；诊断格式可缓。 |
| expressions-core：Expression/NamedExpression/ExprId/Attribute/Alias | 移植中（闭合待核实） | 身份、引用、确定性、semantic equality/canonicalization 与 LP 组合反例闭合 | QueryPlan 和永久 LP ingress 消费真实表达式/新 Alias 身份 ；[原orderCommutative/n-ary Least](../reference/catalyst-expressions.md#least-native-prerequisite)已有真实canonical消费者；[原必要条件抽取](../reference/catalyst-rules.md#push-extra-predicate-through-join)已由真实Join规则消费；[三类永久排名及Frame/Order/Extract真实消费](../reference/catalyst-expressions.md#ranking-window-functions)；[NthValue双trait/typed default/复制](../reference/catalyst-expressions.md#nth-value)由真实规则/native窗口消费；[NamePlaceholder/CreateStruct原工厂](../reference/catalyst-expressions.md#name-placeholders)被真实名称规则/native struct绑定消费 ；[UpCast永久目标/path/身份](../reference/catalyst-expressions.md#up-cast)已被原规则消费 ；[Rand/Randn种子描述](../reference/catalyst-expressions.md#rand-native-prerequisite)已被分析/归一消费 ；[DateAdd/Sub永久节点与原算术分派](../reference/catalyst-rules.md#resolve-binary-arithmetic)已被规则/native compiler实际消费；[浮点透明标记](../reference/catalyst-expressions.md#floating-point-normalization)已被真实native compiler消费，单次求值/错误透传经专属测试；完整归一仍缺| 全部身份/相关子查询/非确定性组合及当前制品证据待核实；不是要求搬齐所有函数 | [表达式 owner](../reference/catalyst-expressions.md)；具体类型/函数分支在其原待办 ；[日期/interval与Divide剩余边界](../reference/catalyst-rules.md#resolve-binary-arithmetic)| `catalyst_expressions`, `catalyst_literal`；表达式/字面量合同，不证明生产完整 LP。 | 2026-11-23 | LP-E：ExprId/名称与属性身份、结构/语义比较、引用与子查询作用域已有消费者；必要节点组合待核实。 |
| query-plan：QueryPlan、输出映射/子查询/NormalizePlan | 移植中（闭合待核实） | 表达式/子查询遍历、输出身份改写、sameResult/复制的必要组合与消费者验证齐全 | LogicalPlan/SparkPlan 派生消费；Hybrid 已消费 NormalizePlan 的当前节点域 ；[KeepAnalyzedQuery归一后刷新](../reference/catalyst-rules.md#handle-special-command)已由真实NormalizePlan消费 ；[原CommonExpressionId/随机seed归一三分支](../reference/catalyst-query-plan.md#normalize-plan)已由真实比较消费者接入 | 完整组合/历史制品配对待核实；CommonExpressionId复杂With组合与完整Hybrid输入域仍留 owner 核实 | [QueryPlan owner](../reference/catalyst-query-plan.md)；诊断辅助不阻塞主干，归一分支影响需核清 | `catalyst_query_plan`, `catalyst_normalize_plan`；QueryPlan/归一合同，不证明生产双路分析闭合。 | 2026-11-23 | LP-Q：输出映射/规范化/子查询改写已实现并有内部消费者；全节点组合待核实。 |
| rules：Rule/RuleExecutor/Batch/Strategy/执行指标与校验 | 移植中（闭合待核实） | 迭代/收敛、Once、校验、失败及指标合同与必要组合全部有证据 | Analyzer/Optimizer 基类实际内部使用 RuleExecutor；不是空执行器 ；ANSI独立Combined原身份已由真实固定点/同计划普通与ANSI遍历夹具消费，不伪造未登记子规则ID；[核心错误与失败顺序](../reference/catalyst-rules.md#rule-executor-core-contracts)已补结构化Once/RuleId错误，并消费实际QueryExecution LP回调；[typed配置族/工厂与懒读](../reference/catalyst-rules.md#rule-executor-sql-conf)已有真实执行器scope夹具；[metering原getter/行资格](../reference/catalyst-rules.md#query-execution-metering-contracts)已补；Rule/Analyzer/Optimizer共享SQLConfHelper访问与迭代getter已接真实scope夹具；动态fixedPoint已从当前conf读取，旧迭代副本退出；Optimizer动态排除配置亦已由当前conf驱动真实批次| 正式SQLConf/settings供给与完整公开接口/组合仍待里程碑核证；默认Analyzer/Optimizer内容及会话安装分别归下方模块，不以本批升级闭合  限定read已有实际SQLConf/Session供给与真实PG消费者；此处未齐指完整节点域/SessionState/目录及其它必要域。 | [规则 owner](../reference/catalyst-rules.md)；展示/语言诊断可暂缓 | `catalyst_rules`, `catalyst_query_execution_metering`；原执行器/配置合同，不证明默认会话或生产链。 | 2026-11-23 | 依赖/接缝，不计核心完成量；所阻塞核心合同见本行闭合条件及下一步。 |
| logical-nodes：LogicalPlan/AnalysisHelper/关系与子查询节点 | 移植中 | 全量非 streaming LP 字段/角色/复制及辅助合同逐项 1:1；缺 PP 在规划交接前拒绝，真实规则/入口组合另按 owner 验收 | 永久 LP、分析/统计/约束组成已有；受限 ingress 构造原节点，限定read已由显式生产PG入口消费；[AnalysisOnlyCommand/KeepAnalyzedQuery](../reference/catalyst-rules.md#handle-special-command)已被真实分析规则消费 ；[水印两节点及原生interval元数据](../reference/catalyst-logical-plan.md#event-time-watermark)已被原Analyzer批次消费 ；[IF EXISTS四类永久描述](../reference/catalyst-logical-plan.md#commands-if-exists)已接原规则/校验 ；[原参数包装/监督命令角色](../reference/catalyst-logical-plan.md#parameterized-query)已被绑定/下移规则消费 | [全量具名清单](../reference/catalyst-logical-plan.md#全量-lp-翻译范围与逐项清单)已建立；定义存在不等于契约核验，完整入口组合仍未接 | [LP owner](../reference/catalyst-logical-plan.md)；节点/辅助合同与准入逐项记账 | `catalyst_logical_plan`, `catalyst_query_ingress`；节点和元数据适配，不证明流式执行、PG 或目录副作用。 | 2026-12-01 | LP-L：永久关系树/分析标记/输出身份已有消费者；全量非 streaming 节点/辅助合同与统计/约束组合待补及核实，生产adapter仍缺必要lowering机制/能力及接线。 |
| expressions-semantics：源表达式合同 → DuckDB 类型/函数/转换 | 移植中（覆盖待核实） | 已声明批处理域的绑定、NULL/错误/稳定性、附件/恢复绑定和配置组合闭合 | 独立 native binder/compiler 被永久表达式及规则真实消费，计算仍由 DuckDB ；[固定core builtin SDK出口](../reference/catalyst-expressions.md#least-native-prerequisite)由真实native表达式测试消费；Least原绑定/重绑与独立引擎表达式恢复已有；[空聚合结果API](../reference/catalyst-rules.md#eliminate-aggregate-filter)已被FALSE聚合过滤Rule实际消费 ；[排名native定义/规格编译](../reference/catalyst-expressions.md#ranking-window-functions)已接真正DuckDB LogicalWindow夹具；[NthValue绑定/跨实例恢复与First内建身份](../reference/catalyst-expressions.md#nth-value)已有真实native窗口消费者 ；[Apply原角色与零/多参定义](../reference/catalyst-expressions.md#apply-function-expression)接真实函数解析builder/native编译；[DateAdd/Sub永久节点与原算术分派](../reference/catalyst-rules.md#resolve-binary-arithmetic)已被规则/native compiler实际消费；[普通/ANSI DateTimeOperations原helper与Combined交接](../reference/catalyst-rules.md#datetime-operations-coercion)已由真实类型规则/native Cast消费；[ImplicitTypeCasts原分派/native类型服务](../reference/catalyst-rules.md#implicit-type-coercion)接真实函数解析、参数Cast及既有算术/比较binder；[CaseWhen/If原类型分派与literal-aware native CASE](../reference/catalyst-rules.md#conditional-type-coercion)已由真实规则/原生表达式消费；[InConversion两分支及native公共类型](../reference/catalyst-rules.md#in-type-coercion)接真实IN执行/子查询准备与半连接改写；[WindowFrameCoercion原单键RANGE规则](../reference/catalyst-rules.md#window-frame-type-coercion)接native边界Cast及frame/order/算术准备；[FunctionArgumentConversion五类原分支](../reference/catalyst-rules.md#function-argument-type-coercion)接native集合/Coalesce/INTEGER Least及显式数组Concat重绑；[ConcatCoercion原分支/native字符串资格](../reference/catalyst-rules.md#concat-type-coercion)接真实Concat重绑/执行；[StackCoercion原NULL字面量/懒绑定](../reference/catalyst-rules.md#stack-type-coercion)接native控制事实及真实ResolveGenerate schema交接；[IntegralDivision精确整数提升/永久DivModLike节点](../reference/catalyst-rules.md#integral-division-type-coercion)接native整除compiler及现有完整Task投影；[Division非双Decimal原分析类型/左右不对称转换](../reference/catalyst-rules.md#division-type-coercion)接真实Implicit后继及native Task投影；[普通PromoteStrings原次序/资格与native比较目标](../reference/catalyst-rules.md#string-promotion-type-coercion)接真实算术/比较与Task投影；[ANSI独立字符串提升/原生参数签名](../reference/catalyst-rules.md#ansi-string-promotion-type-coercion)接当前unary/日期节点及native Task ；[普通StringLiteralCoercion](../reference/catalyst-rules.md#string-literal-type-coercion)已接分析期native Cast求值→INTEGER Literal及真实日期规则/Task投影，NULL结果资格仍明确拒绝 [Like/四Multi原节点前置](../reference/catalyst-expressions.md#like-family)规划合同已有四项集中证据；plain/ASCII原生Task接缝已接，未绑定/不合格域仍拒绝。 [Like/MultiLike限定native接缝](../reference/catalyst-expressions.md#like-family)已由完整原生Task消费；非生产Session接入。；[FLOAT/DOUBLE normalizer](../reference/catalyst-expressions.md#floating-point-normalization)由native compiler/限定Task消费，IEEE位/单次求值/错误及恢复已分项验证，完整浮点规则仍缺；[TransformValues/native词法投影](../reference/catalyst-expressions.md#transform-values-native)由真实resolver/Project Task/serde消费，Array旧路径回归保持| 支持声明与组合证据待核实；最终完整 Task/PG 交接未全闭合，不把所有类型差异当当批主干 ；Least永久n-ary/native INTEGER及EliminateLimits已迁；其他类型/生产解析与Task仍待补；[Rand seed/partition/重执行接缝](../reference/catalyst-expressions.md#rand-native-prerequisite)已核源，尚未移植；Division非双Decimal分析前置/原规则及限定native交接已有，双Decimal分析结果/native事实与完整父准备仍缺 | [表达式 owner](../reference/catalyst-expressions.md)、[差异 owner](../reference/type-semantics-differences.md) ；[NthValue offset/帧/类型待办](../reference/catalyst-expressions.md#nth-value) ；[日期/interval与Divide剩余边界](../reference/catalyst-rules.md#resolve-binary-arithmetic)；[日期coercion剩余域](../reference/catalyst-rules.md#datetime-operations-coercion)；[完整类型序列/抽象族及父绑定接线](../reference/catalyst-rules.md#implicit-type-coercion)；[条件类型未核探针/复杂域](../reference/catalyst-rules.md#conditional-type-coercion)；[Stack非法行数诊断/完整行生成及默认序列](../reference/catalyst-rules.md#stack-type-coercion)；[整除Decimal/interval/模式/异常交接与Division前置](../reference/catalyst-rules.md#integral-division-type-coercion)；[Division双Decimal/native事实/模式/完整分析组合](../reference/catalyst-rules.md#division-type-coercion)；[ANSI字符串提升/旧日期政策/非literal NULL及更多类型资格](../reference/catalyst-rules.md#string-promotion-type-coercion)；[ANSI专用日期节点/外部wider及未知context资格](../reference/catalyst-rules.md#ansi-string-promotion-type-coercion) | `catalyst_duckdb`, `catalyst_native_aggregate`；按类型和表达式资格选择；不表示全类型/函数或全部 SQL 通过。 | 2026-11-23 | LP-N：DuckDB绑定/函数身份/NULL与错误合同已有局部实证；完整Task交接缺接线，未资格类型拒绝并留owner。 |
| analysis：Analyzer/Hybrid/Resolver/CheckAnalysis | 移植中 | 固定默认批次及必要规则/检查组合可运行；唯一分析状态、作用域/关系/语义配置交接通过 | Context/Hybrid、Resolver/Guard、检查生命周期及多组独立规则已接；QueryExecution 有内部调用；[HandleSpecialCommand原Once及同owner校验/context](../reference/catalyst-rules.md#handle-special-command)已由真实Analyzer夹具消费 ；[水印原末批](../reference/catalyst-rules.md#eliminate-event-time-watermark)已有真实Analyzer消费者 ；[ResolveUpdate水印延迟/错误](../reference/catalyst-rules.md#resolve-update-event-time-watermark-column)已有真实规则/节点消费者 ；[Post-Hoc原两分支/扩展组与目录诊断](../reference/catalyst-rules.md#resolve-commands-with-if-exists)已由真实Analyzer/节点消费 ；[原结构字段名规则](../reference/catalyst-rules.md#resolve-expressions-with-name-placeholders)已有alias/native表达式交接 ；[ResolveUpCast原遍历/helper/native资格](../reference/catalyst-rules.md#resolve-up-cast)已有真实规则及原生消费者 ；[Analyzer所持ResolveRandomSeed](../reference/catalyst-rules.md#resolve-random-seed)已有真实规划/seed折叠性校验消费者 ；[原参数绑定/停止作用域与未绑定校验](../reference/catalyst-rules.md#query-parameters)已有真实规则消费者 ；[DateAdd/Sub永久节点与原算术分派](../reference/catalyst-rules.md#resolve-binary-arithmetic)已被规则/native compiler实际消费；[普通/ANSI DateTimeOperations原helper与Combined交接](../reference/catalyst-rules.md#datetime-operations-coercion)已由真实类型规则/native Cast消费；[ImplicitTypeCasts原分派/native类型服务](../reference/catalyst-rules.md#implicit-type-coercion)接真实函数解析、参数Cast及既有算术/比较binder；[CaseWhen/If原类型分派与literal-aware native CASE](../reference/catalyst-rules.md#conditional-type-coercion)已由真实规则/原生表达式消费；[InConversion两分支及native公共类型](../reference/catalyst-rules.md#in-type-coercion)接真实IN执行/子查询准备与半连接改写；[WindowFrameCoercion原单键RANGE规则](../reference/catalyst-rules.md#window-frame-type-coercion)接native边界Cast及frame/order/算术准备；[FunctionArgumentConversion五类原分支](../reference/catalyst-rules.md#function-argument-type-coercion)接native集合/Coalesce/INTEGER Least及显式数组Concat重绑；[ConcatCoercion原分支/native字符串资格](../reference/catalyst-rules.md#concat-type-coercion)接真实Concat重绑/执行；[StackCoercion原NULL字面量/懒绑定](../reference/catalyst-rules.md#stack-type-coercion)接native控制事实及真实ResolveGenerate schema交接；[IntegralDivision精确整数提升/永久DivModLike节点](../reference/catalyst-rules.md#integral-division-type-coercion)接native整除compiler及现有完整Task投影；[Division非双Decimal原分析类型/左右不对称转换](../reference/catalyst-rules.md#division-type-coercion)接真实Implicit后继及native Task投影；[普通PromoteStrings原次序/资格与native比较目标](../reference/catalyst-rules.md#string-promotion-type-coercion)接真实算术/比较与Task投影；[ANSI独立字符串提升/原生参数签名](../reference/catalyst-rules.md#ansi-string-promotion-type-coercion)接当前unary/日期节点及native Task ；[普通StringLiteralCoercion](../reference/catalyst-rules.md#string-literal-type-coercion)已接分析期native Cast求值→INTEGER Literal及真实日期规则/Task投影，NULL结果资格仍明确拒绝；Rule/Analyzer/Optimizer共享SQLConfHelper访问与迭代getter已接真实scope夹具；动态fixedPoint已从当前conf读取，旧迭代副本退出；Optimizer动态排除配置亦已由当前conf驱动真实批次 native read已组装真实默认规则及强制native绑定证明，真实settings工厂及范围匹配测试已过，Hybrid旁路修订已独立复审； global排名Window根及typed上方P/F、完整Hash tuple排名Window及其上方确定性P/F已有默认Session→真实RDD/EP/双Worker限定消费者，见[global/upper](../reference/rdd-core.md#native-window-consumers)/[Hash合同](../reference/rdd-core.md#native-hash-window-rdd)；PG global入口另见本表PG行，完整函数/未解析upper仍未纳入，PG global/direct PARTITION BY按本表入口行的独立实证界定； | 完整节点域/生产Session/is_view及配置host组合仍待接；不能用analyzed或resolved绕过真实绑定  限定read已有实际SQLConf/Session供给与真实PG消费者；此处未齐指完整节点域/SessionState/目录及其它必要域。 | [分析 owner](../reference/catalyst-rules.md#analyzer-default-batches)；非阻塞函数/类型分支留原 owner ；[日期/interval与Divide剩余边界](../reference/catalyst-rules.md#resolve-binary-arithmetic)；[日期coercion剩余域](../reference/catalyst-rules.md#datetime-operations-coercion)；[完整类型序列/抽象族及父绑定接线](../reference/catalyst-rules.md#implicit-type-coercion)；[条件类型未核探针/复杂域](../reference/catalyst-rules.md#conditional-type-coercion)；[Stack非法行数诊断/完整行生成及默认序列](../reference/catalyst-rules.md#stack-type-coercion)；[整除Decimal/interval/模式/异常交接与Division前置](../reference/catalyst-rules.md#integral-division-type-coercion)；[Division双Decimal/native事实/模式/完整分析组合](../reference/catalyst-rules.md#division-type-coercion)；[ANSI字符串提升/旧日期政策/非literal NULL及更多类型资格](../reference/catalyst-rules.md#string-promotion-type-coercion)；[ANSI专用日期节点/外部wider及未知context资格](../reference/catalyst-rules.md#ansi-string-promotion-type-coercion) | `catalyst_analyzer_batches`, `catalyst_analyzer_lifecycle`, `catalyst_check_analysis_body`；各规则/生命周期及限定 native 分析；完整类型、目录和生产组合仍待核。 | 2026-11-24 | AN1上下文/Hybrid/检查生命周期已有实证；AN2完整Resolution、UDF及DML默认组缺机制；AN3 CheckAnalysis具体检查已有、必要native服务组合待核；AN4真实会话容器、服务供给及接线未齐。 |
| logical-optimizer：Optimizer 原默认批次/排除与保护 | 移植中 | 固定批次顺序、必要降低、可选规则/关闭优化的合法路径及验证钩子组合闭合 | [Window Limit原两分支/六规则与native组合](../reference/catalyst-rules.md#limit-push-down-through-window)已消费真实排名描述；原PushExtra等前批合同归各owner；已装配原批次及缺口见原owner；[原单行组四分支](../reference/catalyst-rules.md#optimize-one-row-plan)有真实batch/原生Project消费者及限定证据；[SparkOptimizer执行层/ExperimentalMethods](../reference/catalyst-rules.md#spark-optimizer)原结构与原两个批次由真实规则夹具消费；[InferWindowGroupLimit源资格/原五规则Once组](../reference/catalyst-rules.md#infer-window-group-limit)及SizeBased分类已接，native BIGINT限界推导仍留原owner；[CTE原最后Once降低/身份/物理复用计划](../reference/catalyst-rules.md#replace-cte-ref-with-repartition)已有真实内部消费者；[OptimizeWindowFunctions/NthValue](../reference/catalyst-rules.md#optimize-window-functions)已接限定native窗口计划；[PushFoldableIntoBranches六分支候选](../reference/catalyst-rules.md#push-foldable-into-branches)已有局部消费者，但右侧CASE求值次序资格未闭合  [Like原五分支/四Multi与获批资格](../reference/catalyst-rules.md#like-simplification-qualification)已由Source Once/真实Optimizer及native Task消费。；[本批原浮点Once/标量规则](../reference/catalyst-rules.md#normalize-floating-numbers)已由Services/真实Join Task消费，Window仅native fixture；[构造器/条件递归限定域](../reference/catalyst-rules.md#normalize-floating-numbers)由真实Join/Window逻辑与Project Task消费，generic分解/非空field metadata仍拒绝 首native read profile真实原32非空默认组及前后proof已接，显式关闭folding保守链已验； global排名Window根及typed上方P/F、完整Hash tuple排名Window及其上方确定性P/F已有默认Session→真实RDD/EP/双Worker限定消费者，见[global/upper](../reference/rdd-core.md#native-window-consumers)/[Hash合同](../reference/rdd-core.md#native-hash-window-rdd)；PG global入口另见本表PG行，完整函数/未解析upper仍未纳入，PG global/direct PARTITION BY按本表入口行的独立实证界定； | 首read仍显式排除七项；完整节点域/规则资格与生产Session未齐；不能将无producer过滤扩大到其它域  限定read已有实际SQLConf/Session供给与真实PG消费者；此处未齐指完整节点域/SessionState/目录及其它必要域。 | [Join规则剩余组合/错误域](../reference/catalyst-rules.md#push-extra-predicate-through-join)、[原子查询待办](../reference/catalyst-rules.md#subquery-preparation)、[完整批次缺口](../reference/catalyst-rules.md#optimizer-framework)；额外类型/函数留各owner | `spark_optimizer`, `catalyst_optimizer_framework`, `catalyst_push_foldable_into_branches`；保留右侧条件错误反例和可选优化关闭；NULL-probe 局部资格已适配，默认接纳仍待完成，不以局部规则通过证明完整默认链。 | 2026-11-24 | OP1原批次/排除/校验控制已有实证；OP2完整Operator组尚缺5规则及必要资格；OP3单行与限定浮点Once已接，复杂归一递归待补，其它3组仍拒绝；OP4完整默认组合/服务供给与SparkOptimizer尚缺；额外重载可缓。 |
| statistics-cbo：Statistics/ColumnStat/估算/StarSchema/JoinReorderDP | 移植中 | 核对统计来源、缓存失效、默认规则消费及未知回退 | [固定扫描](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)可报告行数及可用列统计。LogicalPlanStats 与估算器消费这些统计，CostBasedJoinReorder 按条件搜索 | 继续核对缺失字段、缓存失效与默认物理选型的组合。运行时裁剪改变文件集合后不沿用整表统计 | [统计来源](../reference/optimizer-statistics.md#catalyst-v2-source-statistics)、[估算器](../reference/catalyst-logical-plan.md)、[CBO 对应](../reference/spark-porting.md#statistics-cbo)。额外类型和估算分支暂缓 | `catalyst_statistics`、`catalyst_cost_based_join_reorder` 覆盖估算和 DP 合同。[配置与验证范围](../reference/query-parameters.md#optimizer-controls)区分 Master 和独立会话，完整 CBO 尚未验收 | 2026-12-26（`8ebf47dff` 静态核对） | ST1 统计与缓存、ST2 估算与选择率、ST3 星型与 DP 仍需按真实来源和消费者组合验收。 |
| physical-core：SparkPlan/子查询/逻辑链接/执行缓存 | 移植中 | 物理树 prepare/execute 缓存、子查询和逻辑链接的必要组合及完整 Task 消费闭合 | 永久 PP/QueryStage 家族及 QueryExecution 内部消费，独立 prepare/cache 合同已有  Scan/Filter/Project真实backend与Source/Narrow RDD由原QueryExecution及NativeReadSession消费； 普通Partial→Hash/Gather→Final已由真实AggregateRDD/EP/Worker消费；BaseLimit与CollectLimit实际Candidate/Final/Single Shuffle已有首域执行及独立审查，见[Collect owner](../reference/rdd-core.md#native-collect-limit-rdd)；Project(empty)私有行域保基数，见[RDD owner](../reference/rdd-core.md#native-zero-column-row-domain)； TopK实际Candidate完整输出/原Gather/Final后投影已有限定执行及独立审查，见[原owner](../reference/rdd-core.md#native-take-ordered-rdd)；TopK Final上方限定P/F、ordinary Union根/上方确定性P/F及Coalesce根/上方确定性P/F已有真实RDD→EP→Worker限定验证，见[TopK消费者](../reference/rdd-core.md#native-topk-final-consumers)/[Union](../reference/rdd-core.md#native-union-consumers)/[Coalesce](../reference/rdd-core.md#native-coalesced-consumers)；| 限定read已接真实PG/Stage/Worker；Source/Narrow、Single/Gather/限定Hash、Inner SHJ与Sort已有真实RDD/EP/Worker交接；完整回链生命周期、其它必要RDD/families与取消恢复仍缺 | [SparkPlan owner](../reference/spark-plan.md)、[回链 owner](../reference/spark-aqe.md#planning-graph-lifetime)；诊断分支暂缓 | `spark_plan`, `spark_query_stage`；计划/Stage 合同，不证明完整生产执行与图寿命。 | 2026-11-24 | PP1/限定read生命周期已有真实消费者；PP2完整必要组合待核；PP3其它生产backend仍缺。 |
| planner：QueryPlanner/SparkPlanner/SparkStrategies/PlanLater | 移植中 | 默认策略/配置与候选、占位替换、裁剪及 LP→准备 PP 组合闭合 | GenericStrategy/PlanLater、部分 Basic/Aggregation/Join 等已有；QueryExecution 调 planner  本批SparkPlanner已可具体装配七个已迁策略及原扩展优先级/pruneFilterProject，已通过本批装配及相邻合同检查； Aggregation/Join按实际匹配读取能力，限定NativeReadSession真实消费；| 生产Session配置及AQE/其它来源策略仍缺，V2普通batch在内七项已迁策略已具体装配；按依赖补必要策略而非用小planner替代  限定read已有实际SQLConf/Session供给与真实PG消费者；此处未齐指完整节点域/SessionState/目录及其它必要域。 | [Planner owner](../reference/catalyst-query-planner.md)、[策略 owner](../reference/spark-plan.md)；未支持算子族明确拒绝 | `spark_planner`, `spark_range_planning`；默认策略与限定读入口分开；PG 消费者范围见集成行。 | 2026-11-23 | PL1候选/PlanLater已有实证；PL2七策略与限定read能力装配已接；PL3生产及其它必要域默认组合仍缺。 |
| physical-operators：基本/Join/Aggregate/Window/Sort/Limit 等 PP | 移植中 | 必要 PP 的属性/策略、完整 Task lowering 与实际 Stage 输入输出交接闭合 | 永久算子描述/属性及部分完整 native region 编译；消费者主要为策略和显式边界夹具  Scan/Filter/Project原do_execute已产生真实Source/Narrow RDD；显式生产read入口到原Worker已验；普通Inner SHJ与局部/Single全局Sort已由真实RDD→EP→双Worker聚焦验证，详见[SparkPlan owner](../reference/spark-plan.md#真实-sort-窄依赖与已选-orderspec)； 普通Partial→Hash/Gather→Final已由真实AggregateRDD/EP/Worker消费；Project(empty)私有行域保基数，见[RDD owner](../reference/rdd-core.md#native-zero-column-row-domain)； CollectLimit/TopK实际内部RDD首域已验证，见[Collect](../reference/rdd-core.md#native-collect-limit-rdd)/[TopK](../reference/rdd-core.md#native-take-ordered-rdd)；ordinary Union根/上方确定性P/F、Coalesce根/上方确定性P/F已通过真实默认Session→RDD/EP/双Worker及独立审查，见[Union](../reference/rdd-core.md#native-union-consumers)/[Coalesce](../reference/rdd-core.md#native-coalesced-consumers)； global排名Window根及typed上方P/F、完整Hash tuple排名Window及其上方确定性P/F已有默认Session→真实RDD/EP/双Worker限定消费者，见[global/upper](../reference/rdd-core.md#native-window-consumers)/[Hash合同](../reference/rdd-core.md#native-hash-window-rdd)；PG global入口另见本表PG行，完整函数/未解析upper仍未纳入，PG global/direct PARTITION BY按本表入口行的独立实证界定； | 其它doExecute/backend、Union其它父域/非P/F上方组合、Coalesce其它父域/非P/F消费者/locality、Tail/driver executeCollect、零域及Union/Coalesce direct compute/columnar仍缺；按源节点与整Task组合推进 | [算子 owner](../reference/spark-plan.md)；非阻塞算子/类型分支留各节，不在总表枚举 | `spark_native_range`, `spark_native_aggregate`, `native_window_rdd_execution`；按算子及父域选择；不表示全部 PP 可执行或完整窗口函数域通过。 | 2026-11-24 | PP4必要关系/Join/聚合/窗口/排序/Limit描述和分布要求已有局部消费者；完整必要域组合与native lowering待核；普通算子不物化，额外类型明确拒绝。 |
| distribution：Distribution/Partitioning/SortOrder/ShuffleSpec | 移植中 | 属性满足/多侧兼容与实际 native hash/路由/layout 证明及反例闭合 | 永久模型已由 repartition、EnsureRequirements、ValidateRequirements 实际消费 | 限定native Hash family/封存键与真实Worker路由已接；Broadcast、KeyGrouped/V2、其它键/布局与跨family/reuse兼容证明仍缺 | [属性 owner](../reference/catalyst-physical-properties.md)；KeyGrouped/V2 与额外 key 域留原待办 | `catalyst_partitioning`；属性满足与兼容合同，不是跨进程路由验收。 | 2026-11-23 | DS1分布/排序满足、DS2多子节点兼容与ShuffleSpec已有内部实证；全必要算子交接待核，非必要SinglePartition禁止。 |
| exchange：EnsureRequirements/Shuffle/Broadcast/ReuseExchange | 移植中 | 必要分布/排序准备、Exchange runtime/统计/失败/取消与唯一输出事实交接闭合 | 普通 EnsureRequirements 已消费属性模型，复用有真实 canonical 表/包装  限定QueryExecution真实调用安全六规则；首受限[AQE read-policy](../reference/spark-aqe.md#native-rdd-read-coalesce)已有真实连续coalesce；不代表Shuffle QueryStage/future/MapStatus完整生产适配；| Single/Gather及限定Hash Exchange已有真实RDD→EP→Worker执行；受限Shuffle QueryStage/typed完成observer已接入且限定验证通过，见[AQE owner](../reference/spark-aqe.md#native-shuffle-query-stage-observer)；Broadcast、独立map-stage取消、reuse执行与宽域取消恢复仍缺；普通Broadcast RDD按源拒绝。 | [准备/Exchange owner](../reference/spark-plan.md#ensure-requirements)；V2/特殊 key 等非阻塞分支按原 owner | `spark_ensure_requirements`, `spark_exchange`；准备与属性合同，真实物化/故障恢复须另验。 | 2026-11-24 | DS3 EnsureRequirements/Exchange复用已有内部实证；DS4限定静态Shuffle已接；Broadcast/AQE物化接口及失败释放组合仍缺；源普通Broadcast执行拒绝不是缺陷。 |
| 执行准备（exchange/physical-core）：QueryExecution.preparations 原链 | 移植中 | 固定必要准备规则链真实默认装配，复用等优化关闭仍合法，ready/RDD 边界验证齐全 | 原QueryExecution限定native profile直接调用不可替换安全六规则，保留clone/tracker/ready；通用prepare_for_execution仍保留  普通Partial→Hash/Gather→Final已由真实AggregateRDD/EP/Worker消费；Project(empty)私有行域保基数，见[RDD owner](../reference/rdd-core.md#native-zero-column-row-domain)；| native pre/post proof与限定read生产消费者已接；通用默认preparations仍拒绝；已支持Single/限定Hash、Inner SHJ与局部/Single全局Sort，其它必要域/宽依赖/AQE准备未闭合 | [QueryExecution owner](../reference/spark-plan.md#query-execution) | `spark_physical_preparation_rules`, `spark_query_execution`；原准备顺序/能力检查；Session override 与默认生产链分开。 | 2026-11-23 | PR1限定read六规则真实PG消费；PR2其它规则组合待核；PR3其它Task边界与AQE准备未贯通。 |
| QueryExecution（physical-core/query-context）：阶段权威与 SQLExecutionRDD | 移植中 | 分析→优化→候选→准备→RDD/EP 的真实默认组合，错误缓存/取消/释放及身份完整 | 原Analyzer→SparkOptimizer→七策略Planner→安全准备→SQLExecutionRDD/Narrow/Source三分片真实计算，无阶段覆盖；限定NativeReadSession已接  显式read模式已接真实PG→网络Stage/Worker→PG结果； 普通Partial→Hash/Gather→Final已由真实AggregateRDD/EP/Worker消费；Project(empty)私有行域保基数，见[RDD owner](../reference/rdd-core.md#native-zero-column-row-domain)；限定默认Session的Union、Coalesce及TopK Final P/F组合已真实消费，见[RDD owner](../reference/rdd-core.md#native-coalesced-consumers)； global排名Window根及typed上方P/F、完整Hash tuple排名Window及其上方确定性P/F已有默认Session→真实RDD/EP/双Worker限定消费者，见[global/upper](../reference/rdd-core.md#native-window-consumers)/[Hash合同](../reference/rdd-core.md#native-hash-window-rdd)；PG global入口另见本表PG行，完整函数/未解析upper仍未纳入，PG global/direct PARTITION BY按本表入口行的独立实证界定； | Source/Narrow、Single/Gather/限定Hash、Inner SHJ与Sort已有真实交接；完整目录/SessionState、其它算子/families/命令、取消恢复及AQE未齐 | [QueryExecution owner](../reference/spark-plan.md#query-execution)；本批通用 Command/SQLExecution 源码已落但未编译验收；具体命令/provider 与真实收集缺口见该 owner | `sql_execution_rdd`, `spark_query_execution_native`；限定执行时序与真实消费者；完整 Session 和应用生命周期未闭合。 | 2026-11-24 | QE1原阶段缓存/clone/tracker已有实证；QE2限定read真实默认组合已接；QE3生产Session/命令/结果生命周期未闭合。 |
| adaptive：AQE/QueryStage/LogicalQueryStage/重规划规则 | 移植中 | Exchange 物化事件→真实统计→重优化→计划安装与失败/取消/生命周期闭合 | QueryStage抽象、materialize future/统计桥与清理委托已有内部实证；首actual Origin/捕获SQLConf/完整read-domain→原Coordinator连续coalesce资格及安装已有限定运行，见[AQE owner](../reference/spark-aqe.md#native-rdd-read-coalesce)  actual ShuffleQueryStage observer首host及file-backed单块丢失generation恢复已有限定实证，唯一OutputTracker/Attempt权威保持，非完整AQE/第二次coalesce，见[原owner](../reference/spark-aqe.md#native-shuffle-query-stage-observer)；  原 ASPE Stage/Result 控制主体及 native 普通 Hash DAG 准入/恢复、显式通用根结果入口源码已接，见[后继包](../reference/spark-aqe.md#native-hash-dag-stage-handoff)；零 map Hash 的已完成/无 MapStats 交接源码亦已补，见[原 owner](../reference/spark-aqe.md#native-zero-map-shuffle)；该接线尚无编译、运行或独立审查证据。 | 完整 AQE 新链运行验收仍未闭合；Hash DAG/直接 Join 根的准入、Result 前后恢复及图寿命待集中验证，非 Hash runtime、联合多读优化及默认广域接线仍有限制；不能将已有局部报告外推。 | [AQE owner](../reference/spark-aqe.md)；具体自适应类型/规则分支可后补，核心生命周期不能暂缓 | `spark_query_stage`, `native_aqe_rdd_execution`；限定 QueryStage/策略及 native 网络恢复；无完整 AQE 新链验收。 | 2026-11-26 | AQ1 QueryStage/LogicalQueryStage有内部实证；AQ2完整AdaptiveSparkPlan控制/阶段物化/重优化/终态、AQ3实时统计/分区与Join调整、AQ4取消失败及backend交接未闭合，必要组合待核。 |
| scan-write-adapters：DataSourceV2/Scan/FilePartition/TableOutput 等框架接缝 | 移植中（必要范围待核实） | 选定来源/分片/固定身份→native Task 输入，写出→现有事务提交及失败/取消/清理闭合 | Table/Column/DataSourceV2Relation 及入口 schema 元数据已有；旧固定来源/写入能力存在  V2读角色/ScanRelation/BatchScan/策略与ingress provider合同已接；同Binder proxy→原Task信封/跨连接实际Parquet读取已有本批证据； 固定builder/InputPartition与原分片/PlanInput/实际Task交接已有本批证据； fixed Scan/InputPartition已由真实Source RDD消费，backend在Batch前核实际固定Scan/Table身份；| 限定read及Single/Gather/限定Hash、Inner SHJ与Sort已有RDD→EP→Stage/Worker交接；PG已证窄读及global/单group COUNT（含pure global COUNTSTAR）及单源直接输出排序/正LIMIT-OFFSET，其它布局/families与写出消费者未齐 | [目录/来源 owner](../reference/catalyst-catalog.md)、[扫描写入对应](../reference/spark-porting.md#scan-write-adapters)；各格式额外能力原处登记 | `spark_data_source_v2_scan`, `spark_native_scan`；限定扫描/来源交接；不证明全部源范围、写表或完整目录副作用。 | 2026-11-24 | 依赖/接缝，不计核心完成量；所阻塞核心合同见本行闭合条件及下一步。 |
| query-context：SessionState/SQLConf/目录/分析上下文接缝 | 移植中（装配待核实） | 真实 PG/会话配置→Analyzer/Optimizer/Planner/准备与 SQLExecutionRDD，跨查询隔离/取消释放验证齐全 | AnalysisContext/typed QueryExecutionSession、目录和函数元数据角色已有；[SparkConf/Reader/Entry](../reference/rdd-core.md#config-reader-entry)及[Builder/字节及时间装配](../reference/rdd-core.md#config-builder)有真实组合夹具；[默认资源typed声明/工厂](../reference/rdd-core.md#default-resource-profile)已内部消费 ；[SQLConf注册/实例与Task只读/get/scope/helper](../reference/catalyst-catalog.md#sqlconf-core-port-map)由真实配置/TaskContext框架夹具消费 ；[typed配置族/工厂与懒读](../reference/catalyst-rules.md#rule-executor-sql-conf)已有真实执行器scope夹具；[metering原getter/行资格](../reference/catalyst-rules.md#query-execution-metering-contracts)已补；Rule/Analyzer/Optimizer共享SQLConfHelper访问与迭代getter已接真实scope夹具；动态fixedPoint已从当前conf读取，旧迭代副本退出；Optimizer动态排除配置亦已由当前conf驱动真实批次 SQLConf真实进程runtime/scheduler观察与ExistingScope已接；限定NativeReadSession强制实际协作者并恢复active scope；NativeReadSession限定Union/Coalesce及SQLExecutionRDD捕获SQLConf的AQE read-policy已真实供给，见[应用owner](../reference/catalyst-catalog.md#native-read-aqe-policy)；| 限定read活动Session/Context与request bootstrap已有真实PG消费者；完整SessionState/Builder/目录配置、时区与其它必要域仍缺 | [Session/目录 owner](../reference/catalyst-catalog.md)、[上下文对应](../reference/spark-porting.md#query-context) | `native_spark_context`, `spark_conf`；限定配置/Context；完整 SessionState、目录、命令和应用恢复未闭合。 | 2026-11-24 | 依赖：配置/目录/函数/会话阻塞AN3/AN4、OP4、PL2与QE2；不计核心完成量。 |
| runtime-rdd：RDD/Dependency/Partition/Context/Checkpoint/metrics | 移植中 | 必要 RDD 控制/lineage/缓存与 native compute、元数据、取消/检查点生命周期的完整组合闭合 | 基类/依赖/迭代控制、真实属性与 RDDInfo、metrics 注册及[ResourceProfile/请求容器/RDD关联](../reference/rdd-core.md#resource-profile)已有；[ResourceUtils配置/需求](../reference/rdd-core.md#resource-configuration)已接真实容器夹具；[默认profile/summary](../reference/rdd-core.md#default-resource-profile)已消费配置；[slots/动态Env](../reference/rdd-core.md#resource-slots)已接getter/校验；[manager](../reference/rdd-core.md#resource-profile-manager)已接真实RDD/事件夹具；永久 PP/Stage/native iterator及关联登记消费 ；[Context异步停止](../reference/spark-scheduler.md#context-stop-thread)已接原对象/daemon/bus内部消费 [NativeSparkContext与typed属性继承](../reference/rdd-core.md#context-properties)已接真实RDD构造；Scan/Narrow compute已接；真实Single/Hash、Inner SHJ与Sort RDD到原Stage/Worker已聚焦验证； 普通Partial→Hash/Gather→Final已由真实AggregateRDD/EP/Worker消费；Project(empty)私有行域保基数，见[RDD owner](../reference/rdd-core.md#native-zero-column-row-domain)； TopK实际Candidate完整输出/原Gather/Final后投影已有限定执行及独立审查，见[原owner](../reference/rdd-core.md#native-take-ordered-rdd)；TopK Final上方限定P/F、ordinary Union根/上方确定性P/F及Coalesce根/上方确定性P/F已有真实RDD→EP→Worker限定验证，见[TopK消费者](../reference/rdd-core.md#native-topk-final-consumers)/[Union](../reference/rdd-core.md#native-union-consumers)/[Coalesce](../reference/rdd-core.md#native-coalesced-consumers)； global排名Window根及typed上方P/F、完整Hash tuple排名Window及其上方确定性P/F已有默认Session→真实RDD/EP/双Worker限定消费者，见[global/upper](../reference/rdd-core.md#native-window-consumers)/[Hash合同](../reference/rdd-core.md#native-hash-window-rdd)；PG global入口另见本表PG行，完整函数/未解析upper仍未纳入，PG global/direct PARTITION BY按本表入口行的独立实证界定； | 限定read实际Context/request TLS与Source/Narrow已接；carrier/窄注册及声明host已验；Single/Hash宽依赖、Inner SHJ双父及Sort窄依赖已有真实EP/Worker交接，完整ShuffledRowRDD、缓存/Scope JSON/其它RDD与恢复未齐  C++ LocalTableScan非空自然单slice及Range非空显式单slice已由真实RDD/EP/Worker验证，见[Local](../reference/rdd-core.md#native-local-table-rdd)/[Range限定范围](../reference/rdd-core.md#native-range-rdd)，不等于PG source-free接入；多slice Local、EmptyRelation/OneRow及零分区/零map的Shuffle/Stage/结果完成尚未接，见[原owner边界](../reference/spark-plan.md#source-free-zero-partition-boundary)；| [RDD owner](../reference/rdd-core.md)；formatter/额外存储/类型分支可暂缓，真实 provider 不可冒充 | `rdd_core`, `rdd_dependency`, `native_rdd_execution`；RDD 合同与限定 native lineage；不表示所有 action/provider 或应用执行完成。 | 2026-11-24 | 依赖：首read RDD/Context已有生产消费者；其它必要RDD、宽域与恢复阻塞PP2/PP3、DS4、AQ2；不计核心完成量。 |
| runtime-scheduler：Stage/ActiveJob/DAGScheduler/Task 生成与退出 | 移植中 | 原登记、共享Stage正常cleanup、no-kill、真实Task生成/分发及全部异常/终态围栏/清理与宿主交接闭合 | [永久Stage/Job/attempt](../reference/spark-scheduler.md#stage-core)、[事件/Task元数据](../reference/spark-scheduler.md#dag-events)及TaskSet已接；[原Task基类/kill/收集](../reference/spark-scheduler.md#task-core)已接非空TaskSet/事件与真实Context/metrics；EventLoop、ListenerBus/异步队列和指标内部组合已有，真实manager→bus及TaskContext→MetricsSystem为内部消费者；[原指标生命周期](../reference/spark-scheduler.md#metrics-system-lifecycle)已接静态来源/普通类构造及report/stop；生产仍旧scheduler  限定read已安装实际Context/metadataControl，执行沿既有运行时；| 已批准停服围栏后的Stage↔Job终态显式清理，尚未实现；这是接线阻塞，不再等待该方案批准。[Task原异常附属信息适配另待讨论](../reference/spark-scheduler.md#task-error-attachment-adaptation)；原DAG/JobWaiter/真实producer-handler、完整Task.run/指标恢复及其它必要peer、tracker注册/cache事实、默认servlet/native loader与Context/Env生产安装未齐；线程桥未装全部宿主，真实Task/取消/恢复/终态围栏仍阻塞 | [调度/退出owner](../reference/spark-scheduler.md)、[来源/生命周期待办](../reference/spark-scheduler.md#metrics-system-lifecycle)、[TaskSet logId](../reference/spark-scheduler.md#task-set)；额外指标/格式/函数分支按原owner后补，主干身份与退出不可暂缓 | `native_aqe_rdd_execution`；具名 Job/Attempt/恢复场景范围归 owner；不拼成整模块或完整 application/mapJob 通过。 | 2026-11-23 | 依赖：Stage/Job/Task.run登记与终态围栏阻塞PP3、QE3、AQ2/AQ4；不计核心完成量。 |
| runtime-shuffle：ShuffleDependency/Manager/Writer/MapOutputTracker 接缝 | 移植中 | 原注册/IO终态、MapStatus/metrics 与现有唯一 OutputTracker/Shuffle 消费、重算/释放闭合 | 控制注册/读写角色、processor 及原生输出接缝已有；Stage 现有 readonly tracker 角色  native carrier/窄注册与声明host已验；真实Single/Hash RDD经原writer及compact reader进入双Worker（含Inner SHJ），详见[RDD owner](../reference/rdd-core.md#native-single-shuffled-rdd)；不等于完整ShuffledRowRDD/MapStatus生产安装。 首受限[AQE read-policy](../reference/spark-aqe.md#native-rdd-read-coalesce)已有真实连续coalesce；不代表Shuffle QueryStage/future/MapStatus完整生产适配； actual ShuffleQueryStage observer首host及file-backed单块丢失generation恢复已有限定实证，唯一OutputTracker/Attempt权威保持，非完整AQE/第二次coalesce，见[原owner](../reference/spark-aqe.md#native-shuffle-query-stage-observer)； | 源新 RDD 的生产 provider/MapStatus/选中事实适配未全接；既有 materialization 不能直接计为源 runtime 已迁完  C++ LocalTableScan非空自然单slice及Range非空显式单slice已由真实RDD/EP/Worker验证，见[Local](../reference/rdd-core.md#native-local-table-rdd)/[Range限定范围](../reference/rdd-core.md#native-range-rdd)，不等于PG source-free接入；多slice Local、EmptyRelation/OneRow及零分区/零map的Shuffle/Stage/结果完成尚未接，见[原owner边界](../reference/spark-plan.md#source-free-zero-partition-boundary)；| [Shuffle owner](../reference/rdd-core.md#shuffle-dependency-port-map)、[既有数据面](../design/execution/shuffle.md)；可选 push/特殊类型原处拒绝并待办 | `shuffle_dependency`, `native_gather_rdd_execution`, `native_hash_rdd_execution`；声明与实际 IO/恢复各自核验；无完整 Shuffle 家族闭合声明。 | 2026-11-24 | 依赖：唯一Shuffle/MapStatus/OutputTracker生产交接阻塞DS4、AQ2/AQ3；不重写已有数据面，不计核心完成量。 |
| native Task 适配（physical-operators/runtime-rdd）：Task/ResultTask/ShuffleMapTask/RDD.iterator 的 DuckDB region/迭代/输出 | 移植中 | 完整原生 Task 从固定输入到 Shuffle/表/结果输出，跨实例绑定、取消/失败/资源退出交接闭合 | compile_native_task_region、NativeTaskIterator/DataChunk lease、TaskContext 清理已有真实内核夹具  [Like/MultiLike限定native接缝](../reference/catalyst-expressions.md#like-family)已由完整原生Task消费；非生产Session接入。 真实Source/Narrow RDD消费原NativeTaskIterator、独占compile/executor与typed input lease； 普通Partial→Hash/Gather→Final已由真实AggregateRDD/EP/Worker消费；Project(empty)私有行域保基数，见[RDD owner](../reference/rdd-core.md#native-zero-column-row-domain)； TopK实际Candidate完整输出/原Gather/Final后投影已有限定执行及独立审查，见[原owner](../reference/rdd-core.md#native-take-ordered-rdd)；TopK Final上方限定P/F、ordinary Union根/上方确定性P/F及Coalesce根/上方确定性P/F已有真实RDD→EP→Worker限定验证，见[TopK消费者](../reference/rdd-core.md#native-topk-final-consumers)/[Union](../reference/rdd-core.md#native-union-consumers)/[Coalesce](../reference/rdd-core.md#native-coalesced-consumers)； global排名Window根及typed上方P/F、完整Hash tuple排名Window及其上方确定性P/F已有默认Session→真实RDD/EP/双Worker限定消费者，见[global/upper](../reference/rdd-core.md#native-window-consumers)/[Hash合同](../reference/rdd-core.md#native-hash-window-rdd)；PG global入口另见本表PG行，完整函数/未解析upper仍未纳入，PG global/direct PARTITION BY按本表入口行的独立实证界定； | 固定分片→原PlanInput→真实Worker已由显式read PG入口消费；Master SELECT 默认走 Spark，旧链仍可显式选择；真实Single/Hash、普通Inner SHJ、局部/Single全局Sort的限定双Worker执行/重放已验（各批具名报告见本页及SparkPlan owner），其它PP/Shuffle families与取消恢复未证  C++ LocalTableScan非空自然单slice及Range非空显式单slice已由真实RDD/EP/Worker验证，见[Local](../reference/rdd-core.md#native-local-table-rdd)/[Range限定范围](../reference/rdd-core.md#native-range-rdd)，不等于PG source-free接入；多slice Local、EmptyRelation/OneRow及零分区/零map的Shuffle/Stage/结果完成尚未接，见[原owner边界](../reference/spark-plan.md#source-free-zero-partition-boundary)；| [完整 Task owner](../reference/spark-plan.md#native-task-iterator)；额外类型/算子 lowering 留原 owner | `native_task_iterator`；限定 Task/Shuffle 接缝；其余算子、类型和恢复域按 owner 保留。 | 2026-11-24 | 依赖：完整Task原生计划/读写及取消释放阻塞PP3、PR3、QE3、AQ4；不计独立核心完成量。 |
| catalyst-support：必要 SQL API/types、util、目录等支撑裁剪 | 移植中（必要范围待核实） | 必要支撑依赖归属/接口齐全，与 PG/DuckDB 替代边界一致，不复制 JVM 计算/类型内核 | Origin/QueryContext/语义类型和目录元数据已有真实内部消费者；不是仅文件清单 | 尚未完整核实 301/101 源分组中最终必要集合及组合证据 → 沿实际依赖核，不批量导入目录 | [树](../reference/catalyst-trees.md)、[语义](../reference/catalyst-expressions.md)、[目录](../reference/catalyst-catalog.md)原 owner；语言诊断等后补 | `module_boundaries`；仅依赖约束；整组语义证据仍待核。 | 2026-11-23 | 依赖：按实际调用闭合LP/AN/OP/PL必要支撑；未核清的集合不能作为整个核心进度分母。 |
| PG → 永久 LP adapter（sql-integration）：PG替换Parser，接Spark LogicalPlan/QueryExecution入口 | 移植中 | 真实 PG Query/参数/权限/身份→永久 LP，必要域交接通过并替换旧小 LP | build_catalyst_query 可造 scan metadata/filter/project/join 等永久节点；已被限定组合及显式PG server read入口消费  普通COUNT描述现构造永久Aggregate/native函数及作用域occurrence槽； 单固定源直接输出排序及正LIMIT/OFFSET已接永久terminal节点，构建及限定聚焦/PG通过、d2bd3990独立审查未发现可操作问题，见[原owner](../reference/planning-kernel.md#native-pg-terminal-clauses)； 单fixed-source global三ranking Window已由真实PG→原默认阶段→RDD/EP/Worker限定验证，common hidden ORDER/1-based slots/public Project及PG Describe保持，见[global Window ingress](../reference/planning-kernel.md#native-pg-ranking-window)；direct PARTITION BY single/tuple排名已通过真实PG→同一HashRDD/EP/Worker，完整tuple/hidden键/actual来源与Hash桶域归[后继入口](../reference/planning-kernel.md#native-pg-hash-ranking-window)； | 单固定源直接输出排序/正LIMIT-OFFSET及无序Collect已由正式PG验证； Scan/Filter/Project及单固定源global/单INTEGER/BIGINT group的普通COUNT(v)/COUNTSTAR真实PG已证；其它聚合/其余窗口/多block与其它必要域仍拒绝，完整输入域未闭合  C++ LocalTableScan非空自然单slice及Range非空显式单slice已由真实RDD/EP/Worker验证，见[Local](../reference/rdd-core.md#native-local-table-rdd)/[Range限定范围](../reference/rdd-core.md#native-range-rdd)，不等于PG source-free接入；多slice Local、EmptyRelation/OneRow及零分区/零map的Shuffle/Stage/结果完成尚未接，见[原owner边界](../reference/spark-plan.md#source-free-zero-partition-boundary)；| [ingress owner](../reference/planning-kernel.md#catalyst-query-ingress)；支持域外表达式/类型按原待办 | `catalyst_query_ingress`；元数据 ingress 与真实 PG server→新链分开；正式 PG 入口按测试规则选具体 case。 | 2026-11-24 | 依赖：PG永久LP/环境身份已接限定read；完整输入域及其它环境组合仍阻塞LP-L、AN4与QE2；不计核心完成量。 |
| sql-integration：批处理 SQL/PG/表读写、切换与旧链退出 | 移植中（限定read已贯通） | 真实 PG→默认全新规划→Stage/Worker/DuckDB→结果/表提交及错误/取消/恢复，旧链退役后的最终制品与行为覆盖验收 | 显式spark限定read已由真实PG→原阶段→RDD/EP→网络Stage/Worker→PG结果验证；当时 Master SELECT 与写入输入统一走 Spark，已退役的独立旧规划链与现行[单表片段](develop-execute.md#exec-11)分开记录  单fixed-source global三ranking Window已由真实PG→原默认阶段→RDD/EP/Worker限定验证，common hidden ORDER/1-based slots/public Project及PG Describe保持，见[Window ingress](../reference/planning-kernel.md#native-pg-ranking-window)； | C++限定Single/Hash/Inner SHJ/Sort/普通Partial-Final宽窄组合已接；除已证COUNT/global排名Window及限定排序切片/Collect外的其余PG宽域、其它families/必要算子、完整Session与命令/表写、失败恢复/AQE及默认切换后的兼容验收未齐 | [集成对应](../reference/spark-porting.md#sql-integration)、[切换条件](#spark-cutover)；目标内暂缓项最终仍须完成 | `spark_query_execution_native`, `native_aqe_rdd_execution`；限定读/真实运行交接；旧 PG/99 SQL 不替代新链验收，资源文件数不表示已跑 SQL。 | 2026-11-24 | 依赖/接缝，不计核心完成量；所阻塞核心合同见本行闭合条件及下一步。 |
| boundary-review：Parser/JVM 单机内核/Streaming 等替代与排除复核 | 移植中（边界明细待核实） | 混合源码中的必需框架职责逐项保留、替代/排除有依据，无必要依赖被漏删 | PG 前端、DuckDB 单机引擎职责已有[设计约束](../design/planning/spark-framework.md)；旧生产与新局部链分别标识 | 来源索引不证明 219/134 混合分组语义裁剪完成；必要生命周期/跨实例依赖仍需实际核查 | [边界 owner](../reference/spark-porting.md#boundary-review)、[架构](../design/README.md)；范围外功能不偷偷纳入或排除必要机制 | 本轮核关键入口/拒绝与职责，未完整复核混合组/生产组合；没有证据标闭合，也不是按目录判“不需要” | 2026-11-23 | 依赖/接缝，不计核心完成量；所阻塞核心合同见本行闭合条件及下一步。 |

共享配置访问批次已完成限定验证：Rule/Analyzer/Optimizer原SQLConfHelper继承、两个typed迭代getter及动态scope访问已有十三项证据；fixedPoint已切到当前conf getter并完成相关验证（36通过/1项原已知语义失败），正式默认链拒绝保持。详细合同/待办归[配置owner](../reference/catalyst-catalog.md#ruleexecutor配置族)。

核心进度按 **LP/表达式（LP-*）、Analyzer/CheckAnalysis（AN*）、Optimizer/统计/CBO（OP*/ST*）、SparkPlanner（PL*）、SparkPlan（PP*）、分布/执行准备（DS*/PR*）、QueryExecution（QE*）、AQE（AQ*）** 阅读上述同一张表；配置、事件总线、资源、RDD/调度等是依赖，不能累加为核心完成量。合同ID固定的是验收义务，不是等权工作量或百分比分母；“已有实证”仅限该行具名消费者及其已说明的验证范围，完整组合待核仍不能升级模块。“缺机制”“缺接线”“待核实”“可暂缓”分别保留，不能统称差一点接线。新增义务必须标明原范围遗漏的必要依赖、已批准适配或可暂缓细节，原义务不得悄悄删除。

### 收尾维护与全表复核

维护本表是**当前迁移目标和正常完整批次收尾的一部分**，不作为独立工程。完整批次按一个可交付行为/合同边界的源码、测试、文档和验证收尾计数，不按函数、节点、工具调用或对话轮数累加；纯进度维护不单独制造实现批次：

1. 每个完整改动批次收尾，更新受影响行的合同、状态、消费者、阻塞/下一步、原 owner 待办、证据与日期；发现新阻塞、证据失效、范围/适配或状态变化，同批修正。核到 owner 旧结论失效也同步纠正，只保留这里的摘要和导航。
2. 每完成一个模块里程碑，或自上次全表复核累计 **5 个完整改动批次**，以先到者为准，复核全表状态/依赖/阻塞/待办/证据的一致性；不机械重读所有源文件。未完成的复核必须在下面记录原因及待核实范围，不能刷新日期冒充完成。
3. 每轮只汇报受影响模块的状态/合同变化、转待办的细节与真正阻塞，不粘贴全表。按固定模块依赖继续实施；公共接口/集成由主线程负责，每批主动判断依赖已满足、接口稳定、文件归属独立的完整模块/规则组，委派实现及必要源码核对/审查；主线程统一公共合同和集成、集中验证/文档/本地提交。代理不得各设接口或台账；出现漂移、冲突、重复验证或协调/返工成本上升时缩减并收回。
4. 优先复用有效证据，不为填表、日期、计数或百分比重跑测试；代码仍按完整行为批次聚焦验证，只有改动/失败/新风险/仓库要求才扩大。文档按现有入口检查；不把进度维护变成额外引擎回归或自动 nightly。
5. 开发与本地提交按完整改动批次组织，可连续推进多轮相关实现，在适当边界集中验证、必要审查、更新文档并提交；不要求逐规则或逐对话提交，也不为创建提交重跑已有有效检查。强耦合的历史积累可作阶段提交，必须标注已有证据及未完成、未验证范围；提交不等于交付或模块闭合。普通编译/夹具错误在批次内修正，不因此反复扩大回归或中断；真实语义/生命周期问题继续按原合同处理。默认不推送远端。

**复核控制点（只在此维护）：** 最近全表一致性复核：**2026-11-24（ShuffleQueryStage observer、generation恢复、Union upper、global Window及typed Window upper第5批收尾，28行有限复核）**；自该控制点后已收尾完整批次数：**3**（PG global排名入口、Hash排名Window主干、PG direct PARTITION BY入口）。各批均有范围匹配验证及独立审查，fixture/资格/诊断修订计原批。28行仍来源核对1、移植中27，无整模块/整集成闭合，不报告总百分比。

此前控制点主线程与独立代理在6ba3b622快照有限复核28行状态/依赖/阻塞和近期RDD、SparkPlan、Session、AQE、模块owner及必要源码消费者：补Final P/F、ordinary Union、Coalesce根/upper P/F和首AQE actual Origin/SQLConf/read-domain→原Coordinator闭环，移除笼统“Coalesce未接”与“只有旧AQE”的过期摘要。保完整Session/命令、其它算子/父域/非P/F组合、零域、列式与direct compute、QueryStage/future/LP重优化、规划图寿命及取消恢复缺口。未重读全上游或全仓源码，不重新认证历史测试；新AQE三个具名报告仅只读核终态和范围，未扩为PG AQE/新policy故障注入实证。模块状态不升级，下一控制点仍按里程碑或累计5批触发。

### 下一核心里程碑、关键路径与工作量估计

**2026-11-26 范围纠正：** 输入固定为 PG 已解析、绑定及必要改写后的查询表示，1:1 只指 LP→EP 范围内的 Spark 机制，不补整个 Catalyst。名称/星号/View 等前端解析代码保留但冻结补齐，只有实际绑定后消费者和必要性明确才推进共享依赖；分析阶段保身份/作用域、完整性、必要降低与改写后重绑。完整职责与顺序归[框架边界](../design/planning/spark-framework.md#bound-pg-migration-scope)。当前依赖顺序为绑定入口适配/必要分析→Optimizer统计/CBO→Planner→物理准备→RDD/Stage/Task；QueryExecution贯穿，AQE在真实物化后闭环。不以凑全Analyzer模块作为前置，也不将已有翻译自动记作本范围进度。

**2026-11-25 主干推进口径：** 按固定 Spark 模块及依赖推进完整 LP→EP，代表性查询检验真实交接，不以具体 SQL、类型或函数的数量安排主干顺序。字段身份/作用域、分布与排序、聚合阶段、必要准备、状态权威和生命周期是不可暂缺的架构合同；具体类型/函数/UDF 映射和非阻塞策略的覆盖缺口留在原 owner，接口必须允许继续扩展，尚不支持的路径明确拒绝。独立工作包可以并行实现，公共接口和默认组装集中协调；多个完整包形成集成批次后集中构建、测试和审查，不机械地逐小功能重复验证。提交、发布与运行验收分别记录，推送遵从本轮明确授权。

当前按固定源完整模块组织批次：`execution/subquery.scala` → `DynamicPruning.scala` 的批处理子查询依赖与 `PlanDynamicPruningFilters.scala` → `PlanAdaptiveSubqueries.scala` → `QueryExecution.scala` 的普通准备入口与源顺序组装，再推进其余 `InsertAdaptiveSparkPlan.scala` 依赖。每包覆盖原文件的职责、调用关系和状态转换；PG、DuckDB 与既有运行时只做必要适配，不以逐个新增接口替代模块翻译。已经独立提交的 [Native read 扩展供给](../reference/planning-kernel.md#native-read-analyzer-extensions)保留实际交付边界；当前较大批次完成后集中构建、测试及审查。完整 AQE 的 source services、实际 Shuffle reader、非阻塞 driver 和候选 lowering 仍是剩余主干，不把 Result factory 或独立 controller 的存在记为生产闭环。当前模块实现及未安装边界归 [SparkPlan 子查询](../reference/spark-plan.md#scalar-subquery-execution)和 [AQE](../reference/spark-aqe.md)。

**估计复核：2026-11-23，构造器第5批控制点；保留原基线与实际偏差，远期置信度低，仍无稳定主干吞吐。** 以下是包含取证、实现、必要审查、聚焦验证和文档提交的完整批次预算，不是规则数、完成百分比或交付日期。批次规模会随共同依赖合并，区间不能直接相加成人日；构建耗时也不能代表实现速度。原范围不变，所有主干缺口及目标内暂缓项最终仍须完成。

**2026-11-23 接续决定：** 在独立 worktree `spark-lp-ep/lemo`、分支 `codex/spark-lp-ep` 从暂停基线 `2f7fda3e` 恢复，原分支及 `6971196f` 未验证WIP保留，不自动集成。用户已确认长期完整迁移目标不变，近期改为**永久LP经真实Session/QueryExecution、默认Planner及必要物理准备生成Prepared SparkPlan，再贯通生产Stage/Task与DuckDB，随后闭合AQE**。以下OP2/OP3清单保留为模块依赖，不再要求先补完所有非阻塞策略才推进其他主干。

限定 read 的 Analyzer、Optimizer、Planner、准备及 RDD→EP 已有局部实现；真实 Session/PG、算子和来源的支持边界分别归模块表及 reference owner，不在此重复各次夹具修订或分段报告。主干仍按单一规划权威、固定来源与 Attempt/输出身份推进，不把阶段提交视为模块闭合。

编译、聚焦测试及独立审查按相关批次集中进行；每个独立完整工作本地提交，未经验证的阶段提交明确标注，不以提交推导模块闭合。已准备新worktree的独立依赖包及固定Spark归档，未借用原worktree可写build。

历史近期里程碑为 **OP2/OP3核心Optimizer原默认批次可真实组装并通过组合验证**，不是生产SQL贯通。其真实上游消费者是 `QueryExecution::lazy_optimized_plan → session.optimizer.execute_and_track → batches/default_batches`；现阶段仍是接口调用与测试Session，没有生产Session。固定源及逐项依赖由[Optimizer owner](../reference/catalyst-rules.md#optimizer-framework)维护；本次主线程核对default_batches当前四个完整组拒绝（单行组及限定浮点Once已接，复杂浮点递归仍待补）及原Operator序列，子任务补核源对象，不把未读完的helper/suite当作已取证。

必要依赖按实际装配顺序展开：

1. OP1已有控制合同复用；主线程先核查询级 `OptimizerServices` 的实际消费者/环境身份，补缺的公共服务合同。动态迭代/排除已完成，不再次重做配置框架。
2. OP2基线六条中的LikeSimplification已按获批资格迁入限定native域；当前尚未默认闭合五条为 OptimizeRand、ReorderAssociativeOperator、EliminateSerialization、UnwrapCastInBinaryComparison、OptimizeCsvJsonExprs；[OptimizeRand](../reference/catalyst-rules.md#optimize-rand)已有完整源码候选，原生资格及默认接入另列。分别依赖Rand种子/边界、整数重排错误域、对象节点/身份、Cast比较及IN资格、JSON/CSV表达式/schema。UnwrapCastInBinaryComparison 的源码分支、原生资格、默认接入与验证分别见[规则状态](../reference/catalyst-rules.md#simplify-casts)；已有候选不等于默认迁入。JSON/CSV helper/suite及对象族native边界尚待完整核实；不能承诺只改一条规则文件。
3. OP3基线缺 ReplaceExceptWithFilter、DecimalAggregates、Object原四规则、OptimizeOneRowPlan、NormalizeFloatingNumbers 五组；单行组已按下述边界完成，本批NormalizeFloatingNumbers原Once/标量规则已接，复杂递归仍待补，ReplaceExceptWithFilter及原七规则装配现已接入（运行验证见规则owner），Decimal/Object仍缺。对象组与EliminateSerialization共享前置；Decimal需聚合/窗口精度资格；浮点需Join/Window键的equality/hash资格。已有节点/服务先复用，不默认重写引擎。
4. 既有 PushFoldableIntoBranches 等反例的必要保护按原owner等待适配决定；ReplaceExceptWithFilter残留Filter保护已明确并实现，验证状态归原owner；已批准适配不再反复询问。未合格域明确拒绝，不能靠删规则、空批次或静默旧链接通。
5. 主线程在原位置装配完整列表，验证两轮共享列表/扩展、必要规则保护、可选禁用仍合法、子查询递归、配置/检查/错误合同。随后才能评估核心Optimizer模块闭合；SparkOptimizer扫描/core、真实Session供给与生产接入仍独立属于OP4/QE2。

原近期单行包预算回顾：**OptimizeOneRowPlan原四分支＋原默认单行组**，直接消费者为 `default_batches.optimize_one_row_plan_batch`，也为后续AQE复用规则；依赖已有Sort/Aggregate、maxRows/maxRowsPerPartition、groupOnly、AggregateExpression复制/身份及RuleId；仅新增原streaming配置与规则，不扩Task接口。先核源suite及native结果资格，若存在语义差异先停在保护边界讨论。预算 **1–2完整批次**（实现/装配与集中验证，可合一）；本批由独立规则/测试文件实现与主线程公共配置/装配集成完成，共计1完整批次，落在原1–2批安排内；未触及公共Task协议。结构与原生Project验证已补，DISTINCT原生聚合与失败表达式域未验证，保留原owner。下次升级核心Optimizer仍要求其余五规则/三组、已迁浮点复杂递归等必要资格与完整默认组合，而不是这一规则通过。

OP2/OP3基线为六规则、五缺失组、共同服务资格、最终默认组合这13类验收工作包；单行组和本批Like规则的机制已在限定域验证；当前主干未迁五规则、三组，并有已迁浮点复杂递归及其它规则剩余资格、共同服务和默认组合待补；这不构成全目标剩余量的封闭分母；它们不是等量批次，对象族还有共享依赖。本次进一步展开Like依赖，发现原StringRegex/Like/四Multi节点及native执行接缝均缺；这是原OP2范围内必要前置的展开，不是新增功能范围或减少原六规则。节点与专属测试已按独立归属并行实现，主线程负责接口/CMake/集成；规划前置四项验证只证明描述与拒绝；随后plain/ASCII原生匹配、Task序列化/跨实例恢复、单次求值与资格门禁已有本批限定证据，本批真实Rule及获批保护也已通过，更多collation/escape和剩余资格仍待补，细节及证据归[原表达式owner](../reference/catalyst-expressions.md#like-family)。**尚不能可靠给出该里程碑剩余批次区间**：对象/JVM描述到DuckDB的边界、Cast/JSON/CSV完整helper/suite、待决定反例未核清。近期单行组已用1批完成；继续按这些未知依赖补证，再给可复核的分批上下界；不拿任意“每规则一批”换算进度。此处仅为原范围必要依赖展开，没有新增功能授权或提前裁掉原组。

<a id="spark-chain-convergence-plan"></a>
### Spark 规划链路完善计划

<a id="bound-lp-to-ep-work-order"></a>
#### Spark 优化器工作列表（2026-12-07）

沿现有 Spark 4.0.1 规划架构推进。下表是现有任务的执行顺序，任务状态仍由看板主卡维护，详细合同和证据仍归各 reference owner。每次开始一包先读取已有实现、调用方、测试断言和具名报告；源码已完成而缺报告时记录补证范围。当前用户约束为只改代码，不编译、不运行测试或文档 runner。

| 顺序与现有任务 | 已核实、可复用的成果 | 下一步及完成条件 |
|---|---|---|
| 1. 逻辑优化框架与默认批次，OPTIMIZER-INVENTORY、B01–B04 | 默认 Session 已调用 SparkOptimizer；规则源清单已有逐文件核对记录；本次整数 Cast 增量覆盖默认批次及排除开关，源码已提交 fda4f4917，未运行 | 本轮限定源码核对已完成，记录见 [第一包出口](../reference/catalyst-rules.md#optimizer-first-package-audit)。保留 Rand/对象/CSV/结合律前置能力及集成补证。沿 B01–B04 给每个剩余排除项记录原因、必要依赖和接纳条件。按现有规则卡选首个确认缺口，已有完整算法与断言直接复用。完成本包核对后确定实现包，默认/关闭路径分别记录。 |
| 2. 统计与 CBO，T24、CORE-V2-COLUMN-STATISTICS | 真实三来源 footer→LP→默认 DP→Planner/RDD/EP→双 Worker 的 off/on/unknown 与重放已有网络断言，见 [CBO 组合边界](../reference/rdd-core.md#native-inner-shuffled-join-rdd)。fda4f4917 增加行数/输出及 Session 物理准备断言，未运行 | 本轮限定逐字段、缓存与默认选择源码核对完成，见 [第二包出口](../reference/optimizer-statistics.md#default-join-selection-audit)。完整统计及自动选型运行验收保留。对账剩余统计字段、缓存/失效及消费者。现有网络见证在 DP 后注入 SHUFFLE_HASH hint，默认物理选择的范围单独核实；已有四执行场景退出待新增清单。 |
| 3. 物理选择与准备，T21–T23、T27、CORE-EXECUTION-PREPARATIONS | 递归 Planner/JoinSelection/EnsureRequirements 已有测试；默认 Session 的 CBO→物理准备已有新增组合断言，未运行 | 本轮限定接线/断言核对完成，见 [第三包出口](../reference/spark-plan.md#aggregate-preparation-reuse-audit)；SMJ computed组合断言源码已补、未运行。继续按实际输入域核默认 Join 算法、构建侧、聚合阶段及属性证明边界。先区分旧限制、当前实现和未验证组合，再开具体缺口；必要准备与可选关闭均有合法边界。 |
| 4. RDD、Stage、Task，T26 | 三表 CBO 的读取端口、map/reducer 范围、输出身份、owner 释放与双 Worker 结果已有断言；注册入口为 native_shuffled_join_rdd_execution | 本轮限定身份/边界核对及Inner SMJ→local Final源码适配已交付，运行验收保留。只核上包确定的实际输入域和 lowering 接缝；复用现有三表网络与重放场景。确认生产缺口才修改实现，不能仅因本轮未跑而重新创建同类执行测试。 |
| 5. AQE，AQE-INVENTORY、T29、CORE-AQE-SOURCE-REPLAN-GRAPH | source_broadcast_join_replan 已有广播候选安装/拒绝、输出丢失恢复、连续修订与 live Broadcast 保留断言；其它控制链能力仍按原 owner | **当前执行项**：控制主链、策略矩阵与 mapper/split 消费者限定核查已记录。先交付 [RoundRobin Shuffle 前置包](../reference/spark-aqe.md#aqe-round-robin-prerequisite)，用 AQE 关闭的生产路径验证结果和补算。再沿同一入口交付 [单输入 Local Shuffle Read](../reference/spark-aqe.md#aqe-local-read-minimal-design)。RoundRobin 源码接线已补，运行验收待完成。Local Shuffle Read 的根 RoundRobin prepared Result 接线已补，已添加两类 mapper 规格的补算和运行中取消断言，待运行验收。 [终端广播 Join probe 侧 Local Shuffle Read](../reference/spark-aqe.md#aqe-broadcast-probe-local-read)已添加源码和定向断言，沿用原完整 build 和恢复权威，待运行验收。 [终端无键 RoundRobin 和有键 Hash Rebalance 热点拆分](../reference/spark-aqe.md#aqe-terminal-rebalance-split)已添加混合读取规格接线和断言，待运行验收。[终端单键 Inner SHJ](../reference/spark-aqe.md#aqe-terminal-skew-join) 已接入 source 规则选定的左右配对，待运行验收。 |

**记录方式。** 每项更新现有任务卡的已实现范围、已读断言、具名运行证据、确认缺口、待核实问题和下一步。沿用原看板状态；“源码完成待验证”写入记录而不升级为模块/集成闭合。历史报告仅适用其源码制品。本次仅静态阅读测试，未核验历史报告。工作包完成后更新对应 owner 和任务卡，再推进下一包。

**本轮收敛记录。** fda4f4917 的静态 Join/聚合拓扑 helper 与已有 PG 执行断言重叠，且对 Stage 形状作额外约束；本次修订删除 helper 并恢复 spark-ordered-region 原 AQE 配置。Cast 默认批次/PG 组合、CBO 来源行数和 Session 物理准备断言保留，均未编译或运行。已有 CBO→RDD/EP/Worker 场景已识别，停止为该相同范围新增测试。

#### 已绑定 LP → EP 的剩余工作与推进边界

生产入口统一使用 C++ Spark 规划，旧 DuckDB 全查询规划实现、配置选择及专用测试已删除。以下具名基线的核查保留其历史证据范围，剩余能力沿 Spark 规划链完善；本次源码清理尚未完成编译和运行验收。

本轮按 **已绑定 LP → 优化后 LP → SparkPlan → 必要物理准备 → RDD/Stage/Task → EP/原生 Task 定义** 核查翻译范围。PG 解析、名称绑定、Star/视图展开及 PG 查询描述到 LP 的入口构造不计入本轮剩余翻译量；既有入口仅用于定位真实消费者。不能把继续完善前端 Analyzer 当作本轮第一层工作。DuckDB 仍拥有 Task 内计算、聚合状态、内存与 spill；现有调度、Attempt、选中输出和表提交继续由原所有者负责。

2026-11-27 静态核查基线为远端 main `02aa18cbb`。本表是现有任务的依赖导航，不新增一套任务或完成率；未逐文件重审全部 Spark 源码、全部算子与失败恢复域，未编译或运行测试。固定源仍为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；上游逐文件定位沿[原索引](../reference/spark-porting.md)，本轮当前实现判断来自下列实际调用方。

| 层次 / 当前源码入口 | 已有实现与不能据此推导的结论 | 剩余工作归属 |
|---|---|---|
| 已绑定 LP → 优化后 LP：[QueryExecution::optimized_plan](../../modules/query/execution/src/query_execution.cpp)、[Optimizer::execute](../../modules/query/catalyst/src/optimizer/optimizer.cpp)、[默认批次](../../modules/query/catalyst/src/optimizer/default_batches.cpp)、[SparkOptimizer](../../modules/query/execution/src/spark_optimizer.cpp) | 真实 Session 消费 Optimizer；固定 43 文件队列已到末项。源码核对、语义适配、默认装配与运行证据仍分开；43 不表示全部外部依赖已实现，也不是 43 个等量剩余包 | 先按下方第一层边界推进。复用 `OPTIMIZER-INVENTORY`、T24 和原[优化器接入缺口](../reference/catalyst-rules.md#optimizer-basic-sql-closure)，不重建规则队列 |
| 优化后 LP → SparkPlan：[SparkPlanner](../../modules/query/execution/src/spark_planner.cpp)、[JoinSelection](../../modules/query/execution/src/join_selection.cpp)、[AggUtils](../../modules/query/execution/src/aggregate/agg_utils.cpp) | 已有扫描、Join、聚合、窗口、Limit 等真实策略；策略产出节点不证明所有算法、语义、构建侧和类型组合均有 native 消费者 | 沿原算子切片及 T21/T22/T23 对照每个候选的分布、排序、输出身份和后端资格；批处理跨语言目标保留，不能因缺宿主计作范围外 |
| SparkPlan → 准备后 PP：[QueryExecution::preparations](../../modules/query/execution/src/query_execution.cpp)、[native_preparations](../../modules/query/execution/src/native_preparations.cpp) | 普通 Session 准备序列和受限 native profile 是不同入口；后者已有六条规则、外置 PlanSubqueries 和限定 Exchange reuse。DPP、通用 adaptive/subquery reuse 不因普通序列已存在而自动接通 | 复用 `CORE-EXECUTION-PREPARATIONS`、T27 与各准备规则 owner。必要分布/排序准备和校验不能随可选优化关闭；不搬 JVM 行列转换/codegen |
| 准备后 PP → RDD：[QueryExecution::to_rdd / require_native_rdd_plan](../../modules/query/execution/src/query_execution.cpp)、[native RDD](../../modules/query/spark_task/src/native_rdd_planning.cpp) | 真实 backend 已绑定并执行。此快照后，同块 Join 和 Aggregate／HAVING 到 Window 已沿真实父级接通，限定组合待运行验收 | 复用 `CORE-GENERAL-WINDOW-INPUT` 及[Window 输入 owner](../reference/rdd-core.md#native-general-window-input)；首批组合状态见 [PP 完善进度](../reference/rdd-core.md#pp-window-progress)。其它算子继续按实际消费者核对 |
| RDD → EP/Task：[lower_native_rdd_execution](../../modules/query/integration/src/native_rdd_lowering.cpp)、[绑定与布局](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp) | 已有真实 lowering 和精确 Hash 输入、Schema、分区/桶及 producer 校验；现有代码不等于所有 RDD 分支和恢复输入域闭合 | 复用 M4、T26 和原 RDD/Task owner，补具体输入域、窄融合/Shuffle 边界、空域及恢复交接；不能用整体 Gather 或逐算子强制物化代替合法降低 |
| AQE 对上述链路的再次调用：[source replan](../../modules/query/integration/src/native_source_replan.cpp)、[AQE owner](../reference/spark-aqe.md#native-source-replan-graph) | 已有 source 候选编译及后缀图 lowering/安装；本轮同步的三个提交属于该域。普通 Hash 接线不能推成全部 mapper/split、广播、skew、DPP 或复用能力通过 | 复用 T15/T29、`AQE-INVENTORY` 和 `CORE-AQE-SOURCE-REPLAN-GRAPH`；已启动/物化域、读者身份及原安装/输出权威保持，运行证据独立补齐 |

**第一层：已绑定 LP → 优化后 LP。** 先清点优化产生和消费的节点/表达式及其实际 native 定义，不重新启动 PG 名称分析工作。按下列完整边界形成实施包，普通兼容适配在确认范围内推进；新增阶段、公共协议或核心语义变更仍须单独讨论。

1. **必要降低与产物消费者闭包。** 沿 B01/B02 的子查询、DISTINCT/集合、聚合重写，对照优化前后 read checks、原生绑定及 PP/RDD 消费者，逐项标明已接、缺实际实现、缺接线或仅缺验证。现有子查询/聚合等接续源码不能因缺运行报告重做，也不能只生成降低后的 LP 就关闭任务。详细边界仍在[原规则 owner](../reference/catalyst-rules.md#optimizer-basic-sql-closure)。
2. **规则依赖的表达式/native 实现。** `foldable_branch_source_roles.hpp` 的 14 类目前只是源码类型接口；generic STRUCT 分解资格、高阶过滤及对象转换也不能按 binder 或角色存在宣称执行已实现。每个候选包须先明确真实生产者、固定上游算法和 DuckDB 消费链；必要依赖与可选能力分开，不自动把 14 类扩为同一实现包，也不删除资格门禁。既有有序函数组合的 invoke/CASE 实现继续复用。
3. **统计到 CBO 的有效事实交接。** T24/`CORE-V2-COLUMN-STATISTICS` 已有 source→LP→估算器接线，先核未供给的统计字段、缓存/失效及实际 JoinReorder 消费；保留未知统计的保守回退，不额外扫描数据或另建统计来源。Master 与独立原生会话的默认值分别见[优化器控制](../reference/query-parameters.md#optimizer-controls)。详细正文归[统计 owner](../reference/optimizer-statistics.md#catalyst-v2-source-statistics)。
4. **默认批次与配置组合闭合。** 沿现有 Once/FixedPoint、排除规则、不可排除降低和 query-owned services 核对实际组合。区分“原生可用但未装入”“宿主尚缺”“关闭仍合法”和“缺运行证据”；只修确认的源码缺口，不把运行验证或批次数目提升为下一轮翻译目标。

推荐顺序是先完成 1 的源码对账并选出首个确认缺口，再补其必要的 2 或 3，随后核对 4，最后推进后续物理层。该顺序不是要求所有表达式/数据源先实现完才能生成 PP。写入/缓存/命令仍属原目标的独立消费者，既有前端分析工作也不被取消；它们不自动并入第一包。本轮仅交付上述清单与顺序，没有新的产品实现、构建、测试或能力完成结论。

**Spark 迁移方向（2026-11-25）** 该迁移以 Catalyst LP → SparkPlan → NativeRDD → 原生 Task 为目标规划链。早期 `owned_logical` 小型 LP 原型退出，不作为迁移中间站；原 DuckDB 全局规划入口已在 `c9e3e5bb3` 删除，相关设计区别见[规划总览](../design/planning.md#duckdb-distributed-planning)。保留 DuckDB 的类型、语义绑定、Task 局部规划/计算、聚合状态及内存/spill，保留经核对的既有 Shuffle、Stage/Task、Attempt/输出和事务权威；删除旧全局规划不等于删除这些共享设施。

本表替代原四层后续预算表，按交付门槛组织顺序与依赖，**不是第二份模块进度表**；模块状态和详细证据仍只在[唯一模块总表](#spark-module-progress)及各 owner 维护。当前判断基于 `1da171e1d` 的限定主链静态核查及本 worktree 可见未提交改动，不代表最终整合制品验证；历史报告不自动适用于当前工作区。状态沿用前述五级，括号说明局部事实，不计算总百分比。

| 阶段 / 顺序 | 当前进度 | 工作与涉及模块 | 前置与完成门槛 / 必要验证 |
|---|---|---|---|
| M0 原型退出，优先收尾 | 移植中（工作区已有删除改动，验证待核实） | 移除 `owned_logical` 选项、小型 LP、专属注册和失效文档；永久 Catalyst 接口及真实行为测试保留。归[规划内核](../reference/planning-kernel.md) | 核对全部调用方、构建/测试注册和入站引用，确认没有把原型承担的唯一行为或证据直接丢弃；相关聚焦、模块边界及文档检查通过才关闭。原型退出不以旧默认链先退役为前提 |
| M1 明确 SparkPlan 与 DuckDB 后端合同，先于扩大覆盖 | 移植中（分层已接，算法承诺仍待收敛） | 在[框架设计](../design/planning/spark-framework.md)、[SparkPlan](../reference/spark-plan.md)明确哪些是强制的全局输入域/分布/排序/输出合同，哪些是本地实现意图；核清同名 Join/聚合节点降低后的保证，以及既有物理描述仅作 lowering 的权限边界 | 核对固定 Spark/DuckDB 实现、当前调用链及反例；任何核心语义差异先讨论。用区域编译、要求校验和 Worker 计划观察验证约定；不因算子同名认定算法已经迁移 |
| M2 扩大真实读入口，按完整查询切片推进 | 移植中（显式 Spark 读链已接，入口组合受限） | PG/NativeQuery → 永久 LP、Analyzer/Planner/native backend 协同接通；优先拟选 Join 后聚合，再按现有目标清单推进多查询块、子查询/CTE、HAVING、DISTINCT、集合、窗口及排序/Limit 的必要组合。归[规划内核](../reference/planning-kernel.md)、[能力矩阵](capabilities.md)和模块总表对应行 | 每个切片先确定精确支持域、固定上游依据及拒绝域，再实施；覆盖字段身份、类型/NULL/空/重复、输入域与求值错误，以及相关可选优化关闭后的合法计划。真实 PG、双 Worker 和固定 DuckDB oracle 证明该切片；单个节点 UT 不能关闭入口组合 |
| M3 收敛语义服务与默认规则组合，与 M2 配套 | 移植中（已有语义服务及限定默认批次） | 统一绑定环境、表达式改写后的事实失效/重绑、能力资格和必要边界复核；核清入口排除规则与各配置的实际消费者，按固定来源补齐目标内缺口。归[规划内核](../reference/planning-kernel.md)、[Optimizer](../reference/optimizer-framework.md)及原表达式/分析 owner | M1 合同明确后逐切片推进，不先造全新通用框架；覆盖原生定义跨实例恢复、collation/转换/错误域、规则实际默认组合与禁用反例。删除保护必须有替代保证，不能吞绑定或校验错误 |
| M4 收敛 NativeRDD → 执行图 → Task 接缝，与 M2 配套 | 移植中（限定区域可执行，完整域待核实） | 让 SparkPlan 决定分布式方案，NativeRDD 与既有物理描述只落实分区、依赖、端口及片段；核对扫描、Join、聚合和窄链组合，消除重复策略权威，保留必要身份/布局校验。归[SparkPlan](../reference/spark-plan.md)、[模块归属](../reference/modules.md)及 runtime/native Task 总表行 | 按实际数据流区分编译期对象转换与运行期物化；覆盖固定来源、分区/桶完整域、Schema/ExprId、真实 Shuffle 边界、空域及取消/相关恢复。禁止用普通算子间强制物化或整体 Gather 掩盖不支持；代码体积或重复校验本身不作为缺陷证据 |
| M5 完整规划寿命与 Spark AQE 控制接入 | 移植中（owner/observer 有限定接线，完整控制未接） | 先关闭真实 QE/LP/PP/失败/cache/closure 拥有边及 LogicalQueryStage 回链，再接事件循环、统计驱动重规划、复用及修订安装；与旧 EP AQE 明确唯一策略 owner。归[AQE](../reference/spark-aqe.md)及[调度](../reference/spark-scheduler.md) | M1 合同和所需 M4 物化交接成立；不以 observer 或 QueryStage 夹具替代控制器。覆盖当前有效物化、迟到/失效、取消、安装失败、旧 Attempt 围栏与最终根释放；扩大核心安装/恢复机制先讨论，不能双控制器自主修订同一查询 |
| M6 写入与其余旧入口承接，先于全局退役 | 移植中（旧写入入口仍在，新链完整接入待核实） | 盘点 INSERT/CTAS、已有删除/重写等当前真实入口及各自支持域，逐项接到新规划链；来源固定、Worker 写文件、事务提交/恢复责任保持原 owner。归[受管表](../design/managed-tables.md)、[能力矩阵](capabilities.md)及 sql-integration 总表行 | 不因显式 Spark SELECT 通过而默认迁写入；每个切片有目标/输入身份、选中写集合、原生提交证据、取消与结果未知核对。不得令 Master 转发表数据或新增表头/提交权威；不扩展原产品承诺外的写入家族 |
| M7 单一规划入口的组合验收 | 进行中（独立旧规划链已退役，组合验收仍在进行） | 对照当前承诺范围与模块总表消除遗漏，统一入口选择、参数、错误及能力说明；旧全局规划入口及其选择配置已删除，当前单表片段与兼容链的关系见[下方切换合同](#spark-cutover) | 所需 M2–M6 及基础模块闭合门槛满足；冻结最终制品、配置和依赖后做一次范围匹配完整回归，覆盖正式 PG、多 Worker、相关失败恢复及开关组合。回滚只影响新查询，存量查询不换规划器；nightly/多机专项另按授权，不将局部成功拼成切换证据 |
| M8 删除旧全局规划与兼容选项，最终收尾 | 未开始 | 删除旧 NativeQuery → DuckDB 全局 Planner/Optimizer → 旧物理选择链及仅供它使用的选项、测试和文档；保留共享原生片段、语义服务、运行时与独立 oracle。归[规划内核](../reference/planning-kernel.md)、[模块归属](../reference/modules.md)及 sql-integration 总表行 | M7 的兼容/回滚窗口、部署和在途查询退出条件明确并满足；反向引用、构建依赖、真实入口与配置清零。删除后的最终制品必须验证，先前切换制品的通过不能代替；共享代码按消费者核对，不按 `native_planning` 目录整删 |

推进方式：M0 可独立收尾；M1 先明确后端承诺，M2/M3/M4 按同一查询行为边界成批交付，避免分别做完再首次接线。M5 的寿命基础可先推进，完整控制器依赖相应执行/物化合同；M6 按已具前置的写入切片承接。M7/M8 是后续验收门槛，不预先启动，也不把本计划当作实现、构建、发布或删除代码的授权。

每个实际实现批次收尾更新本表所涉阶段的剩余门槛，并按[唯一模块总表维护合同](#spark-module-progress)更新对应模块和原 owner 的实现/验证状态。当前首先准备 M1 合同取证及 M2 首个 Join 后聚合切片的精确范围；工作计划中的后续能力是既定迁移目标的排布，不自动扩大下一批实现范围。

**时间估计限制：** 当前没有稳定的“完整主干批次/工作日”实测，远期依赖也未展开到可独立验收批次，故不给虚假的远期批次/日期/人日区间。近期已记录原估1–2批、实际1批及未验证边界；到下个五批复核或任一模块里程碑，按实际闭合合同/批次耗时核定或修订区间，再判断能否给时间窗口。远期目前只给关键路径和缺证项，不据此报告总进度百分比；这是待补估计，不能表述成已完成工作量评估。新增必要依赖/批准适配/暂缓细节分类、原估计与实际偏差、余量调整及原因只在本节和原owner同步，不另开台账；历史报告不重跑。

### 近期独立工作包与滚动推进

2026-11-26 mapper/split 输入域的共用规格转换与覆盖证明模块已写入：原 native reader 与 compiler 共用四种 source specs 的半开区间；compiler 捕获并复核 mapper 基数，普通 reducer replay 消费二维覆盖证明，Join 配对证明原语已有源码。完整 Task 重放／实际 Join 资格签发／registry 恢复仍未接通，不宣称 mapper/split 已支持，见[唯一 owner](../reference/spark-aqe.md#native-source-replan-graph)。用户要求该模块收尾推送后停下；未编译、测试或独立 review。

2026-11-26 source AQE 新计算/普通 Hash 后缀图的生产调用已以 `194c2f4d0` 接到共用 candidate compiler / prefix / read replay / prepared registry；原 Coordinator 在 Worker 准入后复核 source 输入，沿原图/输出/NativeJob 安装及回执采用 source PP/LP，见[唯一 owner](../reference/spark-aqe.md#native-source-replan-graph)。共享实际 Exchange 的 cut 见证按节点身份唯一收集，消费分支的 read 路径保持独立；一般 ReusedExchange 叶子仍不在 native 准备域。这是实现接线，未编译、测试或独立 review；旧 PG/网络报告只对应旧 SHA。源创建点两次缓存选择已写入不同 cut 的完整 PP 准入/安装回执；未提交缓存 Stage 仍须实际 context 和 registry 身份认证，拒绝保原 producer，失效/关闭释放待决对象。剩余 mapper/split 及特殊属性输入域与本次缓存交接运行验收，并待集中维护旧断言、验证接受/拒绝/恢复/取消和生命周期，不能据本次路径替换宣称完整 AQE 已闭合。

2026-11-26 `65f6dde65` 已发布 main：零 map Hash source 交接源码已写入：冻结空 Task 域与真实空选中摘要认证、source/standalone 共用 typed-null 完成，以及原 native 数字 DTO 适配；见[唯一 owner](../reference/spark-aqe.md#native-zero-map-shuffle)。保原 Stage/Attempt/输出权威和完整 reducer 区间安装门禁；未编译/测试/review，T29 待验收。

2026-11-26 `22bf012cd` 已发布 main：普通 Hash DAG 根结果交接源码已写入：application 显式入口以真实 RDD/EP 图准入，直接 Join 等已有 native 根无需附加 grouped Final；复用原 Stage/Result driver、保守拒绝与恢复见证，保留专用入口限制，见[原 owner](../reference/spark-aqe.md#native-hash-dag-stage-handoff)。不新增 Task/wire/调度权威，默认开关不变；未编译/测试/review，T29 待验收。

2026-11-26 `d93685498` 已发布 main：已绑定整数生成源的 Range 域包源码已写入：固定整数参数/strict NULL 与原 signed 基数、PG 闭区间到 Range 的 BigInt 边界、INT64 极端终点的原 LocalRelation/Union 交接，以及实际 Session 叶子并行度预算供给；见[唯一 owner](../reference/planning-kernel.md#bound-integer-range-input)。无 ordinality/非零步长为当前资格，通用 Generator 的按需错误与 ProjectSet 等仍留原清单；未编译/测试/review。

2026-11-26 已核对下一完整模块：ranking Window 的真实 child 图输入域，入口/LP、QueryExecution、RDD、Region 与 EP Narrow 证明仍共同限 fixed-source/专用候选；方案见[唯一 owner](../reference/rdd-core.md#native-general-window-input)。需覆盖 Join/聚合满足既有 Hash 时不另增 Shuffle；普通直接保留键可复用已有 output_lineage/递归桶与完整块覆盖事实，但 Window binding 与其 consumer 仍待同包改造。输入合同扩展范围仍待确认；未改产品代码或启动编译/测试/review。

2026-11-26 `508b6b268` 已发布 main：已绑定 VALUES 输入包源码已写入：真实入口传受控 native owner，递归 occurrence/字段隔离、PG 声明类型与空字段作用域、原 inline evaluator→LocalRelation 集合生命周期接线；见[唯一 owner](../reference/planning-kernel.md#bound-values-input)。沿已有 LocalTableScan/RDD/Task，不扩 PG 解析/推断、Task 协议或生成器；未编译/测试/review。

2026-11-26 `9c11bb909` 已发布 main：普通 Hash DAG Stage 完整包源码已写入：真实分支/shared-cut 身份、原遍历顺序的兄弟准入回执、native 反序 gate 的保守前缀交接，以及按实际 EP 父域/根前沿认证的历史与 Result 恢复；见[唯一 owner](../reference/spark-aqe.md#native-hash-dag-stage-handoff)。保持原创建/调度/输出权威，联合 Join 读域优化仍可整体拒绝；T29 待集中验收，未编译/测试/review。

2026-11-26 `8c7c31fb2` 已发布 main：PartitionPruningRDD 依赖生命周期包源码已写入：移除子类重复强 dependency，按原快照完成 split/父 iterator 交接，使原 checkpoint lineage 截断可释放旧父图；见[唯一 owner](../reference/rdd-core.md#partition-pruning-lineage)。不开放 native Job checkpoint/cache；未编译/测试/review。

2026-11-26 `f0973773b` 已发布 main：Range writer 完整 Region 收尾包源码已写入：路由移到窄融合后，同步核完整输出/分区与零 map 一 reducer 声明；见[唯一 owner](../reference/rdd-core.md#native-range-writer-finalization)。保原实际 Stage 数及多输出资格，不增物化；未编译/测试/review。

2026-11-26 `ef2f8d4c7` 已发布 main：通用查询结果 Range 输入包源码已写入：真实 child 多 Stage 准备 Job、原 captures、Task101/102 sample/map 与封装内输入证明同步接线；详见[唯一 owner](../reference/rdd-core.md#native-general-range-input)。只交付源码，未编译/测试/review。

2026-11-26 `63b34fc2a` 已发布 main：绑定后终端输出作用域、可选切片及纯 GROUP BY 入口沿真实 LP/原 key-only 与空边界 consumer 接通，见[唯一 owner](../reference/planning-kernel.md#bound-terminal-output-scope)。不扩 PG 解析，通用 Join/分组结果的 Range/fallback 资格仍待推进；未编译/测试/review。

2026-11-26 `c0c37e391` 已发布 main：V2列统计到LP/CBO的完整交接源码已写入：可选列/直方图报告、原raw relation fallback、统一实际属性映射及固定来源已证事实producer；见[唯一 owner](../reference/optimizer-statistics.md#catalyst-v2-source-statistics)。保未知/字节单位和原缓存/AQE失效，不补扫描、不切策略开关；未编译/测试/review。

2026-11-26 `e76dd1977` 已发布 main：PG 已绑定布尔条件树适配源码已写入：复用原平衡二元谓词、多元连接预算及作用域，接固定NOT/不等/NULL-safe否定与Analyzer事实检查；见[唯一 owner](../reference/planning-kernel.md#bound-predicate-adaptation)。不修改前端解析或放宽叶子/算术政策；未编译/测试/review，旧n-ary拒绝断言未改。

2026-11-26 `08a673511` 已发布 main：DISTINCT 集合降低与 NULL-safe Join 键槽源码已写入：整数 Intersect/Except 经原 semi/anti/Distinct 规则，统一 Planner/AQE default 与实际 Project 键槽，保原算法选择/分布和公开身份；见[唯一 owner](../reference/spark-plan.md#native-null-safe-set-keys)。不扩 ALL/前端解析或 wire；未编译/测试/review。

2026-11-26 `415752440` 已发布 main：PG 已绑定 Cast 的分析/优化交接源码已写入：移除 Analyzer 独有的 BIGINT→INTEGER 准入表，复用原 native 类型级绑定和实际编译核验，保持过期事实与字段作用域拒绝；见[唯一 owner](../reference/catalyst-expressions.md#bound-cast-admission)。不新增类型推导或全局重绑阶段；未编译/测试/review。

2026-11-26 `245cecd47` 已发布 main：key-only SortAggregate 阶段接缝已写入：真实排序包装/OneToOne/partition proof 共用原 Final 校验，区分 LocalKeys/GlobalKeys 与合并 Complete，完整多键顺序仍由原 native core→输出 Sort 承担；见[唯一 owner](../reference/spark-plan.md#native-key-only-sort-aggregate)。不改变默认 Hash→Sort 开关、不造假状态；本包未编译/测试/review。

2026-11-26 `c2fe7cc1b` 已发布 main：DISTINCT→原 key-only 分组链已写入：原不可排除 Replace Operators 降低、两个 read check、Session/AggUtils→LocalKeys/GlobalKeys；公开结果裁剪仍保完整去重域，见[唯一 owner](../reference/spark-plan.md#native-key-only-distinct)。无假 COUNT 或新状态权威；Hash/Single 与整数键资格之外仍明确拒绝，本包未编译/测试/review。

2026-11-26 `61b9a06e0` 已发布 main：PG 已绑定多查询块结构包已写入：按 query 边递归、每次 occurrence 独立字段/聚合/窗口作用域，集合按 PG 目标类型对齐并映射原节点；详见[绑定块 owner](../reference/planning-kernel.md#bound-query-block-ingress)。物化/相关子查询仍要求各自 owner，Distinct/Intersect/Except 结构不等于已接完整 read/backend 资格；本包未编译/测试/review。

2026-11-26 `a5d422be7` 已发布 main：已绑定 Aggregate 输入/输出作用域包已写入：沿原 child output 接 Join/Filter 子树、有序普通分组元组及聚合后 HAVING 槽位，两个 read check 共用真实 COUNT 资格；详见[唯一 owner](../reference/catalyst-catalog.md#bound-count-input-output-scope)。未扩前端解析或类型/函数家族，本包未编译/测试/review。

2026-11-26 `032955593` 已发布 main：UnaryMinusResolver 与 ConditionalExpressionResolver 的完整源流程及父分派已写入，见[原 owner](../reference/catalyst-rules.md#single-pass-specialized-type-resolvers)。保专用有序列表、ANSI 快照和原 TypeCoercionResolver 两遍/时区流程；真实 provider/native binder 仍待装配，本包未编译/测试/review。

2026-11-26 `93126dbb5` 已发布 main：TimezoneAwareExpressionResolver/TypeCoercionResolver 源流程及 ExpressionResolver/native Cast-struct 接线已写入，见[原 owner](../reference/catalyst-rules.md#single-pass-expression-type-flow)。保两遍有序转换、child 身份和 tags/环境边界；默认转换策略与广域 native 资格仍待闭合，本包未编译/测试/review。

2026-11-26 源码提交 `8861d7183` 已推送 main：Resolver inline table/子查询列别名/Global-LocalLimit 分派、完整 LimitExpressionResolver、Project Star 及 Guard/Validator 配套已按固定源写入，见[原 owner](../reference/catalyst-rules.md#resolver-operator-dispatch)。复用原 native 求值，不改生产输入资格；完整表达式 binder/目录/真实组合仍待闭合，本包未编译/测试/review。

2026-11-26 源码提交 `a2ccc2468` 已推送 main：UnionResolver 完整分支 scope/mapping、源两层去重、pairwise widening/Cast 与外层身份合并已写入并接原 Resolver，见[原 owner](../reference/catalyst-rules.md#union-resolver)。native wider 策略与实际 SQL/Worker 组合未验收；本包未编译/测试/review。

2026-11-26 源码提交 `9b64f1f4e` 已推送 main：single-pass ViewResolver 完整模块与 Resolver 来源栈/View 分派、Guard、视图列及 SchemaBinding Validator 配套已按固定源写入，见[原 owner](../reference/catalyst-catalog.md#single-pass-view-resolver)。保同一 Resolver/metadata/CTE 与 context/config 恢复；captured native 服务和生产 View 构造未闭合，本包未编译/测试/review。

2026-11-26 源码提交 `b1b094633` 已推送 main：ColumnResolutionHelper 定向列/star 递归及视图/零基 ordinal 输出映射已按固定源写入，见[原 owner](../reference/catalyst-rules.md#column-resolution-directed)。保 matched/filtered、深度合并与歧义，生产输入/捕获配置资格未开放；本包未编译/测试/review。

2026-11-26 源码提交 `a7ed8b81f` 已推送 main：ViewResolution 的 captured AnalysisContext/SQLConf、深度与 eager CheckAnalysis 及必要 metadata/config helper 已按固定源写入，ResolveRelations 对目录返回 View 接同一 Analyzer 两个原 callback，见[原 owner](../reference/catalyst-catalog.md#view-resolution)。生产 View 构造、预先输入树的未解析 View 与 per-view native 配置资格仍未开放；本轮只写代码，未编译/测试/review。

2026-11-26 普通 ResolveReferences 的 Star 消费组已按固定源码写入并以 `6113df586` 推送 main：COUNT 资格、STRUCT/ARRAY/IN、Aggregate/Unpivot、原 trailing-comma helper 与 NameScope 展开，见[原 owner](../reference/catalyst-rules.md#resolve-references-star)。复用已有聚合引用解析器，源未定义 hash/Regex 类留原 owner；永久函数装载依赖整组外部目录，继续记录而不阻塞普通查询主干。本轮只写代码，未编译/测试/review；已有空 Star 的旧 unsupported 测试断言待后续批量更新。

2026-11-26 SQLFunction/UserDefinedFunction 元数据完整 companion、CatalogFunction/资源三类与 UTF-16 分块/重组、函数体两种源简化已按固定源码写入并以 `5405d2f9f` 推送 main，见[原 owner](../reference/catalyst-catalog.md#sql-function-catalog)。Parser/DDL renderer 为调用期 native 适配，具体 provider、永久函数 loader 与真实目录往返仍未闭合；本轮只写代码，未编译/测试/review。

2026-11-26 ResolveFunctions 整组命令/TVF/TABLE/Generator 分支及必要 Star、命令结果描述依赖已按固定源码写入并以 `33a71796a` 推送 main，见[原 owner](../reference/catalyst-rules.md#resolve-functions-tvf-routing)。保原目录权威、配置与作用域，永久函数 loader/生产 provider/UDTF Task 仍未闭合；本轮只写代码，未编译/测试/review。

2026-11-26 未解析 TVF/输出别名节点及多态 UDTF 元数据解析分支已按固定源写入并以 `f939b8c48` 推送 main；ResolveSubquery/ExtractGenerator 接入源 TVF case，ResolveFunctions 接别名 Project 与确定 schema 的 PythonUDTF 构造，见[原 owner](../reference/catalyst-rules.md#unresolved-tvf-analysis)。完整 TVF 查找与 TABLE Lateral scope/分区索引传播仍未闭合；本轮只写代码，未编译/测试/review。

2026-11-26 TableFunctionRegistry/Simple/Empty 三类、克隆与 SessionCatalog builtin/temp table 查找核心已按固定源写入并以 `47eb3acfc` 推送 main，Scalar/table resolve 复用原 helper 和 AnalysisContext，见[原 owner](../reference/catalyst-catalog.md#table-function-registry)。原生 provider/内置人口与 TVF/多态解析尚未接通，不把元数据基础算作SQL可运行。本轮不编译/测试/review。

2026-11-26 TABLE 参数表达式全文件、稳定分区别名/索引、分区/排序/选列/STRUCT LP blueprint 及 AnalyzeResult 属性合并已按固定源写入并以 `6b432276c` 推送 main，ResolveSubquery 加入原分支，见[原 owner](../reference/catalyst-rules.md#function-table-argument)。不替代 TVF 注册/多态 analyze/完整绑定与 UDTF 原生执行；这些仍未接通。本轮不编译/测试/review。

2026-11-26 qualified scalar Eval 已接原 NativeNarrow RDD/Task 编译并以 `5f8c1470d` 推送 main，保原物理身份及父域/分区合同，参数列→函数链→公开输出均由 DuckDB 投影计算，见[原 owner](../reference/spark-plan.md#native-scalar-eval)。普通表达式编译不放行未提取 UDF；Named 映射/非实际 eager binding 明确拒绝，UDTF 原生执行仍未接。未编译/测试/review，未取得 PG/多 Worker 或 volatile/异常运行证据。

2026-11-26 PythonEvals 四分支、四类 Batch/Arrow scalar/UDTF 物理描述及函数链/具名参数/偏移布局已按固定源写入并以 `2f73830f0` 推送 main；SparkPlanner 在V2扫描前装配策略，execute 沿原 typed RDD 边界，见[原 owner](../reference/spark-plan.md#python-evals)。scalar 原生 provider/Task lowering 已接续，未运行验收；UDTF 原生执行未接。本轮不编译/测试/review。

2026-11-26 已解析 PythonUDTF/索引与分析元数据描述、Batch/Arrow UDTF 逻辑节点及 ExtractPythonUDTFs 整规则已按固定源写入并以 `7dee5a741` 推送 main；Extract Python UDFs Once 批次现装入全部11条规则，退出旧 read-profile 限制，见[原 owner](../reference/optimizer-framework.md#python-udtf-extraction)。函数身份保公共访问/具体族，复用既有 Generator/UDTF 校验边界。多态/TABLE 分析、原生 provider 及物理计算未接。本轮不编译/测试/review。

2026-11-26 通用 ExtractPythonUDFs 整规则、Batch/Arrow 逻辑 Eval 节点及直接 Limit/谓词下推接缝已按固定源写入并以 `a39feca97` 推送 main，保 evalType 分组、确定性去重、递归提取和输出裁剪，见[原 owner](../reference/optimizer-framework.md#python-scalar-udf-extraction)。Arrow UDT 分类插件与物理执行未接，UDTF 源码已接续，完整 Once 批次已装配。本轮不编译/测试/review。

2026-11-26 ExtractPythonUDFFromAggregate 与 ExtractGroupingPythonUDFFromAggregate 两个完整规则已按固定源写入并以 `4808efc96` 推送 main，保聚合前后提取、canonical grouping 复用、输出身份与 hint；按源接在 Join 提取/笛卡尔积检查之后，见[原 owner](../reference/optimizer-framework.md#python-aggregate-extraction)。通用 UDF 源码已接续；UDTF 源码已接续；实际执行未闭合。本轮不编译/测试/review。

2026-11-26 PythonUDF scalar 表达式依赖及 ExtractPythonUDFFromJoinCondition 整规则已按固定源写入并以 `fdd03b566` 推送 main，保跨侧判定、AND/OR、非 InnerLike 拒绝与后继笛卡尔积检查，见[原 owner](../reference/optimizer-framework.md#python-join-condition-extraction)。原生函数复用既有描述符；Aggregate/Grouping 源码已接续；通用 UDF/UDTF 源码已接续；物理执行未闭合。本轮不编译/测试/review。

2026-11-26 MergeScalarSubqueries 整规则、临时引用、缓存/递归合并/CTE 两遍改写已按固定源写入并以 `894462702` 推送 main，原 Once 批次装入源两条规则，见[原 owner](../reference/optimizer-framework.md#scalar-subquery-merging)。复用既有 native struct 绑定，聚合实现分类未获资格不假定 Sort；实际分类 provider/collection 未验收。本轮不编译/测试/review。

2026-11-26 InjectRuntimeFilter 的完整选侧/提取/阈值/去重/计数/子查询规则及 typed 配置源码 `b14551173` 已推送main，原 FixedPoint(1) 批次装入真实规则，见[原 owner](../reference/optimizer-framework.md#runtime-filter-injection)。实际 DuckDB hash/Bloom backend 未装，保合法原计划；不以历史 Native SEMI 结果代替本批证明。本轮不编译/测试/review。

2026-11-26 PushVariantIntoScan 的元信息、请求映射与改写整模块及 VariantGet/路径 AST 配套源码 `569fed59f` 已推送main，完整 early-scan 八规则按源无条件组装，见[原 owner](../reference/spark-plan.md#variant-scan-pushdown)。配置保默认关闭；真实 reader/default/path host 未装，不登记生产 variant 扫描闭合。本轮不编译/测试/review。

V2ScanRelationPushDown 保留七阶段扫描规划。V1 扫描包装及旧过滤翻译已移除。聚合绑定、部分下推和残余过滤的支持范围见[扫描规则](../reference/spark-plan.md#v2-scan-pushdown-driver)。

2026-11-26 全量 V2 扫描下推先沿依赖完成 connector 聚合表达式整包及可选聚合下推角色，源码 `e39e76977` 已推送main，见[原 owner](../reference/catalyst-expressions.md#v2-connector-aggregates)。原生计算职责不变；实际 AST 转换、AVG 改写与七阶段 driver 继续按固定源推进，本轮不编译/测试/review。

2026-11-26 row-level runtime group filtering 整规则和 typed SQLConf 源码 `a8d83dcb9` 已推送main，PartitionPruning batch 按源顺序接入，见[原 owner](../reference/spark-aqe.md#row-level-runtime-group-filtering)。仅生成/优化真实逻辑子查询；物化、scan callback 与生产 DML 未据此闭合。本轮不编译/测试/review。

2026-11-26 group-based row-level extractor 与整条扫描规划源码 `c4421b6a5` 已推送main，见[原 owner](../reference/spark-plan.md#group-based-row-level-scan)。UPDATE 共享 Scan、MERGE 已计算过滤消除按固定源翻译；真实 DML/provider 未接，本轮不编译/测试/review。

2026-11-26 PushDownUtils 与七个可选下推角色源码 `31ca0303b` 已推送main，见[原 owner](../reference/spark-plan.md#v2-push-down-utils)。过滤残留/列身份与部分下推合同已翻译，真实 provider 和通用 V2 扫描组装仍待后续；本轮不编译/测试/review。

2026-11-26 静态文件分区裁剪及索引依赖源码 `9340fb52b` 已推送main，索引/缓存/路径与分区元信息依赖按[原owner](../reference/spark-plan.md#static-file-partition-pruning)成包，主线程补齐并行额度中断后的规则/统计接缝；真实provider未装，本轮只写代码，不编译/测试/review。

2026-11-26 V2Writes源码 `b36cdf512` 已随 `c18ca05e1` 推送main，五个batch分支和metadata-delete整规则按[写准备owner](../reference/spark-plan.md#v2-batch-write-preparation)接入同一模型/转换器；微批分支与实际write/Task/commit未迁，未编译/测试/review。

2026-11-26 V2 batch/row-level源码 `d8c23004c` 已随 `c18ca05e1` 推送main，LP、写builder/投影/能力与纯引用解析按[模型owner](../reference/spark-plan.md#v2-batch-write-model)成包，保源作用域；实际DML/Task/commit未接，不编译/测试/review。

2026-11-26 V2 公共predicate源码 `4aff562e1` 已随 `c18ca05e1` 推送main，转换框架与当前typed AST模式、字段归一/分区拆分沿[表达式owner](../reference/catalyst-expressions.md#v2-expression-builder)接入，缺生产节点与策略域明确未迁；不编译/测试/review。

2026-11-26 元信息查询规则与具体DuckDB目录常量物化源码 `233a4774e` 已推送 main，沿[原owner](../reference/optimizer-framework.md#metadata-only-query)成包，保固定源默认关闭；真实Hive目录provider/时区资格缺口明确，本轮只写代码，未编译/测试/review。

2026-11-26 嵌套字段裁剪/SelectedField/ProjectionOverSchema源码 `b95eb6526` 已推送 main，按[固定 owner](../reference/spark-plan.md#nested-schema-pruning)成包接入实际文件关系与ElementAt；未安装真实文件投影provider，本轮只写代码，未编译/测试/review。

2026-11-26 ElementAt 源AST与原生编译 `d64e43317` 已推送 main，按[表达式 owner](../reference/catalyst-expressions.md#element-at-native)接入，支持 SchemaPruning 的正式依赖；常量nullable精度与类型策略缺口单列，本包未编译/测试/review。

2026-11-26 DPP 逻辑插入/清理及必要 Hive/lineage 源码 `67aa426be` 已推送 main，沿[DPP owner](../reference/spark-aqe.md#logical-partition-pruning)成包；默认优化器其余依赖与生产DPP后端仍未闭合，只写代码，未编译/测试/review。

2026-11-26 V1 文件关系/目录元信息与统计基础源码 `f5326c28d` 已推送 main，沿[文件关系 owner](../reference/spark-plan.md#v1-file-relation)成包，作为 SchemaPruning/DPP 共同依赖；未安装真实文件枚举/原生过滤 provider。本轮只写代码，不编译/测试/review。

2026-11-26 V2 写入分布/排序准备源码 `8ea4dde27` 已随 `3932e3802` 推送 main，按[固定 owner](../reference/spark-plan.md#v2-write-distribution-preparation)成包，resolved converter共享提取；实际类型provider与V2写运行时仍未安装。本轮仅写代码，未编译/测试/review。

2026-11-26 V2 扫描分区/排序报告规则与必要表达式源码已随 `9f0e3be7f` 推送 main，沿[报告属性 owner](../reference/spark-plan.md#v2-scan-reported-properties)接入，不启用未支持的 BatchScan/SPJ 属性执行；仍只写代码，未编译/测试/review。

原 Spark 文件写入命令、写入准备与任务执行路径已移除。正式表写入沿用 TableOutput，详见[写入边界](../reference/spark-plan.md#v1-file-writes)。

2026-11-26 完整 SQL 缓存生命周期源码包已集成：CacheManager/Builder/Relation/Serializer/Scan、策略、LP/PP 命令、AQE TableCache 与 Session 的职责和必要适配统一归[缓存 owner](../reference/spark-plan.md#sql-cache-lifecycle)，不在路线图重复机制全文。当前仅源码存在；生产持久化、跨 query 分区持有/输入与释放、Session clone、catalog/hint、count/tempview、path/FileIndex、columnstats 和全 partition Stage submit provider 全部尚缺，不能由已有 Shuffle/结果保留推导缓存可用。本包未新增 wire 或另选 Attempt/输出权威。依用户“只写代码”要求，本包未 build/test、未新增 tests、未 review，未验收，不登记通过或完成比例。完整源码包已本地 commit `17c440990`，pending publication，已随 `9e00f975e` push 到远端 main/发布；同一完整包及相关原 operator 卡在[进度总表](spark-tracker/index.html)同步，后续先沿原职责供给生产 provider。

2026-11-25 Command/完成结果/SQLMetrics/SQLExecution 源码批次：按固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 已落 CommandResult LP/PP、Executed/DataWriting/V2 成功 lazy 结果、QE ALL/NON_ROOT/SKIP/eager、SQLExecution ID/root/registry/配置与事件、Context 指标和 native 完成结果切片 RDD；必要适配及完整缺口归[原 owner](../reference/spark-plan.md#sql-command-execution)。源码及本轮接缝修正已随 `af15980ba` 推送远端 main，并保留同期聚合、Expand、AQE 改动。独立源码审查发现的 Task 写统计共享 driver 指标已修正并复核；此为静态证据，整批未验收。

用户最新指示为**只写代码，不编译或测试**，优先于此前集中验证计划。已停止正在运行的主工程构建，后续不启动环境准备、构建或测试，直到用户重新要求。先前工程检查成功仅覆盖其具名快照；首轮产品编译发现接缝错误后已作源码修正，第二轮由用户要求中止，不能写为编译通过或产品测试通过。原始回执保留于 `runs/dev-prepare/20261125-spark-command-batch-build-r3/report.json` 和 `runs/dev-prepare/20261125-spark-command-batch-build-r4/report.json`（后者 runner 记录 signal -15，实际原因为用户要求停止）；最终 Decimal/JSON factory 头声明修订未重新准备或验证。按完整缓存模块及其依赖继续源码翻译，不围绕验证/环境逐缺口迭代。

真实 SparkPlan `runJob` collector、iterator 分区调度及 take/tail 源探测算法仍缺；完成结果 RDD 未获现有 NativeBatchPlanningRDD/Union 消费资格，全命令 Union 分类不等于其 collect 可运行。生产 listener bus、具体命令/provider、完整 PG 链与默认 Session/缓存等继续依赖后续模块，不因本批骨架补齐而关闭。进度卡见[原总表](spark-tracker/index.html)，本批按完整源码包维护一张卡，原 CommandResult/Executed/DataWriting 卡同步实现与未验证状态。

2026-11-25 当前推进以本节固定源码模块顺序和最新用户指示为准。主线程拥有公共接口与集成，独立完整模块可交给 agent；此前单一迁移分支/不再续派的工作方式已被本轮授权替代。源码已发布、局部运行和最终集成分别判断；原默认切换与旧链退役门槛保持，不能将分段证据拼成当前全仓通过。

当前关键路径：[Local Shuffle Read](../reference/spark-aqe.md#local-shuffle-read-translation)已翻译原规则及实际计数 native 适配，未默认安装、未编译测试。[Shuffle 分区合并链](../reference/spark-aqe.md#aqe-shuffle-coalescing-translation)已翻译规则/属性/数值路径和阶段优化校验，默认规则组与实际 native RDD 尚未安装、未编译测试。[AdaptiveSparkPlanExec 阶段创建递归](../reference/spark-aqe.md#adaptive-stage-creation-translation)已实现现有 Shuffle/Broadcast 分支，保留必需抽象依赖，未默认安装、未编译测试；TableCache/完整阶段规则、事件重规划仍待继续。AQEOptimizer 与 DynamicJoinSelection 已按固定源组装真实规则批次，未编译测试、未接默认重规划；范围及后续依赖见[AQE optimizer owner](../reference/spark-aqe.md#aqe-optimizer-translation)。Result action 公共合同及本切片已批准，原生读的 Result factory/共享 controller ID 基础接线已实现，尚未编译测试，实际职责和适配边界见[AQE owner](../reference/spark-aqe.md#default-result-action-factory-proposal)。保持单 owner 规划访问与 DuckDB Task 并发；完整 Stage 就绪创建顺序、AQE 事件重规划、共享缓存与图回链仍待后续实现，既有 Result driver 的局部证据不能认证本包新接口。

| 模块组 / 当前负责人 | 已有必要合同与证据边界 | 当前推进 / 关闭条件 |
|---|---|---|
| Tree/heap / 主线程 | 实际Member/Borrow/Root、官方cppgc、typed-view frame缓存已接；原heap/collector/owner/failure五项已集中通过，缓存固定快照独立审查无finding | 保单owner和原根表权威；最终整图/长期cache与真实消费者同快照验收仍开放 |
| Expression/native定义 / 主线程 | compiler/ingress、native资格、实际Literal/函数/聚合/失败cause迁移已交；生产源码已构建链接 | 原9个已识别混合Expr/LP原TU中，比较/Boolean/条件三包f2c320fb6/dda99419c/4e9be879b已独立提交；collector4b700fcf0的`runs/test-runner/20261125-planning-graph-conditional-rules-r1/report.json`三项集中构建与原场景运行均通过。常量折叠及NULL两组be0a3b0c1/7dde768df/3bf0770bf已完整迁移提交，Connection/计数/fresh-copy与源批次显式接线；7de3bc648修复两处夹具配套后，collector4d317c68c的`runs/test-runner/20261125-planning-graph-null-constant-r2/report.json`三项集中构建与原场景均通过。Cast/Concat/IN三原夹具已迁移并提交，collector aa4d86be5 的 `runs/test-runner/20261125-planning-graph-cast-concat-in-r2/report.json` 三项集中构建与原场景执行通过。r1为Concat children视图比较编译遗漏、零测试执行，38d3b4a3d保持原Borrow序列断言修复。已识别9个混合TU均有各自证据，但完整静态注册核对另发现Constraints/OperationPatterns及native Scan/Range/Local/Unary/Limit/Sort/Union/Expand/Aggregate/Shuffle/Window等仍有旧图构造消费者；InSet命中为合法原生LiteralValueSet共享身份，现已核对无需迁移，不能宣称全注册族闭合；HintInfo等原生元数据shared_ptr本身不是缺陷 |
| QueryPlan/LP/Analyzer/Optimizer / 主线程 | native Analyzer/Optimizer三入口、Reorder/Collapse/Simplify、CBO/Join下推、NonJoin/CombineFilters已在各具名collector制品通过；原规则资格/关闭/身份与真实Task合同保留 | 本轮UnionProjection、CombineUnions、ColumnPruning、NestedAliasing四包已独立提交；首轮四项构建成功，三通过、CombineUnions因两临时keys容器区间失败；899294abd修为一次快照，collector52f37a1d3的`runs/test-runner/20261125-planning-graph-union-columns-r2/report.json`聚焦复验通过；三项复用a839e60a7的r1报告，不称全仓同快照通过。Foldable/Constraints/Prune/DISTINCT四原TU已完整迁移并独立提交；collector73f433a7b的relation-rules-r2四项构建通过、前三项实际通过；DISTINCT触发filter临时optional引用失效，a2562ae07改持实际Borrow值后collector5a13399ac的relation-rules-r3原完整场景通过。实际报告位于collector `runs/test-runner/20261125-planning-graph-relation-rules-r{2,3}/report.json`。保原断言、真实Task/批次和Partial/Final交接，Connection闭包捕获已显式化；原owner同步，不称全注册族通过 |
| PP/QE/RDD生产交接 / 主线程 | core/view、原RDD→EP、managed Future outcome/publication及observer已接；原NativeRead/AQE交接通过；Join编译键/condition寿命修复后原JoinRDD与完整native Join场景通过 | 正式PG spark-read原场景整项通过，含0A000拒绝后继续读；仍不认证无hint PG Join、完整AQE控制器或全恢复域。新修复独立审查未进行，不以作者自检冒充 |
| Rule/Planner/deferred/config / 主线程 | 持久closure/iterator/sequence/lazy、查询SQLConf与实际Planner消费者已接，前述下推/列域夹具沿真实Planner/Task运行 | 剩余注册族迁移、必要配置/失败/GC边界与最终固定快照验收，不能用部分具名成功覆盖全族 |

各组已经实现的对象合同、旧图消费者和未覆盖域由上表及原 owner 维护；实现、构建、运行、独立审查和最终集成分别记录状态。未归档的构建/测试报告不作为路线图依赖，也不复制其它 worktree 的历史报告来填补验证缺口。

下一核心里程碑：先将新发现旧图消费者与真实CMake/runner注册逐项对应，按表达式/LP与物理/native消费者组成完整迁移包，再固定全受影响注册族集中验收，最后处理主分支集成与审查状态。表达式/约束及首组原生/LP消费者已通过各自具名验证；近期仍含分布属性、剩余原生算子与Shuffle/RDD消费者组的实现及集中验证/缺陷修复批次；静态命中20个DuckDB测试TU含合法原生元数据，尚非20个确认缺陷，也未覆盖其他测试目录，不能据此估算总完成时间。普通完整包本地commit并更新原owner；不新开代理、不推送。

原27模块进度总表仍保留各完整域缺口，不因上述隔离集成或heap单项通过升级模块状态。Reorder/Rand/Object、generic容器归一及其它策略资格继续按原表达式/Optimizer owner维护，不要求先填齐非阻塞策略才推进主干。

### 依赖推进与最终退出

继续按固定清单的依赖推进：树/身份/QueryPlan/RuleExecutor → LP/语义与分析 → 默认优化与统计/CBO → Planner/PP/分布与准备 → QueryExecution/AQE → 必要 RDD/Stage/Task 与生产接缝；有独立且真实前置已满足的分支可以推进，不能用自定义 fixture 跨过默认组装和全局生命周期门槛。当前 Stage 节点合同的下一步仍是既定 DAGScheduler 登记/正常及终态清理；未改变架构方向或既有完整范围。

原生 Task/PG/Scan/表写及现有 runtime 适配从永久接口阶段持续接入，不全部拖到最后；历史模块布局不约束必要重构，但用户工作、固定来源、Attempt/输出/提交权威仍须保护。最终必须是一个全局规划权威，完整迁移验收与旧链退役不能由本表某行或局部 SQL 成功替代。Git 推送、独立 nightly/多机/生产专项仍遵从原授权。

<a id="spark-cutover"></a>
### 单一规划入口与版本切换

此前已删除独立 DuckDB 全局规划入口及其选择配置。[Master 现行读入口](develop-execute.md#exec-11)在固定来源后优先尝试单表片段，兼容规划仍承接未接纳的查询与写入输入。绑定、校验或运行失败按原查询报告，不切换到另一套规划链重跑。DuckDB 继续承担计算语义绑定和 Task 内局部优化、执行。

输入、绑定环境和实现版本固定到查询。不同版本查询并存不共享可变原生对象；协议按实际版本与能力校验。二进制回滚沿部署合同处理新查询接纳、在途查询排空及版本兼容，正在执行的查询不原地切换实现。其余 Spark 模块移植与验证范围见[收敛工作计划](#spark-chain-convergence-plan)。

### 验证计划

每个增量先完成源码、文档和环境预检，迭代只运行直接受影响的聚焦场景；最终制品运行一次去重后的范围匹配回归。全局入口切换影响无法局部界定时，对最终切换制品完整回归一次。nightly、真实多机及性能专项按各自明确授权，不随设计或发布自动触发。

结果 oracle 使用固定 DuckDB 和已登记 PG 兼容语义，Spark 只在语义相同的场景作为结果对照；结构/规则验证直接采用固定上游反例。本地快照测试不能替代双 Worker、公开 PG 和故障验收。复用现有 analysis、physical_contract、native_physical_pipeline、optimizer、scheduler 与 PG 场景前先核对实际 runner 注册和断言；新规则/LP 专项通过同一 runner 注册，不凭拟定名称声称已经可运行。

本次整图切换的最终C++集合须覆盖实际注册且受共同构造/持有/访问合同影响的Catalyst/Spark UT与IT、heap/failure/owner/request、native settings/read与所有被改动的RDD执行分支，不能只保最初主干下限或因旧夹具未迁移删测试名。固定4ca75c34的核心家族注册为322项，仅作选择基线而非完成数；最终按当前实际注册展开精确名称与原资源/timeout。正式PG另行使用原 `--tests pg_resident --case spark-read`，不能混入其它tests，也不能用native-default替代该Spark入口；原300秒、resource_2、双Worker及实际SQLExecutionRDD/袋/schema/分片断言保留。范围闭合、固定源码并补齐正式prepare回执后，统一运行一次C++受影响集合及一次独立PG case；其余模块后续实现继续在隔离工作区，不污染受验快照。

阶段报告分别给出代码范围、上游依据、静态/聚焦/集成/集群证据及实际报告。环境失败与产品失败分开，验收有缺口不宣布默认切换，历史证据不能拼成最终制品通过。

## 跨模块设计契约的待闭合项

以下只列跨模块方向与前置决策，具体问题及证据归所属文档；不把缺少统一合同直接认定为已复现缺陷，也不预选新运行时、调度器或恢复机制。先沿各责任文档完善交接及失败语义，再讨论必要实现。

| 方向 | 前置决策与验收条件 | 责任入口 |
|---|---|---|
| 来源版本与读取持有 | 内表读取作用域、版本过期和持久文件 GC 已接入；读取收尾的生产组合证据缺口由 owner 保留，旧未知持有、外部 cleaner 与广泛 orphan 扫描按原边界处理 | [元信息生命周期](../design/managed-tables.md#自动释放的目标与尚未闭合处) |
| 分层计划与能力交接 | 先确定跨层需求汇总、能力声明粒度及路由/降级合同，再验证匹配与拒绝；已有准入不等于自动混部路由 | [计划能力交接](../design/data-description.md#计划执行与交付能力的交接) |
| AQE 多对象安装 | 准备异常的调度围栏已接入；实际安装步骤、已有发送/回调的失败与排空验证由 owner 维护，更强原子安装需独立决策 | [master 激活契约](../design/master.md#aqe-激活异常与独立快照契约) |
| 跨层资源与等待 | 先闭合各所有者的预算与等待关系，再做压力及取消验收；局部限额不证明整条等待图的活性 | [Worker 资源关系](../design/worker.md#跨层资源获取与等待关系) |
| 可信身份与配置演进 | 先确定身份核验者、撤权及配置变更生效边界；不受信任部署或滚动混部另行设计认证与协商 | [frontend](../design/frontend.md)、[传输契约](../reference/protocols/transport.md)、[成员协议](../reference/protocols/cluster.md) |

具体源码事实、问题状态及证据缺口只在责任入口维护，本表不形成第二份问题库存。

<a id="type-semantics-stages"></a>
## 类型、计算语义与扩展的渐进顺序

目标契约见[标准设计](../design/README.md#type-computation-contract)，差异决策见[迁移评估](../reference/type-semantics-differences.md#semantic-baseline-migration)。后续先审计现有接入，再决定兼容收敛与新增能力；当前支持范围由[能力矩阵](capabilities.md)维护。

已接入类型与暂缓边界见[类型系统详细设计](../design/types.md)。剩余类型按无损存储、PG表示、递归Schema/字典等依赖暂缓；下表是未来实施依赖，不是继续执行的任务清单。

| 顺序 | 范围与依赖 | 验收条件 |
|---|---|---|
| 1：审计现有接入 | 从当前19种公共类型与函数白名单出发，核对固定DuckDB源码、PG绑定/折叠、公共推导、Catalog/格式/协议及Worker；盘点重复规则 | 每项标明当前行为、采用基准、兼容例外/待决定、源码/复现和影响路径；不能仅列类型名；本阶段不顺带切换结果 |
| 2：收敛类型和表达式 | 先决定阶段1暴露的兼容行为，沿公共构造/校验统一类型能力、共同类型、CAST、结果/状态和函数属性；PG在必要编译点准确接入 | 常量/列/参数、Simple/Extended、两种Describe及文本/二进制结果一致；NULL/空、精度边界、错误和版本拒绝；新规则不静默重解释旧计划 |
| 3：分布式键和状态 | 依赖统一类型/表达式；审计Join/GroupBy/Distinct/Sort/Shuffle，固定键域、Hash和聚合状态 | 单Task与多分区、Hash/Broadcast/Gather/AQE、混合类型CAST、NaN/正负零/NULL、空输入及重试恢复；浮点按明确标准，记录与单机逐位一致的边界 |
| 4：一个真实新增能力 | 对本能力完成前3阶段涉及的源码/契约核对后，按业务需求选择一个类型或函数；优先原生能力，其次组合/函数扩展，接口不足才评估源码扩展 | 来源/Catalog→PG→公共计划/wire→master→Worker→结果/写入→重放闭环；逐操作/格式声明能力；新类型若无PG协议映射则不开放 |
| 5：注册与UDF | 依赖统一函数契约；先内置注册收敛，再安全SQL UDF、静态原生C++标量及UDAF | 命名空间/权限/替换失效、精确签名、NULL/错误/取消、状态与副作用、Worker实现摘要、持久重放；UDAF另证稳定状态及merge；不预冻结动态插件ABI |
| 6：按需方言和运行时扩展 | 有真实需求后再选额外语法、动态库或其他语言 | 前端规范化后计划语义明确，缓存/上下文不串用；依赖、环境、隔离和升级另有证据，不产生旁路规划/调度 |

<a id="优化器的当前依赖顺序"></a>
## 优化器的后续依赖

现有实现与运行边界由[优化器框架](../reference/optimizer-framework.md)维护，规则名称与默认值由[开关手册](../guides/deployment/cluster.md#优化开关使用手册)维护。策略采用以固定上游源码与现有实现缺口为依据，不维护已完成实验的实施顺序。

| 方向 | 前置条件与验收边界 |
|---|---|
| 表达式安全与更多 RBO | 明确确定性、可折叠性、NULL/失败和共享求值位置；只对有查询收益依据的规则补齐，预算或错误不能产生半成品 |
| CBO 候选与成本校准 | 使用能证明的预计/实际映射，分开行数、逻辑字节、文件字节；未知宽度、CPU/I/O 或 Hash 内存不能编造权重，缺项保守回退 |
| Join 搜索覆盖 | 依赖可比较成本、连接约束、中间列需求及状态保留；按真实多表查询选择 bushy/星型等增量，保留预算、确定性平局和无完整候选回退 |
| AQE 三策略的效果闭环 | 依赖有效选中物化、generation/Attempt、查询内存修订和未派发域；记录候选前后任务/分区/字节，现有优先级与成本竞赛分开验证 |
| AQE 空传播、本地读取等新策略 | 分别证明空输入语义、位置/段映射、分布要求及失效处理，不将本地文件读取快路径当成已有 AQE 本地读规划 |

共同信息与安全前提先于依赖它们的策略；不要求全部 RBO 完成后才推进 CBO/AQE。直方图、大规模搜索、新分布式 Join 与通用运行时重规划仍需独立范围和证据。以上方向没有隐含排期或实施授权。

<a id="master-shared-duckdb"></a>
## Master 规划共享实例的后续边界

现行合同与已实现范围由[共享规划实例](../reference/planning-kernel.md#master-共享规划实例)维护，不在路线图重复已完成清单。更强的实例级自动恢复、逐 SQL 不同内核优化器规则与长期容量压力验证按实际需求另定范围，没有新增排期或实施授权。

<a id="worker-fixed-shares"></a>
## Worker 单实例固定份额待办

需求、当前源码依据及差距由 [Worker 设计第 5.2 节](../design/worker.md#52-单实例-task-固定份额目标尚未实现)维护。共享单实例与独立 Task 连接已实现；本节待办仅指单实例内不可借用的 Task 固定份额，尚未实现。DuckDB 内部改造方式尚未设计，以下清单按依赖列出后续工作，不预定接口、补丁或交付日期。

- [ ] 明确公共状态、共享缓存与外围开销的预算归属，确定执行资源池与每份额度的可报告口径。
- [ ] 在固定 DuckDB 源码上补齐实际执行并发、内存分配/释放和 spill 归属的调用链与上游测试审计，列明无法计费或约束的路径；再形成内部方案并讨论核心机制和依赖构建变化。
- [ ] 明确 Worker 份额领取、计算/辅助连接共同归属、失败/取消释放，以及资源更新与模式切换的生效契约；保留 master 已有预留和未知 Attempt 占用语义。
- [ ] 方案确定后实施 DuckDB 约束与 Worker 接入，区分历史 fixed、新策略和不具备该能力的制品，不能仅靠配置名声明支持。
- [ ] 按 [Worker 验收边界](../design/worker.md#56-验证边界)完成真实资源约束验证：单 Task 不借额、先重后轻的到达顺序、满槽并发与超额接纳、辅助连接合并计费、OOM/spill 耗尽及取消后其他 Task 继续执行；证明资源退出后才复用份额。
- [ ] 验证通过后更新使用指南、能力状态与证据范围；分别报告线程并发、DuckDB 管理内存、进程 RSS 和外围资源，未验证项不作隔离承诺。

## Shuffle 元数据规模

按生产分区数 M、消费分区数 R 和并发查询数测量元数据峰值，再决定规则型消费描述、公共字段压缩及临时展开的优化顺序。前提是保持计划/AQE 输入域、Attempt 身份、去重及读取排空语义，不能把逻辑 M×R 直接视为每层完整对象副本。当前成本分析归[Shuffle 设计](../design/execution/shuffle.md#元数据规模与压缩边界)，RSS、容量和 wire 压缩须分别验收。

## 写入数据交接的后续依赖


## 剩余清理项

| 项目 | 处理条件与优先级 |
|---|---|
| 旧测试形状/诊断断言 | 与当前物理计划和实现核对后，按语义/结构不变量重写；保留错误检测能力。先补有效验收依据，优先于继续删除小接口 |
| inventory 等测试文本适配、测试专用诊断格式函数 | 后续可逐项改用类型化 fixture；无真实消费者后删除 |
| RemoteFile fallback/镜像字段 | 删除前先决定现有输入副本读取合同、旧请求的拒绝或迁移方式，沿 codec、OutputTracker、ShuffleReader 及故障测试核验，不按当前生产者不生成就视为无消费者 |
| 旧 Catalog 与 S3/Iceberg 回执 | 持久数据兼容与回收安全问题。Catalog/TM 持久回执与恢复由事务层负责；删除前需明确存量、迁移和回退窗口，不能按运行时临时文件处理 |

## 进入实施

按用户确认的完整行为范围实施，具体方法见[工作约定](../../AGENTS.md)和[测试规则](../testing/README.md)。方向、依赖或验收条件变化时维护相应摘要；Spark迁移模块总表另按[收尾维护合同](#spark-module-progress)事件触发更新，活动问题详情仍只维护在其唯一正文。


### 本地收尾与恢复边界

当前模块状态和未闭合条件以[唯一模块进度总表](#唯一模块进度总表)及各行 owner 为准。源码接入、局部测试、真实 PG/Worker 交接和最终整合验收分别判断，历史增量结果不能拼成当前制品完整通过。复现先经[测试入口](../testing/runner.md)预览，再按[选择规则](../testing/README.md#1-选择规则)选择受影响合同；本表列出的测试名是定位入口，不表示此次重新运行。

<a id="native-result-job-account-handoff"></a>
### 历史交接与分段验证证据（2026-11-24）

原交接提交为 `968b637c`，后续行为、故障与剩余能力统一维护在[Native Result Job owner](../reference/spark-scheduler.md#native-result-job-handoff)。历史停止、恢复和分段验证记录由 Git 追溯，不在路线图重复累计通过数或引用未交付报告。完整 application/mapJob、多 Job 宿主、Worker metrics 与完整 AQE 图寿命是否闭合，须按 owner 的当前合同及验收范围判断，不能由一次交接或局部运行推导。
