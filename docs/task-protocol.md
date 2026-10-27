# 任务与结果协议 v1 / v2 / v3 / v4 / v5

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](design/README.md)为准，不据本文旧实现另定架构。

本文描述本地文件协议。网络封装、远端对象与重试规则见 [网络执行说明](network.md)。

Coordinator 写任务描述，Worker 读取描述并执行；成功后提交数据和结果清单。公共协议位于 `include/cspark/protocol/task.hpp` 与 `src/protocol/task.cpp`；执行入口位于 `include/cspark/worker/task_execution.hpp` 与 `src/worker/task_execution.cpp`。远程任务契约见 `protocol/remote_task.hpp`，不包含 master 调度状态或 Worker 服务实现。

## 类型化计算任务 v2

M02 新增 `CSPARK_TASK 2` 与 `operation local_plan`；旧 SQL 任务仍按 v1 读写。v2 不携带计算 SQL、旧左右输入边界或全局分区规则，而携带：

- `local_plan`：经 `std::quoted` 封装的 `CSPARK_LOCAL_PLAN 1/2/3/4/5/6/7/8/9/10/11`，v2 增加 Sort 的表达式/方向/NULL 顺序及 Limit 的可选 count/offset，v1 字节布局保留；包含带 Schema 的输入端口、类型化算子树和多个声明输出根。字段绑定使用子输入序号及稳定字段 ID。
- `input_ports`：每个端口对应平面传输输入列表的精确索引；索引必须完整覆盖且不重叠。不同输入索引可以显式引用同一固定来源以保留袋语义，不按路径去重；索引本身不能重复分配。空端口只有一个 `empty` 标记。
- `output_ports`：端口 ID、Single/Hash 布局、独立桶数、Single 输出分区以及 Hash 键的稳定字段 ID。每个布局独立，不能以 Worker 槽位或旧 `partition_count` 代替。
- `inputs` 与 `output_directory`：沿用固定文件/对象、大小及独占输出目录规则。计算图与端口契约不携带生产 Attempt 的选择状态。

`CSPARK_RESULT 2` 的每条 `output` 比 v1 多一个前导端口 ID，随后为分区、路径、行数、字节数。本地文件名为 `port-P-part-B.parquet`；网络对象为 `<attempt-key>-port-P-part-B`。`validate_result_layout` 统一用于本地验收、Coordinator 远程验收和 Attempt 检查点恢复；局部计划中的必需输出必须进入本次派发契约，未请求的可选输出可省略；此次派发声明的所有输出端口及全部布局桶均须完整，不接受不同端口/Attempt 的拼接。

Worker 在临时目录中执行全部输出根，再发布一份完整清单及整个目录；后一个根失败会删除此前产生的全部候选输出，不产生成功清单。WorkerServer 仅在所有对象登记成功后返回 succeeded；查询释放按完整 Attempt 前缀清理所有端口。Task v2 / Result v2 不与 v1 操作混用，未知版本在执行前拒绝；v1 资料仍走原有恢复路径。Worker inventory 的 `task_protocol=4` 表示支持 Task v1/v2/v3/v4，新 master 集群准入要求 4，旧 Worker 须升级。远程封装支持 v1–v7，托管节点能力须为 Remote 7。

## 内存契约与兼容计算

正常 Task 的计算契约是 `local_plan`、`input_ports` 和 `output_ports`；输入定位、Task/Attempt 身份及输出目录与计算分开。历史 SQL、左右输入边界、单 Schema、分区键和旧分区参数集中在 `TaskSpec::legacy`（`LegacyTaskComputation`）。正常片段要求该载荷为空；其中分区数 2 是旧内存默认值，不参与正常端口布局。非默认旧分区数或非零旧输出分区也会拒绝，避免编码时静默丢弃。

Worker 的 `fragment_execution.cpp` 仅接收局部计划、绑定输入和端口布局，不接收旧算子枚举或 SQL 载荷。`legacy_task_execution.cpp` 处理 v1 SQL 兼容任务及历史 WriteTable；`task_execution.cpp` 统一管理输入准备、取消、临时目录、完整 Manifest 和原子目录发布。调度器继续按任务身份及依赖工作。

历史任务契约整理不改变 Task/Result/Remote 当时的线格式或能力版本。本轮 LocalPlan v2 扩展须使用匹配的 frontend/master/worker，未验证混合版本滚动升级；全局 Sort/Limit 在保存 ExecutionPlan 中也须处于单 Task Stage。当前已接入独立表输出目的地，见下节；历史任务继续按原版本解码。实现和验证见[本轮记录](work-items/task-computation-contract.md)。

LocalPlan v3 在每条 `aggregate KIND HAS_ARGUMENT` 后增加 `DISTINCT`（0/1），新 kind StddevSamp 追加到既有枚举末尾；v1/v2 不带该位且拒绝新 kind/模式。v3 包含既有 v2 Sort/Limit 字段。当前仅 Count(expression) 允许 distinct；StddevSamp 要求数值参数及可空 DOUBLE 输出。协议仍表达任务内完整聚合，partial/complete 分布选择由 master 承担。BoundPlan、Task、RemoteTask 和 ExecutionPlan 外层不另起版本，嵌套片段按自己的版本解码；需匹配的新 frontend/master/worker，旧读端拒绝 v3，未验证混合版本。恢复原样承接持久片段，不将新聚合按同名标量重新合并。见[本批记录](work-items/architecture-evolution.md#complete-aggregates)。

LocalPlan v4 沿用 v3 字段布局，新增 NestedLoopJoin node kind（两个输入、可选布尔 predicate、显式输出 expressions）和 Average aggregate kind（单数值参数、可空 DOUBLE 输出）。只有 v4 接纳这些 kind，v1–v3 原字节布局及语义保留。外层 Task/RemoteTask/BoundPlan/ExecutionPlan 不因嵌套版本另起格式；旧读端拒绝新 v4。持久图校验新 Join 右侧所有来源端口为完整 Broadcast，左侧具有非广播消费域；原有 Broadcast 完整块、分区覆盖与唯一消费证明仍生效。未验证混合版本滚动部署。见[本批记录](work-items/architecture-evolution.md#nested-loop-slice)。

LocalPlan v5 沿用 v4 字段布局，追加 LeftJoin、RightJoin、FullJoin、LeftAntiJoin、RightAntiJoin；v1–v4 拒绝新 kind 和 DATE±INTEGER 运算。匹配谓词使用原输入 Schema，外连接投影表达式使用按保留侧扩宽后的 Schema；Anti 表达式只可引用保留侧。LEFT/左 Anti 需完整右 Broadcast 和非广播左归属；RIGHT/FULL/右 Anti 需完整双 Gather、一个 Task，持久图也重验。外层 Task/RemoteTask/ExecutionPlan/BoundPlan 不另起版本，发布/有效 Attempt 权威不变；需配套 frontend/master/worker，未验证混合部署。私有 PG 描述的 post_predicate 不进入服务间协议，而转为独立 Filter。见[本批记录](work-items/architecture-evolution.md#outer-join-slice)。

## 表输出任务 v4 与结果 v3

正常表写仍执行 LocalPlan；`TaskSpec::table_output` 单独保存结果端口及目标 Schema，不携带计算 SQL。Worker 以目标字段 ID 写 Parquet，并以目标可空性和精度验收候选批次；片段中的字段映射保留真实推导可空性。每 Task 一个 Single 文件，保留原端口与分区编号，不要求所有任务分区号为零。计算与文件发布共用现有 Attempt 流程。

表任务编码 `CSPARK_TASK 4`，在 operation 后保存 `table_output PORT` 与 `table_schema`；输入均保存 range 标记，支持合法源范围。其结果编码 `CSPARK_RESULT 3`，增加 `table_output 1` 并保留端口输出格式。验收必须同时匹配身份、计算方式、输出用途及完整布局，普通数据清单不能替代表输出清单。普通数据任务/结果继续使用旧版本，不自动升级编码；历史 WriteTable v1 继续读取。

Worker 通告 Task 4 / Remote 7；托管集群拒绝旧 Task 3 能力，不能把表输出降级为普通数据重提。Remote 封装和原表发布目标协议不变。表输出不取得普通查询结果租约，也不能成为下游 Exchange 输入。

Task 成功只表示候选文件完整；Coordinator 的 execute_table 成功表示选中输出已持久交接；QueryService 在表适配确认提交之后才报告写入成功。已经发布的交接可以核对和读取，resume_table 仅用于未完成执行，不重跑已发布任务。实现、Spark 对照及本轮验证见[表输出与完成契约](work-items/output-completion-contract.md)。

## Parquet 范围任务 v3

广播来源证明由外层 Remote v7 承载，不改变 Task v3 的行号范围语义，见下节。

存在范围输入的 `local_plan` 任务写为 `CSPARK_TASK 3`。结构沿用 v2，每条 input/object/empty 后追加 `range 0`，或 `range 1 BEGIN END`。范围是单文件从 0 开始的半开行号区间，必须满足 `0 <= BEGIN < END <= INT64_MAX`；空输入及旧 SQL 操作不得携带范围。无范围任务保持 v1/v2 编码；Result 格式不变。未知版本在执行前拒绝，不能忽略范围后读取完整文件。

Worker 使用固定 DuckDB v1.4.3 `read_parquet(file_row_number=true)`，在源关系上施加范围过滤，再投影原声明列移除辅助行号。多个范围/完整文件输入使用保留袋语义的 Union 合并；每文件使用各自范围，不能把局部行号当作多文件全局行号。行号过滤利用固定版本的 Parquet 行组统计裁剪，保守统计可能额外读取边界组，实际 I/O 仍待验证。取消、完整输出发布及失败恢复沿用原任务机制。

Worker 本地构造 DuckDB 原生逻辑树并通过 PendingQuery 流式执行；输出用同一共享实例中的独立临时表连接承接批次，仍共享实例线程、内存和 spill 预算。输入及输出 Schema 的非空和 DECIMAL 精度约束检查不依赖生成计算 SQL。局部表达式支持显式类型的 Coalesce，用于最终 COUNT 的空输入归零；安全加宽转换可保留在片段内，可能溢出的转换/运算须先形成输出验收边界。Hash 布局分桶和 Parquet COPY 是输出适配，仍沿用固定 DuckDB v1.4.3 Hash 语义。表提交不属于此操作。

默认 Stage/Task 主路径、PG 双来源入口及默认便利构造器均已迁移到类型化计划。完整交付范围与最终验证见 [M02 交付](work-items/M02-result.md)，开发历史见 [实施进度](work-items/M02-progress.md)。后文 SQL 算子及取模布局描述仅属于 v1 显式兼容路径。

## 广播来源证明：Remote v7

Master 从任务 Broadcast 读取端口取得输入索引，并从唯一有效输出 Tracker 取得对应完整块 SHA256。非空 `RemoteTask::broadcast_inputs` 写为 Remote v7：沿用 v5 的来源分类、publication 标记和 registration（允许为空），末尾追加 `broadcast_inputs N` 及 N 条 `INDEX "sha256"`。该版本只用于 LocalPlan 的完整 Exchange 文件，拒绝 URI/empty/range、非 Exchange 来源、非法或重复索引和非法摘要；native_write 仍使用原 v6，不与广播输入混用。无广播证明的任务保持原 v1–v6 编码，读取继续支持这些旧版本。

Worker 下载后核对完整块字节和 SHA256，再计为成功逻辑输入；不符按输入索引报告 FetchFailed。恢复除原来源检查外，还核对已标记索引属于保存计划中的 Broadcast 端口，且摘要等于其原选中生产回执。旧请求没有此标记则保持普通下载，不据此获得复用资格。

新 Worker inventory 声明 remote_protocol=7，托管集群准入要求 Task 4 / Remote 7；旧节点须升级。Worker 已在该显式证明上接入查询内完整 payload 复用，同块并发归并、容量及关闭清理见[集群说明](cluster.md)。未标记的旧请求仍按普通输入下载。新代码未编译、未运行验证。

## v1 任务描述

以下是局部聚合的完整示例；输入大小需要与实际文件匹配：

```text
CSPARK_TASK 1
query "query-001"
stage 0
task 0
attempt 0
operation partial_sum
sql "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input GROUP BY user_id"
output_directory "/data/query-001/stage-0-task-0-attempt-0"
partition_rule user_id_modulo_null_zero
partition_count 2
output_partition 0
inputs 1
input "/data/orders-a.parquet" 8192
```

- `query/stage/task/attempt` 标识一次执行。不同 attempt 使用独立输出目录，Coordinator 必须明确选择其中一次。
- `operation` 为 `partial_sum`、`final_sum`、`partition_rows` 或 `inner_join`，同时规定输入和输出结构。
- `sql` 是 Coordinator 生成的本地 SQL，读取任务视图 `input`。Worker 执行描述中的 SQL，不再自行决定聚合 SQL。
- `partial_sum` 要求输入含 `user_id BIGINT, amount BIGINT`；输出必须为 `user_id BIGINT, partial_sum DECIMAL(38,0)`。
- `final_sum` 输入必须为 `user_id BIGINT, partial_sum DECIMAL(38,0)`；输出必须为 `user_id BIGINT, total DECIMAL(38,0)`。
- `partition_count` 范围为 1–10000。局部聚合按 `((user_id % N)+N)%N` 分区，NULL 归 0；每个分区都生成文件，包括空分区。最终聚合只生成 `output_partition` 指定的一个输出，编号必须小于 N。
- `input` 后依次是文件绝对路径、字节数。Worker 执行前检查存在性和大小。Reduce 输入由 Coordinator 从选中的 Map 清单中逐分区提取。

格式按固定字段顺序解析，字符串采用 C++ `std::quoted` 双引号规则，双引号和反斜杠用反斜杠转义，支持路径空格与 SQL 换行。路径必须是规范化绝对路径。读取器拒绝未知版本、未知操作/分区规则、截断、非法数字和尾随字段。不是 JSON，不支持注释。

## 成功结果清单

```text
CSPARK_RESULT 1
query "query-001"
stage 0
task 0
attempt 0
operation partial_sum
status succeeded
outputs 2
output 0 "/data/query-001/stage-0-task-0-attempt-0/part-0.parquet" 1200 18432
output 1 "/data/query-001/stage-0-task-0-attempt-0/part-1.parquet" 1100 17280
```

每个 `output` 依次记录分区编号、文件绝对路径、实际输出行数及字节数。空分区行数为 0，Parquet 文件大小仍非 0。文件名由 Worker 生成；下游采用清单中的路径，不按目录内容推断输入。

## 提交与验收

1. Worker 检查任务和输入，在 `<output_directory>.tmp` 中执行并写文件。
2. 校验 SQL 输出结构，记录各分区行数和文件大小；关闭 DuckDB 后写入成功清单。
3. 重命名整个目录为 `output_directory`，数据与清单一起可见。已存在的输出或临时目录会阻止重复执行该尝试。
4. Coordinator 等待子进程成功退出，再从下发任务指定的目录读取 `manifest.txt`。
5. 验收检查四级身份和操作、分区数量/编号、重复分区/文件、文件所属目录、存在性及大小。
6. Coordinator 只将选中的清单用于下游任务；同一逻辑生产任务不能同时选中两个尝试。最终合并也读取 Reduce 清单。

Worker 捕获到的任务异常以退出码 **20** 和标准错误报告，清理本次创建的临时输出，不提交成功清单；已有成功目录和其他调用创建的临时目录不会删除。当前没有失败清单。进程收到信号或以未知非零码退出时，Coordinator 会有限重试；正常退出但结果验收失败时，直接结束阶段。

## 状态与尝试选择

`LocalScheduler` 为每个逻辑任务保留状态、初始描述、尝试列表及最终选中的清单。每次尝试记录实际描述、状态、失败类别和原因。

```text
pending → running → succeeded
                  → pending → running → succeeded
                  → failed
```

可重试故障且未达到上限时回到 pending。每个阶段先收割本轮进程，再重跑尚未成功的任务；已成功任务不重跑。默认上限为三次总尝试，`LocalScheduler(executable, max_attempts)` 可配置，`max_attempts=1` 表示关闭重试。

新尝试保持原查询、阶段、任务、SQL、输入及分区规则，仅递增 attempt 并使用新的输出目录。任务文件也按新尝试编号保存。选中结果必须同时满足进程成功退出和清单验收通过；提交成功目录后被信号杀死的尝试仍视为失败，允许新尝试重新计算。

错误分类如下：

| 观察结果 | 处理 |
| --- | --- |
| 信号终止，或非 0/20 的进程退出码 | 在尝试上限内重试 |
| Worker 返回 20 | 任务错误，直接失败 |
| 退出 0，但结果清单缺失或非法 | 协议/结果错误，直接失败 |
| 启动进程返回 EAGAIN / ENOMEM | 在尝试上限内重试 |
| 其他启动错误、任务文件写入失败 | 直接失败 |

Worker 捕获到的 SQL、输入、文件系统、内存等异常当前统一按任务错误处理，不从错误文本推断可重试性。阶段中任一任务不可重试或耗尽次数后，不再启动后续重试；已启动进程会被收割。异常退出调度函数时，尚未收割的子进程由清理器终止并回收。

## v1 本地协议边界（网络能力另述）

这是单 Coordinator、可信本地文件系统上的协议；SQL 与路径来自 Coordinator。源文件和已提交输出在查询期间必须保持不变。字节数检查不能识别同大小内容变化；行数由 Worker 记录，验收不重新扫描全部文件。没有超时检测、上游阶段重算、内容校验和、跨机器传输、持久化选择日志、并发提交仲裁或断电恢复保证。成功目录重命名要求同一文件系统。

## Join 扩展

v1 增加 `partition_rows`、`inner_join` 操作；旧 SUM 描述格式不变，旧 Worker 会拒绝新操作，Join 部署需统一升级。

- `partition_rows` 读取 `input` 中的 `user_id BIGINT, amount BIGINT`，原样输出这两列，按现有规范化模规则输出所有分区（包括零行分区），不预聚合。
- `inner_join` 在 `output_partition` 后、`inputs` 前必须有 `left_input_count N`。前 N 个输入组成 `left_input`，其余组成 `right_input`；要求 `0 < N < inputs.size()`。其他操作不得设置此边界。
- Join 两个视图均严格为 `user_id BIGINT, amount BIGINT`；输出严格为 `user_id BIGINT, left_amount BIGINT, right_amount BIGINT`。每个 Join 任务只提交 `output_partition` 对应文件。
- Coordinator 将左侧各源分区放在右侧之前，两侧使用相同分区规则及分区数；重试保持该顺序。普通等值语义下 NULL 键不相等，重复键产生所有匹配组合。

网络包装内的远端文件顺序与任务输入顺序一致，Worker 下载后只替换路径，不改变左右边界。

## 通用 ScanProject 结构约束

v1 增加 `scan_project` 操作；旧 Worker 会明确拒绝未知操作，需要统一升级。该任务的 `output_partition` 后追加 `input_schema N`、N 行 `column` 和 `output_schema M`、M 行 `column`，再接原有 `inputs`。每列格式为：

```text
column 10 "label" 3 0 0 1
```

字段依次是列 ID、引用名称、类型编号（0=BIGINT、1=DECIMAL、2=BOOLEAN、3=VARCHAR）、精度、标度、nullable（0/1）。列 ID 非零且 Schema 内唯一，名称唯一；DECIMAL 精度为 1..38、标度不超过精度，其余类型精度/标度必须为 0。空 Schema、重复列、无效类型与布尔值拒绝。旧操作不允许附带这些字段。

Worker 在执行局部 SQL 前检查完整输入 Schema，计算后检查输出 Schema，并验证所有声明 NOT NULL 列没有 NULL。通过后才写输出并原子发布任务目录。ScanProject 输出单个文件，不进行分区取模；Coordinator 按 Task/Attempt 区分多个标签为 0 的源任务结果。普通 SQL 投影与过滤在 Worker 完成，最终仅收集输出。

## 带结构的 HashProject

`hash_project` 使用 ScanProject 的输入/输出 Schema 字段，后面追加 `partition_key "列名"`。键必须存在于输出结构中，所有分区均生成文件（允许零行）；消费者仍通过选中生产任务及分区引用读取。规则名为 `duckdb_hash_1_4_3`，计算 `hash(key) % partition_count`，NULL 使用同一版本 DuckDB 的确定性 Hash。执行 Worker 必须使用 v1.4.3，否则拒绝任务；不承诺跨版本 Hash 稳定性。单个键的类型在阶段 Schema 中固定。

SQL 聚合使用 HashProject 计算局部值，发送 `__key` 和精确 DECIMAL(38,0) 中间值；下游 ScanProject 按键合并并直接输出用户声明的列名/类型。全局聚合使用内部 NULL 键，空输入的 COUNT 为 0、SUM 为 NULL。显式 legacy 聚合构造器仍保留原取模协议；默认聚合命令使用 Task v2 的独立 Hash Exchange。

## 通用双输入 Join

`join_project` 是显式结构操作，单任务输出一个分区。`output_partition` 后记录 `left_input_count`，随后为 `input_schema`、`output_schema`、`right_input_schema` 和 `inputs`。前 N 个文件属于左输入，其余属于右输入；两侧均不能为空。右结构仅允许在此操作出现。Worker 验证两侧名字、类型和 NOT NULL 数据约束，再执行局部 SQL。SQL 编译器为两侧各生成一个 HashProject 阶段，使用同版本 Hash 和同类型连接键；NULL 键由普通等值连接语义排除。旧 InnerJoin 协议保持原样。

## S3 对象输入

任务 v1 的输入条目新增 `object "s3://bucket/key"`，原有 `input "path" bytes` 不变。未知条目在旧读取器明确失败。对象输入要求显式 Schema、path 为空、bytes 为0，不允许同任务重复对象或 URI glob。网络封装对含对象的任务使用 CSPARK_REMOTE 2，每条输入以 object 或 file 区分；object 不携带 Worker/Coordinator 下载地址，URI 只来自内嵌 TaskSpec。纯文件任务继续使用远程 v1。混用对象与网络文件的任务可表达，Worker 只下载 file 条目。凭据及端点配置均为进程环境，不通过协议下发。

## 显式空源

输入条目 `empty` 表示基于声明 Schema 的零行源。它只能单独用于 ScanProject/HashProject，不能携带文件路径、URI或字节数。网络封装使用 v2 的 empty 标记，不携带下载引用；Worker 直接构造零行视图。零条 input 仍然无效，以免将缺失输入静默当成空表。旧读取器拒绝未知标记。


## BroadcastRows

新增 `broadcast_rows` 操作，使用显式输入/输出 Schema，执行局部 SELECT 后发布单个 partition 0 文件，允许类型化 empty 输入。复用 Task/Attempt、结果清单和普通下载/重试机制。旧 Worker 会拒绝未知操作，需统一升级。计划校验仅允许它跨分区连接到 JoinProject 右侧，左侧和普通 ScanProject 依赖仍要求分区匹配；不能用广播操作绕过任意消费者的分区契约。

## Worker 输出元数据确认

Worker 命令 20 使用现有会话请求框架（18 已保留为通用进程信息，19 为资源配置），payload 为预期的完整 ResultManifest 文本；成功响应为 `CSPARK_OUTPUT_HASHES 1 N`，随后按 Manifest 输出顺序返回 N 个 quoted SHA-256。Worker 只接受本 incarnation 下已成功且 Manifest 完全相同的 Attempt，检查本地文件长度并计算摘要；输出缺失或已退役返回 unavailable。该调用不传输文件内容。Master 与 Worker 需同时升级。

Coordinator 正常选中及恢复均只保存 Worker 位置与摘要，中间输入不设置 Master fallback；Worker 直接读取生产者，丢失由既有 DAG lineage 重算。最终结果汇总使用独立 final-input 暂存，不进入中间输出位置登记。

分区倾斜的复制侧 SkewBuild 同样允许显式摘要标记：master 从物理读取端口派生索引，恢复核对该索引确为 Broadcast 或 SkewBuild，并仍逐块核对原选中回执摘要。Worker 接到的都是完整 Exchange 文件，沿 v7 原校验/缓存路径读取，不解释控制侧 SkewProbe/SkewBuild 枚举；这些枚举只存在于保存的物理执行计划 v6。该扩展没有提高 Task/Remote wire 版本。

物理 v7 的 SkewPairLeft/SkewPairRight 也可逐块获得 v7 Remote 摘要标记。因为配对拆分可能复制任一侧，master 在两种端口都绑定当前选中块摘要，恢复逐索引/回执重验；Worker 仍只接完整 Exchange 文件和原 Task/Remote wire，不解释新的控制侧读取角色。

## Worker 预取计时 v4

命令 14 的 CSPARK_WORKER_TIMINGS 4 保持 v3 字段顺序与 CPU 字段，明确 source/exchange/unknown_fetch_ns 是各输入取得耗时的累计值；至多四个预取线程并行，因此分类之和可以超过 input_fetch_ns 的外层墙钟时间。新客户端允许分类总量不超过四倍外层时间，乘法饱和并以减法检查总量；总阶段时间仍遵守原不重叠约束。v1/v2/v3 继续按原串行分类关系读取，不将旧版本重新解释为并行计时。该指标含等待读取额度与校验，不代表网络独占耗时或 CPU 时间。

## Worker 流水计时 v5

命令 14 当前输出 CSPARK_WORKER_TIMINGS 5，字段及顺序保持 v4。逐行片段可在文件取得期间执行：分类 source/exchange/unknown_fetch_ns 仍累计各输入的实际取得耗时，包含额度等待与校验；input_fetch_ns 计未被消费计算隐藏的等待，task_execute_ns 扣除该等待，外层 input/execute/publication 继续满足总时间不重叠约束。分类总量上限改为饱和的 `4 * (input_fetch_ns + task_execute_ns)`。客户端继续按 v1–v3 串行关系、v4 四倍 fetch 关系读取旧响应；不重新解释历史记录。版本升级需客户端与 Worker 同步交付。下载与执行重叠不等于文件内流式读取，不能从分类耗时相加推导网络时间或加速比。

标量扩展由 ExpressionKind::Scalar 的白名单 name 和类型化 children 表达，沿用现有表达式 wire 字段，旧枚举编号不变；不认识该 kind 的旧读取端明确拒绝。契约集中记录参数数量、语义类别、原生绑定及验收要求。SUBSTRING 和 LIKE 的参数可能引发执行错误，复用既有计算验收边界，完成检查后才允许发布输出，不新增 Stage/Attempt 状态。

LocalPlan v6 沿用 v5 字段布局，在既有 kind 末尾追加 Intersect/IntersectAll/Except/ExceptAll；v1–v5 拒绝这些节点，旧布局含义不变。元数必须为 2，两侧与输出 Schema 完全相等；无谓词/投影/聚合，Global 作用域。完整双 Gather 和单任务要求在 RDD/保存计划重验，不能以局部分桶或每分区去重代替全局集合。外层 BoundPlan/Task/Remote/ExecutionPlan 版本不变；不承诺旧 Worker 接受 v6 或混合滚动升级。见[本批验证](work-items/architecture-evolution.md#set-operations-slice)。

LocalPlan v7 沿用 v6 字段布局，追加 WindowAggregate；仅接无排序整分区 frame（不编码任意 frame）。单输入，expressions 为分区键，aggregates 为 SUM/COUNT/COUNT(*)/MIN/MAX，输出前缀与 child Schema 完全相等。窗口不可带谓词、sort/limit 或 distinct，未知/其他聚合拒绝；v1–v6 拒绝新 kind。Global 作用域先 Gather 单任务，RDD/持久执行计划重验完整域，外层 Task/BoundPlan/Remote/ExecutionPlan 版本与 Attempt 发布权威不变。不承诺混合版本部署，见[交付证据](work-items/architecture-evolution.md#whole-partition-window)。

LocalPlan v8 沿用 v7 布局和节点 kind；仅扩大 WindowAggregate 的合法 aggregates，允许 Average（原数值参数、可空 DOUBLE），并在既有 Scalar 表示中允许 abs（保留数值类型与 NULL）。v1–v7 拒绝窗口 AVG 与 ABS；普通 Aggregate 中原 Average 不改变。新建 partial/merge 片段也必须保留嵌套 ABS 的版本。BoundPlan/Task/Remote/ExecutionPlan 外层版本、输入域、输出发布与恢复格式不变，不承诺混合版本部署。

LocalPlan v9 追加 WindowRank，沿原字段布局：一个 child，expressions 为分区键，sort_keys 含排名表达式、方向及 NULL 顺序；输出前缀等于 child Schema，末尾一个非空 BIGINT。无聚合/谓词/limit；空排序键表示所有输入同名次。v9 仅 Sort 与 WindowRank 可带 sort_keys；v10 允许聚合窗口携带排序要求。旧版本拒绝新 kind。Global 作用域先 Gather 单任务，RDD/保存计划重验完整输入与身份。PG runCondition 不进入服务间协议，而转公共 Filter；外层 Task/Remote/ExecutionPlan 及发布/恢复状态格式不变，不承诺混合部署。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，偏移/GROUPS/EXCLUDE 仍拒绝。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](design/README.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。混合排名/聚合的同一 spec、NTILE/PERCENT_RANK、偏移/GROUPS/EXCLUDE 仍拒绝；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集和子查询后续契约见下方 v12—v15，本段仅记录 v11 历史切片。

### 本轮 LocalPlan v12—v15

v12 GroupingSets 显式编码 grouping_sets 与 grouping_functions（集合和参数索引列表），旧版本布局不变；v12及以后每节点追加两组有界 grouping 列表，非分组节点必须为空。v13 ScalarSubquery 单输入完整 Gather，返回单个可空值并检查基数；v14 LeftSemiJoin 保留左行域，右完整 Broadcast；v15 LeftMarkJoin 保留左 Schema 前缀并追加可空 BOOLEAN，单列等号比较和右完整 Broadcast。新节点只在各自及后续版本准入，不改变旧枚举值。持久 Stage/Task 内片段保留自身 LocalPlan 版本；未验证混合版本滚动升级。

### LocalPlan v16 文本标量

v16 增加 UPPER、LENGTH/CHAR_LENGTH、OCTET_LENGTH、BTRIM/LTRIM/RTRIM、REPLACE、STRPOS、REVERSE、LEFT/RIGHT 白名单，无新增节点或 wire 字段。ScalarContract 声明最低版本；前端和 master 新建片段递归提升版本，旧于 v16 的片段拒绝这些表达式，ABS 仍要求 v8。长度和位置为可空 INTEGER、有检查的原生结果转换；所有本批函数严格传播 NULL。来源和公开 schema 不变，持久计划保留版本，未验证混合版本部署。

### LocalPlan v17 DISTINCT 聚合

无新增 wire 字段；v3 起已有 distinct 位，v17 允许在 SUM/AVG/MIN/MAX 上使用。COUNT DISTINCT 仍可用 v3；其他 DISTINCT 旧版本拒绝。CountStar/STDDEV_SAMP DISTINCT 拒绝；窗口 DISTINCT 继续拒绝。master 生成完整组新片段时必须保留 v17；supports_partial_merge 对任意 distinct 返回 false。新功能的持久计划编码/解码保留版本，不宣称混合节点版本兼容。

### LocalPlan v18 混合窗口

每节点在 v12 grouping 两组列表之后、sort/limit 之前编码 `rankings <count> <LocalNodeKind...>`；v1—v17 不读写此段。非空列表只准入 WindowAggregate/WindowRows/WindowRange，仍须有至少一个聚合，所有项只能是 WindowRank/WindowDenseRank/WindowRowNumber。schema 依次为完整 child 前缀、aggregates 结果、rankings 的非空 BIGINT 结果。错误版本、宽度、类型、NULL性、节点或枚举必须在分发前拒绝；旧枚举编号不变。相同排序/分区传给一个 native LogicalWindow；持久计划保留 v18，不宣称混合版本升级或真实崩溃恢复已验证。

### LocalPlan v19 ROWS 边界

v19 每节点在 rankings 后、sort/limit 前追加 `rows_frame <present> [<start> <end> <start_offset> <end_offset>]`。边界枚举0..4依次为 UnboundedPreceding/Preceding/CurrentRow/Following/UnboundedFollowing；偏移为0..INT64_MAX。未使用偏移必须0，start不可UnboundedFollowing、end不可UnboundedPreceding，跨边界类别逆序拒绝，同类偏移可形成空帧。只有 WindowRows 可携带，旧版本拒绝。未携带的旧 WindowRows 仍为无偏移累计帧。已有节点枚举/schema/Task封装不变，持久片段保留v19。

### LocalPlan v20 数值标量

新增FLOOR/CEIL/CEILING/TRUNC/SIGN/MOD标量白名单，`%`在adapter转为MOD；已有Scalar字段布局不变，v19及以前拒绝这些ScalarContract，master新片段保留最低版本20。NULL性由参数传播；结果类型由共享推导校验。TRUNC DECIMAL固定scale、MOD整数/DECIMAL计算参数的显式CAST与结果schema均须一致；错误类型/参数数量/隐式计算参数拒绝。已有v19 ROWS与v18排名布局继续保留。

### LocalPlan v21 SMALLINT

TypeKind末尾追加7=SmallInt，precision/scale必须0；既有0..6编号不变。LocalPlan v21开始允许其input/schema/嵌套expression及INTEGER字面kind的int16范围值；v20及以前拒绝。master在Partial/Merge新片段、Stage输入与adapter类型化表达式上保留版本。SavedPlan类型名smallint和通用Task/ResultDescriptor类型值7均接入，但没有新增混合版本协商；旧实现未知枚举应拒绝。行结果仍为既有通用文本帧，PG Portal可原生转为int2 binary。

### LocalPlan v22 REAL/FLOAT32

TypeKind追加8=Float（precision/scale为0），v22允许其输入/输出/嵌套表达式；旧版本拒绝。DoubleLiteral沿既有字段携带Float或Double结果类型，禁止把Float常量重建为Double。已有v19/v18节点布局保持；master片段、Stage叶、adapter均保留最低版本。SavedPlan名float，通用类型帧值8；旧端未知值拒绝，无混合部署保证。结果文本帧沿既有契约，Portal用PG float4函数转为4字节binary。

### LocalPlan v23 统计聚合

LocalAggregateKind追加7=VarianceSamp、8=VariancePop、9=StddevPop；字段布局不变，v22及以前拒绝新kind。StddevSamp=5及原有非DISTINCT版本边界不变，四种统计的单参数DISTINCT从v23准入。所有统计要求数值参数、nullable DOUBLE输出；不能scalar Partial/Merge。窗口允许新增kind但仍拒绝DISTINCT，其他窗口边界沿原版本。持久LocalPlan/Task、master新片段及PG adapter保留v23；不新增混合版本协商。

### LocalPlan v24 LocalTopK

LocalNodeKind追加28=LocalTopK，Partition作用域，v23及以前拒绝；沿既有sort_keys、limit字段，无新布局。恰一输入，schema保持，非空排序键及已验证表达式，固定K为0..INT64_MAX，offset必须0，不准额外predicate/expressions/aggregates。Sort/Limit原Global含义不变。Worker绑定原生LogicalOrder+LogicalLimit，Task和SavedPlan保留v24；候选不携带PG函数或SQL文本。混合版本部署仍未协商。

### LocalPlan v25 DATE 字段

新增ScalarContract date_extract（native date_part），两参数：固定VARCHAR文字或字面NULL、DATE；支持year/month/day/quarter/doy/dow/isodow/week/isoyear，结果nullable INTEGER，NULL性由参数传播。v24及以前拒绝，包括嵌套标量。保持原Scalar字段布局；非有限DATE为可失败求值，requires_acceptance=true。master新片段保留v25，Task/SavedPlan沿既有codec，无新函数OID或SQL文本进入协议。


### LocalPlan v26 NULL安全比较

新增白名单ScalarContract distinct_from，2参数，沿既有比较公共类型规则显式转换；结果BOOLEAN、nullable=false。v25及以前拒绝该标量，包括嵌套表达式。沿原Scalar wire字段，不更改节点枚举和Task/SavedPlan封装。Worker绑定原生COMPARE_DISTINCT_FROM；NOT组合表达IS NOT DISTINCT FROM。校验拒绝错误arity/type/nullability，普通Compare的NULL传播不变。


### LocalPlan v27 文本填充

lpad/rpad ScalarContract支持2/3参数：VARCHAR、INTEGER长度、可选VARCHAR填充，结果VARCHAR，NULL性为原参数OR。整数长度先显式检查转INTEGER；缺省填充为一个空格，wire仍保存2参数形式。v26及以前拒绝，包括嵌套标量；Scalar字段与Task/SavedPlan封装不变。Worker原生CASE适配空填充与过大长度错误，requires_acceptance=true。


### LocalPlan v28 NULLIF

新增固定ScalarContract null_if，2个可比较自有参数，结果第一参数类型且nullable=true，比较公共域沿既有精确数值规则。wire保留原始两参数类型，Worker按固定推导绑定向量内置比较，返回第一值；无代码指针/动态注册/新字段。v27及以前拒绝，包括嵌套表达式；Task/SavedPlan沿既有codec。requires_acceptance=true覆盖参数和公共比较域的检查转换错误。


### LocalPlan v29 GREATEST/LEAST

greatest/least固定ScalarContract支持1–10000参数（保留PG单参数形式）；显式转换到既有共同类型，结果nullable为所有参数nullable的AND。v28及以前拒绝，包括嵌套标量；原Scalar字段、Task/SavedPlan封装不变。requires_acceptance=true保留参数/有检查公共域转换错误。Worker沿既有原生FunctionBinder执行，不新增聚合或关系节点。


### LocalPlan v30 CONCAT_WS

concat_ws固定ScalarContract支持1–10000个VARCHAR参数，第一参数为分隔符，结果VARCHAR、nullable仅取第一参数。NULL内容跳过，空串保留；只有分隔符时Worker补typed NULL内容，wire不加参数。v29及以前拒绝，包括嵌套标量。Scalar/Task/SavedPlan封装不变，requires_acceptance=true；无数组/任意类型转文本/代码加载契约。managed PG部署另注册精确单参数兼容重载，非新的核心ABI。

NULL安全Join键优化不增加wire版本：v26规范not(distinct_from(两侧同型直接列))可由master沿现有Hash/Broadcast规划；保持完整谓词和Hash键字段ID，不把nullable键过滤成非NULL。Worker原生NOT DISTINCT条件，外连接分布策略/既有Exchange枚举不变。

安全计算Join键使用既有Project发布私有同型键字段，再沿现有Hash/Broadcast端口分布；完整原谓词的非键条件及公开输出Schema保留，无新wire字段/版本。私有字段不暴露为用户结果列，SavedPlan保存实际Project/稳定字段ID；可失败表达式不由此规则提前。

PG展示标签与内部字段名：重复SELECT标签不进入LocalPlan/结果流Schema；最终投影使用唯一内部名，Portal按原PG目标列表恢复客户端标签。已有字段ID、结果流描述比对与codec不变，独立BoundPlan仅保留内部名称。见标准设计duplicate-result-labels。

### LocalPlan v31 多参数COUNT

旧aggregate kind/argument/distinct段不变；v31在每个旧argument表达式（如有）之后编码`arguments <count>`，随后count个现有typed表达式。旧版无该段。向量非空仅允许Count、2—10000项、无旧argument，结果非NULL BIGINT；每参数校验类型/引用/最低版本。其他聚合、窗口、畸形/越界向量拒绝。CountStar及单参数仍使用旧optional字段。v31初次交付的多参数聚合完整组分发及保存计划保留v31；后续普通Count由master先降低为标量CASE再复用旧partial/merge，DISTINCT参数向量仍保持完整组，无wire变化。中间native row不是公共STRUCT，所有公开字段类型保持原样。

### LocalPlan v32 窗口多参数COUNT

沿用v31 `arguments`段，无新wire字段或枚举。WindowAggregate/WindowRows/WindowRange的Count参数向量须v32且符合v31 Count的类型/数量/引用规则；仍禁止窗口DISTINCT，结果BIGINT NOT NULL，child完整前缀保持。v31不因此放宽旧窗口门禁。GraphAdapter和master新造片段均保留最低32；窗口完整域/Gather证明、排序/帧规则沿原版本。v1—v31读取语义不变，混合版本滚动部署未验证。

### LocalPlan v33 双参数协方差

追加aggregate kind CovarianceSamp=10、CovariancePop=11；沿用v31 arguments段，必须恰好两个DOUBLE表达式，无旧optional argument，结果DOUBLE nullable。普通Aggregate/GroupingSets可DISTINCT，窗口禁止DISTINCT；v32及以前拒绝新kind，v1—v32布局不变。master新造片段传播最低33，任务/BoundPlan外层版本不变，保存计划保留嵌套版本。协方差不支持既有单标量partial/merge，沿完整组或窗口Gather执行；混合版本滚动部署未验证。

### LocalPlan v34 CORR

追加aggregate kind Correlation=12，复用v31 arguments段且恰好两个DOUBLE表达式，旧argument为空，结果nullable DOUBLE。普通Aggregate/GroupingSets可DISTINCT，窗口禁止DISTINCT，v33及以前拒绝新kind。v1—v33字节含义不变；master片段保留最低34，外层BoundPlan/task版本不变。Worker原生CORR结果NaN按PG前端契约规范为typed NULL，其他列不变；不准scalar partial/merge，混合版本滚动部署未验证。


### LocalPlan v35 有类型空关系

追加kind Empty=29，零子节点且只含Schema，其他计算元数据必须为空；结果为零行，绝非一行NULL。v35允许无输入端口的片段；v34及以前拒绝新kind与零端口。类型化Task仅在嵌套v35且片段.inputs为空时可inputs=0/read_ports=0，所有输出端口及Schema仍正常校验；legacy无输入保持拒绝。Task v2及保存ExecutionPlan v3布局已有计数段可表示0，不新增字段；旧接收端须拒绝LocalPlan35，不降级为伪来源。Global空叶仅一个逻辑分区/Task，消费端读取其普通输出，仍适用Attempt/摘要/incarnation/预算与发布协议。详见[标准设计](design/README.md#empty-relation-v35)。

### LocalPlan v36 文本REPEAT

固定Scalar `repeat`接受VARCHAR及有检查转换的INTEGER，结果VARCHAR且严格NULL传播，最低版本36；旧v35拒绝。沿原Scalar参数/结果编码，无新增节点或Task外壳字段。Worker在原生执行前检查PG字节分配上限，负次数产生空串；可能失败的表达式保留发布前验收。详见[契约](design/README.md#text-repeat-v36)。

### LocalPlan v37 成对回归均值

追加aggregate kind RegressionAvgX=13、RegressionAvgY=14，沿v31 `arguments`段传两个DOUBLE表达式，旧optional argument为空，结果nullable DOUBLE。普通Aggregate/GroupingSets可DISTINCT，按完整参数对去重；窗口禁止DISTINCT，沿已有完整/累计/移动帧。v36及以前拒绝新kind，master新片段和保存计划保留最低37；普通组完整输入执行，不接单标量partial/merge。Task/BoundPlan外壳不变，混合版本滚动部署未验证。详见[契约](design/README.md#regression-means-v37)。


## Hash/Range 分布补齐：LocalPlan v38/v39、Task v5

当前布局与准入以本节为准，前文 v4 通告及固定 Gather 约束属于历史切片。新 Worker 通告 `task_protocol=5`，托管 master 要求 5，旧 Task 4 能力拒绝；Remote 仍为 7。新二进制保留 Task v1–v4 读取，不承诺混合版本滚动升级。

LocalPlan v38 增加内部组合 PartitionHash Scalar（精确 DECIMAL(20,0)、非 NULL），v39 增加内部 RangeBucket Scalar（有界非 NULL BIGINT）及 PartitionSort。前端不开放这些函数名。字段身份、原始键/谓词、NULL 与类型不变；旧 LocalPlan 不能接纳新内部表达式/节点。

Task v5 用于 Range 输出：`OutputLayout` 追加 Range=2，`key_field` 指向有界 BIGINT 桶号。Writer 按该值直接分发，不能再 hash；每个桶均发布一个合法 Schema 文件，空桶也必须存在。非法类型、NULL、负数、越界值均在成功清单之前拒绝。Range 与 Hash 共用原有完整布局/Attempt 验收。

v5 在 operation 后编码 `table_output 0/1`；存在表用途时再保存 `table_port`、`table_schema`。其余字段沿 v4，所有输入保存 range 标记。v1–v4 的字节布局及表用途含义不变；Result v2/v3 不变。ExecutionPlan v12 承载对应 Range Exchange 和有序结果约束，见[执行计划](execution-plan.md#range-shuffle-v12)。

窗口、外连接、集合/分组集的持久域校验改为证明等价键与桶归属，或验证原完整 Gather/Broadcast；不是简单移除单 Task 检查。Mark 仍保留全局右空/NULL 域，统计聚合是否可合并仍由原契约决定。详见[标准设计](design/README.md#shuffle-distribution-completion)和[本轮记录](work-items/shuffle-distribution.md)。

### LocalPlan v45 LAG/LEAD

v45在每个节点的rows_frame段之后、sort段之前追加`offset_windows <count>`，逐项保存lead的0/1方向及value、INTEGER offset、同型default三个typed表达式。只允许非纯排名的窗口节点携带，结果依次位于聚合与排名输出之后，类型与value一致且可空；参数须通过既有安全求值门禁。旧v1–v44完全沿main原字节布局，不读写该段，也不得携带offset状态；UUID/BLOB/微秒时间/窄无符号整数最低v40–v44不变。来源operator-extension旧v40的offset_windows布局不是main v40，不做自动兼容或隐式重解释。外层BoundPlan/Task/ExecutionPlan/Remote版本不变；须部署匹配的frontend/master/Worker，混合部署未验证。详见[契约](design/README.md#lag-lead-v45)及[集成记录](work-items/operator-extension-main-integration.md)。

### LocalPlan v59 日历RANGE偏移

v59在每个节点既有range_frame段之后追加两行`calendar_offset PRESENT [MONTHS DAYS MICROS INFINITY]`，依次表示start/end；无RANGE帧也写两个0。MONTHS/DAYS为有检查的有符号int32、MICROS为int64，INFINITY仅-1/0/+1且非零时有限分量必须全零。只有WindowRange、恰好一个DATE/TIMESTAMP排序键、PRECEDING/FOLLOWING对应有偏移的形状准入；与numeric offsets及ROWS/GROUPS互斥。v1–v58布局及类型枚举不变，旧版本不能携带日历偏移，新接收端继续按原版本解码。

master新造片段保留最低59，AQE严格比较包括四分量和两端存在性；保存计划记录自有分量，任务内原生回调和窗口变体不进入wire。BoundPlan/Task/ExecutionPlan/Remote外层版本不变，须部署匹配frontend/master/Worker，未验证混合版本滚动升级。不是公共INTERVAL列存储能力，参见[标准设计](design/README.md#calendar-range-v59)。

### LocalPlan v60 TIME RANGE

v60复用v59的两条calendar_offset段，新增TIME排序键的INTERVAL偏移准入；字段数、符号范围、互斥与端点约束不变，TIME版本不足60拒绝。月/日保留原值供严格计划身份比较，但TIME边界只使用微秒/无穷分量；执行规则见[标准设计](design/README.md#time-range-v60)。master新片段、持久图及恢复保持最低60，旧接收端拒绝未知版本，不降级为普通TIME加法或静默改成按日回绕。公共19类型、BoundPlan/Task/ExecutionPlan/Remote版本不变，未验证混合部署。

### LocalPlan v61 REGR_COUNT参数对守卫

v61复用Scalar载荷和v59/v60的帧字节布局，准入私有`__cspark_regr_pair`：恰好两个DOUBLE参数、nullable BIGINT结果，完整递归校验原字段/类型及最小版本。前端将其置于Count向量首项，后两项为原DOUBLE值的非NULL填充；非NULL pair的计数和DISTINCT身份保持，NULL pair仅由守卫排除。执行及版本兼容见[标准设计](design/README.md#regr-count)。旧接收端拒绝未知v61，v60不得携带新函数；未携带守卫的旧Count保持旧含义，不从类型/参数个数猜测PG原始函数身份。master新造片段递归保留守卫版本，BoundPlan、Task及ExecutionPlan外层版本不变。

### LocalPlan v62 TIMESTAMPTZ纯微秒RANGE

v62沿v59–61原布局准入TIMESTAMPTZ排序键的calendar_offset；月份/天数必须均为0，微秒/无穷字段与互斥约束不变。旧版本不得携带该排序键/日历偏移组合；新decoder仍按旧版本原含义读取。图转换及master新片段保留最低62，接收端未知版本拒绝，Task/BoundPlan/ExecutionPlan外壳不变。执行只取时间点，不以Worker时区CAST；月/日偏移需要自有会话时区上下文，不能静默换成微秒，详见[标准设计](design/README.md#instant-range-v62)。

### LocalPlan v63 IntegerSeries

v63追加IntegerSeries节点种类，复用既有Schema及expressions段，不增加帧或节点外壳字段。节点无输入，三个Integer/Null参数严格同INTEGER/BIGINT输出类型；第一输出NOT NULL，可选ordinality严格BIGINT NOT NULL。零步长不在解码/绑定时执行，NULL参数零行，完整原生域有INT64_MAX索引上限；其余字段按非聚合/非窗口节点严格拒绝。旧版本保留原节点取值上限，未知v63或篡改版本后携带新节点仍拒绝。master完整输入与单一输出、保存重放、PG原函数权限和零需求规则见[标准设计](design/README.md#integer-series-v63)，未验证混合二进制部署。

### LocalPlan v58 标量基数守卫的普通消费者

现有`__cspark_scalar_value`表示扩至普通SELECT等消费者，仍为v58最低版本，无新字段或版本。adapter对可证明不会抛表达式错误的多行RHS收集MIN/COUNT，在实际消费者检查基数；有限独占投影用既有Limit节点保存全局前缀。旧保存图中的ScalarSubquery仍保持原含义，不自动猜测改写；受影响SQL重新编译取得新需求域。整个可失败RHS与有限Filter掩码仍门禁，见[标准契约](design/README.md#deferred-scalar-v58)。

### LocalPlan v64 日历帧算术树

每个节点的旧calendar_offset段之后写两行calendar_expression PRESENT；存在时递归写calendar_tree OP MONTHS DAYS MICROS INFINITY CHILDREN FACTOR，再写可选typed因子及孩子。树根四分量须与旧头一致；空段必须与无calendar_offset相符。OP0字面量、1NULL、2加、3减、4负、5乘、6除，孩子0/0/2/2/1/1/1；仅乘除带DOUBLE因子。递归深度64、计数及字节结构按原Reader围栏。旧布局不变，旧版本拒绝新表达式；外层Task/BoundPlan/ExecutionPlan不变，混合版本部署未验证。Worker初始化计算后复用旧边界，[语义与限制](design/README.md#calendar-expression-v64)。

### LocalPlan v65 窗口初始化状态

在v64 calendar_expression段之后，每节点追加frame_initialization_only BOOL及两端row_offset_expression PRESENT/typed-expression。存在整数表达式须有ROWS/GROUPS帧及相应PRECEDING/FOLLOWING边界，固定偏移必须0，表达式不引用输入、结果为BIGINT/INTEGER/SMALLINT。初始化标记只准无聚合的WindowAggregate、LAG/LEAD/NTILE及可选排名，帧互斥；旧版本拒绝新状态，v1–v64布局不变。保存图保持表达式，Worker初始化后在本地副本解析偏移；RANGE仍维护检查。外层协议与19种公共行类型不变，须匹配部署；[契约](design/README.md#window-initialization-v65)。

### LocalPlan v66 truth-only Mark

每节点在v65 frame初始化/row_offset_expression段之后追加mark_true_only BOOL。true仅准LeftMarkJoin，右Schema非空、谓词为左右输入分离的比较AND，末列BOOLEAN NOT NULL；其他节点不能携带，v65以前拒绝。false仍为原单列/单比较、可空BOOLEAN的v15/v47 Mark。没有新的行类型或外层协议，v1–v65布局不变；保存图保留新模式，混合版本部署未验证。新模式只承诺TRUE匹配，不把复合UNKNOWN当作可空Mark结果暴露，见[契约](design/README.md#compound-exists-v66)。
