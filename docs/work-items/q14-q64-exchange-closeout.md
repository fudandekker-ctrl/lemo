# Q14/Q64 执行计划比较与本次收尾

当前分支 `codex/q14-q64-exchange` 从本地 main `c01c4db` 开始；工作目录 `/Users/dekker/.codex/worktrees/2616/cspark`。本轮按用户要求实施 Dataset 物理准备及可证明的 Q14/Q64 交换消除，仅做基本功能与这两条原始 SQL 验证。总体契约见[标准设计](../design/README.md)，职责见[数据描述与规划分层](../design/data-description.md)。

<a id="initial-mapjoin"></a>
## 当前：初始自动 MapJoin

按用户确认，本切片先做执行前MapJoin，AQE维持原状。新增独立 `--optimizer-rule auto-mapjoin=on|off`，默认off，登记规则总数19。开启仅影响Auto：等值InnerJoin可广播较小的任一侧，LeftSemiJoin只广播右侧；显式Shuffle不覆盖。完整数据行袋、NULL安全键和残余谓词保持原算子语义。输出保留Probe直接字段的Hash/Single属性与具体分区编号，顺序不作保证。

规模提示只用固定来源TableDefinition统计，沿不需额外准入的Project/Filter保守传递完整来源rows/stored bytes；未知、可失败投影/过滤、Join/Aggregate/Union等阻断推测，不猜过滤比例或连接选择率。限制为8MiB stored bytes、100000行、stored bytes×规划分区数≤64MiB，任一超限保留Hash；统计是提示，不是解压后Hash表内存上限。此轮未引入新的统计采集/RPC、AQE触发、Join重关联或GroupingSets实现。

选择范围：Dataset/BoundPlan契约、基本真实Worker的MapJoin on/off对照及现有Exchange场景、原始Q14/Q64。同制品进行默认/MapJoin/前两项优化/三项组合四组，AQE off，每组一轮预热、三轮计时，正反交错运行，核对实际Stage/Exchange及原SQL结果。只涉及两条原SQL，不跑99条或全仓CTest。开发阶段原SQL两组探测均ordered_equal，仅用于结构定位；开发fixture首次复制Input创建Filter时遗漏清空input_port，公共LocalPlan校验拒绝，修正fixture后基本场景通过，不是产品执行失败。

|配置|Q14 Stage / Task / Exchange|Q64 Stage / Task / Exchange|Q14请求秒中位数〔范围〕|Q64请求秒中位数〔范围〕|
|---|---|---|---|---|
|默认|46 / 74 / 44|49 / 80 / 47|4.186〔3.837–4.485〕|3.193〔2.888–3.206〕|
|仅 MapJoin|36 / 50 / 34|27 / 37 / 25|3.897〔3.466–4.133〕|2.271〔1.935–2.378〕|
|前两项优化开启|37 / 57 / 35|49 / 80 / 47|4.427〔3.958–5.032〕|3.463〔3.249–3.497〕|
|三项同时开启|29 / 40 / 27|27 / 37 / 25|4.744〔4.324–4.842〕|2.464〔1.841–2.479〕|

default→mapjoin请求中位数变化：Q14 -6.9%，Q64 -28.9%。 previous-on→all-on请求中位数变化：Q14 +7.2%，Q64 -28.8%。

最终构建、模块边界、Python语法、本地链接、CLI非法值及diff检查通过。Dataset/BoundPlan 2/2、基本真实Worker场景通过（24个新增MapJoin执行组合及7类规划门禁）；原有Exchange/投影/复合Hash场景同次验收。四组各1轮预热+3轮测量，共32次原SQL均ordered_equal，Q14为100行，Q64为空；基本fixture另覆盖非空/NULL/重复行。统计/数据/制品一致，AQE关闭；保存实际执行图的Stage/Exchange计数稳定。仅SF0.01、本机双Worker、3个计时样本，桌面活动未隔离，不能外推规模收益或物理多机；未运行99条、全仓CTest或AQE/恢复矩阵。默认仍关闭auto-mapjoin和前两项opt-in，不根据本次小样本自动启用。

证据保留于本worktree `runs/initial-mapjoin/REPORT.md`、`summary.json`、`samples.json`、各会话report/telemetry和`artifacts/`。最终binary SHA256 `5fa939431ce92df06239dde906a3d7fa03e7ca4475a1eb91cd386d3b7a7eaf75`，PG module `912c763549349fbcf8cf4c4a8597ecad84b7ef5f4d81a17fcb7e2d1075109190`。

<a id="compiler-switches"></a>
## 上一切片：独立编译开关与复合 Hash 沿用（2026-10-27）

本轮目标是继续减少 Stage，并能分别回退各项编译优化。新规则不改变完整生产计算等价、已有 Exchange 复用及独立输出边界原则。集合运算按多列隐藏 Hash 分发，输出投影删掉该隐藏列后，下一个集合运算又计算相同 Hash；旧证明只能跟踪单字段，不能识别前面的分区结果。新增默认关闭的 `composite-hash-satisfaction` 在 Dataset 物理准备中证明有序列元组及相同桶数，改走 Narrow；RDD 与保存执行图继续核对实际桶所有权，验证不随开关关闭。

重复 `--optimizer-rule NAME=on|off` 可组合控制，`coordinator-serve`、`sql`、`explain` 使用同一登记表；原 `--projection-normalization` 是同一字段的别名，重复配置按参数顺序后者生效。全部有效配置记入计划说明。开关影响新编译，已有保存计划/恢复按选定图执行。

|规则名|默认|作用|
|---|---|---|
|`remove-identity-project`|on|删除恒等投影|
|`collapse-project`|on|原有投影合并|
|`push-filter`|on|安全过滤下推|
|`prune-project`|on|投影裁列|
|`reassociate-join`|on|受限 Join 重排|
|`project-join-keys`|on|Join 键投影优化|
|`top-k`|on|有界 TopK 物理选择|
|`range-sort`|on|末端 Range 排序选择|
|`projection-normalization`|off|安全纯投影链批处理|
|`hash-satisfaction`|on|已有单键 Hash 满足|
|`single-satisfaction`|on|已有 Single 满足|
|`semi-hash-propagation`|on|SemiJoin 同键属性传递|
|`aggregate-hash-propagation`|on|分组聚合同键属性传递|
|`exchange-reuse`|on|已有 Exchange 完整生产等价复用|
|`aggregate-exchange-reuse`|on|该复用对 AVG/SUM、已准入可失败表达式、Scalar/Empty/Gather 的扩展|
|`bucket-reuse`|on|Hash 桶数整除兼容复用|
|`source-packing-reuse`|on|直接来源扫描打包不同仍可复用|
|`composite-hash-satisfaction`|off|多列隐藏 Hash 沿用|

开关字段彼此独立，规则有自然依赖：关闭 `exchange-reuse` 后，其聚合、桶数、扫描打包扩展不再发挥作用；关闭单键属性传播也可能影响 `hash-satisfaction` 的机会。新复合规则无需 `hash-satisfaction` 开启。原关系优化整体 `enabled=false` 仍关闭关系改写及 TopK/Range 选择；物理准备另由各自开关控制。不是所有开关都必须改变每条 SQL 的计划。

此目录覆盖本轮涉及的 Master 编译规则。PG 的排序语义修正、必要分区落实与正确性校验不属于可关闭的性能规则；显式共享根继续保留。AQE 运行时尚仅有整体 `--aqe`，未在此轮拆分运行时子策略，不能据此称全引擎所有优化均已独立切换。

当前验证选择：基本 Exchange/投影/复合 Hash 真实 Worker 场景，Dataset/BoundPlan 契约，以及原始 Q14/Q64 的默认、复合、规范化、两者开启、全部登记规则关闭五组。只验证两条原 SQL，不运行99条或全仓 CTest，不把 Stage 下降表述为耗时提升。验收结果如下（实际保存执行图计数）：

|配置|Q14 Stage / Task / Exchange|Q64 Stage / Task / Exchange|
|---|---|---|
|默认，新规则与规范化均 off|46 / 74 / 44|49 / 80 / 47|
|仅复合 Hash on|42 / 66 / 40|49 / 80 / 47|
|仅投影规范化 on|39 / 61 / 37|49 / 80 / 47|
|两者 on|37 / 57 / 35|49 / 80 / 47|
|18项登记编译规则全部 off|138 / 186 / 136|78 / 117 / 77|

10次原始 SQL 均执行成功并与 oracle `ordered_equal`，数据 manifest 固定为 `2a0aaac2c6d819345421727adf126065b7b3214e68cbbe4e94cc7bb20427d0c0`。全部 off 是当前制品的编译回退组合，不是历史版本重放。最终 Dataset/BoundPlan 2/2、基本真实 Worker 场景通过；新增四种链式集合运算双状态、NULL/重复行、复合规则在普通 Hash 满足关闭时仍降低 Stage，以及18项配置字段独立修改、聚合/桶数/扫描打包关闭不再选取对应共享代表的断言。模块边界、Python 语法与差异检查通过。

新规则单独省4个 Q14 Stage；规范化开启时进一步省2个。Q64这条路径没有新增机会。两项仍默认 off，未进行本轮稳定耗时重复测量，不据此撤回上一节记录的规范化负收益结论。原始 report、telemetry、制品副本及 SHA 摘要保留在本 worktree `runs/composite-hash-switches/REPORT.md`、`summary.json`、`artifacts.json`。最终 binary SHA256 `6388050a2fedc9562373ce4cfdeb01a1f49686d5b649c8c6cc045f6dc7dd671d`，PG module SHA256 `912c763549349fbcf8cf4c4a8597ecad84b7ef5f4d81a17fcb7e2d1075109190`。仅本机多进程/SF0.01证据，不代表全仓回归、99条 SQL 或物理多机验证。

## MapJoin 实施前与 Spark 的差异：保存计划复核

本次只读复核当前验收保存图，未重跑 SQL 或 Spark，未改变引擎。cspark 对照 `244d124` 制品的默认/两项 opt-in 均开启两种图；Spark 使用先前同 SQL、同 SF0.01 数据摘要核对的3.5.2默认及关闭广播事件日志。不能将历史 Spark 性能当成本轮同机性能测量。

|查询|cspark默认Stage|cspark两项on Stage|Spark默认实际Stage|Spark关闭广播实际Stage|
|---|---|---|---|---|
|Q14|46|37|24|34|
|Q64|49|49|20|51|

两项on后的 Exchange 实际定义数（排除 Spark ReusedExchange 引用）：Q14 cspark Hash/Broadcast/Gather=31/1/3，Spark=14/7/1；Q64 cspark Hash/Broadcast/Gather/Range=43/2/1/1，Spark=4/13/0/1。差值在这两组图中分别对应13/29个实际Stage差，不能把Hash多出的17/39个都视为可直接删除，广播会替换部分边界。

具体落点（E/S仅指本轮两项on图）：

- Q14 E1/E2先按sold_date连接事实表/date_dim，E4随后再按item分发连接item；Spark在对应cross_items分支广播item/date_dim。三渠道主链还有E20/E58/E96按sold_date重分发；广播维表并保留事实分区是不同物理策略，不是相同Shuffle输出漏共享。当前普通InnerJoin Auto源码明确为“Auto conservative Hash; no cost claim”。
- Q14 ROLLUP的E115–E118为四个分组Hash，E119为总计Gather，另有总计完成S35；Spark单个Expand后按四个业务分组字段+grouping_id分组Hash。当前五条分组路径实际仍含重复的上游局部聚合/标量连接（输入Exchange已经共享），属于GroupingSets降低路径；不按完整生产等价把不同grouping set硬合并。
- Q14 AVG已只剩E28 Gather和E29 Broadcast这一条生产链，不再六次。E120为最终TopK汇总，保留其职责；与Spark结果交付边界不同，不直接当作无用Gather。
- Q64主链E4→E6→E8→E16→E18→E20→E22→E23→E26→E29→E30→E32→E34分别切换store、cdemo、hdemo、item、income_band、sold_date、address、item、customer组合、current_hdemo、first_sales_date、first_shipto_date、current_address等分布。Spark大多广播维表，主事实链保持原有分区；这解释主要策略差，关闭Spark广播后实际Stage51，与本图49接近，不代表两图逐一相同或差29均可归因单一规则。
- Q64 E25先广播cd2做婚姻状态不等式NestedLoop，E26/E27再按(customer_sk,cd2_sk)双边Hash连接customer；Spark先连接customer，再按current_cdemo_sk广播cd2，婚姻状态不等式留作残余谓词。这里还缺Join树重关联，不能只改广播标志。
- Q64 E36/E72按15个字段完整分组Hash，之后E73/E74又按(item,store_name,store_zip)分发连接两年份结果。Spark中连续广播保留的item分布可满足含item的分组，因此没有那两个完整分组Shuffle。须结合输入分布及合法分组键子集选择，不能凭Schema相同删除。
- Q64 E75 Gather/E76 Broadcast是Range边界统计，E77为Range分发；Spark也有范围采样/边界职责但其执行图表达不同，不直接承诺删除两个Stage。

当前逐Exchange键及消费者清单位于本worktree `runs/stage-gap-current/q14-exchange-inventory.txt`、`q64-exchange-inventory.txt`，对应JSON及默认/两项on原图解码一并保留。下一优先是Dataset对有统计依据的小维表广播选择及Probe分布传递；Q14 ROLLUP是另一项独立结构机会。按原要求本次仅分析，不新增SQL/全仓回归。

## 历史：多版本交错性能对比（2026-10-27）

本轮仅测量保留制品，不改运行代码、默认开关或数据。五种状态各一次预热排除、三轮测量；版本顺序轮换/反转，第二轮 SQL 顺序反转，查询串行。使用同一测量入口、固定 DuckDB 1.4.3 SF0.01 manifest、原 SQL/Schema/精确 oracle、本机双单槽 Worker、AQE off 和 telemetry。共40次 SQL精确结果通过：10次预热、30次入统计。每个会话新启服务；主指标是客户端 SQL 请求耗时，不含服务启动、额外编译检查和 oracle。

| 制品 | Q14 请求秒中位数〔范围〕 | Q64 请求秒中位数〔范围〕 | Q14 Stage/Task | Q64 Stage/Task |
|---|---|---|---|---|
| 原始 `55517b0` | 6.896〔6.413–7.973〕 | 4.364〔3.452–4.704〕 | 137/185 | 83/125 |
| 本聊天起点制品 `9f56c57` | 4.533〔4.224–4.682〕 | 3.463〔3.155–3.994〕 | 65/101 | 56/92 |
| Dataset 分层后 `f2c19be` | 5.284〔4.729–6.610〕 | 3.545〔3.066–5.229〕 | 56/89 | 52/86 |
| 当前 `d9bff22` 默认 off | 3.828〔3.775–4.167〕 | 3.546〔2.625–3.615〕 | 46/74 | 49/80 |
| 当前 `d9bff22` on | 4.791〔4.322–4.957〕 | 3.427〔3.192–3.468〕 | 39/61 | 49/80 |

起点制品对应的运行源码与 main 起点 `c01c4db` 在 src/include/CMakeLists.txt/cmake/scripts 上无差异，已用 git diff 核对。旧制品不支持新投影开关，统一测量脚本仅省略该 CLI 参数，仍使用实际旧二进制/模块并核对 SHA-256；没有用当前程序模拟旧版本。

本次当前默认相对最早版本的请求中位数降低 Q14 44.5%、Q64 18.8%；相对本聊天起点 Q14 降低15.5%，Q64中位数增加2.4%，不声称稳定改善。减少 Stage 未带来单调的请求时延下降，分层阶段的观测波动尤其明显，未删除慢样本。

当前同一制品的 on/off 对照中，Q14 三轮开启均比对应关闭慢，中位数增加25.1%。规划中位数从0.781秒升至1.509秒；执行阶段墙钟中位数为1.771/1.838秒，Worker CPU增量合计中位数为1.313/1.186秒。Q64规划为0.394/0.510秒，请求差异落在观测波动内。各阶段是独立中位数，不相加当作请求分解。默认继续 off，不能凭 Stage 39 就默认开启。

下一步优先给投影规范化的消费者关系重建、候选扫描和全图校验增加函数级计时，再降低重复工作，保留类型/NULL/求值边界和最终完整校验。源码每合并一处就重扫、重建消费者并全图校验是具体待核实热点，不将阶段总计冒称函数级归因。之后再处理开启规范化后的 Q14 两处集合运算输出复合 Hash 沿用候选；旧四处已随分支共享缩减为两处，不能直接承诺省两个 Stage。

完整样本与制品/环境证据在本 worktree 的 `runs/q14-q64-performance/REPORT.md`、`summary.json`、`profiles.json`、`environment.json` 和各会话 report/telemetry。桌面后台活动未控制、仅三样本、Q64为空；不代表大规模、物理多机、Linux或完整TPC-DS性能。原始/当前比较包含版本间所有运行时及前端改动，只有当前 on/off 是同制品开关隔离。本轮未重跑基本/全仓回归，未改变默认开关。

## 当前：默认关闭的安全投影规范化

基线 `6ce8a69`，分支和目录不变。先对保存的原 Q14 BoundPlan 执行原规则并检查剩余相邻投影：实际为16轮、32次改写（16次 collapse_project、16次 prune_project），已到轮数预算；大量剩余相邻投影为单消费者且 `expression_requires_acceptance=false`。因此本轮的主要原因是批次预算耗尽，不是此前根据物理图推测的 `CAST(NULL)` 被 safe_project 拒绝。根因证据为 `runs/projection-normalization/q14-blockers-off.log`，命令行说明为 `cli-off.log` / `cli-on.log`。

没有扩大通用规则预算。新增默认 false 的 `projection_normalization` 独立开关，在旧规则之前、既有 max_changes 上限内批处理连续单消费者纯投影。支持直接字段、已验证基本字面量和严格 NULL 的 CAST；NULL CAST 仅在替换副本中化为带目标类型的 NULL，浮点文本字面量不在批处理范围内。未使用的安全占位列随组合自然消失；不折叠算术、一般 CAST/函数，不跨 Filter/Limit/Join/集合边界，不删除多消费者或显式共享根，不放宽精确类型/nullable 校验。

开关由 `coordinator-serve`、`sql` 和 `explain` 的 `--projection-normalization on|off` 实际传入编译。省略等于 off；关闭只绕过新批处理，AVG/SUM/Gather 的已有 Exchange 复用保留。计划说明记录有效状态及 normalization_rewrites 次数，C++ 编译结果保留 normalize_projection 具名记录。服务配置仅影响新编译，保存图按已经确定的 Stage/Task 重读；没有新增运行时开关、协议版本或恢复权威。

基本验证：新规则的有界批处理、默认/显式关闭等价、输入描述不变、幂等与公共 Schema；八类真实 Worker 场景分别开/关执行（长链与占位 NULL/0、未用溢出计算加拒绝过滤、保守 nullable 元数据、窄化 CAST、多消费者、共享根、LIMIT、保留的 DECIMAL(18,2) NULL）。正确结果按重复文件/NULL 行袋比较，错误仍报出且不发布最终结果，均保存图重读。旧35个共享/分布场景保留。命令行另外核对默认与显式 off 说明逐字一致、on 生效，以及两入口非法值被拒绝。

本轮只做基本功能和原始 Q14/Q64 的 on/off 验收，证据在 `runs/projection-normalization/`；不运行全量 CTest、其他97条 SQL或复杂恢复。开发 on 样本精确结果通过，Q14 的 normalize_projection 为121次，旧后续规则7轮收敛、不再命中轮数上限；最终同一制品验收如下：

| 原始 SQL | 开关 | Stage / Task | Exchange（Hash/Broadcast/Gather/Range） | normalize_projection | 结果 |
|---|---|---|---|---:|---|
| Q14 | off（默认） | 46 / 74 | 44（40/1/3/0） | 0 | ordered_equal，100行 |
| Q14 | on | 39 / 61 | 37（33/1/3/0） | 121 | ordered_equal，100行 |
| Q64 | off（默认） | 49 / 80 | 47（43/2/1/1） | 0 | ordered_equal，0行 |
| Q64 | on | 49 / 80 | 47（43/2/1/1） | 61 | ordered_equal，0行 |

Q14 开启时实际少7个 Hash Exchange、7个 Stage；Q64 虽规范化61处，但没有新增 Stage 收益。两状态的实际结果 JSON 也逐字值比较相同。使用相同 SF0.01 manifest、原 SQL/Schema、双单槽 Worker、AQE off；不据单次请求耗时承诺提速，Q64 空结果不作规模效果证明。

`summary.json` 保存制品 SHA-256，`artifacts/` 保存二进制/模块/测试副本；`final-off` / `final-on` 分别保存报告与 telemetry 的持久执行图。最终每状态只验收一次；`basic.log` 的51个 Worker 场景通过后未改变制品，复用该证据不重复 quick；`core.log` 为2/2，`cli-check.json` 记录命令行回退检查。模块边界、修改的源码/设计链接及 diff 检查通过；原有生成制品 correctness-audit.json 链接在新 worktree 缺失，证据仍保留于原 main 目录，未改动该历史链接。默认继续 off；需要回退时为新编译指定 `--projection-normalization off`，不影响既有复用。

## 前一切片：完整生产计算等价复用

本切片基线 `b293225`，仍在 `codex/q14-q64-exchange`。等价判断继续由 Dataset 物理准备选择代表输出；根据实际源码，完整描述是 DatasetGraph 的算子/表达式和输入祖先，加上 RDD 具体化后的固定来源范围与布局，不是单个 Dataset 的 Schema/ID。

本轮移除“Aggregate 只能为 COUNT/MIN/MAX”及 `expression_requires_acceptance` 直接拒绝条件。完整规范化保留聚合函数、DISTINCT、所有参数、谓词/表达式树、类型/NULL/精度、完整输入计算和分区域；不合并平均值、不调整算术顺序、不移动错误求值域。已有 ScalarSubquery 及 Empty 计算可进入该证明，增加已有 Gather 输出复用及消费字段证据检查。固定来源身份缺失、预算不足、未证明的顺序敏感形状继续保守回退，不宣称证明了所有代数等价。

仅合并已有 Exchange 生产 Stage；不改 adapter 的标量复制规则，不添加任意子图物化、AVG 专属缓存、新调度或输出权威，不改公共 wire 版本。成功结果仍沿原 Attempt/发布选择；错误不会发布可复用结果。之前章节的“SUM/AVG/Gather 门禁保留”描述的是各自历史切片，不再是当前限制。

基本验证新增11个场景：相同 AVG、SUM、空输入 AVG、全 NULL AVG；不同常量参数、不同过滤、不同 DISTINCT、相同输出类型但 AVG/SUM 不同；共享计算的 DECIMAL 乘法溢出、共享标量多行错误、过滤域不同仍保留另一路溢出。全部使用重复输入文件及真实 Worker、保存图重读；正确结果以双向 EXCEPT ALL 比较，错误检查最终结果未发布。构造场景原本就声明了输出 Exchange，优化器不为测试新增边界。此前24个复用/Hash/Single/兼容桶场景继续覆盖。

开发阶段 fixture 初稿要求 Gather，但 Dataset 已证明 Single 而省略该要求，改用 fixture 已声明的 Broadcast 输出检查完整聚合结果；DISTINCT AVG 的 fixture 版本亦按现有 v17 契约修正。没有为通过测试放松生产校验。

证据保存在本 worktree `runs/exchange-production-equivalence/`。开发原 SQL 均 ordered_equal；Q14 保存图含 AVG 的 Stage 从 `[23,28,33,35,47,49]` 六个降为 `[23]` 一个，分别保存为 `q14-before-execution.json` / `q14-after-execution.json`，是实际执行图对照而非候选指纹。Q14 共少5个 Gather和5个 Broadcast；Q64共少3个 Hash。最终验收如下，不以单次耗时推断提速。

| 原始 SQL | 本切片前 Stage/Task | 最终 Stage/Task | Exchange 前→后（Hash/Broadcast/Gather/Range） | 结果 |
|---|---|---|---|---|
| Q14 | 56/89 | 46/74 | 54→44（40/1/3/0） | ordered_equal，100行 |
| Q64 | 52/86 | 49/80 | 50→47（43/2/1/1） | ordered_equal，0行 |

最终原 SQL 验收只运行一次，保持同一 SF0.01 manifest、原 SQL/Schema、双单槽 Worker、AQE off 和精确比较；Q64 空结果不作规模效果证明。最终持久图再次核对 Q14 只有一个含 AVG 的生产 Stage。`summary.json` 记录二进制/模块/测试制品 SHA-256，`artifacts/` 保存副本，`final-sql/report.json` 与 telemetry 下 `execution.plan` 是最终证据；`basic.log` 为35个 Worker 场景通过后的未变制品，直接复用，不重复 quick；`core.log` 为2/2。模块边界、本地源码/设计链接及 diff 检查通过。未运行全量 CTest、其他97条 SQL、复杂恢复或物理多机验证。

## 前一切片：兼容桶数的已有 Exchange 共享

基线为本分支 `f2c19be`。本切片扩展“逻辑生产相同、物理分片数不同”的已有 Hash Exchange 复用，不扩展 SUM/AVG、ScalarSubquery 或 Gather 的安全门禁。

- DatasetInput 可指定 Hash/Range 所需桶数，0 沿用编译默认值；来源扫描任务数与交换桶数分开。Dataset 属性与 RDD 具体化均使用该要求，不改变公共 Task/ExecutionPlan 编码。
- `dataset.cpp::prepare_exchange_reuse` 在 RDD 已落实确切来源范围后细化 Dataset 物理准备。按现有生产等价规则分组，再在**已有 Exchange** 中选择兼容代表；不按发现先后误选较小输出，不为共享创建新的桶数或物化边界。
- 同 Hash 键、类型和固定算法，若已有 M 桶且 M % N = 0，可满足 N 桶：目标桶 b 读取 b、b+N、b+2N 等全部原桶，覆盖每个生产任务。4→2 为 `{0,2}` / `{1,3}`。4 与 3 不兼容；已有小桶不能被当成大桶直接读取。
- 相同直接来源的固定文件/对象/行范围行袋，在扫描任务打包不同的情况下也可共享；重复范围不去重。纯身份重命名保留该证明。范围切割不同、缺少稳定来源身份，或中间包含分区内聚合等不能证明布局无关的计算时，仍保守保留原交换；不忽略这些上游的分区域。
- StagePlanner 只消费代表选择并展开实际文件读取。持久图校验从完整 modulo 桶集合推导有效 Hash 域，允许两侧实际桶数不同但映射等价的 Join；非 modulo 混桶、缺失生产者、重复覆盖和字段错误仍拒绝。编译字段映射证据同时核对生产等价和桶数整除关系。
- 运行时沿既有输出发布、Attempt、持久图和恢复链路。没有跨查询缓存或新的独立输出权威。已有受限 AQE 的准入检查保留，不宣称扩展了自适应策略。

基本功能包含六个新 Worker 场景：4→2、先发现2后发现4、4/3保守回退、缺少身份回退、连接两侧实际桶数不同并拒绝错误映射、生产扫描任务打包不同。读取已有文件、重复/NULL 行袋和保存图重读均验证；前两个正例由四个 Hash Exchange 变为两个，混合输入例变为三个。旧九个复用、七个 Hash 沿用、两个 Single 场景同时通过。开发检查发现来源行袋规范化一度使纯重命名不能命中，已修正身份追踪，未放宽聚合门禁。

本切片证据位于 `runs/exchange-bucket-sharing/`。按原约束仅做基本功能及原 Q14/Q64；不运行全量 CTest、其他97条 SQL或复杂恢复矩阵。当前普通 SQL 默认仍统一选桶，本切片不凭构造场景承诺两条 SQL 有新增 Stage 收益。 最终 `dataset` / `bound_plan` 为 2/2，通过的 `basic.log` 对应制品未变，未重复运行；原始 SQL 最终验收一次，Q14/Q64 均 ordered_equal，分别100/0行。实际 Exchange 仍为54/50，Stage/Task仍为56/89与52/86；本轮没有额外原 SQL 结构收益。`summary.json` 保存最终制品 SHA-256 和计数，`artifacts/` 保存副本，`sql/` 保存报告与持久执行图。

## 本轮实现

`prepare_dataset_physical` 统一推导每个已降低 Dataset 输出的已知分区数、精确单键 Hash 替代字段和 Hash/Single 满足选择。原 RDD Hash 推导已移除；RDD 消费选择并核对实际父子分区域，校验失败时保守落实原 Exchange。来源未知，不借文件数推导 Single；计算键和未证明的复合表达式失效。实现选择继续在现有 Dataset 构造链中，不增设规划器。

Hash 传播增加 LeftSemiJoin 和 Aggregate 的直接分组键。聚合只传播分组输出的身份和类型，不把聚合状态当成可加结果，也不推导整个复合 Hash 可由其中一个字段代替。Single 可穿过一对一计算，Union 的跨域重映射清除原 Hash 保证。RDD 公共校验增加完整单分区 Narrow 覆盖判断，匹配 Join 的校验继续检查实际共同桶所有权。

PG 私有排序说明 v3 保存是否有显式嵌套 SQL 排序；有该要求时保守沿用原 SubqueryScan 边界，无要求时不恢复 PG 算法附带的全局排序。根 ORDER BY、LIMIT/OFFSET 的顺序恢复保留；旧 v2 缓存说明保持保守。PG core、公共 BoundPlan/Task/ExecutionPlan 版本、Attempt/输出选择均不变。

仍仅使用既有独立执行/发布边界，未放宽 Exchange 复用的 SUM/AVG、可失败表达式或 Gather 门禁，未为任意重复子图增加物化。

## 本轮逐项处理

以下 E 编号指本文后半部保存的历史基线，非新图编号。

| 原记录机会 | 本轮结果及边界 |
|---|---|
| Q14 E32/42/75/85/118/128 | 已处理：AVG 完整结果为 Single，后续 ScalarSubquery 的 Gather 被满足，共少六个 Gather；多行标量仍报错 |
| Q14 E22/65/108 | 已处理：LeftSemiJoin 保留左侧 item 分布，经直接投影传递，共少三个同键 Hash |
| Q14 E15/17/101/103 | 保留：隐藏复合 Hash 列已裁掉，需要从三列值重建表达式级等价及集合 NULL 契约；本轮单键身份保证不伪装为该证明 |
| Q14 六套 AVG 的重复 Exchange | 保留：Gather 复用及 AVG/可失败祖先的完整域等价门禁未开放；本轮省去重复 Gather 不等于完成结果复用 |
| Q14 web 的六个投影候选 | 保留：占位列和投影组合尚未形成相同已验证输出身份，不按同表名合并 |
| Q14 E130–134 ROLLUP | 保留：现有逐 set 降低仍使用独立 Hash/总计；未实现 Expand/grouping_id 的新物理实现 |
| Q64 E16/54 内部 Sort/Gather | 已处理：原 SQL 无该 ORDER BY/LIMIT，adapter 不恢复 PG 算法顺序，共少两个 Gather |
| Q64 E18/56 再按 item 分发 | 已处理：去掉内部 Gather 后，最终 Aggregate/Filter/Project 保留 item Hash，共少两个 Hash |
| Q64 五组重复前缀 | 排序项已与上两行重叠；剩余 SUM/退款加法祖先仍受复用门禁限制，不叠加计算节省 |
| Q64 换键 Hash、E27/28/66/29、E38/76 | 保留：分别依赖带资源约束的成本广播、逻辑 Join 重关联和上游保留合法分组键；现有保守实现不猜测新策略 |
| Q14 最终汇总；Q64 E13/14、E77/78、E79–81 | 保留必要职责：复合键到 item 不能自动满足，最终 Join 换键和 Range 建界/分发仍需执行 |

这些剩余项尚未实现，本轮不宣称全部候选已关闭或达到 Spark 的 Stage 数。

## 本轮验证

最终制品由 `runs/q14-q64-dataset/summary.json` 的 SHA-256 固定，副本位于 `final-artifacts/`，SQL 报告为 `final-sql/report.json`，执行图为相应 telemetry 下的 `execution.plan`。基本验证全部通过：`final-core.log` 为 2/2；`preflight-basic.log` 和 `preflight-pg3.log` 对应的通过后制品未再改变，直接复用，不重复 quick。最终原 SQL 验收运行一次。

| SQL | 历史基线 Exchange（Hash/Broadcast/Gather/Range） | 本轮 Exchange（Hash/Broadcast/Gather/Range） | Stage / Task 基线→本轮 | 原始结果 |
|---|---|---|---|---|
| Q14 | 63（43/6/14/0） | 54（40/6/8/0） | 65/101 → 56/89 | ordered_equal，100行 |
| Q64 | 54（48/2/3/1） | 50（46/2/1/1） | 56/92 → 52/86 | ordered_equal，0行 |

以上按最终持久执行图逐条计数 Exchange 定义，不按编号最大值或 Stage 差推算；共减少 13 个 Exchange。历史基线使用上轮保存制品，不冒称本轮重新执行了基线程序。开发验证日志和失败记录保留：首轮发现新推导对 Union 跨域的错误约束，已修正；排序 fixture 初稿对外层未要求顺序的查询使用了过强断言，另一个纯标量无业务外层查询触发既有前端准入限制，均只修正 fixture，不放松准入。

验证范围：`dataset`、`bound_plan` 两个 core；`typed_execution_test --exchange-reuse-only` 的既有九个复用场景、七个 Hash 沿用场景及两个 Single/标量场景；resident PG 的 `--case physical-properties` 检查显式排序、嵌套 LIMIT/OFFSET、分组、AVG 和标量基数错误；原始 Q14/Q64。基本功能含真实 Worker 和保存计划重读，模块边界及 diff/本地链接检查另行记录。

不运行全量 CTest、其他 TPC-DS SQL、复杂恢复矩阵或物理多机测试。两条 SQL 使用同一 DuckDB 1.4.3 SF0.01 manifest、原 SQL/Schema、本机双单槽 Worker 和 AQE off；Q64 空结果不作为规模效果证据。只以精确结果和实际 Exchange 定义减少验收，不据单次请求耗时宣称提速。

## 历史交付基线

以下保留 `codex/exchange-semantic-reuse` 从 `55517b0` 到 `9f56c57` 的交付、原 Exchange 编号及分析；其中“当前”均指该历史制品，不能当作本轮新图。历史证据从原 main 工作目录保留在 `/Users/dekker/code/ai/cspark/runs/q14-q64-stage-comparison/`。

## 已交付与验证范围

| 提交 | 已实现行为 | 实际验证及边界 |
|---|---|---|
| `8629f10`、`79a8c43` | 已有 Hash/Broadcast Exchange 的保守语义复用；消费字段映射及编译期来源证据 | 基本执行及原始 Q14/Q64 精确结果通过；不新增任意子图物化；[完整记录](exchange-semantic-reuse.md) |
| `9f56c57` | RDD 降低中沿用已有精确单键 Hash 分布，支持 InnerJoin、Filter、直接投影 | 两个 core 测试及九个既有/五个新增 Worker 场景通过，Q14/Q64 精确结果通过，但两条 SQL 未命中该规则；[完整记录](hash-distribution-satisfaction.md) |

| SQL | 原始基线 Stage/Task | Exchange复用后及当前 Stage/Task | 结果 |
|---|---:|---:|---|
| Q14 | 137 / 185 | 65 / 101 | ordered_equal，100行 |
| Q64 | 83 / 125 | 56 / 92 | ordered_equal，0行 |

不把 Stage 减少等同耗时收益。此前单次 SQL 请求样本：基线 Q14/Q64 为7.103/4.888秒，Exchange复用最终样本4.855/3.158秒，单键沿用最终样本4.587/3.577秒；环境、缓存和开发任务并发未受控，不能据此归因或承诺稳定提速。单键沿用对这两条图没有额外结构收益。

cspark 为本机 macOS ARM64 双单槽 Worker，Spark 为 `.194` Linux x86_64 单机双 Executor，数据为原 DuckDB 1.4.3 TPC-DS SF0.01，原SQL/Schema及输入摘要核对一致。实际对照 Spark 3.5.2，设计参照固定 Spark 4.0.1，二者不混称。同机多进程不作为物理多机、容量或匹配硬件性能证明。

按用户要求仅做基本功能与两条SQL；未运行当前制品完整99条、完整CTest或复杂恢复矩阵。本次最后仅改文档，进行内容、链接和diff核对，复用上述代码制品证据，不重复引擎回归。

## 剩余 Exchange 的完整数量与范围

以下是保存物理计划中的 Exchange 定义计数；Spark排除ReusedExchange引用，实际Stage另从事件日志统计，不能把两者等同。

| 查询/计划 | Hash | Broadcast | Gather | Range | 实际Stage |
|---|---:|---:|---:|---:|---:|
| Q14 cspark当前 | 43 | 6 | 14 | 0 | 65 |
| Q14 Spark默认 | 14 | 7 | 1 | 0 | 24 |
| Q14 Spark关闭广播、保留复用 | 31 | 0 | 1 | 0 | 34 |
| Q64 cspark当前 | 48 | 2 | 3 | 1 | 56 |
| Q64 Spark默认 | 4 | 13 | 0 | 1 | 20 |
| Q64 Spark关闭广播、保留复用 | 48 | 0 | 0 | 1 | 51 |

当前cspark两条图各有两个无Exchange Stage。原始计划中E表示Exchange身份，S表示Stage身份；身份不按编号连续出现，不能根据最大编号计数。

### Q14：63个Exchange

| 生产计算分组 | 全部Exchange编号 |
|---|---|
| cross_items及维表/重复分支 | E1/2/3/4/5/8/9/10/11/14/15/16/17/18/20/95/96/101/102/103/106 |
| 主查询三渠道Join | E19/21/22/23/24/62/65/66/105/107/108/109 |
| avg_sales事实输入Hash | E25/27/29 |
| 三渠道销售分组 | E34/77/120 |
| avg_sales六条结果链 | E31/32/33、E41/42/43、E74/75/76、E84/85/86、E117/118/119、E127/128/129 |
| ROLLUP | E130/131/132/133/134 |
| 最终结果 | E135 |

| 具体机会 | 当前根因及Spark对照 | 后续主要归属 |
|---|---|---|
| E32/42/75/85/118/128，六处再次Gather | Complete AVG已为单Task；ScalarSubquery仍无条件Gather。Spark只有一次SinglePartition后完成最终AVG/标量结果 | Dataset单分区保证及Gather满足；RDD核对具体域 |
| E22/65/108，SemiJoin后同item键Hash | E19/62/105已建立左侧item分布；当前传播白名单不含LeftSemiJoin | Dataset保留左侧分布的证明；RDD兼容校验 |
| E15/17/101/103，同品牌三列再次Hash | INTERSECT前后保留三列值，但隐藏Hash列裁剪后重算；未证明集合算子/复合表达式分布。Spark的NULL安全物理键可能展开为coalesce/isnull，不能机械对比算法 | Dataset集合输出属性、复合键表达式及NULL契约 |
| 六套avg_sales结果链的15个重复Exchange候选 | 完整离线Stage指纹为三组各六份；adapter为多消费者clone标量子图；Gather未开放复用，AVG/ScalarSubquery/可失败表达式祖先证明未补。Spark使用ReusedSubquery | Dataset物理准备的已有边界等价复用，保留参数/基数/错误及输出生命周期 |
| E95/96/101/102/103/106与E9/10/15/16/17/20 | web引用多了整数/NULL占位列与投影组合，最终裁掉；内部规范化不等价，不能直接宣称六个已可省 | C++关系列裁剪/投影组合，随后Dataset复用 |
| E130–134五路ROLLUP | 当前逐set建立四个Hash和总计Gather，总计另有无Exchange的S63；Spark为Expand加一次包含grouping_id的分组Hash | 语义展开与Dataset物理降低，保留合成NULL/真实NULL及重复set行袋 |

E34/77/120来自不同渠道的完整分组，当前需保留，Spark也有对应三条Hash。E135承担最终TopK结果汇总，职责不能删除。其他日期→item、item→日期等换键交换在当前Hash策略下需要保留，改变广播选择才可能减少搬运。item的E3/21/107还存在输出宽度/排列差异，不能按同表名直接合并。

### Q64：54个Exchange

| 生产计算分组 | 全部Exchange编号 |
|---|---|
| 维表输入与预连接 | E1/2/3/5/7/11/21/23/26/27/29/30/33/59 |
| 主事实链两份前缀/分支 | E4/6/8/9/10/12/17/20/22/24/25/28/31/32/34/36/58/60/62/63/66/69/70/72/74 |
| cs_ui Join/聚合/内部排序 | E13/14/15/16/18/53/54/56 |
| cross_sales聚合 | E38/76 |
| 最终自连接 | E77/78 |
| 全局排序边界 | E79/80/81 |

| 具体机会 | 当前根因及Spark对照 | 后续主要归属 |
|---|---|---|
| E16/54 Gather与其后的内部Sort | cs_ui SQL无ORDER BY/LIMIT；BoundPlan n59/n163却恢复了PG物理顺序，SubqueryScan的restore_order是源码落点。Spark只有后续SortMergeJoin需要的分区内排序，没有该全局Gather | adapter区分语义要求；Dataset保留真正排序、消除无要求的物理Sort |
| E18/56再次按item分发 | E15/53最终分组本有item桶，内部Gather/Sort破坏布局；去掉后还需补聚合结果/Filter/Project的分布传播 | Dataset属性与满足，RDD落实 |
| E53/54/56/58/60分别重复E15/16/18/20/22 | 五组完整离线Stage指纹相同，SUM/退款加法及Sort/Gather祖先阻断复用；年份过滤前是公共前缀。E21为1999、E59为2000，二者不能合并 | Dataset已有输出等价证明；与排序消除项重叠 |
| 主链大量换键Hash | store→cdemo→hdemo→item/ticket→promo→item→income_band→sold_date→address→item→customer组合→current_hdemo→first_sales_date→first_shipto_date→current_address，单键沿用不能覆盖。Spark广播维表，关闭广播后Stage由20增到51 | Dataset广播/Hash成本选择，关系层提供合理Join树 |
| E27广播cd2、E28/66复合Hash及E29客户输入 | 当前先以婚姻状态不等式连接cd2，再用客户和cd2组合键Join；Spark先接customer，再按cd2键广播Join，婚姻状态不等式作残余谓词 | C++逻辑Join重关联；Dataset选实现，不能仅替换广播开关 |
| E38/76完整分组 | 当前输入按current_addr分布，不能证明15列完整分组共址。Spark连续广播保留item分布，分组含item所以无该聚合Shuffle | Dataset Join输出和聚合分布推导，依赖上游策略选择 |

E13/14复合item/order Hash不能自动满足E15按item聚合；Spark广播returns后仍保留按item合并的Hash。E77/78当前从15列Hash改到最终三列Join，不能直接省，Spark也保留两侧交换；可另行考虑聚合提前选合法分组键子集，但属于分布选择而非已满足判断。E79/80为Range边界min/max汇集与广播，E81为Range分发；Spark也有范围建立与全局排序工作，不能根据文本缺少两个Exchange就宣称两个职责可删。

## 后续边界与复现入口

上述历史清单是实施前只读分析：可消除表示SQL与现图显示没有该额外分发需求；候选仍需等价及实现证明，均未生成新执行图验收。重分区消除、结果复用和策略改变互有重叠，不能相加为承诺Stage数或耗时；原始Q64为空，不作为大规模效果证明。

本轮 Dataset 迁移和直接优化结果见本文前半部；剩余机会仍按[分层设计](../design/data-description.md)推进。语义排序交接和Join顺序各留在adapter与逻辑层，RDD保留具体分区校验，继续只复用已有独立执行/发布边界。采用基本功能和两条SQL验证，不用构造场景替代原SQL收益证据。

详细本地证据位于本worktree的 `runs/q14-q64-stage-comparison/`，该目录被Git忽略，不随分支合并自动复制：

- `remaining-exchange-analysis.html/json`：117项生产键、消费者、判断与Spark对应；`q14/q64-exchange-inventory.json`为逐项原始提取。
- `q14/q64-current-execution.json`、`q14/q64-current-classification.json`：最终图及完整结构指纹，候选不等同可执行复用证明。
- `spark/q14-default-physical.txt`、`spark/q64-default-physical.txt`及no-broadcast计划、timing和原事件日志：实际Spark 3.5.2对照。
- `exchange-final-q14-q64/report.json`、`hash-satisfaction-final-q14-q64/report.json`及对应telemetry下execution.plan：原始SQL与最终制品结果。
- `hash-satisfaction-core.log`、`hash-satisfaction-final-basic3.log`、两轮final-artifacts及summary：聚焦验证和制品摘要。

主线合并可复用上述分支证据，但有源码冲突或组合风险时按实际影响选择基本验证，不把分支测试报告称为合并后全仓验收。合并窗口确认提交已包含并保留所需本地证据前，不清理本worktree或runs。历史证据仅证明对应制品，不替代本轮新制品验收。
