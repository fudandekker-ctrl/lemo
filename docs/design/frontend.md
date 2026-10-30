# PG frontend 整体设计

本文细化[总体设计](README.md)的前端职责。主链路为：PG 编译接入 → 自有 C++ 关系计划/分布式规划与 AQE → C++ Worker/DuckDB。T02 等任务卡保存历史切片；当前状态见[开发进展](../development/README.md)，实现和验证不能从本文目标推断。

## 1. 目标和边界

真实 PostgreSQL 17.4 服务及 backend 进程保留连接、认证、协议、会话、解析、绑定、改写和初始优化。Spark 对应的后端关系优化、分布式物理规划和 AQE 在 cspark 的 C++ 主体内持续迁移；本设计不接入 JVM Catalyst/Spark Driver/Executor 或 JNI 计算路径。业务查询编译后在 Portal 执行分派层接管，由 adapter 转公共计划交 cspark master/worker。PG 的本地执行、数据存储及事务不承担业务数据职责。PG 元信息/会话事务仍正常服务编译与协议。

允许维护 PG core 补丁和必需公共/上下游接口。模块职责保持清楚，早期允许契约协同演进；成熟后通过稳定契约减少内部修改传播。拆文件、依赖或独立构建仅为辅助。

## 2. 调用链与接管

Simple：exec_simple_query → analyze/rewrite → pg_plan_queries → PortalDefineQuery → PortalStart → PortalRun。

Extended：Parse 保存 Query/CachedPlanSource；Bind 经 GetCachedPlan 取得初始计划并调用 PortalStart；Describe 返回已固定结果类型；Execute 调用 PortalRun，未完成则 PortalSuspended，后续 Execute 继续原 Portal。

业务入口使用明确的外部执行标记与 Portal 策略。SELECT 保留 PG 原始计划；受限 INSERT 经 PG 原生解析/绑定后，规划输入 SELECT 并附加固定目标契约及目标权限，业务入口不生成 PG ModifyTable，也不包装 CustomScan。PortalStart 在 ExecutorStart 之前分派：业务分支经 adapter 转公共计划、准备 Schema 和运行状态；PortalRun 由专属引擎提交/取批，不调用 PG Executor。普通 PG 本地系统查询继续原路径。业务计划进入 Executor 时 core 强制报错，禁止回退。

可缓存标记/描述与运行句柄分开，复制和缓存重建须验证。PlannedStmt 保存 externalExecution 与 externalBindings（编译期稳定表结构描述、全局排序要求及 converter 输出签名），不保存运行句柄；PortalStart 只从这些描述转换，不再次读取远端 head。Bind/Describe 不提交任务，首次实际 Execute 获取一次执行读取上下文、刷新固定版本并提交一次，分批/限行消费保持同一查询。

SELECT 的 Portal 准备直接读取本次 adapter 已生成 owned handle 的固定输出 Schema，完成描述构造后释放；不为读取 Schema 再对 wire 做一轮整图编解码。wire 复制和 PG 描述分配由 PG_TRY/PG_FINALLY 保证清理，运行对象仍按 Portal 独立建立，不跨缓存计划保存。

### 来源描述与执行读取的生命周期

绑定描述与本次执行版本分开：`get_bindings` 在无缓存种子时通过 `read_context` 取得来源，缓存种子路径复核 PG 映射；首次实际执行由网关刷新来源及写入目标，保持原 Schema，master 再校验固定身份。Describe/PortalStart 不提交计算，但不能据此声称所有元信息访问都无 pin 副作用。

PG 的 `Context`/owned plan 和 Portal 运行 Session 只拥有本地对象或远端 Query/游标身份。`cspark_pg_context_free` 不执行元信息 release；Session 清理的 cancel/close_result/release 也不携带来源 read_id。Query 消费租约只兜底查询与结果清理，不能用来证明来源 pin 已退出。来源保护、当前 resident 保守保留及未来释放职责统一见[读取生命周期](metadata.md#描述版本与读取持有)。

绑定失败、断线或 backend 被杀不能作为来源持有已释放的证据；提交结果未知仍按原 Query 身份核对，不通过换请求刷新版本来继续同一次执行。PG 本地事务结束不承担内部/外部来源的文件回收职责。

## 3. 分层与所有权

- PG core 补丁：Portal 策略、分派回调、业务计划标记、Executor 围栏、清理及 EXPLAIN 分派。
- resident.c：PG hook、业务归属、权限和能力门禁、Foreign Table 元信息映射；保留改写/常量折叠前检查。
- plan_adapter.c：PG Query/Plan/Expr → 纯 C 描述；分析阶段调用共享定型并映射结果描述，执行准备阶段转换实际计划和参数。
- pg_operator_graph.cpp：纯 C 算子描述 → 公共 BoundPlan（存在未降低语义时为 v7）；pg_adapter.cpp 保留旧描述兼容。无 PG 内部对象。
- runtime.c：Portal 私有状态、结果描述/Slot、限行/EOF、DestReceiver 调用及幂等清理，无业务 EState/PlanState。
- pg_gateway.cpp：后端 RPC、固定上下文、查询/游标身份、批次序号、续租、取消和释放。
- 公共模块：类型、Schema、SourceSnapshot、查询计划/表达式和协议；Stage/Task 与运行状态仍归后端。

分析 hook 在 PG 缓存结果描述之前调用同一 C++ converter 的类型推导；以合法 PG coercion 节点映射输出 OID/NUMERIC typmod，保持 PG 函数签名及 sort/group 元数据正确，保留原始 SQL 和来源定义。输出签名随缓存计划保留，最终公共投影显式恢复该签名，防止 PG 常量折叠缩窄结果精度；Portal 再从公共输出 Schema 映射同一描述，语句 Describe、Portal Describe 和实际返回不得各选一套结果规则。编译和定型不提交任务，不绑定 Worker/Attempt。整数及 DECIMAL `/` 按采用的 DuckDB 规则转换为 DOUBLE 运算；AVG 的公共结果签名与降低结果一致；SUM/COUNT 状态及 NULL 保护由 master 构造，复用须保留完整聚合身份。

两段 adapter 控制 PG ERROR/longjmp 和 C++ 异常边界。PG 指针、OID 和回调不跨服务；C++ 异常在窄 ABI 内捕获，后台线程不调用 PG API。

聚合适配保留原函数身份、参数、DISTINCT、FILTER、类型与可空性，结果签名须与缓存 Describe 和 Portal 一致。master 按完整聚合调用与参数身份建立状态、降低 FILTER 和 AVG 等关系语义，不能将普通 COUNT 与 COUNT DISTINCT 合并。分布、完整组与 partial/merge 选择归 master；具体聚合签名、去重、窗口及参数组合的支持范围由[能力矩阵](../development/capabilities.md)和[聚合契约](../reference/aggregation.md)维护。编译期语义使用 BoundPlan v7，Worker 只接受降低后的可执行 LocalPlan，版本按实际能力选择。

<a id="semantic-admission"></a>
### 类型语义接入与方言规范化（目标）

类型/局部计算采用[标准设计的固定DuckDB基准](README.md#type-computation-contract)；本节只细化PG接入，当前兼容差异及待迁移项见[差异清单](../reference/type-semantics-differences.md#semantic-baseline-migration)。PG可解析某种SQL或DuckDB存在同名函数均不构成准入证明。

1. **解析/绑定。** PG保留名称解析、参数推断、重载和权限。adapter核对其绑定是否能准确表达采用的语义；需要不同参数/结果规则时在相关PG折叠和缓存Describe前通过合法coercion/函数绑定规范化。若PG原生绑定过早拒绝所需签名，须明确增加对应前端绑定入口/补丁或继续拒绝，不假定后置adapter可以补救解析失败。不篡改原始SQL或来源列定义。
2. **统一定型。** 公共推导固定输入/结果、共同类型、CAST和nullable，再映射PG OID/typmod及sort/group属性。Statement Describe、Portal Describe和实际返回共用该签名；绑定参数不得使返回Schema随值改变，依赖参数值才能决定返回类型的签名须限制或重编译并遵守协议。无对应PG类型/编码的新类型须先完成映射或拒绝，不用text冒充。
3. **常量与求值。** 先审计PG analyze/rewrite/planner各阶段的常量折叠和函数内联，再确定最早必要的规范化点。对数值舍入、除零、文本locale等差异，常量/列/参数应满足同一采用规则；不能通过先执行未知用户函数来验证。CASE/FILTER等受保护分支和函数参数求值次数必须保留；未能证明一致的入口明确限制。
   业务初始规划的PG预排序聚合必须服从[聚合输入求值边界](../reference/sql-foundations.md#aggregate-input-evaluation)：planner调用内临时关闭，异常也恢复会话原值，避免把DISTINCT参数投影移到自有NULL/FILTER保护之前。SQL显式排序/截断和MATERIALIZED计算边界不因此删除。
4. **会话与方言。** 方言别名、语法糖及默认参数在前端解析/规范化，公共计划保存解析后函数身份和精确类型；有语义影响的timezone、collation、日期解析等上下文按实际能力固定并随计划/执行传递，或在前端限制。缓存键/依赖及重放核对相关上下文；Worker不从本机会话重新猜方言，不解释业务SQL。当前仍只有PG入口及受限文本/日期语义，不宣称已有多方言模式。
5. **来源与输出。** Catalog/原生外部格式提供固定Schema与字段身份；PG OID/typmod只是该Schema的接入表示。各来源读写能力分别登记，参数解码、文本/二进制结果编码处理NULL、非有限值及精度，不把传输格式误当计算语义。PG本地系统/会话查询继续原生PG执行，其范围与远端业务计算清楚区分。
6. **函数与依赖。** 内置函数保留原声明ACL身份；安全SQL UDF仅在依赖/权限完成且可证明安全时展开为公共表达式。CREATE OR REPLACE、撤权、search_path及相关Schema变更要触发失效或执行前拒绝；原生UDF解析出实现摘要交Worker核对。定义权威、缓存失效和持久重放未闭环前不开放通用注册。

当前分析hook与Portal已共用部分公共推导并保存结果签名，但这不证明所有PG绑定/折叠都采用了目标语义。后续分别验证Simple/Extended、常量/列/参数、两种Describe、文本/二进制返回、上下文变更及替换/撤权；Bind/Describe不调度计算，业务执行不回退PG Executor。

### 3.1 PG 描述到 C++ 关系语义

通用去关联及关系降低由 master 拥有。adapter 从 PG 已绑定 Plan 导出原子查询生产者、Scalar/Exists/Any/All/TrueOnly 消费、完整类型化捕获、共享定义归属，以及聚合/FILTER、去重、切片、ProjectSet 和已确定的求值需求。master 统一完成域传播、NULL-safe 回接、空全局聚合恢复、量词三值逻辑、聚合分解/复用和错误守卫；这些必须降低不受可选优化开关控制。编译期表示见 [BoundPlan v7](../reference/protocols/bound-plan.md#v7-原始语义与编译期元数据)，实现与验证状态见[全量迁移记录](../work-items/adapter-semantic-migration.md)。

类型/Schema 推导、PG 表示规范化和权限检查保留前端职责。以下描述已采用 SQL 语义；通用关系变换由 master 完成，adapter 保留原绑定及消费边界。

有限消费者的关系改写由 master 在可选优化前统一处理：延迟错误 VALUES 的前缀裁剪、标量守卫投影与 Sort/Limit 的调整，以及窗口有限消费的需求证明检查。adapter 保留原表达式和关系边界，不在出站图中预先执行这些变换。共享生产者不能按单个消费者裁剪；OFFSET 跳过行上的显式兼容错误检查仍须保留。实施范围与剩余迁移见[全量迁移记录](../work-items/adapter-semantic-migration.md)。

当前正常入口从 PlannedStmt/Plan 导出纯 C 算子图，分析 hook 复用 C++ 推导固定 Describe。PG 按自己的机制规划，adapter 负责翻译，cspark 在接收自有关系图后独立优化与规划；该路径符合确认的职责边界，直接 Query 导出不作为既定目标。Query 的绑定和查询层级可以辅助语义转换；adapter 不替后端选择 Join 顺序或分布策略。PG 的物理算法不冻结 cspark 的实现选择，SQL 的类型/NULL、重复行及排序/LIMIT 等语义必须保留。具体边界见[总体设计](README.md#计划分层与执行主链路)和[数据分层](data-description.md)。

转换基础围绕现有 PlanContext、GraphBuild、View/GraphAdapter 提取：查询作用域、真实来源及引用绑定、CTE/InitPlan/SubPlan 解析、带 Schema 的子图结果、稳定输出属性映射及共享图构建/校验。显示名称不替代属性身份；内层排序/LIMIT、外层引用、NULL、基数和求值时机必须明确。基础类用于实际语义转换，不重新承担全局优化，也不在 frontend 内访问 Worker/Attempt。

普通 FROM 派生表和安全 CTE 沿原路径转换：`QueryScope` 区分每层 rtable 与真实来源身份；子查询先定型，再按 resno 更新外层 Var 并重解算术、聚合与 CAST。CTE 采用 PG 17.4 inline_cte 同样的词法层级匹配/外层层级调整，默认不可变多引用或显式 NOT MATERIALIZED 的非易变 SELECT 可安全内联；显式 MATERIALIZED 的不可变 SELECT 保留查询内共享根，不将共享执行误当普通复制。来源签名在 PG 扁平 rtable 形成后重新对应，执行时继续复核固定 Schema 和权限。

计划导出接通 SubqueryScan 的独立 subplan 与位置引用。C 层子图结果携带输出位置的排序属性，C++ 现有 View 携带真实 Schema、类型/可空性及字段映射；作用域、节点、表达式深度仍有上限。PG 辅助 Sort 只提供属性，不强迫 C++ 采用 MergeJoin/有序聚合；排序经过投影按字段位置重绑定，在内层 LIMIT/派生边界重建公共 Sort，最外层 SQL 排序仍由原始查询要求独立固定。该交接沿用 BoundPlan、LocalPlan 与 Dataset/RDD 主链路；存在未降低语义时使用 BoundPlan v7，具体版本由[协议参考](../reference/protocols/bound-plan.md)维护，不新增物化权威或 AQE 规则。逻辑属性到未来物化结果的对应仍由后端演进，当前不声称完整逻辑/物理分层。实现、真实用例与限制见作用域和派生关系交付。

跨 ABI 只传自有值描述，跨服务不传 PG 指针/OID 内存结构。PG 已接受某种 SQL 不代表 C++ 能执行，转换后须校验公共计划能力；C++ 已有算子也不代表 PG 描述已接通。普通函数和数值类型推导继续共用公共契约，禁止建立仅供 Describe 的另一套公式。

USING/NATURAL 沿 PG 已绑定的 Join 条件、列序和别名表达式转换，owned 定型前使用 PG 的 Join alias 展开保留 FULL COALESCE 与 nullingrels。派生输入类型变化后重解 Join 自动生成的隐式共同类型转换，用户显式 CAST 保留；正常 PG 规划后的列槽仍按既有规则转换，后端 Join 和协议不变。当前范围与证据见 [USING/NATURAL](../work-items/join-using-natural.md)。

纯 RANK/DENSE_RANK/ROW_NUMBER spec 按固定 PG support 回调的帧无关契约转换，不套用聚合帧限制；offset 表达式准入、PG 原表达式预处理及混合聚合帧门禁保留，见[排名帧记录](../work-items/ranking-and-distinct.md)。

LAG/LEAD 按一至三个参数转换为 LocalPlan v45 的同 spec offset 向量；派生类型变化后刷新 PG 多态窗口结果/共同类型，原 OID 权限仍在 Portal 重检。值、偏移、默认值需通过不失败求值门禁，以兼容 PG 按需求值与 DuckDB 提前参数计算；frame offset 的独立检查及混合聚合帧门禁保留。见[标准契约](../reference/sql-semantics.md#lag-lead-v45)与[验证](../work-items/lag-lead.md)。

PG Unique 的全部输出均为键时转换为完整分组去重；有非键输出时按输入排序属性降低为已有 ROW_NUMBER、Filter、Project，保留 DISTINCT ON 的完整首行及内外排序/LIMIT。临时字段受原宽度预算约束，输出剔除；不增加公共协议或后端算子，见[选首行记录](../work-items/ranking-and-distinct.md)。

UNION ALL 在同一路径内接通：分析阶段从内向外统一各 SetOperationStmt 的公共 OID/NUMERIC typmod 与输出位置，PG 继续规划；C adapter 导出 Append/MergeAppend 的分支及位置输出，C++ adapter 将各分支投影到统一 Schema，再使用已有 UnionAll。PG MergeAppend 的排序只作为属性保留，在分支 LIMIT 等语义消费处恢复真实 Sort，不固定 DuckDB 的本地实现。分支类型协商复用公共数值共同类型，精确 DECIMAL 超出 38 拒绝；nullable 为各分支的 OR，采用已有投影可空性扩宽规则。PG 裁掉分支后，出站图只保留实际扫描来源，但原权限检查不省略。常量关系、DISTINCT 与集合操作的当前支持范围见[能力矩阵](../development/capabilities.md)，不从旧 Append 适配范围推断当前准入。

### 3.2 自有计划到物理执行与 AQE

frontend 输出拥有关系语义的 C++ 公共计划；master 负责合法规则、物理属性、Exchange 与实现选择，再经现有 Dataset/RDD/Stage/Task 链路生成片段。当前 master 的图入口先完成必须的聚合、窗口、去重、系列、切片、子查询及消费需求降低，清理编译期元数据并验证可执行图，再对计划副本执行有界关系规则，独立选择已有 Join/聚合/Sort/Limit 的分布要求，最后生成 Dataset 和 Task 局部片段；类型和来源 Schema 不由规则重新解释，实际 Attempt 与 AQE 统计仍在调度/物化权威中绑定。公共关系图复用 LocalPlan 容器的实现事实与逻辑/物理职责分开记录，演进契约见[标准设计](README.md#plan-evolution)。 Spark v4.0.1 的独立计划类型、输出属性重写、logicalLink 与 AQE 物化关联已完成[源码对照](../history/architecture-snapshot-2026-10-27.md#spark-planning-source-review)；演进沿现有降低边界保持身份与来源关联，不要求 adapter 改为 Query 直接导出。

关系、物理属性和字段映射的有效契约见[数据分层](data-description.md)，当前源码链路见[前端参考](../reference/frontend.md)。前端继续沿 Portal/PlannedStmt → C 描述 → BoundPlan 路径；公共关系图复用 LocalPlan 存储不意味着前端承担 Task 分区/端口规划，也不要求另建 AST。原首个 Join 切片方案保留为[历史基线](../history/architecture-snapshot-2026-10-27.md#plan-layering-current)，不规定后续实施顺序。

AQE 发生在 C++ master，使用当前有效物化结果及运行时统计修订未执行部分；不会回到 PG 执行 SQL、调用 JVM Catalyst，或让 DuckDB 改写全局分布。目标需要保留关系属性到物理子图/物化结果的对应；已有受限改写不能宣传为通用重规划。DuckDB 只在 Worker 内绑定任务边界输入和类型化局部计划，不需要 JNI，详见[物理重规划边界](master.md#adaptive-plan-evolution)。

## 4. Portal、结果及取消

Portal 持有独立引擎状态而非 QueryDesc/EState。结果通过公共类型转换为 PG Datum/虚拟 Slot，调用 DestReceiver startup/receiveSlot/shutdown，复用 PG 文本/二进制与 RowDescription。CommandComplete、PortalSuspended、Sync/ReadyForQuery 继续由原生协议循环发送。

每次 Execute 不超过限行，保留未消费批次，明确 EOF；重复 Execute 不重新提交。描述类型在 Parse/Describe 前固定，执行时核对全部来源 Schema/字段身份。权限在执行准备及首次提交前显式复核。

等待循环处理 CHECK_FOR_INTERRUPTS，不在信号处理器中 RPC。PortalFailed、Close、事务/子事务回滚、断线及退出均执行远端清理；失败不能照搬 PG Executor 的“靠本地事务回收”假设。先摘除句柄，再幂等取消/关闭/释放，错误不覆盖原错误。backend SIGKILL 由 master 租约兜底。

### Portal、辅助线程与错误出口

| 边界 | 所有者与要求 |
|---|---|
| 缓存计划 → Portal | PG 保存可复制标记/描述；PortalStart 建立本 Portal 的 owned 计划、参数副本及结果描述，不缓存 Session 指针 |
| Portal → 首次执行 | 实际正向取数或写执行前检查权限与允许的事务模式，再创建 Session；取数次数为零不等于 SQL 的 LIMIT 0，两者不能用同一副作用假设替代 |
| PG backend → 网络辅助线程 | 窄 C ABI 转自有值并捕获异常；辅助线程不调用 PG API、继承屏蔽信号，完成通知只唤醒 backend，不携带 RPC 成功权威 |
| 执行错误 → PG | 结构化 SQLSTATE 在原边界保持；未知错误不按文本猜类型，计算、提交未知和消费失败分别报告 |
| Portal 结束/失败 → 清理 | 先摘除本地句柄，再等待辅助工作退出并幂等取消/关闭/释放；清理错误不替换原错误，来源 pin 另按元信息合同处理 |

结果批次重放只覆盖当前游标最近序号，不提供客户端事务级 exactly-once 或跨断线恢复。SELECT 消费错误不重跑已成功执行；内部 INSERT 中断可能处于原生提交结果未知，须保留 operation 核对，不能由 PG ROLLBACK 宣称业务回滚。

现有关系/函数 ACL 检查和 PG 缓存依赖分别承担权限与失效，不构成任意 UDF/远程身份系统已完成的证明。参数、两种 Describe、缓存失效与来源刷新须保持同一类型签名；尚未闭合的会话语义、函数替换/撤权组合仍由[类型语义迁移](../reference/type-semantics-differences.md#semantic-baseline-migration)及[函数准入](../reference/sql-foundations.md#函数内联与尚未实现的扩展)界定。

## 5. 旁路与范围

普通业务 EXPLAIN 转换/展示但不提交；EXPLAIN ANALYZE 经专属路径远端执行，不调用本地 Executor。SQL PREPARE/EXECUTE 与前向 DECLARE/FETCH/CLOSE 接入 Portal 分派；SCROLL/WITH HOLD、SPI/函数包装、COPY/CTAS 等未支持路径明确拒绝，不退回本地业务扫描或写入。

外部参数沿用 PG 类型推断、Bind 文本/二进制解码及 SQL PREPARE/EXECUTE 的 ParamListInfo。PG 初始规划不使用绑定值做常量折叠，避免 NULL/false 折叠改变支持形状。分析后先做值无关的类型及表达式检查；PortalStart 的 adapter 将 PARAM_EXTERN 复制为 Portal 私有的带类型 Const，再转换成公共计划常量。共享 Query/PlannedStmt 不被改写，也不携带运行绑定值；不同 Portal 独立，后续 Execute 沿用已转换计划与同一次后端查询。PG Result 的参数门控条件转换为公共过滤条件，不调用 PG ExecQual。PARAM_EXEC 按生产者定义作用域与完整捕获位置转换为 owned 绑定；缺失、类型不匹配、越界作用域或不支持类型明确报错。

参数层沿用公共类型、表达式和固定读取边界，具体签名与限制见[能力矩阵](../development/capabilities.md)及[参数操作](../guides/deployment/frontend.md#外部参数)。参数复制、wire 和错误清理由 Portal 内存上下文与清理回调管理；Bind/Describe 不提交计算。TableDefinition 的历史物理字段保留兼容，公共出站计划仍拒绝物理来源；这不等于已完全拆分逻辑/物理表类型。

### 5.1 内部表 SELECT 与单语句 INSERT

内部表使用已有 Foreign Table 映射及固定读取上下文，来源解析由入口层选择自有 InternalTableFormat。INSERT 首期只接受完整有序目标列、精确类型的受支持 SELECT；目标必须注册为内部表。PG 解析绑定原始 INSERT，检查目标 INSERT 和输入 SELECT 权限；adapter 规划输入 SELECT，保存只含逻辑名称、Schema 和固定版本的目标 binding，目标权限追加到 PlannedStmt 并在实际 Execute 复核。目标 trigger/rule/check constraint、默认/生成列展开、RETURNING、ON CONFLICT、VALUES 和行级修改明确拒绝，不落回 PG Executor/FDW writer。

公共 StatementPlan 包含输入 BoundPlan 和可选单一 INSERT target；SELECT 保持原 wire。PortalStart/Bind/Describe 只适配并固定输出描述，INSERT 返回 NoData。首次实际 Execute 按当前执行上下文刷新输入及目标版本、检查 Schema，然后提交一次。master 使用入口注入的写入解析/发布回调，执行已有 WriteTable sink、选择有效 Attempt，再交内部 transaction；不在 master 内解释原生事务或链接事务实现。持久回执确认后才返回 INSERT 0 N。append 的并发重试由内部 transaction 承接；PG 校验同一 operation/table ID 及提交版本大于固定目标版本，允许多轮追加后得到更大的 revision。查询输入仍保持固定快照。同一 Portal 重复 Execute 不重复提交，新的 PREPARE Execute 使用新操作身份。

内部 INSERT 只允许 writable autocommit、READ COMMITTED；显式事务及多语句 Simple Query 批次拒绝，不把 PG COMMIT/ROLLBACK 绑定为内部表事务。普通 EXPLAIN 无副作用；EXPLAIN ANALYZE INSERT 拒绝。业务 Executor 和 CustomScan 计数继续为零。

取消与发布在 master 的查询锁下裁决，进入 publication 之前可取消；进入之后 RPC 在锁外进行，取消、消费租约和正常停止不能把已提交结果改成 cancelled。写入中断或提交确认未知保守报告 08007 并保留操作 ID；版本冲突返回 40001。backend 最近操作身份可通过只读 cspark.last_write_operation 查询，在语句错误后保留；backend 死亡后需依据持久日志核对，不承诺跨连接自动恢复。未知不能据此换身份重写或删除文件。

## 实现、操作与验证入口

当前实现分层见[前端参考](../reference/frontend.md)，部署和升级见[前端指南](../guides/deployment/frontend.md)，支持范围只在[能力矩阵](../development/capabilities.md)维护。协议见[frontend–master](../reference/protocols/frontend-master.md)，历史接入与验收见[工作项](../work-items/README.md)。

关联 COUNT DISTINCT 单直接列也由 master 降低；完整分组去重不以分区局部计数相加，缺组仍恢复0。范围与证据见[去重计数迁移](../work-items/adapter-distinct-boundary.md)。
