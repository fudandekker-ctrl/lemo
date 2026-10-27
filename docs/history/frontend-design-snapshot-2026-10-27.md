# 前端设计整理前快照

> 历史快照：整理前的文档，保留原始基线、反例、临时范围与验证引用。保留早期窗口、子查询等接入过程；当前支持见能力矩阵。 本页不定义当前架构、当前能力或后续任务；当前入口见[文档导航](../README.md)。


更新日期：2026-10-26。本文是[总体设计](../design/README.md)第 3 节的详细设计。当前目标由用户确认：PG 编译接入 → 自有 C++ 关系计划/分布式规划与 AQE → C++ Worker/DuckDB。T02 等任务卡保存历史切片；当前状态见[开发进展](../development/README.md)，实现和验证不能从本文目标推断。

## 1. 目标和边界

真实 PostgreSQL 17.4 服务及 backend 进程保留连接、认证、协议、会话、解析、绑定、改写和初始优化。Spark 对应的后端关系优化、分布式物理规划和 AQE 在 cspark 的 C++ 主体内持续迁移；本设计不接入 JVM Catalyst/Spark Driver/Executor 或 JNI 计算路径。业务查询编译后在 Portal 执行分派层接管，由 adapter 转公共计划交 cspark master/worker。PG 的本地执行、数据存储及事务不承担业务数据职责。PG 元信息/会话事务仍正常服务编译与协议。

允许维护 PG core 补丁和必需公共/上下游接口。模块职责保持清楚，早期允许契约协同演进；成熟后通过稳定契约减少内部修改传播。拆文件、依赖或独立构建仅为辅助。

## 2. 调用链与接管

Simple：exec_simple_query → analyze/rewrite → pg_plan_queries → PortalDefineQuery → PortalStart → PortalRun。

Extended：Parse 保存 Query/CachedPlanSource；Bind 经 GetCachedPlan 取得初始计划并调用 PortalStart；Describe 返回已固定结果类型；Execute 调用 PortalRun，未完成则 PortalSuspended，后续 Execute 继续原 Portal。

新增明确的外部业务执行标记与 Portal 策略。SELECT 保留 PG 原始计划；受限 INSERT 经 PG 原生解析/绑定后，规划输入 SELECT 并附加固定目标契约及目标权限，业务入口不生成 PG ModifyTable，也不包装 CustomScan。PortalStart 在 ExecutorStart 之前分派：业务分支经 adapter 转公共计划、准备 Schema 和运行状态；PortalRun 由专属引擎提交/取批，不调用 PG Executor。普通 PG 本地系统查询继续原路径。业务计划进入 Executor 时 core 强制报错，禁止回退。

可缓存标记/描述与运行句柄分开，复制和缓存重建须验证。PlannedStmt 保存 externalExecution 与 externalBindings（编译期稳定表结构描述、全局排序要求及 converter 输出签名），不保存运行句柄；PortalStart 只从这些描述转换，不再次读取远端 head。Bind/Describe 不提交任务，首次实际 Execute 获取一次执行读取上下文、刷新固定版本并提交一次，分批/限行消费保持同一查询。

SELECT 的 Portal 准备直接读取本次 adapter 已生成 owned handle 的固定输出 Schema，完成描述构造后释放；不为读取 Schema 再对 wire 做一轮整图编解码。wire 复制和 PG 描述分配由 PG_TRY/PG_FINALLY 保证清理，运行对象仍按 Portal 独立建立，不跨缓存计划保存。

## 3. 分层与所有权

- PG core 补丁：Portal 策略、分派回调、业务计划标记、Executor 围栏、清理及 EXPLAIN 分派。
- resident.c：PG hook、业务归属、权限和能力门禁、Foreign Table 元信息映射；保留改写/常量折叠前检查。
- plan_adapter.c：PG Query/Plan/Expr → 纯 C 描述；分析阶段调用共享定型并映射结果描述，执行准备阶段转换实际计划和参数。
- pg_operator_graph.cpp：纯 C 算子描述 → 公共 BoundPlan v4；pg_adapter.cpp 保留旧描述兼容。无 PG 内部对象。
- runtime.c：Portal 私有状态、结果描述/Slot、限行/EOF、DestReceiver 调用及幂等清理，无业务 EState/PlanState。
- pg_gateway.cpp：后端 RPC、固定上下文、查询/游标身份、批次序号、续租、取消和释放。
- 公共模块：类型、Schema、SourceSnapshot、查询计划/表达式和协议；Stage/Task 与运行状态仍归后端。

分析 hook 在 PG 缓存结果描述之前调用同一 C++ converter 的类型推导；以合法 PG coercion 节点映射输出 OID/NUMERIC typmod，保持 PG 函数签名及 sort/group 元数据正确，保留原始 SQL 和来源定义。输出签名随缓存计划保留，最终公共投影显式恢复该签名，防止 PG 常量折叠缩窄结果精度；Portal 再从公共输出 Schema 映射同一描述，语句 Describe、Portal Describe 和实际返回不得各选一套结果规则。编译和定型不提交任务，不绑定 Worker/Attempt。整数及 DECIMAL `/` 按采用的 DuckDB 规则转换为 DOUBLE 运算；AVG 在公共图中展开为 SUM/COUNT 和 NULL 保护的最终除法，复用相同参数的聚合状态。

两段 adapter 控制 PG ERROR/longjmp 和 C++ 异常边界。PG 指针、OID 和回调不跨服务；C++ 异常在窄 ABI 内捕获，后台线程不调用 PG API。

聚合适配接通 STDDEV_SAMP 与单参数 COUNT DISTINCT：C 描述保留去重语义，数值重新定型/函数重解时保留 DISTINCT；C++ 聚合状态按函数、distinct 标志和参数身份区分，不能将 AVG 的普通 COUNT 与 COUNT DISTINCT 合并。STDDEV_SAMP 定型为可空 DOUBLE，COUNT DISTINCT 为非空 BIGINT，与缓存 Describe 和 Portal 一致。新聚合提升内嵌 LocalPlan 至 v3，外层 BoundPlan v4 沿用。排序/LIMIT、HAVING、派生表和安全 CTE 仍通过现有公共关系图转换；分布与 Complete/partial 选择由 master 决定。SUM/STDDEV DISTINCT、聚合 FILTER/ORDER BY、多参数/行值去重仍明确拒绝。验证以[本批记录](../work-items/architecture-evolution.md#complete-aggregates)为准。

<a id="semantic-admission"></a>
### 类型语义接入与方言规范化（目标）

类型/局部计算采用[标准设计的固定DuckDB基准](../design/README.md#type-computation-contract)；本节只细化PG接入，当前兼容差异及待迁移项见[差异清单](../reference/type-semantics-differences.md#semantic-baseline-migration)。PG可解析某种SQL或DuckDB存在同名函数均不构成准入证明。

1. **解析/绑定。** PG保留名称解析、参数推断、重载和权限。adapter核对其绑定是否能准确表达采用的语义；需要不同参数/结果规则时在相关PG折叠和缓存Describe前通过合法coercion/函数绑定规范化。若PG原生绑定过早拒绝所需签名，须明确增加对应前端绑定入口/补丁或继续拒绝，不假定后置adapter可以补救解析失败。不篡改原始SQL或来源列定义。
2. **统一定型。** 公共推导固定输入/结果、共同类型、CAST和nullable，再映射PG OID/typmod及sort/group属性。Statement Describe、Portal Describe和实际返回共用该签名；绑定参数不得使返回Schema随值改变，依赖参数值才能决定返回类型的签名须限制或重编译并遵守协议。无对应PG类型/编码的新类型须先完成映射或拒绝，不用text冒充。
3. **常量与求值。** 先审计PG analyze/rewrite/planner各阶段的常量折叠和函数内联，再确定最早必要的规范化点。对数值舍入、除零、文本locale等差异，常量/列/参数应满足同一采用规则；不能通过先执行未知用户函数来验证。CASE/FILTER等受保护分支和函数参数求值次数必须保留；未能证明一致的入口明确限制。
4. **会话与方言。** 方言别名、语法糖及默认参数在前端解析/规范化，公共计划保存解析后函数身份和精确类型；有语义影响的timezone、collation、日期解析等上下文按实际能力固定并随计划/执行传递，或在前端限制。缓存键/依赖及重放核对相关上下文；Worker不从本机会话重新猜方言，不解释业务SQL。当前仍只有PG入口及受限文本/日期语义，不宣称已有多方言模式。
5. **来源与输出。** Catalog/原生外部格式提供固定Schema与字段身份；PG OID/typmod只是该Schema的接入表示。各来源读写能力分别登记，参数解码、文本/二进制结果编码处理NULL、非有限值及精度，不把传输格式误当计算语义。PG本地系统/会话查询继续原生PG执行，其范围与远端业务计算清楚区分。
6. **函数与依赖。** 内置函数保留原声明ACL身份；安全SQL UDF仅在依赖/权限完成且可证明安全时展开为公共表达式。CREATE OR REPLACE、撤权、search_path及相关Schema变更要触发失效或执行前拒绝；原生UDF解析出实现摘要交Worker核对。定义权威、缓存失效和持久重放未闭环前不开放通用注册。

当前分析hook与Portal已共用部分公共推导并保存结果签名，但这不证明所有PG绑定/折叠都采用了目标语义。后续分别验证Simple/Extended、常量/列/参数、两种Describe、文本/二进制返回、上下文变更及替换/撤权；Bind/Describe不调度计算，业务执行不回退PG Executor。

### 3.1 PG 描述到 C++ 关系语义

当前正常入口从 PlannedStmt/Plan 导出纯 C 算子图，分析 hook 复用 C++ 推导固定 Describe。PG 按自己的机制规划，adapter 负责翻译，cspark 在接收自有关系图后独立优化与规划；该路径符合确认的职责边界，直接 Query 导出不作为既定目标。Query 的绑定和查询层级可以辅助语义转换；adapter 不替后端选择 Join 顺序或分布策略。PG 的物理算法不冻结 cspark 的实现选择，SQL 的类型/NULL、重复行及排序/LIMIT 等语义必须保留。具体边界见[总体设计第 3 节](architecture-snapshot-2026-10-27.md#3-前端与自有计划)。

转换基础围绕现有 PlanContext、GraphBuild、View/GraphAdapter 提取：查询作用域、真实来源及引用绑定、CTE/InitPlan/SubPlan 解析、带 Schema 的子图结果、稳定输出属性映射及共享图构建/校验。显示名称不替代属性身份；内层排序/LIMIT、外层引用、NULL、基数和求值时机必须明确。基础类用于实际语义转换，不重新承担全局优化，也不在 frontend 内访问 Worker/Attempt。

当前第一阶段在原路径内接通普通 FROM 派生表和安全 CTE：`QueryScope` 区分每层 rtable 与真实来源身份；子查询先定型，再按 resno 更新外层 Var 并重解算术、聚合与 CAST。CTE 采用 PG 17.4 inline_cte 同样的词法层级匹配/外层层级调整，默认仅单引用非易变 SELECT，显式 NOT MATERIALIZED 可多引用；不把默认多引用或 MATERIALIZED 误当普通复制。来源签名在 PG 扁平 rtable 形成后重新对应，执行时继续复核固定 Schema 和权限。

计划导出接通 SubqueryScan 的独立 subplan 与位置引用。C 层子图结果携带输出位置的排序属性，C++ 现有 View 携带真实 Schema、类型/可空性及字段映射；作用域、节点、表达式深度仍有上限。PG 辅助 Sort 只提供属性，不强迫 C++ 采用 MergeJoin/有序聚合；排序经过投影按字段位置重绑定，在内层 LIMIT/派生边界重建公共 Sort，最外层 SQL 排序仍由原始查询要求独立固定。BoundPlan v4、LocalPlan、Dataset/RDD 和现有 master/Worker 不变，不新增优化器、物化权威或 AQE 规则。逻辑属性到未来物化结果的对应仍由后端演进，当前不声称完整逻辑/物理分层。实现、真实用例与限制见[作用域和派生关系交付](../work-items/relational-scopes.md)。

跨 ABI 只传自有值描述，跨服务不传 PG 指针/OID 内存结构。PG 已接受某种 SQL 不代表 C++ 能执行，转换后须校验公共计划能力；C++ 已有算子也不代表 PG 描述已接通。普通函数和数值类型推导继续共用公共契约，禁止建立仅供 Describe 的另一套公式。

USING/NATURAL 沿 PG 已绑定的 Join 条件、列序和别名表达式转换，owned 定型前使用 PG 的 Join alias 展开保留 FULL COALESCE 与 nullingrels。派生输入类型变化后重解 Join 自动生成的隐式共同类型转换，用户显式 CAST 保留；正常 PG 规划后的列槽仍按既有规则转换，后端 Join 和协议不变。当前范围与证据见 [USING/NATURAL](../work-items/join-using-natural.md)。

纯 RANK/DENSE_RANK/ROW_NUMBER spec 按固定 PG support 回调的帧无关契约转换，不套用聚合帧限制；offset 表达式准入、PG 原表达式预处理及混合聚合帧门禁保留，见[排名帧记录](../work-items/ranking-and-distinct.md)。

LAG/LEAD 按一至三个参数转换为 LocalPlan v45 的同 spec offset 向量；派生类型变化后刷新 PG 多态窗口结果/共同类型，原 OID 权限仍在 Portal 重检。值、偏移、默认值需通过不失败求值门禁，以兼容 PG 按需求值与 DuckDB 提前参数计算；frame offset 的独立检查及混合聚合帧门禁保留。见[标准契约](../reference/sql-semantics.md#lag-lead-v45)与[验证](../work-items/lag-lead.md)。

PG Unique 的全部输出均为键时转换为完整分组去重；有非键输出时按输入排序属性降低为已有 ROW_NUMBER、Filter、Project，保留 DISTINCT ON 的完整首行及内外排序/LIMIT。临时字段受原宽度预算约束，输出剔除；不增加公共协议或后端算子，见[选首行记录](../work-items/ranking-and-distinct.md)。

UNION ALL 在同一路径内接通：分析阶段从内向外统一各 SetOperationStmt 的公共 OID/NUMERIC typmod 与输出位置，PG 继续规划；C adapter 导出 Append/MergeAppend 的分支及位置输出，C++ adapter 将各分支投影到统一 Schema，再使用已有 UnionAll。PG MergeAppend 的排序只作为属性保留，在分支 LIMIT 等语义消费处恢复真实 Sort，不固定 DuckDB 的本地实现。分支类型协商复用公共数值共同类型，精确 DECIMAL 超出 38 拒绝；nullable 为各分支的 OR，采用已有投影可空性扩宽规则。PG 裁掉分支后，出站图只保留实际扫描来源，但原权限检查不省略。纯常量业务分支、INTERSECT/EXCEPT 及其他原先拒绝的子计划仍不开放；后续普通 DISTINCT/UNION DISTINCT 的接通见本页末尾增量，见[交付证据](../work-items/architecture-evolution.md#union-all-slice)。

### 3.2 自有计划到物理执行与 AQE

frontend 输出拥有关系语义的 C++ 公共计划；master 负责合法规则、物理属性、Exchange 与实现选择，再经现有 Dataset/RDD/Stage/Task 链路生成片段。当前 master 的 v4 入口先对计划副本执行有界关系规则，再独立选择已有 Join/聚合/Sort/Limit 的分布要求，最后生成 Dataset 和 Task 局部片段；类型和来源 Schema 不由规则重新解释，实际 Attempt 与 AQE 统计仍在调度/物化权威中绑定。当前 v4 复用 LocalPlan 的事实与长线逻辑/物理职责分开记录，演进契约见[标准设计](../design/README.md#plan-evolution)。 Spark v4.0.1 的独立计划类型、输出属性重写、logicalLink 与 AQE 物化关联已完成[源码对照](architecture-snapshot-2026-10-27.md#spark-planning-source-review)；下一步优先沿现有降低边界补身份与来源关联，不要求 adapter 改为 Query 直接导出。

当前完整调用链、三层职责、字段映射以及首个 v4 Join 最小改造方案统一见[标准设计 3.2.1—3.2.4](architecture-snapshot-2026-10-27.md#plan-layering-current)。`35efbac` 为只读设计阶段；后续长目标已实施关系视图/物理决策边界，实际状态见[进展](../work-items/architecture-evolution.md)。前端继续沿现有 Portal/PlannedStmt → C 描述 → BoundPlan v4 路径，Query 直接关系图导出不作为首个 Join 切片的前置工作。公共关系图暂时复用 LocalPlan 存储不意味着前端承担 Task 分区/端口规划，也不意味着需要先另建一套 AST。

AQE 发生在 C++ master，使用当前有效物化结果及运行时统计修订未执行部分；不会回到 PG 执行 SQL、调用 JVM Catalyst，或让 DuckDB 改写全局分布。目标需要保留关系属性到物理子图/物化结果的对应；已有受限改写不能宣传为通用重规划。DuckDB 只在 Worker 内绑定任务边界输入和类型化局部计划，不需要 JNI，详见[物理重规划边界](../design/master.md#adaptive-plan-evolution)。

## 4. Portal、结果及取消

Portal 持有独立引擎状态而非 QueryDesc/EState。结果通过公共类型转换为 PG Datum/虚拟 Slot，调用 DestReceiver startup/receiveSlot/shutdown，复用 PG 文本/二进制与 RowDescription。CommandComplete、PortalSuspended、Sync/ReadyForQuery 继续由原生协议循环发送。

每次 Execute 不超过限行，保留未消费批次，明确 EOF；重复 Execute 不重新提交。描述类型在 Parse/Describe 前固定，执行时核对全部来源 Schema/字段身份。权限在执行准备及首次提交前显式复核。

等待循环处理 CHECK_FOR_INTERRUPTS，不在信号处理器中 RPC。PortalFailed、Close、事务/子事务回滚、断线及退出均执行远端清理；失败不能照搬 PG Executor 的“靠本地事务回收”假设。先摘除句柄，再幂等取消/关闭/释放，错误不覆盖原错误。backend SIGKILL 由 master 租约兜底。

## 5. 旁路与范围

普通业务 EXPLAIN 转换/展示但不提交；EXPLAIN ANALYZE 经专属路径远端执行，不调用本地 Executor。SQL PREPARE/EXECUTE 与前向 DECLARE/FETCH/CLOSE 接入 Portal 分派；SCROLL/WITH HOLD、SPI/函数包装、COPY/CTAS 等未支持路径明确拒绝，不退回本地业务扫描或写入。

外部参数沿用 PG 类型推断、Bind 文本/二进制解码及 SQL PREPARE/EXECUTE 的 ParamListInfo。PG 初始规划不使用绑定值做常量折叠，避免 NULL/false 折叠改变支持形状。分析后先做值无关的类型及表达式检查；PortalStart 的 adapter 将 PARAM_EXTERN 复制为 Portal 私有的带类型 Const，再转换成公共计划常量。共享 Query/PlannedStmt 不被改写，也不携带运行绑定值；不同 Portal 独立，后续 Execute 沿用已转换计划与同一次后端查询。PG Result 的参数门控条件转换为公共过滤条件，不调用 PG ExecQual。内部 PARAM_EXEC、缺失/类型不匹配或不支持类型明确报错。

参数层沿用已有表达式、类型和固定读取边界；内部表写入范围独立定义于下节，不扩展复杂 SQL 或多语句事务语义。参数仅用于已有表达式位置，输出仍限来源列或已有聚合。int4/int8、boolean、C collation text、有限 date 与既有 DECIMAL(38,0) 整值 NUMERIC 使用现有类型；text/boolean 常量补齐公共表示及 Worker 原生常量桥接，无后端参数缓存。参数复制、wire、错误清理由 Portal 内存上下文及现有清理回调管理；Bind/Describe 不提交计算。TableDefinition 的历史物理字段保留兼容，公共出站计划继续拒绝物理来源；这不等于完全拆分逻辑/物理表类型。

### 5.1 内部表 SELECT 与单语句 INSERT

内部表使用已有 Foreign Table 映射及固定读取上下文，来源解析由入口层选择自有 InternalTableFormat。INSERT 首期只接受完整有序目标列、精确类型的受支持 SELECT；目标必须注册为内部表。PG 解析绑定原始 INSERT，检查目标 INSERT 和输入 SELECT 权限；adapter 规划输入 SELECT，保存只含逻辑名称、Schema 和固定版本的目标 binding，目标权限追加到 PlannedStmt 并在实际 Execute 复核。目标 trigger/rule/check constraint、默认/生成列展开、RETURNING、ON CONFLICT、VALUES 和行级修改明确拒绝，不落回 PG Executor/FDW writer。

公共 StatementPlan 包含输入 BoundPlan 和可选单一 INSERT target；SELECT 保持原 wire。PortalStart/Bind/Describe 只适配并固定输出描述，INSERT 返回 NoData。首次实际 Execute 按当前执行上下文刷新输入及目标版本、检查 Schema，然后提交一次。master 使用入口注入的写入解析/发布回调，执行已有 WriteTable sink、选择有效 Attempt，再交内部 transaction；不在 master 内解释原生事务或链接事务实现。持久回执确认后才返回 INSERT 0 N。append 的并发重试由内部 transaction 承接；PG 校验同一 operation/table ID 及提交版本大于固定目标版本，允许多轮追加后得到更大的 revision。查询输入仍保持固定快照。同一 Portal 重复 Execute 不重复提交，新的 PREPARE Execute 使用新操作身份。

内部 INSERT 只允许 writable autocommit、READ COMMITTED；显式事务及多语句 Simple Query 批次拒绝，不把 PG COMMIT/ROLLBACK 绑定为内部表事务。普通 EXPLAIN 无副作用；EXPLAIN ANALYZE INSERT 拒绝。业务 Executor 和 CustomScan 计数继续为零。

取消与发布在 master 的查询锁下裁决，进入 publication 之前可取消；进入之后 RPC 在锁外进行，取消、消费租约和正常停止不能把已提交结果改成 cancelled。写入中断或提交确认未知保守报告 08007 并保留操作 ID；版本冲突返回 40001。backend 最近操作身份可通过只读 cspark.last_write_operation 查询，在语句错误后保留；backend 死亡后需依据持久日志核对，不承诺跨连接自动恢复。未知不能据此换身份重写或删除文件。

## 6. 构建、证据与验收

固定 PG 17.4 原包摘要，版本化保存 core 补丁和摘要，干净来源可重建到独立安装目录，保留旧 vanilla 安装。生产扩展要求 Portal ABI，缺少补丁则构建/加载失败，不静默退回 CustomScan。

验收重点是实际业务轨迹证明：真实 backend、无 CustomScan、业务 Executor 入口计数为零、Portal 引擎运行计数非零，以及 Simple/Extended/Describe/限行/取消/错误清理闭环。独立构建和旧路径测试不能替代这些证据。完整要求见 P06；当前不声称 Linux、物理多机、容量或性能已验证。

普通标量函数经公共白名单契约统一推导类型、参数及可空性，Describe 推导和真实 converter 复用；执行侧显式适配跨引擎语义差异。函数登记与本地绑定不改变 master 调度和恢复职责，当前实现与边界见[标量函数交付](../work-items/scalar-functions.md)。

## 已知能力补齐（2026-10-25）

当前增量沿现有 scalar 白名单登记 LOWER、ROUND；公共类型/NULL 推导同时用于 Describe、协议校验和原生绑定。DECIMAL ROUND 按 pinned DuckDB 固定整数 scale 推导结果，动态或 NULL scale 明确拒绝；DOUBLE/整数支持运行 scale。原生单参 FLOAT8 ROUND 通过已有表达式组合保留 PG rint 的 ties-to-even，避免常量/列值不一致；NUMERIC 签名仍按 ties-away。PG 原本绑定合法的 NUMERIC ROUND 在 division/AVG 转 DOUBLE 后，保留合法 PG 函数签名的隐式 NUMERIC 包装，自有 converter 沿已有 NUMERIC_WIDEN 语义去除包装。未注册 PG 新函数或重写业务 SQL。LOWER 采用 PG C locale 的 ASCII 规则，用 DuckDB 原生 translate 计算，以保持 PG 常量折叠与列值行为一致；非 ASCII 保持，不承诺 Unicode 大小写转换，见[差异记录](../reference/type-semantics-differences.md)。

SELECT DISTINCT 与 UNION DISTINCT 沿完整键分组去重；Unique 若包含非键输出，按[选首行契约](../work-items/ranking-and-distinct.md)保留完整行，不扩大去重域。SetOperationStmt、distinctClause 的比较元数据跟随公共类型刷新。PG 去除结果 collation 的文本 Relabel 只在输入仍可证明为 C 时穿透，其他表达式仍按原门禁校验。前序实现和验证见[历史记录](../work-items/architecture-evolution.md#operator-completion)，当前集合/窗口/Join 范围以[能力矩阵](../development/capabilities.md)为准。

### 无谓词连接与 DECIMAL AVG 的补齐

C 层继续导出 PG 原有 InnerJoin/NestLoop 描述，不用 PG 算法名决定分布。缺省谓词由 C++ adapter 转为 LocalPlan v4 NestedLoopJoin，原始非等值谓词仍保留以供 master 有界重关联或 Nested Loop 后备实现；不注入伪造等值键。各层字段身份、类型/NULL 和排序/LIMIT 不变。DECIMAL AVG 使用显式 Average 状态，完整组内由 DuckDB 原生 AVG 计算；public Describe 继续为 DOUBLE，避免前端私自改成 PG NUMERIC 或 Spark DECIMAL。v4 提升须保持单调，后续遇到 DISTINCT/STDDEV 不得降回 v3。见[本批实现与验证](../work-items/architecture-evolution.md#nested-loop-slice)。

### 外连接与 PG Anti 描述

LocalPlan v5 接 LEFT/RIGHT/FULL 和 PG 生成的左右 Anti；Query 的 IN/NOT IN/EXISTS、关联子查询及物化 CTE 并未因此开放。私有 CsparkPgOperator 新 post_predicate 只用于连接后过滤，ON 与其分开。C++ 先输出带 NULL 扩宽的原始连接行，再建立 Filter 和显式 Project；右侧（FULL 为两侧）常量子槽也保留引用，不能在匹配不存在时重新计算成常量。Anti 只承接保留侧，PG 仍引用的另一侧空值按类型显式映射 NULL。

来源 Schema 保持不变，只有对应输出作用域扩宽；字段来源链接保留左右坐标，不据此推断补 NULL 一侧的旧 Hash 属性仍成立。PG RIGHT 换向与 FULL 由当前单任务完整域实现，不能用右广播重复发布未匹配右行。IncrementalSort 与普通 Sort 一样提供排序属性，不迁移其 PG 运行时实现。DATE±INTEGER 天数在同一 converter 推导，v5 与 Describe/Portal 共用 DATE 输出和 NULL 规则。无来源 Result 单独拒绝并记录后续方案。见[实现与验证](../work-items/architecture-evolution.md#outer-join-slice)。

## INTERSECT / EXCEPT 增量

后续 LocalPlan v6 已接通 INTERSECT/EXCEPT 的 DISTINCT 与 ALL，覆盖来源绑定及已有算子范围的分支。类型协商沿用 UNION 共同类型；PG SetOperationStmt 的比较元数据对 ALL 也刷新。PG 17.4 SetOp 的标记 Append 和可选实现 Sort 在 C adapter 内解析，按 0/1 还原语义左右；比较域不带 junk flag，父节点所需原位置以类型化 NULL 占位。C++ 分支投影统一类型/可空性、位置身份；master 决定完整域，Worker 使用原生集合运算。旧章节的拒绝表是当时范围；当前契约见[标准设计](../reference/sql-semantics.md#set-operations-slice)和[验证记录](../work-items/architecture-evolution.md#set-operations-slice)。

## 整分区窗口增量

LocalPlan v7 WindowAggregate 接无排序整分区 SUM/COUNT/MIN/MAX。PG WindowFunc 在私有 ABI 中携带 winref，由所属 WindowAgg 收集结果并映射为公共追加列；聚合参数先按子节点字段定型，公共计划不携带 PG 窗口身份。v7 初版分析期/计划期只开放该 frame；当前新增范围见下文 v10/v11，偏移/EXCLUDE/FILTER 仍拒绝。默认无排序 RANGE 是整分区，ROWS 到 CURRENT ROW 不是。窗口输出保留完整 child Schema，最终 Project/Describe/Portal 使用统一类型与 NULL 规则；PG 实现排序不能当作窗口结果顺序。见[标准设计](../reference/sql-semantics.md#whole-partition-window)与[验收](../work-items/architecture-evolution.md#whole-partition-window)。

## 整分区窗口 AVG / ABS 增量

LocalPlan v8 接窗口 Average，仍由原 WindowAgg/winref 路径关联输出，可空 DOUBLE 与 Describe/Portal 一致，源数值参数类型保留。v7 窗口集合含义不变并继续拒绝 AVG。数值 ABS 进入公共白名单，保留参数类型/NULL；派生 AVG 已改为 DOUBLE 时，PG ABS 重载按新 OID 重解，不能持有 NUMERIC 函数及 DOUBLE 参数的混合描述。master 先 Gather，Worker 复用已有原生 Average/标量绑定。见[标准设计](../reference/sql-semantics.md#window-average)与[实际验证](../work-items/architecture-evolution.md#window-average)。

## RANK 增量

LocalPlan v9 WindowRank 将 PG rank() 的私有 winref 关联到公共追加 BIGINT 字段，分区与完整排序键单独表达；不复用 WindowAggregate 的聚合/frame 含义。PG WindowAgg 只有排序等值算子，方向/NULL 顺序从 child 排序属性按槽位恢复，缺少证明则拒绝。计划 runConditionOrig 和 top qual 转排名后过滤，下层执行短路不删输入；PG planner 的顶层条件保留负责完成剩余语义。普通聚合窗口与所有旧版本含义不变，见[标准设计](../reference/sql-semantics.md#rank-window)与[验证](../work-items/architecture-evolution.md#rank-window)。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，偏移/GROUPS/EXCLUDE 仍拒绝。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](../reference/sql-semantics.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。混合排名/聚合的同一 spec、NTILE/PERCENT_RANK、偏移/GROUPS/EXCLUDE 仍拒绝；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集与子查询的后续 v12—v15 实现见标准设计 remaining-relational-contracts；本段仅记录 v11 历史切片。

## 本轮分组集与子查询交接

LocalPlan v12 显式分组集与 GROUPING；v13 单列非关联标量基数节点；v14 有界等值关联全局聚合/EXISTS 等价转换与 Semi Join；v15 非关联单列等号 IN/NOT IN Mark Join。converter 在 PG 缓存描述前逐层定型、权限/白名单检查；Query 辅助等价展开保留空聚合默认值与外连接存在标记，不选择 Join 顺序/分布/成本。PG PlannedStmt/Plan 仍是初始规划交接，纯 C 描述/adapter 输出自有关系语义，master 独立规划 Dataset/RDD/Exchange/Stage/Task，Worker 原生执行。InitPlan.setParam 与 SubPlan.paramIds 只在对应作用域转成自有结果/右列，不能当作任意 PARAM_EXEC 准入。共享/物化 CTE、多层/一般相关 Apply、跨两个消费子节点的 IN 操作数仍未支持；完整契约与验收见标准设计和当前开发状态。
