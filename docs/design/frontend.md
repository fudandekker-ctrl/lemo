# PG frontend 整体设计

更新日期：2026-10-23。本文是[总体设计](README.md)第 3 节的详细设计。当前目标已由用户确认，替代此前顶层 CustomScan 方案；当前工作见 [P07](../work-items/P07-bound-parameters.md)，实现和验证不能从本文目标推断。

## 1. 目标和边界

真实 PostgreSQL 17.4 服务及 backend 进程保留连接、认证、协议、会话、解析、绑定、改写和初始优化。业务查询编译后在 Portal 执行分派层接管，由 adapter 转公共计划交 cspark master/worker。PG 的本地执行、数据存储及事务不承担业务数据职责。PG 元信息/会话事务仍正常服务编译与协议。

允许维护 PG core 补丁和必需公共/上下游接口。模块职责保持清楚，早期允许契约协同演进；成熟后通过稳定契约减少内部修改传播。拆文件、依赖或独立构建仅为辅助。

## 2. 调用链与接管

Simple：exec_simple_query → analyze/rewrite → pg_plan_queries → PortalDefineQuery → PortalStart → PortalRun。

Extended：Parse 保存 Query/CachedPlanSource；Bind 经 GetCachedPlan 取得初始计划并调用 PortalStart；Describe 返回已固定结果类型；Execute 调用 PortalRun，未完成则 PortalSuspended，后续 Execute 继续原 Portal。

新增明确的外部业务执行标记与 Portal 策略。planner 保留 PG 原始计划，不包装 CustomScan。PortalStart 在 ExecutorStart 之前分派：业务分支经 adapter 转公共计划、准备 Schema 和运行状态；PortalRun 由专属引擎提交/取批，不调用 PG Executor。普通 PG 本地系统查询继续原路径。业务计划进入 Executor 时 core 强制报错，禁止回退。

可缓存标记/描述与运行句柄分开，复制和缓存重建须验证。PlannedStmt 保存 externalExecution 与 externalBindings（编译期稳定表结构描述），不保存运行句柄；PortalStart 只从这些描述转换，不再次读取远端 head。Bind/Describe 不提交任务，首次实际 Execute 获取一次执行读取上下文、刷新固定版本并提交一次，分批/限行消费保持同一查询。

## 3. 分层与所有权

- PG core 补丁：Portal 策略、分派回调、业务计划标记、Executor 围栏、清理及 EXPLAIN 分派。
- resident.c：PG hook、业务归属、权限和能力门禁、Foreign Table 元信息映射；保留改写/常量折叠前检查。
- plan_adapter.c：PG Query/Plan/Expr → 纯 C 描述；执行准备入口调用。
- pg_adapter.cpp：纯 C 描述 → 公共 BoundPlan；无 PG 内部对象。
- runtime.c：Portal 私有状态、结果描述/Slot、限行/EOF、DestReceiver 调用及幂等清理，无业务 EState/PlanState。
- pg_gateway.cpp：后端 RPC、固定上下文、查询/游标身份、批次序号、续租、取消和释放。
- 公共模块：类型、Schema、SourceSnapshot、查询计划/表达式和协议；Stage/Task 与运行状态仍归后端。

两段 adapter 控制 PG ERROR/longjmp 和 C++ 异常边界。PG 指针、OID 和回调不跨服务；C++ 异常在窄 ABI 内捕获，后台线程不调用 PG API。

## 4. Portal、结果及取消

Portal 持有独立引擎状态而非 QueryDesc/EState。结果通过公共类型转换为 PG Datum/虚拟 Slot，调用 DestReceiver startup/receiveSlot/shutdown，复用 PG 文本/二进制与 RowDescription。CommandComplete、PortalSuspended、Sync/ReadyForQuery 继续由原生协议循环发送。

每次 Execute 不超过限行，保留未消费批次，明确 EOF；重复 Execute 不重新提交。描述类型在 Parse/Describe 前固定，执行时核对全部来源 Schema/字段身份。权限在执行准备及首次提交前显式复核。

等待循环处理 CHECK_FOR_INTERRUPTS，不在信号处理器中 RPC。PortalFailed、Close、事务/子事务回滚、断线及退出均执行远端清理；失败不能照搬 PG Executor 的“靠本地事务回收”假设。先摘除句柄，再幂等取消/关闭/释放，错误不覆盖原错误。backend SIGKILL 由 master 租约兜底。

## 5. 旁路与范围

普通业务 EXPLAIN 转换/展示但不提交；EXPLAIN ANALYZE 经专属路径远端执行，不调用本地 Executor。SQL PREPARE/EXECUTE 与前向 DECLARE/FETCH/CLOSE 接入 Portal 分派；SCROLL/WITH HOLD、SPI/函数包装、COPY/CTAS 等未支持路径明确拒绝，不退回本地业务扫描或写入。

外部参数沿用 PG 类型推断、Bind 文本/二进制解码及 SQL PREPARE/EXECUTE 的 ParamListInfo。PG 初始规划不使用绑定值做常量折叠，避免 NULL/false 折叠改变支持形状。分析后先做值无关的类型及表达式检查；PortalStart 的 adapter 将 PARAM_EXTERN 复制为 Portal 私有的带类型 Const，再转换成公共计划常量。共享 Query/PlannedStmt 不被改写，也不携带运行绑定值；不同 Portal 独立，后续 Execute 沿用已转换计划与同一次后端查询。PG Result 的参数门控条件转换为公共过滤条件，不调用 PG ExecQual。内部 PARAM_EXEC、缺失/类型不匹配或不支持类型明确报错。

首批保持现有只读 SQL、类型、固定读取及拒绝边界，不新增写入、复杂 SQL 或事务语义。参数仅用于已有表达式位置，输出仍限来源列或已有聚合。int4/int8、boolean、C collation text、有限 date 与既有 DECIMAL(38,0) 整值 NUMERIC 使用现有类型；text/boolean 常量补齐公共表示及 Worker 原生常量桥接，无后端参数缓存。参数复制、wire、错误清理由 Portal 内存上下文及现有清理回调管理；Bind/Describe 不提交计算。TableDefinition 的历史物理字段保留兼容，公共出站计划继续拒绝物理来源；这不等于完全拆分逻辑/物理表类型。

## 6. 构建、证据与验收

固定 PG 17.4 原包摘要，版本化保存 core 补丁和摘要，干净来源可重建到独立安装目录，保留旧 vanilla 安装。生产扩展要求 Portal ABI，缺少补丁则构建/加载失败，不静默退回 CustomScan。

验收重点是实际业务轨迹证明：真实 backend、无 CustomScan、业务 Executor 入口计数为零、Portal 引擎运行计数非零，以及 Simple/Extended/Describe/限行/取消/错误清理闭环。独立构建和旧路径测试不能替代这些证据。完整要求见 P06；当前不声称 Linux、物理多机、容量或性能已验证。
