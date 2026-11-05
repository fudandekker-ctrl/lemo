# SQL 基础转换与执行契约

查询与来源交接见[NativeQuery / SourceBinding](protocols/bound-plan.md)，支持范围见[能力矩阵](../development/capabilities.md)，计算语义与兼容例外见[SQL 语义](sql-semantics.md)和[类型差异](type-semantics-differences.md)。

## 职责与规划

PG 负责解析、前端绑定、权限和 Portal；adapter 输出 owned 作用域、字段身份、参数及方言映射。master 内固定 DuckDB Binder/Planner/Optimizer 产生原生逻辑计划，cspark 完成分布式物理规划、分区及 Stage/Task 展开；Worker 绑定固定输入并执行原生片段。详细合同见[规划内核集成](../design/duckdb-distributed-planning.md)。

<a id="aggregate-input-evaluation"></a>
## 分组、聚合与 FILTER

聚合参数、FILTER、DISTINCT 与显式消费边界由查询描述保留；前端规范化不得提前计算受保护表达式。聚合状态、完整组域和空输入合同见[聚合参考](aggregation.md)。

<a id="window-filter-case"></a>
## 窗口求值

窗口函数与帧由固定 DuckDB 执行；分布式片段必须满足完整分区域和顺序要求。求值与准入范围见[窗口语义](sql-semantics.md#windows)及[能力矩阵](../development/capabilities.md)。

<a id="deferred-scalar-v58"></a>
## 标量子查询与消费边界

标量子查询、相关引用和显式求值边界通过 NativeQuery 交给固定规划内核；准入和组合限制由[能力矩阵](../development/capabilities.md)维护。任务内普通求值、裁剪与计算错误由固定 DuckDB 负责，详见[总体语义合同](../design/README.md#type-computation-contract)。

<a id="sql-expression-udf"></a>

## 函数内联与尚未实现的扩展

受控 SQL 表达式函数依赖 PG 对 IMMUTABLE、无表单 SELECT 的安全内联，完成原函数和依赖 ACL 后，只接收现有白名单表达式。默认/命名参数按 PG 绑定，替换、撤权、search_path 与缓存依赖仍需核对。复杂实参的求值次数及所有组合不因基本内联可用而获得保证。

残留的非内联函数、易变/副作用函数、表访问、递归、原生/Python UDF 与一般 UDAF 不开放。原生注册的候选合同须包含稳定身份/实现摘要、精确类型、NULL、确定性/状态性、取消与失败、Worker 分发及状态合并；这些是未来设计前提，不是已实现 API，不预冻结动态插件 ABI。

递归 CTE 缺少有作用域的工作表引用与迭代求值合同，不能因为 DuckDB 有递归节点就删除 PG 准入限制。若未来接入，必须明确锚点/递归体、精确 Schema、UNION 全局去重或 UNION ALL、停止/取消/资源边界；任务局部递归不自动引入跨 Stage 循环调度。多 SRF 的 zip 与短输入 NULL 补齐也不是普通 Cross Join，需独立关系语义。这些是未实现能力的前提，不是另一份实施计划。

<a id="function-acl-bind-execute"></a>
### Bind 与首次 Execute 之间的函数撤权

- 分类：证据缺口；状态：待核实。主 owner 为本节；检查范围 A2，基线 `f44d239b`。影响类型为权限/执行时序，等级待定；尚不能据此确认越权或评为 S0。 处理层级：L2专项分析；接收人待分配，需取得下述最小取证后再判断是否具备修复条件；未派单。
- 当前静态依据：`plan_adapter.c::cspark_pg_adapt_owned_plan` 在 Portal 准备时检查原始函数 ACL 和关系权限；`runtime.c::start` 调用适配器，`run` 在实际读取/写入前调用 `ExecCheckPermissions`，但没有同处调用函数 ACL 检查。已完成 Bind 的 Portal 是否因其他会话撤权而在 Execute 前得到足够的核心复核，尚未沿固定 PG core 完整证明。
- 反证与边界：规划及 Portal 准备有函数检查，不能称函数权限完全未检查；`scripts/pg_native_query_core.py` 等存在 PREPARE 后撤权再 EXECUTE 的断言，该流程会重新经过 Portal 准备，不能代替扩展协议 Bind 后撤权的窗口证明。本次只读，未运行断言。PG 原生对已启动 Portal 的权限时序也尚未对照，不能假定每次取数都必须重新鉴权。
- 最小下一步：对照固定 PostgreSQL 17.4 的 PortalStart/函数权限与缓存失效路径，再用双连接扩展协议在 Bind 与首次 Execute 之间设置撤权屏障，对比原生 PG 与 cspark，并观察是否发生业务 Submit。若合法语义允许继续则排除疑点；若已约定应拒绝且实际仍提交，再按具体调用链重分类，不先增加检查或改变缓存机制。
