# 前端实现参考

本文描述当前源码与调用链；职责与不变量见[前端设计](../design/frontend.md)，部署见[指南](../guides/deployment/frontend.md)，SQL 支持范围见[能力矩阵](../development/capabilities.md)。

```text
psql / libpq → 常驻 PG 17.4
  → src/frontend/pg/resident.c（PG hook、FDW、权限与能力门禁）
  → src/frontend/pg/plan_adapter.c（PG Query 的作用域、身份、参数与方言导出）
  → src/frontend/pg_adapter.cpp（窄 C ABI、原生 Query 值及 Analyzer 交接）
  → src/frontend/pg_gateway.cpp（异步传输、固定上下文刷新、Portal 消费）
  → master 固定 DuckDB Binder/Planner/Optimizer → Stage / Worker
  → master 有界结果批次 → pg/runtime.c → PG Datum / 原生协议
```

正常新业务查询使用 `cspark_pg_adapt_native_query`，类型分析使用 `cspark_pg_adapt_native_analysis`；`CsparkPgQuery` 是这些入口共用的 owned 描述。旧 `cspark_pg_adapt` 转换入口及旧图转换 fixture 已移除；测试使用现有 Query block 描述与 NativeQuery 主链路。`pg_adapter.cpp` 管理 NativeQuery 句柄、独立 SourceBinding 元数据和 INSERT 包装；生产解码不接纳历史 BoundPlan。Statement v2 将 native 输入和元数据目标分开编码。

缓存描述仅含可复制自有计划；运行句柄在每次执行独立建立。PG 错误只在 C++ 调用返回后触发，PG API 不在后台助手线程调用。取消/事务及子事务回调主动清理，master 消费租约兜底 backend 死亡。源码和构建归属见[模块表](modules.md)，协议见[frontend–master](protocols/frontend-master.md)。

`PlanContext` 只保存实际的词法作用域、参数、分析与校验状态，以及 RANGE、VALUES、生成器和聚合/窗口归属。固定为真的 `native_query` / `native_composition` 标记及旧模式分支已删除；外层列仍按祖先作用域解析，子查询和生成器仍校验身份，不再使用 NULL 占位或无作用域列映射回退。分析模板与执行计划的隔离保持不变。


## 编译与部署边界

生产扩展采用 PG Portal core 补丁，在分派层接管业务查询，绕过 PG Executor/CustomScan。PG 17.4 的原生权限、会话和客户端协议保留，后端结果通过 Portal 返回。

生产模块链接 `cspark_frontend_runtime`，不链接 DuckDB、后端角色实现或 libpq。旧 C++ libpq 编译客户端及 `cspark_frontend` 目标已删除。

历史私有 PG 编译器及 Python 适配器已删除；业务 SQL 统一经常驻 PG 提交，Worker 仅执行 master 分派的任务。模块目标与源码归属见[模块参考](modules.md)。

## 已确认的查询身份

`cspark.last_query_id` 是 PG 内部只读会话值，保存最近一次已确认的 master Query ID；不按 backend PID 或提交时间推算。Portal 等待/接收结果时通过 `cspark_pg_session_query_id` 在 Session 互斥锁下读取一次已分配身份，赋值后字符串保持不变，PG 在释放 Session 前复制到 GUC。身份尚未确认时不补造 ID，不授权提交重放或恢复。控制台在业务语句结束后读取该值，按精确 ID 关联 master 观测；多 Statement/Portal 不把它当作完整请求追踪。RPC trace 的上下文、时间与异步 Task 关联归[性能计量](../testing/benchmarking.md#rpc-边界追踪)。
