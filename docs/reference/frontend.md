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

正常新业务查询使用 `cspark_pg_adapt_native_query`，类型分析使用 `cspark_pg_adapt_native_analysis`；`CsparkPgQuery` 是这些入口共用的 owned 描述。旧 `cspark_pg_adapt` 转换入口已移除；旧图转换及类型推导仅保留在 `tests/frontend/pg_graph_fixture.cpp`，不再编入生产前端或暴露生产 C ABI；历史 fixture 通过保存计划解码接口取得句柄。`pg_adapter.cpp` 管理 NativeQuery 句柄、独立 SourceBinding 元数据和 INSERT 包装；生产解码不接纳历史 BoundPlan。Statement v2 将 native 输入和元数据目标分开编码。

缓存描述仅含可复制自有计划；运行句柄在每次执行独立建立。PG 错误只在 C++ 调用返回后触发，PG API 不在后台助手线程调用。取消/事务及子事务回调主动清理，master 消费租约兜底 backend 死亡。源码和构建归属见[模块表](modules.md)，协议见[frontend–master](protocols/frontend-master.md)。

C++ `bind_sql` 在 `src/frontend/sql.cpp` 通过 libpq 和 `CSPARK_FRONTEND_DSN` 调用常驻 compile-only 函数，再核对调用方的固定 Schema/snapshot。`compile_sql` 仍是 CLI 组合入口，调用 frontend 和 master lowering；frontend 不链接 master/Worker/Catalog 实现或 DuckDB。


## 编译与部署边界

生产扩展采用 PG Portal core 补丁，在分派层接管业务查询，绕过 PG Executor/CustomScan。PG 17.4 的原生权限、会话和客户端协议保留，后端结果通过 Portal 返回。

生产模块链接 `cspark_frontend_runtime`，不链接 DuckDB、后端角色实现或 libpq。CLI compile-only 客户端使用独立 `cspark_frontend` 目标，经 `CSPARK_FRONTEND_DSN` 连接 resident PG。

历史私有 PG 编译器及 Python 适配器已删除；未设置 `CSPARK_FRONTEND_DSN` 时明确拒绝 SQL 编译，不启动替代实例。模块目标与源码归属见[模块参考](modules.md)。
