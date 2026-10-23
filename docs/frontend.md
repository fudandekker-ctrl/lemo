# 前端分层与当前边界

生产入口依赖可重放 PG core Portal 补丁，旧 CustomScan 路径不作为默认回退。正常入口为[常驻 PG frontend](resident-frontend.md)：固定 PG 17.4，复用原生认证/会话、解析/绑定/改写/初始规划，业务 Foreign Table 只映射受控来源，在 Portal 分派处经 adapter 将业务计划交 master。PG backend/Portal/DestReceiver 返回最终行、错误和取消，业务查询绕过 PG Executor；不执行本地业务扫描，不加载 DuckDB。

```text
psql / libpq → 常驻 PG 17.4
  → src/frontend/pg/resident.c（PG hook、FDW、权限与能力门禁）
  → src/frontend/pg/plan_adapter.c（PG 计划与表达式导出）
  → src/frontend/pg_adapter.cpp（窄 C ABI、自有类型化计划）
  → src/frontend/pg_gateway.cpp（异步传输、固定上下文刷新、Portal 消费）
  → master SubmitPlan / Query / Stage / Worker
  → master 有界结果批次 → pg/runtime.c → PG Datum / 原生协议
```

缓存描述仅含可复制自有计划；运行句柄在每次执行独立建立。PG 错误只在 C++ 调用返回后触发，PG API 不在后台助手线程调用。取消/事务及子事务回调主动清理，master 消费租约兜底 backend 死亡。源码和构建归属见[模块表](modules.md)，协议见[frontend–master](frontend-master-protocol.md)。

C++ `bind_sql` 在 `src/frontend/sql.cpp` 通过 libpq 和 `CSPARK_FRONTEND_DSN` 调用常驻 compile-only 函数，再核对调用方的固定 Schema/snapshot。`compile_sql` 仍是 CLI 组合入口，调用 frontend 和 master lowering；frontend 不链接 master/Worker/Catalog 实现或 DuckDB。

支持当前受限 BoundPlan v1/v2/v3：单/双来源（含自 Join）、过滤与投影、单键聚合和受限单表 HAVING；参数化业务、外连接、多等值键、Join HAVING、DECIMAL 来源/算术、INSERT SELECT、ORDER BY/LIMIT/子查询等拒绝。CTAS/SELECT INTO/物化视图、过程包装和普通本地数据表创建同样拒绝，含 EXPLAIN 的 Query 包装也递归检查。本地用户函数及关系在 PG 改写/内联前检查。Simple 与无业务参数的 Extended 分别有真实验证，不能推出完整 PG/JDBC 兼容。SUM 使用 cspark DECIMAL(38,0) 语义并在 PG Describe 前采用 NUMERIC 表示；Date 常量序列化为 ISO，独立于 PG DateStyle；文本限定 C collation。

历史私有 PG/Python 实现在 `src/frontend/private_sql.cpp` 及 `tools/pg_frontend/`，C++ 默认入口仅显式 `CSPARK_PRIVATE_PG_DEBUG=1` 可回到该实现，手工 Python 工具仅保留历史 fixture；相应 CTest 用作历史语义/执行兼容 fixture。默认路径没有私有启动回退。`experiments/pg_frontend` 仍只保留历史说明。当前实施证据见[P05](work-items/P05-resident-frontend.md)，不从 U03 等历史交付推断当前服务完成度。

内部模块的权威详细设计见[PG frontend 整体设计](design/frontend.md)。生产扩展链接 `cspark_frontend_runtime`，libpq compile-only 和历史 debug 工具留在独立的 `cspark_frontend` 构建目标；生产扩展不再链接 libpq。
