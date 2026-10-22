# 前端分层与当前边界

默认 `--sql` / C++ `bind_sql` 与显式 `--bound-plan` 共用完整 PG 主线。`bind_sql` 返回 BoundPlan，`compile_sql` 调用同一 BoundPlan 校验与 lowering，不再提供 libpg_query AST 自有绑定器。

```text
SQL + 固定来源 Schema/快照
  → src/frontend/sql.cpp（私有工作目录、无 shell 子进程）
  → tools/pg_frontend/query.py / compile.py
  → PG 17.4 analyze / rewrite / planner
  → pg_frontend.c 导出实际 Plan/Expr
  → adapt.py / aggregate.py / relational.py 转换公共 BoundPlan
  → src/plan 校验公共计划
  → src/master/planning 执行规划
  → master 调度 / worker / DuckDB
```

目标服务职责以[标准架构](design/README.md)为准；本页只描述当前编译实现，不表示独立 PG 协议 frontend 已接通。当前目录不必与目标角色一一对应；公共头文件位于 `include/cspark/<module>/`。Python/C 是 PG 适配实现的一部分，不是第二套 SQL binder。`experiments/pg_frontend` 仅保留历史说明和证据，不再维护独立 PG C 实现。

`cspark_frontend` 只提供 `bind_sql`，不依赖 master 或 DuckDB 执行器。现有 `compile_sql` 组合入口声明在 `include/cspark/cli/sql_execution.hpp`，由 `cspark_entry` 调用 frontend 绑定和 master lowering；调用位置改变，编译与执行语义保持。当前常驻 Coordinator 仍通过 CLI 注入的回调执行该组合过程，服务边界未因此变成独立 frontend。

当前允许一个或两个注册来源，支持 INTEGER、BIGINT、TEXT、BOOLEAN、DATE。双来源单等值 INNER JOIN（含自连接）及 Join 后投影、单键/全局 SUM/COUNT/MIN/MAX 经真实 HashJoin 计划导出为公共 BoundPlan v3；Master 再选择 Hash/Broadcast/Auto 分布策略。私有 PG 编译会禁用 NestLoop/MergeJoin 以取得当前支持的真实物理形状，未支持的计划仍报错。扫描、基础 WHERE、直接列投影、单键 GROUP BY、多 SUM/COUNT/MIN/MAX 和受限 HAVING 见[聚合契约](aggregate-v2.md)。Join HAVING、外连接、多等值键、DECIMAL 来源及算术、INSERT SELECT、AVG、全局 ORDER BY/LIMIT、子查询等拒绝，不静默回退。保留底层表达式、Join、写入和恢复能力不表示对应 SQL 已接通。

依赖通过 `python3 scripts/bootstrap_pg.py` 安装至 `.deps/pg`；CMake `CSPARK_PG_FRONTEND_DEPS` 指定已有安装，运行时同名环境变量可覆盖。PG 每次编译私有启动/停止，不连接现有数据库；仅存放可丢弃结构的私有 initdb 使用 `--no-sync`，不用于业务数据持久化；Python、PG 安装和本仓库 PG 适配脚本是运行时依赖。目前未实现常驻编译服务或分布式成本注入，编译延迟不能当执行性能基准。

局部和 Catalog 来源均保留稳定字段 ID、声明类型及可空性。所有快照/Schema 校验在执行前完成；Worker 仍验证输入及输出。前端失败不派发 Task，不生成结果。最终验证见[本轮交付](work-items/U03-result.md)。
