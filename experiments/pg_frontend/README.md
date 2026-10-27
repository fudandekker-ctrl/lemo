# 已归档：P01 PG 接入实验

独立 PG C 实现、Makefile 和运行驱动已删除。历史结果、validator 与 fixtures 保留供证据核查，不属于运行路径。

当前唯一 PG Plan/Expr 导出实现位于 `tools/pg_frontend/pg_frontend.c`，默认 SQL、显式计划与 Catalog 工具均使用它。依赖安装统一使用 `python3 scripts/bootstrap_pg.py`。

历史范围见 [P01 交付](../../docs/work-items/P01-result.md)，当前支持范围见[统一前端](../../docs/reference/frontend.md)，总体职责以[标准架构](../../docs/design/README.md)为准。
