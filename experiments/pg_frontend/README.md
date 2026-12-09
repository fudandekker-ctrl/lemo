# 已归档：P01 PG 接入实验

独立 PG C 实现、Makefile 和运行驱动已删除。历史结果、validator 与 fixtures 保留供证据核查，不属于运行路径。

当前 PG 绑定计划的接入点见[PG adapter](../../modules/frontend/postgres/src/pg/plan_adapter.c)。日常 PG 依赖及模块通过 `python3 scripts/prepare_dev.py` 准备，部署见[前端指南](../../docs/guides/deployment/frontend.md)。

当前支持范围见[统一前端](../../docs/reference/frontend.md)，总体职责以[标准架构](../../docs/design/README.md)为准。
