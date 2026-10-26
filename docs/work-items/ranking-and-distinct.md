# 排名帧与选首行转换

起点：`e58e99f`；分支：`codex/operator-extension`。本批仅补基础 SQL 能力，不扩展性能规则、公共类型、Worker 算子或公共协议。

## 纯排名窗口帧

RANK、DENSE_RANK、ROW_NUMBER 的结果不依赖窗口帧。固定 PG 17.4 `utils/adt/windowfuncs.c` 中这三个函数的 support 回调明确将帧统一为 ROWS UNBOUNDED PRECEDING → CURRENT ROW；`optimizer/plan/planner.c::optimize_window_clauses` 只在同一 spec 的所有函数都同意时调整。

adapter 不再对纯排名 spec 施加聚合帧限制；仍检查 offset 表达式是否属于当前能力，并保留 PG 对原表达式的预处理。计划转换复用既有排名节点，不携带无关的帧。混合聚合仍走聚合帧门禁，未开放聚合偏移 RANGE/GROUPS/EXCLUDE，也未开放 NTILE 等新函数或新 offset 类型。

开发证据在 `runs/rank-distinct-validation/`：`rank-baseline.log` 复现旧门禁拒绝；`rank-build.log` 构建通过，`rank-focused.log` 对应 `runs/pg-resident-ogtvaxp8/rank-frames-acceptance.json`，14 条真实 SQL 对照、peer/NULL 分区、4 组外部参数（含负/NULL、符合 PG 纯排名语义）及混合聚合/未知函数/常量除零门禁通过。最终范围集成在本批全部代码完成后统一运行，不以开发专项替代。

## 验证边界

frontend-only 独立构建，使用已有固定 Portal ABI 2 安装创建新的 resident PG 部署；backend 复用 `runs/join-using-validation/cspark-baseline` 的既有只读副本。最终按当前 C 层改动选择 frontend core 与完整 resident PG 集成，不重复其覆盖的最终 quick，不运行未受影响的存储、元信息、全仓 CTest 或 TPC-DS 99。

源码入口为 `src/frontend/pg/plan_adapter.c`，测试扩展在 `scripts/test_pg_resident.py`；当前能力见[矩阵](../development/sql-capabilities.md)。本批验证限 macOS ARM64 单机多进程回环，不证明 Linux、物理多机、完整 PG/Spark 兼容或性能收益。
