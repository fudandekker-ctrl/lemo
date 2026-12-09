# 排名帧与选首行转换

起点：`e58e99f`；分支：`codex/operator-extension`。本批仅补基础 SQL 能力，不扩展性能规则、公共类型、Worker 算子或公共协议。

以下转换与断言按原分支解释。当前排名的完整输入、全局编号与有限消费限制见[窗口设计](../design/planning/windows.md)，DISTINCT ON 的现行执行边界见[算子设计](../design/planning/operators.md#非等值与任意条件-joindistinct-on)。

## 纯排名窗口帧

RANK、DENSE_RANK、ROW_NUMBER 的结果不依赖窗口帧。固定 PG 17.4 `utils/adt/windowfuncs.c` 中这三个函数的 support 回调明确将帧统一为 ROWS UNBOUNDED PRECEDING → CURRENT ROW；`optimizer/plan/planner.c::optimize_window_clauses` 只在同一 spec 的所有函数都同意时调整。

adapter 不再对纯排名 spec 施加聚合帧限制；仍检查 offset 表达式是否属于当前能力，并保留 PG 对原表达式的预处理。计划转换复用既有排名节点，不携带无关的帧。混合聚合仍走聚合帧门禁，未开放聚合偏移 RANGE/GROUPS/EXCLUDE，也未开放 NTILE 等新函数或新 offset 类型。

开发证据在 `runs/rank-distinct-validation/`：`rank-baseline.log` 复现旧门禁拒绝；`rank-build.log` 构建通过，`rank-focused.log` 对应 `runs/pg-resident-ogtvaxp8/rank-frames-acceptance.json`，14 条真实 SQL 对照、peer/NULL 分区、4 组外部参数（含负/NULL、符合 PG 纯排名语义）及混合聚合/未知函数/常量除零门禁通过。最终范围集成在本批全部代码完成后统一运行，不以开发专项替代。

## DISTINCT ON 与 Unique 选首行

`validate_scope` 和正常业务入口允许 PG 已绑定的 DISTINCT ON；仍由 PG 检查 DISTINCT ON 与 ORDER BY 前缀、权限、类型及表达式。没有 SQL 字符串重写或第二套前端规划。

固定 PG 17.4 `executor/nodeUnique.c::ExecUnique` 保留每个键域的第一条完整输入行，不分别对各输出列聚合。adapter 读取原 Unique 的键位置和子图排序属性：所有输出均为键时沿用完整分组去重；存在非键输出（含隐藏排序字段）时，降低为已有 `ROW_NUMBER(PARTITION BY keys ORDER BY input_order)` → `Filter(rank=1)` → `Project`。NULL 键归同一域，非键列来自同一被选中行；没有排序或有并列时不承诺稳定选哪一行。

临时排名占用一个私有字段，在输出投影中移除；私有窗口引用使用与 PG 原 winref 分离的编号域，嵌套 Unique 不共用编号。宽度达 10000 时明确拒绝需要额外字段的转换，不放宽 Schema 预算。子图选首行后的顺序属性重新按输出位置绑定，保留内外层 ORDER BY/LIMIT。原隐藏非键字段的 NULL 占位逻辑被完整选首行替代，避免普通 DISTINCT 含额外隐藏字段时扩大去重域。

C++ adapter、LocalPlan、master 和 Worker 均复用现有能力；不增加 C ABI、公共 wire 字段或协议版本。PG 输入排序在此表达选首行语义，不冻结后端排序/Join 算法。

开发验证：`distinct-baseline.log` 复现旧业务入口拒绝；`distinct-focused.log` 的 22 条对照通过。扩展用例中 `WHERE k=1 ORDER BY r` 仍被 PG 原生前缀规则拒绝，属于不合法测试 SQL，见 `distinct-focused-2.log`，修为合法前缀后保留该检查边界；`distinct-focused-3.log` 对应 `runs/pg-resident-esobvnra/distinct-on-acceptance.json`，27 条有序 SQL 对照、3 组 Extended Describe/执行、无序及并列候选行归属、独立首行结果、列权限和缓存撤权通过。

覆盖多键、隐藏键/排序列、NULL、重复行、空输入、方向、LIMIT/OFFSET、计算/DECIMAL 键、派生层、已有窗口和聚合、物化 CTE、嵌套 DISTINCT ON、UNION、USING/FULL Join、重复展示标签、常量键及可被 PG 化为 LIMIT 的路径。保存的 4 份 BoundPlan 位于对应 resident 目录，不把结果正确替代协议扩展或新算子声明。

## 验证边界与最终结果

frontend-only 独立构建，使用已有固定 Portal ABI 2 安装创建新的 resident PG 部署；backend 复用 `runs/join-using-validation/lemo-baseline` 的既有只读副本。最终按当前 C 层改动选择 frontend core 与完整 resident PG 集成，不重复其覆盖的最终 quick，不运行未受影响的存储、元信息、全仓 CTest 或 TPC-DS 99。

源码入口为 `modules/frontend/postgres/src/pg/plan_adapter.c`，测试扩展在 `scripts/test_pg_resident.py`；当前能力见[矩阵](../development/capabilities.md)。本批验证限 macOS ARM64 单机多进程回环，不证明 Linux、物理多机、完整 PG/Spark 兼容或性能收益。

最终 frontend-only 构建通过，全部注册 core `pg_adapter` 1/1 通过（0.04 秒）。完整 resident PG 集成最终只运行一次并通过，目录 `runs/pg-resident-jvbun007`：DISTINCT ON 27 条、纯排名帧 14 条、前序 USING/NATURAL 49 条对照，以及原有查询、Simple/Extended/Describe、认证/权限、参数/游标、取消/超时/子事务、Worker 替换、断线、backend SIGKILL 租约、master 丢失及 AQE 崩溃重放场景通过。没有再追加最终专项 quick。

`runs/rank-distinct-validation/{build-final,core-final,resident-final}.log` 保存最终日志；`artifact.json` 保存 backend 来源、PG provenance、frontend 模块与 C 源码摘要，结束时核对摘要未变；`summary.json` 保存汇总。三个专项 acceptance JSON 和完整 `result.json` 保存在上述 resident 目录。新增本地文档链接 19 个、216 个源码/头文件模块边界及 `git diff --check` 通过。

纯排名帧单独提交为 `40a8fc8`；DISTINCT ON 在其上完成本地提交，不推送、不合入 main。以上是本批完整受影响范围的验收，未重新构建 backend，也不是全仓 CTest 或最新原始 TPC-DS 99 验收。
