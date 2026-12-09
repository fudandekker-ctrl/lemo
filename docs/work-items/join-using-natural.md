# JOIN USING / NATURAL 基础能力补齐

基线：`0a0ec5ce7c61950b579f8aa44a008afbf4f2eebe`；分支：`codex/operator-extension`。
本文记录当时的 SQL 转换及执行验证。现行合并列语义见[SQL 语义参考](../reference/sql-semantics.md#joins)，前端交接见 [NativeQuery 与 SourceBinding](../reference/protocols/bound-plan.md)。

## 实现与边界

支持已有公共类型和输入关系范围内的 INNER/LEFT/RIGHT/FULL `JOIN … USING` 及 `NATURAL JOIN`。PG 17.4 已确定等值条件、共同类型、合并列顺序及外连接输出；adapter 不按列名另建 Join。

- owned 定型前调用 PG `flatten_join_alias_vars(NULL, query, expression)`，展开已绑定的 Join 列位置、CAST、COALESCE，保留嵌套外连接 nullingrels。
- USING 合并列按列表顺序，NATURAL 按 PG 从左输入确定的顺序，其后是左右非合并列；支持限定输入列及重复结果标签。
- FULL 合并键保留 COALESCE；NULL 键不互相匹配；重复行保持乘法匹配次数。无同名列 NATURAL 按 PG 无键连接处理。
- 派生输入先定型，再重解 Join 等值条件和合并表达式。除法/AVG 改变输入 OID 时，仅在 Join 生成的隐式共同类型转换中移除过时目标，由已有 equality/COALESCE 重新选择共同类型；用户显式 CAST 和普通 ON 保留原目标。
- 缺失/重复/歧义 USING 列仍由 PG 报错，来源、类型和权限门禁不变；不开放整行复合值、LATERAL、递归 CTE、UDF 或新公共类型。

该次实现沿 PG Plan → 两段 adapter → BoundPlan → master → Worker 原生计划，复用 Join/Project/Coalesce。没有改变公共协议、调度、发布或恢复格式。

固定源码依据：PG 17.4 `src/backend/parser/parse_clause.c` 的 `transformFromClauseItem`、`buildMergedJoinVar`，以及 `src/backend/optimizer/util/var.c` 的 `flatten_join_alias_vars`。本地修改入口是 `modules/frontend/postgres/src/pg/plan_adapter.c` 的 `normalize_numeric`、`validate_from`，C++ 与 Worker 复用原实现。

## 验证范围

开发专项：`scripts/test_pg_resident.py --case join-using`，真实 resident PG、两个 Worker、三个分区。
最终选择 frontend-only 全部注册 core（`pg_adapter`）及完整 `test_pg_resident.py`，后者包含本切片；最终不重复专项 quick。不运行未受影响的存储、元信息、故障恢复全仓集合或原始 TPC-DS 99。

backend 复用基线已有二进制，frontend 模块由本 worktree 独立构建；不表述为全引擎重建。执行前核对 backend 来源工作区和构建就绪状态，保存制品摘要。沿现有 Portal ABI 2 安装为每次测试新建 frontend 部署目录，保留旧部署，不修改 PG core。

日志、制品记录位于 `runs/join-using-validation/`；每次 resident 测试使用独立 `runs/pg-resident-*`。

覆盖四种 Join、单/多键与反向列序、整数宽度/DECIMAL/文本、NULL/重复/空输入、NATURAL 自连接及无共同列、Join/USING 别名、限定输入列、多级 FULL/外层 LEFT；组合派生表、排序/LIMIT、GROUP/HAVING、窗口、物化 CTE、参数、除法/AVG 和显式 CAST。Simple 字段与 Extended Statement/Portal Describe 校验名称、OID、typmod；权限覆盖列级 SELECT 及缓存计划撤权。

FULL Join 另用手工枚举的 10 行袋校验未匹配键、两侧 NULL 和 2×2 重复匹配。DuckDB 对照端与 PG 的 USING 列序、无同名列 NATURAL、Join 别名限定引用存在差异，分别采用显式投影、CROSS/FULL ON true、派生表对照；被测原 SQL 不改写。

## 开发发现与最终结果

旧代码首条 USING 查询返回 `0A000: requires explicit inner Join`，见 `baseline-rejection.log`。
初步实现的嵌套除法键曾输出 `0` 而非 `0.5`，原因是过时的 PG 整数隐式转换；失败/修正证据见 `focused-4.log`、`focused-5.log`。
对照端列序、无共同列 NATURAL、Join 别名的准备错误分别在 `focused.log`、`focused-2.log`、`focused-3.log`，与引擎错误区分。

最终 frontend-only 构建通过，全部注册 core `pg_adapter` 1/1 通过（0.82 秒）；完整 resident PG 集成一次通过，包含 49 条 USING/NATURAL SQL 对照、3 组 Simple/Statement/Portal Describe、独立 FULL 袋、参数和列权限/缓存撤权，以及原有 Simple/Extended、SCRAM、取消/超时/子事务、Worker 替换、断线、backend SIGKILL 租约、master 丢失与 AQE 崩溃重放场景。最终未再单独运行 join-using quick。

最终日志：`runs/join-using-validation/{build-final,core-final,resident-final}.log`；真实集成目录 `runs/pg-resident-592u8w8p`，其 `join-using-acceptance.json` 与 `result.json` 分别保存新能力和完整集成结论。制品/PG 来源摘要见 `artifact.json`，最终汇总见 `summary.json`。新增本地文档链接 7 个通过，模块边界检查 216 个源码/头文件通过，`git diff --check` 通过。

backend 来源工作区 HEAD 与基线相同、运行源码无差异，原构建 `ninja -n lemo` 无待构建项；测试使用保存的 `lemo-baseline` 副本与本 worktree 新构建的 `lemo_pg.so`。这是本切片的完整受影响范围验收，不是全仓 CTest 或最新原始 TPC-DS 99 验收。本地提交，不推送。

验证仅限 macOS ARM64 单机多进程回环，不证明 Linux、物理多机、完整 PG/Spark 兼容或性能收益。
