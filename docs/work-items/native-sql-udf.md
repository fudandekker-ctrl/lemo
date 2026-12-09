# 原生入口复用安全 SQL UDF 展开

本文记录原生入口接入受控函数内联的历史修复。现行准入、函数权限与 Portal 时序见[SQL 基础契约](../reference/sql-foundations.md#sql-expression-udf)。

## 问题与实现

旧 Query adapter 调用 `expand_sql_functions`，原生 prepare 却直接进入 owned 表达式提取，导致旧已支持的 immutable inline-only SQL scalar UDF 被拒。
原生 SELECT prepare 现在同样先收集/检查原函数 ACL，再复用这一展开器，最后调用公共 Analyzer 定型。
INSERT 的源查询递归复用 SELECT prepare。没有新函数执行器、Worker UDF 注册或计划 wire 版本。

保留原严格边界：SECURITY DEFINER、SRF、RECORD、proconfig、递归及不安全重复参数等沿固定 PG 内联检查拒绝。
STRICT/NULL、默认及命名参数、嵌套调用、原函数和展开后依赖仍由现有函数检查及缓存失效机制处理。
一般扩展/UDF注册不因此开放。

## 开源证据

实际审阅固定 PostgreSQL17.4 `src/backend/optimizer/util/clauses.c::inline_function`、
现有 `external_inline_sql_function` immutable-only patch、项目的 [expand_sql_functions](../../modules/frontend/postgres/src/pg/plan_adapter.c#L83) 及
`src/test/regress/sql/create_function_sql.sql` 默认参数/内联场景。
采用PG现有安全展开和参数使用约束，保持项目“不预执行函数、不让PG计算业务表”的职责。
DuckDB仍绑定/优化展开后的公共关系表达式；未声称迁移任意PG函数实现。

## 验证

新增 `pg_native_sql_udf`，只在该case打开原生入口，复用既有SQL UDF专项，并增加generic/custom、NULL参数和Parse/Describe/Bind/Execute交互。
不修改其它case用于旧oracle的off设置。`20261029T220744Z-c9b2cab0`构建/注册准备通过；`20261029T220825Z-5e2240a7`的`pg_native_sql_udf`通过（6.28秒），覆盖本专项及generic/custom、NULL/Describe。该联合运行的倾斜网络校验另有OOM，不将整个联合运行记为通过。
