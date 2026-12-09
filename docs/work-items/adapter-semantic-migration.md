# adapter 与 master 职责迁移的源码对照

本页只保留 2026-10-29 迁移阶段的具名源码阅读和采用边界。旧手写关系降低器、过程性任务清单及分支集成记录已退出；当前架构见[规划复用设计](../design/planning.md)，当前能力见[矩阵](../development/capabilities.md)。本次文档整理没有重新阅读全部上游或运行其测试。

## 固定源码阅读范围

Spark 固定 **4.0.1**，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：
[DecorrelateInnerQuery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala)
的域/外部引用、字段去重、集合操作映射、每域 LIMIT/OFFSET 与全局聚合空值补偿相关段落；
[对应 Suite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuerySuite.scala)
的测试框架和等值关联计划断言。只读取了工具展示的相关段落，未审计全部文件，未运行上游测试。

DuckDB 固定 **2.0.0**：
[flatten_dependent_join.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/subquery/flatten_dependent_join.cpp)
的关联绑定/父级别名、域键 NULL-safe 条件、递归 dispatch、聚合 special NULL handling 和可失败表达式相关段落；
[scalar 测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/subquery/scalar/test_scalar_subquery.test)
的零行/NULL、多行错误、嵌套和相关聚合场景。未运行测试，也未全面审计 CTE、窗口或错误恢复路径。

PG 固定 **17.4**，本地源码
`/Users/dekker/code/ai/lemo/.deps/pg/postgresql-17.4`：读取
`subselect.c::build_subplan` 的 parParam/args 位置绑定，
`nodeSubplan.c::ExecScanSubPlan` 的重扫、Scalar/EXISTS/ANY/ALL、空集/NULL/多行错误合同，
以及 `src/test/regress/sql/subselect.sql` 开头的相关和非相关测试片段。未运行 PG 上游回归。

## 对照的用途与限制

该阅读用于辨明词法外引用、域传播、NULL/空集、多行错误和消费阶段的职责。该次迁移的适配采用 DuckDB Binder/Planner/Optimizer，PG adapter 保留身份、作用域、权限与必要的元数据装配。当前生产链由 C++ Spark 规划负责关系规划与分布式选择，DuckDB 负责计算语义绑定和任务内执行。实际求值域与错误边界见[物理计划设计](../design/physical-plan.md)和[SQL 基础合同](../reference/sql-foundations.md)。

上面的源码文件与测试片段只证明当时阅读范围，不证明全部相关查询、窗口/CTE 或恢复路径均已验收。原始分支路径和下载故障流水不作为长期复现入口，旧版本可由 Git 追溯。
