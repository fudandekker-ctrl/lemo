# 首个 RBO 切片：Filter、列需求与 InnerJoin 规则重排

日期：2026-10-27。基线：本地 main `6f51e4a2457bb2d30997e174967000b319d9f531`，实施分支 `codex/main-work-20261027`。本记录仅对应该分支工作区制品，不代表 main 集成或生产验收。

## 范围与固定来源

对照 Spark 4.0.1（仓库固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [CombineFilters / PushPredicateThroughJoin / ColumnPruning](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) 和 [ReorderJoin](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala) 的规则组织与适用条件，适配本项目字段坐标和错误验收契约。

新增四项独立编译规则，沿现有 C++ master 优化、Dataset/RDD 和 Worker 原生执行链路；不引入公共 wire 变化、运行时依赖、CBO、动态插件或一般 AQE 重规划。当前行为唯一维护于[规则设计](../design/data-description.md#首个-rbo-规则切片)，开关见[部署手册](../guides/deployment/cluster.md#优化开关使用手册)。

## 实施与验证选择

- `relational_optimizer.cpp/.hpp`：四项规则、统一开关登记和有界轮次；复用字段替换、安全性判断和改写后校验。
- `bound_plan_test.cpp`：输出别名映射、OR、NULL、失败表达式、外连接/共享/LIMIT边界、消费者优先裁列、四表重排、不动点、预算和独立开关。
- `typed_execution_test.cpp`：四表普通/NULL安全/空输入，优化开关×Hash/广播共12次分布式执行，与 DuckDB 双向 EXCEPT ALL 比较；保存/重读执行计划；检查 Exchange 无无用来源列；另有开关前后两次必须报溢出的执行。新增 `--rbo-only` 仅供迭代聚焦，不改变 CTest 注册集合。

最终范围选23项：module_boundaries、worker_local_plan、pg_resident、pg_resident_integer_types、pg_lag_lead、pg_bound_plan、pg_relational、pg_aggregation、dataset、pg_adapter、consumption、plan_service、typed_recovery、typed_execution、bound_plan、frontend、native_plan、local_plan、bound_aggregation_network、bound_plan_network、network_cluster、network_dag_recovery、aggregation。

这些测试覆盖关系图/字段校验、物理属性/Exchange复用、PG交接、真实Worker执行、持久计划及相关恢复。未修改存储适配、Catalog/TM、资源策略或协议，不运行无关 S3/HDFS/Hudi/元信息独立构建及其他完整恢复矩阵；不据此宣称全仓库回归通过，也不重启 TPC-DS 性能批次。

## 环境与迭代发现

macOS ARM64，新 worktree 独立 `build/`，Debug/C++17；`.deps` 是指向原工作区既有固定依赖的符号链接。DuckDB v1.4.3、PG17.4 使用既有 `pg-function-acl` 安装；测试Python复用 `iceberg-tools`，不重建或清理原安装。新建本 worktree 的 `runs/`，保留测试证据。

迭代中的产品问题：首次 typed_execution 暴露裁列先缩窄生产者，导致尚未清理的别名表达式引用已删除字段。修正为消费者优先逐次裁列，并新增回归。另更新规则登记数断言19→23；新增 NULL安全测试构造必须重算 AND 的NULL属性，修正的是测试夹具，不是放宽产品校验。

原有 bound_plan 聚焦通过；新增 `typed_execution_test --rbo-only` 的12个正常执行与2个预期溢出执行通过。以上为开发迭代证据，最终制品结果以下方范围回归为准。

首次范围运行在边界复查发现节点编号/表达式及图深度耗尽条件后中止，保留 `runs/rbo-first-slice/interrupted-regression.log`。最终版补充安全回退及 bound_plan 反例；中止运行不计入最终通过数。

该次运行还暴露 `pg_resident` 内的 lag-lead 子场景失败：`SELECT id,LAG(label,1,NULL) OVER(ORDER BY id) AS previous FROM business.items WHERE false ORDER BY id` 被 `matching operator lacks a proven partition key` 拒绝。使用 `git show 6f51e4a:src/master/planning/relational_optimizer.cpp` 编译替代优化器对象、复制规划静态库并另行链接 `cspark-baseline-optimizer`；其他源码、依赖和调用方一致，当前构建不被替换。该对照程序执行 `test_pg_resident.py --case lag-lead` 在同一查询出现同一错误，证据为 `runs/rbo-first-slice/baseline-lag-lead.log`。这是基线优化器对照复现，不是完整基线回归；该窗口计划问题不在本切片修改范围。

最终范围运行中，`pg_resident` 在空侧 `NATURAL FULL JOIN (SELECT k AS other,x FROM business.using_third WHERE false)` 也报同一分区键校验错误。用上述基线优化器对照程序执行 `--case join-using`，同一 SQL 复现相同错误，见 `runs/rbo-first-slice/baseline-join-using.log`。不将两项空域问题计为环境/bootstrap 故障或本轮已修复。

## 最终制品与结果

最终构建通过，23项注册/标签/命令已预览；范围回归 **18/23通过，5项失败**，耗时243.66秒。不是全绿验收。新增 RBO 执行场景在最终 typed_execution 的既有失败前已全部通过（日志含 `PASS RBO four-way Join`）；bound_plan 的新增规则、预算、深度和编号边界通过。network_cluster、network_dag_recovery、PG计划/关系/聚合集成及其余选中项通过。

| 失败测试 | 首个失败及对照 |
|---|---|
| pg_resident | 空侧 NATURAL FULL JOIN 缺少已证明分区键；基线优化器 `--case join-using` 同 SQL 同错误。 |
| pg_lag_lead | 空输入 LAG 缺少已证明分区键；基线优化器 `--case lag-lead` 同 SQL 同错误。 |
| pg_resident_integer_types | tinyint 等值自连接的 explain 固定要求两个 Hash Exchange；基线优化器 `--case integer-types` 同一断言失败，见 `baseline-integer-types.log`。 |
| typed_recovery | diamond-selected 固定要求8个生产者选择记录，实际为2；该夹具直接构造 Dataset，不调用关系优化器。基线 CLI 对照同一断言失败，见 `baseline-typed-recovery.log`。 |
| typed_execution | 新 RBO 场景通过后，既有 diamond_fixture 的 Dataset Exchange 数量/共享断言失败；该场景绕过关系优化器。另以基线测试源码、基线优化器对象和同一其余依赖构建对照程序，同一断言失败，见 `baseline-typed-execution.log`。 |

失败项后续未到达的断言不算验证通过，不削弱或删除既有断言来获得全绿。以上不是环境/bootstrap 故障；既有空域规划和固定图形断言问题留待独立处理。

实际制品 SHA-256：`build/cspark` 为 `498d6ff10cdc08a95b18832bda94dacbf4e40cb94b2a7612d2d3157c53499cb8`，优化器实现为 `286e64560b47805e3c32fee14dee54de7d9ec4fc5c643e1191c7d5cd9710f957`；完整二进制/源码摘要在 `runs/rbo-first-slice/artifact.json`。最终回归期间摘要保持一致。

原始证据均在本 worktree 的 `runs/rbo-first-slice/`：`build.log`、`registration.json`、`selection.json`、`regression.log`、`focused-execution.log` 及上述基线对照日志。生成目录不提交。未提交、未推送。

限制：仅本机回环Worker；不声明多机容量、性能收益、完整Spark优化器或main集成验证。

后续用户授权修复这五项失败，组合制品及实际复验结果见[既有失败修复](existing-five-failures.md)。本记录的18/23及摘要仍对应首片原制品。
