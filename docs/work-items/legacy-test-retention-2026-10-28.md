# 旧 frontend/Planner/网络测试取舍（2026-10-28）

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，本页保留旧测试退出时的断言取舍依据；当前选择与断言所有权见[测试规则](../testing/README.md)。下文入口名、源码路径和测试断言对应当时的取舍。当前运行入口和产品支持分别见[运行器指南](../testing/runner.md)和[能力矩阵](../development/capabilities.md)。

## frontend：保留后端契约，删除旧编译器专属断言

原 modules/frontend/postgres/tests/frontend_test.cpp 移为 modules/query/plan/tests/planning_contracts_test.cpp，入口 frontend 改为 planning_contracts。用显式 owned Projection/Filter、Join、Grouped SUM 测试计划，沿既有 validate/lower API 检查，不解析 SQL。移除 entry/frontend 链接和私有 Planner wrapper/debug 环境；标签由 frontend 改为 integration/master/plan/storage。benchmarking 中引用与命令已更新，历史交付记录不追改。

保留：稳定字段和 relation 身份、NULL/类型/宽 DECIMAL 运算与溢出、非法日期/表达式拒绝、源 Schema 变化拒绝、Parquet 类型/重复文件/统计、Auto/Broadcast/Shuffle 与字节/分区阈值、物理 Schema、编码/解码、恢复用 pinned snapshot/HDFS/empty 描述和损坏 wire 拒绝。

删除/去重：

- 私有 SQL 编译器必须拒绝 DECIMAL 乘法及 INSERT 的旧限制；不再把旧 helper 的能力边界声明为正式 PG 前端边界。
- PG 导出必须为格式 3 的实现形状断言；保留两份 self Join 来源和实际 owned lowering 检查，公开支持格式本身未修改。
- Count/Sum 输出类型与 grouped aggregate 阶段数的重复断言：modules/query/plan/tests/bound_plan_test.cpp 已有 AggregateSet 的类型/nullability 校验、COUNT merge overflow、having/group/result ID 空间及两阶段 lowering 实际检查（本次实际运行通过）。保留本项 grouped SUM 物理计划的恢复 codec 观察。
- 绑定字符串/数值混用的重复 SQL 检查改由保留的 comparison_expression 类型拒绝覆盖；SUM text 仍显式检查 sum_type 拒绝，不宣称测试 PG parser。

本片只改变测试输入和依赖，不修改算子、规划、调度或恢复机制，不新增上游实现迁移声明。

## 网络：只删除明确过时的 11 项

保留所有执行、真实 Worker、Shuffle、结果、取消、故障、重试、table handoff 和恢复断言。移除九条“特性必须不支持”的旧私有编译拒绝：ORDER BY、AVG、DISTINCT、COUNT DISTINCT、聚合 FILTER、COUNT 窗口、LIMIT、OFFSET、CTE。正式路径的相应行为维护在 capability/SQL 语义和 resident 专项中，旧 converter 拒绝不再提供有效的产品边界证据。

另移除带空 source catalog 的 INSERT 拒绝（在 SQL 解析前失败，不能证明 INSERT 语义）和 DECIMAL 乘法拒绝。未知字段/来源、分组不合法、来源约束等未明确废弃的守卫暂留；不把剩余旧 helper 断言说成正式前端兼容性规范。正向 SQL fixture 仍由旧 wrapper 准备，后续迁移尚未完成。

## 四组 Python：有独立价值，不能整包删除

| 场景 | 保留价值 | 删除的旧限制 |
|---|---|---|
| pg_bound_plan | NULL/重复/空聚合 bag、Catalog head 变化后的旧 snapshot、损坏版本/语义/字段输入拒绝 | LOWER、AVG 必须失败（2） |
| pg_relational | 两种分布策略、Join bag、输出字段身份、两来源固定旧 heads；分组不合法拒绝 | LEFT JOIN、多等值条件、ABS 必须失败（3） |
| pg_aggregation | grouped/global/empty bag、1/4 分区、损坏聚合描述、固定旧/新 snapshot | AVG、DISTINCT aggregate、FILTER、多键 GROUP、窗口 SUM、SUM 表达式、HAVING 数值比较、LOWER 组合必须失败（8） |
| catalog_frontend | UUID/snapshot mismatch、重排字段、NULL/重复、独立 authority、无 fallback/外部写入/导入、CLI 证据 | 多键 GROUP、AVG 必须失败（2） |

合计删除 15 个旧拒绝断言，正向数据和固定来源检查不变。显式 COLLATE 的准确当前转换边界尚未逐条核对，暂保留原守卫，不无依据删除。系统表拒绝和缺失 authority 拒绝仍保留。pg_private_session 暂留以保护残余旧 wrapper 的 fixture 隔离；最后消费者迁走后再删。

## 验证与首次问题

逐项核对注册新名称/标签、无 private debug/不链接 frontend；107 个注册中 frontend 替换为 planning_contracts，不通过漏注册缩小范围。模块 include/归属检查通过。仅按修改行为选择：planning_contracts + bound_plan（重复断言的拥有项）、network_cluster、四组改动的 Python 实际入口。未跑无关 Hudi、扫描、resident 全包、network_resume/DAG 或独立 metadata：对应实现与命令未变，原证据按范围保留，不凑成全仓通过。

| 入口 | 最终结果 | 秒 |
|---|---|---:|
| planning_contracts | 通过 | 0.79 |
| bound_plan | 通过 | 6.21 |
| network_cluster | 通过，残余 wrapper 58 请求 | 18.61 |
| pg_relational | 通过 | 8.02 |
| pg_aggregation | 通过 | 8.61 |
| pg_bound_plan | 修正 fixture 后通过 | 3.43 |
| catalog_frontend | 通过 | 9.71 |

这是七个逐项最终成功证据，不是同一轮 7/7 CTest。没有当前负载受控的旧版本整轮对照，不将单项历史差值相加承诺全量提速。

首次三组 Python 验收中 pg_bound_plan 在 fixture 准备阶段失败：固定 DuckDB Python **1.4.3** 无 to_arrow_table，提供 fetch_arrow_table。检查实际安装接口并验证 SELECT 1 的 Arrow 输出后，只改该脚本单处调用，修正后仅重跑失败项及另一个新改动 catalog_frontend；已通过两项不重复。首次为测试 fixture API 兼容问题，不是 lemo 引擎查询失败，也没有升级依赖。

证据 runs/planning-contracts：configure.log、build.log、build-bound-plan.log、build-network.log、module-boundaries.log、registration.json、selected.txt、final.log/final.xml、network-selected.txt、network.log/network.xml、removed-network-restrictions.txt；runs/planner-test-audit：selected.txt、final.log/final.xml（首次）、final-repair.log/final-repair.xml。artifacts.json 保存本片源码/二进制摘要。纯文档收尾不再触发测试。未提交、未 push。
