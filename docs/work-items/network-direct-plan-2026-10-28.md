# 网络测试直接计划迁移（2026-10-28）

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，沿[私有编译退役审计](private-planner-retirement.md)。只迁移网络固定 fixture、前端语义检查的测试入口与清理无消费者的 wrapper；保留其他未提交工作。

## 正向执行场景

新增 tests/master/network_plan_fixture.hpp：按 Raw/Typed 枚举显式选择扫描、过滤、投影、全局/分组 SUM/COUNT、自 Join 和 Join 后聚合，构造已支持的 owned 计划。不解析 SQL、不缓存编译结果，不引入另一套 parser/优化器。单来源用 v4 LocalPlan typed graph，双来源沿现有 v3 LogicalPlan；源 descriptor 只持有 schema/snapshot，文件/统计仍由实际 TableCatalog 给 master。

原 16 个 raw oracle SQL（每个 1/4 分区）、5 个 typed aggregate oracle（每个 1/4 分区）、单结果、两类 Join aggregation 和其他 typed 场景全部保留原 SQL 作为 DuckDB 双向 EXCEPT ALL 参考；只将计划输入改为显式 fixture。保留 INT64 最小值、超 double 精度的整数、NULL/重复、空聚合、输出字段次序/引号别名、可空/错误声明类型、统计、whole-file 分组、identity finalization、单终端输出指纹与无额外 spill 检查。

CLI sql/explain 使用原已有 --native-query；按真实 Parquet discovery 构造其来源 Schema，而不是复用测试声明的不同字段 ID/nullability。仍验证新作业目录、worker 执行结果及 explain 不创建目录。它不再提供 SQL 编译证据。

network_test 不再 include frontend/sql.hpp 或 cli/sql_execution.hpp，不链接 entry/frontend/libpq。network_cluster 直接运行 network_test --execution，清除 private debug；network_lifecycle、DAG、六类 coordinator resume、bound-plan/aggregate 专项的函数和命令未改。

## 前端边界的去向

删除网络中剩余只针对旧私有编译器的 SQL 拒绝循环；不将 ONLY、TABLESAMPLE、多语句等旧 helper 边界宣称为正式 PG 支持规范，也不声称对原列表建立了一一等价的兼容性覆盖。

新增正式 pg_network_frontend（test_pg_resident.py --case network-frontend-boundaries）：实际解析含块/行注释、带引号别名与转义引号的查询；验证未知字段 42703、未知关系 42P01、非法分组 42803、歧义字段 42702、SELECT INTO 0A000、语法错误 42601，每次错误后查询原 1000 行来源，观察前端仍可继续执行。该入口启动的是正常被测 resident 前端，不是辅助私有 PG/oracle。

## 删除死代码

网络迁出后，CMake 已无实际场景调用 test_network_planner.py。删除 wrapper、test_network_planner_session.py、pg_private_session 注册/标签及 tools/pg_frontend/query.py 的 CSPARK_PRIVATE_PG_TEST_SOCKET RPC 分支。剩余 private_sql/四组 Python/metadata/console 等 standalone Planner 调用未删除；query.py 的 source_bindings 和正常 with Planner 编译体保持原样，不重复跑未改变的全部消费者。残余测试的旧环境变量清理名单可继续拒绝历史环境污染，不是 RPC 消费者。

## 依据与差异

检查现有 BoundPlan v3/v4、LogicalPlan、LocalPlanNode/Aggregate、lower_bound_plan、CLI --native-query，以及 src/plan/logical.cpp 的 canonical l/r qualifier 和 src/plan/bound_relational.cpp 的两来源约束。没有修改运行时规划、Shuffle、调度、AQE 或恢复机制，也不改变产品依赖/状态权威；无新的上游机制移植声明。只使用现有公开计划格式，不把测试 fixture 的有限表达式集合变成产品能力边界。

## 构建、失败与最终验证

在本 worktree 实际构建 network_test、cspark_pg；cspark 沿用前一已构建制品。无覆盖共享主目录安装。新 PG 模块仍有两项既有 C pointer-type 编译警告；不为测试迁移修改 adapter 运行实现。

先完成配置/构建、模块边界、注册/标签预览，再选择 network_cluster 与新增 pg_network_frontend。注册差集为移除 pg_private_session、新增 pg_network_frontend，其他名称不变；逐项验证没有 wrapper/debug 命令，不凭总数判完整。没有运行未改 lifecycle/DAG/resume 等独立入口，不重复全仓/整层。

首次所选两项：pg_network_frontend 通过（3.53 秒），network_cluster 在初版 fixture 把单来源误写为仅支持双来源 Join 的 v3 时失败（1.73 秒），正文未完成。改为 v4 单来源后，第二次网络在 self Join 的 canonical qualifier 不符时失败（4.44 秒）；查 src/plan/logical.cpp 后将测试 alias/column qualifier 改为 l/r。两次都是本次 fixture 契约错误，不是 bootstrap，也没有放宽运行时校验或故障断言。

修正后只重建 network_test 并重跑失败项；正式前端代码/模块/制品未变，复用其成功证据。最终：

| 入口 | 最终结果 | 秒 |
|---|---|---:|
| pg_network_frontend | 通过，首次证据复用 | 3.53 |
| network_cluster | 通过，完整原执行/故障组 | 14.03 |

两项分别最终成功，不是同一轮 2/2 报告。网络实际 24 个 PASS 组完成，包括并发查询隔离、输入丢失/Shuffle/级联修复、取消、迟到结果、Worker SIGKILL 和有界失败；独立 DAG/兄弟分支专项本次未重跑。数据量、分区、SIGSTOP/SIGKILL、等待和预算未变。原 58 次 Planner 请求变为零；前一单次网络 18.61 秒与本次负载未控制，不承诺固定加速比或整轮耗时。

证据 runs/network-direct-plan：configure.log、build.log、build-fixture-fix.log、build-qualifier-fix.log、module-boundaries.log、registration.json、selected.txt、final.log/final.xml（首次）、network-final.log/network-final.xml（第二次）、network-qualified.log/network-qualified.xml（最终）、artifacts.json。保留失败目录和日志。纯文档收尾不重复测试。未验全仓、其他 standalone Planner 的正式前端迁移、物理多机或生产；未提交、未 push。
