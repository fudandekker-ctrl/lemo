# Stage 完成职责：移除逐 Stage 全计划重查

2026-10-26；基线 d7b1c0f。用户确认沿 Spark 式职责边界优化 Stage 完成：依赖有效 Task 输出
登记和齐备性，不重复证明上游计算正确。仅 Q93/Q01/Q14/Q64/Q88 对照与直接相关小测试。

## 修改

MaterializationState 建立时，用既有 encode_plan 的 mandatory independent decode 结果保存私有
计划定义。完整计划/codec 检查位于这个建立边界。调用方后来修改容器或保留的可变表达式引用，
不能改动该定义；没有公开可重复使用的“已验证标记”或允许任意调用方跳过检查的接口。
初始状态现在会提前拒绝 wire 不可接受的计划/查询身份，生产执行入口本就要求该 codec 契约。

replace_unstarted_tasks 仍执行完整新计划检查、允许变更范围检查及 query 绑定。
普通入口保留原有一次 encode+decode 并接住已解码结果；AQE writer 入口精确匹配后，
从 writer 私有、独立解码且无调用方可变别名的计划取得定义，复用不可变表达式。
不对借用证据跨 writer 更新存储引用；私有计划的值拷贝可保留独立对象的不可变表达式所有权。
通过全部检查后才 move 安装，不改原有跨对象非原子 activation/error/fencing 契约。

commit 调用私有的本 Stage 统计实现，不再 validate_plan 整个查询图。Stage/Task/query 身份、
完整 selected 集合、重复/混合 Attempt、operation、输出布局、路径唯一性及计数溢出检查保留。
原 stale/invalidated Attempt、重复提交的不可变输出约束、generation 更新逻辑不变。
Task 成功登记、Shuffle 输出权威、DAG 依赖及 Reader 的读取/格式错误处理不变，不增加业务结果验算。
公共 summarize_stage/summarize_stages 对任意调用方仍完整验证计划。

一次性计划建立比原先单独 validate_plan 多了 codec/所有权建立工作，已计入 Stage window，
不是把每个 Stage 的开销移到计时窗口外；更新的 writer 路径不新增重复 codec round trip。

## 小测试

stage_statistics 与 dataset 2/2 通过，3.03s。覆盖：

- 私有提交结果与原公共单 Stage/批量统计的同输入编码完全一致；空分区、错误身份、缺失/重复/
  混合 Attempt、布局、路径、溢出拒绝，拒绝后不产生 ready 状态。
- caller 计划容器修改、caller 保留非 const 表达式的修改不能改变已登记定义。
- 初始、普通修订、writer 证据修订三种建立路径隔离表达式；后续相同修订仍能正确匹配。
- 原 dataset 的 AQE、materialization、失效/重试/generation 和拒绝矩阵继续通过。

额外补充初始 NUL/空 query 拒绝断言后，仅重跑 stage_statistics；未改运行时或追加 SQL。
模块边界、diff、文档链接和冻结 runtime/module/runner 摘要另行核对。

## 五条 SQL 对照

两轮仅这五条原始 SQL，AQE off、SF0.01、单机两个单槽 Worker、Debug/macOS ARM64；
相同 statement=180s、task/admission=180000ms、frontend RPC=10000ms。
两轮均 5/5 精确正确，任务数 10/21/162/119/88 相同，BoundPlan 字节相同；PG模块、runner、
数据 manifest 相同。Worker 逐任务与前后计数器完整匹配，无缺采，control drops=0且覆盖和等于window。

| SQL | result_commit 前→后 s | Stage 前→后 s | SQL 前→后 s | Worker execute 前→后 s |
|---|---:|---:|---:|---:|
| Q93 | 0.005978→0.000713 | 0.373→0.283 | 0.672→0.582 | 0.099→0.063 |
| Q01 | 0.027274→0.001723 | 0.723→0.606 | 1.314→1.209 | 0.170→0.118 |
| Q14 | 2.738589→0.017579 | 7.904→4.766 | 14.944→11.554 | 1.582→1.145 |
| Q64 | 1.214808→0.012519 | 5.486→3.706 | 8.657→6.790 | 1.454→1.217 |
| Q88 | 0.496655→0.007475 | 2.863→2.335 | 4.673→4.069 | 0.636→0.614 |

Coordinator 进程 CPU 前→后：Q14 4.997499→1.998849s，Q64 2.353850→1.104679s，
Q88 1.143441→0.701376s；支持本阶段重复图处理成本已消除。五条端到端在本样本均下降，
但 Worker 与机器负载也有变化，不把所有下降归因于本次修改，不承诺稳定性能比例。
没有追加 99 SQL、AQE-on 全套或无关系统回归；AQE 更新由上述直接相关 dataset 用例覆盖，
不是新增物理多机/崩溃恢复/大数据容量证据。

证据：本 worktree runs/framework-commit/{baseline-off,optimized-off}/query-cycles.json/md、
report.json、telemetry；comparison.json/csv 为对照，focused-tests.log/admission-test.log 为小测试。
原 baseline binary/module 在 artifacts/baseline，冻结摘要在 frozen-sha256.json。

剩余普通链路的前端/adapter、Master 规划、Task 准备/派发与等待仍需继续定位；
Worker execute 累计不是纯算子 CPU，也不能直接从 SQL wall time 相减充当框架关键路径。
