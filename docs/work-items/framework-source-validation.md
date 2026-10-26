# 五条 SQL：来源描述检查不再构造临时旧版计划

2026-10-26；基线 eee7e5b。范围为 Q93/Q01/Q14/Q64/Q88 的局部优化，不追加 99 SQL 或大回归。

## 定位

在 QueryService observe 明确返回 running/planning 时，对自己启动的 Q14 Master 做一次 1s
系统采样。调用链命中 optimize_bound_graph → validate_bound_plan → validate_graph_bound_plan →
source_binding → 旧版计划验证 → bind_column → validate_schema。
该采样实际仅得到 4 个样本，不能用它量化 CPU 份额；它用于定位，随后由源码与阶段计时确认。
采样 Q14 精确通过，但该次耗时受 profiler/observe 影响，不纳入优化前后时间对照。
原始 sample、planning-observation 与独立 profile-q14 报告保留于 runs/framework-planning/。

源码确认：每次检查 graph 来源都会构造并丢弃一个 v1 identity Scan→Project。
其每列投影绑定又通过 bind_column 重复验证整个 Schema，带来随列宽近似平方增长的 Schema
检查/集合分配。优化器等调用边界反复验证关系图，放大了这个与真实图计算无关的成本。

## 修改及保留契约

新增 src/plan/source_binding_validation.hpp 私有 helper，直接检查来源名、Schema 与固定快照描述。
v1/v2 validate_bound_plan 的原来源检查也复用该 helper，避免两处拒绝条件漂移。
graph 不再调用 source_binding 生成临时 v1 计划；source_binding 公共工厂本身保持原有结构和行为。

保留名称/NUL/长度、Schema 宽度/类型/字段 ID 与名字、快照身份/metadata URI/revision/snapshot ID
检查。graph 自身更严格的 source identity、禁止物理文件/统计、input port/Schema 对应关系、
LocalPlan 和 shared roots 检查均保留。生成的 identity 树是实现临时产物，删除它不改变真实
关系图、字段身份、类型/NULL、优化规则、ExecutionPlan/Task/恢复格式或输出权威。
无缓存、跨调用验证标记、跳过验证开关或新增公共 API。

## 局部验证与基线复用

bound_plan 与 pg_adapter 2/2 通过（3.50s）；在来源测试中进一步显式断言 accepted/rejected
预期后只重跑 bound_plan，1/1 通过（3.22s）。测试以原 source_binding 为参考，覆盖有效/无快照、
NUL/空名称、空/非法/重复字段 Schema、错误 DECIMAL、快照空/NUL/超长字段、非正 revision、
负 snapshot ID；保留 physical source 和 graph 256 字节来源名限制拒绝。

没有再跑一轮相同基线：先核对当前 binary/PG module/runner 的 SHA-256 与前轮
runs/framework-portal/optimized-off 完全相同，复用其五条报告。基线 artifacts 另存于
runs/framework-planning/artifacts/baseline。基线不是同一时刻的稳定环境对照，不能据此承诺速度比例。

优化后仅运行这五条，均精确正确、0失败/超时。相同原始 SQL/数据 manifest/来源类型/runner，
SF0.01、AQE off、Debug/macOS ARM64、两单槽 Worker；statement=180s、task/admission=180000ms、
frontend RPC=10000ms。BoundPlan 字节和每条 Task 数相同，Portal 捕获均一份、Worker 逐任务计时
完整；control 无 drop、coverage 和等于 window。冻结 runtime/runner 摘要在测量后未变。

| SQL | Master planning 前→后 s | Portal prepare 前→后 s | SQL 前→后 s |
|---|---:|---:|---:|
| Q93 | 0.018005→0.010593 | 0.014405→0.010135 | 0.696932→0.668431 |
| Q01 | 0.088549→0.032036 | 0.044019→0.029821 | 1.334330→1.273914 |
| Q14 | 2.062005→0.575154 | 0.527444→0.350104 | 11.709563→10.068839 |
| Q64 | 0.635540→0.281631 | 0.230676→0.155887 | 6.736540→7.106309 |
| Q88 | 0.389918→0.146241 | 0.173736→0.105065 | 4.471742→3.655696 |

目标 Master 与 Portal 阶段五条均下降；Q64 的 Stage 从 3.585s 变为 4.512s、Worker execute
累计从 1.261s 变为 1.432s，总时间反而略升。机器负载和其他阶段有波动，不能把全部端到端变化
归因于这次修改，不宣称五条都整体提速。未新增故障恢复/物理多机/容量证据。

## 后续热点

优化后 Q14 SQL 10.069s、Master planning 0.575s、Stage 5.418s、Worker execute 累计 1.451s。
Gateway 之外 3.092s，其中 Portal prepare 0.350s，尚有约 2.742s 未细分。
需继续拆 PG 分析/初始规划、Gateway 构造解码等边界，以及 Stage 的任务准备/派发/等待；
未归属时间不能直接标成 PG 规划或纯框架空耗，Worker 累计也不是关键路径或纯算子 CPU。

原始优化后报告与逐条视图在 runs/framework-planning/optimized-off/{report,query-cycles}.json、
query-cycles.md、telemetry/。comparison.json/csv 指明复用基线目录及所有比较项，
focused-tests.log/rejection-test.log 为小测试，profile-q14.log/sample 文件仅用于定位。
