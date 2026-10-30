# 旧版来源绑定减少逐列 Schema 重查

基线 e50bf54；范围为 PG 前端阶段观测和旧版来源计划绑定的内部重复工作。
遵守用户限制，只测 Q93、Q01、Q14、Q64、Q88，不运行原始 99 条或无关完整回归。

## 定位与修改

新增成功 SELECT 的四段诊断计时：query_convert、preplan_prepare、pg_planner、
postplan_bindings，定义及覆盖边界见 [benchmarking](../testing/benchmarking.md)。
runner 在独立 compile 预检后截取实际 SQL 的新事件，保留 calls/ns，避免混入预检。
两侧都带相同观测；本次新跑五条基线以获得此前缺少的前端分段。

Q14 基线 query_convert 2.145s，而 PG planner 调用仅 0.000949s。
源码链为 PG 转换/类型推导 → 来源 seed 编解码/验证 → 旧版逐列 bind_column → validate_schema。
旧版 validate_bound_plan 入口已检查完整来源 Schema，每列仍重复检查整份 Schema。

tests/legacy/plan/bound_plan.cpp 的私有 bind_expression 在该入口内部复用已检查的 const Schema，
按稳定字段 ID 构造列表达式；递归表达式共享同一调用范围。保留字段存在性、类型、NULL、
表达式深度/形状和输出契约，非法未引用来源列仍在入口拒绝。独立公开绑定入口及 bind_column
仍执行原有检查；无公开跳过选项、跨调用缓存或格式/调度改动。v2 聚合绑定路径保持原样。

## 聚焦验证

cspark、PG module、bound_plan_test、pg_adapter_test 构建成功；bound_plan/pg_adapter 2/2
通过（3.87s）。新增宽 Schema、稀疏字段 ID、多类型/NULL、字节往返、非法未引用字段、
未知字段/类型不匹配、独立接口拒绝非法 Schema 与空 Schema 常量绑定覆盖。
module boundary、Python 编译和 diff 检查通过。

## 五条结果

SF0.01、AQE off、Debug/macOS ARM64、同机双单槽 Worker。两侧 statement=180s、
coordinator=180000ms、frontend RPC=10000ms；超时预算相同，未作为优化手段。
相同 runner、manifest、原始 SQL、来源映射；BoundPlan 字节一致、Task 数为 10/21/162/119/88。
两轮均 5/5 精确正确；每条四个前端阶段均一份、Portal 一份，Worker 逐任务覆盖完整、
control dropped_spans=0 且 coverage 之和等于 window。runtime/runner 摘要测后未变。

| SQL | query_convert 前→后 s | Portal prepare 前→后 s | SQL 前→后 s | Worker execute 累计 前→后 s |
|---|---:|---:|---:|---:|
| Q93 | 0.060536→0.049349 | 0.009947→0.007390 | 0.555584→1.083803 | 0.064312→0.086292 |
| Q01 | 0.137156→0.101760 | 0.030434→0.020213 | 1.011758→1.190735 | 0.100544→0.181946 |
| Q14 | 2.144950→1.256564 | 0.353782→0.203295 | 8.851974→9.664568 | 1.056918→1.546909 |
| Q64 | 1.198468→0.466394 | 0.161330→0.107540 | 6.760754→6.340427 | 1.101132→1.459634 |
| Q88 | 0.454400→0.290916 | 0.108203→0.063101 | 3.200773→3.719313 | 0.439096→0.586618 |

Q14 preplan_prepare 0.344299→0.192474s，postplan_bindings 0.182653→0.057491s，
PG planner 0.000949→0.001000s；Master planning 0.583408→0.571767s。
前端目标阶段普遍下降，但总时间没有普遍下降。Q14 Stage 4.325304→6.289061s，
Worker execute 累计也上升；不能把单次两轮端到端波动全部归因于改动，不能宣称整体稳定提速。
Worker 累计是任务 wall time，不是纯算子 CPU 或 SQL 关键路径，不能用两者比例证明纯框架开销。

## 下一热点及证据

优化后 Q14 Stage 内 task_prepare 累计 1.165s、result_select 1.168s、task_admission 0.609s、
task_submit 0.476s；task_build 仅 0.003s，result_commit 0.018s。
应继续追准备和结果选择内部的具体调用，包括 RPC/元信息/文件操作；这些累计区间可能重叠，
不可直接相加或全部判为无效校验。Q14 前端转换仍 1.257s，也有继续优化空间。
本轮没有新增多主机、Linux、容量或故障恢复证明。

制品在 runs/framework-bindings/：baseline-off 与 optimized-off 各自 report.json、
query-cycles.json/md、telemetry 和 PG 日志；comparison.json 保存两侧逐条阶段与覆盖断言，
artifact-sha256.json 冻结制品摘要；artifacts/baseline 保留带同样计时的基线可执行文件和 module。
build-optimized.log/focused-tests.log 保留构建与小测试结果。
