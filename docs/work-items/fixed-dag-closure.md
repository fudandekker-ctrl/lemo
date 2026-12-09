# 固定 DAG 分支、共享 Exchange 与恢复

日期：2026-10-24。基线 main `108f851` 加已本地提交的[输出契约切片](output-completion-contract.md)。本轮实现与验收完成，保留前轮改动；两轮均随本次提交交付，未推送。

历史兼容边界：`typed_recovery` 与保存图续跑属于当时实现。现行执行态和结果恢复范围见[查询恢复指南](../guides/recovery.md)。[Union 流式修复](union-streaming-fix.md)已定位顺序批次路径并撤销本文记录的完整物化规避；本文保留当时实现与验收事实，不作为当前读取策略。

## 范围与实现

沿用 Dataset → RDD → Stage → Task 单一链路，不扩展算子、类型、AQE、缓存或其他服务。

- `modules/query/runtime/master/src/planning/rdd.cpp`：相同 RDD 输出、Exchange 种类、桶数及 Hash 字段复用一个 Exchange 身份；消费依赖和读取次数各自保留。不同输出或键不合并。已有 StagePlanner 按 Exchange ID 复用生产 Stage，无需再建调度模型。
- `modules/engine/executor/src/native_plan.cpp`：原生多文件 UnionAll 的流式读取复现少行，完整物化读取可返回全量。含 Union 的绑定树采用 DuckDB 内部完整物化，其余片段保留流式读取。未修改 DuckDB 依赖、SQL 化计算或增加 Stage；该适配会影响本地资源峰值和首批延迟，大结果容量未验证。
- `modules/query/runtime/master/tests/typed_execution_test.cpp`：固定 ExecutionPlan 描述单输出共享生产者、两条过滤分支及 UnionAll 汇合；不实现测试规划器。
- `typed_execution`：覆盖相同/不同分布身份、Hash/Gather/Broadcast 共享、窄依赖融合两 Stage 与再分布四 Stage、重复与 NULL 数据、共享输出丢失后只补对应生产分区一次、保存图和发布完整性。
- `typed_recovery`：新增菱形图 Coordinator SIGKILL、选中结果复用、Worker 重启且输出丢失、原尝试预算耗尽；恢复入口仍是生产 CLI，保存图字节不变。
- DAGScheduler、TaskScheduler、OutputTracker 和 Attempt 原子发布机制沿用既有实现。独立分支非波次推进、并发失效/迟到报告、Worker 失败及必需桶覆盖验收由既有 control/network/worker 场景一并验收。

## 开发验证与定位

新增菱形图先复现 Dataset 规划重复 Exchange，日志 `runs/dag-before-fix.log`。修复后继续发现汇合少行，缩小到单进程两输入、多文件原生 UnionAll；关闭优化和显式推进流式读取均未解决。对 Union 完整物化后正常执行和共享输出修复通过，日志 `runs/dag-focused-finaldev.log`。未把定位期间的临时试验配置留在代码中。

新增夹具初轮失败为 Preserve 仍带 Hash 键，以及复用 raw_schema 时错误硬编码字段 ID；已按真实 Schema/分布契约修正。随后修正恢复测试 oracle 的 UNION/EXCEPT 优先级，使用双 MATERIALIZED CTE 比较完整袋结果；原结果数据完整。不是依赖/bootstrap 故障。原日志 `runs/dag-focused-acceptance-dev.log` 保留。

## 最终验收

- 最终主构建无过滤完整 CTest **68/68**，709.03 秒，包含 Hudi/S3/PG/console 与全部拆分网络场景。日志 `runs/dag-full-regression.log`；本轮没有完整回归失败或补跑。
- 独立元信息服务完整验收 **2/2**，0.87 秒，构建无待编译项；日志 `runs/dag-metadata-acceptance.log`。
- 开发聚焦最终 typed_execution 1/1（6.05 秒，`runs/dag-focused-graphs.log` 中恢复 oracle 尚失败，保留该失败）；修正 oracle 后 typed_recovery 1/1（4.67 秒，`runs/dag-focused-recovery.log`）。完整主回归已覆盖这些检查，未重复 quick。
- 构建、模块边界（204 个源码/头文件）、Python 语法、173 个所改文档本地链接及差异格式检查通过。主注册 68、独立注册 2，完整主套件包含新增菱形图场景。
- 验收期间 303 个运行/构建/测试输入摘要未变。注册名单、选择理由及结果保存在本地 `runs/dag-validation.json`；原始失败和临时定位日志均保留。

公共执行读取适配影响多个入口，因此对最终整合制品运行一次完整主回归；未复用前轮的 67/68 加修复后 1/1 代替本轮回归。无新增编译警告。

## 限制

验证仅限 macOS ARM64 本机/回环。并未证明任意规模 DAG、物理多机、Linux、吞吐或大物化结果资源上限。共享身份限同一固定 RDD 输出与完整分布契约，不跨查询缓存，也不承诺纯窄依赖公共子图只计算一次。多个不同 Exchange 布局仍可分别生产；每个 Task 只执行一个输出根。
