# 算子分布与 Shuffle 补齐

基线：`main` 的 `17a318e`；分支：`codex/operator-architecture-review`。2026-10-26 用户授权盘点并补齐“应按键分发却仍固定 Gather/Broadcast”的执行路径。本文记录实现和验证；唯一架构契约见[标准设计](../reference/sql-semantics.md#shuffle-distribution-completion)。没有改 SQL、来源类型、比较标准、PG Portal ABI 或调度/输出权威。

## 本轮盘点及实现

| 范围 | 基线行为 | 当前实现及必要边界 |
|---|---|---|
| 分区窗口、排名及已有窗口帧 | 所有窗口 Gather | 非空 PARTITION BY 经私有 Project 准备计算/组合键后 Hash；每个完整窗口分区由一个 Task 原生计算。无分区键仍 Gather |
| 等值 LEFT/RIGHT/FULL、Semi、左右 Anti | 左侧类右广播，右侧类 Gather | 双侧 Hash，保留完整原谓词、NULL 安全比较及未匹配行；安全计算/扩宽键沿已有 Project 规则准备。显式右广播策略保留；无可证明等值键不盲目 Hash |
| IN/NOT IN Mark | 完整右广播 | 保留：单靠右侧本地桶不能证明全局空集及 NULL 存在性，仍需完整右域；没有把普通 equi Join 改写直接套到 Mark |
| INTERSECT/EXCEPT DISTINCT/ALL | 双 Gather | 对完整行生成组合分发键，双侧 Hash 后原生计算该等价类的重复次数；NULL 相等域和袋语义保持 |
| GROUPING SETS/ROLLUP/CUBE | 全输入 Gather | 按显式 set 分支：非空 set 组合 Hash，空 set 的可合并聚合走既有 partial/merge；随后袋 Union。真实 NULL、合成 NULL、GROUPING 位顺序、重复 set 和空总计保持 |
| 普通多键分组、完整组 DISTINCT/统计 | 首键 Hash；部分计算键 Gather | 可用私有列预算内按组合键 Hash；原分组键和完整组聚合保留。没有把统计/去重状态错误地按标量 SUM 合并 |
| 全局排序 | Gather 单任务；有限 TopK 已裁剪 | 末端 Sort（可后接仅 Project/Filter）走共享输入、全局 min/max 小状态、Range Shuffle、分区排序及有序交付；有限 TopK 保留。内部 Sort/Limit、共享 Sort 或证明/宽度预算不足时保留原路径 |

普通 Hash 的组合键是 `__cspark_partition_hash`：按固定 DuckDB 1.4.3 对各个原类型值求 hash，精确保存到 DECIMAL(20,0) 私有列，再沿原字段型 Hash Exchange 分发。相同完整键必定同桶；hash 冲突不取代完整键比较。没有新增公共 STRUCT、第二套计划或调度器。

GroupingSets 采用现有算子的分支 lowering，不宣称已迁移 Spark Expand 或统计多字段状态合并。固定图宽度/元数据预算不允许扩展时回退原完整域；不能因增加私有列而放宽 10000 字段上限。

## 排序与协议

Range 路径对固定输入先物化一次，复用现有查询内共享 Stage。先以可合并 MIN/MAX 取得同一 leading key 的全局界，再将每行映射为单调的有界桶号。NULL 按 NULLS FIRST/LAST 进入端点桶；相同 leading key 不跨桶，故完整次级键在桶内排序即可保持全局字典序。数值/日期与 C 排序文本的插值只影响负载，精度折叠或公共前缀可令更多值同桶；不改变排序正确性。

这不是 Spark RangePartitioner 的采样、分位点或倾斜优化实现，不承诺均衡或性能收益。当前仅允许末端范围排序及固定规范 Task 片段；内部排序及一般消费链的范围/顺序满足仍保守回退。

- LocalPlan v38 增加内部组合 hash Scalar；v39 增加内部 RangeBucket Scalar 与 PartitionSort。PG 白名单不因此开放内部函数或 UDF。
- Task v5 表达 Range 输出：桶号是非 NULL BIGINT，Writer 直接路由，不再次 hash；非法/越界桶在发布前拒绝。v5 显式保存可选表用途标记；v1–v4 字节布局不变。
- ExecutionPlan v12 保存 Range Exchange/输出布局，沿用 v11 的可选表用途和 v10 Task 片段区段；v1–v11 继续读取。BoundPlan v4/v5、Result v2/v3、Remote v7 不变。
- Worker 能力通告和 master 准入统一要求 Task 5，拒绝 Task 4；未验证混合版本滚动升级。
- 每个结果 Task 对应一个完整范围，任务数组严格按范围编号排列。PG 远端结果沿该顺序消费；CLI 收集有序文件时使用单线程保序拼接，不重新全量排序。

RDD 与持久执行计划同时证明 Hash 键、桶域、完整输入覆盖及消费归属；窗口和外连接不再仅靠 Global/单 Task 标签验收。Range 还验证分发表达式与首排序键/方向/NULL 规则、对应桶归属、Task 顺序和规范片段。已有 AQE 对未证明的新窗口/集合/外连接/范围片段继续保守拒绝，不新增运行时改写权限。

## 原生 Semi/Anti 修正

开发中发现固定 DuckDB 1.4.3 的带等值及残余条件 ANTI 会丢未匹配重复行：明确构造的右侧应返回 6 行，直接 SQL ANTI 稳定返回 5 行，独立左外连接存在标记与逐行枚举均返回 6。同域 SEMI 应为 2 行却返回 3 行。Worker 原生绑定的完整输入反例也失败，不能只调整 oracle 掩盖问题。

当前仅对带等值及残余的 Anti，在任务内用原生 LEFT JOIN 加私有存在标记/NULL 过滤实现，RightAnti 仍仅在 native 树交换保留侧；完整谓词、对外字段身份及类型不变。Semi 同域以 task-local 行号区分原输入行，实际 Inner 匹配后按行身份保留一次；不能对公共值 DISTINCT 而丢输入重复行。纯等值及原非等值路径保留。修正可能比 native Semi/Anti 做更多匹配，不作性能收益承诺。反例和原始计数保存在 `runs/shuffle-completion-validation/anti-oracle/report.json`；Worker 测试以明确的重复行袋作独立期望值，并覆盖 6400 行 probe 跨 chunk。此修正不提升依赖版本，不放宽前端能力。

## 源码与验证对应

| 契约 | 源码 | 验证入口 |
|---|---|---|
| 分布选择、计算/组合键、分组集、范围排序 | master/planning/relational.cpp、relational_optimizer.cpp、bound_aggregation.cpp | bound_plan、typed_execution、真实 PG shuffle 专项 |
| Hash/Range 依赖与端口 | plan/{dataset,rdd}.hpp、master/planning/{rdd,compute_graph}.cpp | dataset、typed_execution、task_protocol |
| 键与完整域、持久计划防篡改 | plan/{dataset_graph,typed_execution,plan_codec}.cpp、protocol/local_plan* | local_plan、task_protocol、bound_plan、typed_execution |
| native 函数、排序、Anti 与直写 Range 桶 | worker/local_plan.cpp、worker/shuffle_io.cpp、executor/output_writer.cpp | worker_local_plan：5000 行跨 chunk、NULL/NaN/Infinity、非法桶、重复行 |
| 交付/恢复、准入 | master/query/{coordinator,shuffle_manager}.cpp、cluster/registry.cpp、worker/server.cpp | cluster_registry、consumption、typed_recovery、拆分网络恢复与 pg_resident |

开发期已取得：真实 PG 双 Worker/3 分区 33 条 SQL，含分区与全局窗口、计算键外连接、Semi/Anti/Mark、集合、分组集、去重/统计及各来源类型排序；带失败排序键不交付结果。恢复开发专项含窗口和 Range 的选中输出复用、Worker 重启且输出丢失后的 lineage 重算、原重试预算拒绝；保存图逐字不变。最终制品完整 CTest 仅运行一次：67/68 通过（889.14 秒）；唯一失败为 S3 写入测试将配置路径与依赖软链接解析后的路径比较。按 InsertContext 保存规范化配置路径的契约修正测试断言，并校验同一目录后，该完整单项补验通过（33.30 秒）。运行时源码和二进制未变，68 项均已覆盖通过，但不将首次完整运行改写成 68/68。独立 metadata 回归 2/2 通过（1.61 秒）。最终 33 条真实 PG SQL 专项通过；完整 typed_recovery 覆盖新增窗口/Range 故障场景。记录及原始失败日志保存在 `runs/shuffle-completion-validation/summary.json`。

实际开发失败保留：首次 PG 专项被 Worker 硬编码 Task 4 通告阻断（实现交接错误，已修为 5）；CORR oracle 空域 NaN 按既定 PG NULL 契约归一；新增 Anti 独立反例先失败再修正。最早恢复脚本缺少 worktree 的 runs 目录是准备故障，创建目录后才进入引擎验证。

验证限 macOS ARM64/单机回环进程，不是物理多机、Linux、新容量或 Spark 完整兼容证明。未重跑原始 TPC-DS 99；之前 99/99 仍仅为跨五制品累计正确的历史记录。分支本地交付，不推送或合并 main。

## 路径独立性补验

S3 写入专项固定创建新的临时目录及依赖软链接，以相对 `--extensions extensions-link` 从该目录启动写入，再从测试原目录继续恢复验证。测试夹具在保存恢复上下文前把配置转换为绝对规范化路径；断言验证绝对规范化形式及 `samefile` 目录身份，不依赖仓库实际位置或软链接目标的字符串形式。此用例用于防止更换 checkout/启动目录再次触发同类断言；不是将已有作业目录整体搬迁后自动恢复的能力，恢复期间原引用目录仍须存在。仅测试脚本与夹具变化，生产运行时不变；完整 S3 写入专项 1/1 通过（33.41 秒），结果见 `runs/shuffle-completion-validation/s3-relative-alias-acceptance.log`。

新增场景先后揭示夹具未转换相对路径、macOS `/var` 与 `/private/var` 当前目录别名导致字符串不等；失败日志保留在同验证目录，最终检查按目录身份比较。
