# 当前目标：C++ Spark 架构收敛与持续演进

更新日期：2026-10-25。第一阶段作用域/派生关系转换已于 `9a027ec` 完成并通过最终验收；长目标已获授权，正实施架构、有界逻辑优化、物理规划及普通主路径 AQE。状态入口为[开发进展](README.md)，唯一目标架构为[标准设计](../design/README.md)。

当前按用户授权连续补齐已知能力：累计 ROWS/RANGE、窗口 STDDEV_SAMP、DENSE_RANK/ROW_NUMBER 与多排名已完成，最终原始 99 条默认 20 秒 52/99 精确一致，仅新增 Q51，无回退；Q88 为唯一超时。以[当前进展](README.md)和[唯一记录](../work-items/architecture-evolution.md#window-batch)为准。SQL/来源类型不变，主要跑 cases；重型全回归、共享计算/物化 CTE 暂缓，本地提交、不推送。下述阶段候选/计数保留历史。

PG 负责 SQL 接入、绑定与前端编译；converter 转自有 C++ 关系语义；C++ master 拥有后端优化、分布式物理规划及 AQE；现有 Dataset/RDD/Stage/Task/Shuffle、调度与恢复持续完善；C++ Worker 直接交 DuckDB 做局部优化和执行。迁移 Spark 对应能力不是引入 JVM Spark/Catalyst 或 JNI，不替换现有 C++ 执行主体。

下一阶段逐步明确逻辑/物理/片段的职责、作用域/属性绑定及规则基础，再完善物理属性和普通 PG 主路径的 AQE。详细契约在[计划演进](../design/README.md#plan-evolution)与[AQE 演进](../design/README.md#adaptive-plan-evolution)，具体实现切片由用户另行确定，不能从本文自动领取全部开发工作。

当前主线是明确关系逻辑计划、分布式物理计划与 Task 片段的职责，以及字段身份、类型/属性和 lowering 的交接。先核对现有调用链与契约，再用已有算子的最小完整切片演进 BoundPlan、Dataset/RDD 和 LocalPlan；不以增加 SQL 通过数代替架构收敛，不另建计划或调度体系。

调用链与最小方案已完成只读梳理并写入[标准设计](../design/README.md#plan-layering-current)。下一实施候选为现有 v4 内等值 Join：分开类型化关系访问、Hash/右广播分布决策、Dataset/RDD 与局部片段构造，验证同一关系输入在两种物理选择下保持字段映射和精确结果。该设计梳理阶段未实施运行时改造；后续长目标已获授权，当前按功能切片推进，验证另行记录。

共享计算/物化 CTE 已记录为**非当前主线、暂缓、未实施**。producer/consumer、物化引用及 Attempt/generation 的关联留待后续讨论，不作为下一步开发任务；现有相关拒绝保持。详细记录见[开发进展](README.md)。长目标允许在既定语义内持续实施；核心契约问题先记录证据和方案，继续独立部分。

前序代码已本地提交：单机双 Worker 验收、原始 TPC-DS 基线、组合算子/DOUBLE/表达式及标量函数。当时主回归 68/68、元信息 2/2，原始 99 条中 18 条精确一致；全部来源类型与原始 SQL 保持。范围及限制见[标量交付](../work-items/scalar-functions.md)。未推送，物理多机及 Linux 新原生路径未验证。

本轮已接通普通 FROM 子查询及安全非递归 CTE，最终完整原始 SQL 验收 26/99（原有 18 条全部保留）。主完整回归一次 68/68（743.09 秒）、元信息 2/2、独立 frontend adapter 1/1。最终验证与尚未支持的物化/关联边界见[交付记录](../work-items/relational-scopes.md)。

长目标基线 `35efbac`：先完成关系访问、物理决策及片段构造边界，再接安全的有界逻辑规则和普通 PG 主路径受限 AQE。原始 TPC-DS 99 条作为阶段回归，SQL/来源类型不变；共享计算继续暂缓。按完整功能本地提交、不推送，当前未取得新阶段验收。

当前连续补齐：已提交累计窗口 `0047540`，排名族第二批实现并通过聚焦与 resident 专项，整批原始 99 条默认条件 52/99 已验收。分组集、标量子查询/内部参数的证据与最小契约方案见[标准设计](../design/README.md#remaining-relational-contracts)，此部分待讨论而非已实现；共享计算/物化 CTE 继续暂缓。
