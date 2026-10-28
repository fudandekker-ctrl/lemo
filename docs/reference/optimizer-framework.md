# 优化器框架审计与实施顺序

基线 `70b03a0`。本页区分现有实现、框架缺口和按需策略；它是审计结论及后续验收契约，未实现项不代表已经交付。统计指标见[统计信息策略](optimizer-statistics.md)，现有层次见[数据描述](../design/data-description.md)，本轮实测与验证见[任务记录](../work-items/optimizer-framework-audit.md)。

## 优先原则

框架优先保证职责、信息语义、生命周期、资源预算、校验、失败回退、可观测性及恢复。具体规则/搜索算法/阈值按需求添加，保持低成本扩展；可插拔首先采用现有C++内置接口和配置，不提前建设动态插件ABI或通用外部规则平台。不能把强制正确性校验做成可关闭策略。

## 源码边界审计

| 交接 | 当前实现与有效边界 | 框架缺口或后续验收 |
|---|---|---|
| PG → owned关系语义 | adapter保留字段/类型/NULL/作用域；`BoundGraphView`校验已有图 | 继续保持语义交接，不让PG算法、DuckDB局部策略取得全局优化权 |
| RBO执行 | `relational_optimizer.cpp::optimize_bound_graph`复制输入；逐次改写校验、最终公开Schema对比；共享/可失败表达式门禁；默认16轮/256变化及硬上限 | normalizing/main/CBO阶段虽有顺序，但轮数/停止原因未分别表达；规则描述、开关表、执行列表分散。需统一内置阶段描述与预算/结果类型，保持原顺序/默认值 |
| 改写安全 | 规则内先判断可移动/求值域/共享消费者，部分候选在副本校验；仅图深度耗尽按回退处理，其他非法计划抛错 | 统一声明成功/无变化/前提不足/预算不足/非法候选；不能吞掉任意异常。图校验和公开输出不变量为框架强制门禁；语义等价仍须规则证明及反例测试 |
| 图 → 统计 | `plan_bound_graph`先RBO/CBO改写，再在最终owned图上重新估计；绑定到每个RelationalBinding，不维护跨修订统计缓存 | 保持统计绑定图节点、来源快照和字段身份；后续缓存必须有修订键，不能只按显示名/旧node ID复用 |
| CBO候选 | Join顺序复用纯Join估计；`relational.cpp`明确Hash/Broadcast选择；显式策略优先，缺失/溢出保守回退 | 成本公式、资格判定和诊断部分交织；下一步分清候选合法性、统计假设、成本单位及选择结果。接口先于更复杂成本函数，但先保留现有算法/阈值 |
| 物理要求 | Dataset推导分布、落实Exchange，RDD核对实际分区域；统计不证明分布满足 | 所有新策略须经过同一物理准备及RDD校验，不能靠新策略旁路强制契约 |
| AQE候选 | `dataset.cpp::select_adaptive_plan`组合纯候选，目前按skew→broadcast→coalesce顺序首个可用；选中物化输出提供实际规模 | 优先级是当前策略，不等于通用成本最优。可先统一候选接受/拒绝原因，再按需求换比较策略 |
| AQE激活/恢复 | `query/coordinator.cpp`依赖有效输出、保存证明及持久修订后激活；恢复核对修订链，规则不在恢复时重跑 | 保持“提案→核验→持久化→安装→激活”状态边界；多对象安装的异常围栏仍遵守[master契约](../design/master.md)，不宣称已具事务原子安装 |
| 诊断/反馈 | RBO有changes/aliases/passes/limit_reached；CBO有说明；AQE有阶段计时。Bindings保留统计，但用户explain拼接约16KB后停止追加节点 | 首要缺口：统一阶段/规则ID、终止原因、候选回退原因及有界结构化诊断；显式标注截断。需要变更前后节点映射，再关联实际输出；文本explain不能当长期机器API |

现有开关表共26项，混合逻辑规则、成本策略及物理准备策略；独立开关已存在，不能据此宣称统一插件框架完成。执行器的强制图/类型/输出检查和持久恢复核验不属于这26项可关闭策略。

## RBO已有能力及暂缓项

| 规则族 | 当前已有 | 按需补充，先满足前提 |
|---|---|---|
| Filter | 安全合并、直接Project下推、InnerJoin谓词拆分下推 | 外连接/半反连接下推、一般约束传播；须有三值逻辑、null-rejecting和错误求值证明 |
| Project/裁剪 | 身份投影消除、合并、需求传播、计算Join键准备；可关闭的安全规范化 | 更多表达式组合、跨Union/窗口/共享边界裁剪；保持字段映射与共享消费者需求 |
| Join形状 | 安全InnerJoin重关联、规则重排；另有opt-in有界CBO左深搜索 | 外连接消除、更多搜索形状；规则重排与成本搜索分别管理，不能跨语义屏障 |
| Sort/Limit | TopK、范围排序策略；opt-in相邻相同直接字段排序清理 | 一般排序满足/Limit下推；必须保留SQL排序、OFFSET及求值边界 |
| 表达式 | 已有纯度/可失败性判断；Worker DuckDB仍处理任务内优化 | 通用常量折叠、NULL传播、布尔化简、CAST消除，先统一表达式语义依据；不要重复实现另一套默认类型语义 |

## 建议实施顺序与验收

1. **框架生命周期和诊断。** 收敛内置规则/阶段描述、预算及停止状态；mandatory validation独立于开关；结构化有界诊断带截断状态、根/别名映射和统计假设。验收父关闭、逐项关闭、无变化、预算退出、非法候选、公开Schema/来源不变及确定性。先不改规则顺序和默认效果。
2. **CBO交接。** 在现有关系/物理规划中区分候选资格、估计和成本比较，固定行/有效载荷/压缩字节/复制量单位，记录被拒候选原因。按当前信息选择模型，未知回退。验收同成本平局、显式覆盖、缺统计、全NULL、溢出及分布校验；沿用现有Hash/Broadcast/左深实现，不先上完整CPU/I/O或bushy。
3. **AQE交接。** 统一候选及接受原因，沿现有Coordinator核验/持久安装职责；连接同一诊断上下文与有效输出修订。验收旧输出失效、安装异常、崩溃窗口、恢复重放及预算。保留原优先级，收益评价按实际需求再换。
4. **逐项策略与反馈。** 用代表查询对照预计/实际，确定最有价值的规则；再选外连接简化、倾斜修正、频繁值或新成本项。采集昂贵信息仍需成本依据。结果正确性、估计误差和实际性能分别验收。

## Spark 4.0.1对照

- [RuleExecutor](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala)：具名Batch、Once/FixedPoint、改写完整性校验和规则诊断，作为阶段/生命周期参考。
- [Optimizer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：规则按批次编排，并区分不可排除规则；用于审计缺口，不据此批量移植全部策略。
- [CostBasedJoinReorder](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala)：搜索资格与行数/大小成本；cspark当前只有有界左深模型，不等同其搜索覆盖。
- [AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala)：物化边界、剩余计划及分布要求；cspark保留自己的Attempt和持久恢复权威。

上述是源码机制对照，不是Spark运行对照，也不引入JVM生产规划链路。
