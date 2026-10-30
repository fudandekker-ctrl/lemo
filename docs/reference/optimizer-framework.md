# 优化器框架与当前入口

正常查询使用 PG-owned NativeQuery → 固定 DuckDB Binder/Planner/Optimizer → cspark 分布式 PhysicalPlan → RDD → Stage/Task。源码入口为 [query.cpp](../../src/native_planning/query.cpp)、[optimizer.cpp](../../src/native_planning/optimizer.cpp) 和 [编译组合](../../src/cli/sql_execution.cpp)。职责与配置见[规划复用设计](../design/duckdb-distributed-planning.md)及[集群配置](../guides/deployment/cluster.md)。

旧 BoundPlan 关系优化器、手写语义降低、成本估计/反馈模型以及专属测试库已删除。本页原有实现清单和验收结论属于已退役实现，不能作为 NativeQuery 的能力证明。当前实现与剩余验收见[原生规划跟踪](../work-items/native-planning-completion.md)。

必要物理属性准备与 RDD 展开由 master 负责；自有优化器仍为空接口，不接入 Exchange 复用或新 AQE 规则，分别见[数据描述设计](../design/data-description.md)与[master 设计](../design/master.md)。实际输出统计由 StageStatistics 维护；旧 optimizer-feedback 模型已删除，不提供预计与实际逻辑节点的自动关联。

<a id="优先原则"></a>
<a id="源码边界审计"></a>
<a id="rbo已有能力及暂缓项"></a>
<a id="可关闭的安全投影规范化"></a>
<a id="基础-rbo-规则的适用边界"></a>
<a id="建议实施顺序与验收"></a>
<a id="spark-401对照"></a>
<a id="规则执行与诊断契约"></a>
<a id="cbo候选决策与诊断契约"></a>
<a id="预计与实际反馈关联"></a>
<a id="多分组域的共同输入"></a>

以上历史专题的实现与专属测试均已退役；保留定位锚点，以便既有引用落到本页的当前入口说明。
