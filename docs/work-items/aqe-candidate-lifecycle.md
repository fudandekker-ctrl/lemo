# AQE 候选、核验和激活诊断

有效契约由 [master 设计](../design/master.md#aqe-候选核验和激活诊断)维护。候选观察保留 coalesce 的实际选择，并记录物理程序真正选中的 broadcast/skew；旧固定三槽和稀疏抑制状态保持删除；观察器仍记录输入 generation、证明核验、各所有者安装及激活结果。

观察器有界且尽力导出，不参与输出选择、调度或恢复。安装异常使查询失败并清理，没有跨对象回滚或 master 重启续接保证。历史持久修订链与旧三规则验证记录不能代表当前能力。

对应行为覆盖见 `tests/master/dataset_test.cpp` 的观察器合同与 `tests/native_planning/pipeline_optimization_contracts.hpp` 的实际 coalesce 开关及诊断断言。测试代码存在不表示当前制品已经运行通过。

## AQE 内存候选快照（2026-11-02）

实现把内存候选的完整文本往返换为自有对象快照、一次完整图校验及精确容量计数；公开通信/导出 codec 和运行状态权威保持。字段遍历在实际编码与计数之间共享，原生 payload 的 hex 长度直接计算。完整合同归[执行计划协议](../reference/protocols/execution-plan.md)，不在这里复制。

实际读取 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AdaptiveSparkPlanExec.scala` 中完成事件合并、内存候选比较与采用，`QueryStageExec.scala` 的 `resultOption`/`mapStats`，`CoalesceShufflePartitions.scala` 的 `updateShuffleReads`，`ShufflePartitionsUtil.scala` 的普通 coalesce 数组遍历；测试读取 `AdaptiveQueryExecSuite.scala` 的 `runAdaptiveAndVerifyResult` 和 SPARK-34899 不可合并时保留原计划及结果断言。采用在内存对象上接纳候选的方式；本项目仍独立持有执行图，并保留完整图校验、codec 字段/容量、修订预算、generation/选中 Attempt、Worker 能力和未启动 Stage 围栏。没有迁移 Spark stageCache、事件合并或统计发布机制，未运行上游测试。

验证范围：快照与 codec 的对象/字节及转义长度一致、调用方修改隔离、非法图/NUL/容量拒绝，既有 candidate 接纳拒绝、物化变化和安装围栏，以及 coalesce/broadcast/skew 的真实执行。专项快照计时可只读加载保存的 Q4 计划，不能代替 Q4 端到端复测。第一阶段制品的一次范围验收报告 `runs/test-runner/20261102T151316Z-2e6a5d4d/report.json`：9 个主工程入口全部通过（consumption、dataset、module_boundaries、native_physical_adaptive、native_physical_skew、pg_resident_aqe、stage_statistics、task_protocol、typed_execution），CTest 共 40.79 秒；documentation 6 项通过。没有产品测试失败。首次环境准备指定的旧 PG 安装未通过只读来源校验，换用已验证安装后独立构建和注册预检通过，不将该环境拒绝算作产品失败。

本机 macOS ARM64、Debug、单测试槽位，只读加载原 Q4 保存计划（1,206,967 字节），显式导出与原文本逐字节一致。七组交替测量中位数：对象快照 **204.715 ms**，原快照等价编码→完整解码路径 **360.416 ms**，减少约 **43.20%**。原路径在同一制品中通过显式导出后完整解码重现，不包含公开 encode_plan 额外的前置全图校验；两边均释放新对象。摘要 `runs/aqe-memory-snapshots/summary.json`，原始计时在该验收的 CTest 日志。此结果不是远端 Release、Q4/Q5 SQL 重跑或 AQE 3.726 秒整体改善证明；剩余完整图校验、物化复核和安装未在本项继续优化。

### 不可变计划版本共享

在上述内存快照基础上，运行时生成器把已完成的候选移动交给快照；能力回调只复制小型修订信息，AQE、DAG、Coordinator 和输出管理共享同一份不可变执行定义。对外 lvalue 输入仍复制隔离，独立未带证明的入口保留完整验证。输出安装直接比较禁止修改的字段，不再构造临时 Stage 副本。Stage/Task 状态、选中 Attempt、物化失效及安装异常终止的权威不变。

证明拥有当前/基版本及修改域，避免签发者推进或退出后悬空；输出管理核对基版本，保留的旧证明不能回退新定义。版本引用仅保留仍有消费者的图，不建立永久历史缓存。候选生成本身仍复制当前值图，完整图校验继续执行，尚未实现 Stage 粒度的结构共享或局部图校验，不据安装引用共享宣称 AQE 已降到毫秒级。

补充实际读取固定 Spark 4.0.1 `TreeNode.scala` 的 `withNewChildren`/`legacyWithNewChildren` 中复用未变节点与 `QueryStageExec.scala::newReuseInstance` 的共享引用；采用只读计算定义共享的思想，不迁移 Spark 可变物化结果权威或 stageCache。上游测试依据沿用前文已读的 AQE 结果/不可合并断言，未执行上游测试。验证增加候选移动的地址保持、回调/状态/输出的同图地址、证明跨签发者生命周期、旧版本回退拒绝，以及 DAG 成功/失败安装的版本持有与真实派发地址。最终制品报告 `runs/test-runner/20261102T153249Z-d4a392c4/report.json`：原范围加 `master_control_recovery` 共 10 个主工程入口全部通过，CTest 49.83 秒；documentation 6 项通过，0 错误、0 review hints。移动地址、共享地址、旧版本持有/拒绝回退、签发者退出以及失败安装不持有候选的新增断言均实际执行。没有产品或环境失败，未追加无关全仓回归。

同一保存 Q4 计划、macOS ARM64 Debug、单测试槽位：整图复制中位数 **0.578 ms**，移动进入快照并校验/计数 **209.040 ms**，单独完整图校验 **203.924 ms**；对象复制后建快照 **214.061 ms**、编码→解码 **378.344 ms**。均为七次中位数，分组独立测量不能严格相减；不同轮次也不能作稳定提速比例。原始日志摘要 `runs/aqe-memory-snapshots/shared-versions-summary.json`。这说明整图复制本身已是毫秒以下，保留的完整图校验才是当前快照的主要成本；本轮没有把完整 AQE 降到毫秒级，也没有重跑远端 Q4/Q5。
