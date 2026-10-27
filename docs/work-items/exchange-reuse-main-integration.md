# 已有Exchange语义复用与Hash沿用 main集成

日期：2026-10-27。main基线`55517b0`，来源`codex/exchange-semantic-reuse`截至`b3b2241`。四个提交为`8629f10`、`79a8c43`、`9f56c57`、`b3b2241`，本次无冲突快进。运行源码、构建定义及测试与来源最终提交完全一致；合入后仅补集成记录，不继续分层迁移、广播策略或SQL优化。

## 已合入范围

在已有Hash/Broadcast Exchange边界保守复用语义等价的生产者，保留消费字段映射和编译期来源证明；RDD降低沿用已有精确单键Hash，限已证明的InnerJoin、Filter及直接投影形状。分层设计明确逻辑/adapter、Dataset物理属性与满足、RDD具体分区校验的职责；设计中的迁移和后续机会不作为已经实现或新实施授权。

不增加任意子图物化，不改变原SQL/来源类型、协议/恢复格式、分区键匹配和输出权威。来源当前不开放Gather复用、复杂聚合/外连接/Union/复合计算键属性传播、自动广播或一般排序消除。详细准入与剩余Exchange见[来源收尾](q14-q64-exchange-closeout.md)、[语义复用](exchange-semantic-reuse.md)、[单键Hash](hash-distribution-satisfaction.md)。

## 来源证据核对与复用

已读取最终两份report、hash-satisfaction-summary及保存的execution.plan：

| 查询 | 当前Stage/Task | 结果 | 单键沿用额外结构收益 |
|---|---|---|---|
| Q14 | 65/101 | ordered_equal，100行 | 无，未命中规则 |
| Q64 | 56/92 | ordered_equal，0行 | 无，未命中规则 |

最终冻结binary/module SHA-256与报告及summary一致，直接计数保存计划中的Stage/Task与摘要一致。来源dataset/bound_plan两个core及9个既有+5个新增Worker场景已有通过记录。本次按源码完全一致复用这些验收，不将分支报告称为main全仓重验。源记录的失败/反例、原始计划与Spark 3.5.2对照均保留；设计参考Spark4.0.1不混作实际对照版本。单次时长与Stage下降不构成稳定性能收益，Q64空结果也不是大规模效果证明。

## 本次实际检查

用户要求避免大量长时间测试。本次没有运行长回归、原始99、复杂恢复或性能测试，也未重复相同源码已覆盖的core/Worker场景。构建通过；模块边界220文件、74项CTest注册预览、文档链接/锚点及差异静态检查通过。CTest只预览，不是测试通过。Linux、物理多机、容量和未覆盖恢复组合仍未验证，不消除main历史未复验风险。

## 证据保留与清理

被Git忽略的完整runs/q14-q64-stage-comparison已复制到main同名目录，包括remaining-exchange-analysis.html/json、117项Exchange分析、原始report/trace/execution.plan、Spark原事件/物理计划、失败样本及冻结可执行程序/module和复现脚本。复制前后核对9个关键文件与制品摘要一致；没有删除或改写来源证据。

[复制映射与摘要](../../runs/exchange-reuse-main-integration/preserved-artifacts.json)、[来源核对](../../runs/exchange-reuse-main-integration/source-evidence-check.json)、本次build.log和注册快照位于同目录。

来源worktree仍有两个桌面分析会话持有路径，因此本次保留来源分支/worktree，不强制中断会话或删除正在使用的checkout。main确认完整包含四个提交，集成记录提交后保持干净。其他分支/worktree和stash均保留，不推送。
