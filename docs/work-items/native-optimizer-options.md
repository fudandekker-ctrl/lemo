# 原生优化器配置的真实贯通

现行规范参数为 `--query-optimizer-rule NAME=on|off`，兼容别名、规则清单和默认值见[配置参考](../reference/configuration.md)。

旧CLI把用户显式optimizer参数传入legacy编译器，在native分支却不消费。该历史切片开始单独记录显式设置，避免把旧默认值误当用户请求。
当时的入口为 `--native-optimizer-rule NAME=on|off`，该切片核对的规则为filter-pushdown、unused-columns、join-order、build-side-probe-side、top-n。
配置只控制master编译阶段，Worker仍按原合同做Task内局部优化；不新增wire设置。
纯值NativeOptimizerOptions只保存显式项，空表保留固定DuckDB默认；owned/raw共同应用同一个helper，并输出实际生效及强制关闭项。

固定DuckDB2.0.0 `modules/query/optimizer/src/optimizer.cpp::RunOptimizer`及对应FILTER_PUSHDOWN、JOIN_ORDER、UNUSED_COLUMNS、BUILD_SIDE_PROBE_SIDE、TOP_N阶段/枚举已实际审阅。
五项准确对应固定内核阶段，不把旧projection collapse、单独谓词重排等名字假映为同一DuckDB开关。
为保既有实际图证明，窗口相关两项仍强制关闭；显式BroadcastRight最后强制关闭JoinOrder/BuildSideProbeSide，用户on不能覆盖right身份保护。
开启一个阶段只保证未禁用，不保证每条查询必然发生改写。

native分支对无对应语义的显式旧optimizer参数明确拒绝；legacy分支对新native参数同样拒绝，旧legacy参数行为不变。
这是消除静默忽略，不表示旧RangeSort/Auto阈值/通用分布复用等物理策略已经迁移；它们仍在整体清单中推进。

新增CLI映射/显式默认值/强制保护用例，并以raw编译TopN实际节点与相同行袋验证配置穿透。`20261029T222002Z-97027d44`中native_raw_query实际TopN节点/结果、模块检查均通过；修正CLI legacy fixture为显式非native BoundPlan后，`20261029T222328Z-c3ef563f`的native_join_cli通过（8.41秒）。两个联合run其它PG场景失败不记整批通过；本项未涉及那些PG失败。
