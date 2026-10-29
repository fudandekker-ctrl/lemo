# 原生 Auto Join 的固定统计策略

## 策略与职责

master复用原choose_map_join策略，通过纯值facts/callback交给原生图规划；bridge不复制阈值或猜过滤选择率。
固定来源完整bag的rows/data_bytes都已知、合法build侧，且满足8MiB stored bytes、100000 rows及64MiB/请求分区数的传输预算才参与选择。
两侧合法则先比bytes、再比rows，相同选actual左侧；未知统计保守。stored bytes不等于解码/Hash表内存。

原旧planner也改为调用同一selector，保其分布传播与reason合同，避免长期两套策略。
`NativeJoinSelector`仅编译期：不选择Worker、Attempt、manifest或恢复代际。

## 固定源码与适配

实际审阅Spark4.0.1 SparkStrategies.scala JoinSelection的合法build/统计选边与JoinSuite；
DuckDB2.0.0 build_probe_side_optimizer.cpp的FlipChildren及官方输出binding投影测试。
若实际左侧被选，受限Inner/RIGHT_SEMI正规化至合法right build，恢复原输出bindings/types/names并清除方向相关runtimefilter优化。
最终仍是现scope8/图17/Task26；不放宽旧Worker对物理left-build的校验。
所有Join各自决定，不能把全局Auto换成强制BroadcastRight。

## 当前证据

纯策略提取已完成：`20261029T224454Z-8dbe7ba6`准备通过；
`20261029T224624Z-43a7e407`的native_join_policy、原bound_plan及module_boundaries全部通过。
含左右合法侧、未知统计、精确阈值、tie、空源、传输预算及溢出检查。

实际图正规化、入口注入和真实网络测试尚在实现/验证；以上纯策略证据不表示原生Auto整体已完成。
