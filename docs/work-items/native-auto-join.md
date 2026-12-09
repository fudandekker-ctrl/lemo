# 原生 Auto Join 固定统计策略的历史依据

本文保留下述旧制品的源码调查和验收依据，不描述当前策略。生产已采用[物理规划自动广播合同](../reference/optimizer-framework.md#初始自动广播的选择合同)；2026-10-31 删除无生产消费者的 fixed-source selector、NativeJoinSelector 接口和专属测试。旧网络测试中的计算键/NULLsafe/Shuffle/Auto 行袋场景已迁到 `native_physical_pipeline`，其余重复策略场景由该管线及 `native_physical_contract` 覆盖。清理当时的 PP 只按直接列键分布，计算键场景验证完整 Single Join。现行计算键物化及分布资格见[算子设计](../design/planning/operators.md#join-计算等值键)。下列 8MiB、行数/传输预算和 tie 规则仅对应历史版本。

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

实际图正规化、入口注入和真实网络测试已验收：`20261029T232831Z-e101805e`的native_auto_join_network、native_join_cli通过；同报告包含新增计算键真实网络行袋。raw反例修正后的`20261029T232954Z-5aaaeacb`的native_raw_query通过。验证为本地loopback及独立原生图恢复，不代表生产容量或物理多机。

NoChoice/未知统计保原HashJoinAggregate与partial融合；只在实际选定广播时保独立Join边界。
selector为纯函数，同一实际Join决策按节点缓存，不能用调用次数决定另一Join策略。
proxy不支持filter pushdown且无dynamic filter才进入本批资格；翻转时清除优化后可能存在的RHS min/max/perfecthash方向信息，
Worker仍按实际输入局部优化。小左unit关闭DuckDB初始两项换边规则，单独证明本方正规化；两独立Join仅一个被选。
真实网络用固定Parquet footer统计，验证源身份/不对称输出/NULL重复/空build与强制策略隔离。

## 安全计算键的受限物化

实际Join没有可用直接等值键时，bridge可为两侧row-local输入建立隐藏投影，再沿既有直接键Hash/Broadcast合同降低。
只接受DuckDB绑定后同型、当前hash支持域的`=`/`IS NOT DISTINCT FROM`，且两侧表达式分别含本侧depth0列引用、
`CanThrow()==false`、非volatile、consistent。已有直接键优先；不把任意标量提前，不推断函数安全性。
隐式安全widening按实际bound cast判断，文本到整数、BIGINT abs/算术溢出、volatile键仍保原完整域。

实际重读固定DuckDB2 `projection_placement.cpp`的`BindingsBelongToChild`、placement的CanThrow/volatile检查、
新建投影及投影map修复顺序，`column_binding_replacer.cpp`的stop_operator与按位置替换，
`bound_function_expression.cpp`的稳定性/错误传播，以及`lift_through_nested_joins.test`的stale-map回归。
采用新Binder索引、冻结原Join输出选择、原列原位置与隐藏列分离、祖先binding替换且不进入新投影自身的机制。
清除可能指向旧键的Join min/max优化信息；不修改Worker、执行状态、Attempt或wire。
VARCHAR等宽键继续严格Task26，已支持的直接整数图不人为新增能力版本。

新增raw真实Binder/降低/strict restore用例：lower字符串等值与NULLsafe、原alias/不对称输出、隐藏字段宽度，
以及fallible cast/abs完整域反例；random在raw准入层即拒绝，未以该例宣称运行过volatile lowering。现native_auto_join_network增加lower与NULLsafe两语义组、Shuffle/Auto两策略，
跨真实Exchange对照DuckDB重复/NULL行袋；上述选定验收已通过。volatile表达式的lowering仅有安全门禁源码依据，不将raw admission反例解释为该路径的运行证据。
