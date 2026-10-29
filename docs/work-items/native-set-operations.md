# 原生 INTERSECT / EXCEPT 与完整集合域

基线 `4aa37ff`。本批补齐 INTERSECT/EXCEPT 的 DISTINCT 与 ALL，沿 PG owned 查询块、
DuckDB 原生 SetOperationNode、既有来源生产者和完整 Gather 执行；不在 adapter 重写去重、
计数或复制行，不新建集合执行内核，也不改变 Attempt/输出/恢复权威。

## 接入与完整域

Native Query v12 / composition4 使用新 kind3..6，先保留左右分支位置及已采用的共同公开类型；
master 延用每个分支按公共 Schema 显式 CAST 的已有结构，分别选择
SetOperationType::INTERSECT / EXCEPT 与 setop_all。保留嵌套集合、CTE、Join、窗口及修饰符。
旧 v9..v11 值载体继续按原版本准入。

原生 graph whitelist 只增加 Logical INTERSECT/EXCEPT，核验恰好两个同类型分支及输出宽度。
实际图推导 set_operations，Worker恢复时重验；新能力必须具备完整 Single 无键域，不带局部Top-N候选。
格式11/Task18在协议层与旧Worker隔离，可保存实际ANY/window/frame/composition/statecodec标志，
不是根据前端版本盲目选择新能力。

split 检测包含新集合算子的实际图，先保留整个依赖闭合区域为一个原生片段：
每个已固定实际来源独立生产，再完整Gather到一个Task。嵌套CTE/Join/Window不在本批强拆，
不把UNION ALL的Narrow拼接或单输入HashDistinct直接套到双侧集合。
全部原生内部RowNumber、NULL-safe comparison及bag次数计算仍由DuckDB负责；
物理生成时新增的内部窗口不是前端Window图，不能据此谎报窗口Task能力。

## 实际读取的固定上游

DuckDB **2.0.0** 归档 `/Users/dekker/code/ai/cspark/.deps/duckdb/v2.0.0-source.tar.gz`，
沿已固定SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/execution/physical_plan/plan_set_operation.cpp` 77–149：所有列使用
  IS NOT DISTINCT FROM，INTERSECT为SEMI、EXCEPT为ANTI。ALL在两侧按完整行加入ROW_NUMBER，
  再按序号匹配并去掉内部列，保留min(left_count,right_count)或max(left_count-right_count,0)。
  DISTINCT再按全列聚合，不能把ALL当集合去重。
- `src/planner/operator/logical_set_operation.cpp` 7–29：UNION/INTERSECT/EXCEPT共用
  LogicalSetOperation，op type和setop_all分别保留。
- `src/storage/serialization/serialize_logical_operator.cpp` 885–902：继承原逻辑op type，
  table_index/column_count/setop_all/allow_out_of_order的原生codec保持；不自造序列化谓词。
- `src/planner/binder/query_node/bind_setop_node.cpp` 373–394：DISTINCT与排序修饰绑定、
  UNION特有setop_all转换；本批交Binder保持，而不是在adapter手动模拟。
- `test/sql/setops/test_setops.test` 116–124：嵌套EXCEPT ALL / INTERSECT ALL的bag次数；
  作为本批重复/NULL/嵌套测试依据，未运行上游回归。

额外只读官方 Spark **v4.0.1** 标签的
[Optimizer.scala](https://raw.githubusercontent.com/apache/spark/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：
`ReplaceIntersectWithSemiJoin` 2338、`ReplaceExceptWithAntiJoin` 2360对DISTINCT使用EqualNullSafe及最终Distinct；
`RewriteExceptAll` 2401、`RewriteIntersectAll` 2459使用Union/Aggregate/ReplicateRows保留次数。
这验证完整等价类与bag约束；本批复用DuckDB本地实现，未迁入Spark的行复制关系改写或JVM。
仓库登记Spark commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，本次访问官方标签源码，
未另验整个tag树与commit一致性，未运行Spark测试。

## 验证

规划合同覆盖四种模式实际结果/NULL/bag、每个来源文件恰好一次、完整Gather覆盖、
caller原图不变、实际图能力伪造/降级/Hash域拒绝，以及v12 owned codec→master编译→
原规划实例销毁后恢复执行。真实网络/PG与最终runner结果由集成收尾。
未做生产多机、容量或spill验收，默认入口仍关闭，整体迁移目标未完成。

## 集成制品与验证选择

基线 `4aa37ff`。前端kind3..6使用Native Query v12/composition4，旧信封布局不改；
v12可含零窗口或组合既有窗口。root新增format11/Task18、真实能力位传递、Single约束、
旧版本降级/伪造及对象URI不降低图最低版本的协议测试。Worker默认18/Remote7，未更换依赖。

选择native_fragment、native_fragment_network、pg_adapter、bound_plan、pg_native_query、typed_execution、
task_protocol、cluster_registry、worker_local_plan、module_boundaries。覆盖值/缓存信封、原生闭合图、
Stage消费者、旧Worker拒绝及真实两Worker/PG交接；无全仓回归或生产容量结论。
网络新增23场景含NULL/重复/空侧/嵌套/URI/重算；PG新增21bag、1ordered、10绑定及generic缓存开关。

准备报告 `runs/test-runner/20261029T161353Z-ea20658b/report.json` 编译/配置/注册通过。
十项首轮报告 `runs/test-runner/20261029T161533Z-d517508e/report.json`：9/10通过，
包括PG与真实网络。native_fragment新测试把catalog身份a/b的owned计划恢复到已注册其他snapshot身份
的raw测试连接，被正确的source identity校验拒绝。将owned恢复改到真正独立接收实例，
按compiled.sources构造输入，未改引擎或身份校验；仅补验native_fragment：
`runs/test-runner/20261029T161914Z-efdfc286/report.json`：通过。
十项选择均有有效通过证据；后续仅修测试连接身份，运行实现未变，不重复已通过九项。
本批随实现本地提交、不推送，默认入口与main合并仍等待整体门槛。
