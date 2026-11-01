# 原生固定对象来源

基线27979b4。NativeSourceFiles尾追加object_uris，保持已有files初始化和原生图载荷不变。
query.cpp沿已有固定snapshot/schema比较接收互斥files或object_uris；split.cpp两处实际来源leaf
保留object_uri为PlanInput，其他Join/聚合/窗口/CTE生产者递归复用同一leaf，不重新列目录或解析latest。
空来源仍typedempty；同一source混合file/object拒绝。固定来源位置不进入DuckDB source代理payload。

实际读取现有master/planning/rdd.cpp::split_source的PlanInput.uri与互斥规则，
native_planning/query.cpp固定schema/snapshot检查，split.cpp来源producer/Gather调用链；
DuckDB来源绑定仍复用fragment.cpp::bind_source/serialize_source/deserialize_source，
其固定输入类型/identity重验及原归档DuckDB2 LogicalGet codec机制不变，不新增远程scan函数。
后续对象获取继续由现有执行输入准备负责，不能让DuckDB直接发现新对象。
核心规划未新增storage依赖或状态权威；集成增加Task17对象输入能力门禁，fragment格式保持。
URI在现有protocol/storage校验层验证，native_planning不反向依赖storage。

规划合同新增四个固定object URI跨Hash/fullGather保留与混合来源拒绝；源码新增规划测试，最终runner结果见下文。


## 现有执行路径核对

实际读取`worker/task_execution.cpp` 32–99：验证共享file存在，按S3/HDFS scheme配置现有后端，
HDFS经task-local range bridge，file URI去scheme，其他明确URI保留；各locations形成LocalInputBinding，
随后`worker/fragment_execution.cpp`原样转NativeFileInput并交restore_native_task。
同一执行上下文继续负责停止、临时输出清理和结果发布，本批不修改这些权威。
`master/query/coordinator.cpp`与`protocol/remote_task.cpp`的object输入已有零来源网络引用规则。

Task17沿既有对象编码，`required_task_protocol`让client同时核验URI与图最低版本，
原生TaskSpec明确拒绝glob、混合path/uri、range与empty；旧协议降级与伪造升级拒绝。
计划解释改为按各Task输入计算最低能力，避免对URI Stage只报告graph Task7。

网络新增8个场景，使用两个真实Worker与共享exact file URI，覆盖重复URI的bag次数、
未列入同目录对象不读取、Hash/Gather/typedempty、missing URI无成功输出、selected输出丢失重算，
并核对Worker execution.task保留URI且无source transfer暂存。未测真实S3/HDFS服务，不能推广为其互操作证明。

准备报告 `runs/test-runner/20261029T160536Z-dee603f4/report.json` 已编译/配置/注册通过。
最终报告 `runs/test-runner/20261029T160630Z-dd7fdeb8/report.json`：7/7通过，77.58秒。
文档链接与diff检查通过。本批随实现本地提交，不推送；整体目标仍未完成，未切默认或合并main。
选择native_fragment、native_fragment_network、typed_execution、task_protocol、cluster_registry、
worker_local_plan、module_boundaries，覆盖对象输入新消费者与协议/图/实际Worker；
PG值描述无变化，不重复PG全链。无依赖升级，无全仓回归结论。
