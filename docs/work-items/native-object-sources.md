# 原生固定对象来源

本页保留特定 HDFS/S3 场景的调查及固定制品证据。当前来源覆盖、分片和元信息合同见[扫描规划](../reference/scan-planning.md)；真实服务配置按[HDFS](../testing/environments/hdfs.md)或[S3](../testing/environments/s3.md)的验证指南复核。

## SF10 Q22 的原生 HDFS 读取失败

L2 专项分析，已复现。2026-11-18 HDFS nightly 的 Q22 在 R0–R3 均于 Stage 1 的 Worker fetch 返回原生 HDFS 错误，失败 Attempt 约 30.7–30.9 秒，涉及两个 Worker。故障证据见 `runs/nightly/20261118t083747z-7ec1e2b3/`。

新增固定操作名和 SDK 数字状态码诊断后，三次独立 HDFS trace 和一次同制品的本地文件 trace 均返回相同的 100 行，均跳过 oracle。证据见 `runs/nightly/20261118t130437z-6bc98c5f/`、`runs/nightly/20261118t130749z-ba86b957/`、`runs/nightly/20261118t130940z-124ac370/` 和 `runs/nightly/20261118t130629z-47c345b8/`。

保持同一套 lemo 实例按顺序执行 Q1–Q22，两次均复现 Q22 的 `position read` 状态码 104（Linux `ECONNRESET`），约 31 秒返回。首轮 Q22 开始后不到一秒，.194 DataNode 的 `DataXceiverServer` 报 `unable to create new native thread` 并进入固定 30 秒的接收暂停。同期 NameNode 采样的 RPC 队列长度始终为 0。第二轮故障窗口内实测 DataNode 容器的 PID 峰值 510（上限 512），内存记账接近 2 GiB（含页缓存）。证据在 `runs/nightly/20261118t131502z-64332dff/` 的 `datanode-194-q22.log`、`namenode-rpc-samples.json` 和 `runs/nightly/20261118t132039z-60f70c21/` 的 `datanode-capacity-samples.json`。

按用户要求在线将 .194 DataNode 运行中的 cgroup PID 上限调整为 5120，DataNode 进程未重启，Docker 启动配置仍为 512。使用同一诊断制品、原顺序执行一轮 HDFS Q1–Q99，跳过 Spark 和 oracle。lemo 成功 92/99，原正式轮报 HDFS 错误的 12 条全部成功，剩余 7 条在规划阶段拒绝。Q22 返回同本地文件对照逐字节一致的 100 行。DataNode PID 采样峰值 617，RSS 采样峰值约 282 MiB，查询时间窗内未记录线程创建失败，仍有 `Version Mismatch` 日志。证据见 `runs/nightly/20261118t133406z-9f5e8823/`。已验证当前测试站点在线调整后的单轮执行，持久化配置和客户端连接开销仍开放。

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
HDFS经task-local原生读取会话，file URI去scheme，其他明确URI保留；各locations形成LocalInputBinding，
随后`worker/fragment_execution.cpp`原样转NativeFileInput并交restore_native_task。
同一执行上下文继续负责停止、临时输出清理和结果发布，本批不修改这些权威。
`master/query/coordinator.cpp`与`protocol/remote_task.cpp`的object输入已有零来源网络引用规则。

Task17沿既有对象编码，`required_task_protocol`让client同时核验URI与图最低版本，
原生TaskSpec明确拒绝glob、混合path/uri、range与empty；旧协议降级与伪造升级拒绝。
计划解释改为按各Task输入计算最低能力，避免对URI Stage只报告graph Task7。

网络新增8个场景，使用两个真实Worker与共享exact file URI，覆盖重复URI的bag次数、
未列入同目录对象不读取、Hash/Gather/typedempty、missing URI无成功输出、selected输出丢失重算，
并核对传输请求保留URI且无source transfer暂存。未测真实S3/HDFS服务，不能推广为其互操作证明。

准备报告 `runs/test-runner/20261029T160536Z-dee603f4/report.json` 已编译/配置/注册通过。
最终报告 `runs/test-runner/20261029T160630Z-dd7fdeb8/report.json`：7/7通过，77.58秒。
文档链接与diff检查通过。本批随实现本地提交，不推送；整体目标仍未完成，未切默认或合并main。
选择native_fragment、native_fragment_network、typed_execution、task_protocol、cluster_registry、
worker_local_plan、module_boundaries，覆盖对象输入新消费者与协议/图/实际Worker；
PG值描述无变化，不重复PG全链。无依赖升级，无全仓回归结论。
