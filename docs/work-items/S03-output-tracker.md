# S03：统一有效输出跟踪

日期：2026-10-23。基线 `1485c8a`，独立 worktree `distributed-engine-discussion/cspark`，沿用 `codex/worker-direct-output`。用户授权继续完善 Master 的输出跟踪；标准职责见[总体架构](../design/distributed-execution.md#8-shuffle)。

## 范围与职责

以前 Coordinator 分别持有 stage_outputs（部分有效分区）、completed（完整 Stage 拷贝）、MaterializationState（物化和统计），输入绑定另行搜索位置。本次以查询级 OutputTracker 持有唯一有效任务输出；完整 Stage 的 Materialization/统计只是从该集合派生的内部缓存。

- 调度器仍负责选 Attempt、注册围栏及持久选择发布；Tracker 只接收已选且已验收的完整任务结果。
- Tracker 登记任务身份、Worker endpoint/incarnation/registration、端口/分区、主/镜像位置、字节、行数、内容摘要，以及查询局部变更 epoch。登记相同记录幂等；同一有效选择不得改写或换 Attempt。
- Coordinator 的 pending_selections 只承接调度选中回调与 DAG 完成/失败事件之间的临时交接，不用于下游绑定。事件经既有 TaskSet/Stage round 围栏后进入 Tracker。
- 输入按 ProducerPartition 查询块，不提前改写 Dataset/Operator/Stage；输出没有完整阶段视图时不允许下游绑定。
- 精确失效一次生产 Attempt 的全部端口/块，保留兄弟任务；重复失效、旧 Attempt 的迟到失败不撤销新输出。epoch 在成功登记或真正失效时递增，无效/重复操作不改变它。
- 按 Worker 启动身份查询其生产输出；不会因 primary Worker 失联就自动失效仍有镜像的输出。只有原数据读取/验收路径确认不可用，才沿原 DAG 修复。
- 表发布沿用原确认回执和最终交付，排除在 Shuffle 块查询及物化统计之外；Hash/Broadcast/Gather 按端口及既定布局查找，不把所有 Stage 都称为 ShuffleMapStage。
- 最终输出及统计同样从 Tracker 取回。计算完成后 Tracker 随查询执行对象生命周期退出；文件、结果消费及发布清理仍由原模块负责。

## 固定 Spark 参考与适配

固定参考 Spark v4.0.1 的 [MapOutputTracker.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/MapOutputTracker.scala)。源码副本保存在本 worktree `runs/S03-MapOutputTracker.scala`。

| Spark 对应机制 | cspark 本次适配 |
|---|---|
| registerMapOutput / ShuffleStatus.addMapOutput | register_selected：按 stage/task 持有完整有效输出；调度仍选 Attempt |
| getMapSizesByExecutorId | block：按计划的生产者/端口/分区返回身份、位置、字节及摘要 |
| ShuffleStatus.removeMapOutput 的位置核对 | Coordinator 先核对失败请求的对象 key 与 owner，再按精确 TaskIdentity 失效；旧失败不伤新选择 |
| unregisterMapOutput / incrementEpoch | invalidate 只移除当前选中的任务；epoch 在所有有效输出变化时递增，作为本查询本次运行的版本 |
| 已有完整状态缓存失效 | 失效完整 Stage 的派生物化视图，保留其他有效任务；DAG 仍负责重提缺失任务 |

适配差异：这是常驻 Master 内的查询级 C++ 跟踪接口，不是 Spark JVM/RPC、MapStatus 压缩、Worker 端缓存或独立服务的完整移植。Task 可能有多个端口，因此失效单位是完整生产任务。epoch 不跨进程持久化，也不是 AQE 计划版本；Worker 线协议不变。primary/mirror 与本地最终结果是既有文件实现，不在本次替换。

## 恢复与权威

Tracker 不读诊断日志来授权复用。恢复时先沿既有检查点路径验证身份、原请求、内容摘要/完整文件或表发布回执，成功后重新登记；失效或缺失输出继续由原 DAG/Attempt 预算重算。materializations.log 保留原格式与 generation 事件，并附加 tracker_epoch 诊断；它们不是恢复证据。恢复后的 epoch/generation 从本次运行重建，不假装跨启动连续。

## 验证

扩展现有 dataset 测试，覆盖部分阶段禁止读取、完整登记、重复与非法登记、摘要/位置一致性、多个消费者共享查询、旧失效不影响替换、仅补缺失任务、Worker 同地址新启动身份、多端口 Hash/Broadcast/Gather、空桶与已知零行、完整任务原子失效，以及表交付不能作为 Shuffle 输入。恢复重建的纯状态检查不替代真实检查点/网络验收。

开发期已有六项聚焦 6/6 通过。扩展七项聚焦时，新增多端口 fixture 漏填 Hash Exchange 身份导致 dataset 失败；补齐合法 fixture 后 dataset 通过，未放宽产品校验。真实 `network_test --dag-recovery` 通过，确认生产者修复时独立兄弟仍运行。

最终 Debug 构建、模块边界（173 文件）、差异空白和文档链接检查通过。一次主仓库完整回归使用 `ctest -j 2`，**54/55 通过，876.99 秒**；network_cluster **336.93 秒通过**，Hudi 双向互读、分布式写入及元信息链路通过。没有将回归耗时作为性能比较。

唯一失败为 hdfs_bridge 的 30 秒超时（30.21 秒）；随后原设置串行复验也超时（30.08 秒），不能归因于并行。按相同解释器、ENVIRONMENT 和工作目录诊断各子进程，保留所有断言及子步骤时限，整套脚本 **24.15 秒通过**；再次用原 CTest 30 秒限制复验 **25.99 秒通过**。未修改源码、断言或超时。两次超时的具体原因未定位，保留耗时波动风险，不改写为一次 55/55 全绿回归。首次额外诊断误用默认解释器且未设置私有 PG 开关，入口拒绝，属于诊断环境错误，未计作功能验收；之后使用原 CTest 配置完成诊断。

全量回归前后及最终复验后核对源码、CMake 与 cspark 可执行文件 SHA256，均未改变。原始记录位于本 worktree `runs/S03-final-ctest.log` / `.xml`、`S03-hdfs-recheck.log`、`S03-hdfs-diagnostic-exact.log`、`S03-hdfs-final-recheck.log`、`S03-final-sha256.json`。见[机器可读验证](S03-output-tracker-validation.json)。独立元信息服务制品未变，不重复其独立回归。

Linux、物理多主机与规模性能未验证。S03 已完成当前接口切片，不自动启动 S04；不改变 Master 镜像、Parquet 文件传输、重试预算、取消语义或持久线协议。本次改动已本地提交，未合并、未推送；前一切片的两个本地提交保留。
