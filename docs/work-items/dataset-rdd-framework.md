# Dataset/RDD 固定图框架收敛

日期：2026-10-24。基线 main `8d4ab25`，原目录实施；此前已确认的设计与开发文档修改一并保留。本轮不扩展算子/类型、SQL、Catalog 或存储，不扩展 AQE。

## 实现

- `plan/dataset.hpp`：表式数据图、Schema、固定来源与转换要求，无执行分区。
- `plan/rdd.hpp`：执行分区、源 Split、lineage、分区计算端口与 Dataset 身份映射。
- `build_*_dataset → plan_rdds → compile_rdd_graph`：唯一图规划链路。文件分组/行组拆分移到 RDD 规划；删除旧 v1/v2 图分支及 source/dependent_dataset 构造器，迁移调用与测试。历史 ExecutionPlan 和显式 SQL Task 协议保留，不是第二套 Dataset/RDD 编译器。
- StagePlanner 仅按依赖和 Exchange 切 Stage，不按 Join、聚合、验收、多输出额外切分。合并父分区时保留每个父分区的计算域，Task 内再 Union；各 Task 可覆盖默认片段，保持公共输出契约。
- Worker 中间验收在 Task 内完成，私有 Parquet 不登记为 Shuffle 输出；成功清理后才允许后续任务发布。失败、取消由原 Attempt 临时目录回收。
- 保存计划 v9 记录依赖读取组，v10 记录任务专属片段，编码/解码、Task 派发和恢复使用同一片段。普通计划仍使用既有格式；新版本须匹配新 Master 二进制。
- 调度、Attempt、输出选择与恢复权威复用。现有 AQE 规则继续保留；任务专属片段没有相应证明时保持原图，未增加新自适应能力。

## 验证过程

配置/构建使用原目录固定依赖，完整构建通过。模块归属/include 静态检查通过（200 个源文件/头文件），注册预览为主仓库 68 项，包含 Hudi、S3、PG resident、控制台及拆分网络恢复矩阵；另有独立元信息服务检查。

开发聚焦覆盖 dataset、typed_execution、worker_local_plan、task_protocol 和 local_plan。初轮暴露过期 Stage 布局/保存版本断言，以及实现中依赖组标识冲突、v9 范围字段遗漏和不等形状 Task 表示缺失，分别修正；原日志保留在 `runs/framework-focused*.log`、`runs/framework-typed-recheck.log`、`runs/framework-graph*.log`。这些是实际实现/测试失败，不归类为 bootstrap 故障。

最新 dataset 与 typed_execution 2/2（4.68 秒）通过；其他聚焦项已取得通过证据，后续由最终完整集合覆盖，不重复 quick。新增场景包括数据图独立于执行并行度、数据/RDD 非法图拒绝、分区 Join/聚合任务内融合、分区域保持、依赖组编码与破坏拒绝，以及被下游 false 过滤掩盖的 DECIMAL 中间溢出必须失败且无输出/临时目录残留。历史独立物化 AQE 场景改用显式历史拓扑继续验收，不伪装成新固定图的阶段划分规则。

完整回归首轮 63/68（652.89 秒），日志 `runs/framework-full-regression.log`。失败为 pg_resident_catalog、pg_internal、bound_plan、frontend、bound_aggregation_network：Catalog 夹具仍拦截旧 submit_plan；写入取消靠固定延时且未确保已提交；另外三项假定聚合验收必须额外切 Stage。未归类为环境故障。

修正夹具为当前 submit_cursor_plan、非 Pending 批次的丢响应重放、远端接纳事件后的写入取消；三个计算测试改验 Exchange 阶段布局，COUNT 极值和溢出继续在同一 Task 内验证。复核同时恢复 Auto 估算的原行为：通过同一 RDD 来源规划取得 probe 任务数，而非直接采用配置并行度。文件拆分仍只有 rdd.cpp 一处实现，未增加新的广播策略。

最终源码完整构建通过，影响范围 25/25（231.03 秒），日志 `runs/framework-final-build.log`、`runs/framework-final-acceptance.log`。覆盖上述五项、Dataset/RDD、真实类型化执行、typed 恢复、常驻 PG/关系与绑定入口、控制台、文件/S3/Iceberg 扫描、网络集群/DAG 修复和六种网络恢复。最后一轮仅 Auto 来源估算涉及运行代码，公共定义、协议、执行与恢复机制未再改变；其余 43 项复用首轮全仓通过证据，不称为最终制品一次 68/68。独立元信息服务 2/2，通过日志 `runs/framework-metadata-acceptance.log`。

模块边界检查 200 文件、差异空白检查和修改文档本地链接检查通过。机器可读结果为 `runs/framework-validation.json`，注册预览为 `runs/framework-test-registration.json`。所有 runs 日志均为本地忽略制品，未提交。

## 限制

验证环境为 macOS ARM64、本地/回环；未做 Linux、新物理多机、性能容量或生产验收。Task 内检查仍有私有物化成本，未声称吞吐改善。新图的 AQE 适配后置；不等形状片段之外，现有算子/类型范围不变。
