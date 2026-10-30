# S04：Shuffle 文件实现的控制与数据交接首片

日期：2026-10-23。基线 `d1e5b8a`，分支 `codex/worker-direct-output`，独立 worktree。用户授权继续 S04，并明确要求本次不运行测试。架构沿用[标准 Shuffle 职责](../design/distributed-execution.md#8-shuffle)，不新增并行设计。

> 以下接口行为与验证状态限定于上述历史首片制品。当前功能、架构、摘要核对、输入管线、物化容器及镜像边界以[正式 Shuffle 设计](../design/distributed-execution.md#shuffle-architecture)为准；本文的“先下载全部输入”“无新增网络校验”和镜像描述不能作为现行实现说明。

## 已实现的接口与接入

| 接口 | 归属 | 当前行为 |
|---|---|---|
| ShuffleManager | master/query | 校验固定计划并登记显式 Exchange 的 ID、生产 Stage/端口、Hash/Broadcast/Gather 布局、桶数及生产任务集合；只管理布局和查询级释放状态 |
| ShuffleBlockResolver | master/query | 从 OutputTracker 查询当前选中块的位置、身份、字节、摘要和 epoch；校验布局，并支持按生产任务/桶集合返回完整 Parquet 块 |
| ShuffleReader | worker | 复用通用 RpcClient 读完整文件；主位置失败后回退镜像；网络错误保留输入索引返回 FetchFailure，取消不伪装成丢失数据 |
| ShuffleWriter | worker | 将 LocalPlan 单个输出端口的 Single/Hash 布局转换为候选文件，复用直接 ParquetOutputWriter，完成后返回 OutputFile 和累计统计 |

执行链路为：固定 Exchange 登记 → Resolver 绑定逻辑块到 Tracker 当前选择 → Worker 文件 Reader → 既有 DuckDB 原生计划 → ShuffleWriter → 所有端口完整验收/目录提交 → Worker 对象发布 → 调度选 Attempt → Tracker 登记。

控制与数据角色没有新增进程。Manager 不复制选中输出和统计权威；Resolver 不选择 Attempt、不改变分区映射。Source 下载复用相同文件 Reader，URI/S3/HDFS 与空输入继续绕过文件下载，保留既有绑定；普通窄依赖/结果和旧计划可通过 Resolver 兼容查询，表交付仍不能作为 Exchange 输入。

## 范围与读取粒度

显式 Exchange 在计划验证后一次登记，ID 仍是查询内部身份，生产 Stage、端口与桶分别表达。范围接口按调用方给定的桶顺序、再按生产任务顺序返回块，拒绝重复/越界桶和未知/重复生产者。Hash 空范围返回空集合；Broadcast 范围必须包含完整生产者集合及唯一的 0 号单块布局。Gather 读取调用方明确指定的合法生产者范围；实际任务读取集合继续由计划及全图校验确定。

范围的最小单位是生产任务的一个完整 Parquet 输出块，不支持任意字节切分、桶内段拆分或流式拉取。当前任务主路径沿既有显式 ProducerPartition 逐块绑定；范围 API 首先提供可追溯的组合接口，不引入 AQE 或重新展开任务。Worker 仍先下载任务所需文件，再开始 DuckDB 计算；复用原 3000ms 文件 RPC 和长度检查，没有新增网络校验和/分段协议，也不宣称已实现传输损坏全覆盖。

Writer 只写候选文件，不提前发布；一个物理任务的全部必需端口完成后，原 Task 路径验证布局、写 Manifest 和 rename，WorkerServer 再发布对象。Single 承接广播、汇集及普通局部输出，不把所有输出都强称为 Hash Shuffle。旧 SQL 写出分支暂不迁移；文件名、Parquet 格式、摘要生成和持久线协议不变。

## 生命周期与释放

每个查询独立持有 Manager 和 Tracker。计算期间保持 Active，不做 Stage 提前释放，以保留当前恢复需要的输出。查询进入原终态/取消/失败清理后：

1. retire 禁止创建新的布局查询和输入绑定；原调度/取消围栏阻止新消费和重试。
2. 沿原 close_query 流程关闭 Worker；未知终止依然保留原资源核对义务，不推断节点已停止。
3. 关闭 Master 文件服务并等待其在途读取退出。
4. release 清空布局登记，再释放 Tracker/待收集选择；最后删除原有镜像及临时文件。

release 在未 retire 时拒绝，重复 retire/release 幂等；Manager 自身不执行磁盘删除、表提交或远程资源释放。远端发布恢复文件、最终结果文件和结果消费生命周期继续按原所有权处理。未实现引用计数或逐块提前回收，也没有删除 Master 镜像。清理仍是原先 best-effort 模式，异常不把查询结果改写成成功清理。

## 验证状态

**本次没有运行任何测试、基准或业务查询。** 用户明确认为测试过重，覆盖仓库默认回归流程；旧切片的测试成功不覆盖本次制品。

- 编译：最终 Debug 构建通过，无新增警告；测试可执行程序已编译链接但没有运行。日志位于本 worktree `runs/S04-build-final.log`。
- 静态检查：模块归属/include 检查 177 文件通过，文档链接及差异空白检查通过；日志见 `runs/S04-boundaries.log`。详见[机器可读记录](S04-validation.json)。
- 已补充但未运行：现有 dataset 测试中的 Exchange 登记、Hash 范围/空桶、Broadcast/Gather、多端口、非法范围和释放围栏；现有 worker_local_plan 测试中的主位置缺失后镜像读取、输入索引失败和取消不派发。
- 现有多端口、NULL/精度、部分写出失败、网络故障、输出失效、重试和取消测试仍保留，本次未执行。

本次是接口及调用链实现首片，不能标成 S04 验收完成。运行正确性、故障恢复、数据损坏处理、Linux、物理多机和性能容量均未在本次验证；动态第三方替换/独立 Shuffle 服务、网络流式读取、Master 镜像移除及 AQE 不在范围。本次已本地提交，未合并、未推送。
