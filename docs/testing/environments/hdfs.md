# 真实 HDFS 验证方法

本文提供私有真实服务的复现方法。固定 Hadoop 3.4.2/Java 11 的历史结果见[证据](../../history/real-hdfs-validation.md)，不代表当前制品重新验证。先准备[Linux 环境](linux.md)。

## 复现

按 [Linux 构建说明](linux.md) 准备待测制品。精确 Parquet 文件的 HDFS 扫描按[读取后端配置](../../guides/storage/hdfs.md#libhdfspp-默认读取后端)准备；默认原生读取需要 libhdfspp，签名 Avro 扩展用于读取 Iceberg 清单。下载 Apache 的 [Hadoop 3.4.2 ARM64 lean 归档](https://downloads.apache.org/hadoop/common/hadoop-3.4.2/hadoop-3.4.2-aarch64-lean.tar.gz)，与同目录 `.sha512` 校验后解压；固定历史归档校验值：

```text
d99a36c499d445152bb097531b3746d2bb4130c801d50fffa93aff63a13b43db135d06d636f9aaf6fcae5ebb882a069bd07ce53ade8edb66cff37b839049a2d9
```

旧独立 Iceberg CLI 验证脚本已随入口退役。精确 Parquet 文件的常驻 PG/master/Worker 链路可通过[选定查询观察](../runner.md#精确远端文件的选定查询观察)的 `object_source` 站点配置验证；操作者须先准备独立 NameNode/DataNode 和固定文件，入口不会格式化或部署 HDFS，不覆盖动态外部 Iceberg 目录。已有 `hdfs_scan` 场景由 runner 选择：执行 `python3 scripts/run_tests.py --tests hdfs_scan`，可按需加 `--list` 预览；它不等于真实 HDFS 端到端验收。

手工真实服务试验应使用尚不存在的私有数据目录、独立端口和持久工作目录。按 [Apache 单机配置](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html) 部署 NameNode/DataNode；只格式化明确归该试验所有的新目录，只清理自有进程。记录服务版本、配置、引擎制品、访问日志和结果，不将旧脚本的退出码或产物格式描述为当前保证。

## 判断结果

核对 `report.json`、实际启用的访问日志、Worker 输入与独立结果比较。若本轮未启用审计日志，只用实际采集的证据判断访问路径。DataNode 停止后失败和重启后新查询成功，不等于同一查询自动恢复。保留首次环境/观测失败和修正后结果；上述单机历史场景不覆盖写入、Kerberos、HA 或物理多机；三节点结果存储的专项边界见[结果存储参考](../../reference/result-storage.md)。

## 外部 Iceberg 表的真实 HDFS 验收

显式选择 `LEMO_HDFS_ICEBERG_REAL_CONFIG=/绝对路径/config.json python3 scripts/run_tests.py --tests pg_external_iceberg_hdfs_real`。配置及私有集群的所有权要求同下文内表专项。夹具以 WebHDFS 发布独立的 Hadoop 目录和固定索引，在 PG、Master 和两个 Worker 上执行 SQL，验证外表转内表、内表互转以及删除目标后的源文件摘要。测试会核对发布后代理只收到 GET。该专项不验证 libhdfspp、生产 HA 集群或完整 SF10。日常的 `pg_external_iceberg_hdfs` 使用协议夹具，另覆盖并发换版、取消和损坏来源。

## 标准 Iceberg 内表的真实 HDFS 验收

真实 HDFS 的 Master Scan、分区覆盖和文件重写等专项默认用 `libhdfspp` 读数据。Runner 为所选入口准备固定 SDK 和原生写入 bridge，夹具把本轮私有 NameNode 的 RPC 端点传给 Master、Worker 和 TM。TM 的 warehouse 读取、发布和回收均走原生路径。Master Scan 同时检查 TM 没有发出 WebHDFS 请求。

显式入口 `pg_hdfs_iceberg_real` 不加入默认回归。执行 `LEMO_HDFS_ICEBERG_REAL_CONFIG=/绝对路径/config.json python3 scripts/run_tests.py --tests pg_hdfs_iceberg_real`，其中配置位于本次 `runs/` 下。可按需加 `--list` 预览选择。配置须声明 `private_instance=true`、已登记站点配置 `site`、固定 runtime image digest、只读 Hadoop 3.4.2 安装 `hadoop`、实际 `hadoop_common_sha256` 和需要保持不变的 `guard_containers`；认证由既有 Remote 处理，不把凭据写入配置或日志。

`pg_hdfs_iceberg_real` 和 `pg_hdfs_iceberg_sql_ddl_real` 显式使用 WebHDFS 扫描。前者按 HTTP 请求核对 Worker 直读、写入身份和故障边界，后者用 HTTP OPEN 请求核对分区裁剪前后实际访问的 manifest 和 Parquet 文件。模拟 HDFS 的协议测试同样由夹具显式选择 WebHDFS。

夹具仅在站点非根数据分区的新随机目录中格式化本轮 NameNode，创建带唯一所有者标签的私有 NameNode/DataNode 容器，使用独立端口和各 1 CPU/1 GiB 限额。Hadoop/Java 安装只读复用；不停止或修改已有 Hadoop 服务。退出时核对名称与所有者标签，删除自有容器，保留状态/日志目录及本地报告，并核对指定既有服务的身份、启动时间和运行状态。环境准备失败和产品断言失败分别说明。

测试使用当前本机 PG/master/两个 Worker/元信息服务访问远端真实 HDFS，验证 Worker 直接写入数据、Master 只交接描述、TM 只读取 footer 并更新格式元信息。HTTP 代理只转发真实 NameNode/DataNode 请求及重定向，可在实际 CREATE 完成后丢弃成功回复，不实现 HDFS 存储语义。代理按下游会话、上游地址复用 HTTP/1.1 连接，完整读完响应后才复用，断连或协议错误关闭连接且不自动重放请求；会话退出释放连接。访问记录分别保留连接复用、建连耗时和请求总耗时，用于区分代理连接开销与实际存储读取。独立 PyIceberg 从实际 HDFS 下载的原样字节解析标准 metadata、Avro manifest/list 和 Parquet；URI 映射只用于 oracle 本地读取，不改写文件。覆盖 append、零行、NULL、DECIMAL(38,6)、历史版本、原 operation 恢复、提交回复丢失、未知上传保留、服务配置/重启，以及 DataNode 停止后读取失败和恢复后新查询成功。后者是调用方新发起的读取，不宣称在途查询自动恢复、HA 或多副本故障恢复。

显式入口 `iceberg_partition_overwrite_hdfs_real` 复用同一配置和夹具。该场景只启动元信息服务，通过类型化 Metadata RPC 与少量 Parquet 候选验证单分区和显式集合覆盖，使用 PyIceberg 核对实际 HDFS 中的当前及固定旧快照。场景包含重叠冲突、无交集追加、零行清空、候选物理回收、丢失提交回复后的进程重启与回执重放。复用上述配置环境变量，用 runner 的 `--tests iceberg_partition_overwrite_hdfs_real` 执行，测试报告可定位到专项的 `result.json` 和 WebHDFS 请求记录。

显式入口 `iceberg_upload_inode_hdfs_real` 复用同一私有 HDFS 配置。它启动 TM 和链接固定原生 writer 的测试进程，通过 Metadata API 在发送数据前登记 CREATE inode，再用 SIGKILL 中断写入。断言覆盖未关闭 inode 跨 TM 重启保留、Hadoop 恢复租约后按 inode 删除、DELETE 成功回复丢失后的重启确认，以及原路径更换 inode 后保留替换文件。复用上述配置环境变量，用 runner 的 `--tests iceberg_upload_inode_hdfs_real` 执行。夹具显式调用 Hadoop 租约恢复，验证范围是原生 writer、HDFS 与 TM 的回收交接。

同一入口可通过 `LEMO_HDFS_LEASE_EXPERIMENT=1` 比较自然恢复和主动恢复。单独设置 `LEMO_TEST_TM_ACTIVE_LEASE=1` 使用默认 HDFS 租约期限，由 TM 后台调用 Hadoop 客户端，夹具只负责把调用转发给私有容器。该模式验证自动回收和旧 inode 恢复期间同路径的新文件仍可写入、关闭和读取。

显式入口 `pg_hdfs_iceberg_partition_overwrite_real` 使用一个 Master 和一个 Worker 验证 PG 显式分区覆盖。它在 TM 提交前暂停覆盖以交错追加，验证同分区冲突、异分区保留、提交回复丢失后的原 operation 重放，以及零行清空和空操作回执。

本地入口 `pg_iceberg_rewrite_partition_types` 验证各受管 identity 类型的固定同分区文件合并、范围外文件保留、跨分区拒绝、旧快照可读和通用自动预览，使用同一 Worker 写出与 TM 提交链路。

本地入口 `pg_iceberg_partition_overwrite_types` 复用同一组类型化覆盖断言，使用本地 warehouse 验证 PG、Worker Parquet 和 TM 的语义交接，适用于已有普通依赖的开发迭代。真实 HDFS 专项另外验证原生读写 SDK 和远端存储交接。

显式入口 `pg_hdfs_iceberg_partition_overwrite_types_real` 使用相同夹具，覆盖各受管 identity 类型的单值/集合覆盖、NULL、空字符串、空 BLOB、范围外输出拒绝、零行清空和无变化回执，以及类型化回执跨 TM 重启。TEXT、UUID、浮点边界交错追加验证同分区冲突与异分区保留；浮点还覆盖正负零、NaN 与无穷。

显式用例 `pg_hdfs_iceberg_native_unpartitioned_crash_real` 由 Master 启用 Task 81。在绑定单文件 inode 后终止生产 Worker，核对败选 inode 回收、胜出文件读回，以及 COW UPDATE 的匹配行数。该用例还检查 Worker 未向 HTTP 代理发送 PUT。

## 独立双 NameNode 与三节点验证

小规模主备环境可按 [Hadoop 3.4.2 QJM HA 指南](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html) 配置两个 NameNode、三个 JournalNode 和三个 DataNode。名称目录、Journal、DataNode、日志和客户端临时目录均使用独立的非根分区；启动前核对目录所有者、端口与资源限额。格式化仅限全新独占目录，按官方流程初始化 shared edits、启动首个 Active 后 bootstrapStandby；不得把初始化所需的强制激活用于运行中的故障切换。正常切换使用 `haadmin -failover` 并验证仅一个 Active。

未部署 ZooKeeper/ZKFC 时只测试手动健康主备切换，不声明自动故障转移或 fencing 验证。Hadoop Java 客户端的 logical nameservice 不等于 lemo 已实现连接器 HA；当前 WebHDFS 配置固定 HTTP 端点，切换 Active 后须显式重配并重新启动独立计算实例。断节点只停止自有 DataNode，核对 NameNode 已观测到存活数下降，再运行查询，最后恢复并确认全部节点回归。

故障代理的 arm/entered/release 标记必须每轮隔离；清理时放行的旧标记不可让下一轮 CREATE 停顿悄然失效。验证取消时同时观察代理仍未放行、PG 取消错误、Worker 槽位、其他查询和晚到创建的回收，不能仅凭客户端错误判断通过。已有同制品、同文件校验的准备及正常查询证据可明确复用，不重复上传或把局部补测描述成全量重跑。

## 原生 SELECT 临时结果写出

该路径的写入依赖、最终结果端口和兼容回退由 [HDFS 指南](../../guides/storage/hdfs.md#select-临时结果直接写出)维护。`hdfs_result_contract` 使用真实 DuckDB Writer/Worker 与模拟字节客户端，验证无本地 Parquet 副本、候选持有、取消隔离、删除失败额度及 Master 结果租约交接。`hdfs_writer_contract` 使用实际补丁中的 Pipeline 方法与 Tokio 子任务 guard 验证排空，两者均可按名称显式选择，覆盖受控环境中的合同。

真实验收执行 `LEMO_HDFS_RESULTS_REMOTE_CONFIG=/绝对路径/config.json python3 scripts/run_tests.py --tests hdfs_results_remote`。配置指定本轮 `runs/` 下的私有驱动及输出。独立 HDFS、计算及故障代理使用非根分区、全新独占目录/端口和容器身份；准备制品仍走统一 runner，驱动只操作登记为本轮所有者的实例。至少记录 SELECT/空/NULL/中文结果、无本地结果副本、本地 Shuffle、不覆盖、持续停顿期间取消归还槽位且同 Worker 的其他 Task 成功、读者持有、删除失败候选责任、晚到清理与具名原有服务身份。额度值须由合同测试或直接计数器证明。区分 Worker 运行槽位与 Master 保留到 Query 排空的预约；双槽并发隔离用例保留一个可调度槽位，不为测试改变闭合协议。真实制品指纹、配置及实际报告必须一致，未完成时不能复用旧 WebHDFS 上传结果替代。
