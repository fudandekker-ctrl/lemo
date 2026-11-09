# 真实 HDFS 验证方法

本文提供私有真实服务的复现方法。固定 Hadoop 3.4.2/Java 11 的历史结果见[证据](../../history/real-hdfs-validation.md)，不代表当前制品重新验证。先准备[Linux 环境](linux.md)。

## 复现

按 [Linux 构建说明](linux.md) 准备含静态 httpfs 的固定引擎及签名 Avro 扩展。下载 Apache 的 [Hadoop 3.4.2 ARM64 lean 归档](https://downloads.apache.org/hadoop/common/hadoop-3.4.2/hadoop-3.4.2-aarch64-lean.tar.gz)，与同目录 `.sha512` 校验后解压；固定历史归档校验值：

```text
d99a36c499d445152bb097531b3746d2bb4130c801d50fffa93aff63a13b43db135d06d636f9aaf6fcae5ebb882a069bd07ce53ade8edb66cff37b839049a2d9
```

旧独立 Iceberg CLI 验证脚本已随入口退役。精确 Parquet 文件的常驻 PG/master/Worker 链路可通过[选定查询观察](../runner.md#精确远端文件的选定查询观察)的 `object_source` 站点配置验证；操作者须先准备独立 NameNode/DataNode 和固定文件，入口不会格式化或部署 HDFS，也不代表外部 Iceberg Catalog 已接通。已有 `hdfs_bridge` 场景由 runner 选择：先 `python3 scripts/run_tests.py --tests hdfs_bridge --list`，再按[统一阶段](../runner.md)准备与执行；它不等于真实 HDFS 端到端验收。

手工真实服务试验应使用尚不存在的私有数据目录、独立端口和持久工作目录。按 [Apache 单机配置](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html) 部署 NameNode/DataNode；只格式化明确归该试验所有的新目录，只清理自有进程。记录服务版本、配置、引擎制品、访问日志和结果，不将旧脚本的退出码或产物格式描述为当前保证。

## 判断结果

核对 report.json、实际访问日志、Worker 输入与独立结果比较；默认关闭的审计日志不能作为必然存在的断言。DataNode 停止后失败和重启后新查询成功，不等于同一查询自动恢复。保留首次环境/观测失败和修正后结果；上述单机历史场景不覆盖写入、Kerberos、HA 或物理多机；三节点结果存储的专项边界见[结果存储工作项](../../work-items/remote-query-results.md#真实三节点-hdfs-专项边界)。

## 独立双 NameNode 与三节点验证

小规模主备环境可按 [Hadoop 3.4.2 QJM HA 指南](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html) 配置两个 NameNode、三个 JournalNode 和三个 DataNode。名称目录、Journal、DataNode、日志和客户端临时目录均使用独立的非根分区；启动前核对目录所有者、端口与资源限额。格式化仅限全新独占目录，按官方流程初始化 shared edits、启动首个 Active 后 bootstrapStandby；不得把初始化所需的强制激活用于运行中的故障切换。正常切换使用 `haadmin -failover` 并验证仅一个 Active。

未部署 ZooKeeper/ZKFC 时只测试手动健康主备切换，不声明自动故障转移或 fencing 验证。Hadoop Java 客户端的 logical nameservice 不等于 cspark 已实现连接器 HA；当前 WebHDFS 配置固定 HTTP 端点，切换 Active 后须显式重配并重新启动独立计算实例。断节点只停止自有 DataNode，核对 NameNode 已观测到存活数下降，再运行查询，最后恢复并确认全部节点回归。

故障代理的 arm/entered/release 标记必须每轮隔离；清理时放行的旧标记不可让下一轮 CREATE 停顿悄然失效。验证取消时同时观察代理仍未放行、PG 取消错误、Worker 槽位、其他查询和晚到创建的回收，不能仅凭客户端错误判断通过。已有同制品、同文件校验的准备及正常查询证据可明确复用，不重复上传或把局部补测描述成全量重跑。
