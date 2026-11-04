# 真实 HDFS 验证方法

本文提供私有真实服务的复现方法。固定 Hadoop 3.4.2/Java 11 的历史结果见[证据](../../history/real-hdfs-validation.md)，不代表当前制品重新验证。先准备[Linux 环境](linux.md)。

## 复现

按 [Linux 构建说明](linux.md) 准备引擎和 httpfs/Avro 扩展。下载 Apache 的 [Hadoop 3.4.2 ARM64 lean 归档](https://downloads.apache.org/hadoop/common/hadoop-3.4.2/hadoop-3.4.2-aarch64-lean.tar.gz)，与同目录 `.sha512` 校验后解压；固定历史归档校验值：

```text
d99a36c499d445152bb097531b3746d2bb4130c801d50fffa93aff63a13b43db135d06d636f9aaf6fcae5ebb882a069bd07ce53ade8edb66cff37b839049a2d9
```

旧独立 CLI 验证脚本已随入口退役，当前没有等价的常驻 master 真实服务自动化入口。已有 `hdfs_bridge` 场景由 runner 选择：先 `python3 scripts/run_tests.py --tests hdfs_bridge --list`，再按[统一阶段](../runner.md)准备与执行；它不等于真实 HDFS 端到端验收。

手工真实服务试验应使用尚不存在的私有数据目录、独立端口和持久工作目录。按 [Apache 单机配置](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html) 部署 NameNode/DataNode；只格式化明确归该试验所有的新目录，只清理自有进程。记录服务版本、配置、引擎制品、访问日志和结果，不将旧脚本的退出码或产物格式描述为当前保证。

## 判断结果

核对 report.json、实际访问日志、Worker 输入与独立结果比较；默认关闭的审计日志不能作为必然存在的断言。DataNode 停止后失败和重启后新查询成功，不等于同一查询自动恢复。保留首次环境/观测失败和修正后结果；此场景不覆盖写入、Kerberos、HA 或物理多机。
