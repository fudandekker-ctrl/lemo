# 真实 HDFS 验证方法

本文提供私有真实服务的复现方法。固定 Hadoop 3.4.2/Java 11 的历史结果见[证据](../../history/real-hdfs-validation.md)，不代表当前制品重新验证。先准备[Linux 环境](linux.md)。

## 复现

按 [Linux 构建说明](linux.md) 准备引擎和 httpfs/Avro 扩展。下载 Apache 的 [Hadoop 3.4.2 ARM64 lean 归档](https://downloads.apache.org/hadoop/common/hadoop-3.4.2/hadoop-3.4.2-aarch64-lean.tar.gz)，与同目录 `.sha512` 校验后解压；固定历史归档校验值：

```text
d99a36c499d445152bb097531b3746d2bb4130c801d50fffa93aff63a13b43db135d06d636f9aaf6fcae5ebb882a069bd07ce53ade8edb66cff37b839049a2d9
```

在 Linux 中运行（各依赖路径按环境替换）：

```sh
python3 scripts/test_real_hdfs.py \
  --hadoop /path/to/hadoop-3.4.2 \
  --java-home /usr/lib/jvm/java-11-openjdk-arm64 \
  --binary build/cspark --helper build/hdfs_test \
  --extensions .deps/duckdb_extensions \
  --output runs/real-hdfs-new
```

输出目录必须不存在。脚本只格式化这个新目录中的私有 NameNode，使用随机回环端口，不连接既有 HDFS。按 [Apache 单机配置](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html) 的独立进程模式启动服务；使用 simple 身份与单副本。退出时只停止自己启动的进程，保留配置、服务日志、命令记录、数据和 `report.json`。脚本清除自身子进程的 HTTP 代理变量，防止本地服务流量经过外部代理。

虚拟机的构建及验证目录应放在持久用户目录；`/tmp` 可能在重启时清理。实际目录由本次部署指定并记录。


## 判断结果

核对 report.json、实际访问日志、Worker 输入与独立结果比较；默认关闭的审计日志不能作为必然存在的断言。DataNode 停止后失败和重启后新查询成功，不等于同一查询自动恢复。保留首次环境/观测失败和修正后结果；此场景不覆盖写入、Kerberos、HA 或物理多机。
