# 真实单机 HDFS 验证

2026-10-22，已在 Ubuntu 24.04 ARM64 虚拟机中使用 Apache Hadoop 3.4.2、Java 11 和原生 cspark 完成验证。NameNode、DataNode、Catalog、Worker、查询 CLI 为独立进程，均在同一个虚拟机中运行；未使用模拟 WebHDFS 服务。

## 复现

按 [Linux 构建说明](linux-validation.md) 准备引擎和 httpfs/Avro 扩展。下载 Apache 的 [Hadoop 3.4.2 ARM64 lean 归档](https://downloads.apache.org/hadoop/common/hadoop-3.4.2/hadoop-3.4.2-aarch64-lean.tar.gz)，与同目录 `.sha512` 校验后解压；本次校验值：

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

虚拟机的构建及验证目录应放在持久用户目录；`/tmp` 可能在重启时清理。本次保留于 `/home/dekker.linux/cspark-linux-arm64`，Hadoop 位于 `/home/dekker.linux/cspark-hadoop`。

## 已验证行为

- 真实 GETFILESTATUS、NameNode 到 DataNode 的重定向、带 offset/length 的二进制读取及 HdfsFileIO 原始字节往返。
- 十万行 Parquet 经 bridge、FileIO 和任务入口扫描；过滤结果与 DuckDB 双向 `EXCEPT ALL` 相等，包含 NULL。
- 非空 Iceberg 表通过独立 Catalog、Worker 和 SQL CLI 查询；两文件、六行数据包含重复值、NULL 和负数，结果与 DuckDB 相等。
- 回填的五个表引用保持 `hdfs://` 身份；Worker 使用独立 simple 用户标记，两端日志分别证实 OPEN 的 307 重定向与 200 数据响应。这个标记用于观测，不是身份认证。
- 实际停止 DataNode 后，任务失败且无输出目录；重启后新任务与新 SQL 查询均成功。没有声称故障中的同一查询自动恢复。

## 证据与限制

`runs/hdfs-real-validation/report.json` 和 `evidence.tgz` 保存最终结果、二进制摘要及完整运行目录。首次运行已通过读取和 SQL，但观测断言错误地寻找默认关闭的审计日志；修正为实际访问日志后，完整脚本通过，两个运行目录均保留。引擎代码未变，此轮未重复无关 CTest 回归。

此次不覆盖 HDFS 写入、Kerberos、TLS、HA、多副本恢复、物理多机或性能容量。HDFS 写入仍明确拒绝；单机真实服务验证不替代生产部署验证。
