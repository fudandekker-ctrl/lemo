# 真实单机 HDFS 的历史证据边界

保留原因：区分真实后端互操作、服务故障与模拟 WebHDFS 场景；旧 CLI 驱动已经退役，不再保留不可执行的复现命令。

2026-10-22 在 Ubuntu 24.04 ARM64 VM，以 Hadoop 3.4.2、Java 11 和当时的原生 cspark 启动独立 NameNode、DataNode、Catalog、Worker 与 CLI，全部位于同一 VM；不是模拟 WebHDFS，也不是物理多机。

当时实际观察到 GETFILESTATUS、NameNode→DataNode 重定向、offset/length 二进制读、十万行 Parquet 扫描，以及两文件六行 Iceberg 查询的重复/NULL/负数结果对照。停止 DataNode 后任务失败且无输出；重启后新任务和新查询成功，不表示故障中的同一查询自动恢复。simple 用户标记只用于观测，不是认证证据。

首次观测错误地要求默认关闭的审计日志；改用实际访问日志后驱动通过，引擎未修改。这解释了当前指南为何要求按服务配置选择日志，不以缺少审计日志推断业务失败。

历史报告曾位于忽略的 `runs/hdfs-real-validation/`；本次整理未核验运行目录仍存在。没有 HDFS 写入、Kerberos/TLS、HA、多副本恢复、物理多机或容量证据；也没有据此重新验证当前 NativeQuery/gRPC 制品。当前服务准备与缺失自动化入口见[真实 HDFS 方法](../testing/environments/hdfs.md)。
