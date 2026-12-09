# 单机多进程闭环验收

本文记录 2026-10-24 基于 `3582e13` 的测试扩展。下文入口名及覆盖结论对应当时的制品。当前复验按[测试选择规则](../testing/README.md#1-选择规则)和[运行器指南](../testing/runner.md)选择。

## 范围与覆盖盘点

采用一个常驻控制侧、两个独立 Worker 进程，端口、启动身份和工作目录分别管理。控制侧含 PG frontend、master 和 Catalog，实际进程数超过三个。全部位于同一主机，经回环 TCP 通信，不声明物理多机验证。

| 已有入口 | 已覆盖的行为 |
|---|---|
| cluster_service | 两个真实 Worker、成员注册/重启代次、共享预留、FIFO、运行中 SIGKILL 重试、排队/运行取消、结果释放 |
| network_cluster / network_dag_recovery | 网络输入/Join/聚合、真实 Worker 故障、迟到结果围栏、输出丢失补算、兄弟分支继续、取消和清理 |
| network_resume_* / typed_recovery | Coordinator SIGKILL、保存图恢复、有效输出复用、Worker 重启/输出丢失、重算预算、表交接恢复 |
| pg_resident / pg_resident_catalog | 常驻 PG 原生协议、分批结果、取消/超时、断线、backend SIGKILL 租约、响应丢失与固定读取上下文 |
| pg_internal | 常驻 PG 内部表 INSERT SELECT、NULL/重复次数 oracle、提交回执丢失、Portal 重放、提交前取消、提交后未知结果和 backend SIGKILL |

缺口是最后一个入口只启动一个 Worker，不能证明常驻 PG 读写组合实际使用两个节点。本次只扩展 `scripts/test_pg_internal.py`：

- 将原三行来源拆成两个文件，行、NULL、写入行数及 bag oracle 保持；扫描上限设为 1 字节，保留两个不可进一步拆分的文件任务。
- 两个 Worker 各一个槽位，等待成员 alive；核对不同 PID、端口和独立目录。
- 原生 PG 逐行批次消费分组聚合与 Join 聚合，沿用全部 INSERT、提交及故障断言。
- 在故障阶段前读取两个 Worker 的独立计数，要求 completed_attempts、source_bytes、exchange_bytes、bytes_sent 全部非零；查询登记为空，成员预留及心跳占用为零。
- 进入原“无 Worker 取消”场景前终止两个 Worker，后续仍只启动原有替代 Worker，不削弱取消前提。
- 每次运行保留 `multiprocess.json`，记录拓扑、PID、路径、计数与限制。

## 环境、选择和结果

现有 Debug 构建及独立 metadata 构建均无待编译项，主注册 68 项，独立服务注册 2 项；Python 语法与差异检查通过。

最终范围选中常驻 PG 三项、cluster_service、typed 两项、全部拆分 network 项、内部事务/表、consumption 和 result_cursor；名单见 `runs/multiprocess-closure/selected-tests.txt`。这是用户要求的本机多进程闭环验收，不是全仓库回归。未修改 Hudi、S3、HDFS、外部表适配或公共运行时，故不重跑这些无关互操作系统项。独立元信息服务另验两项。

开发第一轮失败：新增断言发现第二个 Worker 全部执行/传输计数为零；原因是微型来源合并为一个任务且第一 Worker 有两个槽位，不是环境/bootstrap 故障。调整来源分区及测试槽位后 pg_internal 1/1，通过 24.06 秒；新增显式 PG 聚合/Join 查询后进入最终范围验收，不重复 quick。原始失败和聚焦通过日志保留在 `runs/multiprocess-closure/`。

最终范围验收 **19/19 通过，213.83 秒**；独立元信息服务 **2/2 通过，0.68 秒**。主日志 `runs/multiprocess-closure/acceptance.log`，独立服务日志 `runs/multiprocess-closure/metadata.log`。无最终失败或 bootstrap 故障，不声明全仓 68 项重验。

最终 pg_internal **26.97 秒**，证据 `runs/pg-internal-tw3i2da3/multiprocess.json`：两个 Worker 分别完成 42 / 36 次尝试，来源消费 16405 / 14668 字节，Exchange 逻辑消费 10315 / 1298 字节，文件发送 12056 / 8831 字节。以上是整段专用 fixture 的累计计数，不是单条 SQL 成本或性能结论。已有 SQL/表提交/故障断言全部保留并通过。测试自有进程已退出；未清理其他会话的既有服务。

最终 Python 语法、差异及改动文档本地链接检查通过；仅测试与文档有变化，未提交、未推送。机器可读汇总与制品摘要见 `runs/multiprocess-closure/validation.json`。

## 数据路径与剩余限制

源码核对：Worker 的非 URI/空输入经 `ShuffleReader::fetch` 调用 `RpcClient::download`，后者建立 TCP 连接、请求 artifact key 并写入 Worker 私有目录；没有同机路径直接读取优化。Worker 计数说明确实执行并通过文件服务传输，exchange_bytes 是逻辑消费量，不能当作纯跨 Worker 线速字节或排除自读取。已有网络测试承接故障和依赖恢复；本次不引入额外代理或生产遥测。

各进程仍共享操作系统、用户权限和物理磁盘；本次没有 chroot/container/权限隔离，不能证明进程无法访问其他节点路径。内部表仓库仍使用本地路径，读写成功不证明独立文件系统下的数据可达性。

同机测试能覆盖协议、进程退出、身份围栏、调度、恢复与提交的主要逻辑，但不覆盖非回环监听/通告、主机路由/防火墙、网络分区及延迟、不对称失联、主机整体故障、Linux 新原生执行路径、独立磁盘故障或容量/吞吐。无 Master HA、跨表事务或发布后结果消费恢复结论。
