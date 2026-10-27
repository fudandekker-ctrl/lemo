# 网络执行与恢复操作

正常服务部署见[集群](deployment/cluster.md)与[Worker](deployment/worker.md)。本页说明故障判断、执行续跑和发布核对；状态权威见[master 设计](../design/master.md)，数据格式见[执行计划](../reference/protocols/execution-plan.md)。

## 故障判断

| 现象 | 判断与处理 |
|---|---|
| Submit/状态 RPC 超时 | 结果未知；沿原 request/Attempt 身份核对，不假设未执行 |
| FetchFailed | 按完整生产者身份核对选中输出；必要时由同一 DAG 修复缺失依赖 |
| Worker 重启或失联 | 区分 incarnation/注册代次；不能采用旧回执或让旧关闭确认释放新资源 |
| Task 成功但写入未确认 | 仅候选文件/交接完成；继续由内部 transaction 或外部表原生机制核对提交 |
| 取消、放弃或进程退出 | 请求取消不等于已终止，资源与文件须按回执和引用归属清理 |

当前中间输出由 Worker 直传，master 保存选中身份与摘要，不保存中间输出镜像。原 Worker 输出丢失时沿 lineage 必要重算；独立分支和已有效完成的下游不被无条件重跑。旧文档中的 mirror 回退属于历史制品，不能作为当前部署方案。

## 续跑与补发命令

先保留原查询目录、上下文、来源和日志，确认原执行已退出并取得目录锁。下列命令使用原 JOB 与 QUERY 身份；具体 Worker 地址替换为实际值。

```sh
./build/cspark resume-query JOB QUERY WORKER [WORKER ...]
./build/cspark resume-table-handoff JOB QUERY WORKER [WORKER ...]
./build/cspark resume-remote-handoff JOB QUERY WORKER [WORKER ...]
./build/cspark recover-publication JOB QUERY
```

| 入口 | 适用范围 |
|---|---|
| resume-query | 尚未终结的普通查询；读取原计划和 execution.context，核验固定来源并复用或重算输出 |
| resume-table-handoff | 保存为 local_table 的执行交接；不提交 Catalog 表 |
| resume-remote-handoff | 保存为 remote_table 的交接，重建原 Catalog request、目标 URI 和回执核验 |
| recover-publication | 已进入发布阶段；核对目标或从匹配摘要的原暂存文件补发，不重新计算 |

普通查询、表交接和原生提交入口不可混用。续跑保留 query ID、Schema/快照、原超时及预算；Attempt 编号从已预留最大水位继续，连续崩溃不能重置预算。已存在冲突目标不覆盖，取消/失败终态不作为普通续跑处理。

恢复可能要求重新绑定原 depot 地址和端口；占用冲突应明确失败，不能静默更换保存身份。半成品 `.tmp` 和交接文件按恢复隔离规则保留，不表示已经派发或可复用，也不因目录名自动获得 GC 资格。

## S3 发布结果未知与副本释放

```sh
./build/cspark release-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT
./build/cspark reconcile-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT
```

释放依赖 Catalog 持久回执及对象核验；Prepared 或提交未知时保留现场。重启后的副本处理受原目录锁和身份核对约束；不能把清理成功当作提交成功。接口与精确恢复条件见[Iceberg 写入参考](../reference/iceberg-writing.md)及[表使用指南](tables/iceberg.md)。

自定义 S3 端点默认禁止条件删除回收。HEAD/GET 后再 DELETE 无法替代服务端原子条件删除；固定 MinIO 版本的错误 ETag 反例见[历史实测](../history/real-s3-validation.md)。按[S3 配置](storage/s3.md)确认后端能力再开启相关配置。

## 证据与限制

恢复依赖持久执行图、生命周期记录与选中输出回执，不使用 trace/metrics 推断成功。当前同机多进程故障证据不证明 HA、物理多机接管、断电持久性或所有 SQL 组合。历史逐步实现、SHA-256 核验和发布故障实验见[网络历史快照](../history/network-snapshot-2026-10-27.md)与[工作项索引](../work-items/README.md)。
