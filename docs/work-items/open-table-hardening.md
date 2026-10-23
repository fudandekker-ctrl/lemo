# 开源表审查、直接读取与恢复补强

日期：2026-10-23。输入为本地原型提交 `dd578c9`，分支 `codex/table-access-boundary`。用户授权按审查提交、直接读取、故障恢复、再评估分布式 Writer 的顺序推进；不推送。

## 审查与边界

核对原生提交证据、操作请求绑定、全表单写者锁、Unknown 保留、原生回滚后重写及输入保留。原型已提交为 `dd578c9`；先前全量 51/52 与环境修正后失败项 1/1 的历史验证仍按原记录保留。单写者不覆盖原生并发 writer，配置指纹不是原生文件保护；不能由审查宣称生产可用。

## 直接读取

新 v2 读取记录固定原生文件、用户 Schema 与 footer 物理 Schema。CLI 为来源 LocalPlan 加入 Input + Project，隐藏 Hudi 元字段，按名称、类型映射到原有逻辑字段。Worker 严格扫描校验和公共协议不变。取消新增 `.data` 投影副本，保留旧 v1 记录兼容。

聚焦 `hudi_cow` 通过（80.63 秒），包含无副本断言、原生路径与物理投影计划检查、v1 记录兼容、固定原文件被修改时拒绝，以及原双向读写、旧快照和标量边界。Java 仍做 SHA-256 全文件校验，普通本地文件仍经既有传输；不宣称零拷贝或性能基线。

## 原生恢复补强

修复原生 rollback 已完成、操作 journal 尚未更新时的恢复缺口。原逻辑因旧 pending instant 不存在会保守停在 Unknown；新逻辑检查 completed rollback metadata，并通过原生 pending rollback plan 继续未完成回滚。没有足够原生证据时仍保留 Unknown。

测试进程通过独立 Byte Buddy 1.14.18 agent 定点暂停，随后由测试控制器 SIGKILL；正常 Main 没有故障开关或 agent 加载。实际覆盖：

- native commit 返回后、committed journal 保存前退出；本地仍为 committing，按 completed commit 确认，不重复插入。
- 原生 rollback plan 持久化后退出；重新调用原生 rollback 恢复并重写。
- 原生 rollback 完成后、prepared journal 更新前退出；按 rollback metadata 确认并继续。
- 原生 Spark client 执行 archive；断言旧 commit 已从 active timeline 移出，再按 archived metadata 确认原操作。

恢复扩展聚焦 `hudi_cow` 通过（112.54 秒），日志 `.deps/recovery-focused.log`。另对直接来源的 Filter、自 Join、SUM 分组做聚焦检查，均通过，制品在 `runs/hudi-shapes-mcvn6djf/`。

## 分布式 Writer 的下一实施片（未实现）

首片建议仍限本地无分区 COW bulk insert，并关闭推测执行。一个协调者拥有 operation/instant、原生 heartbeat 和最终提交；Worker 只执行被分配的原生写入，回传完整 Attempt 结果。需要先证明：

1. 全局分配互不重叠的 file ID/prefix；Worker 不能各自调用高层 startCommit/insert 来共享 instant。
2. 原生 Writer 的 task context、marker 和索引副作用有明确 Attempt 所有权；失败 Worker 已围栏后才能处理遗留。
3. master 只选择完整 Attempt；连接器持久化并校验原生 write stats，完成 finalize/commit；不能仅汇总路径。
4. 一个 Worker 在写中退出、重复执行、迟到结果和提交响应丢失时，原生 Spark 读取无丢失/重复。

现有 `RemoteTableWrite` 与 publisher 回调绑定 Catalog 预留文件发布，不能直接当作 Hudi Writer 任务协议。该片需要独立的格式写入任务交接，尚未改动公共协议或 Worker 服务，不从本次直接读取和恢复测试外推分布式写入。

## 最终验证与提交

构建及 Hudi runtime/oracle bootstrap 成功；模块边界检查通过（162 文件），`git diff --check` 通过。一次最终完整回归 50/52，506.31 秒，日志 `.deps/hardening-tests.log`；其中 Hudi COW 132.32 秒通过、无事务文件表与 Iceberg/S3/网络集群均通过。

未修改的 `worker_node` 测试在观测 spill 文件时遇到并发删除，`file_size` 抛出不存在异常；`hdfs_bridge` 超过 30 秒超时且无错误输出，不能直接归因为 bootstrap 故障。只对这两项单独复验，2/2 通过（18.84 秒，分别 0.57/18.20 秒），日志 `.deps/hardening-recheck.log`。未改业务代码或放宽超时，不把结果写成一次全量 52/52。

本地提交依次为 `dd578c9`（原型）、`d74cee3`（直接读取）、本记录所在提交（恢复补强与验证）。未推送，原 main 未改动。分布式原生 Writer 尚未实现，下一片按上述四项验证条件推进。
