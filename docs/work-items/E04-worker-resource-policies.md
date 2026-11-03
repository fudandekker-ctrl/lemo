# E04 Worker 资源策略与在线配置

本文保留旧资源策略的历史实现与验收证据。当前仅支持 shared；旧 fixed 多实例模式已退役，现行行为及升级要求见 [Worker 指南](../guides/deployment/worker.md)。

日期：2026-10-23。基线 `265e17d`，工作目录 `/Users/dekker/.codex/worktrees/single-node-engine/cspark`。本记录说明实现及验证，资源设计仍以[标准设计第 5 节](../design/worker.md#5-compute-worker-与-duckdb)为准。

## 范围与实现

- 默认 shared 保留单实例/独立任务连接；fixed 每槽位独立常驻实例，总线程、DuckDB 内存及 spill 按槽位向下整除，闲置额度不借用。物化辅助连接使用计算连接的实例。
- 线程、内存、spill 和分段调度在线 SET。实例设置串行管理，实际线程数及内存池限额核对；内存降额失败修复 DBConfig/Buffer Pool 的不一致。多实例失败尝试恢复；无法确认则 unavailable 并停止接纳。
- WorkerServer 异步处理期望版本、请求 ID 和完整目标配置，配置/回执原子替换并同步。旧请求回放不会再次应用；状态 get 区分本地生效与 master confirmed revision。
- shared 槽位数量在线调整；固定模式槽位增减及模式切换围栏新接纳，待活动、排队和取消中任务退出后原地重建。托管 Worker 等 master 观察更新状态后再重建，网络服务、incarnation、输出文件与恢复证据保留。
- inventory v2 扩展资源版本、ready 及配置，读取端兼容 v1。master 对合法单调资源版本更新容量，保持注册关系、已有预留和迟到输出围栏；更新中成员不新派发。
- CLI `worker-resources` 提供查询及更新，格式与例子见[Worker 使用说明](../guides/deployment/worker.md#资源策略与在线管理)。

源码归属：协议值及校验在 `protocol/worker_resources`；实例更新在 `executor/executor`；策略组织在 `worker/worker`；控制、持久状态和接纳在 `worker/server`；成员确认在 `worker/registration` 和 `master/cluster/registry`；入口在 `cli/main`。没有新增角色或 frontend/DuckDB 依赖。

## 验证

开发阶段：构建通过；模块边界检查通过；worker_node、worker_resources、cluster_registry、executor、native_plan 聚焦 5/5 通过。期间新增测试的一处 SQL 别名缺少 AS，修正后通过；不是 bootstrap 或生产路径失败。新增 managed drain/资源确认后 cluster_registry 与 worker_resources 聚焦 2/2 通过。最终完整回归首次 54/55，1287.53 秒；唯一失败为 s3_table_write 中扩展目录软链接的真实路径断言。将新 worktree 的扩展目录改成独立实际目录，核对 6 个文件摘要一致后，仅复验该项 1/1 通过，61.49 秒。55 项不同测试均取得通过结果，首次失败保留，不改写为一次 55/55；没有重复运行其他测试。另用真实 CLI 完成配置查询、在线 SET 及 shared→fixed 切换冒烟，通过，未改运行代码。详见[验证记录](E04-validation.json)，原始日志位于 worktree 的 `runs/resource-policies-validation/`。

覆盖固定实例隔离、不借额及真实 OOM/无 spill 失败；真实 pinned Buffer Pool 分配下内存降额拒绝并核对实际池上限与设置一致；已有连接看到在线参数；真实 Worker 长任务在线更新不终止；模式切换等待取消退出、旧输出保留；扩大接纳槽位；请求幂等/过期版本；重启持久配置；master 资源更新保持 registration 和未知预留。固定模式原生多输出与辅助连接一并覆盖。

构建使用已有校验固定依赖，新的构建与测试运行数据留在 worktree，未修改原 checkout 的源码。PG/DuckDB、Python 工具和 Hudi 工具引用现有依赖；DuckDB 扩展最终复制到新 worktree 的实际目录，摘要与原依赖一致；元信息服务沿用基线制品，未改其源码。

## 限制

没有 OS CPU/RSS 硬隔离、任意策略插件 ABI、自动压力调节或严格无饥饿保证。配置在线更新对在途计算的影响遵循 DuckDB，不保证固定生效时延；线程缩减可能等待已有内部工作。状态为 unavailable 时 effective 只代表最后确认值，不声明实际实例可用。当前只开放 shared 和显式资源字段；历史 fixed 已退役，迁移见 [Worker 指南](../guides/deployment/worker.md)；后续策略需扩展校验与 Worker 策略组织，不接受任意 SQL 配置。

未验证 Linux、物理多主机、吞吐提升或峰值 RSS。新 Worker 使用 inventory v2，旧 master 不支持，不能宣称混合版本滚动升级兼容。配置请求收据保留在 Worker root；当前没有自动归档/回收策略。
