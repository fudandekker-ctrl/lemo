# P06：PG backend 业务执行入口替换

状态：完成。最终完整回归 50/50 通过，源码和主制品摘要一致；见[交付](P06-result.md)与[验证](P06-validation.json)。用户于 2026-10-23 确认 Portal 层接管方案。基线 `5437e90` 加工作区中已进行的模块整理；保留此前文档入口工作。

## 目标

保留真实 PG 服务和 backend 的连接、认证、协议、会话、解析、绑定、改写和初始优化。编译结束后，在 Portal 执行分派层转换公共计划并调用 cspark。业务查询不生成 CustomScan，不进入 PG Executor，不由 PG 本地存储或事务执行其数据操作。

## 实施与文件归属

1. PG core：版本化补丁，新增业务引擎标记、Portal 执行策略与回调，接入 Start/Run/Fetch/Cleanup/EXPLAIN，防止业务计划进入 Executor。
2. frontend：planner 保留真实 PG 计划，adapter 在执行准备入口转换；runtime 持有 Portal 状态、TupleDesc/Slot、限行结果与清理；gateway 继续负责远端身份、批次、取消与租约。
3. bootstrap/build：固定 PG 17.4 原包和补丁摘要，可从干净来源重建到独立安装目录；生产扩展要求新 Portal ABI，旧 vanilla 安装保留。
4. 公共模块：复用已拆出的类型、来源引用、查询计划及协议，不将 PG 指针/OID 传出 backend。
5. 文档与验证：更新目标、权威设计、使用、模块、进展和交付；新路径证据独立记录。

## 首批范围

保持现有只读 SQL、固定版本及类型语义。覆盖 Simple、无业务参数的 Extended、缓存重执行、前向 Portal 消费、EXPLAIN、取消/错误和清理。不新增参数、写入、SQL 算子、跨表事务、Linux/物理多机或容量承诺。未支持的包装路径明确拒绝，不能回退到本地业务执行。

## 验收

- 真正启动 patched PG 17.4 backend，经 psql/libpq/原生协议完成现有业务查询。
- 业务计划无 CustomScan；PG core 在任何业务 ExecutorStart 入口强制拒绝并可观测计数；实际业务运行计数证明 Start/Run 走 Portal 引擎、Executor 进入计数为零。测试必须检查该证据。
- Bind/Describe/普通 EXPLAIN 不提交远端任务；首次 Execute 提交一次，分次 Execute 限行、EOF、空结果、重复访问和 Close 正确。
- 类型、NULL、精确 SUM、文本/二进制、权限及 Schema 固定语义一致；权限不依赖被绕过的 InitPlan。
- CancelRequest、statement_timeout、事务/子事务错误、断线、backend SIGKILL、master/worker 故障及响应丢失可回收；清理错误不覆盖原错误。
- PG core 补丁可从 checksum-pinned 原包重放；生产模块和依赖边界通过。
- 完成代码、文档及环境预检后，对最终制品运行范围匹配完整回归。只在制品变化、真实失败或未解决问题要求时追加验证。

## 已有工作与风险

模块拆分和独立构建已有工作保留，仍需接入新执行路径。此前旧 CustomScan 完整回归为 49/50；pg_resident 取消场景 Worker 退出后容量等待失败，不能宣称旧路径全部通过，更不能作为本任务完成证据。旧基线异常取消探针也出现后台线程崩溃，具体修复另按实际阻塞程度处理，不把它记成 bootstrap 故障。

## 当前实施与聚焦证据

PG core 补丁已从固定原包重建，标记及编译描述支持节点复制和读写；Portal 引擎已替换 CustomScan。真实 pg_resident 新路径验证通过，附加测试探针证明复制/序列化保持归属并验证 core Executor 围栏。独立 frontend 构建及 adapter 通过。

Catalog 竞态曾暴露 PortalStart 与首次 Execute 重复刷新上下文，已改为缓存编译描述、仅在执行时获取固定版本；修复后 Catalog、resident、executor 3/3 聚焦通过（40.31 秒）。进一步加入计划复制/读取围栏测试及二进制结果、多语句、前向游标，pg_resident 通过（24.07 秒）。

为取消验收补充 v1.4.3 连接异常析构的显式 ClientContext 清理，100 轮取消/异常销毁及共享实例健康检查通过；不是更换 DuckDB 或放宽超时。最终完整回归待预检完成后执行，结果见交付记录。

最终回归的首次启动因 metadata_loop 写死 vanilla PG 路径而中止；已将 PG 安装与模块改为显式 CMake 参数，元信息集成聚焦通过（24.05 秒）。这是测试配置迁移遗漏，不是引擎结果失败或 bootstrap 下载故障；保留未完成回归日志，修复配置后再运行最终完整回归。

收尾发现 FETCH FORWARD 负数会代表反向读取，已按仅前向范围明确拒绝，添加 SAVEPOINT 下负数 FETCH 的错误与清理验证；pg_resident 通过（25.30 秒）。在该交付制品变化后冻结最终代码，再运行完整回归；此前未完成日志单独保留。
