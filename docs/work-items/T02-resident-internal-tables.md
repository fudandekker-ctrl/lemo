# T02 常驻 PG 内部表读写

基线：T01 commit `9040aa6`，分支 `codex/internal-table-transactions`，未推送。状态：本期实现完成；完整回归首轮 57/58，失败单项原码复验 1/1 通过。既有调度进程观测断言未修改、未声称修复。未合并 main、未推送。

## 行为与边界

用户授权在提交 T01 后接通正常常驻 PG 内部表读写。本期支持内部表 SELECT，以及按完整目标列顺序、精确类型的自动提交 INSERT INTO … SELECT；支持已有过滤/参数、双来源单键 inner Join 和自表固定快照作为输入。CLI overwrite 保留；不引入 PG 多语句/跨表事务、VALUES、RETURNING、ON CONFLICT、UPDATE/DELETE、SQL DDL 或远程内部存储。

Parse/Bind/Describe/EXPLAIN 不提交；写入不调用 PG ModifyTable/业务 Executor/CustomScan。首次 Execute 刷新输入与目标固定上下文，master 执行 Writer sink 并选定有效 Attempt，CLI 注入的发布回调调用内部 transaction，只有持久回执后才返回 INSERT 0 N。同一 Portal 重复执行不重复提交；新的 EXECUTE 使用新操作身份。目标 INSERT 和来源 SELECT 权限在规划和执行复核，目标无需额外 SELECT 权限；触发器/rule/check constraint 明确拒绝。

取消在 publication 之前可阻止写入；进入该阶段后不声明回滚，先确认原提交。错误 08007 及 cspark.last_write_operation 提供原身份，40001 表示版本冲突；backend SIGKILL 不撤销已提交数据。详情只在[前端权威设计](../design/frontend.md)维护，命令见[内部表用法](../guides/tables/internal.md)。

## 实现映射

- `plan/statement.*`、`protocol/write_result.*`：逻辑写计划、目标 binding 与提交结果；SELECT wire 保持。
- `pg/plan_adapter.c`：从 PG 分析后的 INSERT 取输入 SELECT，保存目标权限及固定描述，缓存复制可重放。
- `pg/runtime.c`、`pg_gateway.cpp`：无结果行的写 Portal、行数、原身份提交、结果确认、中断未知处理；后台不调用 PG API。
- `master/query_service.*`：提交身份去重、generic 写解析/发布回调、publication 与取消/租约/停止裁决、写结果和结构化错误。
- `cli/cluster.cpp`、`cli/internal_execution.*`：内部表注册、固定来源、公共 sink 及自有 transaction 组合；master 不链接 transaction。
- PG 17.4 patch：既有外部 Portal 策略接受 INSERT，结构布局与 ABI 1 不变，更新补丁摘要并独立重建固定 PG。旧安装未修改。

## 环境与验证

macOS 13.5.1 ARM64，本地/回环；worktree 内 `.deps/pg-internal` 从 checksum 固定原包及新 patch 重建。DuckDB/测试 Python/既有元信息/Hudi 依赖复用，构建与 runs 独立；未改主目录安装。

- 主 Debug 构建成功；模块边界检查通过（179 个源码/头文件）；frontend-only 独立构建和 adapter 1/1 通过（0.37 秒），实际动态依赖仅 libc++/libSystem，没有 DuckDB/SQLite/TX 依赖。
- 聚焦 `pg_internal|pg_resident|pg_gateway|pg_adapter|plan_service|consumption` 6/6 通过（56.63 秒）；后续补充 Join、自表、同 Portal 重放、目标约束/触发器、缓存计划复制及 backend SIGKILL 的 pg_internal 再验 1/1 通过（17.88 秒）。
- pg_internal 使用真实 Catalog、master、Worker、常驻 PG，明确禁止 CSPARK_PRIVATE_PG_DEBUG；独立 PyArrow 检查所有已提交 Parquet 的行集合，验证零行/NULL/行数、参数、ACL/撤权、提交和结果丢包、原生提交响应丢失、取消前后边界、backend SIGKILL 与租约回收。
- 全量只在代码、文档和环境固定后运行一次：**57/58 通过，1383.12 秒**。新增 pg_internal、既有外部表/常驻 frontend/参数、存储及网络集群恢复都通过；network_cluster 328.06 秒通过。
- 唯一失败为既有 scheduler_retry 的最后 waitpid(-1,WNOHANG) == -1/ECHILD 断言，发生在模拟 ENOENT 后；相关调度器和测试源码与基线完全一致。单项原码复验 1/1 通过（3.43 秒），没有重跑完整回归或修改产品/测试以消除失败。
- 既有[接入记录](worker-input-prescan-integration.md)已有相同现象。本次独立 Python/posix_spawn 复现 40 次，33 次在 ENOENT 后观察到 WNOHANG 短暂返回 0，随后全部变成 ECHILD，支持系统进程观测瞬态解释；不把首轮失败改写成通过，也不声称调度断言已经修复。
- 完整回归期间产品、测试、构建及 patch 文件 SHA-256 未变化。逐项耗时、源码/二进制指纹及失败/复验/诊断分别见[T02-validation.json](T02-validation.json)。原始完整日志 `/tmp/cspark-t02-full.log`、JUnit `runs/t02-full.xml`；单项日志 `/tmp/cspark-t02-scheduler-recheck.log`，独立诊断 `runs/t02-spawn-diagnostic.json`。

早期修复：C adapter 缺少 rt_fetch 声明 include；测试初始化漏传 password-file；语义校验原先映射 XX000，已用明确 invalid_argument 映射 unsupported 0A000。未将这些记录混同为最终回归结果。

## 尚未覆盖

未承诺多语句/跨表事务、自动 append rebase、跨连接自动提交确认、master HA、SQL overwrite、表 DDL、外部任意 Catalog 写入、Linux 新链路或物理多机。backend 死亡后本地 GUC 不保留，需要持久日志/回执核对；没有事务日志不能单独证明没有在途写入。
