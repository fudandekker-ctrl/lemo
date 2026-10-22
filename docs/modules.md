# 当前源码与构建模块

本页记录 2026-10-22 结构整理后的现有代码归属，不定义新的服务能力或演进路线。目标职责以[标准架构](design/README.md)为准；本页中的目录、构建库和进程不是一一对应关系。

## 现有角色

| 归属 | 源码及接口 | 当前负责什么 |
|---|---|---|
| frontend | `src/frontend/`、`include/cspark/frontend/`、`tools/pg_frontend/` | PG 编译与 BoundPlan 适配；尚无独立协议 frontend 服务 |
| compute-master：集群 | `src/master/cluster/`、`master/registry.hpp` | Worker 成员、租约、容量与跨查询预留 |
| compute-master：规划 | `src/master/planning/`、`master/planning.hpp` | 生成局部 SQL、Dataset、Stage 和 Task；保留原生及 BoundPlan lowering |
| compute-master：调度 | `src/master/scheduling/`、`master/local_scheduler.hpp` | 本地子进程调度；网络调度仍在 master 查询协调器中 |
| compute-master：查询 | `src/master/query/`、`master/{query_service,coordinator,materialization,stage_statistics}.hpp` | 常驻查询服务、单查询协调、网络调度、有效输出、统计与结果交付 |
| compute-master：恢复 | `src/master/recovery/`、`master/{attempt_checkpoint,coordinator_checkpoint}.hpp` | Attempt 检查点、查询围栏、输入固定与发布恢复 |
| compute-worker | `src/worker/`、`include/cspark/worker/` | 注册心跳、任务服务、输入准备、共享 DuckDB 实例与独立任务连接、输出发布和清理 |
| Catalog | `src/catalog/`、`include/cspark/catalog/` | 当前 SQLite 元信息及条件提交服务，保留已有写入状态和引用记录 |
| 现有事务实现 | `src/transaction/`、`include/cspark/transaction/` | append/overwrite、提交确认、恢复、回收及文件发布辅助；未新增独立 TM 服务 |
| 程序入口与组合 | `src/cli/`、`include/cspark/cli/` | 命令行组装、编译与 lowering 的组合调用、查询输出与表提交恢复的衔接 |

`WorkerNode` 是节点内执行核心，`WorkerServer` 才是完整任务服务。`worker/client.hpp` 是远程调用接口，其构建库不链接 Worker 服务或 DuckDB。master 使用这个客户端，不依赖 Worker 实现。

## 公共基础

| 模块 | 构建库 | 边界 |
|---|---|---|
| `common/` | `cspark_common` | 类型、Schema、表达式；公共取消异常位于 `common/cancellation.hpp`，有界文本字段读取见 `common/wire_text.hpp` |
| `protocol/` | `cspark_protocol` | Task/Result、远程任务编码、Worker 能力描述及集群请求封装；无角色运行状态 |
| `plan/` | `cspark_plan` | BoundPlan、LogicalPlan、Dataset、ExecutionPlan 的值定义、表达式语义校验和计划编解码；不生成物理工作或持有物化状态 |
| `transport/` | `cspark_transport` | Endpoint、帧传输、通用 RpcClient、RPC 服务与文件对象登记/传输；不执行任务 |
| `storage/` | `cspark_storage_base` | URI 校验、文件指纹、不可变发布、S3 写入和 WebHDFS 访问；不链接 DuckDB |
| `storage/` | `cspark_storage` | DuckDB 的 httpfs/S3 配置和 HDFS bridge，依赖存储基础与执行器 |
| `executor/` | `cspark_executor` | DuckDBInstance、DuckDBExecutor 及连接取消；供 Worker 和现有本地辅助计算使用 |
| `table/` | `cspark_table` | 现有 TableFormat、固定快照扫描、FileIO 适配及受限 Iceberg 编解码；内部细分留待后续讨论 |

共享类型与校验不承担服务决策。物化输出的选择、generation 和失效状态属于 master，已从 `plan/` 移至 `master/query/`。任务执行函数声明从协议头移至 Worker 头。

## 构建依赖与组装

箭头表示“依赖”，下列为主要直接依赖，具体以 `CMakeLists.txt` 为准：

```text
frontend ───────────────→ plan → protocol → common / storage_base / transport
master_planning ───────→ plan
worker_client ─────────→ protocol / transport
master ────────────────→ master_planning / worker_client / executor
worker ────────────────→ worker_client / storage → storage_base / executor
catalog ───────────────→ common / storage_base / transport / SQLite
table ─────────────────→ catalog / plan / storage
transaction ───────────→ table
entry ─────────────────→ frontend / master / transaction
cspark 可执行程序 ──────→ entry / worker
```

CMake 检查传递依赖：基础库不依赖角色或 DuckDB；frontend 不依赖 master/worker；master 不链接 Worker 服务；Catalog 不依赖执行、规划、master 或 worker；事务库不反向依赖 master。`scripts/check_module_boundaries.py` 检查源码及公共头的 include 方向，以及每个实现文件恰有一个构建归属，并作为 `module_boundaries` 加入 CTest。

现有 `compile_sql` 是入口层组合接口，声明在 `cli/sql_execution.hpp`；`bind_sql` 留在 frontend，`lower_bound_plan` 归 master。`cli/insert_execution.hpp` 封装现有执行结果、查询恢复与表提交的组合过程；`transaction/append.hpp` 保留表提交自身的接口。

## 本轮保留的实现形态

- 常驻 Coordinator 仍接收 SQL，并调用入口层注入的编译回调；源码分层不等于已接通独立 frontend 服务。
- 网络调度、阶段推进及依赖修复仍在 `master/query/coordinator.cpp`，本轮确定其 master 归属，不重设计其内部算法或状态机。
- Coordinator 的中间输出镜像和最终 DuckDB 结果计算保留。`NetworkServer` 只提供通用文件服务，不据此新增独立 Shuffle 角色。
- Catalog 中已有 Prepared/Committed/Aborted 写入状态、文件回执和引用记录保留；现有事务和 Iceberg 逻辑保留，不据目录整理宣称完成目标 TM。
- TableFormat、Scan 和 FileIO 仍共处现有 `table/` 模块；执行器与存储适配的公共使用关系保留。

## 路径迁移与兼容范围

| 原入口 | 当前入口 |
|---|---|
| `runtime/task.hpp` | `protocol/task.hpp`；执行函数见 `worker/task_execution.hpp` |
| `runtime/network.hpp` | 公共 `transport/{endpoint,client,server}.hpp`、`protocol/remote_task.hpp`；角色接口见 `master/coordinator.hpp`、`worker/{client,server}.hpp` |
| `cluster/registry.hpp` | `master/registry.hpp`；注册心跳见 `worker/registration.hpp` |
| `cluster/query_service.hpp` | `master/query_service.hpp` |
| `runtime/scheduler.hpp` | `master/local_scheduler.hpp` |
| `runtime/coordinator_checkpoint.hpp` | `master/coordinator_checkpoint.hpp`；Attempt 记录见 `master/attempt_checkpoint.hpp` |
| `plan/{materialization,stage_statistics}.hpp` | `master/{materialization,stage_statistics}.hpp` |
| `catalog/catalog_publication.hpp` | `transaction/file_publication.hpp` |
| `transaction/insert_context.hpp` | `cli/insert_execution.hpp` |

头文件路径均相对于 `include/cspark/`。本仓库调用方和测试同步迁移，不保留会掩盖角色归属的旧总括头。外部 C++ 调用方需要更新 include 和链接库；CLI 命令、协议版本、保存计划格式及现有支持范围保持。历史交付记录中的旧路径和摘要保持原样，用于追溯原制品。
