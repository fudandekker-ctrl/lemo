# C03 Catalog 首期管理交付

日期：2026-10-23；基线：main `c4373fe`。本次实现随交付提交至 main，提交身份以包含本记录的 Git commit 为准；任务范围见[C03 计划](C03-catalog-management.md)，权威契约见[标准架构](../design/metadata.md#67-已实现的首期目录管理契约与目标差距)，命令与协议见[使用说明](../guides/tables/iceberg.md#catalog-首期管理c03)。

## 已实现

- Catalog 类型化创建、列举、描述、受限改名及卸载。描述稳定 ID、固定 sqlite-iceberg 类型、warehouse、配置版本及 managed 标志；新旧改名/卸载入口均拒绝遗留 Namespace，最后一个 Catalog 禁止卸载。
- Namespace 创建、列举、描述、属性整体替换和受限删除。沿用 Iceberg SQL sentinel 保证空 Namespace 存在；隐藏内部 exists，禁止用户更改 exists/location。删除不级联，并检查表及读写证据。
- 表列举、存在性与独立描述；返回完整名称、稳定表 ID、Schema/字段 ID、Schema ID、Catalog revision、snapshot、位置、格式及所有权。不新增读取 pin，不规划 manifest 或访问数据文件；TM acquire 继续负责固定读取。
- 新管理变更使用 root 内全局唯一 operation ID，规范化参数和成功回执与目录变更同事务提交。原身份重放只确认原结果，不重做后来已被覆盖或卸载的变更；不同内容 Conflict；COMMIT/提交后缓存刷新不确定返回 Unknown，按原身份重放核对。
- C++17 类型化 RPC 客户端及 CLI；结构化完整名称、客户端一至三段名称解析，大小写敏感。旧建表自动创建 Namespace 保留；旧无请求身份的 raw Catalog RPC 保留历史语义，不提供新回执保证。

## 实现归属

`catalog_manager.*` 拥有目录、Namespace 和管理回执；`service.cpp` 组合请求和无扫描描述；`metadata_client.*` 拥有值协议及客户端；`metadata_execution.cpp` 提供 CLI。既有 SqliteStore 与 TM 写入状态、提交回执及读 pin 算法未替换，无新增角色依赖。

## 验证与证据

环境：macOS 13.5.1 ARM64；主构建 Debug/C++17，独立服务 Release/C++23，使用现有固定依赖。独立构建存在 LLVM 运行库构建目标版本高于链接目标的既有链接警告；构建与实际运行均成功，无 bootstrap 故障。

- 聚焦管理测试：1/1 通过；真实网络/类型化客户端、目录隔离、属性替换、名称拒绝、管理身份冲突、重启保持身份、回执插入故障下变更原子回滚。
- 聚焦 metadata_loop：1/1 通过，20.66 秒；新增 CLI 管理、真实进程重启回执、移走当前 manifest-list 和全部 Parquet 文件后描述/存在性/列举仍成功且 pin 数量不变；原 TM 读写与故障恢复链继续通过。
- 模块边界检查：160 个源码/头文件通过；变更文档的相对文件链接、Python 语法和差异空白检查通过。
- 最终独立服务完整 CTest：2/2 通过，0.98 秒。
- 最终主仓库完整 CTest：50/50 通过，584.49 秒；含 network_cluster（176.52 秒）、metadata_loop（24.43 秒）及原查询/存储/调度恢复测试。

最终日志保存在 `runs/c03-validation/`（忽略目录），制品摘要和最终结果记录于[C03 验证](C03-validation.json)。

## 保持的边界

Catalog/TM 同进程、单服务独占 root、本地无分区 Iceberg v2。管理属性替换是串行最后写入生效，不提供 Namespace 属性 CAS；Catalog configuration_version 不代表 Namespace 或表 revision。表描述是观察接口，不能作为后续查询的固定上下文。管理回执永久保留；此切片不提供回执清理。

未实现外部表注册、表改名/删除、Schema DDL、SQL DDL、PG 自动发现、分区、GC 或 HA；未验证 Linux 新服务、物理多机或性能容量。
