# R01 现有角色与公共基础整理

用户于 2026-10-22 授权先按代码结构分清现有角色，允许设计公共基础模块；各角色内部和角色之间的进一步设计与能力演进不在本轮范围。基线为 `e4b9a91`，初始工作区干净。

## 实现

- compute-master 源码集中到 `master/{cluster,planning,scheduling,query,recovery}/`；Worker 注册、任务服务和执行核心集中到 `worker/`。
- `plan/` 只保留共享值、语义校验与编解码；lowering 和 Dataset 展开移至 master；物化状态与有效统计移至 master 查询模块。
- 从原混合网络文件提取通用 `transport/`、共享 `protocol/` 和 Worker 服务；Catalog 仅链接通用 RPC 客户端，不再依赖整套计算网络实现。
- URI/文件/对象存储基础与 DuckDB 存储适配分成两个构建库；公共取消和文本字段工具不依赖 DuckDB。
- SQL 绑定与 lowering 的组合入口，以及执行恢复与表提交的组合过程归 `cli/`；文件发布辅助归现有事务实现。既有 Catalog 写入状态、事务算法、Coordinator 镜像和最终计算保留。
- CMake 拒绝角色间禁止的传递依赖；源码边界检查验证 include 方向和实现文件构建归属。

源码归属、依赖、头文件迁移与保留的内部交叉见[当前源码与构建模块](../reference/modules.md)。CLI、协议版本和保存计划格式保持；外部 C++ 调用方需迁移头文件及链接库。没有新增独立 frontend、TM 或 Shuffle 服务。

## 验证

开发期聚焦检查已通过 Worker、成员注册、Dataset、Task 协议和 BoundPlan 网络链路；公共头可独立编译，反向 include 与禁止的传递链接注入均被拒绝。最终 Debug 构建成功；一次完整 CTest **32/32 通过，479.03 秒，无失败或跳过**。普通控制台 **11 组**、Catalog 控制台 **5 组**通过。最终验证期间源码、构建配置与测试摘要保持一致，未重复完整回归或追加 delivery 回归。命令、逐项结果、源码和二进制 SHA-256 见 [R01-validation.json](R01-validation.json)，完整输出保留在其中列出的 `runs/` 日志。无 bootstrap 故障。

验证环境为 macOS ARM64、真实 PG 17.4、DuckDB 1.4.3 和回环 TCP。未进行物理多主机、其他平台或性能验证。本次结构整理与验证记录作为一个完整变更提交到本地，未 push。
