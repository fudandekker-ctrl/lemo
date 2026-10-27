# Q14/Q64 Dataset 与优化开关 main 集成

日期：2026-10-27。来源分支 `codex/q14-q64-exchange`，完整目标提交 `34be9c9555c8355bc45b27ed0c004e538921747a`；共同基线 `c01c4dbc8b085f7fd7b6ec621558d9415b489ac6`；合并前 main 为 `ba53a9ba4b2fcac9ab80960146ed5a0c28075d9b`。

## 合并范围与冲突处理

完整合入来源九个提交，保留 main 并行文档整理。运行源码、头、构建配置、脚本及测试与来源目标一致，没有运行源码冲突。`docs/README.md` 和 `docs/development/README.md` 的冲突沿用 main 新结构并加入当前入口。Git 自动将旧 `docs/cluster.md`、`docs/sql.md` 的增量落入历史快照；本次保留 main 原快照，将新增优化手册和 SQL 配置说明迁到[当前集群指南](../guides/deployment/cluster.md#优化开关使用手册)及[SQL 指南](../guides/sql.md)，修正相关链接。

保留 Dataset 物理准备、已有 Exchange 完整生产等价及兼容桶复用、安全投影规范化、复合 Hash 沿用和初始自动 MapJoin。19 项独立编译规则中，`auto-mapjoin`、`projection-normalization`、`composite-hash-satisfaction` 均默认关闭，其余 16 项默认开启。只复用已有独立输出边界，不新增任意子图物化或发布权威。

## 验证范围与证据

用户明确要求“不用跑测试了”，本次不构建、不运行基本功能、Dataset/BoundPlan、原始 Q14/Q64、完整 CTest 或其他运行测试。静态核对包括来源与合并树的运行文件一致性、模块/include 边界、19 项规则登记及三项默认值、改动文档本地链接和 Git 差异/冲突标记；不将静态核对称为合并制品运行验收。

来源[完整验收记录](q14-q64-exchange-closeout.md#initial-mapjoin)记录 Dataset/BoundPlan 2/2、基本 Worker 场景及 32 次原始 SQL 结果一致；这些是来源制品证据，本次没有重跑。仅 MapJoin 时 Q14/Q64 Stage 为 36/27，三项组合为 29/27；Q14 组合请求耗时中位数 4.744 秒，高于默认 4.186 秒，不能将 Stage 减少表述为稳定提速。环境为本机 macOS ARM64、双 Worker、SF0.01，不能外推物理多机、容量、AQE/恢复或完整 99 条。

原始证据继续保留于 `/Users/dekker/.codex/worktrees/2616/cspark/runs/`，包括 `initial-mapjoin/REPORT.md`、`summary.json`、`samples.json`、会话报告、telemetry 和 artifacts；该目录被 Git 忽略，不随合并复制。来源分支与 worktree 保留，不推送。本次没有修改 `.deps/`、`build/`、`runs/` 或原有未跟踪 `.DS_Store`。
