# 实现任务与交付入口

2026-10-22：新增 [F01 分区计算内核](F01-result.md)，用户明确授权，复用现有调度/恢复并接入扫描和聚合；验证状态以交付记录为准。


2026-10-22 P03 已落盘设计：[PG 能力矩阵与路线](../pg-frontend-roadmap.md)、[聚合 v2 契约](../aggregate-v2.md)。[P04 实施记录](P04-result.md) 跟踪实际接通与验证，设计文档本身不代表全部已实现。

2026-10-22 新增 [U02 Catalog 测试页面](U02-result.md)：后续授权将 C01 接入现有页面，保留每次查询的实际快照及历史。

2026-10-22 新增 [C01 自有/外部目录与动态 PG](C01-result.md)：后续明确授权的查询切片，使用见 [Catalog 查询](../catalog-query.md)。先前卡片与验证记录保留其历史范围。

2026-10-22 新增 [U01 本地 SQL 测试控制台](U01-result.md)：用户随后授权的页面与轻量服务，复用真实引擎入口；运行见 [控制台说明](../console.md)。

2026-10-22 后续切片：[P02 公共计划与 PG 桥接](P02-result.md) 已实施，规范见 [公共计划 v1](../bound-plan.md)。它来自随后用户的明确授权，不重新领取已完成的首批卡片。

2026-10-22：P01/S01/E01 已完成并按 S01 → E01 → P01 集成。组合验证见 [集成记录](integration-result.md)，切片证据见 [PG 实验](P01-result.md)、[阶段统计](S01-result.md)、[资源配置](E01-result.md)。下文保留本批任务的原始领取、所有权和复现规则；`handoff-v1` 仍为不可移动的起始基线。本批任务已完成，后续实现需另明确切片，不能重新领取旧卡重复实施。

原始交接说明（实施前）：本批实现任务由用户授权准备，当时未启动新终端或实现任务。共同基线为本地标签 `handoff-v1`。运行 `git rev-parse 'handoff-v1^{commit}'` 获取完整提交号，并在任务记录中保存；不得移动/覆盖此标签。

先读 AGENTS.md、[已确认原则](../design/decisions.md)、[基线与复现](baseline.md)，再领取一张任务卡。这里的明确实施范围优先于旧 D01–D05 设计任务的“只写设计”限制；未列入本批的工作仍未开放。

| 终端 | 任务 | 修改区域 | 可并行 |
|---|---|---|---|
| 1 | [P01 PG 接入实验](P01-pg-frontend.md) | experiments/pg_frontend/、本任务记录 | 是，独立构建 |
| 2 | [S01 有效阶段统计](S01-stage-statistics.md) | 新统计模块、Coordinator、network_test、根 CMakeLists.txt | 是 |
| 3 | [E01 执行资源配置](E01-executor-resources.md) | executor、network.cpp、executor_test、新资源测试 | 是，保持已有构造调用兼容 |

S01 独占根 CMakeLists.txt；P01 使用独立 CMake，E01 扩展已有 executor_test 并提供独立脚本，不改根构建。各任务不得修改其他任务文件、公共计划/任务/网络协议或 schema。需要扩大边界时先写影响和接口提案交集成人协调。

## 启动

先确认以下兄弟目录和分支不存在，再从仓库根执行（不要覆盖已有目录）：

```sh
git worktree add -b feature/p01-pg-frontend ../cspark-p01 handoff-v1
git worktree add -b feature/s01-stage-statistics ../cspark-s01 handoff-v1
git worktree add -b feature/e01-executor-resources ../cspark-e01 handoff-v1
```

每个终端切到相应目录。用户决定启动几个；本轮没有自动创建这些分支或 worktree。依赖和构建按 baseline.md 准备，不能复用原目录 CMake 缓存。

## 可直接交给终端的提示

将 TASK 替换为 P01、S01 或 E01，将 PATH 替换为上表对应任务卡路径：

```text
完成 docs/work-items/PATH 规定的 TASK 实现任务。
从 handoff-v1 开始，记录 git rev-parse HEAD 的完整提交号。
先读 AGENTS.md、docs/design/decisions.md、docs/work-items/README.md、baseline.md 和任务卡。
你不是唯一协作者；仅修改任务卡分配的文件，不能覆盖他人工作。
当前切片范围已授权；内部实现自行决定。涉及其他模块的接口变更先提出契约，不扩改公共协议。
按卡片交付可运行代码和聚焦验证，最后做一次范围匹配回归。
把实现/测试/环境故障/未验证项分开报告，提交完整行为单元，不 push。
在各任务自己的交付文档记录结果；不要修改共享入口、其他任务卡或历史验收结论。
```

## 合并顺序

建议 S01 → E01 → P01。前两项不修改计划/任务协议；P01 只作为实验产物合入，不替换生产编译入口。集成人每次检查变更范围、构建、接口兼容和证据；最终组合就绪后做一次范围匹配回归。一个分支通过测试不证明合并结果通过。

后续全局计划、插件体系、SQL Q1/Q3、AQE 改写及事务扩展另发任务，不在本批隐性推进。
