# 开源表分支合并交接

日期：2026-10-23。源分支 `codex/table-access-boundary`，worktree `/Users/dekker/.codex/worktrees/cspark-next/cspark`，共同基线 `a6f6530`。本文所在最后提交仅整理文档；本分支全部变更均本地提交，未推送、未合入 main。请合并完整分支，保留问题边界明确的提交历史。

## 设计、实现与缺口

唯一总体架构为 [docs/design/README.md 第 7 节](../design/metadata.md#7-内部事务表与外部表访问)：计算与 frontend 不解释原生事务状态，Iceberg/Hudi 各自原生提交，普通文件可绕过 TX。移除 TX 封装仍须保留格式内的固定读取、提交证据、Unknown 确认及恢复。

跨表原子事务既包括两个 Iceberg/两个 Hudi 表，也包括 Iceberg+Hudi，当前均不支持；逐表固定快照也不保证全局一致读时点。没有新通用事务模型、全局事务管理器或用户级多语句业务事务。

当前实现为：保留 Iceberg；无事务 Parquet 固定输入及新文件发布；Hudi COW 原生文件固定读取、默认协调端 bulk insert，以及两个逻辑分片的 Worker 原生写入、有效 Attempt 选择、原生统一提交、进程围栏和恢复。Hudi 为可选 JDK 17/Hudi 1.0.2 适配，Spark 仅用于独立 oracle，不用于业务写入。

完整使用和限制见 [open-tables.md](../guides/tables/open-tables.md)；未完成事项集中在其[能力缺口清单](../guides/tables/open-tables.md#未完成功能与待验证事项)。主要缺口包括正式 Catalog/PG 入口、远端存储与物理多机围栏、并发写及维护、读取保护/回收、MOR/分区/类型及写语义扩展、HA、依赖完整锁定。中间 SELECT 物化、重新 hash 分发及 Coordinator 镜像仍保留；不宣称性能目标已达成。

## 提交与验证

| 提交 | 完整问题边界 |
|---|---|
| `dd578c9` | Hudi COW 和无事务文件表原型、运行依赖与原生 oracle |
| `d74cee3` | 原生文件直接扫描、用户列投影及旧读取记录兼容 |
| `8cf0f1b` | 原生回滚证据恢复、真实故障与归档提交确认 |
| `355c545` | Worker 原生写入、Attempt 围栏、原生统一提交与故障测试 |
| 本文所在提交 | 设计语义、未完成功能及合并交接文档 |

最终源码 `355c545` 完成 C++ 构建、Hudi runtime/oracle bootstrap、模块边界检查（162 文件）；一次完整回归 **53/53，通过，419.08 秒**。其中 `hudi_distributed` 56.94 秒、`hudi_cow` 116.35 秒。日志 `.deps/distributed-final-tests.log`，分布式测试制品 `runs/hudi-distributed-gh5olxg0/`。这是 macOS ARM64 loopback 证据，不能外推 Linux、物理多机或合并后制品；旧阶段失败与复验记录按原交付保留，不改写为全通过。

最后一轮仅修改 Markdown，检查 diff 格式、本地链接和交接引用，不重复跑相同源码的完整回归。设计/实现/运行证据分别记录在[原型](open-table-prototype.md)、[读取与恢复补强](open-table-hardening.md)、[分布式 Writer](hudi-distributed-writer.md)。`.deps/`、`build/`、`runs/` 为忽略制品，不随 Git 合并转移。

## 主分支合并注意事项

交接时只读观察 main 为 `97eb8f9`（可能继续变化），包含 `fada3bc` 的 Worker prescan 优化。本分支基于更早 `a6f6530`，不要通过覆盖整个设计/开发文档来丢弃 main 进展。两边相对基线共同修改的文件目前为 `docs/design/README.md`、`docs/development/README.md`、`docs/development/goal.md`、`docs/work-items/README.md`；共同修改不表示一定文本冲突。将本分支完成状态并入主分支索引，保留 main 的当前目标与验证历史，不把此分支目标页直接替换成全仓库唯一进行中任务。

Remote v6 支持不透明 native-write context；普通请求仍按 v1–v5 编码，Worker inventory 报告 6，集群接受 5/6。master 新增窄的 prepare/confirm 回调，Worker 新增入口注入的 native writer；勿与 Catalog 专用 publication 混同。合并时须核对 Worker 扫描改动与 Hudi 物理列投影、WriteTable 输出验证均保留；不从 prescan 优化推导可放宽 Hudi receipt 或文件指纹检查。

合并方先确认其工作区和待提交变更，保留其他任务工作，再合并完整分支；本任务没有替合并方操作其工作区。无需 push 或归档 worktree 才能合并。

## 合并后的预检与验收建议

先完成代码合并、文档合并及依赖预检：DuckDB 1.4.3、patched PG 17.4、SQLite 和隔离 metadata 服务按当前 main 指引准备。Hudi 使用 `python3 scripts/bootstrap_hudi.py --java-home /path/to/jdk17 --with-oracle`，需 Maven 与测试用 PyArrow Python；不能把本 worktree 内的本机依赖路径或软链接当成可部署配置。默认 JDK 不等于 JDK 17；独立 oracle 关闭 JOL 自动 SA attach，历史遗留进程问题见原交付，不由本记录宣布已清理。

配置时确认 `ctest --test-dir build -N` 包含 `file_tables`、`hudi_cow`、`hudi_distributed`；若缺少 launcher/oracle/测试 Python，它们可能未注册，不能只凭退出码宣布完整 Hudi 验证通过。检查可选 metadata 测试及合并方原有测试也未丢失。完成构建、模块边界和环境检查后，对最终合并制品运行一次范围匹配的完整回归；只有实际失败或制品变化时追加必要验证，环境/bootstrap 故障与真实失败分别报告。

不要直接沿用本分支的“53 项”作为合并方固定数量；main 后续可能已有更多测试。合并方记录实际计数、耗时、平台、失败及复验，完成后再决定后续排期。
