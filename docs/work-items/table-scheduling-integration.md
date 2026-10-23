# 开源表与 Spark 调度 main 集成

日期：2026-10-23。输入 main `6c0cade`、调度 `63a9d27`、开源表 `654162f`，共同基线 `a6f6530`。两个分支完整保留历史合入 main，不推送，不启动 S03—S07。

## 合并处理

调度重构删除旧 network_scheduler.cpp；将 main 的 timing 回调迁移到 task_scheduler.hpp / task_set_manager.cpp，保留 selected、fetch_failed、failed 的计时采集。其余控制台、Worker 实测计时及观测协议保留。开源表源码自动合并；Worker LocalPlan 全量输入预扫描仍删除，Schema 绑定和输出校验保留，Hudi 物理列投影、receipt 与指纹校验保留。事件恢复仍按 Stage 轮次及必要依赖修复，与输入不再逐行预扫描独立。

总体设计合并表原生事务及可替换 TX 语义，保留调度职责与状态机；开发入口统一为本次集成，交付索引保留双方及 main 记录。历史验证仍属于各自制品。

## 验证

验证制品为合并提交 `b9eb0b7`（前序调度合并 `14c4306`）；随后仅补本文及开发入口的结果记录，不变更源码或构建制品。

- 主 C++17 Debug 构建与独立 C++23 metadata 构建通过；DuckDB 1.4.3、patched PG 17.4、SQLite 和测试 Python 依赖预检通过。Hudi 在主目录用 JDK 17 重新 bootstrap Hudi 1.0.2 runtime 与独立 oracle，固定 Hudi 制品校验通过，不借用源 worktree 启动器。
- 模块边界通过，169 个源码/头；变更 Markdown 本地链接检查通过。差异检查发现分支自带 `services/hudi/oracle/probe.mf` 文件末尾空白行；该 manifest 保持原样，不影响构建/测试。
- `ctest --test-dir build -N` 实际注册 55 项，确认 file_tables、hudi_cow、hudi_distributed，以及 metadata_loop、console_resident 均在内；未丢失原 main 的可选测试。
- 一次最终完整回归：`ctest --test-dir build -j 1 --output-on-failure`，**55/55 通过，838.60 秒**。其中 hudi_cow 123.48 秒、hudi_distributed 61.63 秒、network_cluster 205.40 秒；含输入预扫描移除、计时观测、Stage 并行和事件恢复相关检查。
- 独立元信息服务：`ctest --test-dir .deps/metadata-build -j 1 --output-on-failure`，**2/2 通过，0.60 秒**。
- 本轮没有 bootstrap 故障、真实测试失败或失败项复验；不重复运行 quick 或完整回归。原分支历史失败保留在原交付，不改写。

原始日志位于 `runs/table-scheduling-integration/`：hudi-bootstrap.log、configure.log、build-final.log、metadata-build.log、registered-tests.log、main.log、metadata.log。源码工作区回归后无变更。两个指定分支提交及原 main `6c0cade` 均为当前 main 的祖先；源分支/worktree 保留，未 push。

平台限 macOS ARM64、本地共享目录与回环多进程。不代表 Linux、物理多机、性能或完整 Spark 兼容；开源表仍无分区、单写者、无跨表事务。
