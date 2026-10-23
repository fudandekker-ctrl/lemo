# Worker 输入预扫描移除：main 接入验证

main 从 a6f6530 快进到 fada3bcb35edc391b0aedfe51b4f1ebe70fa3757，无后续 main 改动、无冲突、无额外产品代码修改；源提交同时保留原有交付记录及本次架构/开发记录。

源分支完整 CTest 50/50（790.40 秒）日志已核对并复制。main 使用 -j 2 重建；模块边界、依赖、文档链接和差异检查通过。由于快进后源码树完全相同，不重复完整回归。

main 串行影响检查：worker_node、worker_local_plan、typed_execution、executor、native_plan、task_protocol、scheduler_retry、network_cluster。首轮 7/8 通过（231.49 秒），scheduler_retry 在末尾 waitpid(-1,WNOHANG) 的 ECHILD 断言失败；network_cluster 通过（222.68 秒）。

scheduler_retry 单独复测一次通过，再连续三次通过；没有改动任何源文件。独立 Python posix_spawn/waitpid 小实验 80 次均观察到 ENOENT 后非阻塞 waitpid 短暂返回 0，而随后的阻塞 waitpid 已返回 ECHILD。该现象独立于 cspark 代码，支持进程观测瞬态解释，但不把首轮失败涂改为通过，也不声称修复了调度器。

各项影响检查均已获得通过结果；首次失败、复测和诊断分别保存。详见[机器验证记录](worker-input-prescan-validation.json)及 `runs/remove-worker-input-prescan-integration/` 内日志。未推送；源分支/worktree 已于验证后清理，必要源验证日志保留在该目录的 `source-verification/`。验证仍限 macOS ARM64、本地存储与回环，未量化性能收益。

本接入记录提交仅保存验证与清理结果，不修改产品代码，不重跑引擎回归。其他开发中的分支和 worktree 保留。
