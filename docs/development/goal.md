# 当前开发目标：Worker 输入预扫描移除接入 main

日期：2026-10-23。状态：完成。输入分支 `codex/remove-worker-input-prescan`，源提交 `fada3bcb35edc391b0aedfe51b4f1ebe70fa3757`，基线 `a6f6530`。

main 自基线无后续改动，直接快进，无冲突。移除类型化 Task 全量输入逐行预检，保留 Schema 绑定、输出 NULL/DECIMAL 校验、失败清理及完整发布，不扩展 Reader/Writer。

源完整回归 50/50；主目录构建、模块边界检查通过。8 项影响检查首轮 7/8，调度回收断言首次失败，随后单独一次及连续三次复测通过。独立实验观察到本机 ENOENT 后的 waitpid 瞬态，不声称修改或修复调度器；见[完整接入记录](../work-items/worker-input-prescan-integration.md)。

源分支及 worktree 已清理，必要证据保留；未推送。后续由本聊天负责 main 集成、验证与已合入源工作树清理。

前一目标及历史证据见[C03/P07 集成交付](../work-items/C03-P07-integration.md)。
