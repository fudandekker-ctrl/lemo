# 当前开发目标：接通 PG 已绑定外部参数

确认日期：2026-10-23。基线：`c4373fe`。状态：完成，最终完整回归 50/50 通过（632.21 秒）。任务与证据：[P07](../work-items/P07-bound-parameters.md)。

在独立 worktree、`codex/pg-bound-parameters` 分支实施，保持 main 工作区不变。复用 PG 原生类型推断、Bind 文本/二进制解码、SQL PREPARE/EXECUTE 和 Portal；在每个 Portal 内将已绑定参数复制为类型化常量，转换公共计划交 cspark。不同绑定、不同 Portal 独立，分次 Execute 沿用同一次查询，不改共享缓存计划。

保持真实 PG backend，业务绕过 PG Executor/CustomScan。不支持类型与内部执行参数明确拒绝。范围限当前只读 SQL、类型及表达式位置；不包含新增类型、ORDER BY/LIMIT、写入事务及后端参数计划缓存。

验收覆盖重复绑定、多/重复参数、NULL、支持类型的文本/二进制、Portal 隔离/续取、错误/取消/Close/回滚及连接复用，检查零业务 Executor/CustomScan。完成聚焦检查与一次最终完整回归。权威设计：[前端设计](../design/frontend.md)。前置交付：[P06](../work-items/P06-result.md)。
