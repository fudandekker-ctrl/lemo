# 当前开发目标：替换 PG backend 的业务执行入口

状态：完成，50/50 完整回归通过；见[P06 交付](../work-items/P06-result.md)。

确认日期：2026-10-23。基线：`5437e90` 加当前未提交工作区。用户已确认 Portal 层接管方案。

保留真实 PostgreSQL 17.4 服务和 backend 进程，复用连接、认证、协议、会话、SQL 解析、绑定、改写和初始优化。在编译完成后的 Portal 执行分派处，经 adapter 将计划交 cspark master/worker；业务查询不经过 CustomScan 或 PG Executor。Portal、结果发送、取消、错误与资源清理接入新的路径。

允许维护可重放 PG core 补丁及必要公共模块/上下游接口。拆文件、拆依赖、独立构建是可复用的辅助工作，不是本目标的完成标准。原模块整理目标暂停并由本目标取代；旧 CustomScan 回归不作为新路径验收证据。

实施任务：[P06](../work-items/P06-frontend-modules.md)。权威设计：[前端整体设计](../design/frontend.md)。
