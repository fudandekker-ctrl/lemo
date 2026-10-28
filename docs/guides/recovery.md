# 查询失败与重新提交

当前阶段不做高可用，也不支持 master 进程重启后的查询恢复。Task/Attempt、Stage 轮次、请求快照和结果选择由 master 在内存维护；进程退出后，未完成查询失败，需要重新提交。

运行期间仍校验请求/结果身份、Worker 注册代次、输出 Schema/端口/摘要，处理取消和资源清理。正常查询不写逐任务恢复回执、Stage 轮次标记或执行恢复上下文。

`resume-query`、`resume-table-handoff`、`resume-remote-handoff`、`recover-publication` 和 `commit-recovered-insert` 已撤下；旧目录、计划和诊断日志不能授权继续执行。没有旧恢复兼容模式。历史恢复工作项只记录当时实现，不代表当前支持能力。

表格式的原生提交、原子发布及持久数据契约另见对应表指南，不与查询进程恢复混为一体。当前状态和验证范围见[master 设计](../design/master.md)与[内存执行态记录](../work-items/query-state-memory-only-20261028.md)。
