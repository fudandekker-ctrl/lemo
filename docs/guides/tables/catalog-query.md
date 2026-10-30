# Catalog 来源元数据与查询入口

旧的 Catalog 本地查询、历史 BoundPlan 执行和直接指定 Worker 的 CLI 已移除。业务查询按[SQL 指南](../sql.md)通过 PG frontend 提交到常驻 master。

`catalog-export` 仅导出 SourceBinding：来源名称、Schema 和固定快照。它不再制造 Scan/Project 查询计划，也不能作为 SQL 执行输入。
