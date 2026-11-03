# Catalog 来源元数据与查询入口

业务查询按[SQL 指南](../sql.md)通过 PG frontend 提交到常驻 master。

`catalog-export` 仅导出 SourceBinding：来源名称、Schema 和固定快照。它不再制造 Scan/Project 查询计划，也不能作为 SQL 执行输入。
