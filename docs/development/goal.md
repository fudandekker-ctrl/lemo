# 当前开发目标：Hudi COW 与无事务表原型

日期：2026-10-23。用户明确选择同时实现 Hudi COW 原型与无事务表读写。基线 main `a6f6530`，分支 `codex/table-access-boundary`，独立 worktree。

框架支持 Iceberg/Hudi 各自原生事务与无事务来源，TX 是可替换封装。保留现有 Iceberg，新增可选纯 Java Hudi COW 适配与普通 Parquet CLI 读写，不重构公共接口。

范围：本地无分区 COW、固定标量 Schema、单写者、原生 bulk insert、同客户端显式提交及未知结果确认；普通文件固定输入并发布新文件。原生 Spark 仅作为独立 oracle。未包括 cspark Hudi upsert、MOR、并发写、Schema 演进、PG DML、跨表事务或远端存储。

状态：本次原型完成；全量 51/52，依赖路径环境修正后失败项 1/1 通过。实施及真实结果见[交付记录](../work-items/open-table-prototype.md)。已完成源码、文档与环境预检并执行一次完整回归，仅对环境修正后的失败项追加复验；原 main 干净，当前分支未提交、未推送。

此前目标：[Catalog 与参数集成](../work-items/C03-P07-integration.md)已经完成，其验证不作为本次新制品的验证。

## 后续授权

用户授权审查与本地提交、Hudi 直接读取和故障补强，再评估分布式 Writer。原型已形成 `dd578c9`，本轮进展见[补强记录](../work-items/open-table-hardening.md)，状态：进行中，不推送。
