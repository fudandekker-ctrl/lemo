# 当前开发目标：Hudi COW 与无事务表原型

日期：2026-10-23。用户明确选择同时实现 Hudi COW 原型与无事务表读写。基线 main `a6f6530`，分支 `codex/table-access-boundary`，独立 worktree。

框架支持 Iceberg/Hudi 各自原生事务与无事务来源，TX 是可替换封装。保留现有 Iceberg，新增可选纯 Java Hudi COW 适配与普通 Parquet CLI 读写，不重构公共接口。

范围：本地无分区 COW、固定标量 Schema、单写者、原生 bulk insert、同客户端显式提交及未知结果确认；普通文件固定输入并发布新文件。原生 Spark 仅作为独立 oracle。未包括 cspark Hudi upsert、MOR、并发写、Schema 演进、PG DML、跨表事务或远端存储。

原型阶段结果：全量 51/52，依赖路径环境修正后失败项 1/1 通过。实施及真实结果见[交付记录](../work-items/open-table-prototype.md)。该阶段完成源码、文档与环境预检后执行一次完整回归，仅对环境修正后的失败项追加复验；后续提交和验证见下节。

此前目标：[Catalog 与参数集成](../work-items/C03-P07-integration.md)已经完成，其验证不作为本次新制品的验证。

## 后续授权

用户授权审查与本地提交、Hudi 直接读取和故障补强，再评估分布式 Writer。原型 `dd578c9`、直接读取 `d74cee3` 及恢复补强均已完成并本地提交，不推送。完整回归 50/52，失败项单独复验 2/2；真实退出与归档确认通过，详情见[补强记录](../work-items/open-table-hardening.md)。分布式原生 Writer 仅完成下一实施片评估，未实现。

## 分布式写入首片

用户授权开始实施。已实现同机共享目录的双逻辑分片、Worker 原生句柄写入、既有 Attempt 选择、进程围栏与统一原生提交；开发期聚焦 3/3 通过（62.88 秒）。最终构建、依赖和文档预检、模块边界检查通过；一次完整回归 53/53（419.08 秒）通过。实现、文档与测试已本地提交，见[交付记录](../work-items/hudi-distributed-writer.md)，不推送。
