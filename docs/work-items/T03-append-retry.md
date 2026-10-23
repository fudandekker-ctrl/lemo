# T03 并发 append 自动重试

基线：`d6ca669`，分支 `codex/internal-table-transactions`；沿用当前 worktree，不改 main。用户授权并发 append 重试，明确 overwrite 保持严格冲突，且本轮暂不运行任何测试。

设计权威见[内部事务详细设计](../design/internal-transactions.md)。参考固定 Apache Iceberg 1.10.0 SnapshotProducer 的 refresh/apply、有限退避和仅确定冲突重试；不依赖 Iceberg 完成本地事务。

## 实现

- Catalog 增加明确 head CAS 冲突类型、完整请求查询、Prepared 候选参数原子 CAS。原 begin/commit 幂等和 overwrite 严格检查保留。
- InternalTransaction 保存原始 operation.txt 和每轮不可变候选日志；先持久日志再切换 Prepared 参数，保留数据所有权，重建引用 seal。重启匹配 Catalog 当前参数；响应丢失重放同一切换。状态/放弃/回收不推进 pending 候选。
- append 基于最新文件集合追加原文件；每次 seal/commit 最多 8 次刷新，操作累计 64 轮。commit 指数退避 10–320ms。Schema/身份/非 CAS 冲突和未知结果不自动重试。
- PG 确认允许提交 revision 大于固定基准，而非必须等于基准加一；operation/table ID 仍严格匹配。
- 扩展既有 internal_transaction 用例：并发双追加、严格 overwrite、overwrite 后 append、不复活旧集合、来源丢失恢复、晚登记追加、轮次切换前/后恢复、pending 候选放弃围栏及原回执重放。

## 验证状态

用户要求不执行测试，因此没有运行 CTest、聚焦用例、故障注入或 SQL smoke；上述测试仅新增/更新源码，不是运行证据。已通过 `cmake --build build --target cspark internal_transaction_test catalog_service_test -j 4` 产品及相关用例编译；模块边界检查通过（179 个源码/头文件），`git diff --check` 通过。编译测试可执行文件没有运行它们。T01 57/57、T02 57/58 加单项复验属于旧提交，不能移用于本轮。

尚无并发和崩溃路径的运行验收结论。后续获准验证时优先 internal_transaction、catalog_service、pg_internal；完整回归另行安排。仍限本地无分区单表 Parquet，不新增多语句/跨表事务、Schema 演进、远程存储或历史 GC。
