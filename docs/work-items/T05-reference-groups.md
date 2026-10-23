# T05 Catalog 两层引用索引复用

基线 `00e905d`，继续在 `codex/internal-table-transactions` 当前 worktree。用户授权 Catalog 引用索引分层复用，要求保留旧索引和旧事务兼容，本轮暂不运行测试。

设计权威见[内部事务详细设计](../design/internal-transactions.md#catalog-两层引用索引t05)。Catalog 保持现有 SQLite CAS、回执、Prepared/Committed/Aborted 与引用围栏；不新增存储服务或第二个表头。

## 实现与归属

- Catalog 增量建表，持久化不可变对象/指纹/成员集及操作/快照关联；组仅有一层叶，成员关系原样重放，变更拒绝。
- 封存/提交不复制旧成员，只关联组；新接入成员在登记/封存时校验，已提交快照保护的组在复用时只检查对象状态。rebase 同事务清除旧根、组关联及 seal，保留发布确认及不可变组。
- 文件预留与 orphan fence 增加组成员可达性判断，Prepared/Committed 和历史组关联均保护共享成员。无快照过期、组回收、自动扫库或 HA。
- 内部 v2 transaction 登记新 manifest 成员，复用已登记组；旧 manifest 首次接入时完整校验并导入。v1 保持原平铺路径，旧 T04 v2 已封存操作按完全相同闭包恢复，保留原 seal，不改日志。
- Store/Client/RPC 新增 register-reference-group、reference-group-registered、seal-reference-groups、reference-index、snapshot-reference-index。旧查询接口完整展开，超 10000 项/1 MiB 明确失败；新索引接口返回根/组，不展开。旧 backfill 只确认已有闭包。
- 旧表不重写，服务和客户端需同步升级；旧二进制不了解分层回收保护，不能把数据/事务兼容解释为安全降级支持。

## 验证状态

按用户要求未运行任何测试：无 CTest、SQL smoke、故障注入、容量或性能运行证据。编译通过：`cmake --build build --target cspark internal_transaction_test catalog_service_test catalog_gc_test -j 4`，无新增警告；仅生成测试可执行文件，没有执行。模块边界检查通过（179 个源码/头文件），`git diff --check` 通过；历史 T01/T02 证据不覆盖 T03—T05。

新增/扩展但未执行的用例：Catalog 组不可变/重放、远端 RPC、旧索引查询、共享组复用、提交/重启、旧 flat seal 恢复、rebase 清理、围栏、10002 叶的有界根表示及旧查询超限；内部双 append 分层索引、旧 v1 日志、旧 T04 v2 seal 恢复。

## 剩余边界

正常登记为 manifest 根数加新增成员规模，已有 manifest 的登记查询仍逐组 RPC，未做批量查询优化。首次导入旧组、旧展开查询、实际扫描和回收工作另计。根集合、单组各 10000 项/1 MiB；每操作所有权、单帧 8 MiB、格式上限保留。未声称运行容量或吞吐收益。代码作为独立本地提交保存，未推送、未合并 main。
