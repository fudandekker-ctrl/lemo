# T04 内部快照 manifest 分层与复用

基线 `d0ff88d`；继续在 `codex/internal-table-transactions` 当前 worktree 实现。用户授权参考 Iceberg manifest 分层与复用，明确本轮不跑测试。设计权威见[内部事务详细设计](../design/internal-transactions.md)，固定实现参考 Apache Iceberg 1.10.0 FastAppend 的新清单生成、旧清单与重试复用；不声称 Iceberg 编码兼容。

## 实现

- table 拥有 v1/v2 快照、manifest codec、摘要及 SHA-256 校验、跨 manifest 去重和固定读取。v2 快照内嵌完整 manifest-list，未额外拆分 list 对象。
- storage 增加元信息内存字节指纹，prepare 可以在对象发布前绑定确定性清单内容。
- transaction 将新增文件按 512 个分片；prepare 日志固定 manifest 描述，seal 按原所有权/确认/引用顺序发布。append 和候选重试只组合已有描述，overwrite 保持严格 OCC。
- 旧 v1 快照作为校验指纹的只读 bridge；既有 v1 事务继续原日志编码，并支持在新 v2 head 上冲突恢复。创建空表和零行文件保持各自含义。
- 完整 Catalog 引用包含 manifest 与数据，reclaim 支持本操作 manifest 且保留共享引用。未放宽 Catalog 10000 引用/1 MiB 容量，不将格式的解码上限当作可运行容量。
- 更新既有 C++ 用例和 PG 独立 PyArrow oracle：新格式读写、分片、复用、故障恢复、清单校验、缺失/重复、v1 桥接及日志恢复。测试源码已更新但没有执行。

## 验证与限制

产品及相关用例编译通过：`cmake --build build --target cspark internal_transaction_test -j 4`，最终无新增编译警告，未运行测试可执行文件。模块边界检查通过（179 个源码/头文件）、`git diff --check` 通过、PG 用例 Python AST 语法检查通过（未执行脚本）。无 CTest、SQL smoke、故障注入或性能运行证据。T01/T02 的旧结果不覆盖 T03/T04。

快照/重试日志的体积由文件描述改为清单描述；prepare/rebase 不展开 v2 的旧数据文件，seal 与扫描仍为全量枚举。未实现清单合并、统计裁剪、缓存、Schema/分区演进、远程存储、历史 GC、多表事务或 HA。代码作为独立本地提交保存，未推送、未合并 main；后续验证先聚焦 internal_transaction、internal_tables、pg_internal。
