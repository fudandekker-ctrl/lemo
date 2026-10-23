# 内部事务与 Worker 直接输出 main 集成

日期：2026-10-23。main `0708f85`、内部事务分支 `97ded08`、Worker 分支 `d5afbbf`，共同基线 `265e17d`。保留完整提交边界，分别合入 `dfa51c3`、`17e641e`；不 push，源工作树保留。

## 合并与必要协调

- 保留 main 的元信息目录、资源在线配置、DAG/Coordinator/Backend 职责、取消/发布终态、测试标签/拆分和私有 PG 复用。内部事务/PG/引用组与 Worker 直接写出/统一跟踪/直传/失效按来源提交集成。
- StageOutputTracker 只保留围栏至 DAG 事件的 pending 和诊断适配；有效输出唯一存于 OutputTracker，ShuffleManager 提供布局/生命周期。DAG 决定所需依赖和阶段状态；选中下游不因已消费上游丢失而失效。最终输出单独拉取到 final-input，保留校验及表提交交接，无中间 Master mirror。
- Worker metadata 命令改为 20：18 已由通用 transport 进程信息占用，19 保留资源配置。保留 Backend close_query 的身份围栏与确认责任。所有参与者需同版本升级，不提供混合旧 Worker 兼容承诺。
- 读取沿用 main 的取消接受/失败/发布终态；写入在物理 handoff 完成但 native publication 未接纳前可以阻止提交，publication 后不得承诺回滚。Coordinator 仅允许显式 before_table_commit 查询成功本地 handoff 状态，不改写已发布 handoff 或失败终态。QueryService 在锁下接纳 publication，锁外调用内部 transaction；提交回执 operation/table 严格匹配，revision 允许确定冲突 append 后大于原固定基准。
- 物理表输出、内部 manifest、Catalog 引用组及恢复日志保留原格式/兼容边界。元信息服务的内部 Iceberg 提供者和新的自有内部 Parquet transaction 是不同路径，不宣称已统一其 SQL 入口。

## 环境预检

PG 17.4 在主目录 `.deps/pg-internal` 从固定原包及 INSERT Portal patch 独立构建；不覆盖现有 `.deps/pg-portal` 或正在运行的控制台。主构建显式选新 deps，固定 DuckDB 1.4.3/SQLite/Python 沿用。独立 C++23 metadata 服务按当前源码重建；JDK17 Hudi bridge/oracle 及测试专用 Iceberg metadata oracle 在主目录重新准备，避免漏注册可选测试。动态库仍有既有 macOS 13.6/13.0 deployment 链接告警，不据此宣称 Linux 或多机验证。

## 开发阶段发现

首次主构建发现新增测试 SelectedLossBackend 未实现 main 的 close_query 接口，补齐测试 Backend 后构建通过；属于组合编译问题，不是 bootstrap。

第一组聚焦 5 项仅 catalog_gc 通过：master_control 因 completed 下游的上游失效被 lifecycle 再检查拦截；internal_transaction 因 macOS /var 与 /private/var 路径字符串比较失败，持久回执已确认同一 retry-1 与 revision=10；pg_internal 和 network_cluster 遭遇 RPC 18 被 transport process-info 截获。保留 focused.log 原始结果。分别保留 begin 的依赖检查、完成按有效选中输出接受；将测试根目录 canonical；摘要 RPC 改为 20。未降低断言、数据规模或超时。

聚焦复验及最终完整验收进行中；原始日志 `runs/transactions-direct-integration/`。历史 T01/T02 与 S03/S04 记录只属于对应源提交；不能覆盖此前未运行的 T03—T05/S05/失效处理，也不能代替本次组合验收。

同机共享目录、本地无分区单表，未扩展跨表/多语句事务、Linux、物理多机、HA 或远程内部存储。测试运行事实和功能限制分别记录。
