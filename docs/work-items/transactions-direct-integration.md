# 内部事务与 Worker 直接输出 main 集成

日期：2026-10-23。main `0708f85`、内部事务分支 `97ded08`、Worker 分支 `d5afbbf`，共同基线 `265e17d`。保留完整提交边界，分别合入 `dfa51c3`、`17e641e`；不 push，两个源分支引用保留。本轮未执行源工作树清理；收尾检查时两个给定源目录已不存在，git worktree list 仅列出主目录，因此不声称源目录仍在。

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

首次聚焦复验 4/4 通过（72.30 秒）。主构建完整首轮 64/68，611.34 秒；独立元信息服务 2/2，2.81 秒。原始 main.log/final.xml 和 metadata.log 保留，不以复验覆盖。

完整首轮暴露四项：

- typed_execution 是真实产品缺陷：Single 输出每任务一个文件，但 buckets 表示整个输出布局，允许非零 partition；写出器误要求 buckets=1。现与 TaskSpec 协议一致，保留 buckets/partition 范围、Single 无 key 和 Hash partition=0 校验。
- consumption 的确定性测试 Worker 缺少新摘要 RPC；补齐选中 manifest 身份、实际文件长度及摘要响应，保留原取消/发布/失败闸门。
- typed_recovery 仍要求 Master mirror；改为同 Worker 核对复用、重启后保留旧文件的 incarnation 围栏、删除旧文件后 lineage 修复及原始预算拒绝，继续真实 SIGKILL 和双向数据比较。
- hudi_distributed 把重试固定为 attempt-1；无 mirror 时可先遇到丢失上游的 FetchFailed，再以 attempt-2 成功。改为验证恰好两个唯一选中任务、故障任务选择更新且预算内的 Attempt、原 Attempt 未选中、无关任务仍 attempt-0；原生 oracle、拒绝文件清理和孤儿围栏全部保留。

修复后聚焦 5/6 通过（77.27 秒）：typed_execution 在布局修正后继续遇到删除旧 Master mirror 的测试步骤，改为明确断言 mirror 不存在，继续真实删除 Worker 文件及验证上游补算，单项 1/1（4.09 秒）通过。因真实通用写出器变更，再对修复后制品完整验收；这是失败触发的必要重验。原始日志 `runs/transactions-direct-integration/`。历史 T01/T02 与 S03/S04 记录只属于对应源提交；本次运行补足此前未运行的 T03—T05/S05/失效处理，不能将历史结果替代本次组合验收。

同机共享目录、本地无分区单表，未扩展跨表/多语句事务、Linux、物理多机、HA 或远程内部存储。测试运行事实和功能限制分别记录。

## 最终验收

修复后源码提交 `60d29bc`（在最终验收过程中提交，内容与验收启动时一致）：主构建完整 **68/68 通过，653.46 秒**，见 `runs/transactions-direct-integration/main-repaired.log` 和 `final-repaired.xml`。独立元信息服务 **2/2 通过，2.81 秒**，见 `metadata.log`；其源码和制品未受后续通用写出器/测试修复影响，复用本轮该套完整记录，不重复运行。

依赖预检、全目标编译及模块边界检查通过（197 个源码/头文件）；68 项注册齐全，包含 Hudi COW/分布式、S3、PG resident/internal、metadata、console 及拆分网络矩阵。最终启动前/结束后核对 342 项源码及关键制品 SHA-256，无漂移，见 `artifact-source-manifest-repaired.json`、`artifact-stability.json`。首次失败、聚焦复验和最终通过均保留独立日志。

`97ded08`、`d5afbbf` 均为最终 main 祖先，原始提交历史完整。本轮末端只补交付文档，不改变验收制品，也不再次运行已覆盖检查。验证平台为 macOS ARM64 回环多进程；不代表 Linux、物理多机、性能容量或完整 Spark 兼容。
