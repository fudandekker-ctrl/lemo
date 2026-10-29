# 原生计划与自适应分区

整体目标及尚未完成的默认切换/旧链退出见[迁移清单](native-planning-completion.md)。本批实现不代表整体迁移完成。

## 实现范围

- Worker 注册与固定端点初始化保存已有 inventory 的 Task 协议能力。每次资源预留前过滤不兼容节点，未知能力不接原生任务；最终提交仍校验。成员替换保留 incarnation 隔离。没有新增协议或资源权威。
- 入口注入 metadata-only Inspector：在固定 DuckDB 中严格恢复实际图，识别双来源普通 Inner Hash Join，左右仅允许 row-local Project/Filter。缺失文件不影响元信息检查，不执行业务 SQL。
- 原生终端 Join 复用现有选中物化证明、同桶合并算法与广播阈值。广播只更改现有 scope/角色，保留 payload；probe 每块一次，build 读取原 Hash 父节点全部选中块。父 Exchange、Manifest、Attempt 和 generation 不改。
- 无兼容 Worker 时跳过广播，保留 Hash/coalesce 资格。检查使用已有成员快照，无 AQE 持锁网络查询；后续成员变化仍受逐任务资格过滤。
- Inspector 贯通候选及 canonical 重算。活跃查询仍使用现有内存 AdaptivePlanState；历史 reader 不成为 master 重启恢复能力。

本批仅终端普通 Inner Join；skew、下游窄链、聚合/窗口/切片/特殊闭合域不在本批资格内。显式 Shuffle 禁止自适应广播。广播仍为每 Task 的 DuckDB 哈希表，不共享 Spark HashedRelation。

## 开源对照

固定 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）已由分工审阅：

- `core/.../TaskSchedulerImpl.scala::resourceOfferSingleTaskSet` 与 `TaskSetManager.scala::resourceOffer`：资格检查先于任务启动和资源扣减。保留本项目资源账本与注册方式。
- `sql/core/.../adaptive/CoalesceShufflePartitions.scala`、`ShufflePartitionsUtilSuite`：共同分区组、相同桶集、空桶和无收益处理。
- `QueryStageExec.scala`、`AdaptiveQueryExecSuite`：已物化输出统计后优化；广播转换、空分区、稀疏策略和避免额外 Shuffle。
- `OptimizeSkewedJoin.scala`及对应测试已用于下一批审计，本批不声称迁移 skew。

DuckDB 固定2.0.0的已有严格图恢复接口用于实际节点/键/来源核验，未引入第二份关系优化器。与 Spark 的实现语言、进程布局和哈希表共享方式保留既定差异。

## 验证

本批聚焦证据（同一工作树、固定依赖，只读复用 DuckDB/PG）：

- `20261029T220012Z-f618a0d7`：`native_adaptive`通过，含同payload、宽键、全局/外连接/计算键不适用及损坏拒绝；无业务文件存在。
- `20261029T220150Z-8e9412d0`：本批构建/注册准备通过。
- `20261029T220214Z-8bf2142d`：`master_control`、`cluster_registry`、`task_protocol`、`dataset`、`native_adaptive_network`、`native_join_network`、`module_boundaries`及文档检查全部通过。网络用5桶、重复文件、重复键/NULL，对照AQE关闭、规则关闭、合并及广播；检查结果bag、任务数和实际安装诊断。master单元覆盖canonical live/历史reader、无Inspector/污染payload/零generation拒绝。

- `20261029T220238Z-25928db2`：CLI制品构建/注册通过；`20261029T220259Z-0b081004`：`native_join_cli`及最终文档检查通过，确认入口注入不破坏显式Join策略。

中间 CMake 注册早于新测试文件落盘导致一次 preparation 失败；第一次联合构建发现测试把输出端口误读为Stage字段，已修为既有Exchange检查并重建通过。这些不是产品场景测试通过证据。

尚无真实多机/容量结论；真实旧版本Worker集群尚未运行，混合协议当前依据资格过滤及能力快照单元。历史reader验证不表示master重启恢复能力。
