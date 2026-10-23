# E04 main 集成与测试耗时优化

日期：2026-10-23。main `348dc4c`，源 worktree `single-node-engine/cspark` 提交 `c52f46c`，基线 `265e17d`。保留历史合并为 `edd8632`，不 push，源 worktree 保留。

## 合并兼容与验证范围

只有 docs/development/README.md 文本冲突；保留 main 测试选择与拆分记录，加入 E04 交付。CMake 自动合并 worker_resources.cpp 构建项与 main 的 63 项测试标签/拆分；产品源码无冲突。`git diff c52f46c edd8632 -- src include` 为空，运行源码与 E04 已验证提交一致。main 后续不改变运行协议或资源逻辑；因此复用[分支全量记录](E04-validation.json)（54/55，软链接环境修复后 1/1），不把它声明为合并制品全量通过。

本次覆盖资源策略/在线配置、注册与容量更新、Executor/原生执行、任务/计划/结果协议、Worker/调度/恢复及真实 PG 接入；网络辅助比较函数所有调用均由完整 network_cluster 和专用 bound-plan/聚合/DAG 恢复入口覆盖。无关 Hudi/S3/HDFS/Iceberg 原生互操作、独立 Catalog 后端等复用源分支证据，不重复整仓库回归；相关范围不得仅因耗时省略。具体清单及结果见运行记录。

## 测试提速

更新测试规范与 AGENTS：满足相同已验证运行源码、仅已验证测试组织/文档差异时，合并可复用分支全量证据，验证实际受影响交接；运行冲突、新功能组合或影响不明仍全量。

verify/verify_join 采用 expected/actual MATERIALIZED CTE，各计算一次再双向 EXCEPT ALL。保留 bag、NULL、类型及所有恢复断言；不缓存跨调用结果，不删晚到结果前后检查，不改变计算量/故障时机/超时/并发。比较旧新 SQL 的相等、缺失、额外、重复/NULL 错误检测，并单独记录 oracle 微测量；不能由此推出全仓库性能提升。

## 验证

完成。Debug 构建通过、模块边界通过（171 源码/头）、差异及 Markdown 链接检查通过；CMake 注册 63 项，与 main 既有集合一致，未丢失 Hudi/metadata/console 可选测试或拆分入口。DuckDB 扩展目录为实际目录，未沿用源分支的软链接故障。

最终受影响集合一次验收：**38/38 通过，300.54 秒**。不是合并制品全仓库回归。源码 src/include 与 c52f46c 的差异为空，CMake/标签及网络测试源码、build/cspark/build/network_test 散列在验收期间不变。本轮没有测试失败或复验。

选择：21 core、10 integration、7 system；包括 worker_node、worker_local_plan、worker_resources、cluster_registry、Executor/native_plan、master 控制与集群服务、PG resident、任务/计划/结果协议、调度重试、两个专用网络计划入口、network_cluster、lifecycle、DAG 恢复、六种 Coordinator 恢复及 aggregation。确切名称见 `selection.json`；另外 25 项包括独立元信息/表格式/存储互操作及其他 frontend/console 检查，复用同运行源码的 E04 分支证据，不重跑独立 metadata。当前 E04 inventory v2 的旧 master 不兼容限制保持，不能推导混合版本滚动升级。

worker_resources 2.02 秒；network_cluster 192.50 秒；network_dag_recovery 1.78 秒；六种 resume 各 0.38～2.07 秒。全量耗时没有在本轮重新测量，不能将先前 1132.11 秒与本次范围验收 300.54 秒视为同测试集性能提升。网络综合项相对上轮 181.11 秒没有改善证据；未继续缩减故障计算量或超时。

辅助 SQL 检查：相等、缺失、额外、重复和 NULL 的双向差异数与旧写法一致。DuckDB 1.4.3、threads=2、300 万行 SUM(SIN) 的独立 oracle 小测，交替四轮中位数：旧 SQL 0.08649 秒，单次物化 0.04453 秒，约减少 48.5%；这是测试辅助 SQL 的局部测量，非引擎/整套测试性能结论。

原始记录位于 `runs/e04-integration/`：configure.log、build.log、registered.json、runtime-diff.txt、selection.json、selection.regex、manifest.json、oracle-check.log、acceptance.log、acceptance.xml。本轮仅文档收尾，不重复运行引擎验收。

macOS ARM64、本地/回环，不外推 Linux、物理多机或 CPU/RSS 硬隔离。源 worktree 保留，未 push。
