# 历史私有 PG 编译路径退役审计

日期：2026-10-28；基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`。用户通过侧聊纠正方向：正式 resident PG 已承接前端，历史私有 PG/debug 编译路径及其专用测试应移除；保留并迁移有价值的后端覆盖。本记录保留分阶段审计，并在文末记录最终退役实现与验收。当前状态以文末结论为准。

## 初始状态与撤回

检查本 worktree 进程，无仍在运行的本轮测试或私有 Planner。源文件未提交。已撤回新增 internal_tables/file_tables/hudi_cow wrapper 前缀；原始日志和被撤回补丁保留在 runs/table-planner-speed。上一项正常 resident 来源绑定优化保留，与私有编译路径无关。未删除原有测试、依赖、数据、主目录构建或其他进程。

## 两条路径

- 正式路径：src/frontend/sql.cpp::bind_sql 使用 CSPARK_FRONTEND_DSN，经 libpq 调用 resident PG 的 cspark_compile，并核对来源 Schema/固定快照。正常客户端直接通过 resident PG Portal 查询。两者保留。
- 历史路径：同一函数在 CSPARK_PRIVATE_PG_DEBUG=1 时调用 private_sql.cpp::bind_sql_private_for_debug，启动 tools/pg_frontend/query.py，经 Python Planner 自建 PG 和手工适配。test_network_planner.py 只是这条旧路径的准备复用层。

环境变量分支、私有实现、构建宏、Python 驱动与其专用测试必须在消费者迁移后一起清理，不能只删 wrapper 或只取消注册来让旧调用者失效。

## 消费者与处理方向

| 消费者 | 已检查入口 | 迁移/删除边界 |
|---|---|---|
| 专用 session 测试 | test_network_planner_session.py、pg_private_session | 随旧路径一起删除，不作为正式 PG 的隔离证据 |
| C++ frontend 测试 | tests/frontend/frontend_test.cpp | SQL/绑定断言走 resident；关系优化/属性断言改直接 owned plan；逐项确认已有专项等价性后去重 |
| C++ 网络综合 | tests/master/network_test.cpp 中 bind_sql/compile_sql | 调度、Shuffle、恢复、输出生命周期用直接计划保留；SQL 语义检查迁 resident 或有等价断言后去重 |
| C++ scan 测试 | tests/table/scan_test.cpp | 文件/快照、分区、故障和类型约束继续由直接计划观察，SQL 兼容留 resident |
| 表/元信息脚本 | test_internal_tables.py、test_open_tables.py、test_metadata_loop.py、test_external_catalog.py | 原事务/快照/丢失响应/恢复断言保留；SQL E2E 走 resident，底层事务检查改直接计划；不可只删除全包 |
| 独立 Python Planner 场景 | test_pg_bound_plan.py、test_pg_relational.py、test_pg_aggregation.py、test_catalog_frontend.py | 审计每条断言与正式专项，迁移未覆盖的真实交接后删除手工编译依赖 |
| CLI 调用者 | main.cpp、cluster.cpp、metadata_execution.cpp、internal_execution.cpp、open_table_execution.cpp、sql_execution.cpp | 区分正常 resident compile-only 与旧 sql-compat 回调，清除 debug 分支，不顺带取消正常 CLI/固定来源校验 |
| 控制台 bootstrap | test_console_resident.py 中 debug 环境 | 迁移其 seed 准备；正式 console 测试原有 resident 隔离继续保留 |

直接计划可沿现有 BoundPlan → lower_bound_plan → ExecutionPlan 交接构建，不引入另一种 SQL parser 或新的状态权威。具体采用哪些公共入口、哪些 CLI 需要既有计划输入扩展，尚需按消费者实现逐项确定；本次未改公共契约。

## 已实施切片：扫描测试

`iceberg_scan`、`s3_scan` 已完成直接计划迁移，移除 wrapper 和 private debug，scan_test 去掉 frontend/CLI 链接。两项 2/2 通过，总计 9.70 秒。原扫描/固定快照/数据与故障断言保留，CLI 改用已有 bound-plan 交接；不再将这两项视为 SQL 编译兼容性证据。[切片记录](scan-direct-plan-2026-10-28.md)记录实际制品与未验证边界。其他消费者仍待迁移，私有编译器及其专用测试尚未删除。

## 已实施切片：Hudi COW 与普通文件表

`file_tables`、`hudi_cow` 已通过新增的 CLI `--native-query` 输入，使用测试专用原生 fixture 显式生成计划，不再开启 private debug 或启动 PG。原生 Hudi/Spark 互操作和真实进程故障检查保留。Hudi 最终通过（70.33 秒），普通文件表及新增输入错误边界通过；首次 nullability fixture 错误、修正与证据复用范围见[Hudi 切片记录](hudi-direct-plan-2026-10-28.md)。后续已对 hudi_cow 七次 Spark oracle 复用单项专用 JVM，最终 47.74 秒（同记录保留完整验证及单次测量边界）；hudi_distributed 后续也完成四次 Spark read 复用，最终 34.78 秒；内部表迁移见下文，其他私有编译消费者仍待处理。

## 已实施切片：内部表

internal_tables 已通过 internal-sql --native-query 及独立原生 fixture，分别固定真实 Catalog 历史/当前快照与写入 Parquet 来源。旧计划不能静默刷新为当前快照的拒绝检查和原有未知提交、重启、SIGKILL、回收场景通过，单项 4.16 秒；不启动 PG。见[内部表迁移记录](internal-direct-plan-2026-10-28.md)。

## 已实施切片：旧测试取舍

旧 frontend 中的后端契约迁为 planning_contracts，删除私有编译限制/固定导出版本断言并去重已有 bound_plan 聚合检查，不启动 PG。网络删除 11 条旧编译限制/非实际 SQL 检查；四组 Python 删除 15 条旧 SQL 特性必须拒绝的断言，独立的快照/来源/错误边界仍保留。七个选定入口最终分别通过，首次 DuckDB Python fixture API 不兼容已修正；详见[取舍审计](legacy-test-retention-2026-10-28.md)。network_cluster 和四组 Python 的正向 fixture 仍依赖旧编译器，尚未完成整个退役，当时 pg_private_session 为残余 wrapper 提供隔离保护；后续网络迁移完成后，wrapper 和该专用测试均已删除。

## 已实施切片：network_cluster

网络固定执行场景全部迁为直接 owned 计划，CLI 使用 --native-query；移除 entry/frontend 链接和 private debug，最终 network_cluster 14.03 秒通过。SQL 注释/别名、解析/绑定错误和错误后恢复单独交给正式 resident 入口 pg_network_frontend（3.53 秒通过）。原 wrapper 已无实际消费者，连同 pg_private_session 专用测试及 socket 转发分支删除。单来源格式和 Join qualifier 两个 fixture 错误及重验边界见[网络迁移记录](network-direct-plan-2026-10-28.md)。剩余四组 Python、metadata/console 的 standalone Planner/legacy 调用仍待迁移。

## 当时待实施与验证（历史清单）

1. 为后端测试建立直接计划 fixture，逐项迁移上述覆盖；不能仅根据测试名认定重复。
2. 将有价值的 SQL 端到端场景迁正式 resident 前端，并核对原错误、NULL/重复、权限、固定来源和恢复观察点。
3. 删除无剩余消费者的私有运行实现、Python 编译器/适配器、wrapper、专用入口和构建配置；更新设计/模块/部署/测试的当前说明，历史证据保留。
4. 分片运行改变的实际入口。整合后按最终变化的共享交接分析选验收集合；尚未确定或宣称当前全部通过。

初次仅审计、撤回自己的新 wrapper 修改与保存证据；后续完成上述扫描切片。尚未删除私有实现，尚未完成全部覆盖映射或迁移。无法通过当前工具读取侧聊原话（ephemeral thread 不支持 turns/list）；方向来自侧聊转发，未据此改核心运行契约。


## 分阶段工作优先顺序（历史复核）

1. **hudi_distributed 的 Spark oracle（已完成）**：迁移前正常、两个故障阶段及提交未知确认共四次独立 Spark read，可复用已验的 OracleSession；独立 native writer、Worker SIGKILL、orphan fence、回滚和旧 epoch 拒绝必须保持。该项没有 SQL 编译调用，顺便清理无效 private debug 标志，不把它说成私有 PG 迁移。已完成四请求复用，实际入口通过，34.78 秒；不是受控收益对照。
2. **internal_tables 的直接计划输入（已完成）**：原 internal-sql 测试依赖 bind_sql(debug)，现已改为直接计划，实际入口通过，4.16 秒。迁移要保留 Catalog revision、读取的 SourceSnapshot 及真实丢失响应/重启/SIGKILL，不能复制一个永远无 snapshot 的静态 Hudi fixture；src/table/internal.cpp 将 ref revision/metadata 和 snapshot revision 固定到来源。写入外部 Parquet 和历史读取的计划来源不同，需分别处理。
3. **network_cluster（已完成）**：原 bind_sql/compile_sql 和循环 SQL 准备已改为显式 owned 计划；SQL oracle 比较保留。先迁后端传输/结果/分区/恢复的具名场景，再把原 SQL 兼容检查逐项映射至 resident；不机械删除整个大包。已有 wrapper 已消除大量重复 PG 准备，因此不能承诺按调用次数线性节省。
4. **frontend 与四组 Python Planner 测试、metadata/console seed（部分完成）**：原 frontend 已改为无 PG 的 planning_contracts，过时拒绝断言已清理；其余迁移仍需区分解析/绑定、owned-plan 优化属性、Catalog 固定来源交接，分别迁 resident、直接计划或依据等价断言去重。仍有未匹配断言，不能先删除文件。
5. **彻底删除历史分支**：最后才移除 private_sql、Python 编译适配、wrapper、pg_private_session 及 debug 构建/环境注册；默认 resident compile-only 及正常 PG oracle 保留。
6. **再看 resident 长项和资源并发**：先按成功制品采集正文/准备/恢复成本；历史 pg_resident 61～172 秒不代表本制品。现有证据不足以承诺全量耗时或直接放开 -j/RUN_SERIAL。重复准备与过时路径清理完成后再单独评估隔离和资源限制。

初次剩余工作复核未运行测试体；后续已完成上方标记的两项。其余未标完成的项目仍为待实施优先级，不是收益承诺。现有未提交工作保留。


## 最终批次：消费者迁移与私有编译器删除

最终源码仍为本 worktree 的未提交修改，未 push。正常 resident PG 17.4、Portal、权限、原生 oracle 和生产 compile-only libpq 客户端均保留。`bind_sql` 删除 debug 分支；`private_sql.cpp/.hpp`、`tools/pg_frontend/` 下旧编译器/导出器/适配器、专用 wrapper/session 测试、构建宏和 CTest 的全局 debug 注入删除。现存同名 `scripts/pg_frontend.py` 是正式部署工具，未删除。旧依赖安装、历史日志、其他 worktree 和数据保留。

### 覆盖交接

| 原入口 | 当前入口与保留观察点 |
|---|---|
| pg_bound_plan | bound_plan_contracts；8 个 DuckDB bag/type 场景、真实 Catalog revision/UUID/metadata/snapshot 固定、head 推进后原读取、坏版本/语义/字段拒绝 |
| pg_relational | relational_contracts；7 种 Join 计划分别 Shuffle/Broadcast，双来源旧 head 固定，字段/聚合契约；重复的直接 SQL 执行去重，非法 self Join HAVING 分组检查迁 pg_network_frontend |
| pg_aggregation | aggregation_contracts；14 个分组/全局/隐藏 HAVING/NULL/空结果场景，1/4 分区、DuckDB 双向 EXCEPT ALL、SUM/COUNT 输出类型，内外来源旧/新 head 与非连续 ID；非法 owned 聚合计划验证保留 |
| catalog_frontend | catalog_contracts；独立内外 Catalog、空快照、NULL/重复/字段重排、UUID/snapshot 错配、无 fallback/外部导入，以及 CLI 保留来源证据 |
| metadata_loop、console_resident | 仅底层事务查询和 seed 改固定计划；metadata_loop 末尾真实 resident 编译写入、console 的正式 PG 查询、权限/隔离/取消等观察点保留 |
| cluster_service | 原 C++ fake compiler 的调度/故障场景保留；最后三项真实 Worker 并发执行用 owned plan，20,000 行、两文件、NULL、Join 和原查询 oracle 保留；删除旧私有编译器必须拒绝 LEFT JOIN 的限制断言 |
| S3/HDFS 集成 | 原生 catalog-export 固定来源，HDFS 空表 COUNT 用具名计划；数据、短读、取消、引用回填等断言不变；可选真实环境脚本同步迁移，但本机未执行真实远端部署 |

新增 fixture 只按具名形状调用现有公共计划 API，不包含 SQL parser、自动 SQL 改写或另一套元信息权威。`tools/catalog.py` 只保留目录解析，接受显式 `--native-query`；不再提供旧 `--sql/--deps` 编译入口。只属于旧 exporter 的格式版本、PG nullable introspection、私有会话关闭和不支持 SQL 限制断言随编译器删除，不用这些断言约束正式 frontend。

CLI `metadata-sql --native-query` 与 `--sql` 互斥，沿原 acquire/release 和原生 lowering 校验；cluster-submit/cluster-sql 的显式计划通过已有 SubmitPlan 协议提交，要求 `--principal`，并由 coordinator 已有 frontend-role 授权。未改变源状态权威、提交、恢复或执行语义。检查了现有 `bound_plan` 编解码/验证、source_binding、MetadataClient acquire/release、metadata execution 和 cluster submit_plan 调用链；本批没有迁入新上游机制。先前 Spark session 复用的固定版本源码证据和未检查 upstream tests 的边界仍见 [Hudi 记录](hudi-direct-plan-2026-10-28.md)。

Hudi 与 file_tables 共享的普通文件读写、覆盖拒绝、参数互斥及 stale Schema 前置段由 file_tables 单独拥有；Hudi 保留全部专有 native writer/oracle、receipt、历史读取、故障和回滚检查，不减少其数据或等待上限。

### 实际验收与限制

代码/文档/依赖预检后集中选择 9 项受影响验收。构建成功，模块边界检查通过（228 个源/头文件），Python AST 和 diff 检查通过。注册预览无旧私有 session 入口或 debug 注入。

| 最终有效证据 | 秒 |
|---|---:|
| metadata_loop | 7.09 |
| console_resident | 4.31 |
| file_tables | 0.74 |
| hudi_cow | 48.35 |
| cluster_service | 10.38 |
| aggregation_contracts | 5.48 |
| catalog_contracts | 3.69 |
| s3_table_write | 32.02 |
| hdfs_bridge（修复后） | 7.76 |

首次集中验收 8/9，通过项不重复。HDFS 非空阶段遗漏一处旧 SQL 参数替换，误将 SQL 字符串解释为计划路径；这是测试迁移错误，修复为当前 Catalog 固定计划后只重验 HDFS，通过。最终有效集合 9/9；原始失败日志保留，不能将首次总耗时 117.76 秒当作最终完整单次绿灯。

同轮较早 bound_plan_contracts 4.14 秒、relational_contracts 4.32 秒及带新增 grouping 检查的 pg_network_frontend 3.48 秒通过。它们的固定输入/执行机制未被本批删除的私有分支影响，复用该证据，不因重建重复执行。no-dsn 负例额外确认：设置旧 debug=1 仍在缺少 DSN 时立即拒绝，无私有回退；正常真实 DSN 路径由 metadata_loop 的 resident-append 覆盖。

证据在 `runs/private-retirement-final/`（集中 acceptance、HDFS 修复子集、注册、构建、module-boundaries、no-dsn）及 `runs/bound-plan-contracts/`、`runs/relational-contracts/`。这些是本机本地/回环证据，不是全仓、Linux、真实 S3/HDFS 或完整 SQL 兼容性验收。hudi_distributed 的 session helper/Java 及数据/故障路径本批未变，复用前一轮 34.78 秒证据。

收益是消除旧私有 PG 准备和维护成本，不承诺每项严格变快：bound_plan_contracts 本次 4.14 秒，高于前一次 3.43 秒单样本。Hudi session 复用前后记录约 70.33→47.74 秒，本次 48.35 秒；缺少受控全仓基线，不能报告全套提速百分比。

## 收尾决定

用户于 2026-10-28 授权全部提交。本轮测试优化按已约定范围收尾：旧私有编译路径退役、有效后端覆盖迁移、重复准备去除与 Hudi oracle 进程复用均已完成，受影响验收已有有效通过证据。不因提交重复运行测试。后续若需进一步优化，应先测量新的耗时分布后另行确定范围；全仓提速百分比、真实远端环境及跨平台验证不作为本轮已完成结果。
