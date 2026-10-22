# 分布式 SQL 引擎实施记录

> 2026-10-22 前端统一说明：本文旧 SQL 能力/复现记录属于历史版本。当前单表 PG 主线明确拒绝 Join、DECIMAL 来源/算术和 INSERT SELECT；底层执行/存储能力保留。当前入口及依赖见 [frontend.md](frontend.md)。

后续统一架构、依赖顺序和独立分支任务以 [设计与协作入口](design/README.md) 为入口。本文件保留既有实施历史，不作为新任务的唯一任务描述。

## 原始原型目标与完成标准

完整目标：PostgreSQL parser + 自有绑定/类型/逻辑和物理计划 + DuckDB 局部执行；Spark 风格分区依赖、Stage/Task/Attempt/Exchange/Lineage；第三方持久存储、独立 Catalog、Iceberg 风格快照原子提交。各阶段需要代码、可运行示例、聚焦测试和最终范围匹配回归。阶段交付不代表全部目标完成。

## 阶段状态

当前目标与优化分工统一见[标准架构设计](design/README.md)。以下 A–E 及日期段落保留原型实施历史，其旧目标、后续步骤和测试数量不作为新任务指令，也不表示 AQE 已实现。

| 阶段 | 工作 | 当前证据/状态 |
|---|---|---|
| A | 固定 libpg_query、自有绑定/类型/计划 | 已实现；当前结构与语义边界见 frontend.md，frontend/network_cluster 等测试覆盖 |
| B | 独立 Catalog、固定快照、第三方直读 | 已实现；S3 模拟器及真实 MinIO 读写、真实 Hadoop 读取均有运行报告；不代表任意后端兼容 |
| C | Exchange、背压、取消、回收、Lineage | 已实现；网络测试与 macOS/Linux VM 崩溃恢复、镜像丢失重算有证据；物理主机故障未验证 |
| D | Iceberg append/overwrite、幂等、冲突、恢复与回收 | local/S3 和分布式 INSERT 已接通；真实 MinIO 不满足条件删除契约，默认拒绝回收，不能将读写成功视作回收验证通过 |
| E | HDFS、Broadcast、统计与性能 | HDFS 读、Broadcast/auto 和分项测量已实现；混合系统九轮结果对照通过。物理多机、容量和无重叠纯计算/存储成本未验证 |

2026-10-22 已完成原始五阶段目标的逐项验收，完整回归 19/19 通过；明确支持范围、实测证据和未验证部署边界见 [目标验收清单](goal-acceptance.md)。下方日期段落保留历史状态，早期测试数量和“下一步”不代表当前状态。

## A 阶段执行约定

- libpg_query 固定到 `17-6.1.0` 对应提交 `1c1a32ed2f4c7799830d50bf4cb159222aafec48`，校验源码归档摘要。
- 通过真正的 PostgreSQL AST 转换到自己的语义结构，删除手写 SQL 词法/语法解析；不得仅将 PG parser 当成前置语法检查。
- 用明确能力检查拒绝尚不支持的 AST 节点、子句及类型。不得解析后静默忽略 DISTINCT、LIMIT、窗口、CTE、集合操作等。
- 保留现有过滤、投影、全局/分组 SUM/COUNT 和等值 Join 的结果测试。新增长注释、引号标识符、别名、嵌套表达式、非法/不支持语法等 AST 转换测试。
- 先保持原执行器能够运行，再逐步替换固定 Schema/TaskOperation。PG 语法支持不等于 PostgreSQL 语义兼容。

## 后续设计约束

表文件与 Shuffle 文件分别管理。查询固定 Snapshot；Task retry 不改变读取版本。任务清单选择与表提交属于不同层次，只有表提交原子发布后才对读者可见。元信息服务持有表指针与提交记录，调度状态由执行层持有。先验证 S3，再适配 HDFS；所有性能与多机结论必须来自实测。

## 2026-10-21：PG parser 接入进展

- 固定归档 SHA-256：`1315eb938e465e4675e2fe489f05140bd81180dfabd484c15d7ef6e14e9f9120`，bootstrap 首次安装及重复执行成功。
- `src/frontend/sql.cpp` 通过 `pg_query_parse_protobuf` 和 protobuf-c 解码真实 PG AST；已移除手写 tokenizer/语法递归下降。RAII 释放解析结果，编译时限制 PG 版本。
- CMake 构建通过；聚焦 `network_cluster` 通过（16.91 秒），覆盖原有 SQL、两条新增 PG 语法查询、18 类以上不支持语义/语法拒绝以及既有网络故障恢复。
- 尚未运行本阶段最终完整回归：A 阶段仍需完成独立绑定表达式/类型/逻辑计划及固定 Schema 的逐步替换，完成后再做最终回归。
- 下一步：将 AST 转换与语义绑定/物理计划生成拆开，引入可表达列 ID、类型和空值性的 Schema；保留当前执行器作为迁移后端。B–E 阶段仍未完成，不能据本次测试宣称目标完成。

## 2026-10-21：结构化 Schema 与绑定表达式

- 删除 `RowSchema` 固定枚举；阶段输入输出使用具有列 ID/类型/nullable 的 `Schema`，Worker 检查复用同一结构定义。
- PG WHERE AST 现在绑定成自有 `BoundExpression` 再生成 SQL；列身份区分关系 ID/列 ID，比较和逻辑操作做类型检查。
- 构建通过；聚焦 `frontend`、`network_cluster` 2/2 通过（17.46 秒），包括实际 DuckDB NULL/引号列名验证、原有 SQL 对照及网络故障恢复。
- A 阶段仍未结束：TableCatalog 仍只有文件列表，固定任务操作仍限定两列 BIGINT。下一项为独立逻辑计划和带 Schema 的表目录，将 PG AST 绑定与物理计划生成分离。完整阶段回归留待 A 的剩余工作完成后运行。
- 详细边界见 `docs/frontend.md`；B–E 尚未完成。

## 2026-10-21：独立逻辑计划与带结构的表目录

- TableCatalog 的值改为 TableDefinition（文件列表 + Schema）。PG AST 的绑定产出自有 LogicalPlan，含关系定义副本、绑定投影、类型、过滤、Join、分组和输出结构；不保存 PG 指针。
- `bind_sql` 与 `lower_logical_plan` 分离；物理生成迁入 `src/plan/logical.cpp`。EXPLAIN 展示逻辑层再展示阶段图。绑定可识别其他表 Schema，旧物理后端仍明确拒绝非两列 BIGINT 结构，避免静默降级。
- 新增目录变更隔离、列 ID 保留、SUM/COUNT 类型与空值性、过期绑定、错误比较类型和物理能力拒绝测试；增加 SUM(user_id) 的网络结果对照。
- 构建成功，frontend/network_cluster 聚焦 2/2 通过（18.53 秒）；原有 SQL 与故障恢复仍通过。
- A 尚待：把 Schema 和局部输出约束带入任务协议，解除固定列名/操作的执行限制；随后完成本阶段一次完整回归。B–E 保持待实现。

## 2026-10-21：Schema 进入真实网络任务

- 增加 ScanProject 操作，TaskSpec/协议携带输入输出列 ID、名称、类型、精度标度和 nullable。旧任务格式保持不变，非法/空/重复 Schema 拒绝。
- Worker 对通用任务检查输入/输出结构和实际 NOT NULL 约束。单表 SQL 过滤/投影在 Worker 执行，每文件一个结果，不再为普通扫描制造取模 Shuffle。
- C++ 自定义表结构的 VARCHAR/BOOLEAN/DECIMAL/BIGINT 已通过真实网络查询；覆盖重复文件输入、重复行、类型违约、NULL 违约、协议往返与畸形结构。
- 构建成功；frontend/task_protocol/network_cluster 3/3 聚焦通过（19.88 秒），原有 SQL 与故障恢复仍通过。
- 下一项：CLI Schema 获取，以及聚合/Join 的通用结构与交换规则。A 尚未最终完成；B–E 未完成，本阶段完整回归仍待最终代码就绪后执行。

## 2026-10-21：CLI Parquet Schema 发现

- 新增 `discover_parquet_table`：逐个不同文件读取 Parquet 元信息，保留重复注册的袋语义，验证列名/顺序/类型一致，拒绝缺失文件和不支持类型。支持 BIGINT/VARCHAR/BOOLEAN/DECIMAL，nullable 保守为 true，ID 暂按列序分配。
- SQL/EXPLAIN CLI 均使用真实结构；EXPLAIN 仍不需 Worker、不创建查询目录，但现在会读取本地文件元信息。通用多类型扫描通过公开 CLI 完成并与 DuckDB 核对。
- 首次构建因 macOS mkdtemp 所需头文件缺失而失败；已修复。失败构建后运行到的旧二进制测试不计入证据。修复后的新二进制构建成功，frontend/network_cluster 2/2 通过（18.52 秒）。
- 下一项仍是通用聚合/Join 片段和 Exchange。A 尚未最终完成，B–E 未完成；没有用本次聚焦验证代替阶段最终完整回归。

## 2026-10-21：通用聚合与带类型 Hash Shuffle

- 新增 HashProject 操作，显式 Schema 与 partition_key 在任务协议中传输，输出所有分区。规则 `duckdb_hash_1_4_3` 使用同版本 DuckDB Hash，Worker 版本不符拒绝执行，未知规则或缺失键拒绝解析/提交。
- SQL 聚合不再要求 user_id/amount：支持任意受支持单列分组，任意 BIGINT SUM 参数、任意类型 COUNT 参数；局部值用 DECIMAL(38,0)，下游直接生成声明输出结构。空输入全局 COUNT/SUM 语义保留。
- 新增 VARCHAR/BOOLEAN/DECIMAL 分组和 NULL/重复文件/空过滤输入在 1、4 分区下的网络核对，公开 CLI 的自定义字符串分组通过。
- 构建通过，frontend/task_protocol/network_cluster 3/3 聚焦通过（22.32 秒）；随后新增 Hash 协议负例，frontend 再通过（0.42 秒）。后一次仅新增测试与注释，未重复网络验证。
- 下一项为双输入通用 Join 片段；完成后审计 A 并做最终范围完整回归。整体目标与 B–E 阶段仍未完成。

## 2026-10-21：通用双输入 Join 与 A 阶段回归

- JoinProject 携带左右独立 Schema，协议、计划边校验、网络下发、Worker 输入及输出检查贯通。SQL 连接按实际同类型键生成左右两个 HashProject，再在分区内执行 Join/过滤/投影；删除固定 user_id/amount 的 SQL lowering 分支，旧 API 保留。
- 新增 VARCHAR、BOOLEAN、DECIMAL 键、反向 ON、不同列名/宽度、NULL、重复输入与空过滤结果在 1、4 分区下的双向 EXCEPT ALL 对照；验证右 Schema 协议保留、缺失结构和错误边结构拒绝。
- 构建成功；聚焦 frontend/task_protocol/network_cluster 3/3（25.35 秒）。代码及文档就绪后运行一次阶段完整回归，frontend/executor/task_protocol/scheduler_retry/network_cluster/aggregation 6/6 通过（26.11 秒）。
- A 基线审计：固定 PG parser 与真实 AST 转换、自有列绑定/类型/表达式/逻辑和物理计划、原有 SQL 能力保留、固定 Schema 在 SQL 路径移除、明确拒绝不支持语义均有代码与测试证据；CLI 示例见 docs/sql.md。仍只支持文档列明的单 SELECT scope，不宣称 PG/Spark 全兼容。
- 下一阶段为 B：实现独立 Catalog 与固定快照的扫描契约，再接入 S3 Worker 直读。B–E 尚未实现，多机与性能未验证，整体 Goal 保持 active。

## 2026-10-21：Catalog 持久化核心

- 新增 CatalogStore，以 SQLite 本地事务保存表稳定身份、当前元信息 URI、历史 Schema 和提交记录。条件更新、精确幂等重试、提交结果查询和历史版本读取已实现；Catalog 修订号与 Iceberg snapshot ID 分开。
- 构建成功（SQLite 3.39.5）；catalog 聚焦测试 1/1 通过（0.86 秒），覆盖两个独立连接竞争同一版本、冲突回滚、旧请求重试不回退指针、全新子进程重新打开并提交。
- 本轮仅交付独立服务的后端，未接入 SQL 或网络端点；未验证进程崩溃中断/断电，也未实现 Iceberg 元信息解析或 Schema 演进验证。详细契约与限制见 docs/catalog.md。
- B 继续推进服务和扫描契约，随后 S3 Worker 直读。阶段完整回归待 B 最终代码及环境就绪后进行；整体目标保持 active。

## 2026-10-21：独立 Catalog 服务

- 增加 CatalogClient 与版本化内部协议，复用 CSP1 TCP 有界服务线程池。公开 catalog-serve 命令启动独立元信息进程，可指定固定端口或自动端口。Catalog 服务与 Worker 运行职责独立。
- commit/load/committed 经网络调用；冲突保持 CatalogConflict，传输错误不自动认定提交失败，支持按请求 ID 查询及精确重放。协议拒绝版本、整数、Schema 与尾部字段错误。
- 构建成功；catalog_service/catalog/network_cluster 聚焦 3/3 通过（25.67 秒）。独立服务测试在成功提交后 SIGKILL，再以同一数据库重启，验证历史修订、当前指针与提交结果。未验证事务中间崩溃或响应丢失。
- CLI 示例与协议边界更新至 docs/catalog.md。仍为内部可信网络协议，尚非 Iceberg REST、无认证/TLS；表格式校验、查询快照集成和 S3 直读继续待实现。本轮未重复阶段完整回归，B 尚未交付完成。

## 2026-10-21：真实 Iceberg 扫描与固定查询快照

- 新增 FileIO/TableFormat/ScanPlanner 接口及本地 Iceberg v2 适配。CatalogSnapshot 固定后解析元信息字节与 snapshot ID，读取 Avro manifest 并选择活跃 Parquet 文件；验证表 UUID、Catalog Schema、物理列与 Parquet field ID。拒绝 delete files、列映射和无数据文件快照等未支持语义。
- 自有绑定持有快照和文件列表副本，ExecutionPlan/plan.txt 保存 source_snapshot；SQL CLI 可通过 --catalog/--catalog-table/--extensions 读取真实表。执行及重用旧计划不重新解析 latest。数据仍由 Coordinator 转发，源对象不可变及旧文件保留是前提，不宣称 S3 直读或完整快照回收。
- 固定 DuckDB v1.4.3 的 Iceberg 1c0c4c60/httpfs 9c7d349 扩展；bootstrap 校验压缩归档 SHA-256，当前覆盖 macOS arm64。下载预检中 urllib 返回 403，curl 下载成功并固定摘要；测试依赖安装较慢，最终成功，未计为测试失败。
- 使用 PyIceberg 0.10.0、pyiceberg-core 0.6.0、PyArrow 26.0.0 生成真实两个追加快照和一个覆盖快照。Catalog 前进后旧计划/重用计划读取4行、新计划/CLI读取5行；覆盖快照读取1行且排除删除文件。双向 EXCEPT ALL 与单机 iceberg_scan 对照保留 NULL 和重复行，并验证 UUID/字段 ID 错误拒绝。覆盖由测试生成器完成，cspark 写入尚未实现。
- 构建通过；初始 iceberg_scan 通过（2.98 秒），新增覆盖快照用例后，最终 iceberg_scan/catalog_service/frontend/network_cluster 聚焦4/4通过（25.14 秒）。B 未结束，因此未运行阶段完整回归。
- Iceberg 适配取舍、安装、可运行测试与限制见 docs/scan-planning.md。下一步推进对象存储 FileIO、远程扫描引用和 Worker S3 直读；整体目标保持 active。

## 2026-10-21：S3 Worker 直接读取

- 新增 S3FileIO 和进程本地 S3 配置。真实 Iceberg 元信息/Avro/Parquet 可位于 S3；规划器检查页脚，Worker 直接读对象。PlanInput/TaskInput 显式区分文件、对象和生产分区，URI 不经 filesystem 规范化。含对象的网络封装升级为 v2，纯文件保持 v1；凭据/端点不进入协议。
- Coordinator 不导出对象源文件，Worker 跳过源下载；任务重试保留原对象引用。仍以不可变对象及旧文件保留为前提，未实现 ETag/versionId 条件读取和凭据自动刷新。
- Docker daemon 不可用，使用 Moto 5.1.15 的独立 HTTP S3 API 模拟服务，PyIceberg 在桶中创建真实表文件；引擎运行在独立 Worker 进程。测试确认执行任务仅携带 URI 且输入传输目录为空，旧/新/覆盖快照和公开 CLI 正确；聚合、Join 通过 Shuffle 后与单机 Iceberg 双向 EXCEPT ALL 一致；对象缺失不发布结果。
- 迭代中修复 scan.hpp 缺少类型声明导致的构建失败，以及绑定器仍仅检查本地 files 导致的 S3 功能失败；修复后构建与 S3 端到端通过。最终聚焦 s3_scan/iceberg_scan/frontend/task_protocol/network_cluster 5/5通过（31.90 秒）。
- 安装、配置、协议和未验证项见 docs/s3.md。没有真实 AWS/MinIO、多机或性能验证；S3 读取中 Worker 崩溃重试尚未专项验证。下一项为空快照和 S3 故障验证，之后进行 B 阶段完整回归；整体目标保持 active。

## 2026-10-21：空快照、S3 读中故障与 B 阶段回归

- 已知空表使用显式 empty_source 标记，与缺失输入区分。空源任务只携带 Schema，在 Worker 构造零行视图，无需制造/传输空 Parquet。新建无快照表以内部 snapshot_id=0 标记，删除全部文件后的表保留真实 snapshot ID；有历史却丢失当前指针仍明确拒绝。
- 本地与 S3 真实 Iceberg fixture 覆盖两种空状态，1/4分区下验证扫描、COUNT=0、SUM=NULL、分组和Join；Catalog 更新后原空计划仍为空，协议拒绝 empty 同时携带路径。聚焦5/5通过（39.88秒）。
- S3 测试服务拦住一次真实Parquet GET，测试驱动确认请求开始且未发布结果后SIGKILL对应Worker；健康Worker接管。检查lost/selected及attempt_id增加、每次请求的URI不变，结果仍为旧快照4行而非当前5行，并以EXCEPT ALL核对。故障注入只在测试服务/驱动，不在引擎中。
- 完成代码、文档和环境预检后运行一次阶段完整回归：s3_scan/iceberg_scan/catalog_service/catalog/frontend/executor/task_protocol/scheduler_retry/network_cluster/aggregation 全部10/10通过（41.08秒），无重复quick或delivery验证。
- B基础交付证据：独立Catalog进程及持久事务、Schema/身份/修订/提交记录；FileIO/TableFormat/ScanPlanner实际解析Iceberg；CLI绑定固定元信息及文件集合；Worker直接读S3并保持重试版本；示例及限制见docs/catalog.md、docs/scan-planning.md、docs/s3.md。S3为本机Moto API模拟器，不代表AWS/MinIO部署或多机验证；HDFS按E阶段继续实现。
- 未实现的表格式高级语义（delete files、Schema演进、回收）与表写入留在后续阶段，不宣称完整Iceberg兼容。整体目标未完成。接下来C阶段从容量调度和背压开始：现有Worker有2执行线程、32队列上限，Coordinator尚未按容量限制提交；随后补查询取消、清理和Shuffle丢失重算。

## 2026-10-21：容量调度与背压

- Worker新增带incarnation的capacity RPC，宣告2执行槽位及running/queued；在锁内将运行+排队任务限制到槽位数。Coordinator按节点维护在途计数，避免无界派发，释放槽位后再提交后续任务。
- Busy使用独立响应码3/WorkerBusy，不再作为NetworkError隔离健康节点；相同Attempt等待50ms再提交，不增加attempt_id或消耗故障重试。接受后才开始任务期限；容量等待有独立60s默认上限。注册表4096项满仍明确失败，留待资源清理步骤。
- 单Worker40源任务（超过旧32队列）完成且在途峰值<=2，无额外Attempt。S3服务在测试中阻塞两个实际GET占满共享Worker，第三查询观测waiting_capacity，释放后max_attempts=1仍以attempt0成功；另验证100ms容量等待超时不发布结果，Worker保持健康。
- 构建成功；s3_scan/network_cluster聚焦2/2通过（35.03秒），新增超时测试后仅重跑s3_scan通过（10.73秒），生产代码未再变化。C阶段尚未完成，未运行阶段完整回归。
- 尚无跨查询公平性、内存/字节预算或动态槽位设置。下一步实现查询取消及任务/输出资源回收，再处理Shuffle丢失后的上游重算。整体目标保持active。

## 2026-10-21：Coordinator 取消与结果发布边界

- 新增可与 execute 并发调用的 request_cancel，启动前及重复取消幂等，执行终止后拒绝新的取消。取消接受、提交 RPC 和最终 rename 共用互斥边界；成功接受后无新的 submit RPC 或最终结果发布。
- 调度和镜像循环检查取消，执行返回 Cancelled，活动及等待容量的 Attempt 记录 cancelled；异常退出清理 result.tmp.parquet。已提交的远程 Attempt 即使迟到成功也不能发布查询结果。
- 构建通过，network_cluster 聚焦1/1通过（24.56秒），真实 Worker 通过 SIGSTOP/SIGCONT 验证运行中取消、恢复后的迟到输出拒绝，另覆盖启动前取消、重复取消及成功发布后拒绝取消。
- 本步仅完成 Coordinator 取消边界；未中断远程任务、本地最终计算及进行中的文件传输，未回收 Worker 目录/注册表，也没有 CLI 取消端点。下一步接通 Worker 取消与任务生命周期清理，随后完成 Shuffle 丢失重算。C阶段及整体目标保持 active，未提前运行阶段完整回归。

## 2026-10-21：Worker Attempt 取消与私有目录清理

- 新增 incarnation 隔离的 cancel RPC（命令8）：排队任务移出队列，运行任务中断 DuckDB；重复取消幂等，已完成任务返回 terminal。DuckDBExecutor 增加持续 stop 标记，下一条 SQL 不能重置任务取消。
- 取消接受与输出对象注册共用锁；取消后不发布可下载结果。执行退出后释放 DuckDB 并尽力删除该 Attempt 的输入、输出及 spill 目录，保留去重记录阻止迟到重复提交重新执行。
- Coordinator 异常退出向未选中 Attempt（含 lost）尽力发送取消，RPC 失败不覆盖原始查询错误。暂停/失联 Worker 不保证即时停止；未知 Attempt 不建立封锁记录，延迟首次提交仍需下一步查询级 fencing。
- 构建成功；executor/task_protocol/network_cluster 聚焦3/3通过（24.94秒）。新增真实 Worker 超大范围聚合取消、重复取消、终止状态无 manifest、目录删除、相同 Attempt 重提仍只执行一次、槽位释放与后续查询成功；执行器验证永久 stop 跨语句保留。
- 尚未实现成功任务/注册表回收、查询级封锁、清理失败报告、传输中断及 Coordinator 最终计算中断。下一步继续查询生命周期回收，再完成 Shuffle 丢失重算；C阶段未完成，整体 Goal 保持 active，阶段完整回归尚未运行。

## 2026-10-21：查询级封锁与 Worker 注册表回收

- 新增 close-query RPC（命令9），以 incarnation 和带引号 query ID 定位查询；提交与封锁共用锁。支持查询尚未提交任何任务时先关闭，拒绝迟到首次提交、其他 Task/Attempt 及清理后的重复提交。
- 关闭时取消运行任务、移除排队任务、撤销完成结果的下载键，删除该查询私有目录并移除 Attempt 注册记录。active 标记保证线程释放 DuckDB/文件后才能回收。返回 draining 或 closed，重复请求可确认完成或重试文件删除错误，累计执行计数不因回收倒退。
- Coordinator 异常退出向所有已知 incarnation 发送查询级关闭，覆盖已选中的中间结果和提交结果不确定的节点；cleanup.log 区分 closed/draining/unconfirmed，不将取消成功等同于全局资源已释放。
- 构建成功；s3_scan/network_cluster 聚焦2/2通过（34.99秒）。新测关闭先于首次提交、包含空格/引号的 query ID、过期 incarnation、运行与完成任务共同清理、下载撤销、去重封锁、累计统计和其他查询隔离。
- 查询封锁记录保留至 Worker incarnation 结束，目前数量随关闭查询数增长，尚无有界租约机制。成功 Coordinator 查询尚未自动关闭，Coordinator 本地 mirror/depot 清理和最终计算中断也待接入。下一步继续完整查询生命周期回收，之后推进 Shuffle 丢失重算；C阶段及整体 Goal 保持 active。

## 2026-10-21：成功查询回收与最终合并取消

- Coordinator 成功发布结果后也向所有已知 Worker incarnation 关闭查询；对 draining 最多确认3次，间隔10ms，失联仍记 unconfirmed。清理失败不把已成功发布的查询改为失败。
- 统一成功/异常清理：释放最终 DuckDB，停止 depot 并等待文件处理线程退出，再删除本地 mirror/depot/spill/result.tmp.parquet；保留最终结果、计划、远程任务描述、事件和 cleanup.log。文件删除错误逐项记 unconfirmed。
- 最终合并 DuckDB 也注册到取消流程，使用永久 stop 标记保证查询间隙取消不被后续 SQL 重置。调用取消时不依赖最终计算结束才观察取消。
- S3 验证改为独立审计 Attempt 在回收前读取 execution.task 和空输入传输目录，验证 Worker 直读之后显式关闭；没有用放宽清理或删除直读断言换取测试通过。
- 构建通过；s3_scan/iceberg_scan/network_cluster 聚焦3/3通过（43.18秒）。验证成功后远端 Attempt 状态与私有目录均不存在、本地中间目录消失但结果/诊断保留；最终合并阶段取消不留结果；暂停旧 Worker 后恢复可关闭回收且不影响已发布结果。
- 传输尚不可中断、封锁记录尚无有界保留、无 CLI 取消入口；失联节点回收不做虚假完成声明。下一步推进 Shuffle 丢失后必要上游重算，并继续补 C 阶段剩余生命周期边界。C及整体 Goal 保持 active，未运行阶段最终完整回归。

## 2026-10-21：Shuffle 输入丢失与生产任务重算

- Worker 将主位置和 fallback 的网络/文件不可用失败上报为 fetch_failed，携带输入索引，无结果 manifest；本地写入、大小不符和 SQL 错误仍明确失败。Coordinator 不再因为消费者拉取失败而误隔离健康执行节点。
- 依据已验证计划中的 ProducerPartition 找到生产任务，使用原固定输入重新执行并替换选中分区，再以新 Attempt 重试消费者。只重算相关生产任务，其他生产任务和成功消费者保留；若旧请求引用已被另一消费者替换的生产键，只重新绑定当前选择。依赖恢复可递归进入同一流程。
- `(stage,task)` Attempt 计数跨调度与重算单调递增，共享 max_attempts 上限；历史增加 fetch_failed/invalidated。外部源没有生产依赖时明确失败，不把重新读取可变 latest 当作恢复。
- 构建成功；network_cluster 聚焦1/1通过（29.28秒）。测试驱动在真实独立阶段运行期间删除已选中的生产文件：仅主副本丢失走镜像且无重算，两份均丢失只重算一个生产任务并重试消费者，max_attempts=1明确失败且无结果；始终在同一健康Worker上完成。随后 s3_scan 聚焦1/1通过（11.23秒），原固定快照及读中故障验证未回退。
- 当前专门故障验证覆盖单条生产依赖；多层级联、多消费者共享生产重算仍需测试。重算依赖确定性片段和固定源对象；最终合并时本地副本丢失尚未接入恢复，Coordinator重启恢复未实现。C阶段继续推进，整体 Goal 保持 active，未运行阶段最终完整回归。

## 2026-10-21：级联 Lineage 与共享生产任务故障验证

- 新增真实 Worker 四阶段计划：源任务→中间任务→两个共享消费者，另有独立生产任务。测试驱动在独立任务运行时同时删除前两层的生产文件及 Coordinator 镜像，不在引擎中增加故障钩子。
- 精确验证重算次数：源任务2次，中间任务3次（首次结果丢失、重算时发现上游丢失、再次重算成功），独立任务1次，两个消费者各2次。第二消费者复用已恢复的生产选择，无额外生产重算；3次fetch_failed与2次invalidated历史完整。
- 验证每个(stage,task)的Attempt严格递增、两个消费者重试都引用中间任务attempt2、Worker没有lost隔离、最终结果与DuckDB对照一致、完成后本地镜像已回收。
- 构建通过；network_cluster聚焦1/1通过（31.08秒）。本轮只增加测试与更新已验证范围，没有修改生产实现，未重复不相关测试或阶段完整回归。
- 下一步处理最终合并前本地结果副本丢失的恢复边界，再审计C阶段交付和一次范围匹配的最终完整回归。更大规模级联、多机和性能仍未验证，整体Goal保持active。

## 2026-10-21：最终副本恢复与 C 阶段回归

- 最终 SQL 前检查选中结果文件：本地缺失先从原生产对象重新下载，两份均不可用时只重算该结果任务，复用固定依赖与全局 Attempt 上限。既存文件大小不符仍按完整性错误失败，不把异常数据当作正常缺失。
- 新增真实结果任务快/慢并行场景，在慢任务执行时删除已选中快任务的副本，覆盖仅本地丢失无重算、双副本丢失一次重算、max_attempts=1失败且无最终结果。故障发生于测试驱动，生产实现没有测试钩子。
- 构建通过；network_cluster聚焦1/1通过（33.61秒）。代码、文档和环境就绪后进行一次C阶段完整回归：s3_scan/iceberg_scan/catalog_service/catalog/frontend/executor/task_protocol/scheduler_retry/network_cluster/aggregation全部10/10通过（55.34秒）。没有重复quick或delivery验证。
- C基础交付逐项证据：带类型HashProject/JoinProject与计划边校验提供Exchange；容量RPC和共享Worker忙等待测试证明槽位背压；Coordinator取消与Worker永久stop、发布互斥和迟到拒绝测试证明取消边界；close-query封锁与目录/注册表回收测试证明生命周期；单层、两层级联、共享消费者、最终结果重算及预算耗尽故障测试证明Lineage恢复。运行方式与接口见docs/network.md，实际故障演示可运行network_cluster测试。
- 已知运行边界保留：可信网络协议、固定槽位、无公平性/字节预算；查询封锁记录保留至incarnation结束；失联节点清理可能未确认；进行中的文件流无主动中断；最终扫描开始后的文件删除可能失败，大小相同的数据损坏无checksum检测；无Coordinator重启恢复。当前证据为单机独立进程及Moto S3模拟器，不构成物理多机或性能验证。
- C本机基础功能验证结束，接下来进入D：评估真实Iceberg C++写入依赖、manifest/metadata生成与Catalog提交契约，然后实现append闭环。D/E和整体Goal仍未完成，保持active。

## 2026-10-21：D 阶段方案评估与编码依赖验证

- 核对固定 Iceberg 扩展完整提交1c0c4c60818f58b603fc50d5267b1f1202fe5484的INSERT、manifest/list生成及REST提交源码；同时比较上游iceberg-cpp的C++23工具链要求与当前Apple Clang14/C++17工程。选择真实Iceberg v2、自有C++快照/事务层、复用DuckDB Parquet/Avro编码器，取舍与实施边界记录于docs/iceberg-writing.md。
- 发现现有读取依赖隐式用户缓存Avro；新增签名Avro扩展93da8a1归档SHA-256锁定，并在扫描适配中显式加载。bootstrap安装验证通过，运行库保持DuckDB v1.4.3不变。
- 新增C++编码探针，禁止扩展自动安装/加载，写入带field ID的Parquet和manifest形状的Avro记录；用独立PyIceberg/PyArrow解析验证NULL、required、嵌套field ID、空partition、元信息、行数和大小。Python只属于测试环境，不作为引擎写入实现。
- 构建通过；iceberg_encoding聚焦1/1通过（2.75秒）；显式依赖变更后的s3_scan/iceberg_scan聚焦2/2通过（17.50秒）。源码下载预检曾有raw GitHub连接重置，改用官方网页源码核对；不计为产品测试失败。
- 尚未生成完整新快照或提交append。下一步增加持久写入意图和提交/中止互斥语义，再接入数据文件、manifest list、metadata生成与原子发布；未知提交结果禁止直接清理文件。D/E与整体Goal保持active，D阶段完整回归留待交付代码及环境就绪后运行。

## 2026-10-21：持久写入意图与提交/中止互斥

- CatalogStore新增write_intents持久表及begin_write/write_state/abort_write，独立CatalogClient和内部RPC同步接通。写入ID绑定完整提交参数，重复begin返回现有状态，变更payload冲突，Aborted不会被重新激活。
- commit在原有SQLite原子事务内同时发布快照/指针/提交记录并将意图置Committed；abort使用同一BEGIN IMMEDIATE边界。提交获胜则abort返回Committed，中止获胜则迟到commit拒绝；未知abort明确报错。保留历史无意图提交兼容，不伪造旧记录为未提交。
- 构建通过；catalog_service/catalog聚焦2/2通过（1.48秒）。覆盖12轮独立连接提交/中止竞态、确定性中止后迟到提交拒绝、参数变更冲突、重复调用、未知状态；独立服务SIGKILL重启后Prepared/Aborted保留，继续提交与幂等重放正确。
- 此次仅完成事务控制状态，不宣称表append完成或任何文件已安全回收。尚无文件归属、对象URI预留/不可变写入、Iceberg新快照生成或GC；不能仅凭abort状态删除其他写入可能引用的对象。文档更新于docs/catalog.md和docs/iceberg-writing.md。
- 下一步接入写入文件归属与真实append快照构建，使编码产物通过上述事务边界发布。D阶段与整体Goal保持active，未运行D阶段完整回归。

## 2026-10-21：持久文件归属登记

- CatalogStore、CatalogClient及独立服务新增reserve_files/owned_files。批量登记在同一事务内完成，任何URI归属冲突均整批回滚；同一写入精确重放幂等，终止后不能增加对象。归属记录在服务重启后保留。
- 本地绝对路径与file://别名统一为同一登记键，S3按对象URI登记；限制每次写入最多10,000个对象和1 MiB URI字节。已发布元信息不能被新写入认领，直接commit也不能发布其他写入预留的元信息对象。
- 构建成功；iceberg_scan、catalog_service、catalog聚焦3/3通过，测试分别耗时6.87、0.48、1.03秒。覆盖登记原子回滚、别名冲突、并发争抢、终止后重放和独立服务重启持久性；通过已有真实Iceberg读取验证兼容性。未重复运行测试或D阶段完整回归。
- 此次登记仅约束Catalog URI命名空间，不证明物理对象独占创建，不解析符号链接或大小写别名，也未验证完整Iceberg引用集合。没有实现文件删除；不能仅凭Aborted或归属登记执行孤儿回收。
- 下一步接入不可变对象创建和真实append的manifest list/metadata生成，再通过已有事务边界发布。表级append、S3写入、恢复、GC和overwrite仍待实现，整体Goal保持active。

## 2026-10-21：本地不可覆盖文件发布

- 新增publish_local_file及LocalFileReceipt：读取稳定普通文件，在目标目录独占创建临时文件，复制内容、设置只读、fsync，以linkat原子发布并同步目录。不覆盖既有普通文件、目录或符号链接；源文件后续修改不会改变已发布副本。
- 区分发布前失败与PublicationUncertain：发布后清理/目录同步失败必须保留目标并核对，不能据异常删除。重复发布EEXIST不自动当作幂等成功。普通异常清理临时名字，进程崩溃残留的回收尚未实现。
- Parquet/Avro编码探针改用上述接口发布产物。构建成功；immutable_file和iceberg_encoding聚焦2/2通过（1.92秒），覆盖跨缓冲区二进制内容、空文件、源文件独立性、只读权限、既存目标和源符号链接/FIFO拒绝、双线程竞争及临时名字清理；独立PyIceberg/PyArrow继续验证真实编码产物。
- 当前为可信且稳定目录下的POSIX本地文件实现，不是S3条件写入；未做断电测试，调用者须保证源文件稳定。API返回值尚非Catalog持久创建凭据或GC授权。未实现完整表级append，不能据此宣称事务写入完成。
- 下一步构建真实manifest list及metadata，将文件发布、持久写入身份与Catalog CAS接成append闭环。未运行D阶段完整回归，整体Goal保持active。

## 2026-10-21：真实 manifest list 与双快照读取验证

- 新增可复用write_iceberg_manifest_list编码器，按Iceberg v2字段ID和required约束生成Avro，保留旧manifest的快照/序列号身份，使用本地不可覆盖发布；支持空列表，拒绝重复路径、负计数和未来序列号。
- C++编码验证扩展为两次真实快照：各新增一份Parquet和manifest，第二份list保留第一份manifest；写入前登记Catalog意图和新文件URI，写入后CAS提交，并验证提交重放与旧revision扫描。metadata JSON目前由测试程序使用DuckDB JSON编码生成，尚未提取为通用生产接口。
- 独立PyIceberg读取新旧快照、时间旅行和manifest继承序列号，独立DuckDB再次扫描两份metadata；验证重复行、NULL及带引号/空格路径。空list可由PyIceberg读取，重复manifest和未来序列在写文件前拒绝。
- 构建成功，最终iceberg_encoding聚焦1/1通过（1.81秒）。首次验证失败是PyIceberg StaticTable入口把缺少.metadata.json后缀的路径视为目录，已调整测试产物命名；不是引擎生成内容错误或依赖安装故障。未运行D完整回归。
- 下一步将测试中的manifest/metadata构建提取为通用append接口，保留已有表历史和属性，接入独立Catalog服务与故障恢复。当前没有完成用户可用的append、S3写入、GC或overwrite，整体Goal保持active。

## 2026-10-21：已有表 append 元信息生产接口

- 新增IcebergAppendMetadata及build_iceberg_append_metadata，将已有表快照JSON变换从测试程序提取为可复用代码。复用DuckDB JSON解析与合并，保留旧快照、属性、无关refs、main保留策略及含null扩展字段；新增snapshot/snapshot-log/metadata-log，head和sequence仅按本次追加推进。
- 前置检查v2、表UUID、固定head/sequence、唯一新snapshot ID、非倒退时间、单一Schema/无分区spec、历史数组类型和重复JSON键；输入/输出限制8 MiB。不读取文件或提交Catalog，调用者仍须核对文件引用及固定Catalog revision。
- 双快照编码验证的第二次提交改用生产构建器。独立PyIceberg/DuckDB验证追加后读取和旧快照；增加标签/保留策略/属性/扩展字段保留、metadata历史连续追加、空表首个快照、格式/身份/序列/时间/分区/历史类型错误拒绝测试。
- 构建成功；最终iceberg_encoding聚焦1/1通过（1.92秒）。本轮未运行D完整回归，没有新增运行时Python依赖。
- 下一步提取数据文件和manifest生成，接入独立CatalogClient与可调用append流程，再处理提交不确定结果和文件创建凭据。生产用户append、S3写入、GC及overwrite仍未完成，整体Goal保持active。

## 2026-10-21：Parquet 与新增 manifest 生产写入组件

- 新增write_iceberg_parquet：精确核对SELECT列名/顺序/类型，写入指定field ID，从暂存文件核对required NULL、行数和field ID，再不可覆盖发布。返回数据描述，不自动强制类型转换。
- 新增write_iceberg_data_manifest：支持同一Schema/无分区spec下多个新增文件，生成正确表Schema、required属性、field ID及继承序列号，汇总计数；拒绝重复路径、负值与累计溢出。双快照测试已移除手写manifest SQL，调用生产接口。
- 增加DECIMAL(38,9)、最小BIGINT、BOOLEAN/VARCHAR、带引号列名与字符串、NULL和空文件的独立PyArrow验证；PyIceberg核对多文件manifest Schema及计数/大小。验证错误类型在COPY前拒绝，required NULL在发布前拒绝，重复描述不生成manifest。
- 构建成功；最终iceberg_encoding聚焦1/1通过（1.87秒）。首次失败是测试SQL中负号与BIGINT cast优先级使正9223372036854775808溢出，已改为字符串显式转换以准确表达最小BIGINT；不是存储编码丢精度或环境故障。未运行D完整回归。
- 当前组件要求内部SELECT片段、私有新暂存路径及预先登记的目标URI；manifest消费已验证描述，尚无完整文件创建凭据和恢复。下一步接入独立CatalogClient的append编排。S3写入、GC、overwrite与整体Goal仍未完成，保持active。

## 2026-10-21：独立 Catalog 下可调用的本地 append

- 新增LocalAppendRequest/append_local与CLI append-local，将固定revision、旧manifest读取保留、文件登记、Parquet/manifest/list/metadata生成、拟提交快照校验和独立Catalog CAS串成可调用流程。当前为已有无分区v2本地表、一个DuckDB执行SELECT并写一个数据文件。
- 持久operation.txt绑定完整请求语义，目录锁排除同目录并发生成。精确重放已提交写入不重跑SELECT；完整metadata发布后的Prepared写入可重新校验并提交。部分生成保留现场并拒绝自动重跑，参数变化和过期revision拒绝；不自动刷新latest、删除文件或将未知提交视为失败。
- 集成测试启动真实独立Catalog进程，通过CLI把4行旧表追加至6行，PyIceberg验证两代旧快照；删除SELECT源文件后重放仍成功，变更SQL拒绝、过期revision不写数据、错误类型导致部分生成失败后重放明确拒绝。SIGKILL重启Catalog后提交重放成功。
- 构建成功；最终iceberg_encoding聚焦1/1通过（2.44秒）。首次失败为测试脚本误把endpoint文件中的incarnation附加到地址参数，修正取首字段后通过；未进入产品写入流程。未运行D完整回归。
- 暂存文件仍保留；部分生成恢复、创建凭据、提交响应丢失故障注入、GC、S3写入、分布式INSERT和overwrite未完成。下一步完善提交不确定结果恢复证据与文件生命周期，不将本地CLI闭环等同于D阶段完整交付。整体Goal保持active。

## 2026-10-21：提交请求与响应丢失后的恢复证据

- 新增仅测试使用的CSP1代理，分别在commit发往服务前断开、在真实服务返回成功后丢弃响应；不修改生产协议或增加引擎故障钩子。
- 测试只读核对Catalog数据库，证明前者保持Prepared且无commit，后者已Committed且有一次commit，CLI两者均收到网络错误。删除SELECT源文件并SIGKILL重启Catalog后，原参数重放分别完成提交或恢复原结果，再次重放不推进revision。
- SHA-256确认operation/data/manifest/list/metadata五个发布对象恢复前后不变；独立PyIceberg验证分别追加到8行、10行，旧snapshot44仍为6行。证明完整文件生成后的恢复不依赖重新执行SELECT、不重复追加。
- 最终iceberg_encoding聚焦1/1通过（3.48秒）。首次测试代理按空格匹配commit，而实际协议操作后是换行，未注入故障且被断言发现；已改为按协议字段解析，再验证两种故障确实发生。此轮仅增加测试与文档，无需重新构建或运行D完整回归。
- 完整生成后的提交不确定结果恢复已有真实网络故障证据；部分生成恢复、持久创建凭据、暂存/孤儿回收、S3写入及overwrite继续推进。整体Goal保持active。

## 2026-10-21：Catalog 持久文件发布确认

- 新增PublishedFile及record_published_file/published_files，独立Catalog RPC同步接通。新SQLite表按预留URI记录可信写入者报告的实际字节数；要求当前归属，精确重放幂等，修改大小冲突，终止后不接受新增确认。
- append在五个对象发布后逐一确认；完整metadata已发布的Prepared恢复路径验证身份/快照后补齐确认再CAS。旧commit保持兼容，尚未强制完整引用确认，不将URI/大小声明当作内容摘要或GC授权。
- 构建通过；catalog、catalog_service、iceberg_encoding聚焦3/3通过（5.92秒）。覆盖独立服务确认重放、大小变更/未预留URI拒绝、终止边界及重启持久性，原提交丢失恢复继续通过。
- 随后新增最后metadata发布确认请求丢失的测试代理场景，iceberg_encoding聚焦1/1通过（4.19秒）：故障时只有4条确认，删除SELECT源文件并重启服务后补齐为5条，成功提交且发布文件摘要不变。此次补测由新增故障场景触发，未重复其他已通过测试或D完整回归。
- 下一步补内容/对象身份与完整引用校验，建立安全回收边界。暂存/孤儿回收、S3写入、overwrite及整体Goal仍未完成，保持active。

## 2026-10-21：发布对象 SHA-256 与同大小损坏拒绝

- 新增fingerprint_local_file，以64 KiB缓冲计算SHA-256，拒绝符号链接/FIFO并检查读取期间的文件身份/大小/时间变化。macOS使用系统CommonCrypto；非Apple构建配置OpenSSL Crypto，后者未在当前环境验证。
- PublishedFile增加摘要，Catalog自动迁移旧表并将旧记录显式保留为空摘要；摘要不可通过重放修改/补成已验证。新增v2发布确认RPC，旧大小协议保留。append确认与完整生成后的Prepared恢复使用流式摘要，既有摘要不匹配则冲突。
- 测试验证abc/空文件标准向量、跨64 KiB二进制内容、非普通文件拒绝、独立Python hashlib比对、旧数据库结构迁移、独立Catalog重启后摘要保留以及相同大小但不同摘要冲突。
- 故障测试在未提交恢复前修改Parquet创建工具标识，保持文件大小和可读行数不变；恢复被publication receipt changed拒绝且无commit记录。恢复原字节后正常提交，原有请求/响应/确认丢失测试继续通过。
- 构建成功；immutable_file、catalog、catalog_service、iceberg_encoding聚焦4/4通过（7.51秒），未运行D完整回归。摘要增加顺序读取开销，未做性能测量。
- 摘要仅证明相对已有确认内容一致；缺失旧摘要、检查后恶意修改、完整引用集合与删除并发隔离仍未解决。下一步推进完整引用登记与回收互斥，GC/S3写入/overwrite和整体Goal保持未完成、active。

## 2026-10-21：不可变引用清单与 Catalog 提交检查

- 新增seal_references/references及独立服务RPC，区分未封存与已封存清单。引用URI规范化、去重并限制数量/总字节；封存原子且不可修改，顺序变化的精确重放可跨终止状态保留。
- 清单必须包含本次元信息，元信息须由本次预留；自有引用对象须有摘要确认，其他写入拥有的对象须已Committed。Prepared/Aborted外部归属被拒绝，失败封存整批回滚。commit在推进指针的同一事务中重新检查引用条件。
- 已被Prepared/Committed清单保护的无归属外部对象不能被后续写入重新认领，避免已引用对象被错误归入新的中止写入。旧无归属对象可被声明引用，未登记引用的旧提交仍兼容；不声称Catalog能发现遗漏对象。
- 新测试覆盖缺失确认/元信息、跨Prepared和Aborted对象引用拒绝、已提交对象复用、封存幂等/不可变、阻止重新认领、独立服务RPC及重启持久性。构建成功后最终catalog/catalog_service/iceberg_encoding聚焦3/3通过（5.95秒）。
- 初次测试插入误命中两个reopened位置，编译失败；随后误启动的测试混用新旧二进制，该轮结果作废。修正重复插入并确认构建成功后完成上述验证，无环境/bootstrap故障，未运行D完整回归。
- 当前只是可信调用方声明的引用集，尚未接入Iceberg完整遍历器及append封存，也未回填历史无清单快照。下一步实现完整引用收集和接入，再推进删除互斥；GC与整体Goal仍未完成、active。

## 2026-10-21：本地 Iceberg 引用遍历接入 append

- 新增collect_local_iceberg_references，遍历全部snapshot/list/manifest/文件路径、统计对象及递归metadata-log。旧对象只展开一次，保守包括所有manifest条目；本地URI规范化去重，限制唯一对象/URI字节/遍历边数/累计JSON量。
- 非v2、UUID不符、重复JSON键、格式错误引用数组、缺失元信息/Avro或路径、引用不存在snapshot均报错，不返回空集。数据/统计文件为引用叶子，不要求存在，不宣称遍历等同于内容完整性验证。
- append正常与Prepared恢复路径在摘要确认后收集并封存引用，然后CAS提交。独立PyIceberg递归遍历逐项核对Catalog集合，覆盖正常追加及三种提交/确认丢失恢复；统计路径收集与缺失历史/错误refs拒绝有专项检查。
- 构建成功；加入边界测试后的最终iceberg_encoding聚焦1/1通过（6.16秒）。未运行D完整回归；没有改变已有读取/调度执行语义。
- 已支持本地v2定义的引用图；历史无清单revision仍未回填，非标准扩展外部对象与远程存储不在当前遍历范围。下一步历史回填及删除封锁，GC/S3写入/overwrite和整体Goal仍未完成、active。

## 2026-10-21：历史引用回填与原子快照索引

- 新增按(table_id, revision)保存的snapshot_reference_sets/snapshot_references。新提交在同一SQLite事务中复制封存清单、发布快照/提交记录和更新指针，避免快照可见但索引未登记的窗口。
- 新增backfill_references/snapshot_references及独立服务RPC。回填核对固定历史metadata URI，必须包含元信息本身，整批原子、幂等且不可改写；不修改当前head或历史内容。拒绝引用Prepared/Aborted拥有的对象，已回填的外部对象不可重新认领。
- CLI catalog-backfill-references CATALOG TABLE REVISION EXTENSIONS调用本地Iceberg遍历器后提交回填。集成测试对历史revision1/2逐项核对PyIceberg引用集，重复回填且head保持2；后续正常与故障恢复提交逐项验证快照索引等于写入清单。
- 独立服务测试覆盖错误metadata、清单变更、未提交引用、原子失败、重启持久性及提交同步索引。构建成功；catalog/catalog_service/iceberg_encoding聚焦3/3通过（7.88秒），未运行D完整回归。
- 仅完成逐版本回填能力，不声称所有真实Catalog历史已自动完整回填。旧接口仍能产生无索引提交；下一步建立GC前全局完整性检查和持久删除封锁，防止回填后又出现无法审计的引用。GC/S3写入/overwrite和整体Goal仍未完成、active。

## 2026-10-21：全局引用完整性检查与永久回收封锁

- 新增fence_orphan_files及独立RPC。仅允许Aborted意图，要求Catalog所有历史snapshot都有引用索引；筛选本次拥有、有SHA-256且不被历史或Prepared/Committed引用保护的对象。无确认和旧大小确认对象保留。
- 同一SQLite写事务内开启持久indexed_commits门槛并记录永久URI/大小/摘要封锁。开启后任何新commit都必须有封存引用，旧接口也不能绕过；已提交请求的精确重放保留。新预留、引用检查及历史回填拒绝被封锁URI。
- 新catalog_gc测试覆盖完整历史门槛、Aborted/摘要条件、幂等与重启持久性、旧提交拒绝/正常索引提交允许，8轮旧commit与首次封锁竞态均只允许一方成功。独立服务验证空/非空回收清单、完整对象身份和重启后的门槛/封锁。
- 构建成功；catalog_gc/catalog/catalog_service/iceberg_encoding聚焦4/4通过（9.23秒）；随后增加非空RPC身份/重启断言，catalog_service聚焦1/1通过（0.69秒）。未运行D完整回归。
- 当前只生成持久回收清单，没有物理删除。下一步持有写入目录锁、核对摘要并处理删除中断；仍依赖可信完整引用声明与不可变对象，不宣称对外部恶意篡改安全。GC实体删除、S3写入、overwrite及整体Goal仍未完成、active。

## 2026-10-21：本地孤儿输出删除与写入阶段完整回归

- 新增reclaim_local/CLI reclaim-local。持有与append相同目录锁，校验已确认操作日志身份，持久abort后请求Catalog封锁；已Committed写入拒绝回收。只允许固定目录下确认清单中的四类表输出，日志/锁/staging/未确认产物保留。
- 每个对象重新核对大小和SHA-256，拒绝软链接、非普通文件和多硬链接inode，再unlinkat与fsync目录。已缺失对象按可重试结果处理，永久封锁保留；多文件删除不是原子事务，失败或中断可重试。
- 独立服务+CLI测试覆盖真实删除、目录锁占用时不abort、同大小内容变化拒绝、软/硬链接拒绝、部分文件已缺失、重复执行、服务重启、迟到append拒绝以及已提交/旧快照仍可读取。缺失文件用于模拟部分删除，未做unlink/fsync瞬间进程终止或断电验证。
- 构建成功；catalog_gc/iceberg_encoding聚焦2/2通过（7.36秒）。完成代码和文档后执行一次当前本地写入交付范围完整回归：13/13通过（60.33秒），含S3读取、Iceberg读取、Catalog、前端、执行器、任务协议、进程重试、网络故障重算和聚合。未另跑quick/delivery。
- 本地append、结果不确定恢复、引用封存/历史回填、持久回收封锁与已确认孤儿输出删除形成闭环。安全范围为可信稳定目录和遵守目录锁的协作进程；无跨Catalog外部引用保护，不清理未确认/staging文件，不做历史快照过期。
- D阶段仍缺overwrite、S3写入及更完整部分生成恢复；E阶段仍缺HDFS/执行策略/真实多机性能。下一步推进全表overwrite并验证旧快照保留，再接远程写入。整体Goal保持active，不以本地13项回归宣称整体完成。


## 2026-10-21：本地全表 overwrite

- 新增 overwrite_local/overwrite-local，共用本地写入的目录锁、文件确认、引用封存、CAS 和恢复流程；独立操作日志身份阻止与 append 混用请求。保持 append 旧日志兼容。
- 替换清单包含新文件 ADDED 与旧 live 文件 DELETED，删除条目标记当前 snapshot 并保留原 data/file sequence number。新快照只读取替换数据，保留全部历史元信息、快照、标签和文件；空结果写零行文件。上限 9999 个旧 live 文件，仅限无分区、单 Schema 的本地 v2 表。
- 独立 PyIceberg/DuckDB 验证非空/空覆盖、NULL/重复/BIGINT 边界、删除序列号、历史快照/标签、后续 append 不复活旧数据；验证两种不确定提交结果下删除源文件、强制重启后幂等恢复，过期 revision 拒绝及放弃 overwrite 的安全回收。新增编码边界检查拒绝重复新增/删除路径、重复删除和非法序列号。
- 聚焦 iceberg_encoding 通过（9.98 秒）；完整回归 12/13 通过（58.03 秒），network_cluster 的镜像丢失注入抢在 accept_result 验收前删除文件，日志中目标 attempt 尚无 selected。修复测试等待 selected 事件后再注入；执行器代码不变。构建成功后，仅复验失败项 network_cluster，结果通过（见 runs/overwrite-network-regression.log）。未重跑其余已通过的 12 项，也未追加 quick/delivery。
- D 阶段仍需远程对象写入、分布式 INSERT 及更完整部分生成恢复；E 阶段仍未完成。整体 Goal 保持 active。


## 2026-10-21：S3 条件发布与不确定结果核对

- 新增 publish_s3_file/verify_s3_file 生产接口，使用 libcurl >= 7.75 的 SigV4、条件单次 PUT 和完整 GET 内容核对。已有对象 412 明确拒绝；网络/非成功响应和源内容变化保守报告 PublicationUncertain，不盲目重试或删除远端对象。回执包含 URI、字节数和 SHA-256，尚未自动登记 Catalog。
- 使用固定大小缓冲上传/比对；URI 保持对象 key 字节含义，百分号/空格/中文编码与点段不做本地路径规范化。配置复用现有 S3 环境变量，凭据只留进程；要求显式凭据对，默认 HTTPS/vhost，拒绝端点嵌入凭据及重定向。
- 新增 Moto + 原生 C++ 探针，覆盖条件创建、同 URI 两进程竞态、同内容重放仍冲突、完整二进制/空对象、精确 key、503 掩盖已落盘结果、源文件变化及缺失/权限/内容差异。Botocore 独立复算实际 PUT/GET SigV4，发现并修复空 Expect 抑制头被系统 libcurl 签入但不发送的问题。
- 构建成功。最终聚焦组合中 immutable_file 与 s3_scan 通过（0.40/11.01 秒）；新增签名校验测试脚本重构有缩进错误，修复并语法预检后仅复验 s3_write，通过（1.97 秒）。此前该项条件发布与签名验证也通过；未运行本阶段全套回归，待远程表提交闭环稳定后执行。
- 当前是供下一步表写入使用的基础接口，未实现远程 append/overwrite CLI、S3 引用封存和对象回收；不把单对象发布当作 Iceberg 提交。单次 PUT 上限 5 GiB，未实现 multipart、IAM 角色刷新，也未验证真实 AWS/TLS/物理多机。下一步复用现有编码器生成远程 URI 的清单并串联 Catalog 提交/恢复。整体 Goal 仍 active。


## 2026-10-21：通过 FileIO 遍历远程 Iceberg 引用

- 将引用遍历提取为 collect_iceberg_references(..., FileIO)，保留本地兼容包装；由 FileIO 配置执行器、读取元信息并验证对象 URI。S3 模式按对象 URI 读取 Avro，完整保留历史、DELETED 条目和统计引用，拒绝跨入本地文件路径。
- catalog-backfill-references 根据已固定 Catalog revision 的 metadata URI 选用 FileIO，完整遍历成功后才登记历史索引；同集合重放不推进表头。
- 扩展原 S3 集成测试，由 PyIceberg 独立计算追加快照和删除后空表的完整集合，并核对实际 Catalog RPC/CLI 回填与重放；缺失历史元信息/manifest list、本地统计引用混入远程图均失败关闭。
- 构建成功；iceberg_encoding 与 s3_scan 聚焦 2/2 通过（22.87 秒），本地写入/恢复/覆盖/引用回归保持通过。无完整回归重复；远程表提交闭环尚待接通。
- 下一步将本地编码产物发布为已预留的 S3 对象，清单使用远程 URI，并复用此引用封存进入 Catalog CAS。远程 append/overwrite、S3 回收、分布式 INSERT 和整体 Goal 仍未完成，保持 active。


## 2026-10-21：S3 表 append/overwrite 与提交恢复闭环

- 新增 append_s3/overwrite_s3 和 CLI，复用原写入流程，表基线与新产物均为 S3 URI。本地目录保留不可变编码副本和模式/前缀/基线/SQL 操作日志；远程五类对象按预留 URI 条件发布后登记摘要。
- 数据、manifest 和 list 描述使用远程 URI；旧 manifest 大小经 S3 对象大小核对。远端 metadata 发布后先完整计划校验并遍历/封存全部引用，再执行 Catalog CAS。对象落盘不代表表已提交，严格区分两个结果。
- Prepared 完整生成恢复先核对既有回执，条件发布或逐字节确认远端对象，再验证、封存和提交；Committed 精确重放返回原结果。新操作不采用外部既存对象。部分生成仍不自动重跑 SELECT；冲突不刷新基线、不删除产物。
- 新 s3_table_write 通过真实 CLI、独立 Catalog 进程及 Moto S3 验证追加、非空/空覆盖、历史快照、完整引用与摘要；删除源文件并强制重启后恢复两种 Catalog 不确定提交和 S3 metadata PUT 已存储但返回 503。远端同大小篡改会阻止提交，恢复原字节可继续。新增独立 Worker 读取新表以及同 revision 的竞争提交验证，失败方不能覆盖胜出方。
- 构建成功；初始 s3_table_write/iceberg_encoding 聚焦 2/2 通过（19.04 秒）。完成代码、文档和环境预检后，一次完整回归 15/15 通过（80.61 秒），记录于 runs/s3-table-regression.log。没有重复 quick/delivery。
- 边界：单 DuckDB 生成，非分布式 INSERT；需要保留本地恢复目录，单对象 5 GiB、无 multipart/部分生成自动恢复；S3 孤儿删除未接通，reclaim-local 拒绝 S3 日志。模拟 S3 与 loopback 未证明真实 AWS/TLS/IAM 刷新/物理多机已验证。
- 下一步补齐远程对象回收的身份与条件删除，继续推进分布式写入及 E 阶段。整体 Goal 保持 active，不以这次 15 项回归宣称完成。


## 2026-10-21：S3 已确认孤儿对象条件回收

- 新增 remove_s3_file 和 reclaim_s3/CLI。持有恢复目录锁，核对操作日志和前缀、持久 abort 后获取 Catalog 永久封锁；所有历史版本须完整索引。仅处理固定前缀内已确认且无引用的四类输出，保留远端日志和本地恢复文件，未确认对象不删除。
- 用持久确认的大小/SHA-256 验证本地副本，完整 GET 比较远端字节，再使用同次响应 ETag 的 If-Match DELETE。缺失可重试；412 拒绝已替换对象；失败响应/传输异常报告删除结果不确定。拒绝带版本 ID 的对象，不把删除标记当物理回收，不退回无条件 DELETE。
- 原 Moto 5.1.15 忽略 DELETE If-Match，竞态测试实际暴露误删，属于后端验证能力缺失；核对 5.2.4 固定源码后升级测试依赖，保留原测试断言。另修复测试请求检查误拦截管理面的 PutBucketVersioning；未改弱引擎条件。依赖说明已更新。
- 验证历史索引门槛、内容篡改、GET 后替换引发 412、删除已执行但返回 503、重启后部分删除恢复及重复回收、Committed/历史快照保护、未确认外部对象保留、版本对象拒绝和原生 DELETE SigV4。修复环境后聚焦 2/2 通过（23.23 秒）。
- 代码/文档/预检完成后执行一次完整回归，15/15 通过（82.93 秒），包括更新后的 S3 读写环境；证据 runs/s3-reclaim-regression.log。未重复 quick/delivery。
- 仍要求后端真正执行 If-Match、稳定无版本桶配置与命名空间；不防跨 Catalog 外部引用或恶意 ETag 碰撞，不清理历史版本/暂存/未确认产物。真实 AWS 和物理多机未验证。D 的部分生成自动恢复/分布式 INSERT、E 的 HDFS/策略/多机性能仍待推进，整体 Goal active。

## 2026-10-21：Worker 表数据写入 Task

- 新增 WriteTable/write_table 操作，接入 Task/结果协议和计划校验。使用显式目标 Schema，检查类型与非空约束，Worker COPY 写出目标 Parquet FIELD_IDS；拒绝超过 signed int 的表字段 ID，支持空源/零行输出。
- 延续准确 Attempt 身份、重复派发幂等和临时目录原子发布。未增加 S3 上传副作用或 Catalog 提交到 Task 执行中；当前仍是 Worker 暂存产物，后续需对选中的成功 Attempt 做持久发布。
- Task 测试覆盖协议往返、非连续目标字段 ID、空输入、重复发布拒绝、两个 Attempt 同时选择拒绝、过大字段 ID 和 required NULL 不发布。网络测试在两个独立 Worker 进程派发表写入任务，重复提交各只执行一次，下载产物验证字段 ID、行数及与源数据双向 EXCEPT ALL 一致（含 NULL/BIGINT 边界）。
- 构建成功。代码/文档完成后运行一次任务层范围回归：frontend/task_protocol/scheduler_retry/network_cluster 4/4 通过（36.72 秒），证据 runs/table-task-regression.log。未将此范围声称为全仓 15 项回归，未另跑 quick/delivery。
- 下一步增加成功 Attempt 文件集合的持久交接与发布，接表事务提交及 PG INSERT 绑定；普通 Coordinator 最终合并结果仍不是表写入产物。分布式 INSERT、HDFS/执行策略/物理多机等整体目标仍未完成，Goal active。

## 2026-10-21：成功 Attempt 原始文件交接

- 新增 NetworkCoordinator::execute_table，派发前要求 WriteTable 结果阶段与 identity result_sql，避免忽略未下推的全局计算。复用正常阶段选择、镜像修复与取消逻辑，不执行最终 Coordinator 行数据合并。
- 选中产物按原字节复制并不可覆盖发布至 job/table-output，保存每个任务结果 manifest 与原 Attempt 身份，最后发布含目标 Schema、文件大小和 SHA-256 的 selected.txt。成功后才返回保留文件集合，正常资源清理不删除这些文件。
- 成功标记与取消接受共用终态锁；失败可能留部分交接文件但不允许据此推断成功。标记不是 Catalog 提交，发布不确定时需保留现场；尚无自动重启读取器或断电验证。
- 网络测试验证两个任务各选一次、清理和 Coordinator 析构后文件仍可读、字段 ID 与摘要不变、原 manifest 身份保留、没有合并 result.parquet；非法最终聚合在派发前拒绝，运行中取消不发布成功标记。
- 构建成功；代码/文档完成后一次任务执行范围回归 frontend/task_protocol/scheduler_retry/network_cluster 4/4 通过（36.66 秒），证据 runs/table-handoff-regression.log；没有额外 quick/delivery，未声称全仓回归。
- 当前仍通过 Coordinator 镜像复制文件，未实现 Worker 直接持久发布。后续把选中 Attempt 的对象发布与 Catalog 回执/提交相连，并继续 PG INSERT 绑定。整体 Goal active，分布式 INSERT、HDFS/策略/多机验证仍未完成。


## 2026-10-21：交接恢复与结果 manifest 绑定

- 完成 read_table_outputs 恢复读取，只接受成功标记列出的同 query/stage、每逻辑 task 唯一 Attempt、WriteTable 单输出；限制元信息大小并验证目标 Schema、规范路径、文件大小和 SHA-256。不扫描目录猜测结果。
- 核实上一版恢复读取回归 frontend/task_protocol/scheduler_retry/network_cluster 4/4 通过（39.27 秒，runs/table-restore-regression.log），对应运行句柄已不存在，没有重新启动该次验证。
- 发现仅绑定 Parquet 摘要不能保护结果 manifest 中的行数等记录，因此将交接协议升级为 CSPARK_TABLE_OUTPUTS 2，成功标记同时绑定 manifest 大小和 SHA-256，读取后再检查稳定性。拒绝旧 v1，不自动升级或采用未绑定记录；旧现场保留，重新查询生成 v2。
- 网络测试覆盖 Coordinator 清理后恢复、忽略未列出文件、错误 Schema、重复记录、越界路径、尾随数据、数据同大小改写、符号链接、缺失标记；新增 manifest 行数改写和旧 v1 拒绝。修改后的有效文件仍能恢复。
- 最终代码构建通过，一次任务层范围回归 4/4 通过（36.52 秒），证据 runs/table-manifest-regression.log。未重复全仓或 delivery 验证。
- 此接口仍依赖可信稳定目录，不认证外部来源，不重新扫描全部 Parquet 行，不完成 Catalog 授权或提交。下一步把选中多文件集合接入对象预留、持久回执和 Iceberg 快照提交，再接 PG INSERT；Worker 直写 S3、HDFS、策略和真实多机验证仍待推进，整体 Goal 保持 active。


## 2026-10-21：选中 Parquet 原字节导入与表契约检查

- 新增 import_iceberg_parquet，接受目标 Schema、选中记录行数和摘要，验证字段名/顺序/类型、字段 ID、required NULL 与实际行数后不可覆盖发布。检查前后和发布后核对摘要，返回 IcebergDataFile，既不重跑 SELECT，也不合并/重新编码 Worker 数据。
- 提取共享 Parquet 检查，原 write_iceberg_parquet 继续执行一次 SELECT 并验证生成结果；导入路径复用相同检查，避免两套目标表契约漂移。
- 扩展现有编码测试：非连续 ID、DECIMAL(38,9)、NULL/BIGINT 边界、空文件原样导入，两文件生成数据 manifest；拒绝错误字段 ID、类型、required NULL、行数、摘要、符号链接和重复目标。PyArrow 独立比较行值与原字节，PyIceberg AvroFile 独立检查导入文件列表和计数。
- 构建成功。代码/文档完成后运行一次范围回归 iceberg_encoding/s3_table_write，2/2 通过（21.09 秒，runs/table-import-regression.log），覆盖原本地及 S3 append/overwrite/恢复链路。未重复执行全仓或 delivery 验证。
- 接口要求可信稳定目录，目标归属预留、回执和集合原子性仍由调用方负责。多文件操作日志/恢复/回收尚未接入 append 提交器；下一步用该接口替换固定单文件生成分支并绑定选中集合，随后接 PG INSERT。整体 Goal 仍 active，未宣称分布式 INSERT 或真实多机已完成。


## 2026-10-21：多文件 append/overwrite 与恢复、回收接通

- 新增 append_files_local/overwrite_files_local/append_files_s3/overwrite_files_s3 C++ API，复用原事务路径。选中输入描述含路径/行数/摘要，完整有序集合写入独立 FILES 模式日志，拒绝同时提供 SELECT；上限 9996 文件/1 MiB 日志，并受已有 Catalog 和 manifest 限制。
- 预留全部对象，逐个 import_iceberg_parquet 原样发布为 data-N.parquet，登记回执，生成包含全体文件的数据 manifest、list 和 metadata；新增文件/行数按集合汇总，完整引用校验后执行原 revision CAS。完整生成恢复核对保留数据与选中摘要，无需原始 Worker 文件；Committed 精确重放保持版本不变，部分生成仍保留并拒绝自动重跑。
- 本地/S3 显式回收读取已确认日志中的准确编号对象集合，保留原 abort/fence/全历史索引/摘要与条件删除约束；无范围放宽或目录扫描。
- 扩展真实进程 S3 测试：三个文件含空文件、重复行和 NULL；提交前故障，删除所有原文件后强制重启 Catalog 恢复；顺序改写和恢复副本篡改均拒绝；幂等重放、完整回执与原字节一致。独立 PyIceberg 校验九行追加与三行覆盖候选；未提交覆盖的六个产物回收及重复回收保持已提交表可读。
- 构建成功，初次 s3_table_write 聚焦通过（14.67 秒）。最终代码/测试/文档完成后一次完整回归 15/15 通过（84.28 秒，runs/multi-file-regression.log），没有重复 quick/delivery。
- 当前调用方仍负责证明输入来自成功选中 Attempt；正式 SQL/CLI 自动编排和 Worker 直接上传未接入。新增本地多文件 API 共用提交实现，但尚无专门本地多文件端到端验证。下一步将交接集合直接绑定此 API 并接 PG INSERT，继续 HDFS/策略/真实多机目标；整体 Goal active。


## 2026-10-21：PG INSERT SELECT 绑定与分布式 WriteTable 计划

- 新增 BoundInsert/InsertPlan 和 bind_insert_sql/compile_insert_sql。直接使用固定 PG InsertStmt，目标 Schema/固定 Catalog snapshot 按值保存；支持无列列表的按序映射与完整列列表重排，精确类型检查，保持目标字段 ID，required NULL 留给 Worker 数据验证。
- 复用 SELECT 绑定与下推，在最终结果阶段后追加逐任务 WriteTable，保留 ProducerPartition 的分区和依赖；聚合先 reduce，Join 先计算结果，再写目标字段。拒绝未下推的非 identity result_sql，避免改变全局语义。
- 明确拒绝未支持的部分列/缺省值/隐式转换、VALUES、CTE、ON CONFLICT、RETURNING、OVERRIDING、限定/别名/ONLY 目标；无固定 Catalog revision 的目标不能绑定。原 SELECT API 继续拒绝 INSERT。
- 前端覆盖目标身份/Schema 深复制、位置映射、完整列约束、精确类型、未知目标、多语句及未支持子句，检查聚合/Join 的写入依赖。网络测试用真实独立 Worker 执行编译后的列重排 INSERT SELECT，验证两个原始产物、非连续目标字段 ID，以及与 DuckDB 双向 EXCEPT ALL 一致。
- 构建成功，开发期 frontend 聚焦通过。完成最终代码和文档后一次范围回归 frontend/task_protocol/scheduler_retry/network_cluster 4/4 通过（38.20 秒），证据 runs/insert-plan-regression.log；没有重复全仓或 delivery。
- 编译和文件交接尚未自动触发 Catalog 提交，正式 SQL CLI 仍只有 SELECT 执行入口。下一步将选中集合与目标 revision 持久绑定并接多文件提交 API，保留不确定提交恢复；Worker 直传、HDFS、策略和物理多机仍未完成，Goal 保持 active。


## 2026-10-21：SQL INSERT 到 Iceberg 提交及日志恢复入口

- 新增正式 insert CLI，复用 Catalog 固定快照和 SQL 选项，显式接收请求 ID/快照 ID/时间/写目录及 S3 前缀。编译 INSERT、执行 WriteTable、读取并验证成功交接集合，绑定有序 Attempt 文件描述，再使用固定目标 revision 调用多文件 append。只有 Catalog 提交成功才报告 committed；已用请求/写目录在派发前拒绝。
- 新增 resume_table_write 和 resume-write CLI。从 1 MiB 内的操作日志恢复请求/描述，要求日志大小/SHA 与 Catalog 持久确认一致，之后取得原操作锁并用固定基线重建完整身份核对。完整生成恢复不读取原 Worker 文件、不启动 Worker、不重新运行 SQL；Committed 精确恢复返回原版本。部分生成和未确认日志不猜测恢复，保留显式放弃边界。
- 真实 CLI 集成使用两个独立 Worker 进程、独立 Catalog、Moto S3，执行 INSERT INTO orders SELECT * FROM orders。提交前丢弃请求后关闭 Worker，删除整个交接 job 并强制重启 Catalog；日志改写拒绝，恢复和重复恢复只产生一次提交。独立 PyIceberg 校验新增 9 行后共 18 行及旧快照仍为 9 行，再次 insert 提示 resume-write。
- 首次编译发现 main 缺少 storage.hpp，已补齐；首次聚焦测试因新增测试使用错误 Worker 命令名而未启动，修正为现有 serve 入口。两者均未通过放宽断言绕过。修正后 s3_table_write 聚焦通过（16.98 秒）。
- 代码、文档和环境检查完成后一次完整回归 15/15 通过（86.53 秒），证据 runs/insert-commit-regression.log；未重复 quick/delivery。README 与写入文档提供 insert/resume-write 示例和失败边界。
- 已验证的是 loopback + 模拟 S3 的 SQL INSERT 提交闭环。数据仍经 Coordinator 镜像和本地恢复副本上传，Worker 直传、真实 AWS/物理多机、本地多文件专门端到端、HDFS/统计策略等仍需推进；整体 Goal 保持 active。


## 2026-10-21：显式 Broadcast Right Join

- 新增 JoinStrategy::BroadcastRight 和 sql/explain/insert 的 --join-strategy shuffle|broadcast-right，默认保留 Shuffle。C++ SELECT/INSERT 编译与逻辑下推接收相同策略；不含 Join 的查询显式指定广播时拒绝。
- 左侧 ScanProject 按文件轮转分配给 probe 分区，右侧 BroadcastRows 每源任务仅发布一个完整 partition 0 结果；各 Join 任务引用完整右侧集合，无左侧输入的分区不生成任务。EXPLAIN 使用 file_round_robin/broadcast_rows，未把两侧继续按 key 做 hash shuffle。
- BroadcastRows 接入 Task/结果协议、显式 Schema 和 typed empty。仅 JoinProject 右侧允许其跨分区引用，其他依赖保持分区契约，复用现有 Attempt 选择/下载/重试机制。旧 Worker 拒绝未知操作，需同版本部署。
- 前端检查策略下推、空 probe 分区省略、非法广播输出和 INSERT 保留策略。真实 Worker 网络测试对照 Shuffle、Broadcast 与单机 DuckDB，覆盖两种分区数、重复/NULL/BIGINT、空两侧、字符串/DECIMAL/布尔键及过滤，双向 EXCEPT ALL 保持一致。
- 构建成功；最终代码/文档完成后一次范围回归 frontend/task_protocol/scheduler_retry/network_cluster 4/4 通过（42.34 秒，runs/broadcast-regression.log），没有重复 quick/delivery 或声称全仓回归。
- 当前为显式右侧广播，无统计信息自动阈值、左右交换或 Worker 级共享缓存；右侧传输成本仍与 Join 任务数相关，左侧保留扫描中间文件。尚未独立注入广播专属数据丢失故障或做物理多机性能验证。继续统计/策略、HDFS 与 Worker 直传，整体 Goal active。


## 2026-10-21：Footer 统计与自动 Join 选择

- 核对固定 DuckDB v1.4.3 的实际 parquet_file_metadata 输出，使用 num_rows/file_size_bytes 采集统计。新增 TableStatistics，接入本地 schema discovery 与 Iceberg 固定快照扫描，S3 通过已配置 HTTPFS 读取 footer，不扫描行数据。空表为零；本地重复文件按 bag 语义重复累加但只检查一次 footer；溢出拒绝。
- 新增 JoinStrategy::Auto 和 --join-strategy auto，默认仍 Shuffle。右侧统计完整、存储大小 <=8 MiB、行数 <=100000、存储大小乘 probe 任务数 <=64 MiB 时选择 BroadcastRight；否则 Shuffle。复制量比较使用除法防溢出。无 Join 的 auto 查询保留原计算计划。
- 逻辑 EXPLAIN 展示各表 rows/stored_bytes；物理 EXPLAIN 展示自动选择、右表统计、probe 数和阈值，未知统计明确解释回退。未声称压缩文件大小等于内存，未加入选择率、基数、倾斜、哈希表内存、左右交换或运行期自适应。
- 前端验证缺失统计、行数/字节/复制量阈值与边界、非 Join auto、重复文件和溢出；本地与模拟 S3 扫描验证固定/历史/空快照统计及策略。真实 Worker 增加 auto 与显式 Shuffle/Broadcast 的多类型键结果对照。
- 构建成功，frontend/s3_scan 聚焦 2/2 通过（14.10 秒）。最终代码/文档完成后一次完整回归 15/15 通过（86.62 秒，runs/statistics-regression.log），覆盖表写入/恢复、扫描、网络等共享路径；无重复 quick/delivery。
- 统计增加 footer 元信息访问，并要求本地规划输入稳定；手工修改 TableDefinition 的调用方须更新或清空 statistics。基础统计/自动策略已实现，Worker 广播缓存/直写 S3、HDFS、真实 AWS/物理多机性能验证等仍待推进，Goal active。


## 2026-10-21：HDFS 原生 WebHDFS 读取基础层

- 核对 Apache WebHDFS 官方 OPEN offset/length、GETFILESTATUS 与重定向约定，新增 WebHdfsReader 和 hdfs URI 校验。分离逻辑 namespace/RPC authority 与 HTTP(S) 端点，路径/user.name 分别编码，按配置校验 namespace。
- 原生 libcurl GETFILESTATUS 原始 JSON 有界 1 MiB；OPEN 精确范围 1..8 MiB，检查 signed 范围、响应大小、HTTP 状态和短读。最多三次 HTTP(S) 重定向，HTTPS 不降级；连接/总超时，错误不带 URL/用户/正文。暂为 simple user，无 Kerberos/token/HA/IPv6。
- 新增 hdfs_transport，用 Python 标准库模拟独立 NameNode/DataNode，真实 C++ 客户端验证二进制字节、offset/length、UTF-8/百分号/空格/用户编码、状态响应，拒绝 404/403、短读/超长、重定向环与非 HTTP 协议、越界范围和非法路径/namespace。无 Hadoop 真实集群冒充验证。
- 环境预检：Java 命令存在，未找到 hadoop，Docker CLI 存在但 daemon 不可连接。未改动或启动外部服务；当前仍能继续协议与扫描适配工作，不构成整个 Goal 阻塞。
- 构建成功，开发聚焦 hdfs_transport 通过（2.59 秒）；文档完成后一次存储传输范围回归 hdfs_transport/immutable_file/s3_write 3/3 通过（5.15 秒，runs/hdfs-transport-regression.log）。没有重复全仓或 delivery 验证。
- 尚未将接口接入 FileIO/Task/SQL，更未完成 HDFS 写入或真实认证/TLS/多机测试。下一步提供 DuckDB 范围读取适配并贯穿 Worker，避免 Coordinator 全量下载转发。docs/hdfs.md 和 README 已明确当前边界，Goal 保持 active。


## 2026-10-22：DuckDB 到 WebHDFS 的进程内 Range 适配

- 新增 HdfsRangeBridge，以随机回环端口和临时路由把 DuckDB httpfs 的 HEAD/GET Range 转换为 WebHDFS 状态/范围读取；每块最多 8 MiB，支持单范围、后缀范围及完整 GET，不经 Coordinator 下载转发。此阶段是可独立运行的适配 API，未连接正式 Worker/SQL URI 路由。
- 状态 JSON 严格要求 FILE、非负整数长度/mtime、合法可选 fileId、无重复字段；注册身份后每次响应前/每块交付前检查变化，失败关闭或截断响应，不能将错误页混作数据。临时 URL 不作持久身份，必须保留 bridge 生命周期。
- 真实 DuckDB 生成十万行 Parquet，经模拟 NameNode/DataNode 和桥接执行过滤，双向 EXCEPT ALL 与本地结果一致，确认上游有非零 offset Range。覆盖 directory/symlink、负数/字符串长度、错误 fileId、重复字段、读取中 mtime 变化和短读拒绝。
- 构建及初始 HDFS 聚焦通过（3.08 秒）。生产代码最终范围回归 hdfs_transport/immutable_file/s3_write/executor 4/4 通过（7.48 秒）。随后修正测试依赖分层：无扩展只注册纯传输测试，有离线 httpfs 才注册 hdfs_bridge；因测试制品改变，仅复验拆分后的 HDFS 两项，2/2 通过（3.62 秒，runs/hdfs-bridge-final.log），没有重复其他回归或 delivery。
- 当前每桥串行服务，无共享缓存；在途 WebHDFS 调用关闭仍可能等待原 60 秒超时，未接即时取消。状态比较不是内容摘要或快照保证。正式 FileIO/Task/Worker 接入、真实 HDFS/认证/多机仍待完成，Goal 保持 active。


## 2026-10-22：WebHDFS 与范围适配层的协作取消

- WebHdfsReader 新增跨线程、永久 request_stop，副本共享停止状态；派发前和返回后检查，libcurl progress 回调中断在途请求。取消作为 Cancelled 传播，不能将已取消读当作成功返回；不同查询须创建独立 reader。
- HdfsRangeBridge 新增 request_stop，联动 reader、内部 DuckDB 元信息执行器、当前客户端 socket 和服务循环；析构先停止再回收线程，取消后拒绝新文件注册。仍需在后续 Worker 接入时绑定任务取消回调。
- 测试使用服务端请求进入标记再取消，覆盖停顿中的 GETFILESTATUS、DataNode OPEN 及 reader 副本的永久停止且无后续派发。真实 DuckDB Parquet 查询停顿后取消 bridge，查询失败、拒绝新注册和线程销毁均在 3 秒测试窗口内完成。
- 构建成功，开发期 HDFS 两项聚焦通过（4.77 秒）。最终代码/文档完成后一次 hdfs_transport/hdfs_bridge/executor 范围回归 3/3 通过（4.94 秒，runs/hdfs-cancel-regression.log），未重复全仓或 delivery。
- 这是已观察到的本地停顿 I/O 取消，不宣称所有 DNS/TLS/认证系统调用都满足硬实时延迟。正式 HDFS FileIO/Task/Worker/SQL 扫描、真实集群、写入与多机验证仍待推进，Goal active。


## 2026-10-22：HDFS 任务 URI 与读取取消接入

- Task/逻辑计划/执行图接受精确 HDFS URI；execute_task 使用进程配置创建独立范围桥，逻辑 URI 留在协议中，临时 URL 仅用于节点内 DuckDB。HDFS-only 读取不依赖 S3 配置。
- DuckDBExecutor 永久停止可关联任务资源回调；注册与停止同步，迟注册不遗漏取消，任务结束同步注销再释放 bridge。Worker 现有停止入口可传到 WebHDFS。
- 扩展既有 HDFS 测试覆盖 TaskSpec 往返、真实任务读取与结果发布、NULL/双向 EXCEPT ALL，以及 DataNode 停顿时取消且不发布结果；本地聚焦通过。独立 Worker 进程 RPC/重试、Catalog/FileIO/SQL 表发现及真实 HDFS 尚待验证和实现。
- 最终构建通过；一次完整 CTest 回归 17/17 通过（103.99 秒，`runs/hdfs-task-regression.log`），覆盖现有网络失败/重试、S3/Iceberg 提交与新 HDFS 任务读取。未重复 quick 或 delivery。Goal 保持 active。


## 2026-10-22：FileIO 持久身份与进程读取位置分离

- 新增 canonical_uri 接口，扫描计划按持久身份去重并保存 local/S3/HDFS 输入；footer、Schema 和字段 ID 检查才解析 scan_location。GC 引用集合也保留持久身份，读取 manifest 时单独解析。
- append/overwrite 复用的 manifest 描述使用持久身份，Avro/blob 访问使用读取位置。本地与 S3 现有行为保持一致，为 HDFS 临时桥接 URL 建立边界。
- 测试别名 FileIO 让逻辑 URI 和实际读取位置不同，验证数据文件身份、统计信息、SQL 编译及历史引用遍历。不是实际 HDFS Catalog 集成；其递归 manifest 读取、CLI 和独立 Worker 验证仍待完成。
- 构建通过；最终范围回归 catalog_gc/catalog_service/catalog/iceberg_scan/s3_scan/iceberg_encoding/s3_table_write 共 7/7 通过（48.99 秒，`runs/fileio-identity-regression.log`）。未重复网络/执行器或 delivery 验证。Goal 保持 active。


## 2026-10-22：Iceberg manifest 逐层经过 FileIO

- 扫描器显式从固定 metadata JSON 选择当前 snapshot，读取 manifest-list 和各 Avro manifest；每个地址先保留 canonical_uri，再通过 scan_location 读取。移除规划时 iceberg_metadata 递归调用和临时 JSON 文件，阻止后端地址映射被绕过。
- v2 status/content 判定、删除条目跳过、重复 manifest/存活文件拒绝、缺失或歧义 snapshot 拒绝及遍历上限均由扫描器执行。仍拒绝 delete files、非 Parquet 及缺少 v2 content 字段的旧 manifest。
- 别名 FileIO 测试确认两层 Avro 访问均经过接口，主动拒绝读取时错误必须传播；现有 PyIceberg fixture 与 DuckDB Iceberg 独立对照继续覆盖 append/overwrite、空快照、NULL/重复行和历史快照。
- 构建和开发期 iceberg_scan 聚焦通过；最终 catalog_gc/s3_table_write/iceberg_encoding/s3_scan/iceberg_scan 范围回归 5/5 通过（45.36 秒，`runs/manifest-fileio-regression.log`）。后续继续 HdfsFileIO、Catalog/CLI 接入与真实进程测试，Goal active。


## 2026-10-22：HdfsFileIO 读取适配

- 实现独立 HdfsFileIO，持有临时目录、范围桥与 URI 路由缓存；canonical_uri 限定配置 namespace，不触发 I/O。configure 仅加载 httpfs，read_metadata 使用有界原生 WebHDFS 读取。
- 元信息先验证 FILE 和 1..8 MiB，再精确读取并复核状态；跨 namespace、空/超限、短读和变化均失败。停止后拒绝元信息和已缓存地址，析构先回收 bridge 再清理目录；调用方负责生命周期和 FileIO 取消。
- 扩展既有模拟服务测试，覆盖元信息原始字节、无 OPEN 的大小拒绝、namespace 零请求拒绝、变化/短读，以及通过实际 FileIO 读取 Parquet 并与单机 DuckDB 对照。开发聚焦 HDFS 2/2 通过（8.34 秒）。Catalog URI、SQL 命令行、真实 Worker RPC 和 HDFS 集群验证仍待推进。
- 最终构建通过，HDFS 两项、Iceberg/S3 scan 和 executor 范围回归 5/5 通过（26.67 秒，`runs/hdfs-fileio-regression.log`）；未重复 quick/delivery。Goal active。


## 2026-10-22：HDFS Catalog 与 SQL 入口

- Catalog 对象身份/引用索引接受规范 HDFS URI；SQL/explain 的 --storage hdfs 创建 HdfsFileIO，引用回填按元信息 URI 自动选后端。HDFS INSERT 在派发前明确拒绝，不落入 local 写入分支。
- Catalog 测试覆盖 HDFS 提交/引用索引以及非法路径不改变状态。模拟 WebHDFS + 独立 Catalog/Worker/CLI 测试覆盖空表 explain、COUNT=0、回填和 INSERT 提前拒绝；非空 Worker HDFS 读取与故障尚待验证。
- 首次进程测试脚本误把 endpoint 文件的会话字段当成地址，导致 invalid integer；修正为读取首字段后 HDFS 聚焦通过（4.73 秒）。这是测试脚本问题，未改生产协议。
- 最终范围回归 HDFS 两项、Catalog 三项、S3/Iceberg scan 共 7/7 通过（29.22 秒，`runs/hdfs-cli-regression.log`）；无残留测试服务，Goal active。


## 2026-10-22：非空 HDFS Iceberg 独立进程验证

- 扩展模拟服务为按路径返回对象，生成两份真实 Parquet、Avro manifest/list，并保留 revision 1 空表元信息；Catalog revision 2 指向非空表，全链路使用 HDFS 逻辑 URI。
- 独立 Catalog/Worker/CLI 执行 SELECT *，输出与六行 VALUES 基准双向 EXCEPT ALL 一致，覆盖重复行、NULL 和负数。Worker 独立 simple user 标记证明其直接 OPEN 两份 Parquet；引用回填保留五个 HDFS 对象身份。
- 对 Worker 数据读取注入短读，验证查询失败不发布结果；移除故障后同一 Worker 新查询恢复且结果一致。开发聚焦通过（7.93 秒）。没有修改生产代码；这不是实际 HDFS、多机、Worker 崩溃重启或 RPC 取消验证。
- 最终 HDFS 范围回归 2/2 通过（11.27 秒，`runs/hdfs-nonempty-regression.log`）；未重复未改动模块或 delivery。后续继续 HDFS 取消/恢复和可用真实环境验证，Goal active。


## 2026-10-22：独立 Worker 的 HDFS RPC 取消

- 模拟 DataNode 对 Worker 的 Parquet OPEN 停顿并留下进入标记；测试随后发送 RPC 取消，覆盖重复取消、cancelled 终态、attempt 目录/槽位回收、迟到 attempt 去重和关闭 query 后拒绝提交。
- 首次测试发现 Worker 在 3 秒窗口后仍 running 且持有目录/槽位。关闭 HDFS 本机桥接连接的 httpfs 内部重试后通过；HDFS 任务和 HdfsFileIO.configure 设置 http_retries=0，分布式重试保留在调度器。混合 HDFS/S3 执行器同样受此会话设置影响，纯 S3 不变。
- 修复后的聚焦测试通过（8.11 秒），取消与清理在 3 秒测试窗口内完成；后续同一 Worker 查询恢复正确。真实 HDFS、HA、进程崩溃重启和多机仍未验证。
- 最终范围回归 HDFS 两项、S3/Iceberg scan、task_protocol、scheduler_retry、network_cluster 共 7/7 通过（74.96 秒，`runs/hdfs-rpc-cancel-regression.log`），未重复 quick/delivery。Goal active。


## 2026-10-22：S3 上传协作取消，为 Worker 直传准备

- 检查路线图后修正 D/E 状态摘要的过期描述：表事务、INSERT、HDFS 读与 Broadcast 均已有实现。下一实现重点为 Worker 直传；当前仍经 Coordinator 上传，不能宣称这一缺口已解决。
- publish_s3_file 增加可选原子停止标志，保持现有调用兼容。发送前取消抛 Cancelled；发出请求后取消按 PublicationUncertain 保留待确认对象，不返回成功回执、自动删除或重试。libcurl progress 回调中断在途请求。
- Moto 实际存储对象后延迟响应，测试等待服务端已存储标记再取消；3 秒窗口内返回不确定结果，对象保留且后续完整 GET 校验通过。发送前取消用不存在的本地路径证明在文件读取前退出、无 PUT。开发聚焦通过（3.87 秒）。本地摘要计算不可中断，未声明真实 DNS/TLS 硬实时保证。
- 最终 S3 publication/table_write 与 Iceberg 编码/事务范围回归 3/3 通过（30.82 秒，`runs/s3-publish-cancel-regression.log`）；Goal active。下一步把上传能力接入 Worker 与 Catalog 预留/回执生命周期。


## 2026-10-22：预留校验、S3 发布与 Catalog 回执入口

- 新增 publish_reserved_s3_file，绑定 Prepared 写入、准确 URI 归属和选中文件摘要。发布后摘要一致才登记 Catalog 回执，不能据文件发布宣称表提交。
- 新建 S3 表写入路径实际调用该入口，恢复仍沿用原有流程；缺少预留、abort、源文件变化在 PUT 前拒绝，既存远端对象不认领。PUT 后回执/取消失败按不确定结果保留，不自动删除。
- 原生测试通过真实 Catalog RPC + Moto 检查拒绝请求无 PUT、成功回执、外部同内容对象拒绝，以及回执已存储但响应损坏时保留可恢复状态。开发聚焦通过（5.41 秒）。该预检查不是租约，Worker 直传 RPC 仍待接线。
- 最终 Catalog 三项、S3 publication/table_write 与 Iceberg 编码/事务范围回归 6/6 通过（34.29 秒，`runs/catalog-publication-regression.log`）；Goal active。


## 2026-10-22：Worker WriteTable S3 发布 RPC

- RemoteTask v3 增加 Catalog/request_id/预留 URI 发布目标，仅 WriteTable 可用，旧 v1/v2 保持；serve 回调调用预留发布入口，任务在原槽位中输出→直接上传→登记回执→发布 succeeded。当前 SQL Coordinator 尚未生成 v3 目标。
- 取消/关闭 query 设置上传停止标志。Worker 在 session/publications 下保存数据副本及请求，独立于任务清理；成功、失败和不确定上传都保留，自动恢复/释放、断电验证仍待完成。
- 独立真实 Worker + Catalog RPC + Moto 测试覆盖直传、回执、零文件转发、无预留零 PUT、重复 attempt 不重跑，以及远端已存储后的取消和副本保留。聚焦通过（6.62 秒）。首次测试辅助程序缺信号头文件导致构建失败；误启动的旧二进制测试不计入验证，已修复并重新构建。
- 最终完整 CTest 回归 17/17 通过（111.51 秒，`runs/worker-publication-regression.log`）。下一步将 Coordinator 选中 Attempt 与远端数据描述/提交衔接，并实现保留副本的恢复与释放；Goal active。


## 2026-10-22：Coordinator 远端成功 Attempt 交接

- execute_table_remote 通过 prepare 回调按 attempt 预留并下发目标，防止跨尝试 URI 复用；成功结果经过 confirm 回调核对 Catalog 回执，最后只发布选中的远端文件描述。
- WriteTable 结果不再 mirror/download 到 Coordinator；中间 Exchange 路径保留。selected-remote.txt 保存任务身份、Catalog/request/URI、大小/行数/SHA 和 Worker/incarnation，使用终态锁保证已接受取消不发布成功清单。
- 双任务真实 Worker/Moto 聚焦通过（8.15 秒）：两个不同对象、files_sent=0、Coordinator 无 Parquet；坏回执摘要拒绝且无 marker。尚未接远端清单读取恢复、manifest/提交和 SQL INSERT；未选中对象及保留副本清理仍需后续完成。

- Coordinator 交接版本最终完整回归 17/17 通过（110.74 秒，`runs/coordinator-publication-regression.log`）。

## 2026-10-22：远端交接清单恢复读取

- 新增 read_remote_table_outputs，调用方必须提供预期 query、Schema、Catalog/request 和可信回执查询回调；有界读取并检查文件稳定性，严格拒绝重复任务/URI、跨阶段、非法数字、尾随内容和摘要不符。
- 全部结构检查完成后才核对 Catalog 回执；不会访问 Worker 或转发 Parquet，也不会据 marker 直接提交表。行数/Schema 的实际文件验证与 SQL INSERT 接线仍待后续完成。
- 扩展真实 Worker/Catalog/Moto 测试，覆盖恢复往返及 query/request/Schema 错配、尾随内容、摘要篡改、负计数、重复任务与截断。首次构建发现测试误用 Schema 成员，修正为现有 vector 接口后重新构建；旧二进制未用于验证。
- 范围回归中 Catalog/服务/GC/network_cluster 四项通过；S3 异常清单测试暴露故障注入写入只读 marker 失败且未检查。测试增加 owner_write 权限并检查写入结果后，单独重跑 s3_write 通过（6.82 秒，`runs/remote-selection-restore-s3.log`）。其余四项的生产代码未变化，不重复运行；先前失败记录保留在 `runs/remote-selection-restore-regression.log`。Goal active。

## 2026-10-22：远端 Parquet 提交前内容验证

- 当前 append 仍要求本地副本；先补 inspect_published_iceberg_parquet，让后续远端提交直接使用经过验证的 URI/rows/bytes。无本地复制，检查类型、列名、field ID、必填 NULL、行数和实际摘要。
- 抽出内部流式 SHA-256 实现，供本地 fingerprint 与原生 S3 回执验证复用；verify_s3_receipt 以固定内存 GET 比对大小/SHA，HTTP 与传输故障拒绝通过。
- 对远端数据前后各做一次完整 GET，保留不可变键前提并明确网络成本；不宣称外部覆盖写隔离，也不据检查成功提交表。开发聚焦通过（7.71 秒），之后补充 required NULL 与摘要不匹配用例；远端 append/SQL INSERT 接线仍待完成。
- 最终完整回归 17/17 通过（113.21 秒，`runs/remote-parquet-validation-regression.log`）。复核发现共享头文件 OpenSSL 分支函数名误改并修正；macOS 上使用 OpenSSL 独立编译/运行分段 abc 标准摘要用例通过（不是 Linux 整机验证）。最终重新构建，fingerprint/s3_write 两个对象文件与完整回归版本 SHA-256 完全一致，未重复回归。最初全局取消 Apple 宏导致系统头文件报错，改为先加载系统头文件再选择摘要分支；属于验证方法问题。Goal active。

## 2026-10-22：已发布 S3 数据进入 Iceberg 提交

- 新增 append_published_s3 / overwrite_published_s3，检查同一写入请求的预留归属和准确回执，保留原始 Worker URI，实际校验 Parquet 后直接生成 manifest。Coordinator 不复制/重新上传数据，仅发布日志与表元数据。
- 新增 PUBLISHED 日志模式及 resume-write 解析，完整生成恢复重查远端内容，复用引用封存、CAS 和提交幂等；不要求本地源文件。部分生成仍不自动续做，reclaim-s3 明确尚不支持该模式；SQL INSERT 接线下一步完成。
- 真实 Catalog + Moto 聚焦通过（21.00 秒）：提交请求丢失后删除本地源文件，远端对象被覆盖时拒绝恢复，修复后恢复及重复提交只增加一个版本；独立 PyIceberg 验证 append 为 21 行、overwrite 为 3 行且历史快照可读，元数据目录无 Parquet。之后补充回执摘要错配拒绝用例。
- 最终事务/Catalog/S3 范围回归 6/6 通过（39.75 秒，`runs/published-table-commit-regression.log`），包含摘要错配拒绝、实际对象覆盖拒绝和无本地源文件恢复。Goal active。

## 2026-10-22：S3 SQL INSERT Worker 直写接线

- S3 INSERT 在派发前固定目标 Catalog 写入意图，每个实际 Attempt 预留独立 prefix/data 对象并下发 v3 发布目标。Worker 上传并登记回执后才报告成功，Coordinator 校验选中远端清单并调用 append_published_s3；local INSERT 保留本地交接。
- 真实 CLI/Catalog/双 Worker/Moto 聚焦通过（21.04 秒）：查询和提交目录无 Parquet，数据对象实际存在；提交请求中断后关闭 Worker、删除查询目录、重启 Catalog，恢复与重复恢复保持单次提交，独立 PyIceberg 检查当前及历史快照。
- 提交校验仍读取 S3 内容，不声明 Coordinator 零数据流量。操作日志确认之前的中断和部分生成恢复、未选中对象及 Worker 副本回收仍未解决；无真实 AWS 或物理多机验证。
- 最终完整回归 17/17 通过（113.36 秒，`runs/sql-insert-direct-regression.log`），未重复 quick/delivery。下一步为无本地数据副本的孤儿回收及 Worker 保留副本释放，Goal active。

## 2026-10-22：无本地副本的 S3 孤儿回收

- 新增 remove_s3_receipt：完整 GET 大小/SHA 校验后，使用同一响应 ETag 条件删除；拒绝版本化、内容不符、读失败和删除前替换，未知删除结果允许在冻结状态下重试。旧本地逐字节校验共用已有条件删除逻辑。
- PUBLISHED 模式 reclaim-s3 解析并确认操作日志，执行 Catalog abort/fence 后处理该请求全部已确认且无引用对象，含未选中 Attempt；保留日志与未确认预留。无需本地数据副本，已提交请求拒绝删除。无日志放弃和 Worker 本地副本释放仍待实现。
- 开发聚焦 2/2 通过（30.20 秒），覆盖本地副本删除后的回收、重复调用、摘要/长度不符、403、版本化和 GET 后覆盖的条件删除保护，以及 PyIceberg 验证提交表未受影响；随后补充未选中确认文件/未确认预留用例。
- 最终 S3/事务/Catalog/本地发布范围回归 7/7 通过（42.26 秒，`runs/remote-reclaim-regression.log`）；回收包含一个已确认未选中对象，重复调用正确统计 absent，操作日志与未确认预留保留，已提交表仍可独立读取。Goal active。

## 2026-10-22：无操作日志的请求级放弃

- 新增 reclaim_s3_request 和 reclaim-s3-request CLI，先核对请求状态/S3 预留，再执行不可逆的 abort、全历史引用检查和持久 orphan fence，仅按准确 Catalog 回执条件删除。无需本地目录或日志，不扫描前缀；若存在远端日志也可回收，未确认对象继续保留。
- 集成用例在发布后、创建操作日志前停止，删除本地源文件，随后回收三个已确认对象并保留实际存在的未确认对象；Catalog 重启后重复回收、未知请求/已提交请求拒绝，以及已提交表独立读取一并验证。Worker 副本释放和未确认上传协调仍待完成。
- 最终事务/Catalog/S3 范围回归 6/6 通过（42.23 秒，`runs/request-reclaim-regression.log`）。用例确认无操作目录仍可放弃、Catalog 重启后重复回收返回 absent、未确认对象保留且已提交表不受影响。Goal active。

## 2026-10-22：已提交 Worker 发布副本释放

- 新增 incarnation/attempt 绑定的 release_publication RPC；仅 closed/drained query 可以释放，重新读取保存的发布请求，检查 Committed、Catalog 回执、本地摘要及远端完整 GET。通过后重命名再删除，重复请求可完成清理；检查失败保留副本。
- S3 INSERT 成功提交后尝试释放选中副本，清理失败不改变已提交结果。Prepared/Aborted/不确定上传、旧 incarnation 和 resume-write 后的副本仍需后续协调，不宣称断电恢复保证。
- 新增真实 Worker 测试：未关闭/未提交拒绝、旧 incarnation 拒绝、本地内容变化拒绝、提交后释放和重复释放；另用独立 CLI 的空 INSERT 验证提交后副本消失且 PyIceberg 读表正确。
- 释放 RPC 聚焦通过；初始空 INSERT 用例使用不支持的 WHERE false，在前端拒绝，改为已支持的列比较构造空结果后通过。最终完整回归 17/17 通过（119.68 秒，`runs/worker-release-regression.log`），包含真实提交后的 Worker 副本消失与独立读表检查。Goal active。

## 2026-10-22：提交后清理的独立重试入口

- 新增 release-publication CLI，使用 Worker endpoint/incarnation/query/stage/task/attempt 定位原副本，严格解析 uint32 编号，调用已有 Worker 释放校验。不会自行关闭查询、修改提交状态或删除 S3 对象。
- 扩展真实 Worker 测试，使用独立 CLI 释放及重复释放；负数/溢出编号拒绝且副本保留。文档说明从 selected-remote.txt 提取参数以及 resume-write 后的清理方式；旧进程副本仍不支持。
- 最终 INSERT/S3 发布/网络集群范围回归 3/3 通过（73.94 秒，`runs/publication-release-cli-regression.log`），含独立释放命令与重复执行。Goal active。

## 2026-10-22：Worker 重启后的已提交副本释放

- Worker 根目录加入生命周期排他 flock，并对新会话写入锁版本标记；同根第二进程拒绝启动。旧会话释放 RPC 11/CLI 绑定当前和旧 incarnation，要求同根锁所有权及旧标记，再复用提交/回执/内容检查；未带标记的历史会话不猜测旧进程存活状态。
- 测试真实子 Worker 发布后强制终止，同目录重启；拒绝同根并行 Worker、未提交旧副本和移走锁标记的旧会话，提交后释放并重复调用。此入口不清理旧任务目录，不处理 Aborted/不确定上传，依赖本地文件系统与协作锁约定。
- 重启释放开发聚焦通过（8.52 秒）；最终完整回归 17/17 通过（118.05 秒，`runs/previous-publication-release-regression.log`）。Goal active。

## 2026-10-22：放弃请求回收后的 Worker 副本释放

- serve 释放检查扩展至 Aborted：必须匹配持久回执、本地摘要、Catalog 孤儿冻结及远端无版本 HEAD 404。远端仍存在时保留，回收后可释放；不在释放 RPC 中删除远端对象。
- 新增 s3_object_absent，严格区别成功 404 与对象存在/权限/传输错误，拒绝带版本标记的响应；仅观察当前不存在，不宣称远端写入隔离。未确认上传即使已 Aborted 仍保留恢复副本。
- 扩展真实 Worker/Moto 测试覆盖放弃但对象仍存在、Catalog 冻结并回收后释放、重复释放，以及取消/无预留产生的未确认副本不释放。
- 最终 S3/事务/Catalog/网络范围回归 7/7 通过（87.63 秒，`runs/aborted-publication-release-regression.log`），覆盖对象存在保留、回收后释放、未确认放弃副本保留及 HEAD 403/版本化拒绝。Goal active。

## 2026-10-22：成功 PUT 的持久证据与登记重放

- publish_reserved_s3_file 增加可选 durable_receipt，Worker 实际传入 uploaded.receipt：确认 PUT 成功后、Catalog 登记前不可变发布，记录请求/URI/大小/SHA。未知 PUT 结果不生成成功证据；已存在回执拒绝再次上传。
- 新增 reconcile_reserved_s3_file，只允许 Prepared+准确归属，验证回执稳定性、本地摘要和远端完整内容后幂等重放登记，不发 PUT、不恢复任务成功、不提交表。尚需 Worker 恢复 RPC/CLI；PUT 回应丢失或落回执前崩溃窗口仍保留待协调。
- 测试在 Catalog 登记落库之前丢弃请求，验证持久回执存在、无证据拒绝、两次重放仅一条登记/一次 PUT，Aborted 后拒绝恢复。
- 最终 S3/事务/Catalog 范围回归 6/6 通过（44.92 秒，`runs/upload-receipt-regression.log`），包含登记落库前丢失与无重复 PUT 的重放校验。Goal active。

## 2026-10-22：Worker 发布登记恢复 RPC/CLI

- 接入 reconcile-publication 与 reconcile-previous-publication（RPC 12/13），复用当前查询关闭/退出检查和旧会话根锁证明；从保存的原始请求选择 Catalog，调用成功 PUT 回执重放。不存在证据时报错，成功仍保留目录，不更改任务状态或表提交状态。
- 真实 Worker 在上传后、Catalog 落库前丢失登记，通过独立 CLI 两次恢复，检查一次 PUT/一次任务执行/一条回执；未关闭和 Aborted 请求拒绝。旧 Worker 重启后亦验证同一重放入口。PUT 响应丢失窗口及完整 Coordinator 中断恢复仍待推进。
- 最终完整回归 17/17 通过（122.24 秒，`runs/worker-publication-reconcile-regression.log`），验证真实子进程登记恢复、重复请求无额外 PUT/执行和旧会话重放。Goal active。

## 2026-10-22：PUT 响应丢失的标识核验恢复

- Worker 上传前持久保存带随机 256 位标识的意图，再把标识作为签名对象元数据随条件 PUT 发布。无成功回执时恢复函数检查原意图及同次 GET 的标识/大小/SHA，精确匹配后补登记；已有意图拒绝新 PUT。
- 测试通过 Moto 真正存储对象但返回 503，验证仅一次 PUT、标识持久存在、两次恢复仅一条回执；改动本地标识拒绝，外来同内容无标识对象拒绝认领。签名断言继续覆盖自定义元数据头。
- 此机制依赖可信目录和协作不可变存储键；不恢复无意图旧上传、不改变 Aborted 状态，也不自动重建 Coordinator 计划或选中集合。
- 最终 S3/事务/Catalog 范围回归 6/6 通过（46.13 秒，`runs/uncertain-put-reconcile-regression.log`），验证响应丢失后的标识恢复和外来同内容对象拒绝。Goal active。

## 2026-10-22：真实 Worker 的未知 PUT 结果恢复验证

- 原始 request.remote 改为关闭暂存文件后经 publish_local_file 同步并不可变发布，再进入上传阶段；不再只依赖 ofstream close。上传意图和成功回执继续沿用不可变发布。此改动提高重启恢复身份的持久性，但未进行物理断电验证。
- 扩展真实 Worker/Catalog/Moto/CLI 场景：S3 实际存储后返回 503，Worker 任务失败且无成功回执，仅保留上传前意图；关闭查询后通过 reconcile-publication 重放两次，验证一次 PUT/一次任务执行/一条 Catalog 回执、保留恢复目录且不提交表。
- 修正阶段 D 摘要中 Worker 直写仍待实现的过期描述。其余完整目标继续推进，下一主线为 Coordinator 中断恢复及性能分项测量。
- 最终 INSERT/S3/网络范围回归 3/3 通过（75.91 秒，`runs/worker-uncertain-put-regression.log`），实际 Worker 未知 PUT 结果经 CLI 恢复，保持一次上传和一次执行。已确认 ExecutionPlan 尚无持久化编解码，下一步为固定快照/阶段图保存后推进 Coordinator 中断恢复。Goal active。

## 2026-10-22：执行计划持久化

- 新增版本化执行计划编解码及不可变文件发布，保存原查询身份、固定快照、完整 Schema/SQL、分区规则、Stage/Task 和输入依赖。Coordinator 在任务派发前写入 execution.plan。
- 解码限定大小和条目数，拒绝错误身份、格式错误及无效图；恢复不访问 Catalog。测试覆盖本地/S3/HDFS/空输入、聚合/Broadcast/写入计划，以及保存后的分支 DAG 在新查询中真实执行。
- 该步骤不恢复 attempt/选中集合/进行中的事务；下一步仍需 Coordinator 运行状态检查点与续跑协议。
- 最终完整回归 17/17 通过（123.72 秒，`runs/plan-checkpoint-regression.log`）；新增 codec 拒绝用例和已保存分支 DAG 的真实网络重执行均通过。Goal active，尚未证明原查询中断续跑或物理多机恢复。

## 2026-10-22：Attempt 预留与派发日志

- 派发前先持久保存 attempt 身份、Worker 地址和 incarnation，再调用写入目标准备，保存完整不可变请求，最后才允许 submit。关闭了只有内存编号及未同步请求文件的恢复窗口。
- 新增有界日志读取接口；reservation-only 仍消耗编号，完整请求仍可能有未知提交结果。拒绝孤立请求、身份不符、错误查询和错误格式；临时文件不作为已派发证据。
- 测试检查真实网络查询的全部 attempt 日志，并覆盖准备中断形态、不可覆盖、孤立请求和不匹配身份。恢复调度/选中集合持久化仍待实现。
- 最终完整回归 17/17 通过（124.67 秒，`runs/attempt-checkpoint-regression.log`）。真实查询日志与派发历史一致；预留但未准备、孤立请求、身份不符和不可覆盖用例通过。未进行物理断电验证，也尚未接管旧查询；Goal active。

## 2026-10-22：Coordinator 恢复所有权及状态读取

- 新查询持有带 query 身份的目录锁；恢复必须获取原锁并核对来源标识，不自动接管活跃 Coordinator，也不对无锁旧目录推断可恢复。
- 新增持锁状态读取，组合固定计划与 attempt 日志，核对请求与计划、计算包含 reservation-only 的 attempt 编号水位。仍未实现选中结果恢复或自动续跑。
- 新增独立进程持锁/SIGKILL/重新获取测试，以及错误 query、日志越界到其他任务、请求 SQL 与计划不符、符号链接锁等拒绝测试。
- 聚焦进程退出测试通过；最终完整回归 18/18 通过（126.24 秒，`runs/coordinator-ownership-regression.log`），包含真实 Coordinator 持锁拒绝恢复及独立进程 SIGKILL 后读取恢复记录。选中结果日志与原查询续跑仍未完成，Goal active。

## 2026-10-22：Attempt 选中与失效日志

- 结果通过镜像验收/远端写入确认后，先发布不可变 selected 记录，再更新内存选择；重算前先发布旧 attempt 的 invalidated 记录。
- 恢复读取关联 reservation/request，检查结果身份、操作、完整分区、对象 key 和写入摘要；返回历史选择及明确失效位，不宣称数据仍可用。
- 测试覆盖选择与仅预留状态区分、异常 artifact/摘要、不可覆盖、孤立失效记录，以及真实 Shuffle 丢失重算时的持久失效记录。自动续跑、终态和 lineage 版本恢复仍待完善。
- 最终完整回归 18/18 通过（129.14 秒，`runs/selection-checkpoint-regression.log`）。包含真实 Shuffle 丢失后的持久失效核验及 checkpoint 选择读取/拒绝用例；未声称已实现数据重新核验或原查询自动续跑，Goal active。

## 2026-10-22：恢复输入的生产者版本核验

- 持锁恢复读取新增 input_attempts，关联每个保存的消费者输入与精确生产者 attempt。核对 stage/task/partition、对象 key、Worker、字节数和镜像 key，拒绝单个消费者混用同一生产任务的不同版本。
- 本地输入 key 按计划重建，并核对原 depot 地址一致性；历史失效保持原依赖，不自动重绑定。文件内容及远端可用性仍需后续核验。
- 测试覆盖有效历史依赖、后续失效、外来 key/Worker/字节数/镜像，以及实际分支 DAG 执行后的恢复边核验。
- 最终恢复/网络范围回归 2/2 通过（46.68 秒，`runs/recovery-lineage-regression.log`）。真实分支 DAG 的 8 条生产者输入边读取正确；错误 key/Worker/字节数/镜像均拒绝。该轮仅修改恢复读取，未重复执行无关存储回归。自动续跑及实际数据可用性核验仍未完成，Goal active。

## 2026-10-22：选中镜像摘要与恢复核验

- 选择日志升级 v2，普通输出在验收后保存每个文件 SHA-256，远端表写入保存已确认摘要；v1 可读取但缺摘要镜像不可直接复用。
- 新增持锁本地镜像核验接口，检查大小、摘要及稳定普通文件，明确拒绝缺失、同大小篡改、符号链接、未选中和已失效输出。通过后返回本地 manifest，不派发或提交。
- 使用实际 DuckDB Parquet 验证完整文件、同大小损坏、缺失、符号链接及恢复原文件；镜像核验增加一遍本地读取，自动取回和续跑仍待完成。
- 最终恢复/网络/HDFS/S3 范围回归 5/5 通过（90.20 秒，`runs/mirror-verification-regression.log`）。实际 Parquet 完整镜像通过，同大小损坏、缺失、符号链接、失效及未选中输出均不可复用。远端取回与原查询续跑仍未实现，Goal active。

## 2026-10-22：原 Worker 选中结果取回

- 新增持锁远端取回，核对原 incarnation 和结果 manifest，下载后核对每个输出 SHA/大小，再同步发布本地文件和 manifest；不重新提交任务。
- 真实 Worker 测试覆盖无本地镜像时成功取回、错误 incarnation、同大小远端损坏、文件缺失及失效拒绝；检查执行次数仍为 1，失败没有发布部分结果。
- 原 Worker 不可用时仍需 lineage 重算；缓存扫描、终态处理和原查询续跑尚未完成。
- 最终恢复/网络范围回归 2/2 通过（47.26 秒，`runs/remote-selection-fetch-regression.log`）。真实 Worker 的全部选中分区成功取回且摘要一致；错误 incarnation、损坏、缺失和失效均不返回结果，执行次数保持 1。Goal active。

## 2026-10-22：持久终态意图

- 接受取消前保存 cancelled，最终结果及表交接发布前保存 publishing，异常路径在无意图时尝试保存 failed；不可覆盖既有意图，普通最终结果使用同步不可变发布。
- 恢复读取携带终态意图，阻止已取消/失败/进入发布的查询继续本地复用或远端取回；只有暂存意图及已清理但无终态记录的目录拒绝推断。
- 测试覆盖幂等、冲突、错误 query、暂存中断形态和三种终态恢复限制；网络测试核对取消返回前及失败/成功路径的持久记录。publishing 不等于发布成功，自动核对和续跑仍待实现。
- 最终恢复/网络/HDFS/S3 范围回归 5/5 通过（89.78 秒，`runs/query-terminal-fence-regression.log`），验证取消返回前的持久意图和成功/失败路径；当前仍缺自动终态核对及原查询续跑，Goal active。

## 2026-10-22：发布内容回执与结果核对

- 最终发布前保存绑定 query/固定目标/大小/SHA 的不可变回执；恢复在持锁状态核验目标内容，区分普通结果和表交接标记。
- 测试覆盖只有回执但未发布、正常发布、同大小篡改、符号链接、错误身份、格式错误和三种目标；真实分布式 DAG 完成后可核对结果发布。
- 表交接发布不等于表事务提交；未确认目标的自动补发、Catalog 提交核对与完整查询续跑仍待推进。
- 最终恢复/网络/HDFS/S3 范围回归 5/5 通过（90.79 秒，`runs/publication-outcome-regression.log`），验证回执不等于发布、损坏/错身份拒绝及真实分布式结果发布核对。自动续跑及未确认发布的补发仍待完成，Goal active。

## 2026-10-22：中断发布补发与 CLI

- 新增 recover-publication JOB QUERY，在排他锁和 publishing 意图下核对已有目标，或从原固定暂存文件补发摘要一致的目标；重复调用直接核对，拒绝覆盖冲突文件/符号链接。
- 发布异常或终态不确定时保留普通结果暂存文件；明确取消/失败继续清理。补发保留原暂存证据，不执行任务或提交表。
- 三种目标通过独立 CLI 测试补发及重复核对，覆盖锁冲突、错误 query、暂存缺失/损坏和目标冲突。未完成任务续跑仍待实现。
- 最终恢复/网络/HDFS/S3 范围回归 5/5 通过（90.49 秒，`runs/publication-resume-regression.log`）。独立 CLI 验证三种目标补发与重复核对，错误身份/锁冲突/错误暂存/冲突目标均拒绝。未完成 Stage 和 attempt 的原查询续跑仍待实现，Goal active。

## 2026-10-22：原执行上下文与输入核验

- 保存原执行模式、重试预算/超时、depot 地址及本地源摘要，避免恢复时重置预算、混淆表交接模式或读取改变后的源文件。
- 持锁读取绑定计划源集合与原 depot，验证日志编号在原预算内；本地输入另提供显式内容核验。旧目录保留诊断读取，缺少上下文不能推断执行设置。
- 测试覆盖非默认设置往返、重复源去重、错误模式/身份/源集合、不可覆盖、同大小输入变化、缺失及尾随格式错误，真实分支查询验证上下文保留。调度器接管尚待接入。
- 最终恢复/网络/HDFS/S3 范围回归 5/5 通过（92.39 秒，`runs/execution-context-regression.log`），验证实际查询上下文、非默认预算/超时及同大小源文件改写拒绝。尚未接入原查询自动调度接管，Goal active。

## 2026-10-22：普通查询同机自动续跑

- 接入 resume-query JOB QUERY WORKER... 与 NetworkCoordinator::resume，持原目录锁恢复相同 query、计划、源摘要和重试预算，重新绑定原 depot 地址。
- 选中结果按本地摘要核验、原 Worker 取回、失效后重算处理；未知尝试不视为成功，新增编号高于已预留水位。保留原计划/上下文并追加事件，查询完成清理取回缓存。
- 实际子进程执行中 SIGKILL 后，独立 CLI 续跑；测试覆盖本地复用、远端取回和双份输出丢失后的生产者重算，并对照单机结果、检查 attempt 编号及终态拒绝。
- 初始本地复用路径聚焦网络回归通过（49.86 秒，runs/query-resume-focused.log）；扩展故障路径后进入最终回归。表交接模式、跨机器地址迁移和反复恢复仍未完成验证，Goal active。
- 首轮最终回归 17/18 通过，网络测试真实 SIGKILL 捕获未发布 reservation.tmp 与恢复分配碰撞（不是环境故障）。修复为持锁隔离未发布暂存文件，保留证据且不将其视为已派发；增加确定性残留暂存用例，再运行受影响的恢复/网络验证。
- 修复后受影响的恢复/网络回归 2/2 通过（53.29 秒，`runs/query-resume-repair-regression.log`）；三次独立 SIGKILL 分别验证本地复用、远端取回、双份丢失重算，并验证未发布暂存隔离。首轮其余 17 项已通过，未重复无关测试。普通查询同机续跑已打通，表交接事务续跑及跨机验证仍未完成，Goal active。

## 2026-10-22：连续恢复与预算耗尽验证

- 扩展真实子进程故障测试：原 Coordinator 和首次 resume 均在消费者运行时被杀，第二次 resume 应沿用 attempt 2、复用生产者并对照单机结果。
- 新增原预算为 2 的同样中断序列，要求恢复失败、持久 failed、不分配超预算 attempt、不发布最终结果。
- 本轮针对现有续跑实现补充故障证据，不改变正常执行实现；验证范围为同机聚合，表事务/跨机仍待推进。
- 最终网络范围回归 1/1 通过（55.39 秒，`runs/repeated-query-resume-regression.log`）。连续两次 SIGKILL 后第三个 attempt 完成且生产者只执行一次尝试；原预算 2 时恢复正确失败，无超预算编号和最终结果。正常执行代码未变，未重复其他范围回归。Goal active。

## 2026-10-22：本地 WriteTable 交接续跑

- 新增 resume-table-handoff CLI 和 resume_table API，仅恢复 local_table 上下文，保持原身份、预算及选中结果核验，发布交接清单而不提交 Catalog。
- 扩展真实 Coordinator SIGKILL 测试为 WriteTable sink，经独立 CLI 续跑，读取并验证双分区交接文件，与单机聚合结果对照；普通查询/表交接模式交叉调用必须拒绝。
- remote_table 仍需恢复 Catalog 发布回调，不将本地交接完成等同于事务恢复。
- 处理 WriteTable 完成后的交接生成中断窗口：无正式清单的半成品目录与 manifest 暂存文件隔离留存，避免恢复生成时撞名；存在正式清单但缺发布意图则拒绝。故障测试构造半交接文件并核验保留。
- 首轮范围回归 4/5 通过，网络故障测试捕获不可变发布器在 link/unlink 间被 SIGKILL，留下内部硬链接暂存名导致恢复读取拒绝。修复为严格识别该内部命名并隔离保留，正式日志继续校验；新增确定性硬链接残留用例，重跑受影响验证。
- 修复后恢复/网络回归 2/2 通过（58.53 秒，`runs/table-handoff-resume-repair.log`）；真实 WriteTable 子进程中断后经独立 CLI 生成双分区交接，内容对照单机一致，半交接和内部发布硬链接残留均隔离保留。其余 4 项在首轮已通过，未重复无关验证。远端表事务续跑仍待接入，Goal active。

## 2026-10-22：INSERT 提交上下文持久化

- SQL INSERT 在 Catalog 写入或任务派发前保存原 query、Catalog 地址、目标表身份/版本、request ID、快照时间、存储前缀和本地目录，避免恢复时重新生成事务身份。
- 严格读取绑定 query 和目标 Schema，拒绝截断、尾随内容、溢出、错误模式和重复发布。记录不是提交成功证明，也尚未接入远端 Coordinator 续跑。
- 启动后、执行计划保存前的中断窗口仍可能只有 INSERT 上下文；下一步需要贯通完整检查点与 Catalog 回调恢复。
- 最终 INSERT 上下文/Catalog/检查点/网络/S3 写入范围回归 5/5 通过（86.48 秒，`runs/insert-context-regression.log`）。真实 S3 INSERT 的提交响应丢失路径验证原上下文保留；单测覆盖 local/S3 往返及损坏/错误绑定拒绝。远端表事务续跑和多机验证仍待推进，Goal active。

## 2026-10-22：远端表交接续跑

- 新增 resume-remote-handoff，通过原目录锁内读取 INSERT 上下文、核对原 Prepared 请求及不可变 Catalog payload，恢复预留/回执回调。
- 已选中 S3 sink 保留原 URI/摘要，未确认尝试按原水位派发新编号；中间结果仍按本地/远端/重算路径恢复。仅发布远端交接，不宣称表提交完成。
- 真实 SIGKILL 用例验证选中输出保留、未确认尝试升级和错误 request ID 派发前拒绝。首轮聚焦测试发现故障夹具的相关 range 产生 2 GiB 数组，超过 Worker 256 MiB 限额；将夹具改为流式常量 range，不放宽运行时内存限制。
- 最终完整回归 19/19 通过（155.66 秒，`runs/remote-handoff-regression.log`）。真实 Coordinator SIGKILL 后，独立 CLI 复用原选中 S3 分区并以 attempt 1 完成未确认分区，输出与单机 DuckDB 对照一致；错误 request ID 在恢复变更前拒绝，交接完成未产生 Catalog commit。真实多机和恢复交接到表事务提交仍未完成，Goal active。

## 2026-10-22：恢复远端交接到原 Iceberg append

- 新增 commit-recovered-insert：持 query 锁核对 remote_table/publishing、原上下文和发布回执，使用原快照/request/选中文件重放 append，不派发任务。
- 已提交请求允许精确核对回执与操作日志后返回原提交结果；调度续跑仍只允许 Prepared，请求已提交不会再次派发。
- 扩展真实 SIGKILL 恢复用例，提交响应丢失后重复 CLI 核对 revision、提交次数、当前/历史行数及任务日志不变。部分元信息生成中断与 Worker 副本清理仍沿用既有限制。
- 最终 S3 写入/INSERT 上下文/Catalog/检查点范围回归 5/5 通过（41.50 秒，`runs/recovered-insert-commit-regression.log`）。真实 Coordinator 被杀后续跑交接，再丢失成功提交响应；连续两次恢复均返回 revision 12，Catalog 仅一条该 request 提交，当前表 5 行、历史表 3 行，任务日志不变。损坏交接标记和未发布交接在生成 append 目录前拒绝。Goal active。

## 2026-10-22：恢复提交后的选中副本释放

- commit-recovered-insert 在明确拿到原提交结果后，按原 Worker incarnation 关闭/排空查询并释放选中 publication 副本；使用原 RPC 超时，单项失败报告待清理但不改写提交结果。
- 测试覆盖提交响应丢失前后副本保留、确认后删除、重复释放，以及 Worker 离线时仍返回原 revision。未选中/未知上传与远端 S3 数据保留。
- 最终 S3 恢复写入/Catalog/上下文范围回归 3/3 通过（30.20 秒，`runs/recovered-insert-cleanup-regression.log`）。提交响应丢失后两个选中副本仍在，确认重放后均删除；再次重放无清理错误，杀掉 Worker 后仍成功返回 revision 12 并报告 cleanup pending，Catalog 仅一次提交且任务日志不变。Goal active。

## 2026-10-22：已封存生成结果的元信息发布恢复

- 在最终 metadata 文件名发布前，持久化原 metadata candidate 和绑定 journal/data/manifest/list/metadata 摘要的 generation.receipt。
- 重放时若最终文件缺失，核对整组原始字节后发布原 candidate，不重新运行 SELECT 或生成随机 Avro 内容；未封存或内容改变仍拒绝。
- S3 overwrite 测试构造已封存但最终名称缺失的状态，删除原 SELECT 输入，先验证 manifest 篡改拒绝，再恢复原字节并核对提交结果。封存前的部分生成仍待推进。
- 最终 S3 写入/本地 Iceberg/Catalog GC/上下文范围回归 5/5 通过（48.45 秒，`runs/sealed-generation-regression.log`）。构造的已封存/最终名称缺失状态在源输入删除后仍恢复成功；同大小 manifest 篡改在发布前拒绝，还原后沿用原 metadata/Avro 字节，远端对象摘要不变。此轮不是该窗口的真实 SIGKILL 证明；封存前部分生成尚未恢复，Goal active。

## 2026-10-22：已发布输入的 manifest 阶段续写

- 为 PUBLISHED S3 写入增加 manifest/list 阶段回执，封存原 journal、Avro 摘要及 manifest 描述；恢复固定原快照和已确认数据，复用原 Avro 字节并生成缺失的后续元信息。
- 恢复使用新暂存目录，保留中断证据；缺回执、封存文件丢失或内容改变均拒绝。直接 SELECT/本地导入的更早部分生成仍未放开。
- 故障代理依次丢失 manifest/list 的 Catalog 确认响应，验证各阶段断点和原字节不变，并继续验证最终提交响应丢失后的幂等恢复。
- 首轮范围回归 5/6 通过；S3 用例故障代理错误要求文件确认 RPC 返回提交用的 ok，而实际成功状态为 recorded，导致未记录预期断点。诊断后修正测试代理，不放宽运行时校验。
- 修复后受影响 S3 写入/共用代理的 Iceberg 编码回归 2/2 通过（47.50 秒，`runs/manifest-stage-recovery-repair.log`）；其余范围首轮已通过。依次丢失 manifest、list、commit 成功响应后完成原 request，manifest/list 字节不变，篡改 manifest 时拒绝继续，最终仅一次提交。Goal active。

## 2026-10-22：操作日志之后、manifest 之前的续写

- PUBLISHED 输入在原 journal 存在、尚无 manifest/list/metadata 输出且 Catalog 无相关发布记录时，可从原选中数据继续生成元信息，保持 request/snapshot/时间和固定表版本。
- 存在无回执输出或已确认元信息却缺本地证据时拒绝，保留原文件；不覆盖不确定的 Avro。
- 扩展故障链为 journal、manifest、list、commit 确认依次丢失；注入无回执 manifest 验证拒绝且内容保持，再移除测试注入物继续原事务。
- 最终 S3 写入/本地 Iceberg/Catalog GC 范围回归 4/4 通过（50.35 秒，`runs/early-metadata-recovery-regression.log`）。同一请求连续经历 journal、manifest、list、commit 确认丢失后只提交一次；原 journal/Avro 字节保持，注入无回执 manifest 时拒绝且保留。未发布 journal 以及 Avro 文件存在但回执未封存的窗口仍待处理，Goal active。

## 2026-10-22：Avro 回执先于正式名称发布

- PUBLISHED 写入改为 candidate 持久化、阶段回执持久化、正式 manifest/list 发布；正式名缺失但回执存在时可校验原 candidate 后补发。
- 测试分别移除正式 manifest/list，篡改 candidate 验证拒绝且正式名保持缺失，还原后继续原请求，验证原 Avro 内容和单次提交。
- candidate 生成后但回执保存前的窗口仍保留不确定文件，未自动采用；本轮缺正式名称状态是构造验证。
- 最终 S3 写入/编码兼容/本地 Iceberg/Catalog GC 范围回归 5/5 通过（60.82 秒，`runs/avro-candidate-recovery-regression.log`）。分别删除正式 manifest/list 后，候选摘要变化阻止补发，恢复原候选可完成原事务，正式 Avro 字节未变。验证为构造正式名称缺失并结合实际 RPC 故障注入，非此窗口真实 SIGKILL。Goal active。

## 2026-10-22：原操作日志发布前的意图恢复

- PUBLISHED append writer 在 begin_write 前持久化完整 operation.intent；正式日志缺失时，只有意图精确匹配且没有后续元信息文件才允许在新暂存目录重建原日志。
- 已提交却丢失日志、意图改变、出现后续生成证据、缺意图的目录均不自动重建。
- 测试在 journal 确认丢失后构造 intent-only 状态，验证意图篡改和后续证据拒绝；还原后沿用原字节，继续多阶段故障恢复及单次提交。
- 最终 S3 写入/本地 Iceberg/Catalog GC 范围回归 4/4 通过（50.75 秒，`runs/operation-intent-recovery-regression.log`）。构造 intent-only 状态后，意图改变和后续产物均拒绝重建；还原后原 journal 字节保持，继续 manifest/list/commit 响应丢失链并仅提交一次。未持久化意图和无回执候选窗口仍保留拒绝，Goal active。

## 2026-10-22：元信息阶段真实 SIGKILL 与锁接管验证

- 仅扩展测试代理：在 Catalog 已成功确认 journal、manifest、list 后暂扣回复，分别杀掉真实 commit-recovered-insert 进程，再用同一请求继续恢复。
- 每次暂扣期间发起并发恢复，要求原 query 锁拒绝第二个写入进程；SIGKILL 后新进程应接管已释放的锁，沿用原日志/Avro 内容。
- 保留原候选篡改/正式名称缺失构造验证与最终 commit 响应丢失、单次提交和副本清理检查。没有改动正常写入实现。
- 最终 S3 事务恢复及共用故障代理的 Iceberg 编码回归 2/2 通过（40.81 秒，`runs/metadata-sigkill-regression.log`）。journal/manifest/list 确认后暂扣回复期间并发恢复均被锁拒绝；三个真实写入进程分别 SIGKILL 后，原请求最终只提交一次，原文件字节保持。正式名称缺失/意图变更用例仍是构造状态；无回执候选及真实多机验证仍待完成，Goal active。

## 2026-10-22：无回执私有候选的隔离与重试

- 原意图一致、无正式文件/回执且无对应或后续 Catalog 确认时，允许把未发布 manifest/list candidate 持久化复制到独立隔离目录，再删除并同步活动名称，重新生成该阶段。
- 已封存 Avro 继续按原摘要复用；无回执正式文件仍拒绝。不采用旧候选内容，不删除远端对象。
- 测试在阶段间注入无回执候选，验证原字节保留到隔离目录，新阶段生成后继续真实 SIGKILL 和最终单次提交链。
- 最终 S3 写入/编码兼容/本地 Iceberg/Catalog GC 范围回归 5/5 通过（61.07 秒，`runs/unsealed-candidate-retry-regression.log`）。注入的两个无回执私有候选均按原字节留在独立隔离目录，随后生成新阶段并完成原事务；已封存字节不变、真实 SIGKILL 锁接管和单次提交继续通过。未对该隔离过程的断电持久性做物理故障验证，真实多机仍未验证，Goal active。

## 2026-10-22：可重复聚合基准入口

- 新增 worker-stats 只读 JSON 命令和 benchmark_cluster.py：启动独立本机 Worker 或使用指定外部 Worker，生成确定性 NULL/重复键输入，逐轮与同版本 DuckDB 做 EXCEPT ALL 核对。
- 报告保存端到端耗时、输入/结果大小、Worker incarnation 与发送文件/字节/执行次数差值；排除重启和额外执行的污染，不把总发送字节称作 Shuffle 字节。
- 初次单机 loopback 两轮验证通过：3×50000 行、4 分区、2 Worker，每轮 7 次执行。单机中位数约 0.0115 秒，分布式端到端约 0.3013 秒；小数据结果体现调度/传输等固定成本，不是多机加速或容量证据。
- 原始报告：runs/aggregate-benchmark-initial/report.json。纯计算/存储/Shuffle/Coordinator CPU/提交耗时、峰值内存与冷缓存仍未采集。Goal active。
- 最终 CLI 网络范围回归 1/1 通过（56.53 秒，`runs/benchmark-cli-regression.log`）。随后仅增强基准报告保留二进制 SHA-256 和计数前后原始快照，再运行最终脚本三轮：全部结果一致，中位单机 0.00715 秒、分布式端到端 0.26856 秒（`runs/aggregate-benchmark-v1/report.json`）。引擎代码未再变化，未重复网络回归。外部 Worker 路径及真实多机尚未验证，Goal active。

## 2026-10-22：Worker 完成尝试分阶段计时

- 增加独立版本化 timings RPC，不改旧 stats 协议；累计完成/失败/取消尝试的输入拉取、任务执行、表发布及总墙钟纳秒，清理任务后保留计数。
- worker-stats JSON 和基准报告接入原始前后快照及差值，校验完成尝试数；网络取消测试和 S3 发布测试检查计时存在与非重叠边界。
- DuckDB 任务耗时含扫描与写出，Worker 发布不等于表提交；并发尝试的时间之和不是查询延迟。真实多机、纯计算/存储/Shuffle/提交分解仍未完成。
- 最终完整回归 19/19 通过（150.92 秒，`runs/worker-timings-regression.log`）。S3 发布阶段计时、取消尝试累计、清理后计数保留均通过。
- 独立运行三轮 15 万行基准全部对照一致，每轮 7 个完成尝试；端到端中位约 0.2496 秒。按轮先合计各 Worker 再取中位：输入拉取 10.47 ms、任务执行 40.37 ms、总执行 89.63 ms；只读聚合 publication=0。它们是并发尝试累计墙钟，不能与端到端相减当作 Coordinator 开销。报告 `runs/aggregate-benchmark-timings/report.json`，Goal active。

## 2026-10-22：按计划来源拆分输入传输

- Remote v4 显式标注 source/exchange/unknown，Coordinator 从计划边赋值，恢复按原计划验证；旧 v1–v3 保留 unknown，不按文件名猜测。
- timings v2 细分累计输入拉取时间和完整逻辑输入字节；旧 stats 不变，旧 timings 读取兼容。Exchange 包括 Broadcast，非纯 hash Shuffle；失败部分传输和镜像流量未算入该字节数。
- 基准增加 source 总字节与原输入精确匹配、Exchange 非零、unknown 为零检查；网络用例补协议往返与非法来源拒绝。
- 最终完整回归 19/19 通过（149.77 秒，`runs/input-origin-regression.log`），随后独立运行三轮 15 万行基准，全部与单机 DuckDB 的多重集结果一致。每轮完成 7 个尝试，source=85,728 字节（与输入文件总大小相同）、Exchange=31,314 字节、unknown=0。
- 报告 `runs/aggregate-benchmark-origins/report.json`：端到端中位 0.27579 秒，单机基线中位 0.01238 秒；按轮合计各 Worker 再取中位，source 拉取 2.94 ms、Exchange 拉取 6.46 ms、任务执行 64.55 ms。以上为本机 loopback、累计尝试墙钟和成功逻辑下载字节，不代表物理网络总量或真实多机性能。对象存储内部读取、纯计算、Coordinator 和表提交开销仍需进一步拆分，Goal active。

## 2026-10-22：Coordinator 墙钟阶段计量

- 成功执行后输出 best-effort coordinator-timings.json，拆分准备、Stage 调度与等待、最终拉取、结果/表交接发布、清理；失败不以诊断文件证明成功，恢复报告只描述本次成功调用。
- 基准保留每轮原始 Coordinator 计时，验证非负整数及阶段和不超过总时间。Stage 包含 Worker 等待，finish 包含最终 DuckDB 物化，均不能解释为纯 Coordinator CPU；构造、SQL 规划和后续 Catalog 提交仍在边界之外。
- 最终范围回归 4/4 通过（94.60 秒，`runs/coordinator-timings-regression.log`），覆盖网络集群及崩溃恢复、S3 表写入、checkpoint、聚合。独立三轮 15 万行基准全部与 DuckDB 结果一致，计时边界校验通过，报告 `runs/aggregate-benchmark-coordinator/report.json`。
- 本机三轮各项中位：setup 7.74 ms、stages 169.87 ms、final_fetch 0.05 ms、finish 12.55 ms、cleanup 51.10 ms；execute 总计 244.31 ms，CLI 端到端 272.67 ms。各项中位不要求相加等于总计中位。清理已是可观测延迟，尚未定位其内部成本；真实多机与纯 CPU/存储/提交计量仍未完成，Goal active。

## 2026-10-22：文件服务停止显式唤醒

- 从 Coordinator cleanup 追到 NetworkServer 接入线程，发现停止依赖 100 ms poll 超时；新增私有 socket pair 的 EOF 唤醒，保持 join handlers 后删除镜像的顺序。
- listener 非阻塞防止就绪状态变化导致 accept 卡住；接收连接显式恢复阻塞模式，兼容 BSD 继承标志差异；停止后拒绝新连接，保留原 poll 超时兜底。
- 最终完整回归 19/19 通过（131.57 秒，`runs/server-stop-wakeup-regression.log`）。独立三轮 15 万行基准结果均与 DuckDB 一致，报告 `runs/aggregate-benchmark-stop-wakeup/report.json`。
- 与上一轮同规模本机基准相比，cleanup 中位从 51.10 ms 降至 24.10 ms，CLI 端到端中位从 272.67 ms 降至 225.26 ms。新 cleanup 三轮为 13.91/25.75/24.10 ms；这只是先后运行的三轮观测，不是受控统计性能承诺。Worker 关闭 RPC、DuckDB 销毁及本地删除仍计入 cleanup，未宣称消除全部清理成本。Goal active，真实多机、存储内部与提交计量仍待完成。

## 2026-10-22：停止条件变量的丢失唤醒修复

- NetworkServer 析构原先在等待者互斥锁外更新 stopping 并通知，存在检查谓词与进入等待之间丢失通知的窗口。改为持有同一 mutex 更新，再通知；保留接入线程 EOF 唤醒及 handler join 顺序。
- network_cluster 增加 40 次服务/Worker 生命周期检查，分别覆盖立即停止与完成 health RPC 后停止；CTest 超时为挂起提供上限。这是并发回归覆盖，不声称穷尽所有线程交错。
- 最终范围回归 3/3 通过（80.19 秒，`runs/server-stop-condition-regression.log`），覆盖新增生命周期检查、网络集群恢复、Catalog 服务与 S3 表写入。没有为本次同步正确性修复重复性能基准；上一轮数字不作为新二进制性能测量。Goal active。

## 2026-10-22：表提交调用计量

- append/overwrite 的三条正常/恢复/已提交重放出口统一记录 prepare_ns、commit_rpc_ns、total_ns、revision 和 replay；仅成功响应后写诊断，不改变事务判定或失败语义。
- prepare 包含本次 write_table 内部生成、发布、校验与引用封存；commit RPC 包含传输和服务端工作，不是纯 CPU，也不含此前分布式执行或之后 Worker 副本释放。
- S3 表写入测试校验正常 INSERT（replay=false）及提交响应丢失后的恢复（replay=true）的计时字段和阶段加和。
- 最终范围回归 4/4 通过（42.38 秒，`runs/commit-timings-regression.log`），包括 S3 正常提交与未知结果恢复的计量断言、Iceberg 编码/写入、Catalog 和 INSERT 恢复上下文。此轮验证计量语义，不将故障注入测试耗时作为提交性能基准；真实多机与存储/纯计算拆分仍未完成，Goal active。

## 2026-10-22：HDFS transport 读取计量

- WebHdfsReader 与 HdfsRangeBridge 提供共享计数快照，区分元信息/范围请求次数和耗时、失败次数及完整成功范围字节；成功任务把计数连同任务身份输出到 Worker 日志。
- transport 测试校验成功请求字节/次数、reader 副本共享，以及取消请求的失败计数和零成功字节。实时多字段快照非原子，精确验证在请求结束后进行。
- 这些耗时与 DuckDB 任务执行重叠，不是独立可相加阶段；不覆盖 S3、解码纯计算或物理网络总量。
- 最终范围回归 4/4 通过（12.90 秒，`runs/hdfs-metrics-regression.log`），覆盖 transport 正常/取消计量断言、DuckDB HDFS 桥接、任务协议与聚合。使用 WebHDFS mock，尚未验证真实 HDFS 集群或多机，Goal active。

## 2026-10-22：S3 扫描 profiling 能力实测

- 新增 scripts/probe_storage_profile.py，固定 DuckDB 1.4.3，在独立连接比较本地 Parquet 与 Moto S3 的同一 50,000 行数据，保留两个原始 JSON profile 和汇总。实际运行通过：两条路径均扫描 50,000 行，1,000 行聚合结果完全一致。
- 实测 210,290 字节文件对应 total_bytes_read 为本地 768、S3 193,902，不能把 profiler 字段替代物理网络总量；扫描时间仍混合解码执行，cpu_time 不是 OS CPU，buffer peak 不是 RSS。报告 runs/storage-profile-probe/report.json。
- 这是 Python API 的指标语义预检，尚未接入原生 Worker；未为纯探测脚本重跑引擎回归。下一步原生可选 profiling 应保留原始指标与边界，不把它包装成纯存储耗时。Goal active。

## 2026-10-22：原生任务可选 profiling

- 增加进程环境开关 CSPARK_PROFILE_TASKS=1，只围绕主要 CTAS 计算语句采集原始 DuckDB JSON；成功后随尝试目录发布，校验和 COPY 不覆盖该文件。
- 原生 task 测试读取 JSON 验证实际扫描 13 行和计算语句身份，同时保留原结果行数/分区验证。开关默认关闭，不进入任务协议；集中收集尚未实现，正常清理仍删除 profile。
- 开启 profiling 的最终范围回归 4/4 通过（70.39 秒，`runs/native-profile-regression.log`），覆盖原生 JSON 断言、S3 扫描、HDFS 桥接与网络故障/恢复。未把 profile scan timing 当作纯存储耗时，未做真实多机性能声明。Goal active。

## 2026-10-22：Coordinator 收集选中尝试 profile

- 新增 incarnation/attempt 绑定的有界 profile RPC，路径来自注册任务、最大 8 MiB；与 cleanup 串行读取，未启用返回空，非成功尝试拒绝。
- Coordinator 显式开启 profiling 时，在选中尝试后收集到 job/profiles，失败仅诊断；不影响选中结果，不触发重试。旧 checkpoint 已选中尝试暂不补采，可能存在缺口。
- 基准启用同一开关时，验证正常清理后 profile 数量等于任务数、每份为主计算语句，并在报告保存路径。
- 开启 profiling/收集的最终范围回归 2/2 通过（82.07 秒，runs/profile-collection-regression.log），覆盖 S3 表写入与网络恢复。之后独立三轮 15 万行基准全部结果一致，每轮 7 个 profile，共 21 份在查询清理后保留且 JSON/语句检查通过（runs/aggregate-benchmark-profiles/report.json）。这是 loopback 实测，不宣称真实多机，也不将 profiling 开销混入未开启时的性能结论。Goal active。

## 2026-10-22：恢复选中尝试的 profile 补采

- Coordinator 恢复普通结果或 S3 已发布选中结果时，保留已有诊断；缺失时按 checkpoint 原 Worker endpoint/incarnation 和完整 attempt 请求补采。失败仍不影响恢复，不把诊断当作结果证明。
- 真实 Coordinator SIGKILL 测试删除选中 producer 的本地 profile，验证 resume 在清理前补回；同时测试 profile RPC 拒绝错误 incarnation 和未知 attempt。
- 最终开启 profiling 的范围回归 2/2 通过（82.64 秒，runs/profile-recovery-regression.log）。普通查询 SIGKILL 后缺失 profile 补回及 RPC 身份拒绝断言通过，S3 写入/恢复原用例通过；未专门断言 S3 profile 内容，未声称不可用 Worker 的诊断可恢复。Goal active。

## 2026-10-22：选中尝试算子摘要

- scripts/summarize_profiles.py 按未失效 selected 文件过滤诊断，按 operator_type 累计非递归 operator_timing，避免嵌套 cpu_time 重复计算；明确缺失列表、覆盖状态以及单尝试 buffer peak 最大值的口径。
- 五项聚焦测试通过：计量字段、失效尝试排除、缺失显式报告、歧义选择拒绝、非有限值拒绝。该工具不替代 checkpoint 验证，要求查询记录静止后使用。
- 基准嵌入每轮摘要，独立三轮 15 万行实际运行全部与 DuckDB 结果一致，每轮 7/7 profiles 覆盖。报告 runs/aggregate-benchmark-profile-summary/report.json；按轮汇总后取中位：TABLE_SCAN 5.338 ms、HASH_GROUP_BY 1.892 ms、PERFECT_HASH_GROUP_BY 0.422 ms、PROJECTION 0.083 ms、CREATE_TABLE_AS 0.220 ms。这些是算子累计指标，不是纯 I/O/OS CPU 或查询墙钟拆分。
- 本轮仅新增分析脚本并接入基准，未更改引擎，未重复引擎回归。真实多机与独立物理存储/CPU 测量仍待验证，Goal active。

## 2026-10-22：Worker 操作系统 CPU 计量

- timings v3 增加进程 user/system CPU 累计计数，基于 getrusage(RUSAGE_SELF)，CLI 暴露 availability。旧 v1/v2 可读但不把占位零解释为测量零。
- 基准按独占 Worker、incarnation 不变的前后快照计算差值；网络生命周期测试验证计数跨取消/清理保留且单调。计数含网络/计算/发布/清理，非纯计算、非查询专属，不含子进程。
- 最终范围回归 2/2 通过（80.96 秒，runs/worker-cpu-regression.log）。不开 profiling 的独立三轮 15 万行基准全部对照一致；各轮 Worker user CPU 合计 57.188/56.138/54.321 ms，system CPU 合计 22.133/20.604/21.034 ms，端到端中位 197.21 ms（runs/aggregate-benchmark-worker-cpu/report.json）。CPU 累计可跨并发线程相加，但不能从墙钟扣除获得存储等待；真实多机与纯计算隔离仍未完成，Goal active。

## 2026-10-22：Coordinator 操作系统 CPU 区间

- coordinator-timings.json v2 增加 execute 到 cleanup 后的进程 user/system CPU 差值及 availability；失败采样不影响已发布结果。
- 区间覆盖同进程 depot 和最终 DuckDB 物化，不覆盖此前规划/构造或后续 commit。基准独立 CLI 避免嵌入式并行查询共享进程造成归属混淆；CPU 不用于与墙钟相减推算 I/O。
- 最终网络范围回归 1/1 通过（50.81 秒，runs/coordinator-cpu-regression.log）。不开 profiling 的三轮独立 15 万行基准全部与 DuckDB 一致，CPU 可用性及非负差值校验通过；Coordinator user CPU 中位 10.324 ms、system CPU 中位 24.850 ms，CLI 端到端中位 198.62 ms（runs/aggregate-benchmark-coordinator-cpu/report.json）。该结果为本机独立进程测量，非多机证明，Goal active。

## 2026-10-22：分布式 Join 基准

- benchmark_cluster.py 增加 --workload join 和 --right-rows，生成重复键/NULL/未匹配键，复用独占 Worker CPU、Coordinator 计时、输入/Exchange 字节、profile 和多重集正确性核对；记录结果行数，任务数按双侧源文件计算。
- 三轮左侧 15 万行、右侧 1000 行、4 分区的 profiled 实测全部通过，每轮结果 138,417 行、8 份 profile，源文件总 89,500 字节，Exchange 完整逻辑输入 87,987 字节；端到端中位 212.64 ms（runs/join-benchmark-initial/report.json）。此为本机双侧分区 Join，非 Broadcast 或多机性能证明。
- 空右表实测正确返回 0 行（runs/join-benchmark-empty/report.json）；默认聚合路径小规模检查通过（runs/aggregate-benchmark-join-script-check/report.json）。仅基准脚本变化，未重复引擎回归。下一步可在同一输入下对照 Broadcast/分区策略，Goal active。

## 2026-10-22：SQL Shuffle/Broadcast/Auto 对照

- 基准新增策略参数，SQL 三种策略共用同一绑定/计划入口；保留 legacy run-join 默认路径。记录实际计划规则和路径，按 Broadcast 左侧有效分区数核对任务数。
- SQL Shuffle/Broadcast 各三轮 15 万左行、1000 右行均对照正确，四个输入 Parquet 的 SHA-256 跨策略相同；结果均 138,417 行。Broadcast 7 个任务、Exchange 97,044 字节，Shuffle 8 个任务、Exchange 205,842 字节。端到端中位 295.33/301.06 ms，样本少且顺序运行，不声明稳定加速。
- Auto 单轮开启 profiling 验证实际选中 Broadcast，结果/计量/profile 完整；空右表 Broadcast 返回零行。证据 runs/join-benchmark-broadcast、runs/join-benchmark-sql-shuffle、runs/join-benchmark-auto、runs/join-benchmark-broadcast-empty 下 report.json。仅基准变化，未重复引擎回归；多机及 Auto 大表回退性能仍未验证，Goal active。

## 2026-10-22：Auto 行数边界实测

- 基准新增 --expect-join-strategy，实际计划不符即失败；保存 strategy_reason 以核对真实统计量和选择原因。
- 同一左侧 2000 行、3 分区，右侧 100000 行实际 Broadcast，100001 行实际 Shuffle，输出分别 184506/184507 行，均与单机 DuckDB 多重集一致。两个右表 stored_bytes 同为 151529，验证切换来自行数条件。
- 证据 runs/join-auto-row-limit/report.json 与 runs/join-auto-row-over-limit/report.json；Exchange 分别 313516/212182 逻辑字节。该实验不证明阈值最优，也未覆盖 stored-byte/fanout 边界；仅修改基准，无引擎回归重复。Goal active。

## 2026-10-22：Auto 扇出与整数边界回归

- 核实现有 frontend 测试已覆盖 8 MiB 单表边界和 8/9 路 64 MiB 广播估算边界，未重复制造相同测试。
- 新增 9 文件/8 分区按实际 8 个 probe 选择 Broadcast；9 路下 7456540 字节接受、7456541 字节回退；UINT64_MAX 统计量安全回退。均检查实际阶段操作，扇出场景同时检查 Join task 数与 EXPLAIN。
- 构建通过，最终 frontend 范围回归 1/1 通过（0.62 秒，runs/auto-transfer-boundary-regression.log）。这是规划统计量边界验证，不能替代真实压缩数据的内存或多机传输验证；引擎实现未改变，Goal active。

## 2026-10-22：原生 Catalog/Iceberg/S3 直读基准

- 新增 scripts/benchmark_s3_scan.py：PyIceberg 生成真实 v2 表、Moto 存储、独立原生 Catalog/两个 Worker，SQL 按固定快照聚合；用本地同数据 DuckDB 做多重集对照，保留计划/profile/CPU 原始快照与摘要。
- 初次三轮通过后收紧 snapshot ID/metadata URI、完成尝试数、CPU availability 和 Exchange 非零校验，最终三轮 15 万行全部通过，每轮 7 个尝试、TCP source/unknown 字节均零、Exchange 30499 逻辑字节；端到端中位 468.57 ms。证据 runs/s3-scan-benchmark-v1/report.json。
- 不再仅有 Coordinator 分发文件的性能路径；但这是单机 Moto，物理 S3 流量、真实 S3 和真实多机仍未验证。本轮仅新增基准，无引擎代码变化，不重复引擎回归，Goal active。

## 2026-10-22：S3 服务端响应观测

- 新增 benchmark-only WSGI observer，按 Parquet/元信息与 HTTP 方法累计请求、响应 iterable 字节、处理墙钟和失败次数；快照要求无活跃请求，记录前后原始快照与差值。
- 三项聚焦测试通过，覆盖完整/部分响应、非成功状态和异常；三轮原生 S3 直读基准全部结果/快照/profile 校验通过。每轮 Parquet GET 9 次/108599 字节、HEAD 18 次，元信息 GET 5 次/17854 字节、HEAD 5 次，无失败（runs/s3-scan-http-observation/report.json）。
- 覆盖 Coordinator+Worker 总请求，未逐客户端归属；响应体产出不等于物理交付字节，服务端迭代耗时包含背压且并发累计，不与查询墙钟相加。仅基准/观测代码变化，未重复引擎回归，Goal active。

## 2026-10-22：S3 请求角色归属

- Moto fixture 按 Coordinator/Worker 配置不同虚拟 SigV4 ID，observer 仅输出预配置角色标签；未知身份归 unknown，不保存鉴权头或签名。查询区间出现 fixture/unknown 流量即失败。
- 四项 observer 聚焦测试通过；三轮 S3 基准全部结果/快照/计量通过。每轮 Coordinator Parquet GET 3 次/49152 响应体字节，Worker 合计 6 次/59447 字节；5 次元信息 GET 全部来自 Coordinator（runs/s3-scan-http-roles/report.json）。
- 当前 scan.cpp 在规划时调用 parquet_statistics、DESCRIBE/read_parquet 和 parquet_schema 校验，Coordinator 数据文件请求有源码依据。零 TCP source 字节不等于 Coordinator 对 S3 无读取；也未据此声称其扫描全表或转发原始数据。Goal active。

## 2026-10-22：Linux DuckDB 核心依赖准备

- bootstrap_duckdb.py 增加 Linux amd64/arm64 平台选择，固定官方 v1.4.3 资产 SHA-256/尺寸；跨平台准备必须指定独立 destination，禁止覆盖默认本机依赖，分片缓存按资产隔离。
- 校验值来源 https://api.github.com/repos/duckdb/duckdb/releases/tags/v1.4.3 ：amd64 3c7bb8d586d39ccce56442c3f6bafa97f53d7b6bb5405dac827442fcb31494aa（36042490 bytes）；arm64 2882ed153f620a7f185b232d13694d481db3458ad1e4c04a4775d97b60567b4a（33288758 bytes）。
- 两份官方归档均实际下载、通过固定哈希、解包，并再次缓存重用成功；file 确认分别为 x86-64/aarch64 ELF。macOS 原有缓存重用通过；平台映射/未知架构/跨平台无 destination 拒绝检查通过。
- Linux 扩展 pins、Linux 编译/运行和多机测试仍未完成；本轮是制品准备，不宣称平台支持已验证。已向用户询问可用测试环境，等待环境信息期间继续可独立推进的准备。Goal active。

### Linux DuckDB 扩展依赖准备

- 扩展 bootstrap 固定 DuckDB v1.4.3 的 Linux glibc amd64/arm64 Avro、Iceberg、httpfs 归档 SHA-256，支持 `--platform` 和独立 `--destination`；跨平台准备禁止覆盖本机默认目录。
- 六个 Linux 归档均已下载、校验和解压，ELF 架构与目标一致。校验值来自官方 HTTPS 制品的实际下载；不代表已完成 Linux 加载或签名验证。
- 已验证平台选择、跨平台覆盖保护，以及原有 macOS arm64 三个扩展在 DuckDB 1.4.3 中实际加载。此轮只修改依赖准备和说明，未重复引擎回归。
- Linux 编译、扩展加载、真实第三方存储和物理多机测试仍待目标环境验证。

### Linux ARM64 原生构建与运行验证

- 独立 Ubuntu 24.04 ARM64 虚拟机中重编译 parser 和引擎，使用已校验的 DuckDB 1.4.3 Linux 库及扩展；编译成功，无引擎代码改动。
- CTest 首轮 17/19；清除虚拟机继承代理后仅补验两个失败项，2/2 通过。19 项均有通过证据，环境失败日志保留。
- 150,000 行聚合三轮对照通过，每轮 7/7 profiles；完整环境和证据说明见 `docs/linux-validation.md`。
- 仍未完成 Linux AMD64、真实第三方存储及物理多机验证。

### 真实单机 HDFS 验证

- 新增独立真实服务验证脚本，使用官方 SHA-512 校验后的 Hadoop 3.4.2 ARM64 与 Java 11，创建私有回环 NameNode/DataNode。
- 范围读取、十万行 Parquet、独立 Catalog/Worker 的非空 Iceberg SQL、逻辑引用身份及 Worker 直接 OPEN 的两端日志验证通过。
- 实际停止 DataNode 后任务失败且不发布输出；重启后新任务和新查询通过。引擎代码未变。
- 日志断言修正后完整脚本通过；证据与复现见 `docs/real-hdfs-validation.md`。物理多机、HA/认证以及真实 S3 仍待验证。

### 真实 S3 兼容服务及回收能力检查

- 新增 `scripts/test_real_s3.py`，独立 MinIO/Catalog/Worker，验证真实签名、条件 PUT、append/overwrite、历史快照、丢失提交响应后的幂等恢复与 SQL 结果。上述链路通过。
- MinIO `RELEASE.2025-09-07T16-13-09Z` 对错误 ETag 的 DELETE 返回 204 并删除对象。完整后端资格不通过，脚本退出 2，禁止据此宣称安全回收可用；未运行该后端的 cspark 回收。
- 源码/二进制摘要及两轮证据已保留，见 `docs/real-s3-validation.md`。AWS S3、符合条件删除契约的真实后端及物理多机仍待验证。

### 自定义 S3 端点的默认删除约束

- 将真实 MinIO 暴露的条件删除差异落实到引擎：自定义 `CSPARK_S3_ENDPOINT` 默认不能调用两个底层回收接口，拒绝发生在存储 I/O 前。
- `CSPARK_S3_CONDITIONAL_DELETE=true` 仅用于部署方已验证的后端；`false` 对所有端点禁用删除。内置 AWS 地址默认按 AWS 契约处理，不等于 AWS 实测完成。
- S3 发布/表写入范围回归 2/2，通过未配置、空值、关闭和非法配置的零请求检查，以及启用后的原有回收与竞争测试。
- Linux ARM64 + 真实 MinIO 验证默认拒绝且对象保留，读写/事务继续通过；后端条件 DELETE 仍不合格。新证据在 `runs/conditional-delete-guard/`，不覆盖之前的制品记录。

### 混合 macOS/Linux Worker 网络验证

- macOS Coordinator 调度 macOS 与 Linux VM 各一个 Worker，双向端点可达性通过，三个工作负载各三轮。
- 聚合、SQL Shuffle Join、SQL Broadcast Join 的九轮结果均与 DuckDB 相等，两个系统每轮均实际执行任务、读取源数据与 Exchange；profiles 全量收集。
- 布局、二进制摘要及报告位于 `runs/cross-os-validation/`，复现与指标见 `docs/benchmarking.md`。Worker 和私有 VM 已停止。
- 这是同一物理主机的混合系统验证，不替代物理多机或故障验证；通用报告的外部拓扑标签未被改写。

### 混合系统崩溃后的同查询恢复

- 测试夹具增加外部 Coordinator 地址和消费者状态查询；新驱动按实际 RPC running 状态中断 Coordinator，可等待专属外部 Worker 退出后在本机恢复。
- 实测 macOS Coordinator 与 Linux Worker 均被 SIGKILL。Mac 恢复 Worker 在同一 query ID 下复用 producer attempt 0 本地镜像，仅执行两个 consumer attempt 1；结果与 DuckDB 精确一致。
- 原有 `network_cluster` 回归 1/1 通过（45.74 秒），新跨系统故障测试通过；`runs/cross-os-recovery/` 保留状态、PID/命令核对、选择记录及输出。
- 尚未证明同场景的镜像同时丢失或物理多机故障。生产引擎未改动，故障注入仅在测试驱动中。

### 跨系统 Shuffle 副本全不可用后的重算

- 扩展远端恢复测试 `--lose-producer-mirror`：仅在外部 Worker 失联后移走本测试查询的生产者镜像，并保存字节摘要。
- 实测 Coordinator 与 Linux Worker 在消费者 running 时被 SIGKILL；本地镜像不可用后，macOS 恢复 Worker 失效 producer attempt 0 并选择 producer/consumer attempt 1。
- 恢复执行数为 3，source_bytes=399 与原始输入完全相等；结果包含 NULL、大整数等边界，与 DuckDB 精确一致。
- 证据位于 `runs/cross-os-lost-mirror/`。本轮只改变测试驱动，未重复未改变的引擎/网络回归；物理多机仍未验证。
