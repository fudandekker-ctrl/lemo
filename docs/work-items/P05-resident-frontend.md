# P05：PostgreSQL 常驻 frontend 实施记录

日期：2026-10-23。状态：完成；最终实现 `32de8d5`，完整回归 49/49 通过，交付见 [P05-result](P05-result.md)。起点为已完成并提交的 M02 `5185fd0`；未 push。用户参考 `/tmp/cspark-pg-frontend-design/DESIGN.md` 的长期约束已归入[标准设计 3.1](../history/architecture-snapshot-2026-10-27.md#31-常驻-pg-frontend实现约束)，本页仅记实现步骤与验证，不另立架构。

## 用户目标与完成门

复用 PG 连接协议、认证、会话、解析/绑定/改写及初始优化；业务查询转为 cspark 自有计划交 master/worker 执行，由 PG 协议返回有界批次、错误和取消。替代逐查询构建扩展/initdb/启动 PG/Python 的编译热路径。扩展优先，必要核心补丁须固定上游及摘要、说明扩展缺口并可重放。

完成前必须取得以下证据：可重复部署与常驻启动；psql/libpq 两客户端业务查询实际经 master/worker；SubmitPlan 不回编 SQL且同 ID 不同内容拒绝；分批结果的行/字节及缓冲上限；Catalog 固定读取、缓存/参数/Schema 组合；取消、timeout、提交响应丢失、完成竞态、断线、backend SIGKILL、master/worker 失败的清理；EXPLAIN 无计算、受控本地目录查询与业务路由分开；只读事务范围明确；Simple/Extended 各自列出实测能力。最后按仓库纪律做一次最终版本的完整回归，不能用下述交接试验代替最终交付。

## 已验证：顶层 CustomScan 交接门

测试扩展 `tests/frontend/pg_scan_probe.c` 仅识别测试 Schema 下的单列映射表，调用真实 standard_planner 后将根替换为无本地子扫描的 CustomScan。计划私有字段只有可复制 PG 节点；结果状态独立。它是合成结果源，不装入生产 frontend，不代表分布式链路或业务事务已实现。

`pg_custom_scan` 一次部署/启动 PG 17.4，随后同一 postmaster 中多次查询。真实 PG 协议客户端验证 Describe、Execute 限行 2/3/剩余、三次 64 行来源批次只提交一次；缓存计划多次执行、NULL、EXPLAIN-only 零提交、PG Error 后继续使用、CancelRequest、statement_timeout、第二个会话及 psql 文本结果。错误/事务回调验证活动计数归零。未宣称实际生产 Extended Query 已支持。

初次编译缺少声明 exprType 的 nodeFuncs 头，补齐后直接试验通过；这是测试源构建错误，不是 PG bootstrap 故障，不需要修改 PG 内核。结果文件位于忽略的 `runs/pg-custom-scan-*`。该门已作为独立 CTest 保留，聚焦 `pg_custom_scan` 通过（2.86 秒）；生产计划适配、远端传输和租约尚未接入。

## 已接入：master 自有计划提交

新增 `ClusterPlanResolver` 注入边界及版本化 `submit_plan`，复用既有 Query/FIFO/Worker，不经 SQL 编译回调。请求身份核对规范化计划、principal 和 partitions，保持重复接收、不同内容拒绝及释放后不可重用。默认 CLI 尚未配置该回调，PG 生产入口还未接入。

`plan_service` 在真实 master/Worker 上直接提交 SUM 计划、取回正确结果，并检查重复请求只执行一次及协议拒绝；与 `master_control` 聚焦 2/2 通过（约 1 秒），模块边界通过。详见[当前接口与缺口](../reference/protocols/frontend-master.md)。此阶段仍用原 Parquet 结果接口，不能声称有界批次、租约或完整认证已完成。

## 接下来：实际服务契约

在现有 master Query 生命周期与共享调度上增加自有计划接纳、结构化状态、有界类型化结果及引用/租约。frontend 不引入 master 实现依赖，不自行读取 Parquet；逐查询 Python 适配迁到常驻模块，保留当前语义验收。受控 Catalog 映射、业务执行/写入围栏、错误与中断清理随实际链路实现，旧路径只作明确的兼容/回归入口，不能作为新服务的隐藏回退。

## 已验证：有界批次格式及 master 结果文件适配器

新增共享 ResultBatch v1 编码：显式列数、序号、终止标志和 NULL，标量按 Schema 的规范文本表示，十六进制传输保留空串、NUL 与 Unicode。协商上限为 1..1024 行、256 B..1 MiB，编码和解码均检查精确线长、行宽及畸形数据；超大单行显式拒绝。

新增 master 可用的 ParquetResultStream，通过共享 DuckDB 实例、独立连接只保留一个原生 chunk，逐行返回；PG 不加载此适配器。覆盖 5000 行、六种类型、NULL/Unicode/38 位十进制、Schema 不符、连接间取消隔离和超大字段拒绝。发现并修复 DuckDB streaming result 重复 EOF fetch 的关闭状态问题。`result_batch`、`result_stream` 聚焦通过；模块边界 134 文件通过。它们尚未接入远程游标，不能据此声称 frontend 已有完整结果消费链路。

## 已接入：master 结果消费游标

OpenResult/FetchBatch/CloseResult 复用已有 Query，固定 Schema/token 与消费限制，序号 0 起递增、最近响应原样重放、拒绝跳号与旧序号；关闭幂等并阻止仍有游标引用时释放文件。Fetch/Close 在全局 Query 锁外执行，master 共享 64 MB 结果实例、独立连接。`result_cursor` 的 3000 行与 `plan_service` 的真实 Worker 结果聚焦通过。消费租约、结构化错误与 PG 生产调用仍未接通。

## 已接入：消费租约及提交未知取消围栏

类型化 Query 默认 30 秒消费租约，提交重放/Status/Open/Fetch 续租；后台到期取消执行并关闭游标，待执行退出后删除 master 自有结果和查询目录。未知 ID 的 Cancel 留下持久围栏，迟到提交不可执行。修正未调度 Query 的缺省 ticket：使用无效哨兵而非合法 ticket 0，避免释放取消围栏误删首个健康查询的 FIFO 项。

`consumption` 和 `plan_service` 聚焦 2/2 通过（4.28 秒），覆盖停掉消费后的回收、排队/规划中到期和健康恢复；这是失联模拟，真实 PG 断线/SIGKILL 尚待集成测试。结构化状态及实际 frontend 仍在后续工作中。

新增共享 QueryStatus v1，包含 request-id、状态、阶段、SQLSTATE 与有界诊断；成功状态无错误码、取消 57014，不能结构化归因的远程异常 XX000，未按字符串推断或承诺自动重试。聚焦测试验证成功、提交前取消及规划失败的结构化状态。完整 PG 原生错误保留和远程状态映射将在生产入口接入时验证。

## 已接入：固定来源上下文及默认计划型 coordinator

新增 ReadContext 协议和注入解析器，返回可携带的来源 Schema/固定 snapshot，未包含文件路径或 PG 结构。默认 coordinator 接通读上下文和自有计划提交，支持本地验收表及现有 Catalog/LocalFileIO Iceberg 按固定 revision 解析，来源和 Schema 最终由 lowering 复核。可信 frontend 角色集合显式配置；不能冒充 RPC 认证或完整业务授权。

默认 coordinator 已移除隐式 SQL 编译回调，旧服务回归显式 `--sql-compat on`。`plan_service` 聚焦通过，验证 ReadContext 与身份拒绝、协议尾随字段拒绝；实际 PG 服务和旧 bind_sql 热路径替换仍待后续完成。

默认计划型 coordinator CLI 冒烟通过：独立进程读取真实 Parquet Schema、允许配置角色取得绑定、拒绝其他角色，并确认未启用 SQL 兼容入口。制品位于忽略的 `runs/context-cli-*`。Catalog 固定版本真实集成留待生产 frontend 链路统一验证。

## 已验证：无 PG 运行时依赖的自有计划适配 ABI

新增 frontend 窄 C ABI，输入为复制后的类型化表达式描述和固定来源绑定，不传 PG 指针/OID/回调。所有分配与计划构造异常在返回 C 之前捕获，失败返回有界 SQLSTATE/诊断；句柄显式释放。稳定来源字段 ID、可空性、聚合/HAVING、重复聚合状态和自 Join 关系均由共享 BoundPlan 校验器复核，SUM 采用 cspark DECIMAL(38,0) 输出 Schema。

`pg_adapter` 聚焦通过，覆盖 v1 投影、v2 分组/聚合/HAVING、v3 自 Join、类型/字段映射和异常边界。它尚未由生产 PG hook 调用，不能代替 PG 解析/权限或 master 执行的集成证据。

## 已验证：frontend 异步网关与消费生命周期

新增 frontend 异步 RPC/Query 会话 C ABI，仅在 backend fork 后创建线程；后台线程不调用 PG API，PG 侧可短轮询并处理原生中断。每次执行重新取得固定读取上下文，Schema 不符在提交前明确拒绝；提交/取批按相同请求/序号有界重试，结果 descriptor 必须与计划 Schema 相同。挂起 Portal 的活 backend 继续续租而不预取数据；关闭始终取消 request-id（含提交未知）、关闭游标并尝试释放，失联由 master 消费租约兜底。

`pg_gateway` 用真实 master/Worker 聚焦通过（4.66 秒），覆盖 1000 行小批次、空值、空闲 3 秒仍保活、Schema 变化提交围栏与主动释放。该测试尚未加载 PG 生产扩展；真实 PG 原生中断、连接死亡、认证和 Catalog 固定版本留待后续验证。

## 已打通：生产 PG 扩展的基本业务查询

新增 `cspark_pg.so`：固定 PG 17.4，常驻 postmaster 加载；FDW 仅提供映射/规划，任何逃逸到 PG 本地执行的业务 ForeignScan 显式拒绝。PG 原生分析/改写和 standard_planner 后，适配扫描、聚合以及 Hash/Merge/未参数化 Nested Loop 的受限等值 Join，再把根替换为可复制的 CustomScan。私有字段只有自有计划文本；首次取行才提交 master，EXPLAIN-only 不提交。PG 类型输入函数逐行构造 Datum，错误/事务/查询上下文回调释放 C++ 会话，PG API 不在 C++ 栈上调用。

SUM(integer) 的 cspark DECIMAL(38,0) 语义在完成 PG 缓存计划/Describe 前声明为 PG NUMERIC 表示；不声称采用 PG SUM(int4) 的 int8 上限。业务查询仅 autocommit 或 BEGIN READ ONLY、READ COMMITTED 的语句级固定读取；COPY、业务写入、WITH HOLD、PG 两阶段事务和未支持表达式拒绝。PG 本地事务不参与业务表提交。

真实 `pg_resident` 聚焦通过（5.14 秒）：同一 postmaster、真实 master 与注册 Worker，扫描 1000 行/NULL、SUM/COUNT、GROUP/HAVING、自 Join、EXPLAIN，以及原生 psql 和直接 libpq 客户端。初轮测试的 SUM 手写期望值错误，改用独立 DuckDB 结果作 oracle；后续发现 PG 选择 Merge Join，补齐等值关系转换后通过，不需要 PG core 补丁。认证、实际取消/断线/杀 backend、Catalog 版本与缓存 Schema、参数拒绝及部署工具还需继续验证；旧 bind_sql 默认热路径尚待替换。

## 已替换：默认 bind_sql 热路径

默认 `bind_sql` 现在通过固定 PG 17.4 的 libpq 连接 `CSPARK_FRONTEND_DSN`，调用常驻 `pg_catalog.cspark_compile(text)`，复用正常分析/改写/规划与自有计划交接，不构建扩展、不 initdb、不启动 PG/Python。返回计划再次核对调用方固定来源 Schema/snapshot；缺少 DSN 明确失败，无隐藏回退。Compile-only 入口执行 PG 原生权限检查，不提交计算。正常业务查询也在读取远端元信息前执行 PG SELECT 权限检查，并保留 Executor 权限复核。

逐查询私有实现单独归入 `private_sql.cpp`，仅显式 `CSPARK_PRIVATE_PG_DEBUG=1` 可达；历史 CTest 兼容套件显式配置此变量，生产 `pg_resident` 明确断言未开启。扩展本身不使用该实现。更新后的 `pg_resident` 聚焦通过（4.76 秒），额外确认真实 CLI explain 使用常驻编译且没有计算。新测试初次 CLI 冒烟误用了注册型 Worker 的独立查询入口，改为只验证 compile-only explain（实际计算由已有 PG→master/Worker 场景验证）。

## 已验证：部署工具与生产协议/故障生命周期

一次性 `pg_frontend.py init/start/bind/status/stop` 复制固定模块、记录 SHA-256、使用 PG 原生认证配置，Schema 映射由常驻 PG 原生函数取得并创建。生产测试已使用该工具部署，不在查询中调用 Python。默认 SCRAM，测试 fixture 显式本地 trust 并单独建立 SCRAM 角色验证错误密码、成功认证、原生 42501 表权限和授权后读取。

生产 `pg_resident` 聚焦通过（21.13 秒）：六种公开类型中的来源五种及 SUM NUMERIC、NULL/Unicode、Parse/Describe 在执行前正确报告 NUMERIC、Portal 2/3/剩余行拉取与空闲保活、缓存多次执行、业务参数在 Parse/PREPARE 明确 0A000、autocommit/只读语句级边界、原生取消及 57014 timeout、SAVEPOINT 子事务错误后清理、真实 Worker SIGKILL/替换、断线主动回收、backend SIGKILL 的消费租约回收及 master 不可达后 PG 会话继续可用。PG 后台助手线程屏蔽 PG 信号，取消/timeout 由 backend 主线程处理；子事务回调只清理所属远端状态。最后一版故障测试修正为小批次挂起，避免把已收齐的完整不可变结果误认为仍需访问已停止的 master。

Catalog 固定版本竞态、Schema 变化和响应丢失仍待生产链路补验；最终完整回归尚未运行。使用和能力边界见[常驻 frontend](../guides/deployment/frontend.md)。

## 已验证：真实 Catalog 固定版本与错误竞态

`pg_resident_catalog` 聚焦通过（14.29 秒），使用真实 Catalog 和 Iceberg 5 个 revision、非连续字段 ID 2/3/4。固定读取响应取得 v1 后，在转交 frontend 前提交 v2；同次 Submit 仍执行 v1，缓存计划下次执行刷新 v2。Schema rename 在 Submit 前拒绝；管理员更新 Foreign Table 并重新编译后正常读取。

测试代理仅位于测试进程，丢弃已接受的 Submit 或 Fetch 响应，检查完全相同请求/游标序号的重试；连续丢失两个 Submit 响应后明确返回未知连接结果并取消释放；实际 CancelRequest 覆盖提交未知和已完成取批竞态。PG 构造 Datum 时遇到 NUL 返回 22021 并清理；超出协商批次的单行拒绝，放宽限制后完整读取。

最后补齐 DateStyle 独立的 ISO 日期字面量序列化，明确拒绝无限/非 1..9999 年字面量；生产 MIN/MAX/COUNT 与 DateStyle=SQL,DMY 聚焦通过。最新 `pg_resident` 21.76 秒。结果 descriptor 在增长前检查字段名/总量；frontend 请求下一批前释放上一解码批次，明确区分 wire 上限、容器开销和 DuckDB chunk。相关 `result_batch` / `pg_gateway` 聚焦通过，最终完整回归尚未执行。

## 最终回归前发现并修正的路由门禁

首次全量运行 `179cb5c` 已完成 47/49 项，因复核发现 PG CTAS/SELECT INTO/物化视图可包住业务 SELECT，主动在 network_cluster 运行时中止；该运行不计为完成的最终验收，日志保留 `runs/p05-final-179cb5c.log`。

补齐 Utility 门禁、Query/EXPLAIN 包装递归，以及改写/内联前的本地来源和用户函数检查。新负向测试先揭示 EXPLAIN 中已分析 Query 的包装、以及视图在改写后丢失原始 RTE 的位置；按固定 PG 17.4 源码改为同时检查 analyzed Query 与权限身份后，生产 `pg_resident` 聚焦通过（21.74 秒）。CTAS/SELECT INTO、EXPLAIN/ANALYZE CTAS、物化视图、临时数据表、DO、用户函数及嵌套本地视图均被拒绝，确认无目标 PG 数据对象生成。普通 EXPLAIN 也确认无新调度事件和 Query 释放身份。修正版将重新固定代码后运行一次完整回归。

## 全量回归发现并修正的共享 FIFO 竞态

修正版 `9a8729c` 的生产 PG 两项测试通过，但完整回归的 `cluster_service` 出现真实 FIFO 顺序失败：前序 8 个任务只派发 6 个后，后序任务先预留成功；日志没有前序失败/重试。定位为 `can_reserve` 返回容量满后，另一个线程释放槽位，后序的独立 `reserve` 调用成功，形成检查与使用之间的窗口。该失败不是 bootstrap/环境故障；停止该次全量并保留 `runs/p05-final-9a8729c.log`。

新增 in-process `SchedulingPredecessor` / `reserve_prioritized` 权威边界，FIFO 在就绪锁内传递前序任务和失败注册代，Registry 在同一容量锁下检查所有当前成员、前序资格并提交预留。新注册默认可用，明确失败的注册代仍排除；不改变 FIFO 策略、优先级或验收断言。Registry 单测确定性模拟“探测时满、预留时空”的旧竞态，确认不再使用分离探测；`master_control`、`cluster_registry`、`cluster_service` 各连续 3 次通过（合计 51.76 秒）。最终版本据此重新固定后做完整回归。

## 最终完成

最终代码 `32de8d5` 构建和预检通过，完整串行 CTest **49/49、0 失败/跳过，593.25 秒**。日志 `runs/p05-final-32de8d5.log`，JUnit `runs/p05-final-32de8d5.xml`；生产 PG 场景 21.74 秒、Catalog/故障代理场景 14.14 秒。未再重复 quick；交付记录只更新文档，不改变已验收制品。结果、实现边界和哈希见 [P05-result](P05-result.md) / [P05-validation.json](P05-validation.json)。未 push，未做缓存复用、AQE 或性能基线；当前仅 macOS ARM64 回环多进程验证。
