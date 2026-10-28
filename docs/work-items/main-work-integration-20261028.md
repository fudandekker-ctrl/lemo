# 优化器、DuckDB 2.0.0 与 SQL/RPC 三分支整合

日期：2026-10-28。目标：将 `codex/main-work-20261027` 的 `3f38b02` 合入本地 main `753145f`，保留双方语义；不推送。分支原有 53/53 是来源制品的选定范围证据，不作为整合制品完整回归结果。

## 冲突和组合边界

- `relational.cpp`：保留 main 的强制 LIMIT 0 输入裁剪，再将结果交给分支的统计感知优化器；显式 Join 策略仍关闭成本重排。main 的有限分区窗口 Gather/需求域逻辑与分支成本诊断均保留。
- `test_pg_resident.py`：保留 main 的全部 SQL 专项和默认关闭的计时，以及分支的五个优化器/统计专项、统计采集与规则配置。
- `test_typed_recovery.py`：保留 main 的扩展类型/窗口/VALUES 恢复矩阵及分支 CBO 三种恢复模式；保留 advisory 损坏后恢复不依赖诊断的检查。
- `typed_execution_test.cpp`：保留 main 的无输入/带输入 VALUES 组合测试及分支的 RBO、固定布局聚焦入口。
- 开发进展和能力矩阵合并双方内容，以 main 的 LocalPlan v68 和 SQL 工作暂停状态为准；优化器分支记录仍保留其原制品验证边界。

本次合并没有新增优化策略、协议、状态权威或依赖版本。来源分支的 Spark/DuckDB 源码依据分别保留于[首片记录](rbo-first-slice.md)、[框架参考](../reference/optimizer-framework.md)、[反馈记录](optimizer-estimate-actual-feedback.md)及其链接；本次检查本项目调用链和合并差异，不宣称重新迁移或重新审计全部上游机制。

## 验证计划与环境

用户明确要求一次完整回归，故整合制品选择主构建全部注册测试和独立 metadata 构建全部注册测试；先完成依赖、构建和可选入口完整性检查，再执行。53/53 不抵扣本次完整集合，不额外重复 quick/delivery。所有相关构建与测试在 `172.18.128.193` 的本次专用 Ubuntu 24.04 容器执行，本机仅进行 Git 合并、文件编辑、静态差异检查及证据传输。

远端目录 `/root/cspark-integration-20261028`，容器内 `/work/source`。容器使用既有 Ubuntu 镜像 `d9b8c34d61a9`，限制 16 CPU/48 GiB；没有重启既有服务。初次容器默认网络 DNS 失败导致 apt 无法安装，发生在测试之前，属于环境准备故障；初始容器保留，改用本次专用 host-network 容器准备依赖。环境日志与源码/依赖缓存留在上述目录。

构建预检发现 Linux 静态链接失败：`frontend_test` 从 `cspark_master_planning` 引用 `summarize_stage` / `encode_stage_statistics`，实现原属先扫描的 `cspark_master`。main 已有相同调用。将纯统计实现单元在同一 master 内改由规划库编译，保持单一构建归属及全部函数实现；没有改变计算或恢复机制。此为构建失败，不计作 CTest 失败。

其他环境准备记录：Python 包索引首次临时返回无可用版本；改用固定版本 Linux wheel 缓存准备。Iceberg 固定源包含 `CLAUDE.md -> AGENTS.md` 文档软链接，原 bootstrap 拒绝；独立准备脚本复核原包 SHA-256，仅跳过该非构建文档链接并完整展开普通源码。CPM 0.42.0 与 nlohmann-json 3.11.3 下载等待通过既有缓存补齐，未修改第三方源码或跳过产品测试。Java/Hudi 使用仓库 bootstrap、JDK17 和相同依赖缓存成功构建。各次准备日志保留；这些均不计作 CTest 失败。

工具链预检另发现 GCC13/libstdc++13 缺少固定 Iceberg 所需的 C++23 `std::ranges::to`，保留失败日志后使用 GCC14.2 重建独立 metadata；主构建仍为 GCC13.3、Debug/C++17，metadata 为 Release/C++23。未通过改写第三方计算代码绕过语言要求。

## Linux 复用 RPC 停顿的发现与修正

首次全仓运行在 `worker_local_plan` 触发30秒超时，后续已完成的目录、metadata、Hudi/外部目录等入口通过。诊断发现完整文件输出持续以约40ms推进。独立复现使用当前未修改 Worker，协商同一复用连接后执行20次健康请求；客户端已关闭Nagle，服务端仍平均40.002ms/次，样本保留于 `source/runs/rpc-latency-before/latency.json`。它是loopback RPC观测，不是分布式吞吐基准。首次运行在继续扩大无效超时前主动中止，完整日志保留 `preliminary-main-regression.log`，不计作最终完整回归。

源码检查：`RpcClient::rpc/acquire_rpc_connection`、`NetworkServer::reply/start` 与 `transport_detail::{request,header,configure}`。协商后复用连接保持原完整帧消费及无自动重发；头部和正文分别send，客户端和accept后的TCP连接均复用configure，但原先未关闭Nagle。

对照已实际读取的 Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：[`TransportClientFactory.createClient`](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java) 显式 `TCP_NODELAY=true`；[`TransportClientFactorySuite`](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/common/network-common/src/test/java/org/apache/spark/network/client/TransportClientFactorySuite.java) 检查并发/串行有界复用、失活连接不再复用、关闭和超时；也读取了 `TransportServer.init`，该处没有显式child TCP_NODELAY配置，未据此声称其有相同设置。上游测试没有被运行，也不把它们说成本项目运行证据。

最小适配：在现有共享configure中对客户端及服务端已接受的TCP连接启用TCP_NODELAY；本项目头/正文分写，故对两端应用。保留原池容量/过期、协商、旧端回退、错误关闭、未知结果无自动重发、取消和恢复规则；不引入Netty或其他依赖。不开启测试跳过、不延长CTest门限。新增套接字选项前后用同一复现检查停顿，并针对原超时项及既有网络生命周期做聚焦验证，再对最终制品完整运行105+2项。

修正后同一20次复现平均0.0717ms/次（`source/runs/rpc-latency-after/latency.json`）；`worker_local_plan` 在原30秒门限下通过，耗时24.24秒。该结果属于追加分支前的1.4.3组合制品，最终统一结果见下文。

## 扩展为三个分支统一整合

用户随后追加 `codex/main-work-20261028@1321409`（DuckDB2.0.0及回归修复）和 `codex/work-20261028@76029bb`（SQL算子能力及有界长连接复用），要求一次整合后统一验证，不推送；固定份额策略另行设计，不纳入实现。

在追加前，1.4.3组合制品的串行回归已完成27项，其中26通过、`pg_resident`因NTILE帧初始化失败；第28项未完成。NTILE问题依据PG17.4固定源码 `window_ntile_support`、`ExecWindowAgg` 的offset标志判定和 `src/test/regress/sql/window.sql` 的WindowClause优化/NTILE用例修正：忽略已被支持函数消去的帧偏移，按实际FRAMEOPTION_START/END_OFFSET决定初始化。新增常量/NULL/负数与generic参数除零的独立PG对照，`pg_window_initialization`完整入口12.07秒通过。未修改协议或Worker语义。

侧聊用户授权适度并发后，曾按4路启动剩余集合并保留RUN_SERIAL，已有4项完成通过；追加两个分支时主动停止并保留日志。上述运行均不是最终DuckDB2.0.0组合制品完整通过证据。依赖升级改变制品后，统一核对新的完整注册集合并执行；旧运行目录、1.4.3安装/构建和所有失败/中止证据保留。

统一整合范围、冲突处理与最终结果见下文。

### 三分支冲突收敛与Linux适配

- 已本地记录前两次整合：`aa04383`接入3f38b02，`9480b36`接入1321409；76029bb的合并结果仍待统一验收后提交。没有推送。
- 完整域采用单Task固定Source读取，并保留main的Narrow无Exchange、同生产Stage/端口、完整块集合与无重复核验；SQL分支的完整Broadcast支持一并保留，不凭文件数或估计行数推导RDD分布。diamond测试分别保留默认Hash满足和显式关闭Hash满足的场景/故障注入，不共用运行目录。
- v69窗口输出Filter消费者保留新SQL消费语义，将新代码对表达式返回类型和中断标志的旧字段读取改为DuckDB2.0的 `GetReturnType()` / `IsInterrupted()`。实际检查固定源码归档SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 中的 `src/include/duckdb/planner/expression.hpp`、`src/main/client_context.cpp`、`test/api/test_pending_query.cpp` 中断用例及 `test/sql/function/list/lambdas/interrupt.test_slow`。只适配既有逐行取消检查，不新增内核、超时机制或固定份额实现；未运行上游完整测试。
- transport统一为76029bb的32peer×4连接进程池、fork隔离与128连接服务端；保留main的只读能力协商/旧端回退以及完整协商文件流的后续帧。不保留第二套池。普通文件下载独立，业务发出后不隐式重发；探测不计业务request数。测试假服务相应区分探测与业务请求，仍要求两次显式业务各执行一次。
- 独立metadata foundations补齐 `rpc_pool.cpp`，模块边界清单将其登记为两个工具链的独立构建归属，避免C++23服务漏链接或跨工具链共用对象。
- Linux聚焦曾暴露fork后子进程死锁。实际平台glibc2.39，检查其 [`pthread_rwlock_unlock`](https://github.com/bminor/glibc/blob/glibc-2.39/nptl/pthread_rwlock_unlock.c)、`pthread_rwlock_init.c` 及平台libstdc++13 `shared_mutex`，写锁解锁依赖writer TID。child不能通过解锁父线程身份的继承锁得到独立锁；child回调关闭自己的继承描述符、弃用旧pool，并在原存储重建本进程mutex/shared_mutex，parent继续正常解锁原锁。未改业务/Attempt权威，未改原断言和60秒门限。保留首次超时及阶段日志。
- 初次组合聚焦6项为4通过、2失败：连接池fork超时与重复diamond配置断言冲突。后者恢复独立关闭Hash满足的原分支矩阵后，完整typed_execution通过（71.99秒）；fork适配后transport_rpc完整入口通过（4.64秒）。module_boundaries、worker_local_plan、network_lifecycle及pg_domain_adoption已有聚焦通过，均不能替代最终整批。

最终环境 `/work/unified-source`：独立DuckDB2.0.0库/头/扩展、Python2.0.0及PG17.4部署；主构建GCC13.3 Debug/C++17，独立metadata GCC14.2 Release/C++23。原 `/work/source` 的1.4.3库、Python、PG与构建保留；既有只读Java/Arrow/Iceberg依赖被复用。最终按107项主工程、2项metadata核对注册，主工程并发4，保留RUN_SERIAL，metadata在其后单独运行。

### 最终完整批次与定向补验

完整批次在同一Linux制品运行主工程107项，103通过、4失败，总墙钟793.77秒；随后独立metadata 2/2通过（0.22秒）。前后来源清单、实际链接库、PG补丁及四个运行时二进制SHA256一致。未重复quick，未重新运行已通过的103项。

- `pg_instant_range`、`pg_time_range`、`pg_calendar_range`：独立原生PG对照库日志显示socket出现后仍处于“database system is starting up”，自定义客户端提前连接被关闭，未执行SQL断言。将既有aggregate oracle的 `pg_isready` 准备检查同步到calendar oracle，保持原15秒期限、查询与断言。三项复验分别18.03、29.81、30.83秒通过。
- `bound_plan`：原测试仍拒绝单Task完整固定Source，与1321409合同相冲突。改为验证完整Source通过，并新增多Task Source拒绝；原有不完整Narrow及复制Task拒绝均保留。首次新正向夹具遗留已无依赖的producer，触发“unreachable stage”；修正夹具移除该孤立stage后，仅补验此入口。未修改执行器或计划验证器。

证据目录：远端 `/root/cspark-integration-20261028`，本地 `runs/main-work-integration-20261028/`。保留 `unified-main-regression.log`、主工程/metadata JUnit、注册清单、首次制品及来源清单、启动失败与定向补验日志。最终补验结果及制品校验见下文。

验证边界：这是单台193上独立容器内的功能回归，网络/恢复入口使用其既有多进程夹具；不是三台物理机规模、性能或TPC-DS99全量验证。固定份额策略没有实现。上游仅按上文实际列出的源码/测试检查范围作为机制依据，没有运行其完整套件。

最终 `bound_plan` 18.13秒通过。合计主工程107/107逐项通过、独立metadata 2/2通过；不能表述为单批107/107。完整批次后只改测试准备/夹具，两次targeted构建仅重编bound_plan_test；运行时四项SHA256不变。最终来源清单 `unified-source-manifest-final.json` 与 `unified-artifact-delivery.json` 对应交付代码；首次清单/制品保持原样。改动文档747个本地链接目标检查通过，Git空白/冲突检查通过。

合并仅在本地main提交，三个来源分支均保留；不推送。其他会话的性能文档/脚本、原暂存项及未跟踪文件均不纳入本次提交，原有未提交文档在完成合并后恢复。
