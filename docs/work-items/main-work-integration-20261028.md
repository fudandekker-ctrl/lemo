# 优化器分支与 SQL 基础 main 整合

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

修正后同一20次复现平均0.0717ms/次（`source/runs/rpc-latency-after/latency.json`）；`worker_local_plan` 在原30秒门限下通过，耗时24.24秒。聚焦及最终整批结果待补。

## 扩展为三个分支统一整合

用户随后追加 `codex/main-work-20261028@1321409`（DuckDB2.0.0及回归修复）和 `codex/work-20261028@76029bb`（SQL算子能力及有界长连接复用），要求一次整合后统一验证，不推送；固定份额策略另行设计，不纳入实现。

在追加前，1.4.3组合制品的串行回归已完成27项，其中26通过、`pg_resident`因NTILE帧初始化失败；第28项未完成。NTILE问题依据PG17.4固定源码 `window_ntile_support`、`ExecWindowAgg` 的offset标志判定和 `src/test/regress/sql/window.sql` 的WindowClause优化/NTILE用例修正：忽略已被支持函数消去的帧偏移，按实际FRAMEOPTION_START/END_OFFSET决定初始化。新增常量/NULL/负数与generic参数除零的独立PG对照，`pg_window_initialization`完整入口12.07秒通过。未修改协议或Worker语义。

侧聊用户授权适度并发后，曾按4路启动剩余集合并保留RUN_SERIAL，已有4项完成通过；追加两个分支时主动停止并保留日志。上述运行均不是最终DuckDB2.0.0组合制品完整通过证据。依赖升级改变制品后，统一核对新的完整注册集合并执行；旧运行目录、1.4.3安装/构建和所有失败/中止证据保留。

统一整合及结果待补。
