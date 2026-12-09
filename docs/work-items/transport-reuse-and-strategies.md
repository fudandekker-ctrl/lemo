# RPC 超时修复与优化器策略审计

日期：2026-10-28。工作区 `f26c/lemo`，分支 `codex/main-work-20261027`，基线 `a6fc998`。范围为定位此前优化器验收中的传输超时、修复并验收，再对照 Spark 4.0.1 整理策略和迁移依赖；不新增优化策略。本地提交，不推送。

下面的端口耗尽复现和连接复用修复对应 2026-10-28 的旧 TCP 传输。现行连接池、生命周期与超时合同见 [gRPC 内部通信](../reference/protocols/transport.md)，当前优化器策略入口见[优化器框架](../reference/optimizer-framework.md)。

## 根因证据与处理

旧 transport 每次 RPC 新建 TCP 连接，服务端响应后主动关闭。独立生产 NetworkServer/RpcClient 健康请求探针在约第 16137 次请求出现 connect errno 60；并行采样服务仍监听、RPC 线程空闲、打开描述符很少，但约 16172 条 TIME_WAIT。进一步捕获到同一个四元组的客户端 SYN_SENT 和服务端反向 TIME_WAIT 同时存在，排除“优化器计算一直未完成”这一解释。

环境为 macOS Darwin 22.6.0 arm64，临时端口 49152～65535，TCP MSL 15000ms。捕获：`runs/transport-timeout-investigation/{probe.log,tuple-probe.log,failed-tuple.txt,fds.txt,sample.txt,sockets.txt}`。其中 `failed-tuple.txt`：

```text
127.0.0.1.61664 -> 127.0.0.1.61663 SYN_SENT
127.0.0.1.61663 -> 127.0.0.1.61664 TIME_WAIT
```

[XNU 对应 TCP 实现](https://github.com/apple-oss-distributions/xnu/blob/xnu-8796.141.3/bsd/netinet/tcp_input.c)中的 TIME_WAIT 处理用于解释抓取状态；本记录的直接证据是独立探针和同刻连接状态，不将操作系统推断替代运行捕获。让服务端等客户端先关闭的探索方案在约第 16264 次变成 errno 49，仍消耗端口，未采用。

修复沿原 CSP1 帧增加只读健康协商和有界连接复用，空闲连接由既有接纳线程复用 poll，避免占住全部 RPC 工作线程。不修改系统网络参数、测试超时、Worker 数或 SQL 规模。完整回复后才缓存；文件取消/不完整传输丢弃；业务请求发出后绝不自动重放。新客户端访问旧服务、旧客户端访问新服务保留一次性兼容路径。容量、过期和失败契约维护于[分布式执行](../reference/protocols/transport.md#通用-rpc-连接生命周期)。

测试覆盖加入原 `network_lifecycle`：2 万次健康请求、8 条空闲协商连接、应用错误后继续、丢失回复只执行一次、文件后帧对齐、旧服务的健康协商降级；原 40 轮启停保持。三处一次性测试代理（`catalog_fault_proxy.py`、`test_pg_resident_catalog.py`、`test_pg_aqe_recovery.py`）将复用探测转换为普通健康请求，不能透传自己不支持的能力。PG 代理将健康帧与 frontend 命令分开，避免按业务字段解析健康探测；提交前/后丢包及持久 Unknown 的原断言保持。

## 验证选择与实际结果

transport 被 frontend/master/worker/catalog 和文件下载共同消费，无法只按优化器 47 项限定。因此预览全量注册 74 项，最终选择完整 CTest，单并发，包含 Hudi/S3/元信息/PG/恢复场景。构建先完成，模块归属检查通过；独立构建外部制品不因主构建完成而自动视为重新验收。

- `network_lifecycle` 首次新增测试 1/1，通过；补旧服务兼容后的最终聚焦 1/1，通过（1.70s）。
- 首次整批预检在 `internal_tables` 发现一次性故障代理错误透传复用能力，`proxy.dropped` 断言失败；停止该批，保留 `ctest-preflight-aborted.log`，不算完整通过或产品提交丢失。
- 仅修复上述测试代理后，`internal_tables` 聚焦 1/1，通过（17.69s）；它的全部调用者在最终整批覆盖，不降低断言。
- 完整整批发现 `pg_resident_catalog`、`pg_internal` 的共用一次性代理把健康探测按 frontend 命令解析，提前 EOF；适配该代理后对两个真实场景单独复验，结果在下方记录。
- `pg_resident` 已通过（112.06s），含 AQE 主路径 SIGKILL/恢复；门禁适配后的 `runs/pg-resident-pxylm57a/main-path-aqe-crash.json` 确认该案例实际执行。
- 完整 CTest 74 项一次跑完：72/74 通过（646.41s）；失败仅为上述两个 PG 测试代理场景。代理适配后，`pg_resident_catalog`（12.11s）、`pg_internal`（17.75s）2/2 复验通过（29.86s）。这是一次全量加失败项复验，不改写成单批 74/74。其余 72 项及生产二进制未因两个代理的改动而变化，不重复无关整批。

原始证据统一在忽略目录 `runs/transport-timeout-investigation/`：`registration.json`、`build-final.log`、`focused-final.log`、`proxy-focused.log`、`artifact.json`、`ctest.log`、`ctest.xml`、`pg-recheck.log` 和 `pg-recheck.xml`。忽略目录不进入 Git，不能仅从文档推断未来工作区仍保存原始文件。

这组证据可证明一个足以独立复现的短连接端口问题及本轮制品的测试结果；不能宣称所有网络环境、所有超时都只有同一个原因，也不是跨主机生产容量验证。混合旧服务或一次性代理仍走短连接，不能据新对端的复用结果声称旧端点也消除了端口压力。

## 策略分析交付

当前策略、Spark 4.0.1 对照和迁移依赖区分已实现、缺失、执行层职责和建议顺序。参考固定 tag 源码，未运行 Spark；不把 Spark 的 Join 启发式全部写成 CBO，不把物理 Join 算法名直接搬成 master 策略。当前建议下一完整切片是预计/实际反馈关联，再基于安全表达式契约选择一组小 RBO；更复杂搜索、昂贵统计和新 AQE 读取策略按依赖与实际收益推进。

交付为本地两个提交：传输生命周期修复与验收记录、优化器策略对照与迁移建议。未推送。
