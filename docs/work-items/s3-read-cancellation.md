# S3 停顿读取取消与 Worker 槽位

历史修复范围：让已经接纳的 Task 在 S3 后端持续停顿时响应取消，保留现有槽位归还、CloseQuery closed/draining、读者和删除失败的回收语义。实现与运行验证分开；当前行为说明归 [S3 指南](../guides/storage/s3.md)，验证入口归 [S3 环境专项](../testing/environments/s3.md)。不改变调度协议、额度权威、任务执行阶段或 S3 发布的不确定性语义。

## 调用链与根因

PG 超时/取消进入 Session 清理和 QueryService 的取消入口，Coordinator 封口并发送 CloseQuery。Worker TaskRuntime 向执行器发送 `request_stop`，后者调用 `duckdb_interrupt`。运行中的 Attempt 仍占槽，直到实际执行退出，由 `execution_exited_locked` 归还；master 对 draining Worker 保留预留。执行区域还会创建属于该 Task 的辅助绑定 Connection，Parquet lazy 文件列表可能保留它们；辅助连接必须继承 Task 主连接的 HTTP 取消归属。此前 httpfs 的同步 curl 请求没有消费 Connection 的 interrupt，后端停顿时 PG 已退出而 HTTP 请求和槽位仍占用。不能通过提前擦除 Attempt 或强行归还预留来修复。

## 固定源码依据与适配

- DuckDB **v2.0.0 / d54cbbe3df**：`ClientContext::Interrupt/IsInterrupted`、`HTTPTransportManager::{CreateSession,Acquire,PerformRequest,DestroySession}`、`HTTPClientPool::WaitForAdmission`、`HTTPRetryBudget::{Run,ConsumeAndWait}`、`HTTPUtil::RunRequestWithRetry`。
- 对照 `test/common/test_http_transport_manager.cpp` 的容量/FIFO、失败交接、Invalidate 与 shutdown 场景。上游 Invalidate 淘汰复用客户端，但测试仍需 `AllowMockRequests` 才结束在途请求；不能把它当主动请求取消。
- 对照 `test/common/test_http_retry_budget.cpp` 的 jitter/cap、Retry-After、共享 quota、有限 correction 与每次发送编号约束。保留这些原有策略，只把已有等待拆成可检查取消的小段。
- httpfs **77392a72077a85897db2519fae11e2c0da972b8a**：`HTTPFSCurlClient` 的同步 HEAD/GET/PUT/DELETE/POST、`GetTransferState::Finish`、`Cleanup`，以及 `S3RequestExecutor::Run/SendSessionRequest`。核对 `test/sql/curl_client/test_option_errors.test`、`test_load_other_extensions.test` 与上游 HTTP transport 接口；未运行上游整套测试。

适配在 transport Session 上用弱引用关联发起 Connection；公开 HTTPParams/Session/retry budget 不增数据成员，manager 内部持有关联。项目当前每个 Task 独立主 Connection；执行区域创建辅助 Connection 时，在文件绑定前用固定内核的 `SetInterruptOwner` 关联同一 Task。请求同时检查自身与 Task 主连接，嵌套辅助归属折叠到主连接；两者均为弱引用，不改变 Connection 生命周期。Executor 原有永久 `stopped_` 原子改为共享所有权，其含义和唯一写入者不变；HTTP Session 只弱引用同一个原子，不增加第二份取消状态。该标志在任务连接创建时安装，辅助绑定继承主 owner；内部事务/Query 清除或抑制连接 interrupt 后仍拒绝后续 I/O。共享 DB 只共享数据库和池。curl progress 回调检查中断，异常不穿过 C 回调；退出解绑回调/栈上下文，取消异常使当前 client 失效。取消不使用 GET 消费者提前停止的成功状态。池等待和退避检查相同取消标志，不改变配额、重试预算、FIFO 或回收所有者。

带补丁 httpfs 静态链接入从固定源码构建的 DuckDB；动态扩展签名检查仍保持。依赖配方和输出的内容回执包含补丁，旧官方库不能被视为同一取消制品。保留差异：这是项目针对请求取消的适配，不声称上游已有该实现；不保证任意 DNS/TLS/系统调用的固定中断时限，也不承诺任意跨查询持久 FileHandle 的语义。Avro/Iceberg 等二进制兼容性只能覆盖实际加载验证过的扩展集合。

## 完成条件与断言依据

| 触发与生产入口 | 必须观察的行为 | 独立依据 |
|---|---|---|
| 同 Worker 两个 Task 阻塞 HEAD / GET 响应头 / 部分 body，只取消一个 | 后端放开前运行数 2→1；另一查询仍等待；取消不发布结果；恢复后结果和复用查询正确 | Task 独立 Connection；执行退出归还槽位；取消终态封口 |
| HTTP 池容量为 1，一个请求持有容量，另一个在准入等待 | 未发到后端的等待者可取消；持有者不受影响 | 上游有界池、异常移除 waiter 与 FIFO 交接合同 |
| 长 Retry-After 退避中 interrupt | 不等完整退避、不额外发送；已消耗 retry 记账保留 | 上游 Retry-After、共享预算及异常不重试语义 |
| Task stop 后内部事务清除/抑制连接 interrupt | 已有永久 stop 仍可见，继续绑定不能启动 HTTP；不影响其他 Task | TaskRuntime 永久 stop 合同；固定 DuckDB RunFunctionInTransaction/AbandonActiveQuery 会重置连接标志 |
| Session 移动、辅助连接继承、Connection 销毁、无 Connection 的会话 | 移动保留身份；弱引用失效阻止后续请求；其他连接和无关联会话不误取消 | 上游 Session RAII 与项目一 Task 一 Connection 生命周期 |
| 独立真实 MinIO 持续暂停 | 取消后仍暂停时槽位和当前 Worker 的存储连接 2→1；恢复后未取消查询正确，最终零槽位、scratch 为空 | 实际暂停事件、Worker 容量与进程 socket 联合证据，不能只看 PG 57014 |

既有 Worker 生命周期回归负责 closed/draining、读者和删除失败语义；本轮不修改这些实现。测试选择还包含 HDFS bridge/transport 和签名 Avro/Iceberg 扫描，核对共享 httpfs 依赖消费者。

## 验证结果

以下验证对应 2026-11-06 的固定制品，受测源码指纹为 `0cfc9fa5c420a3817828871f162810620212d88da3a918a70d5e19a2a431d1ed`。独立 agent 在只读快照 v4 上未发现确认缺陷；证据和文档当时随交付补核。下列路径用于识别原运行记录，当前复验使用本文开头的环境专项。

- `runs/test-runner/20261106T062915Z-569f2d12/report.json`：executor / s3_scan 聚焦通过，覆盖 HEAD、GET 响应头、部分 body、池准入、退避、辅助 owner、过期 owner、真实 Executor 在 Suppress/Clear 后仍保持永久 stop，以及静态 httpfs / 签名校验保持。
- `runs/test-runner/20261106T063212Z-ef49c415/report.json`：10 个主入口全部通过；含 Worker 并发/取消/复用、closed/draining、读者和删除失败边界、HDFS bridge/transport、签名 Avro/Iceberg、原生执行区域与模块边界；另 runner 58 项、documentation 6 项通过。
- `runs/test-runner/20261106T063604Z-38433cca/report.json`、`runs/s3-cancel/validation-v4/report.html`：独立 MinIO + 正式 PG/master + 单个共享 Worker 的双 Task 验证通过。输入为 250,000 行、2,005,398 字节的 Parquet，行数与求和由生成公式独立确定；不是 TPC-DS 或性能实验。

真实后端持续暂停时，两条实际 Worker 存储连接和两个 reserved/occupied 槽位均已观察到。仅取消一个查询后，监测约 1.71 秒观察到槽位与连接 2→1，后端仍暂停、未取消查询仍等待。恢复后端后，未取消查询与新查询均得到 `SUM(v)=93749625000, COUNT(*)=250000`。最终零槽位、Task scratch 为空；三个自有容器和临时凭据已移除。数据及构建材料均位于该机非根分区，未暂停或使用他人实例。

该 Linux 制品归档 SHA256 为 `2c833e0e28f0491a86bed8833fb5750576a9e60e3ad59f6e48edc7c42729fd9d`，DuckDB 库 SHA256 为 `e2c9253f72c7981b433d86a71f40ce00e2788c93d5495aae8e3e7364ae786500`。源码指纹、构建回执、实际二进制中的 owner/flag 调用与故障观察分别核对，不以版本字符串代替制品证明。

前序范围回归曾被 Python 夹具读取现行协议已移除的 `detail/failed_input` 字段阻断，仅适配为 `failure/cancellation_reason`，没有修改协议或生产状态。远端前序候选则因验证准备保留旧源时间戳而漏编调用方；已改用项目 `sync_build_source`、清除仅自有的失效项目构建后重建，并核对实际二进制调用。临时地址/标志探针已移除；这些前序失败和旧报告不作为当前制品的通过或机制失效证据。

本次不证明 AWS、TLS、任意 DNS/系统调用的固定中断时限、任意跨查询 FileHandle 复用或正常读取性能变化；仍保留指南中的协作取消与精确来源边界。
