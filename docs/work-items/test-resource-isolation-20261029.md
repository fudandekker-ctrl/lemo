# 测试资源隔离与全局串行约束审计（2026-10-29）

## 范围与基线

用户授权继续处理串行依赖审计并实现提速。main正在并行进行统计接口清理，本任务不纳入或覆盖这些改动。独立worktree `test-resource-isolation/cspark` 从已提交的 `fd1aadf` 创建，分支 `codex/test-resource-isolation-20261029`。安装、构建和运行目录独立；DuckDB/PG/Python/扩展通过统一runner显式只读参数复用，下载归档只读复制缓存；不复用main的构建目录。

最近原调度完整记录7个RUN_SERIAL入口累计约144秒；单纯调顺序不能消除全局停顿。目标是将真实互斥资源与CPU/内存槽位分开，保留原数据、SQL、故障和超时，不增加测试吞吐的虚假资源容量。

## 源码依赖审计

| 入口 | 文件/服务与故障隔离证据 | 拟采用约束 |
|---|---|---|
| internal_tables | mkdtemp根目录，Catalog/warehouse/receipts与Worker独占；服务端口0，故障仅杀Popen持有的进程 | 保留2槽位，解除全局串行 |
| metadata_loop | mkdtemp store/catalog与Worker；metadata动态端口；PG独立数据目录与mkdtemp socket，listen空字符串 | 保留2槽位，解除全局串行 |
| pg_internal | mkdtemp根目录和/tmp下唯一socket目录；相同PG端口仅用于该socket，TCP禁用；取消/Worker替换/后端SIGKILL均指向该实例持有的PID | 保留2槽位，解除全局串行 |
| pg_domain_adoption | resident脚本的独立root、唯一PG socket及动态master/Worker端口；作用域/权限/GUC只作用于本次PG实例，保存图故障只处理本夹具进程 | 保留2槽位，解除全局串行 |
| external_catalog | 独立Iceberg/Hudi warehouse、Catalog/metadata store，服务动态端口；本机Java/Spark进程仍有公共默认工作目录/资源预算 | 保留4槽位，与下两项同组互斥 |
| hudi_cow | 独立open-tables根目录、oracle会话、表目录和agent marker；实际SIGKILL保留，非全局进程扫描清理 | 保留4槽位，JVM组互斥 |
| hudi_distributed | 独立root/Worker/表与writer；orphan PID来自本次writer，marker及Java agent参数按子进程传递；实际commit/Worker故障保留 | 保留4槽位，JVM组互斥 |

实际检查这些Python入口、test_worker_resources.Worker、resident PG初始化/清理、hudi_oracle_session、Java Oracle和bootstrap launcher。三项JVM测试暂不彼此并发；不因数据目录独立而宣称已证明其所有Spark默认目录无共享。轻量测试不使用该JVM资源，可利用剩余槽位。

资源锁只在同一个CTest调度实例内有效，不是跨worktree/跨主机的全局配额；不同线程同时跑重任务仍需各自控制jobs。采用本机CMake官方 `--help-property RESOURCE_LOCK` 的共享名称互斥语义，与PROCESSORS槽位预算并行生效，不改变任何产品状态权威或执行协议。

## 环境预检

首次统一runner尚未进入测试，CRoaring4.7.1自带 `cmake/CPM.cmake` 下载CPM0.42.0超时，报告 `runs/test-runner/20261029T081919Z-64871789/report.json`。这是新worktree的环境准备失败，不是产品测试失败。

实际读取固定CRoaring的CMakeLists.txt中ENABLE_ROARING_TESTS、ROARING_USE_CPM开关及CPM下载代码；当前Iceberg构建已关闭其依赖测试，本服务仅链接库。独立元信息CMake显式关闭ROARING_USE_CPM，保留版本/校验和和编译源码，不改依赖源码或复制他处安装。随后重新通过统一入口准备，基线与修改后调度使用相同的此构建配置。该构建修复属于完成验证环境所需的最小扩展。

## 验证计划

先对原调度选择7个串行入口，加pg_quantified_subquery、pg_network_frontend、worker_local_plan三项作可并发对照，8槽位/4构建；冷准备时间与测试时间分开。冻结资源策略后，真实CMake/CTest合成契约检查同组互斥与轻量重叠，再对同一10项做一次开发对照。最终选择一次完整all覆盖所有新并发交互及独立metadata构建配置，不重复quick/delivery；失败后只补失效证据。保存JUnit、注册、单项/墙钟及时间线，不能只以jobs参数推断实际并发。

## 实现与开发验证

`CMakeLists.txt`仅去除上述7个入口的RUN_SERIAL；`cmake/TestResources.cmake`为三项JVM测试追加同一RESOURCE_LOCK，TestLabels继续原PROCESSORS计费，不引入全局共享测试环境。其他测试、所有超时和测试正文保持。CMake/CTest原生调度负责等待，不由Python另写并发队列。

新增真实合成CTest契约：三个使用实际仓库资源策略的JVM模拟任务以原子目录检查重叠，后台任务必须在某个JVM任务存活时进入；用单调时间区间再核对同组无交集、后台有交集，同时核对注册属性。初次tooling 28/29通过，旧并发合成夹具只复制TestLabels而漏了新TestResources，配置失败；补齐夹具所需文件后29/29通过。原RUN_SERIAL遵守契约仍保留。报告分别 `runs/test-runner/20261029T083245Z-92af132c/`、`runs/test-runner/20261029T083355Z-2918fb76/`。没有改变产品测试来绕过失败。

原调度对照（已修复环境）10/10通过，CTest179.77秒，报告 `runs/test-runner/20261029T082345Z-6d965065/report.json`。不同于此前环境失败，这次是真实运行通过。后续对同一10项、同一8槽位/4构建运行新资源策略，不包含冷构建成本。最终整合回归与计时完成后在此补记。

同一10项新调度10/10通过，CTest108.23秒，比179.77秒减少71.54秒（39.80%）。报告 `runs/test-runner/20261029T083357Z-51f9d853/report.json`。共有7个执行制品摘要完全一致。按真实CTest Start/Passed事件核对，hudi_cow分别与PG量词、参数域、内部表、metadata、Worker局部计算等重叠；三项JVM从未重叠，最大活动PROCESSORS合计为8。派生对照记录 `runs/test-resource-isolation/comparison.json`。这是选择集单次本机对照，不是全仓或跨机器性能承诺。

最终冻结后一次完整all：113个主工程入口、独立metadata两项及全部辅助检查，8测试槽位/4构建；在本worktree独立构建，结果与总耗时完成后补记。

## 最终完整验证与时间

冻结实现后一次 `--suite all` 完整回归通过：主工程113/113、独立metadata2/2、5个辅助入口46/46用例，无失败/跳过。辅助用例比原45增加1个资源组契约。报告 `runs/test-runner/20261029T083814Z-bc7479fe/report.json`，保留全部JUnit、注册与逐步日志；未重复全仓/quick/delivery。

- 主工程CTest墙钟305.69秒；这是本隔离基线fd1aadf加资源改动的完整一次通过。
- 从runner准备至报告结束总343.85683秒（5分43.86秒），北京时间2026-10-29 16:38:14.902383+08:00开始，16:43:58.757842+08:00结束。
- 冷建worktree的前置依赖准备不计入10项调度对照；最终整轮仍包含增量构建/准备及报告，不能把总耗时当纯调度时间。精确命令、起止与单调耗时在 `runs/test-resource-isolation-final/timing.json`，入口输出runner.log。
- 参考上一片相同8槽位完整记录的365.91秒主工程/379.61秒总耗时，本次观测分别减少60.22秒/35.75秒；此前完整轮次含console首次失败，且checkout、缓存与历史调度成本不同，不作为严格全绿对全绿稳定提速比例。更可比的同worktree10项对照为179.77到108.23秒。

最终113项真实注册均无全局RUN_SERIAL，3项JVM有同一资源锁；事件序列记录62对JVM/普通测试重叠，同组JVM无重叠，活动PROCESSORS峰值8。派生核对在 `runs/test-resource-isolation-final/concurrency-proof.json`。此前未解决的控制台执行ID和目录连接偶发问题本轮均未出现，不宣称已修复其根因。

独立metadata在ROARING_USE_CPM=OFF下完成构建与两个原测试，Hudi/metadata交互全量通过。版本与源码校验不变；未运行上游全套，未验证Linux、真实远程存储或其他内存容量/并发数。语法、本地文档链接及diff检查通过。

交付在 `codex/test-resource-isolation-20261029` 独立分支；main后来推进统计清理并仍有其他未提交工作，未自动合入或覆盖。源码/安装/构建/报告原位保留，不推送。

## 合入main与工作区清理（2026-10-29）

用户明确要求合入main并检查未提交内容。将 `2db9c7a`、`00c07fe` 无冲突合入main `5c78130`，合并提交 `270941e`。保留main已提交的统计采集退役，不从来源分支恢复旧功能。合并新增交互仅测试组织/注册；复用上述完整分支验收，main经统一入口补验tooling29/29通过（`runs/test-runner/20261029T085039Z-00df1a10/report.json`），没有为merge重复全仓。main组合制品未重新做完整引擎回归。

main原有三份未提交差异已逐项核对：两份统计文档是旧版本残留，其中一份反向删除已提交的验证结果并写回“待填充/未提交”，恢复已提交版本；resident白名单删除已不存在的source-statistics case，保留为一行清理提交，不改变任何可选择case的运行行为。两个DS_Store目录缓存删除。先保留全部原始文件副本、原始diff及摘要到 `runs/main-integration-cleanup-20261029-165018/`，可追溯恢复，不清理原有stash、构建、安装和测试证据。

其他活跃worktree/分支保持；资源隔离来源worktree继续保留原始验证日志。不推送。
