# Q2 共享本地源读取与复测

本文保留当时实验和输入组织的历史证据；直接向 Master 注册文件的入口现已移除，不作为当前操作指南。现行初始化与部署见[元信息设计](../design/metadata.md#部署模式与同一实现)和[内表标准导入](../guides/tables/internal.md#批量-parquet-初始化)。

范围：修正三机本地副本比较的数据访问入口，只复测 TPC-DS SF10 Parquet Q2；不修改关系优化器、调度状态权威或恢复选择机制。基线 main `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9` 加本项工作区改动，未提交或推送。旧报告保留，不能作为双方同路径直接读取的公平比较。

## 来源与采用

实际检查 Spark v3.5.2 的 [FileScanRDD.scala](https://github.com/apache/spark/blob/v3.5.2/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala)：`PartitionedFile` 固定文件/range，`compute` 内 `readCurrentFile` 在执行节点调用 reader；默认缺失文件报错，完成/取消沿任务退出关闭 iterator。检查 [FileSourceStrategySuite.scala](https://github.com/apache/spark/blob/v3.5.2/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala) 的完整文件/多文件打包/大文件分片断言。未运行上游测试；未检查 Hadoop LocalFileSystem 内部实现或全部故障重试测试。

沿用“固定文件和范围进入任务、执行节点打开文件”的机制。lemo 保留 DuckDB 范围执行、现有 Stage/Attempt 重试及恢复；不引入 Hadoop/JVM reader。该历史制品的 `--shared-table`（后曾规范化为 `--master-shared-table`，两者均已退役）声明所有候选 Worker 均有不可变副本，复用现有 URI wire 编码，不增加副本权威；普通 `--table` 与 master 输入分发现已退役，当前统一来源合同见[扫描规划](../reference/scan-planning.md)。部署时摘要校验与只读挂载；不声称运行时发现或逐任务摘要校验。

## 验证选择

具名场景：`bound_plan` 检查元信息及重复来源保留；`worker_local_plan` 检查范围输入经真实 RPC 到 Worker 后直接本地读取、缺失文件失败、非法 URI 拒绝、源文件保留和原传输复用路径；`task_protocol` 检查既有协议兼容。另运行模块边界检查、三机输入 SHA 校验和仅 Q2 的首次 + 一次重复比较。无需全仓回归：新路径为显式入口、原默认分支不变，受影响边界为源发现、URI 验证、Worker 输入及真实远程查询。

环境预检：本机原 build 仍指向 DuckDB 1.4.3，编译最新 main 的 2.0 API 失败；未覆盖旧依赖，改用远端已固定 2.0 依赖的独立构建副本。主机缺少 patch 工具，改在构建容器内应用补丁。二者均为环境准备问题，未计为产品测试失败。

## 实际结果与制品

Linux Release 聚焦集合 3/3 通过（worker_local_plan 23.66s、bound_plan 3.51s、task_protocol 0.70s）；模块边界与 diff 检查通过。首次新增测试 fixture 把 string 当 path 调用 .string()，编译失败，修正后重新编译；正式所选集合运行一次通过。未运行全仓回归或上游测试。

三机原始 53 个 Parquet 和查询文件 SHA 校验通过。各 3×8 逻辑 CPU、每机 16 GiB 引擎预算/24 GiB 容器上限，控制端 .194 的4 CPU/16 GiB；双方顺序执行原始 Q2，未清 OS 缓存，后台负载未隔离。

| Q2 样本 | lemo 本地直读 | Spark SQL | 数值及顺序 |
|---|---:|---:|---|
| 首次 | 19.7668s | 18.8816s | 2513 行一致 |
| 重复一轮 | 21.5819s | 3.4699s | 2513 行一致 |

两轮 lemo 完整 Worker 记录各172份；计划保留范围任务并使用 file:///work/dataset 输入，CoordinatorSource 逻辑输入字节增量均0，Stage7 输入等待0。直接本地 I/O包含在局部执行时间内，不能把源RPC计数0当成磁盘读取0。重复一轮 Stage7跨度4.67s、Stage5 Join+聚合10.07s、外层setup0.156s。旧分发记录对应53.95s、8.08s、6.129s，仅作历史路径对照，不能当作负载/缓存完全隔离的优化增益实验。Spark新应用首次初始化显著，重复只有一个样本，不能据首轮接近宣称稳定性能相当；重复样本约6.22倍差距。

证据目录：`runs/q2-local-source-20261028/`，包含 HTML、analysis.json、原始两轮结果/计时、两套计划、344份Worker区间、Spark事件、测试注册/日志、各机预检、制品摘要和local-source.patch。最终制品为main 01bf88d加该补丁；不是已提交main制品。未提交、未推送。

## main 默认依赖环境收尾

用户要求同时修正main本地默认环境。已将原 `.deps/duckdb` 1.4.3缓存移至 `.deps/duckdb-retained-1.4.3-20261028`，默认路径通过当前 bootstrap 的固定SHA校验重新安装官方2.0.0库及匹配C++头文件，重新配置原build，lemo/lemo_pg编译成功，实际动态库API返回v2.0.0。没有修改或卸载其他worktree依赖。记录在main-dependency-update.log、main-configure.log、main-build.log和main-environment.json。

同次环境收尾还将默认 `.deps/duckdb_extensions` 的旧1.4.3制品移至独立留存目录，通过当前bootstrap的固定SHA安装2.0.0的httpfs/avro/iceberg，三项均在2.0.0库中实际LOAD成功。记录main-extension-update.log和main-environment.json。复测所启服务均已停止、OOMKilled=false，输入、旧制品和证据保留。

## 剩余差距的计划核对

本地直读后再次核对原始计时，两边均从提交SQL到完整收取结果；lemo阶段执行20.258s，客户端21.582s，主要差距确实出现在执行窗口。重复样本仅一次且192背景负载高，不能把6.22倍当作稳定统计值，额外诊断/持久记录开销仍未隔离。

保存计划与完成任务指标显示，双方销售输入均21,598,827行。lemo Stage7扫描/投影/Union后输出21,598,827行、88,191,909字节Parquet，再在Stage5执行Join/聚合；Spark扫描Stage19包含BroadcastHashJoin和partial HashAggregate，48个任务共输出6,667条Shuffle记录、371,430字节。两边输出格式不同，不把字节比等同传输开销比。lemo计划auto-mapjoin=off、cost-based-join=off（代码默认），Spark实际采用广播；下一项候选为已有广播策略的单独对照，尚未开启或复测。该结构差异是实证，不能由此宣称DuckDB内核本身慢6倍。证据：plan-comparison.json及compare_plans.py。

## 打开 auto-mapjoin 的同制品复测

用户要求打开现有自动MapJoin验证。复用完全相同的lemo `c5d82cdad332edc4db3354cf5ef0524f37ce0af991d9bd340b930eef11737237`、PG模块及DuckDB2.0.0制品；仅加`--optimizer-rule auto-mapjoin=on`，保留AQE on/CBO off。三机数据重新校验，仍相同本地副本、原始Q2、24分区与原资源上限。未改引擎或全局默认值；同制品聚焦测试证据复用，本次只增加Q2四轮执行及计划/结果验证。准备时新目录漏复制制品SHA清单，补齐后才启动测量；不是SQL失败。

| 样本 | lemo MapJoin ON | Spark SQL | 数值及顺序 |
|---|---:|---:|---|
| 首次 | 16.3256s | 14.6768s | 2513行一致 |
| 预热1 | 14.3747s | 4.1440s | 2513行一致 |
| 预热2 | 14.9935s | 2.6687s | 2513行一致 |
| 预热3 | 14.2431s | 2.1725s | 2513行一致 |

预热中位数14.3747s / 2.6687s，比例5.3864。OFF历史单次预热21.5819s，只作参考，不是本轮交错控制实验；Spark仍有预热下降趋势，3个样本不证明稳定分布，192背景负载仍高。

四轮实际计划各选中2处初始MapJoin（来源73049行、1814672字节），阶段11→10、任务172→148。销售扫描Stage5已包含Union、广播Join与局部聚合，输出6290行，不再先输出21598827行。其三次预热跨度7.25/7.57/7.42s；其余多个后续阶段仍约5秒。四轮源CoordinatorSource输入字节增量均0。完整Worker区间共592份，每轮148份；结果全量用Decimal数值规范化并按顺序相等，未放宽容差。

证据：`runs/q2-mapjoin-20261028/` 下HTML、analysis.json、q2.json、各轮实际结果及计划、Spark事件、592份Worker区间、master-command.json、制品摘要、各机预检与资源记录。该目录制品摘要与上一轮完全相同。该复测不授权改变全局默认策略。

MapJoin复测所启四类服务均已停止，三机容器exited且OOMKilled=false，数据、运行目录和证据保留。HTML内容、链接、中位数、同制品身份及四轮计划/结果已核对。

## 剩余耗时的进一步定位与用户范围纠正

复用MapJoin ON三次预热，控制区间均无丢失。代表14.3747s样本中：销售融合阶段7.2538s，之后5.6160s，其余1.5049s。后半段checkpoint_write区间并集4.5092s，与Worker fetch/execute重叠3.1124s，未重叠1.3968s；不能把累计同步7.8019s当作可直接节省7.8s。仅24行输出的Stage9仍24个任务，任务执行中位数3.18ms、派发跨度0.750s、阶段跨度0.763s。

Worker独立采样：宿主旧GDB缺符号/兼容性、原容器缺ptrace权限，准备专用Ubuntu GDB15调试容器后，在设置sysroot和file再attach的第二次诊断中取得可解析栈。两次诊断运行都与原结果按Decimal和顺序一致，其耗时全部排除；诊断只安装工具于本任务容器，不改宿主ptrace策略或引擎。三次快照217线程各一份，前两份共5个线程栈命中validate_chunk→ParquetOutputWriter→execute_local_output中间物化回调，其中3个含Value::ToString，第三份未命中。只证明路径热点，不能据此报CPU占比。

解析保存的LocalPlan确认：Stage5 Project11有7个需要acceptance的CASE，ELSE为Cast(Null DECIMAL(38,0)→DECIMAL(7,2))；root为Aggregate12。expression_requires_acceptance按非widening cast标记，execute_local_output因此将投影先写checked临时Parquet，逐值GetValue/NULL检查/Decimal字符串精度检查，再由第二次原生查询读回聚合。已读取固定DuckDB2.0.0 decimal_cast.cpp、unary_executor.hpp、scalar_executor.hpp；常量NULL由ScalarExecutor传播，不调用实际转换。未修改此判断或校验实现、未测量修复收益。

用户重申当前阶段“不做高可用，先不考虑故障恢复”。当前TaskSetManager却无条件reserve_attempt→save_request→select，分别同步写.reservation/.remote/.selected，并把SavedAttemptRequest持久化凭据用作正常结果选择前置条件。应将普通查询的运行期身份/请求快照/结果选择保留在master内存，把跨进程恢复持久化移出普通查询热路径；这是一项待实施的范围纠正，不应把当前恢复记录当作必须保留的查询开销。此处只定位并明确最小方向，尚未改变运行时状态或恢复契约。

原始分析与证据在deep-diagnosis.json、deepen.py、stage5-expression-inspection.txt、inspect_plan.cpp、stack-summary.json、profile-stacks/resolved-*、profile-results和profile2-results。全部诊断进程结束后停止本次启动的master/Worker/调试容器，保留原始证据与输入。
