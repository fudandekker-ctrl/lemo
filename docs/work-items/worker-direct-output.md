# Worker 与 DuckDB 的直接输出交接

日期：2026-10-23。基线 `265e17d`，分支 `codex/worker-direct-output`。用户授权在独立 worktree 实现 Worker 输入、计算、输出的交接，移除 LocalPlan 的整表中转。标准架构见 [Worker 与 DuckDB](../design/worker.md#5-compute-worker-与-duckdb)。

以下 LocalPlan、空桶文件和写出证据属于该历史切片。现行中间 Shuffle 空桶采用[显式空块合同](../reference/protocols/task.md#task57空-shuffle-块)，文件输出边界按任务类型核对。

## 当时的范围与实现

- 输入：保留 WorkerServer 的固定文件下载/URI、端口映射及 LocalInputBinding；adapter 用固定 Schema 绑定 read_parquet。不重新引入逐行输入预检，不新增网络流式 Reader。
- 计算：保留 LocalPlan → DuckDB 原生 LogicalPlanStatement → PendingQuery → DataChunk；每 Worker 共享实例，任务独立连接；多输出仍分别执行计划根。
- 输出：`ParquetOutputWriter` 接收借用批次，先校验输出 Schema/NULL/DECIMAL，再使用 DuckDB VectorOperations::Hash 按固定桶数生成行选择向量，将切片交给内置 Parquet copy 的 bind/init/sink/combine/finalize 回调。未实现自有 Parquet 编码器。
- 单分区及空桶均写出有效 Parquet；累计行数、完成后记录实际文件字节，不再执行逐桶 COUNT。Writer 使用同一实例的独立连接/事务保存写入上下文，不创建临时关系。
- 生命周期：Worker 拥有端口契约及候选目录；Writer 不发布，也不选择 Attempt。所有端口完成、布局校验及 Manifest 写完后才 rename；远程发布和取消胜负仍由 WorkerServer 裁决。取消联动 Writer 连接和 HDFS bridge，批次/桶/收尾之间检查停止；底层正在进行的单次编码/写入不承诺立即抢占。异常先销毁 Writer 状态及连接，再移除不完整目录。
- 不改线协议、文件名、Hash 语义、Master 镜像、Tracker、恢复预算或结果游标。旧 SQL 任务保留原输出路径。`DuckDBExecutor::materialize` 仅保留为旧路径对照实验辅助，普通 LocalPlan 不再调用。

## 固定版本与容量边界

复用 checksum 固定的 DuckDB 1.4.3 头文件与动态库，内部 CopyFunction 回调不属于稳定 ABI。Hash 与文件编码依然由 DuckDB 提供；不声明第三方 Spark Shuffle 协议兼容。

按桶惰性打开 Writer；固定 DuckDB 2.0.0 已忽略 bind 的废弃 row_group_size 选项，原路径不保证 2048 行刷新。显式缓冲路径、批量编码及其限制以[当前 Writer 设计](../design/execution/shuffle.md#shuffle-writer-evolution)为准。桶多时存在每桶缓冲及打开文件描述符成本，超大桶数、宽行极限和长期容量尚未验证；内存及 spill 使用实例共享预算。压缩文件大小可能因行组布局而变化。

## 验证

开发期原生计算/Worker/类型化执行 5/5 通过；扩展现有 worker_local_plan 验证多批次、Single 与按 BIGINT/VARCHAR/DATE/DECIMAL/BOOLEAN/INTEGER 分桶，逐桶用双向 EXCEPT ALL 对照 DuckDB SQL，核对 NULL、负数、宽字符串、精度及行数/字节。保留多端口、空桶、输出违规、第一端口已写后后续计算失败、网络发布及取消检查；新增实际文件打开失败、计算中停止及停止后拒绝 finalize。

最终聚焦 worker_local_plan、worker_resources、typed_recovery、task_protocol **4/4 通过**；模块边界检查 **171 文件通过**；Debug 构建无新增警告，差异空白及文档链接检查通过。

一次最终主仓库完整回归为 **54/55 通过，1013.59 秒**，其中 network_cluster 206.51 秒通过，覆盖真实 Worker 失败、输出丢失、迟到结果及取消。失败为旧 worker_node 测试在外部排序运行期间遍历 spill：文件发现后被 DuckDB 删除，后续 file_size 抛 ENOENT；不是计算输出错误，也不是 bootstrap 故障。此前聚焦 worker_node 已通过，完整回归原始失败保留。

仅修复 `modules/cluster/worker/tests/worker_test.cpp` 的监测竞态：允许运行中的文件消失，其他 stat 错误仍抛出，保留真正发生 spill、100 万行结果与关闭后无残留断言。修复后 worker_node **连续 3/3 通过（2.97 秒）**。完整回归前后源码/可执行文件摘要核对，只有此测试源码改变，生产源码和 lemo 主程序均未改变；因此仅重建并复测受影响测试，不重跑完整回归，不将结果改写成一次 55/55。

记录见 [机器可读验证](worker-direct-output-validation.json)，原始日志位于本 worktree 的 `runs/final-ctest.log` / `final-ctest.xml`、`preflight-focused.log`、`worker-node-recheck.log`，制品摘要位于 `runs/final-input-sha256.json`。未修改独立元信息服务制品，不另跑其无关独立回归。代码已本地提交，未合并、未推送；spill 监测测试修复单独保存为 `43a0880`，直接输出功能作为独立提交保存。

## 历史局部实验

手动目标 `output_benchmark` 不属于 CTest，不增加正常回归耗时：

```sh
cmake --build build --target output_benchmark
./build/output_benchmark legacy runs/bench-legacy-1 1000000 32
./build/output_benchmark direct runs/bench-direct-1 1000000 32
```

每次新进程、独立目录，4 线程、256000000 字节 DuckDB 预算；输入 100 万行 BIGINT/VARCHAR、32 桶，固定原生扫描计划。legacy 完整复现旧 materialize + 每桶 COPY/COUNT，direct 使用新 Writer；每种模式各 3 次，交替顺序。计时包含结果计算与写出，不包含源文件生成；RSS 为整个进程峰值，包含源文件生成，不能当作 Writer 独占内存。记录在 worktree `runs/bench-*.json`。

| 指标 | legacy | direct |
|---|---:|---:|
| 输出行数 | 1000000 | 1000000 |
| 执行写出耗时中位数 | 0.377619 秒 | 0.348531 秒 |
| 进程峰值 RSS 中位数 | 215121920 字节 | 136249344 字节 |
| 输出文件累计字节 | 12781265 | 13005396 |

本实验耗时约下降 7.7%，进程峰值 RSS 中位数约下降 36.7%，文件约增大 1.75%；不推广为全查询或集群收益。旧路径写临时表 100 万行，新路径为零，是实现路径差别；不将其当成测量出的磁盘字节。未测量 spill 峰值、累计磁盘 I/O 或分布式网络流量，也不宣称它们为零。

验证范围为 macOS ARM64、本地及回环多进程，Linux/物理多机未验证。
