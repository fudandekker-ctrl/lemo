# S01 实现交付

基线：`8748eafdd600dc00feb2bb61187c646e17d56fec`（handoff-v1）。独立 worktree `cspark-s01`，分支 `codex/s01`。未修改公共计划、任务、网络协议、检查点编码、Worker 或 SQL 语义；未实现 AQE。

## 实现与有效性

新增纯模块 `stage_statistics.hpp/.cpp`。`summarize_stage` 接收 ExecutionPlan、query ID、实际保存的 execution.plan 的 SHA-256、stage ID 和调用方已选中的 ResultManifest 集合；按分区汇总 rows 和 stored_bytes，并保留选中 TaskIdentity。函数无网络、文件和 DuckDB 依赖。

拒绝缺任务、重复任务/混合 Attempt、错误 query/stage/task/operation、缺输出、重复分区、重复输出路径、越界分区与 uint64 计数溢出。不同 producer 的同一分区合法合并；零行输出显式保留，与缺失输出不同；重复汇总从空结果重建，不累加历史数据。

Coordinator 保持原有选择、失效与恢复逻辑。仅在全部有效输出完成、最终文件丢失重算完成且查询发布成功后，重新遍历最终选中集合生成 `stage-statistics.txt`；不发布中间阶段的“完整有效”快照，因此重算时不存在须同步撤销的有效统计。恢复先删除旧诊断和暂存文件，再验证并重建输出；从不把诊断读作恢复依据。失败/取消清理诊断，成功后取消仍由现有发布线性化点拒绝。

诊断先完整写暂存文件、关闭并检查，再 rename 原子发布。诊断是 best-effort：写失败删除诊断并记录警告，不改变已发布查询的成功状态。读者必须同时确认原查询发布凭据有效，不能仅凭诊断文件声称查询成功。崩溃发生在结果发布后、诊断发布前时，结果可能有效但诊断缺失；这是允许的诊断缺口。

写表 Stage 明确记录 `unsupported write_table`，不输出该 Stage 的伪统计；先行非写 Stage 可正常观测。stored_bytes 是文件存储字节，不是内存占用或网络传输量。本次最终诊断不提供在线 Stage-ready 事件，不能直接用作 AQE 调度协议；后续必须另确认公共统计与计划版本契约。

## 格式示例

```text
cspark_stage_statistics 1
validity published_query_only
stage 0 query "query-token" plan_sha256 aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
selected 0 2
selected 1 1
partition 0 rows 0 stored_bytes 25
partition 1 rows 7 stored_bytes 45
end_stage
stage 1 unsupported write_table
```

## 验证

环境：macOS ARM64，Apple Clang 14.0.3、CMake/Ninja。独立 build/runs；DuckDB/libpg_query 只读指向原 worktree 已校验的不可变制品，没有共享可变 Python 环境。本次不需要 Python 集成 fixture；未以测试注册较少声称完整回归。

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DDUCKDB_ROOT=/Users/dekker/code/ai/cspark/.deps/duckdb \
  -DPG_QUERY_ROOT=/Users/dekker/code/ai/cspark/.deps/pg_query
cmake --build build -j 4
ctest --test-dir build -R '^(stage_statistics|frontend|network_cluster|coordinator_checkpoint)$' --output-on-failure
```

纯模块测试覆盖显式零行、多 producer、错身份、重复/混合 Attempt、缺任务/输出、重复输出、溢出、幂等汇总与写表拒绝。最初单测 fixture 错把 legacy scan_plan 的 PartitionRows 当单输出，已修正为两分区；这是测试数据错误，不是 bootstrap 故障。第一次 network_cluster 的新断言辅助函数误用恢复入口，在仍持有 lease 的进程内 Coordinator 上申请第二把排他锁；改为直接读取不可变 plan/attempt 文件，并保留发布 fence 断言和既有结果正确性验证。恢复入口及锁实现均未改变。

网络测试从最终持久化的、未失效的 selected manifest 独立重建预期统计，与完整诊断文本比较；覆盖普通 typed scan/Join、真实 Worker 暂停/终止后重试、shuffle 丢失重算、最终输出丢失重算与预算耗尽、Coordinator SIGKILL 后各恢复模式、写表 unsupported、执行中及最终计算取消。恢复测试主动放置伪“完整统计”和崩溃暂存文件，验证其被忽略并重建。故意阻塞诊断暂存路径，验证诊断 I/O 失败不会让已发布查询变成失败。

最终聚焦结果：stage_statistics 通过（0.38 秒）、frontend 通过（0.47 秒）、coordinator_checkpoint 通过（2.37 秒）；修正测试辅助函数后的 network_cluster 通过（65.07 秒），日志为本 worktree 的 `runs/network-focused.log`。未重复运行已通过的 frontend/coordinator_checkpoint。编译及 `git diff --check` 通过，无 bootstrap 故障。最终组合完整回归由集成人执行一次。未在物理多机/Linux 运行，未声称 Spark 兼容。
