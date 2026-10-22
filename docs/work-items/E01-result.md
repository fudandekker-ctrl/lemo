# E01 实施与验证记录

基线：`8748eafdd600dc00feb2bb61187c646e17d56fec`（handoff-v1）。工作分支 `codex/e01`，独立 worktree `cspark-e01`。本任务仅修改分配文件，没有修改公共 Task/RPC 协议、CMake 或其他切片文件。

## 已实现

- 新增 `ExecutorResources{threads, memory_bytes}` 与两参数构造；原 `DuckDBExecutor(temp_directory)` 保持兼容，默认仍为 2 线程、256000000 字节（原 DuckDB `256MB` 的十进制含义）。资源值先校验再创建目录/引擎。线程支持 `1..INT32_MAX`；字节数支持 `1..INT64_MAX`；零和范围外值拒绝。`uint64_t` 字段避免字符串单位歧义。
- Worker 固定两个执行槽位，进程启动读取 `CSPARK_WORKER_THREADS`（默认 4）及 `CSPARK_WORKER_MEMORY_BYTES`（默认 512000000）。输入只接受不带符号/空白/单位的十进制整数；线程总额为 `2..4294967294`，内存总额为 `2..18446744073709551614`。溢出或不足两槽的配置在监听前拒绝。值未设置使用默认，空字符串拒绝；Depot 不读取这些 Worker 配置。
- 每槽分配 `floor(total / 2)`；奇数余量保留，不借给另一槽。两实例配置总和不超过输入总额。每任务仍有独立 `spill` 路径，生命周期和取消行为沿用原实现。
- 实际任务实例启动后查询 `current_setting('threads')` 和 `current_setting('memory_limit')`，与预期线程值和 DuckDB `format_bytes` 显示值核对。成功后在任务私有目录写本地 `resources.txt`，供诊断与脚本检查；内存设置字符串是引擎格式化显示，并非内存占用测量。没有扩展 RPC。

配置例子：`CSPARK_WORKER_THREADS=5 CSPARK_WORKER_MEMORY_BYTES=128000001 build/cspark serve 127.0.0.1 0 runs/worker`，两个任务实例均为 2 线程、64000000 字节，余 1 线程和 1 字节不分配。

## 聚焦验证

环境：macOS ARM64、Apple Clang 14.0.3、DuckDB v1.4.3。独立 `build/` 与任务临时目录；仅不可变依赖路径指向原 worktree 的 `.deps/duckdb`、`.deps/pg_query`。没有 bootstrap 失败。

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DDUCKDB_ROOT=/Users/dekker/code/ai/cspark/.deps/duckdb \
  -DPG_QUERY_ROOT=/Users/dekker/code/ai/cspark/.deps/pg_query
cmake --build build --target executor_test cspark -j 4
ctest --test-dir build -R '^executor$' --output-on-failure
python3 scripts/test_worker_resources.py build/cspark
```

- 编译通过；executor **1/1 通过，0.59 秒**。覆盖默认调用、显式值可查询、两个不同实例设置独立、变更一个实例不影响另一个、零/超大值拒绝；保留原取消、停止回调、取消后新查询等用例。新增每实例 1000000 字节下实际聚合 OOM，随后简单查询仍成功。
- 独立脚本 **PASS**。它仅启动/终止自身 Worker，使用既有 CSP1 协议，不需 Python 第三方包。覆盖 12 组非法进程配置（零、不足两槽、单位、负号、正号、空白、整数溢出、线程超范围、空串、尾随字符）。
- 有效配置总额 5 线程/128000001 字节下，同时提交两个长聚合，读取两个实际实例的核验记录，确认均为 2 线程/64000000 字节；取消两者，确认均进入 cancelled，再成功执行后续两任务。
- 单独低内存 Worker 总额 2 线程/2000000 字节，每槽 1 线程/1000000 字节。100 万分组查询实际返回 `Out of Memory` 且 Attempt 状态为 failed，未产生发布的 output 目录；后续简单任务 succeeded。此测试没有宣称触发 spill。

组合后的 `network_cluster` 与最终完整回归交由集成人一次运行，本分支没有重复无关存储回归；本分支通过不代表组合分支已验证。

## 边界

这是任务用 DuckDB 实例的配置预算，不是 Worker RSS 硬上限。网络缓冲、运行时、其他内存及 DuckDB memory_limit 不覆盖的分配均不受该值硬限制；线程设置也不是进程全部线程上限。超大但范围合法的值只代表配置可表示，不保证主机能提供资源，创建引擎仍可能因资源不足失败。极小合法内存可以启动 Worker，但可能无法完成任何任务。

没有实现动态槽位、公平调度、跨节点能力/UDF 协商、OS 隔离或 spill 测量。测试为本机两个并发执行实例，不证明物理多机、Linux、Spark 语义兼容或峰值 RSS。未 push。
