# DuckDB 原生片段 Task v6 与两 Worker 交接

本篇的 Task v6 握手与两 Worker 测试属于早期验证。现行能力门禁及格式以[任务协议](../reference/protocols/task.md)为准。

2026-10-29。基线为已提交的首片 `9bdde71`，分支
`codex/duckdb-distributed-planning-20261029`。用户要求先提交首片，再继续推进。
本片实现原生片段跨两个真实 Worker 进程的任务交接，保持既有 Task/Attempt、
文件传输、资源、取消和 Manifest 发布路径。目标见[规划复用方案](../design/planning.md)。

## 实现与职责

- Task 增加 v6 原生计算载荷，与 LocalPlan 互斥，仍使用 `TaskOperation::LocalPlan`，
  Result/Remote 及 Task/Attempt 身份不变。不修改旧 v1–v5 字段含义和编码选择。
  原生二进制使用 hex，来源和输出使用公共 Schema，不把 DuckDB 对象传入协议基础层。
- 当前只准入 whole staged files / typed empty、单个 Single 输出，禁止 URI/range、
  Hash/Range 输出和表写入。载荷、端口、Schema、版本/build identity 和输入覆盖显式校验。
  原生 payload 最大 1 MiB、port=1..128，限制 Worker 内注册函数集合增长。
- `native_planning/task.cpp` 把值合同接回原生片段；Parquet 通过 TableFunction/Value 参数绑定，
  empty 通过原生 SelectNode、typed NULL 和 false 构造，不生成业务 SQL。
  验证输入类型、字段名称和位置，防止两个同类型字段交换后被静默接受。
- Worker 在现有 input fetch 之后调用原生绑定，在原有 DuckDBExecutor 查询中执行，
  用既有 ShuffleWriter 输出。执行错误/取消依然由临时目录清理与成功发布围栏处理，
  没有第二套输出、调度或恢复权威。
- 来源合同改为 DuckDB RegisteredStateManager 中的 **连接私有** SourceState。
  共享数据库内的 table function 只保存不可变 port，不保存某个查询的身份/Schema；
  库内仅串行化注册 DDL，执行不经过该锁。相同连接重新声明冲突合同会拒绝。
- Worker 广告 Task 6，客户端对原生提交做 capability 检查。Registry 允许旧 Task 5
  执行原有任务；同 incarnation 不允许协议能力变化。不会向旧 Worker 降级发送原生任务。

新入口是显式 Task API；正常 PG/Stage 编译器尚未产生原生片段。
网络测试在父进程中按返回 Manifest 验收并选择上游结果，再提交消费任务，
不是自动执行整个原生查询 DAG，也没有新实现 DAGScheduler/AQE。

## 源码依据、采用与保留差异

固定 DuckDB 2.0.0，归档 SHA-256、Planner/codec/绑定替换证据沿用
[首片审计](duckdb-native-fragment.md#上游实现依据与差异)。本片另读：

- `src/include/duckdb/main/client_context_state.hpp` 的 RegisteredStateManager：
  用原生连接状态生命周期承载合同，不放进进程全局可变函数信息。
- Catalog/CreateTableFunction、TableFunctionInfo/FunctionData 及 LogicalGet 原生
  Serialize/Deserialize 回调：定义和来源合同分离，接收时核对注册 Schema/身份。
- `parser/expression/constant_expression.hpp` 的 FromValue / Boolean、SelectNode 和 EmptyTableRef：
  使用上游构造器保留空输入类型，不把 Value 当作未绑定 literal 强行构造。
- `modules/cluster/worker/src/{server,task_execution,fragment_execution,shuffle_io}.cpp` 和
  `modules/cluster/protocol/src/{task,remote_task}.cpp` 的正常、错误、取消、重复提交及发布路径；
  沿用其资源、文件和 Attempt 围栏。既有网络测试的 posix_spawn/子进程退出方式作为 fixture 参照。

没有修改固定 DuckDB 源码或依赖；没有添加 JVM、另一套 Analyzer 或 LocalPlan 翻译回退。
本片只使用已有原生类型和文件端口，不接原生聚合状态，不重新审计或迁移 Spark 故障恢复/AQE。
build identity 是固定源和 lemo 原生接口版本标签，不构成任意扩展/编译配置的兼容证明。
来源标签由受信任编译/派发端声明；没有增加 Catalog 固定快照核验能力。
原生解码沿用既有受信任 Task 边界，不是对任意客户端开放的通用安全反序列化服务。

## 选择的验证范围

所有准备、注册和执行均使用 runner，从 `--list` 开始；build/jobs 各 4，
构建目录为本树 `build/test-runner`。依赖仍是 runner 验证的只读固定 DuckDB 与
`pg-test-20261028-91a68f1e`，不改其他 checkout 的安装、build 或服务。

| 精确入口 | 证据范围 |
|---|---|
| native_fragment_network | 两个 posix_spawn Worker 进程；12002 行多文件来源、裁列/表达式、NULL/重复行；Worker A 输出直接经网络成为 Worker B 输入；下载结果与单实例 DuckDB EXCEPT ALL 双向比对 |
| native_fragment_network | 统计确认 source/exchange 文件传输；同 Attempt 重发只执行一次、不同载荷复用身份拒绝；错 Attempt Manifest 拒绝；损坏原生载荷/Schema/同类型列顺序错误不发布；新 Attempt 成功；typed empty |
| native_fragment_network | 同一 Worker 共享数据库上相同 port / 不同身份并发执行；长 CrossProduct 取消后无结果，后续任务仍成功；close_query 清理并拒绝重提/旧输出读取；旧 Task 5 Worker 在 submit 前拒绝 |
| native_fragment | 原有跨实例闭环回归，以及同类型列位置错误拒绝 |
| task_protocol | v6 二进制含 NUL/引号/反斜杠往返、Remote 嵌套、旧格式测试；混合计算、build/来源错误、输入重叠、range/Hash/表输出、超大载荷及非法 hex/降级头拒绝 |
| worker_node、worker_local_plan、native_plan | Worker 调用/输出/资源实例及旧原生提交路径；旧 LocalPlan 仍使用原契约 |
| cluster_registry | Task 6 准入、Task 5 保留、旧能力拒绝和 incarnation 内能力不变 |
| scheduler_retry、network_lifecycle | 原有 Task/Attempt 重试与网络服务生命周期未改变 |
| module_boundaries | 值协议不依赖 DuckDB，Worker 显式依赖原生桥接，源文件归属及 include/链接隔离 |

没有改变正常关系规划器、表格式或业务事务，未选择全仓计算和存储测试。
上述集合用于本片最终范围回归；不把独立 native 网络任务当作自动 Stage 编译或全量 SQL 验收。

## 迭代与最终证据

初次编译依次暴露 Catalog Identifier/函数指针返回类型、Literal 构造接口及 macOS
spawn.h 与 DuckDB 内部宏的 include 顺序问题，均在本树修复，没有修改依赖头。
runner 对准备命令失败标记 environment-failure；这些是实现编译失败，不是 bootstrap 或产品测试结果。
原日志保留于 `runs/test-runner/20261029T043707Z-50bb8c6d/`、
`20261029T043756Z-a53ffa6b/`、`20261029T043955Z-4c38671b/`、
`20261029T044024Z-f75fdd96/` 的 `command-003.log`。

- `runs/test-runner/20261029T044148Z-419a3311/report.json`：首次 native_fragment / native_fragment_network / task_protocol 3/3 通过。
- `runs/test-runner/20261029T044436Z-50404dbf/report.json`：增加能力/empty/字段约束及 Registry 后 4/4 通过。

最终在代码、文档与依赖预检完成后，对表列十个精确入口运行一次范围回归：

```sh
python3 scripts/run_tests.py --suite all \
  --tests native_fragment native_fragment_network native_plan task_protocol \
    worker_node worker_local_plan cluster_registry scheduler_retry network_lifecycle module_boundaries \
  --duckdb-root /Users/dekker/code/ai/lemo/.deps/duckdb \
  --pg-deps /Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e \
  --build-jobs 4 --jobs 4
```

**结果：10/10 通过**，总墙钟约 8.59s；其中真实两进程 native_fragment_network 约 0.77s。
原始报告 `runs/test-runner/20261029T045052Z-25aa3ea7/report.json`，输出同目录 `command-005.log`。
最终准备/构建/注册检查报告为 `runs/test-runner/20261029T044953Z-ef70bcee/report.json`。
runner 源码指纹为 `df7521916a0a6134b245363900d52836710d4fdefa427817828a70e21c9cdc0d`，
网络测试制品 SHA-256 为 `f025e333d5acb069fabb6e16dd00fbd520dea199396b82bd322179463f006df8`。
模块边界、旧 Worker 执行与 Task 编码入口均包含在此次集合，未追加重复 quick。
最终测试后仅补充文档证据，不改变运行制品。

测试中转文件及子进程目录仅由测试自己创建和清理；失败保留证据目录并打印路径。
不复用其他活跃 checkout 的 build，也不使用同进程 Worker 替代跨进程证据。
首片已提交 `9bdde71`；本片当前尚未提交、未推送。

## 剩余范围

尚未接入自动原生 DAG 切分/Stage 编译、Hash/Broadcast Exchange 策略、聚合状态、PG Query
及 Describe/权限集成；没有验证多主机、跨平台/扩展配置、Worker 崩溃后的原生 Attempt 重算、
master 重启恢复或完整原生 SQL 形状。部分普通类型的映射存在，不代表每一种已通过本片网络验证。
下一片才应在原生图上引入明确的分布要求、Exchange 和分区覆盖证明。
