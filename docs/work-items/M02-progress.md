# M02 实施进度与验证证据

2026-10-22，基线 `5fe4f58`。本页是实施进度，不是 M02 最终验收；范围与完成标准仍见 [M02](M02-master-worker-compute.md)。

## 原生 DuckDB 入口

已加入 `DuckDBExecutor::query(DuckDBPlan)`。Worker 本地工厂在该任务连接上构造逻辑树，执行器解析根类型后交给 `LogicalPlanStatement → PendingQuery → ExecuteTask → Execute → Fetch`，保留共享实例、每任务连接、并发执行保护、永久停止及目标连接中断。工厂不跨网络发送。原有 SQL 入口保留，分布式主路径暂未迁移。

依赖仍为官方 v1.4.3 动态库。`bootstrap_duckdb.py --cpp` 另外校验源码归档 SHA-256 `b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`，只提取匹配头文件。原生接口明确依赖该版本 C API 内部的 `Connection*` 和 `DataChunk*` 句柄表示；不是稳定插件 ABI。当前编译、链接和运行证据仅覆盖 macOS ARM64、官方 universal 库；Linux 原生路径尚未验证。

聚焦用例 `native_plan`：真实 Parquet 扫描，由 Relation/TableFunction 对象绑定扫描元数据，直接构造原生 Filter、Project、Aggregate；局部计算不经 SQL 文本生成或解析。辅助 SQL 只准备 fixture 及检查连接健康。覆盖跨批次读取、NULL、空过滤、空 SUM、聚合函数本地绑定、错误输入类型、绑定异常、回调取消、长聚合计算中断、取消后复用及永久停止。输入稳定字段适配、生产 Worker 输出发布和多根执行尚待后续实施。

复现：

```sh
python3 scripts/bootstrap_duckdb.py --cpp
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build --target native_plan_test executor_test -j 4
ctest --test-dir build -R '^(native_plan|executor)$' --output-on-failure
python3 scripts/check_module_boundaries.py
```

开发中 `executor` 通过；`native_plan` 最终改动后的聚焦检查通过；模块边界检查通过。完整回归尚未运行，留到 M02 最终代码、文档和环境准备完成后。一次新用例失败来自测试期望值算错（排除 NULL 行后的 SUM 应为 49,499,945），修正断言后通过；不是 bootstrap 失败或引擎语义修改。

独立入口试验发现，在 `RunFunctionInTransaction` 内调用会自行绑定的 `TableFunction` 会重复获取连接锁而挂起；已将 Relation 初始化放到外层，再在事务中绑定 QueryNode。测试执行入口沿同一修复路径。不要在持有 ClientContext 锁时调用自动绑定接口。

## 类型化局部计划契约

新增 `protocol/local_plan.hpp`：局部输入端口、类型化节点、稳定字段引用、输出端口及必需性。支持描述 Input、Filter、Project、Aggregate、InnerJoin、UnionAll，允许多输入与多个真正输出根；不包含文件位置、Attempt、槽位或运行状态。表达式复用公共 `BoundExpression`，以子输入序号和稳定字段 ID 绑定，不使用 SQL 限定名。

`validate_local_plan` 校验版本、Schema、字段/类型/可空性、端口唯一性、节点依赖、环、算子输入输出数量及可达性；序列化为独立 `CSPARK_LOCAL_PLAN 1` 格式，限制负载、字符串、表达式深度与总项数，拒绝未知版本和尾随字段。`local_plan` 聚焦测试通过：双输入 Join 与聚合的双输出根往返，以及环、错误字段、输入序号、Schema、端口、孤立输入与协议版本拒绝。此时仍只是共享值契约，尚未嵌入 Task，也不代表 Worker 已执行这些节点。

## 尚未完成

带端口的 Dataset/Operator、Spark 风格依赖与 Stage 划分、独立 Exchange 布局、类型化任务协议、多输出完整发布、Worker 类型化适配、PG Join 后聚合入口及同图故障重算均未完成，不能据此宣称 master–worker 全链路达成。
