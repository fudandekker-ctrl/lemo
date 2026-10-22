# 统一执行计划

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](design/README.md)为准，不据本文旧实现另定架构。

`include/cspark/plan/plan.hpp` 定义查询计划，`src/plan/plan.cpp` 校验依赖；计划构造与 lowering 统一归 `src/master/planning/`，入口声明在 `include/cspark/master/planning.hpp`。`NetworkCoordinator::execute(plan)` 位于 `src/master/query/coordinator.cpp`。原有网络 `aggregate`、`inner_join` 接口只负责构造计划。本地聚合也使用同一个计划构造器，通过 LocalScheduler 执行阶段。

## 描述内容

- `ExecutionPlan`：分区数、分区规则、阶段列表和结果阶段 ID，以及合并后针对 `input` 视图的 `result_sql` 投影。
- `PlanStage`：阶段 ID、操作、输入/输出结构、DuckDB SQL 和任务列表。
- `PlanTask`：任务 ID、输入列表、输出分区、Join 左侧输入文件数。
- `PlanInput`：二选一，Coordinator 本地文件，或 `{stage_id, task_id, partition}` 生产结果引用。

旧 API 使用 `user_id_modulo_null_zero`：BIGINT 键规范化取模，NULL 到分区 0。SQL 聚合和 Join 使用 `duckdb_hash_1_4_3` 与显式分区键。ScanProject/HashProject 携带通用结构，JoinProject 额外携带右侧结构；边校验按左右输入边界选择对应 Schema。Join 输入列表先左后右；边引用不含 attempt，运行时只能解析到调度器已选中的成功尝试。

校验覆盖阶段/任务 ID 唯一性、输入来源、结构衔接、分区边界、Join 左右边界、缺失生产者、环和无关阶段。执行器按拓扑顺序逐阶段运行；计划数组顺序及阶段/任务 ID 无需连续。阶段内沿用并发任务调度，独立阶段目前顺序执行。外部文件存在性和大小在网络任务下发前检查，真实 Parquet 结构仍由 Worker 检查。

## 可运行示例

先生成输入，在两个独立终端启动 Worker（`serve` 持续运行）：

```sh
./build/cspark demo-data runs/plan-input
./build/cspark serve 127.0.0.1 9101 runs/plan-worker-a
./build/cspark serve 127.0.0.1 9102 runs/plan-worker-b
```

另一个终端提交查询；重复 `--input`、`--left`、`--right` 或 `--worker` 指定多个文件或节点：

```sh
./build/cspark run-aggregate runs/plan-sum --partitions 4 \
  --input runs/plan-input/a.parquet --input runs/plan-input/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102

./build/cspark run-join runs/plan-join --partitions 4 \
  --left runs/plan-input/a.parquet --right runs/plan-input/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102
```

默认两个分区；分区数与文件数、Worker 数独立。每侧文件列表非空，允许零行文件。旧 `cluster`、`cluster-join` 命令保留原来的两文件入口和默认分区数。新命令打印计划，保存 `plan.txt` 和任务描述，最终发布 `result.parquet`，不额外运行单机基准查询。跨主机可用 `--advertise-host HOST`，网络约束见 [网络说明](network.md)。

C++ 可直接生成、检查、修改并执行计划：

```cpp
auto plan = cspark::aggregate_plan({"/data/a.parquet", "/data/b.parquet"}, 4);
std::cout << cspark::describe_plan(plan);
auto result = coordinator.execute(plan);
```

## 边界和验证

这是显式物理执行计划，已有 [有限 SQL 编译器](sql.md)，尚无代价优化器或通用类型系统。`plan.txt` 是检查用描述，不支持反序列化或重启恢复。分区数的协议上限是 10000，不代表当前服务能承受此规模；Worker 队列和注册表容量限制不变，背压属于后续工作。

`network_cluster` 测试覆盖 1、2、4 个分区；单文件/三文件聚合；多文件 Join；三个阶段的分支依赖图、乱序存放和非连续 ID；非法图与缺失输入拒绝；新旧 CLI。结果用双向 `EXCEPT ALL` 对照单机 DuckDB，保留重复行语义。已有真实 Worker 故障、迟到结果、跨节点重试测试继续经由统一计划执行。验证仍限同机独立进程，不证明多机性能或 Spark 兼容。
