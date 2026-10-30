# P02：最小公共计划契约与 PG 执行桥接

2026-10-22。授权范围来自本次讨论确认：Scan/Filter/Project/无分组 SUM 的公共带类型计划、PG 实验输出转换、C++ 到现有 ExecutionPlan 的转换，以及实际结果、NULL、溢出和重试验证。起点为 `b5d6b68`，实现于 main，未 push。本切片不替换默认 SQL 入口。

## 已实现

- `bound_plan.hpp/.cpp`：独立版本化公共结构与有界文本 codec，稳定字段 ID、精确来源身份、类型/NULL/能力校验。
- `tools/pg_frontend/compile.py` / `adapt.py`：真实 PG analyze/rewrite/planner 和已有 Plan/Expr 导出，经显式转换产生公共计划。PG 仍为固定五字段映射、私有实例及模拟成本统计；不会将实验 JSON 原样当作公共 API。
- `sql` / `explain --native-query`：显式公共入口，Catalog 按计划 revision pin 并核对完整快照；本地文件按现有内容指纹机制执行。拒绝无静默 fallback。
- 全局 SUM 为多个局部任务加一个最终消费者，结果 DECIMAL(38,0)，无有效输入返回一行 NULL，局部/最终结果均作 38 位范围检查，失败不发布结果。
- 完整 PG→真实五类型 Iceberg→Catalog→两个 Worker 的验证发现现有扫描器缺少 INTEGER/DATE 映射；补齐 int/date 两个映射，复用已有执行类型支持。未升级依赖或改变持久协议。

规范、示例与边界见 [公共计划 v1](../reference/protocols/bound-plan.md)。未改 P01 实验源文件；其历史验证摘要仍只描述原实验。

## 开发检查与发现

聚焦检查包括公共 codec/绑定、网络执行、真实历史快照 CLI，以及 PG 端到端。发现并修正以下实现/测试问题，均非 bootstrap 故障：测试夹具 COPY 多参数 filename 绑定不可用，改为转义路径；SUM 底层 HUGEINT 可容纳超过 DECIMAL 38 位的值，补显式范围检查；Iceberg int/date 扫描映射缺口；新 PG 编译环境移除不适用于真实可空来源的额外 NOT NULL 约束，并以 id IS NULL 查询验证。

最新聚焦检查已通过。代码、文档与环境就绪后，全新构建的最终完整回归仅运行一次：**23/23 通过，141.74 秒**。其中真实 PG 桥接为 7.78 秒，公共计划网络为 1.94 秒，既有 network_cluster 为 46.77 秒；无 bootstrap/环境阻塞。完整日志、XML 和逐项输出在下述 runs 路径；源码与制品摘要见 [P02-validation.json](P02-validation.json)。

真实 PG 桥接包括 8 个本地文件查询和 1 个真实 Catalog 历史快照查询；均由两个 Worker 执行，使用双向 EXCEPT ALL 检查袋语义，私有 PG 已停止。Catalog 用例在编译后更新表头，查询仍返回旧快照预期 total=65。底层整数溢出与跨局部结果的 DECIMAL 38 位范围溢出均实测失败且无最终结果；真实 Worker 死亡发生于发现之后、首次提交之前，任务切换新 Attempt 在存活 Worker 完成。

## 最终复现环境与命令

macOS ARM64、Apple Clang 14.0.3，DuckDB 1.4.3、固定 libpg_query、PG 17.4。PG 复用同机已有校验安装 `/Users/dekker/code/ai/cspark-p01/.deps/p01`（仅读依赖；所有实例、扩展构建和测试输出均在当前仓库新建），无系统 PG 或用户已有数据库依赖。全新机器可先执行 `python3 experiments/pg_frontend/run.py --prepare-only`，然后将下方 PG 路径改为本仓库 `.deps/p01`。Python 使用已有隔离的 `.deps/iceberg-tools`，存储测试使用固定 DuckDB 扩展。

```sh
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/bound-plan-final-fixture"
cmake -S . -B runs/bound-plan-final-build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/bound-plan-final-fixture" \
  -DCSPARK_PG_FRONTEND_DEPS=/Users/dekker/code/ai/cspark-p01/.deps/p01
cmake --build runs/bound-plan-final-build -j 4
ctest --test-dir runs/bound-plan-final-build --output-on-failure \
  --output-junit "$PWD/runs/bound-plan-final.xml" \
  --output-log "$PWD/runs/bound-plan-final.log"
```

全新 fixture 只生成一次；再次复现需换名字。预检必须注册完整原有 20 项以及 bound_plan、bound_plan_network、pg_bound_plan，共 23 项，不缩减测试注册来宣称完整通过。PG 测试每次生成新的真实 Iceberg 表与独立 Catalog 服务、两个 Worker、私有 PG，并停止自身进程。

## 未验证与后续

当前为公共接口与显式 PG 桥接的首个实际执行切片。通用 Catalog→PG 目录镜像、非顺序字段 ID 的 PG 映射、真实外部统计/分布式成本、Join/分组/多聚合、公共计划演进与 AQE 仍需后续切片。API 可校验非顺序字段 ID，但固定 PG 适配器只生成其五字段映射的 1..5。本轮不验证 Linux、物理多机或外部 S3/HDFS 服务部署。
