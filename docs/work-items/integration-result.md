# P01/S01/E01 集成记录

2026-10-22，macOS ARM64。共同起点 `8748eafdd600dc00feb2bb61187c646e17d56fec`（不可移动的 `handoff-v1`）。三个独立 worktree 实施，按以下完整行为提交合入 main，未 push：

| 切片 | 集成提交 | 交付 |
|---|---|---|
| S01 | `814d502` | 最终有效选中输出的阶段统计；[证据](S01-result.md) |
| E01 | `9d7011a` | 显式 Executor 配置及固定两槽 Worker 总预算；[证据](E01-result.md) |
| P01 | `401311e` | PG 17.4 独立分析/规划与带类型计划导出实验；[证据](P01-result.md) |

## 验证范围与环境

组合版本在独立 `runs/batch1-integration-build` 全新编译，使用新生成的 `runs/batch1-integration-fixture`。DuckDB 1.4.3、固定 libpg_query、Apple Clang 14.0.3，Python 存储测试环境沿用本仓库 `.deps/iceberg-tools`。CTest 已确认完整注册原有 19 项及新增 stage_statistics，共 20 项；没有通过省略集成测试缩小完整回归范围。

```sh
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/batch1-integration-fixture"
cmake -S . -B runs/batch1-integration-build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/batch1-integration-fixture"
cmake --build runs/batch1-integration-build -j 4
ctest --test-dir runs/batch1-integration-build --output-on-failure \
  --output-junit "$PWD/runs/batch1-integration.xml" \
  --output-log "$PWD/runs/batch1-integration.log"
python3 scripts/test_worker_resources.py runs/batch1-integration-build/cspark
```

fixture 仅首次创建，重现请换用全新目录并更新配置。最终组合完整回归仅运行一次：**20/20 通过，131.81 秒**；其中 network_cluster 为 47.36 秒。独立资源脚本 **PASS**：12 组非法预算拒绝、双槽实际配置、取消后复用、真实 OOM 不发布成功输出及后续任务成功。无 bootstrap/环境阻塞。机器可读结果、被测源码和本机制品摘要见 [integration-validation.json](integration-validation.json)；完整日志与 XML 位于上述 runs 路径。

P01 无生产构建依赖。其被测文件以摘要核对原样集成，不重复独立实验整套运行：两个全新私有 PG 实例每次 7 个规划正例、12 个预期拒绝、7 个校验负例通过，重复导出一致、实例已停止。来源记录为 `cspark-p01/runs/p01/final-a` 与 `final-b`；机器摘要在 [validation-summary.json](../../experiments/pg_frontend/validation-summary.json)，具体命令见 P01 交付。纯 fixture 验证与真实 PG planner 证据分开记录。

## 结论与下一步边界

已完成三个限定切片，不表示 PG 生产接入、完整全局优化器、AQE、TPC-H Q1/Q3 或 Spark 兼容已完成。建议下一切片先确认带类型关系计划与现有执行图之间的最小公共契约，明确字段身份、NULL、SUM 状态和 NUMERIC/DECIMAL 边界，再接扫描/过滤/投影和单表聚合。AQE 还需要在线阶段统计、计划版本切换与恢复契约。

本轮未验证 Linux、物理多机、真实外部 HDFS/MinIO 服务；存储集成回归包含本机模拟服务。资源预算不是 RSS 硬上限，尚未测量 spill；阶段 stored_bytes 不是网络或内存成本。独立任务 worktree 与日志保留，便于追溯。
