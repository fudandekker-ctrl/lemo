# F01 分区计算内核

状态：实现与最终验证完成。用户于 2026-10-22 授权，正式目标为以分区数据集承接 PG/自有物理计划、执行、恢复及 AQE 输入边界。本切片不新增 SQL、Join/Sort 或 AQE 策略。

## 交付

设计与代码映射见 [分区计算内核](../design/partitioned-compute.md)。公共接口为 `dataset.hpp` 与 `materialization.hpp`。

- 扫描、原生聚合、PG 单/多聚合复用分区数据集与依赖展开。
- Source、HashExchange、Gather、Narrow 的 Schema、分区和覆盖关系在展开及保存计划加载时校验。
- Compute 使用现有 Schema + SQL + TaskOperation，节点内仍由 DuckDB 执行。
- 显式读取集合允许多个物理桶由较少 Task 消费；完整覆盖、不重复、同一 Hash 桶不拆给多个 Task。
- 物化状态保留有效 Attempt、完整物理块和 rows/bytes，失效后不再就绪；替换生成新版本，旧通知不能撤销新版本。下游仅绑定已就绪输出。
- 保存计划 v2 保留 dataset/stage/task 映射及依赖类型；兼容读取 v1。Worker 协议及原有恢复证据复用。

## 边界

当前为内部、单父依赖的 SQL 计算切片，一个数据集展开为一个 Stage，Narrow 暂不融合。查询内共用物理桶数；未实现独立 Exchange 桶数、持久数据集缓存、任意 RDD 用户 API、排序属性推导或 AQE 策略。旧二进制不能读取新的 v2 执行计划。

物化 API 由 Coordinator 线程拥有，generation 作用域为单次执行；恢复时从原有选择和校验和证据重建，不信任诊断日志。文件可用性在绑定后仍可能变化，由既有 fetch failure/lineage 修复处理。统计是有效文件行数与存储字节数，不是运行内存、传输总量或失败 Attempt 累计成本。

验证环境为 macOS ARM64、真实 PG 17.4、DuckDB 1.4.3、回环 TCP Workers。物理多主机和其他平台本次未验证。

## 验证记录

开发阶段已通过 dataset、bound_plan、frontend、bound_plan_network、bound_aggregation_network；新增网络用例比较 DuckDB bag 结果，删除远端和镜像物理块，验证精确生产者重算与物化版本更新。一次旧版本拒绝断言因引入 v2 失效，已改为拒绝 v3 并增加 v1 兼容测试；不属于引擎执行失败。

最终独立构建成功，完整 CTest **27/27 通过，204.93 秒**，仅运行一次最终完整回归。控制台 11 组、Catalog 控制台 5 组通过；6 条实际目录查询的数据集→物化→结束标记追踪审计通过。源文件和制品 SHA-256 见 F01-validation.json。未发现 bootstrap 环境故障。

证据边界：审计时的 CTest --show-only 覆盖了临时 LastTest.log；保留的独立结果日志及 JUnit 证明全部 27 项通过。JUnit 长输出会截断，各场景覆盖由当前测试源码中的断言与对应测试成功退出共同证明；没有为重建详细输出重复回归。

最终制品与命令（仓库根目录）：

```sh
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/compute-kernel-final-fixture"
cmake -S . -B runs/compute-kernel-final-build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/compute-kernel-final-fixture" \
  -DCSPARK_PG_FRONTEND_DEPS=/Users/dekker/code/ai/cspark-p01/.deps/p01
cmake --build runs/compute-kernel-final-build -j 4
ctest --test-dir runs/compute-kernel-final-build --output-on-failure \
  --output-junit "$PWD/runs/compute-kernel-final.xml" \
  --output-log "$PWD/runs/compute-kernel-final.log"
.deps/iceberg-tools/bin/python scripts/test_console.py \
  --binary runs/compute-kernel-final-build/cspark \
  --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01
.deps/iceberg-tools/bin/python scripts/test_console_catalog.py \
  --binary runs/compute-kernel-final-build/cspark \
  --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01
```

## 目标审计入口

| 目标 | 代码与直接证据 |
|---|---|
| PG→统一物理计划→数据集→Stage/Task/Attempt | bound_plan/logical/bound_aggregation→dataset→plan_codec；pg_bound_plan/pg_aggregation/catalog_frontend 与 bound_plan_network |
| Hash/Gather/Narrow 契约 | dataset 生成并验证依赖；plan 加载后检查 Schema、覆盖、Hash 桶归属和窄依赖；dataset 反例测试 |
| 扫描/全局/分组聚合接入 | logical 与 bound_aggregation；frontend、bound_plan、pg_aggregation、network 测试 |
| 定义与运行状态分离 | dataset/plan 定义不含 Attempt/位置；MaterializationState 保存已选 Attempt/物理块/统计；Coordinator 检查 ready 后绑定 |
| 失败、重复 Attempt、输出丢失 | dataset 的重复提交/混合 Attempt/失效通知；bound_aggregation_network 的真实 Worker kill 与双副本块删除；network_cluster 的重复请求、级联重算与重试上限 |
| 已提交 Exchange rows/bytes | MaterializationState::commit 调用严格 summarize_stage；网络测试校验最终有效选择统计；失效后撤销 ready、重算后 generation 更新 |
| 物理分区与读取任务解耦 | dependent_dataset(read_sets)；真实 4→2 网络执行与 DuckDB bag oracle；完整块覆盖、桶不可拆分反例 |
| 原生/PG/Catalog 不回退 | 完整 CTest，原生与 PG 控制台脚本；固定快照及外部表由 catalog_frontend/pg_aggregation 覆盖 |
| 无 SQL/Join/Sort/AQE 策略扩展 | 修改范围仅分区契约、展开、运行状态、相关测试/文档；原有 Join 路径保留 |
| 交付与本地提交 | 本记录、F01-validation.json、设计与接口；提交后检查工作树与未 push 状态 |
