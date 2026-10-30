# 扫描测试直接计划迁移（2026-10-28）

## 制品与范围

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，独立 worktree，承接[私有编译器退役](private-planner-retirement.md)。只迁移 tests/table/scan_test.cpp 及 iceberg_scan/s3_scan 的注册和测试依赖；原有 resident 绑定提速和其他未提交文档保留。没有修改运行时规划、算子、调度、存储或恢复机制。

原链路为 compile_sql → bind_sql(debug) → Python query.py → 临时 PG；现改为六种显式测试计划（扫描、自 Join、全局 COUNT/SUM、分组 COUNT/SUM）→ validate_bound_plan → lower_bound_plan → 原 NetworkCoordinator/Worker。没有 SQL 到计划映射器或新 parser；SQL 字符串仅在原 DuckDB oracle 中用于双向 EXCEPT ALL 结果比较。保留来源 schema/固定 snapshot，自 Join 的两个来源分别携带快照。

scan_test 不再 include frontend/sql.hpp 或 cli/sql_execution.hpp；链接由 transaction + entry 改为 transaction + master，最终链接命令没有 frontend、entry 或 libpq。CTest 去除两个入口的私有 Planner wrapper 与 private debug 属性，专用 Python、S3 参数、数据、分区、TIMEOUT 和串行运行方式不变。

## 覆盖与差异

保留初始空表、旧/新/覆盖快照、固定来源统计、历史读取、空表 1/4 分区扫描和 COUNT/SUM/分组、非空分组 SUM、schema 拒绝、远端来源身份约束、对象缺失，以及 S3 gate 下真实 Worker 故障/替换/结果检查。未缩减数据、等待、断言或故障强度。

末尾 CLI 场景将 `--sql SELECT * FROM orders` 换为已存在的 `--native-query`，仍使用真实 Catalog、当前固定来源和 Worker，验证返回五行及快照交接。它不再验证 SQL parser/binder，原两项不作为未来 SQL 兼容性证据。正式 SQL 端到端由 resident 专项承担；本次没有逐条审计所有 resident 专项与旧 SQL 编译器的等价覆盖，不宣称整个退役已完成。

检查实际拥有接口：BoundOperatorGraph、LocalPlanNode/LocalAggregate、validate_bound_plan、lower_bound_plan，以及 CLI 原有 bound-plan 的 fixed_source 校验。只调整测试输入组织，没有移植或修改开源机制；未新增上游源码迁移声明，未改公共输入契约。

## 环境、注册与验收

独立 build 中实际构建 scan_test 及依赖。运行 CLI/Worker 的 build/cspark 仍链接主目录现有二进制；依赖沿用 `.deps` 链接中的既有 DuckDB/扩展、PyIceberg/PyArrow/Moto 环境，未覆盖主目录构建或安装。未证明借用 cspark 与所有当前源码等价；结果仅适用于本次新 scan_test + 记录的既有 cspark/依赖组合。

运行前完成 CMake 配置、构建、模块边界检查和注册 JSON 预览；逐项核对两个测试的命令、标签和无 private debug 属性。新改动只影响扫描 fixture 及其真实交接，因此最终只串行验收以下两项一次，不追加整个 storage/system 或独立 metadata：

`ctest --test-dir build -j 1 --no-tests=error --output-on-failure -V -R '^(iceberg_scan|s3_scan)$' --output-junit <worktree>/runs/table-planner-speed/direct-scan.xml`

| 入口 | 结果 | 耗时 |
|---|---|---:|
| s3_scan | 通过 | 7.34 秒 |
| iceberg_scan | 通过 | 2.35 秒 |

合计 **2/2 通过，9.70 秒**。没有环境/bootstrap 或产品失败。模块归属/include 检查通过（230 个 source/header）。配置/构建耗时不计入上述测试时间；没有为性能对照重跑旧路径，不宣称受控加速百分比。历史 wrapper 记录约 21.98/13.37 秒属于旧制品与旧负载，只供背景，不作为本次测量基线。

证据在 runs/table-planner-speed：configure-direct-scan.log、build-direct-scan.log、build-direct-scan-final.log、direct-scan-boundaries.log、registration-direct-scan.json、direct-scan-selected.txt、direct-scan.log、direct-scan.xml、direct-scan-artifacts.json。生成文件不提交。最终所选入口已齐备，不因文档收尾再运行。

未跑网络综合、frontend、内部表/Hudi、完整 resident、全仓或独立 metadata；这些仍可能依赖历史私有路径，不据此次结果声称已删除。未提交、未 push。
