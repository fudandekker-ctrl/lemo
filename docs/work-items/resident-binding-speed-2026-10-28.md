# resident 来源绑定提速（2026-10-28）

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，在独立 worktree 修改测试准备路径。实现和隔离契约由[测试规则](../testing/README.md#9-resident-来源绑定的进程开销)维护。未改产品实现、公共 CLI、注册、断言、SQL 场景、等待、数据量或并发。

## 依据与实现

检查 `test_pg_resident.py` → `pg_frontend.py bind` → `psql` → `src/frontend/pg/resident.c::cspark_source_ddl`，以及已有 `test_pg_custom_scan.py::Client`。原路径每表启动一次 Python、两次 psql；新测试 helper 直接复用协议实现，仍为 DDL 生成与执行分别建立新连接。保留首表 CLI 调用，继续观察部署 CLI 的真实交接。这里优化的是测试进程启动，不是运行时机制迁移；未检查或宣称移植新的上游机制。未实施跨专项服务复用、并行、Hudi 优化。

## 验证与计时

此次没有本 worktree 构建目录，直接使用主目录现有 `build/cspark`、`build/cspark_pg.so` 和 `.deps/pg-test-20261028-91a68f1e`，Python 为 `.deps/iceberg-tools/bin/python`。二进制摘要见 summary.json；没有重建或证明二进制与当前全部源码等价，不声称当前源码全仓通过。前后对照使用相同二进制与依赖，仅切换本 worktree 测试脚本。

运行方式为 `python scripts/test_pg_resident.py <cspark> <PG依赖目录> <cspark_pg.so> --case <专项> [--timing]`。保存主目录生成注册 JSON，并确认 pg_sql_udf、pg_resident_integer_types、pg_window_initialization 存在；它仅用于对应名称和命令参考，实际执行为本 worktree 脚本的具名场景，不报告整个 CTest 套件通过。

| 场景 | 结果 | 来源绑定 | 分段总计 |
|---|---|---:|---:|
| 修改前 sql-udf-contract | 通过 | 0.793 秒 | 6.062 秒 |
| 修改后 sql-udf-contract，计时开启 | 通过 | 0.110 秒 | 4.688 秒 |
| 修改后 integer-types，计时开启 | 通过 | 0.132 秒 | 16.203 秒 |
| 修改后 sql-udf-contract，计时默认关闭 | 通过 | 未测量 | 未测量 |

单次 UDF 样本来源绑定减少约 0.68 秒（86%），其他阶段有波动；不能将总时间差全部归因于绑定，也不据此推算 38 个入口或全量加速比例。最终聚焦集合为 UDF（启用/关闭计时）、整数类型专项和绑定 helper；各项已完成后不因文档收尾重复执行。

`python scripts/test_resident_binding.py` 三项通过：独立连接和 SQL 引用转义、来源错误阻止 DDL、DDL 错误后关闭连接。该脚本使用协议替身检查失败边界，真实 PG 路径由上述成功专项覆盖；未做真实 PG 故障注入。

修改前 window-initialization 已失败：NTILE 查询报 `frame initialization-only requires v65 frameless functions`。发生在修改前正文，不是 bootstrap 失败；保留首次日志，未改变产品或缩短等待，未重跑该失败项。未验证完整 resident 生命周期、其余 SQL 专项、全量 105 项或独立 metadata。

证据目录：`runs/test-binding-speed/`，含 before/after 日志、原始脚本 before.py、summary.json（逐项 artifacts/timing 和二进制/脚本摘要）、registration.json。生成文件不提交。未提交、未 push。
