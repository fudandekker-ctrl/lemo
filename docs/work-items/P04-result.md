# P04：PG 分组、多聚合和 HAVING

状态：已实施并完成最终验证。2026-10-22。Goal 授权 P03 设计及 P04 实现；P03 设计已单独提交为 3562942。后续 P05–P09 仅列路线。使用入口见 [聚合说明](../history/pg-aggregation.md)。

## 实施范围

保留 v1 及原生 SQL，增加显式 v2 聚合根、结果 ID 空间、独立聚合状态及 HAVING/输出投影。PG 真实 Plan/Expr 导出支持单键 Hash/Sorted/Plain Agg；适配器消解列槽和无损隐式数值加宽，C++ 校验并生成三个实际执行 Stage。无分组为单个最终消费者；分组使用现有 Shuffle。所有合并状态先检查并发布后执行 HAVING，防止过滤或列裁剪掩盖隐藏 SUM 溢出。

SUM/COUNT/MIN/MAX、NULL/空语义与类型范围见 aggregate-v2.md。COUNT 的状态上界使用生成 SQL 和合成状态行验证，不声称生成海量真实行。TEXT 仅二进制/C 环境，禁止显式 COLLATE。固定快照、原有重试与最终发布规则不变，不新增 AQE/网络/Catalog RPC。

## 开发验证

公共 v1/v2 codec 和拒绝测试通过。真实 PG 与两个 Worker 已验证分组/多函数、TEXT/BOOLEAN/DATE 键、隐藏 HAVING、全 NULL/空、隐式加宽和类型；独立 DuckDB 双向 EXCEPT ALL。真实内部/外部 Catalog 编译后推进表头的旧/新查询通过，覆盖非连续字段 ID。独立网络聚合聚焦测试验证实际 Worker 死亡后的新 Attempt、局部与合并溢出且无结果文件。开发中 PG NUMERIC 常量需要隐式无损加宽导出，已修正；未发生 bootstrap 故障。

最终代码、文档和环境就绪后，新建 fixture/build，完整回归只运行一次：**26/26 通过，202.68 秒**，原 24 项全部保留，新增 pg_aggregation（20.55 秒）、bound_aggregation_network（2.44 秒）。控制台原 11 组和目录聚合 5 组全部通过。JS 语法、Python 编译和 diff 空白检查通过；构建无 warning/error。COUNT 边界测试的错误消息断言曾误报（实际正确拒绝），已按实际 INT64 越界信息修正并聚焦通过；无 bootstrap 故障。

浏览器执行自有/外部表分组多聚合/HAVING，以及全局多聚合。外部表 key=2 返回行数 2、有效值 2、total=40、min=max=20；NULL 键组 count(*)=1、count(value)=0，其他聚合为 NULL。全局 n=4、nn=3、total=50、min=10、max=20。实际三个 Stage 和选中数可见。1280/390px 无文档横向溢出，无浏览器 warning/error；窄屏为浏览器模拟。

源码/制品摘要、原始报告和逐项 Goal 完成审计见 [P04-validation.json](P04-validation.json)。完整日志为 runs/pg-aggregate-final.log、runs/pg-aggregate-final.xml 和 runs/pg-aggregate-final-build/Testing/Temporary/LastTest.log；XML 对较长测试输出截断，故网络故障和溢出细节以保留的 LastTest.log 为证。截图为 runs/pg-aggregate-ui/results.jpg、plan.jpg、narrow.jpg。

旧预览会话已确认停止，本次新建自己的示例 Catalog 和页面服务，保留 http://127.0.0.1:18765 ，工作区 runs/console/session-r_gjwuw6，原会话证据保留。

## 复现

```sh
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/pg-aggregate-final-fixture"
cmake -S . -B runs/pg-aggregate-final-build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/pg-aggregate-final-fixture" \
  -DCSPARK_PG_FRONTEND_DEPS=/Users/dekker/code/ai/cspark-p01/.deps/p01
cmake --build runs/pg-aggregate-final-build -j 4
ctest --test-dir runs/pg-aggregate-final-build --output-on-failure
.deps/iceberg-tools/bin/python scripts/test_console.py \
  --binary runs/pg-aggregate-final-build/cspark --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01
.deps/iceberg-tools/bin/python scripts/test_console_catalog.py \
  --binary runs/pg-aggregate-final-build/cspark --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01
```

重现换用新的 fixture/build 目录；完整注册应为 26 项，不能通过去掉依赖测试缩小范围。

## 边界

仅本机 macOS ARM64，固定 DuckDB 1.4.3、PG 17.4，两个独立 Worker 进程。未验证物理多机、Linux 本次切片或远端外部服务。未增加任意 CAST/表达式、Join、DISTINCT、FILTER、AVG、窗口或完整 PG 兼容；默认 SQL 路径不切换。源码以当前实现为准，历史 P02/C01/U02 记录保持其原验收范围。
