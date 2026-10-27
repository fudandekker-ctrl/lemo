# C01：自有 Catalog / 外部 Iceberg 与动态 PG 查询

2026-10-22，用户确认自有表与外部表并存后授权实施；起点 `5a8f3c3`。本切片完成统一目录解析、固定快照、PG 动态结构映射与现有分布式执行桥接。使用说明见 [Catalog 查询](../guides/tables/catalog-query.md)。

## 实施

- 自有表仍由独立 SQLite Catalog 服务管理权威元信息；新增只读 `catalog-export`，复用现有 Iceberg/FileIO 校验，不另建一套业务目录。
- 新增挂载解析工具 `tools/pg_frontend/catalog.py`，区分 internal 与 iceberg 来源；外部通过 PyIceberg Catalog 读取，保留上游权威且仅查询。挂载先使用显式文件，不扩大为新的目录管理服务。
- `tools/pg_frontend/pg_frontend.c` 为动态生产桥接导出器，与冻结的 P01 实验文件分离。真实 PG 根据本次表结构编译，输出不再写死演示表身份；不复制数据或注入模拟统计。
- 适配器校验 PG 表身份、类型与列位置，映射到稳定字段 ID；保留源 nullable 约束。原固定演示入口及旧 P01 导出兼容。
- C++ 增加 Catalog 表显式别名和仅公共计划查询可用的外部 Iceberg 入口；外部按计划 metadata 读取并核对 UUID、schema 和快照，不写本地 Catalog。
- 公共计划编码和持久 Catalog/RPC 协议不变。外部挂载版本借用 v1 revision 槽位，语义由 binding.kind 明示，区别于内部真正的 Catalog revision。

## 验证

开发检查：原 PG 桥接用例通过；新增真实内部/外部端到端覆盖不同表结构、非连续字段 ID、NULL、重复行、空表、编译后 head 推进、错误身份和无 fallback。开发发现并修正测试清理调用错误、SQL Catalog 上游名字与本地挂载别名混淆，以及外部 required 字段需要保留原约束的问题；均属于实现/测试问题，无 bootstrap 故障。

代码、文档和环境预检后，全新构建执行一次最终完整 CTest：原 23 项加 catalog_frontend，共 **24/24 通过，158.11 秒**。其中 catalog_frontend 为 21.05 秒，网络集群为 46.36 秒。受影响的 Console **11 组检查全部通过**。Python 编译、构建与 diff 空白检查通过，构建无 warning/error，无环境或 bootstrap 故障。原测试页面仍在线，两个 Worker 正常。

源码、制品和报告摘要见 [C01-validation.json](C01-validation.json)。完整日志/XML 为 `runs/catalog-final.log`、`runs/catalog-final.xml`，Console 报告为 `runs/catalog-final-console.json`；端到端具体用例目录保存在机器记录中。

## 复现

```sh
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/catalog-final-fixture"
cmake -S . -B runs/catalog-final-build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/catalog-final-fixture" \
  -DCSPARK_PG_FRONTEND_DEPS=/Users/dekker/code/ai/cspark-p01/.deps/p01
cmake --build runs/catalog-final-build -j 4
ctest --test-dir runs/catalog-final-build --output-on-failure
.deps/iceberg-tools/bin/python scripts/test_console.py \
  --binary runs/catalog-final-build/cspark \
  --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01
```

复现时换用新的 fixture/build 目录。PG 复用已有校验安装；新机器可先用原 prepare-only 入口准备本仓库 `.deps/p01`。完整注册应为 24 项，不通过去掉依赖测试缩小范围。

## 边界

实测 macOS ARM64、DuckDB 1.4.3、PG 17.4、本地独立第三方 SQL Catalog、两个 Worker。外部 REST/Hive/Glue、外部 S3/HDFS、物理多机未验证。原有存储回归不自动成为新外部接入的部署证据。

单表五基础类型及原公共计划算子范围不变；完整自有表 DDL/生命周期、外部写入、Catalog 配置服务化、网页接入和多表 Join 仍属后续切片。旧快照被第三方回收时明确失败，无保留租约。
