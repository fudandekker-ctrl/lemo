# Lemo

Lemo 是分布式 OLAP SQL 引擎。默认通过独立的 [DuckDB Frontend](docs/guides/deployment/frontend.md#duckdb-frontend) 提交查询，C++ 负责全局规划和调度，DuckDB 负责任务内计算。

在已启动的集群上，客户端可以配置多个前端地址。每次调用选择一个可用副本。

```sh
export LEMO_FRONTEND_DUCKDB_ENDPOINTS=127.0.0.1:19094,127.0.0.1:19095
./build/test-runner/lemo frontend -e 'SELECT COUNT(*) FROM orders'
```

新建[单机实例](docs/guides/deployment/cluster.md#单机启动)默认启动 DuckDB Frontend，可直接用 `build/standalone-host/lemo standalone sql runs/solo -e 'SELECT 42'` 查询。PG 和 Spark SQL 是实验性兼容入口。[分布式部署模板](docs/guides/deployment/script.md#连接-duckdb-frontend)默认启用双副本 DuckDB Frontend。Web 控制台仍需额外启用 PG。独立前端的启动方式见[首次部署](docs/guides/getting-started.md)。

## 架构与当前范围

前端按各自的方言和授权规则解析、绑定查询，生成统一的 NativeQuery。master 负责关系优化、分布式规划、调度、恢复和 AQE。Worker 内的 DuckDB 执行计算。内部表采用标准 Iceberg 与原生事务，由 metastore 管理。外部表由来源系统管理，旧自有内表格式已移除。详见[总体设计](docs/design/README.md)。

当前支持范围只在[SQL 能力矩阵](docs/development/capabilities.md)维护，进展与验证边界见[开发状态](docs/development/README.md)。支持某个接口或累计查询正确，不代表完整 Spark/PG 兼容、最新制品完整回归、物理多机或生产容量证明。

## 测试结果与归档

固定入口：[Nightly 总览与历史趋势（HTML 源文件）](docs/testing/nightly-history/index.html) · [归档记录索引](docs/testing/nightly-history/README.md)。基线是统一归档历史的第一条，后续每次明确保留的测试依次追加；重复归档不新增记录。归档保留轮次和来源。趋势图仅连接数据、资源、配置、SQL 清单及采样方式可比的相邻观测；缺失的验证结果保留为未验证。

仓库内的 HTML 链接用于查看或下载源文件，GitLab 文件页不等于报告网页。当前 GitLab 实例未提供 Pages；检出仓库后，用浏览器打开 `docs/testing/nightly-history/index.html` 即可查看报告样式、切换趋势并进入历史详情。保持 `docs/testing/` 目录结构，才能正常访问归档和基线的相对链接。

## 第一轮测试基线

已保留 [2026-11-04 第一轮结果（HTML）](docs/testing/baselines/round-01/report.html) · [逐查询记录（JSON）](docs/testing/baselines/round-01/report.json) · [来源与摘要](docs/testing/baselines/round-01/baseline-provenance.json)。这是固定历史基线，不代表后续 main 已完成验证。

被测 lemo 提交 `0137660bc772008f19823c9f5d61fb155fd15cc1`；TPC-DS SF10、完整 99 SQL、AQE 开启、单机双 Worker，**只跑 lemo 一轮，无额外预热**。Spark 没有重跑，复用同日历史运行 `20261104t064757z-eb84e384` 的 R1–R3 结果及平均耗时；oracle 也复用该运行的同文件 DuckDB 结果。不是标准双引擎四轮 nightly，不加入标准 nightly 趋势。

| 指标 | lemo 本轮 | Spark 历史正式轮 |
|---|---:|---:|
| 执行成功 | 99/99 | 91/99 |
| 与 oracle 严格一致 | 98/99 | 68/99 |
| 99 SQL 耗时合计 | 215.249 秒 | 427.877 秒（逐 SQL 三轮均值之和） |

lemo 与历史 Spark 三轮均一致的 SQL 为 65/99。Q8、Q14、Q49 执行成功且与 oracle 一致；Q39 仍有严格浮点差异（此前逐列诊断仅在 `cov1` / `cov`，最大 2 ULP），没有放宽容差判过。Spark 有 8 条执行失败，另有 23 条执行成功但与 oracle 不同。耗时包含失败尝试，两边轮次、预热和结果不同，不能据总耗时宣称等价性能提升。后续运行按[测试规则](docs/testing/runner.md#nightly-测试与显式归档)执行，保留本基线供对照。

## 构建与演示

需要 C++17 工具链、CMake、Ninja、Python 3、SQLite 开发库及 libcurl；PG bootstrap 还需要 C 编译器、make、bison/flex。依赖固定为 DuckDB v2.0.0、PostgreSQL 17.4 和 gRPC 1.76.0，安装脚本校验摘要。PG 客户端需要常驻 PG 前端，PG 模块不链接 DuckDB。Python 用于环境准备、部署和测试。

按用途选择一条构建命令。

| 用途 | 命令 |
|---|---|
| 首次部署示例，包含独立 metastore | `python3 scripts/prepare_dev.py --with-metadata` |
| 日常开发，构建主程序与 PG 模块 | `python3 scripts/prepare_dev.py` |

构建 metastore 需要 C++23 工具链，详细依赖见[首次部署教程](docs/guides/getting-started.md#1-准备环境和固定依赖)。Catalog/Iceberg/S3 的完整集成验证还需要扩展、测试 Python 环境和夹具，具体配置见[扫描说明](docs/reference/scan-planning.md)及对应交付记录；不能将未配置集成项的测试通过视为完整验证。

开发准备和编译固定使用上面的入口，主程序与 PG 模块在 `build/test-runner/`，独立 metastore 在 `.deps/test-runner/metadata-build/`；只需依赖环境时加 `--dependencies-only`。默认从独立用户缓存消费已校验的依赖包，删除旧 worktree 不影响包。首次制包、依赖或工具链变化需要额外时间；源码改变后的项目编译/链接也不属于几秒环境命中的承诺。根 CMake 拒绝绕过受管入口的直接配置。

注册检查和测试统一使用 `python3 scripts/run_tests.py`，与开发入口使用同一依赖包。可用 `--list` 预览选择，通过 `--suite ut|it|e2e|tooling|all`、`--tests`、`--jobs` 和 `--build-jobs` 控制范围与并发。完整参数、隔离与报告规则见[统一测试入口](docs/testing/runner.md)。

依赖下载支持 macOS 和 Linux amd64/arm64；Linux 环境准备见[验证指南](docs/testing/environments/linux.md)，历史 Ubuntu ARM64 证据见[记录](docs/history/linux-validation.md)。平台下载支持不等于当前制品已在全部平台验证，Windows 进程启动尚不支持。

## 常驻集群示例

构建后，按[首次部署教程](docs/guides/getting-started.md)生成演示数据，启动 metastore、master 和两个 Worker，将 Parquet 导入受管内表，再启动 DuckDB Frontend 并用默认 CLI 核对查询结果。

集群配置和优化开关见[集群指南](docs/guides/deployment/cluster.md)。认证、表绑定和升级隔离见[常驻 frontend](docs/guides/deployment/frontend.md)。

## 表与元信息入口

内部表采用标准 Iceberg v2，由 metastore 管理。仓库存储选项、Parquet 读写、PG 接入及恢复见[Iceberg 指南](docs/guides/tables/internal.md)。第三方 Iceberg 和 Hudi 的接入范围见[外部目录指南](docs/guides/tables/external-catalog.md)。

## 代理工作流程

按当前任务从[技能索引](skills/README.md)选择入口。项目合同由各责任文档维护。

常用闭环是 **audit 发现并记录 → fix 修复 → delivery 交付**。完整 nightly 与 lemo 99 SQL 单轮＋历史 Spark 对比均由 [testing 的 nightly 专项](skills/lemo-testing/references/nightly.md)处理。只读、离线及发布授权边界按具体请求保持；加载 skill 不自动授权远端运行、提交或推送。

## 文档入口

- [使用手册](docs/guides/README.md)：部署、SQL、性能诊断、调优与日常运维。
- [工作规则](AGENTS.md)：开发代理必读、架构红线与交付要求。
- [文档导航](docs/README.md)：按设计、接口、使用、研发和验证查找。
- [测试规则](docs/testing/README.md)：环境预检、聚焦测试和最终回归选择。
- [源码对照与取舍](docs/work-items/README.md)：仍有独立价值的上游机制、设计理由和历史反例。

构建完成不等于所有集成项已配置或已通过；按测试规则核对实际注册集合，再选择验证。
