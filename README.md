# Lemo

Lemo 是独立的分布式 OLAP SQL 引擎，采用 C++ 执行与调度、DuckDB 局部计算，以及可扩展的 SQL 协议前端；当前已实现 PostgreSQL 前端。

## 架构与当前范围

PG 负责协议、会话、解析绑定和初始规划；adapter 转换为自有关系语义；C++ master 负责关系优化、分布式规划、调度、恢复和 AQE；Worker 内 DuckDB 负责局部计算。新内部表采用标准 Iceberg 与原生事务，由独立元信息服务管理；外部表保留来源权威，旧自有格式保留兼容。详见[总体设计](docs/design/README.md)。

当前支持范围只在[SQL 能力矩阵](docs/development/capabilities.md)维护，进展与验证边界见[开发状态](docs/development/README.md)。支持某个接口或累计查询正确，不代表完整 Spark/PG 兼容、最新制品完整回归、物理多机或生产容量证明。

## 测试结果与归档

固定入口：[Nightly 总览与历史趋势（HTML 源文件）](docs/testing/nightly-history/index.html) · [归档记录索引](docs/testing/nightly-history/README.md)。基线是统一归档历史的第一条，后续每次明确保留的测试依次追加；重复归档不新增记录。所有历史保留原始轮次和来源，采样差异只影响趋势比较，不影响归档展示。

仓库内的 HTML 链接用于查看或下载源文件，GitLab 文件页不等于报告网页。当前 GitLab 实例未提供 Pages；检出仓库后，用浏览器打开 `docs/testing/nightly-history/index.html` 即可查看报告样式、切换趋势并进入历史详情。保持 `docs/testing/` 目录结构，才能正常访问归档和基线的相对链接。

## 第一轮测试基线

已保留 [2026-11-04 第一轮结果（HTML）](docs/testing/baselines/round-01/report.html) · [逐查询记录（JSON）](docs/testing/baselines/round-01/report.json) · [来源与摘要](docs/testing/baselines/round-01/baseline-provenance.json)。这是固定历史基线，不代表后续 main 已完成验证。

被测 cspark 提交 `0137660bc772008f19823c9f5d61fb155fd15cc1`；TPC-DS SF10、完整 99 SQL、AQE 开启、单机双 Worker，**只跑 cspark 一轮，无额外预热**。Spark 没有重跑，复用同日历史运行 `20261104t064757z-eb84e384` 的 R1–R3 结果及平均耗时；oracle 也复用该运行的同文件 DuckDB 结果。不是标准双引擎四轮 nightly，不加入标准 nightly 趋势。

| 指标 | cspark 本轮 | Spark 历史正式轮 |
|---|---:|---:|
| 执行成功 | 99/99 | 91/99 |
| 与 oracle 严格一致 | 98/99 | 68/99 |
| 99 SQL 耗时合计 | 215.249 秒 | 427.877 秒（逐 SQL 三轮均值之和） |

cspark 与历史 Spark 三轮均一致的 SQL 为 65/99。Q8、Q14、Q49 执行成功且与 oracle 一致；Q39 仍有严格浮点差异（此前逐列诊断仅在 `cov1` / `cov`，最大 2 ULP），没有放宽容差判过。Spark 有 8 条执行失败，另有 23 条执行成功但与 oracle 不同。耗时包含失败尝试，两边轮次、预热和结果不同，不能据总耗时宣称等价性能提升。后续运行按[测试规则](docs/testing/runner.md#nightly-测试与显式归档)执行，保留本基线供对照。

## 构建与演示

需要 C++17 工具链、CMake、Ninja、Python 3、SQLite 开发库及 libcurl；PG bootstrap 还需要 C 编译器、make、bison/flex。依赖固定为 DuckDB v2.0.0、PostgreSQL 17.4 和 gRPC 1.76.0，安装脚本校验摘要。普通查询运行时需要已部署的常驻 PG frontend；Python 用于 bootstrap/部署和测试 fixture，不在正常编译/执行热路径。PG 模块不链接 DuckDB。

```sh
python3 scripts/prepare_dev.py
```

Catalog/Iceberg/S3 的完整集成验证还需要扩展、测试 Python 环境和夹具，具体配置见[扫描说明](docs/reference/scan-planning.md)及对应交付记录；不能将未配置集成项的测试通过视为完整验证。

开发准备和编译固定使用上面的入口，制品在 `build/test-runner/`；只需依赖环境时加 `--dependencies-only`。默认从独立用户缓存消费已校验的依赖包，删除旧 worktree 不影响包。首次制包、依赖或工具链变化需要额外时间；源码改变后的项目编译/链接也不属于几秒环境命中的承诺。根 CMake 拒绝绕过受管入口的直接配置。

注册检查和测试统一使用 `python3 scripts/run_tests.py`，与开发入口使用同一依赖包。先用 `--list` 检查选择，再通过 `--suite ut|it|e2e|tooling|all`、`--tests`、`--jobs` 和 `--build-jobs` 控制范围与并发。完整参数、隔离与报告规则见[统一测试入口](docs/testing/runner.md)。

依赖下载支持 macOS 和 Linux amd64/arm64；Linux 环境准备见[验证指南](docs/testing/environments/linux.md)，历史 Ubuntu ARM64 证据见[记录](docs/history/linux-validation.md)。平台下载支持不等于当前制品已在全部平台验证，Windows 进程启动尚不支持。

## 常驻集群示例

需要逐步操作和预期输出时，使用[首次部署教程](docs/guides/getting-started.md)。下面保留简要命令。

先生成演示文件：

```sh
./build/test-runner/lemo demo-data runs/input
```

分别在三个终端运行，目录须为各进程独立使用：

```sh
./build/test-runner/lemo master 127.0.0.1:19090 runs/coordinator --shared-table orders=runs/input/a.parquet --shared-table orders=runs/input/b.parquet --frontend-role "$USER"
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker-a
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19092 runs/worker-b
```

AQE 默认开启；可在 `master` 启动命令追加 `--aqe off` 关闭新查询的自适应决策，`--aqe on` 显式开启。该选项不是 SQL 会话参数；任务校验和运行期间的失败重试保持生效；不提供 master 重启后的旧查询恢复。

原生编译规则与 AQE 配置见[开关手册](docs/guides/deployment/cluster.md#优化开关使用手册)。`--native-optimizer-rule NAME=on|off` 配置在 `master`，作用于后续新编译的查询。

另一个终端一次部署 PG frontend（密码文件由部署者准备），随后直接使用 psql/libpq：

```sh
PG_DEPS=$(python3 -c 'import json; print(json.load(open("build/test-runner/test-runner.json"))["dependencies"]["pg"])')
./build/test-runner/lemo frontend pg init runs/frontend --deps "$PG_DEPS" --module "$PWD/build/test-runner/lemo_pg.so" --master 127.0.0.1:19090 --socket-dir /tmp/lemo-frontend --password-file /secure/pg-password
./build/test-runner/lemo frontend pg start runs/frontend --password-file /secure/pg-password
./build/test-runner/lemo frontend pg bind runs/frontend --schema business --relation orders --source orders --password-file /secure/pg-password
psql 'host=/tmp/lemo-frontend port=55432 dbname=postgres' -c 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM business.orders GROUP BY user_id'
```

新增签名的兼容部署应使用新的 `pg_frontend.py init` 目录并保留旧目录；`start` 不迁移已标记 bootstrapped 的数据库。兼容签名由新部署建立，计划与 Worker 能力必须符合[当前协议](docs/reference/protocols/task.md)，不能沿用历史版本号判断兼容性。

PG 使用原生密码文件/认证与表权限，默认 SCRAM；不在每次查询启动 PG。结果经 PG 原生协议返回。Catalog 配置、只读事务和缓存 Schema 策略见[常驻 frontend](docs/guides/deployment/frontend.md)。不承诺完整 PostgreSQL/JDBC 兼容或 PG 本地事务与业务表事务一体化。旧 SQL 集群入口仅在显式兼容模式使用，见[集群说明](docs/guides/deployment/cluster.md)。回环示例不证明物理多机、HA 或性能。

## 表与元信息入口

新内部表采用标准 Iceberg v2，由独立 `lemo-metadata` 服务管理；本地/HDFS warehouse 的 Parquet 读写、C++23 构建依赖、PG 接入及恢复见[Iceberg 指南](docs/guides/tables/internal.md)。[内部表指南](docs/guides/tables/internal.md)保留旧自有格式操作，两条路径不自动迁移或双写。外表通过连接器访问第三方 Iceberg/Hudi，保留来源权威。

## 代理工作流程

项目维护 **10 个 skills**，按当前任务选择入口；详细方法与配套关系见 [skills 索引](skills/README.md)，项目合同仍以各责任文档为准。

| Skill | 用途 |
|---|---|
| [cspark-environment](skills/cspark-environment/SKILL.md) | 准备依赖、构建制品与检查环境缺项 |
| [cspark-design](skills/cspark-design/SKILL.md) | 形成设计、核对上游机制与分析取舍 |
| [cspark-testing](skills/cspark-testing/SKILL.md) | 选择和执行验证，判断证据是否充分 |
| [cspark-diagnose](skills/cspark-diagnose/SKILL.md) | 定位失败、错误结果、超时或挂起 |
| [cspark-performance](skills/cspark-performance/SKILL.md) | 分析性能、定位瓶颈与设计公平比较 |
| [cspark-review](skills/cspark-review/SKILL.md) | 审查改动或明确范围的现有代码 |
| [cspark-audit](skills/cspark-audit/SKILL.md) | 巡检代码与设计偏差，去重并记录问题 |
| [cspark-fix](skills/cspark-fix/SKILL.md) | 承接已有待办，完成修复、验证、review 与状态收尾 |
| [cspark-documentation](skills/cspark-documentation/SKILL.md) | 维护文档归属，复核完成状态与过期内容 |
| [cspark-delivery](skills/cspark-delivery/SKILL.md) | 核对交付证据，执行已授权的集成与发布 |

常用闭环是 **audit 发现并记录 → fix 修复 → delivery 交付**。完整 nightly 与 lemo 99 SQL 单轮＋历史 Spark 对比均由 [testing 的 nightly 专项](skills/cspark-testing/references/nightly.md)处理。只读、离线及发布授权边界按具体请求保持；加载 skill 不自动授权远端运行、提交或推送。

## 文档入口

- [使用手册](docs/guides/README.md)：部署、SQL、性能诊断、调优与日常运维。
- [工作规则](AGENTS.md)：开发代理必读、架构红线与交付要求。
- [文档导航](docs/README.md)：按设计、接口、使用、研发和验证查找。
- [测试规则](docs/testing/README.md)：环境预检、聚焦测试和最终回归选择。
- [源码对照与取舍](docs/work-items/README.md)：仍有独立价值的上游机制、设计理由和历史反例。

构建完成不等于所有集成项已配置或已通过；按测试规则核对实际注册集合，再选择验证。
