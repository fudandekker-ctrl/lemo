# TPC-DS 99 条基线与首项补齐

本篇的 2026-10-24 小规模基线与[正式归档索引](../testing/nightly-history/README.md)中的单轮基线是两次不同的运行。当前本机复验入口见[Runner 指南](../testing/runner.md)。

日期：2026-10-24。基线 main `3582e13` 加前轮未提交的单机多进程测试/文档。本轮保留前轮修改，未提交、未推送。目标是以原始 SQL 和类型发现共同缺口，不宣称 TPC-DS 兼容或正式性能成绩。

## 固定输入与复现

- 使用 Python DuckDB **1.4.3** 的签名 core `tpcds` 扩展，`CALL dsdgen(sf=0.01)`；不是升级到 2.x 的生成器。
- 24 张原始类型表、99 条 `tpcds_queries()` 原始文本。SQL 不改写，DECIMAL 不转 DOUBLE/BIGINT，不删除排序/子查询以制造通过项。
- 查询和 Schema 摘要固定于 `scripts/tpcds/query-manifest.json`；数据、Parquet 摘要、扩展路径/版本/摘要、原始 SQL、DuckDB 数据库保留在 `runs/tpcds-sf001/`。
- `scripts/tpcds_baseline.py` 校验固定清单，通过常驻 PG compile-only 逐条实际编译；编译成功才提交原 SQL 执行，参考侧逐条在独立进程运行原 SQL，超时逐条记录。
- 常驻 master、两个独立 Worker、一个 PG 部署；全部本机回环。编译拒绝不会伪装成执行失败或结果不一致。当前 99 条都未进入执行，Worker 存在不构成分布式执行证据。
- 正常 `lemo_source_ddl` 接入结果按表记录。为了在初始 13 张 DECIMAL 表被映射入口拒绝时继续探测 SQL，初始基线用同类型的显式 foreign DDL 建立元数据；它不绕过编译/执行时的映射校验，不改变 SQL。修复后使用正常入口返回的 DDL，24 张表均通过。

准备依赖时安装固定版本的签名扩展一次：

```sh
.deps/iceberg-tools/bin/python -c "import duckdb; assert duckdb.__version__ == '1.4.3'; duckdb.connect().execute('INSTALL tpcds')"
.deps/iceberg-tools/bin/python scripts/tpcds_baseline.py \
  --output runs/tpcds-new --dataset runs/tpcds-sf001 \
  --binary build/lemo --deps .deps/pg-internal --module build/lemo_pg.so
```

output 必须是新目录；dataset 不存在时生成，存在时校验并复用。当前本机 PG Portal 依赖为 `.deps/pg-internal`，其他部署可显式指定。使用的 CHAR/VARCHAR/整数/DECIMAL 定义以固定 DuckDB 生成 Schema 为准，不声称另一套官方工具 DDL 或参数组合已验证。

## 初始实测

完整初始报告：`runs/tpcds-baseline/report.json`；原始输出 `run.log`；每条参考结果 `qNN-oracle.json`。此前不带完整参考执行的探路日志保留在 `runs/tpcds-before/`。

| 检查 | 实测 |
|---|---|
| DuckDB 原始查询参考执行 | 99/99 成功 |
| 正常来源映射 | 11/24 成功，13 张因 DECIMAL 来源映射被拒绝 |
| lemo 原始查询编译 | 0/99 通过 |
| 首个错误：unsupported business query shape | 89 条 |
| 首个错误：internal execution parameters are unsupported | 9 条 |
| 首个错误：business queries require only registered foreign sources | 1 条 |
| lemo 执行 / 正确性比较 | 99 条均未进入，不能报告成通过 |

本次 24 张表共 277,976 行，没有空来源表；99 条参考结果中 27 条为空集合，Q96 返回单行 COUNT=0。空答案和零计数不能证明 Join 路径贡献了正确的非空匹配。

首个错误会掩盖更深的能力缺失。额外使用 DuckDB JSON 语法树分析原 SQL，只做独立特征盘点，不修改 SQL，不当作 PG 绑定/执行证据；初始 `syntax-inventory.json` 和后续报告保存逐条结果。

| 任一嵌套 SELECT 中出现的特征 | 涉及查询数（可重叠） |
|---|---:|
| 超过两个来源 | 94 |
| ORDER BY | 90 |
| LIMIT | 84 |
| 算术 | 70 |
| 多字段分组 | 66 |
| 子查询 | 60 |
| CTE | 32 |
| CASE | 30 |
| AVG | 27 |
| 集合操作 | 23 |
| 窗口 | 15 |

这说明下一轮应围绕可组合多来源关系计划、表达式和聚合、全局排序等共同能力推进，不应逐题硬编码，也不能只调大来源数量上限。

下一条完整执行目标选原始 **Q96**：四表等值连接、过滤、COUNT、ORDER BY/LIMIT；无需先扩 AVG、窗口或复杂 DECIMAL 算术。先补可组合多来源 Join 计划，再补通用末端排序/限制及对应比较器；不删除原查询的排序，不以单题特殊分支替代公共能力。SF 0.01 的全局 COUNT 即使为零也必须返回一行；实际连接贡献还需另加非空 fixture/SF 1 验证。Q55/Q3/Q52 可作为随后多键分组、DECIMAL SUM 的原始回归目标。

## 首项补齐：精确 DECIMAL 来源接入及单表投影

- `modules/frontend/postgres/src/pg/resident.c`：来源映射生成精确 NUMERIC(p,s)，保留 NULL 声明。
- `modules/frontend/postgres/src/pg/plan_adapter.c`：固定 Schema 校验同时核对 numeric typmod；精度、小数位或无约束 numeric 均不能冒充原 DECIMAL。
- `modules/frontend/postgres/src/pg_adapter.cpp`：来源列的完整类型从固定 Schema 取得；PG NUMERIC OID 不再将任意来源列误当 DECIMAL(38,0)。未修改 ABI、协议、调度或 Worker 执行路径。
- 原有 `pg_adapter` 检查补稳定字段及 DECIMAL(18,2)/DECIMAL(38,38) 类型保留、非 numeric 类型拒绝。
- 原有 `pg_resident` 检查补正常来源 bind、原生执行/PG 行返回、正负 38 位边界、1e-38、NULL、精度/小数位/无约束 typmod 错配拒绝及映射恢复。DECIMAL SUM 和算术仍明确拒绝。

初始聚焦 pg_adapter 通过、pg_resident 新增 oracle 断言失败；诊断表明实际小数准确，但 Python Decimal 将 1e-38 格式化成科学记数法，PG 返回定点文本。改用不损失精度的 `format(value,'f')` 后 pg_resident 通过（43.30 秒）。这是测试期望格式问题，不是引擎结果被舍入；原始失败日志保留在 `runs/tpcds-validation/`。

同数据同 SQL 的修复后探测 `runs/tpcds-after-decimal/report.json`：正常来源映射 **24/24**；参考执行 **99/99**；lemo 编译仍 **0/99**，首个错误分布不变。来源接入改善不等于查询覆盖率改善。

## 最终验收与限制

最终固定清单 runner：`runs/tpcds-final/report.json`，**99 条均尝试、参考执行 99/99、正常来源映射 24/24、lemo 编译 0/99**；逐查询可读表 `runs/tpcds-final/query-status.md`，原始 SQL 位于 `runs/tpcds-sf001/queries/`。首个错误仍为 89 / 9 / 1，未进入引擎执行，不宣称任何原始查询已通过。

最终主完整 CTest **68/68 通过，690.43 秒**；独立元信息 **2/2 通过，0.84 秒**。原始日志 `runs/tpcds-validation/full-regression.log` / `metadata.log`；主注册 68 项、独立注册 2 项，包含 Hudi、S3、PG、console 和全部拆分 network 场景。本次无最终失败或 bootstrap 故障。原有未提交的多进程测试也包含在本制品中。

编译无新增警告，Python 语法、差异及改动文档 221 个本地链接检查通过。验收前后 10 个运行/测试/工具输入摘要、99 条 SQL 和全部来源文件摘要不变；机器可读汇总见 `runs/tpcds-validation/validation.json`。未因文档收尾重复 quick 或完整回归；测试自有进程均结束，未停止其他会话的既有服务。改动未提交、未推送。

新 runner 未注册进默认 CTest，避免默认回归依赖额外生成数据和联网扩展安装；本轮对它运行真实 99 条 baseline。全局排序和 LIMIT 的结果目前仅能做 bag 核对，顺序没有验收前不计为查询正确通过；当前没有可执行查询，不产生排序比较结论。后续浮点聚合还需单独定义比较口径，不默用容差。

SF 0.01 存在空结果且不代表容量，后续通过查询须加非空/边界数据并升级 SF 1。未验证物理多机、Linux 新路径、TPC-DS 其他查询参数、正式吞吐或全 SQL 兼容。DECIMAL 算术/聚合/Join，以及剩余 99 条原始查询均未补齐。
