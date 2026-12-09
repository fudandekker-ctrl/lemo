# TINYINT / 无符号整数批量接入

日期：2026-10-26。基线`d91bb87`；DuckDB1.4.3、PG17.4。标准见[类型契约](../design/README.md#type-computation-contract)。公共类型从14种增加到19种。

本文保留接入当时的类型数量、LocalPlan 版本和验证。现行公共类型与格式边界见[类型设计](../design/types.md)，当前任务能力门禁见[Task 协议](../reference/protocols/task.md)。

## 实现

LocalPlan v44追加TinyInt（14）、UTinyInt（15）、USmallInt（16）、UInteger（17）、UBigInt（18）；precision/scale为0，NULL独立。输入/输出/嵌套表达式最低v44，旧编码不变；Catalog、来源Parquet发现、原生Worker/Writer、ResultStream、保存计划名称及master片段版本传递均接通。Iceberg写桥与Hudi dispatch明确拒绝新增类型，不宣称外部格式业务链路完成。

| DuckDB原生来源 | 值域 | PG外表/扫描后类型 |
|---|---|---|
| TINYINT | -128..127 | SMALLINT / OID21 |
| UTINYINT | 0..255 | SMALLINT / OID21 |
| USMALLINT | 0..65535 | INTEGER / OID23 |
| UINTEGER | 0..4294967295 | BIGINT / OID20 |
| UBIGINT | 0..18446744073709551615 | NUMERIC(20,0) / OID1700 |

PG没有这些类型的直接等价物，使用覆盖完整来源值域的类型。GraphAdapter在原生Input之后生成显式无损拓宽Project，保留原始来源Schema、字段ID与NULL，再执行PG已绑定的较宽表达式；infer与实际构图采用同一映射。UBIGINT绑定要求精确numeric(20,0)，不能把它当BIGINT/DOUBLE或放宽为任意NUMERIC。这里的拓宽不需要额外值验收，但仍由原生检查CAST执行。

原生新类型支持投影/结果、同型比较、Hash/分组/Join、排序、COUNT/MIN/MAX及有检查文本CAST；不扩展原生窄/无符号算术、SUM/AVG、混型提升函数族。PG业务表达式在显式拓宽后使用既有整数/Decimal规则，包括SUM及窗口/集合等；其溢出域是映射后的PG可见域，不冒充DuckDB原始窄/无符号算术语义。外表错误类型/UBIGINT错误精度拒绝执行。参数也以PG可见类型解析，不额外施加原始来源窄域约束。

固定源码依据：DuckDB1.4.3 `common/types.hpp`的LogicalTypeId/PhysicalType映射、`common/types/value.cpp`的整数读取/十进制输出及原生比较/Hash；PG17.4 integer/numeric输入输出/recv/send。Parquet原生5种整数极值往返实测无损；未开放类型的当前阻塞统一见[剩余清单](../development/capabilities.md#remaining-types)和`runs/integer-types-validation/remaining-types-probe.json`（当前工作区未保留）。

## 验证选择

选择`worker_local_plan|pg_resident_integer_types|pg_resident_temporal|pg_bound_plan|pg_relational|catalog|catalog_service|result_stream|typed_execution|frontend|local_plan`。新增5种类型跨元信息/协议/规划/原生执行/PG交接，因此运行完整相关core、PG绑定/关系适配测试、新整数真实专项及旧时间批次。汇总见`runs/integer-types-validation/report.json`（当前工作区未保留），`runs/integer-types-validation/focused.log`（当前工作区未保留）。

未修改调度/事务/恢复状态机；未跑全仓、独立metadata、TPC-DS99或新增类型执行中崩溃重算。macOS同机多进程不证明物理多机/Linux或所有原生整数运算兼容。

本轮**11项最终全部通过**；成功测试耗时合计190.4秒。首次集合9/11通过（190.86秒），修正测试夹具后仅补跑catalog_service/frontend，2/2通过（7.95秒）；首次运行后未修改引擎。Catalog新增表需完整引用登记才能保留原有GC围栏断言；frontend旧负例仍拒绝已支持的微秒TIMESTAMP，改为正向验证该类型，并保留TIMESTAMP_NS拒绝。详见`runs/integer-types-validation/fixture-retest.log`（当前工作区未保留）。

真实PG双Worker/三分区共55条查询，覆盖极值/相邻值、NULL/重复、分组/Join/全局排序、COUNT/MIN/MAX/SUM、窗口/集合/CASE与空结果；30组文本/二进制参数及原生二进制结果，检查PG OID及UBIGINT的NUMERIC(20,0)描述，外表类型和numeric(19,0)错配拒绝。各类型保存Range排序、分组及双侧三桶Hash Join计划。`runs/pg-resident-wcq1qz29/integer-types-acceptance.json`（当前工作区未保留）。

C++覆盖18字段6000行Writer逐字段原生Hash oracle（含UBIGINT最大值附近）、5种原生键的保存计划/分布式Join聚合/检查点加载与已发布结果核对、Catalog本地重开及远端服务重启、旧协议拒绝、精确拓宽持久化和近似CAST拒绝、极值/NULL结果流。结果不代表原生窄/无符号算术已开放。`runs/integer-types-validation/build.log`（当前工作区未保留）、`runs/integer-types-validation/artifact.json`（当前工作区未保留）。
