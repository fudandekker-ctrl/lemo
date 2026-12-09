# TIME / TIMESTAMPTZ 批量类型接入

日期：2026-10-26。基线`88478b9`；固定DuckDB1.4.3、PG17.4。标准语义见[类型契约](../design/README.md#type-computation-contract)。公共类型从12种增加到14种。

本文保留接入当时的类型数量、LocalPlan 版本和验证。现行公共类型与格式边界见[类型设计](../design/types.md)，当前任务能力门禁见[Task 协议](../reference/protocols/task.md)。 普通 TIME 保留 24:00:00；[受管 Iceberg TIME](../guides/tables/internal.md#实现范围)另按表格式要求限制到 24 点之前。

## 实现与边界

- TypeKind末尾追加Time（12）、TimestampTz（13）；固定微秒，precision/scale为0，NULL独立。LocalPlan v43对输入/输出和所有嵌套表达式设最低版本，旧编码含义不变；保存ExecutionPlan增加time/timestamptz名称。Catalog持久化、Parquet发现/Writer、Worker原生映射及master片段版本传递均接通。
- TIME对应DuckDB TIME和PG time without time zone/OID1083；值为日内微秒，包含24:00:00，与00:00:00不同。PG先解析参数/常量，再按Datum拆成时分秒和六位微秒，不读取DateStyle。TIMETZ未开放。
- TIMESTAMPTZ对应DuckDB TIMESTAMP WITH TIME ZONE和PG timestamp with time zone/OID1184；保存的是UTC时间点，不保存原始输入偏移量或命名时区。PG完成输入时区解析后，适配器按UTC历法字段输出显式+00字面量；不把PG2000纪元整数直接当成DuckDB1970纪元整数。
- Worker结果流对TIMESTAMPTZ直接读取原生UTC微秒，按UTC格式化并为有限值显式追加+00；BC标记移至完整时间末尾。PG构造原生Datum后按会话TimeZone/DateStyle显示，二进制使用PG原生send；计算/Shuffle/Parquet不借用显示字符串。两套有限值域不同的部分继续明确失败，不截断或饱和。
- 范围分桶读取TIME原生微秒、TIMESTAMPTZ原生UTC微秒；同型比较、Hash、分组/去重、Join、集合、CASE、窗口排序、全局排序、COUNT/MIN/MAX沿现有原生计算路径。未开放时间算术、提取、时区转换函数族、跨时间类型隐式比较或一般文本列CAST。
- PG外表TIME/TIMESTAMPTZ只接受缺省精度或6，低精度映射拒绝，避免隐藏来源值的微秒。来源只接受固定微秒原生类型，不把TIMESTAMP_NS等归并进来。Iceberg写桥和Hudi dispatch显式拒绝新增类型；未宣称外部格式读写业务完成。
- INTERVAL暂未接入。固定依赖实测Parquet写出再读取时，`INTERVAL '1 microsecond'`变成零；当前所有Shuffle/中间输出沿Parquet，直接增加kind会静默损失精度。先解决无损存储契约再开放，不以普通整数或文本冒充原生INTERVAL。`runs/temporal-validation/interval-probe.json`（当前工作区未保留）。

固定源码依据：DuckDB1.4.3 `common/types/datetime.hpp`的dtime_t、`common/types/timestamp.hpp`的timestamp_tz_t、`common/types/value.cpp::TimestampTZValue::Get`、`common/types/timestamp.cpp::Timestamp::ToString`；PG17.4 `utils/date.h::TimeADT`/time2tm、`utils/timestamp.h`及timestamp2tm、原生time/timestamptz recv/send。已在本地固定依赖核对，不引入新依赖或Worker时区函数运行环境。

## 验证选择

本轮**7/7通过，117.08秒**，未发生测试失败。选择`worker_local_plan|pg_resident_temporal|pg_resident_timestamp|catalog|result_stream|typed_execution|local_plan`，覆盖两种新类型、旧TIMESTAMP相邻适配路径、原生Writer Hash、结果流和保存计划/检查点；汇总见`runs/temporal-validation/report.json`（当前工作区未保留），`runs/temporal-validation/focused.log`（当前工作区未保留）。

影响限定：新增kind与v43；现有类型编号、存储编码、比较/Hash语义不变；结果流只增加新类型UTC规范化；无调度/事务/恢复状态机修改。保留受影响的完整core和真实PG交接；未跑全仓、独立metadata或TPC-DS99。macOS同机多进程不等于物理多机/Linux或新类型执行中崩溃重算。

真实PG双Worker/三分区覆盖两种类型共20条查询、24组文本/二进制参数及原生二进制结果，核对Statement/Portal OID1083/1184。TIME覆盖00:00:00、1微秒、23:59:59.999999、24:00:00、重复/NULL；TIMESTAMPTZ覆盖不同偏移量的相同时间点、DST回拨时不同时间点、1970/2000纪元、BC/infinity/NULL、UTC/纽约/上海会话和非ISO DateStyle。分别保存范围排序、分组及双侧三桶Hash Join计划；外表精度3拒绝、6恢复；TIMETZ/INTERVAL和空时间字串拒绝。`runs/pg-resident-vq61jj90/temporal-acceptance.json`（当前工作区未保留）。

C++覆盖13字段6000行Writer逐字段原生Hash oracle、Catalog重开、v42拒绝新增类型、检查CAST持久化；两种新增键各执行保存ExecutionPlan、分布式Join/聚合、检查点加载与已发布结果核对。结果流单测断言UTC规范输出、BC/infinity/NULL及TIME24点；`runs/temporal-validation/build.log`（当前工作区未保留）、`runs/temporal-validation/artifact.json`（当前工作区未保留）。既有TIMESTAMP真实PG专项同时通过。
