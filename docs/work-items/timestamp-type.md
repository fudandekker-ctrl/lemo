# TIMESTAMP 微秒无时区类型接入

日期：2026-10-26。基线`e02459f`。新增DuckDB1.4.3已有TIMESTAMP，不新增物理表示；标准语义见[类型契约](../design/README.md#type-computation-contract)。公共类型从11种增加到12种。

本文保留接入当时的类型数量、LocalPlan 版本和验证。现行公共类型与格式边界见[类型设计](../design/types.md)，当前任务能力门禁见[Task 协议](../reference/protocols/task.md)。

## 实现与边界

- TypeKind末尾追加Timestamp（11），固定微秒、无时区，precision/scale保持0；nullable仍独立。Catalog、Parquet发现、原生Worker及输出Writer保持TIMESTAMP；保存ExecutionPlan名称新增timestamp。
- LocalPlan v42要求Timestamp输入/输出和嵌套表达式最低版本42，旧版本拒绝；frontend、master源叶及片段生成传递要求。旧类型编号及最低版本不变。
- PG对应timestamp without time zone/OID1114。PG先解析字面量及文本/二进制参数；C适配器按原始Datum拆成无时区历法字段和六位微秒，生成有检查TextLiteral→TIMESTAMP CAST，不读取会话DateStyle/TimeZone，不直接搬运不同纪元的整数。PG和DuckDB历法拆解均用天文年份，BC常量可无损转换。正负infinity独立处理，空字符串由PG拒绝，NULL不参与文本解析。
- DuckDB timestamp_t是自1970年起的int64微秒，PG Timestamp是自2000年起的int64微秒；不混用编码。范围分桶直接读取DuckDB原生微秒，计算估计位置；比较、Hash、Shuffle、Parquet均保持原生类型。原有全局排序合同继续约束输出顺序。
- 结果单元格为规范ISO时间，最多六位小数；DuckDB日期后的` (BC)`移到完整时间末尾的` BC`，供PG原生timestamp输入。PG负责会话日期格式显示及客户端原生二进制结果，不改变时间值。
- 来源只接受精确TIMESTAMP，拒绝TIMESTAMP_S/MS/NS及TIMESTAMPTZ，不悄悄降低精度/删除时区。外表PG映射只接受缺省精度或timestamp(6)；timestamp(0..5)外表拒绝。PG已完成的常量精度归约沿现有常量折叠进入微秒类型；尚不支持运行时精度归约函数或保留独立typmod作为公共类型参数。
- PG有限时间范围与DuckDB不同。本切片不扩大任一引擎范围；PG解析、DuckDB检查CAST或PG结果输入在各自边界明确报错，不截断、饱和或变成NULL。不是两套引擎全部有限值域互相可表示的承诺。
- 接通既有投影、同型比较、CASE/COALESCE、COUNT/MIN/MAX、分组/去重、Join、集合、窗口排序及全局排序。时间算术/提取/格式化函数族、一般文本列CAST、其他时间精度及带时区类型未开放；Iceberg写桥和Hudi dispatch显式拒绝本类型，未宣称外部格式业务读写已验收。

固定源码依据：DuckDB1.4.3 `common/types/timestamp.cpp`的解析/历法拆解/格式化和`common/types.cpp::GetInternalType`（TIMESTAMP→INT64）；PG17.4 `utils/timestamp.h`及`backend/utils/adt/timestamp.c::timestamp2tm`、原生timestamp输入/输出/recv/send。源码在本地固定依赖中核对。

## 本轮验证

选取`worker_local_plan|pg_resident_timestamp|pg_resident_blob|catalog|result_stream|typed_execution|local_plan`。**7项最终全部通过**（成功测试耗时合计114.43秒）。首次集合6/7通过；新增Writer测试SQL使用保留字timestamp作未加引号别名导致解析失败，改为ts后仅重建并补跑该项，1/1通过；无需修改引擎，也未重跑其余已通过项。结果以`runs/timestamp-validation/report.json`（当前工作区未保留）为准；`runs/timestamp-validation/build.log`（当前工作区未保留）、`runs/timestamp-validation/focused.log`（当前工作区未保留）。

选择理由：新增类型与最低版本；结果流增加BC表示转换，范围分桶新增微秒读取，既有类型分支含义不变。运行完整相关core及真实PG专项，保留BLOB专项检查相邻适配路径；typed_execution新增Timestamp键的保存计划、分布式Join/聚合、检查点加载及已发布结果核对。Catalog重新打开、旧协议拒绝、有检查CAST持久化、6000行Writer逐字段Hash oracle、BC/infinity/NULL结果流均有覆盖。

未运行全仓、独立metadata、TPC-DS99或任务执行中崩溃重算；这些模块及控制状态机无修改，集中集成时按组合影响选择。本机多进程不证明物理多机、Linux或完整时间函数兼容性。

真实PG双Worker/三分区完成10条时间查询，保存Range排序、分组和双侧三桶Hash Join物理计划；18组文本/二进制参数及原生二进制结果覆盖NULL、2000纪元前后1微秒、1970纪元、BC、五位年份及正负infinity，核对Statement/Portal OID1114。另验证非ISO DateStyle、无时区会话独立性、空文本和timestamptz拒绝、外表timestamp(3)拒绝与timestamp(6)恢复。`runs/pg-resident-uafzlwnb/timestamp-acceptance.json`（当前工作区未保留）；`runs/timestamp-validation/fixture-retest.log`（当前工作区未保留）；`runs/timestamp-validation/artifact.json`（当前工作区未保留）。
