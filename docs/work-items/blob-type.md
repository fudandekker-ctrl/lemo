# BLOB / PG bytea 类型接入

日期：2026-10-26。基线`0ee8223`。新增DuckDB已有BLOB，不新增底层物理表示；标准语义见[类型契约](../design/README.md#type-computation-contract)。公共类型从10种增加到11种。

本文保留接入当时的类型数量、LocalPlan 版本和验证。现行公共类型与格式边界见[类型设计](../design/types.md)，当前任务能力门禁见[Task 协议](../reference/protocols/task.md)。

## 实现与边界

- TypeKind末尾追加Blob（10）；无precision/scale，nullable仍为字段/表达式属性。Catalog、Parquet发现、原生Worker及输出Writer保持BLOB，保存ExecutionPlan的名称编码新增blob。
- LocalPlan v41要求BLOB输入/输出及嵌套表达式最低版本41，v40及更旧版本拒绝；frontend、master源叶与片段生成均传递该要求。UUID仍维持最低v40，原有编码含义不变。
- PG使用bytea/OID17。常量及文本/二进制参数由PG先解码为真实字节，再按每字节`\xHH`生成现有TextLiteral→有检查BLOB CAST；不依赖bytea_output设置，不把NUL传入C字符串。4倍转义受现有16KiB表达式文本上限限制，因此业务字面量/参数原始字节上限为4096；先检查再编码，4097拒绝，参数NULL与空串分别处理。
- 计算/Shuffle/Parquet继续使用原生BLOB，比较与Hash不降为文本。范围分桶使用原始字节的无符号字典序估计，保留前缀/长度和空值顺序；不使用BLOB转义显示串计算位置。UUID范围路径继续使用规范等序文本，VARCHAR路径保留原字节表示。
- 公共结果Schema仍标记Blob；其非NULL单元格采用`\x`加小写十六进制的无损规范文本，经原有结果协议编码，再由PG原生bytea输入函数构造Datum。NULL使用独立缺失标记，空BLOB表示为`\x`，两者不同。PG再按客户端请求返回文本或原生二进制；这只定义传输表示，不改变业务类型。
- 结果在构造十六进制文本前检查原始长度。展开后的十六进制文本、前缀及其他列受[结果游标](../reference/protocols/frontend-master.md#分区结果与结果游标)编码整行限制，超过单批预算时分片传输。超过整行上限明确报错，不截断。来源Parquet及计算输入不受4096字节参数门限限制。
- 接通既有投影、NULL、同型比较、CASE/COALESCE、COUNT/分组/去重、Join、集合、窗口排序及全局排序。未开放一般PG文本列CAST、二进制函数族、Iceberg/Hudi二进制读写；写桥显式拒绝，不凭通用Parquet Writer通过宣称内部表业务写入全链路已验收。

固定源码依据：DuckDB1.4.3 `common/types.cpp::GetInternalType`将BLOB映射PhysicalType::VARCHAR，`common/types/value.cpp::StringValue::Get`读取原始字节，`common/types/blob.cpp::ToBlob`处理逐字节hex转义。PG17.4原生bytea输入/输出/recv/send处理协议值。共享同一物理表示不意味着使用文本collation或UTF-8语义。

## 本轮验证

按连续类型切片的影响选择：`worker_local_plan|pg_resident_uuid|pg_resident_blob|catalog|result_stream|typed_execution|local_plan`，**7/7通过，119.44秒**。构建、模块边界、Python语法、文档链接和diff检查完成。本轮未跑全仓、独立metadata或原始TPC-DS99，不将前序UUID的全量结果当作当前制品全量证明。

选择理由：新类型和版本追加；只在BLOB分支增加原生映射/结果编码，既有类型含义不变。结果与范围实现涉及已有字符串/UUID路径，因此保留整个相关core测试及真实UUID专项；保存计划/检查点由typed_execution覆盖。其余事务、Hudi/S3、调度及网络状态机无修改，留给集中集成验证。

真实PG双Worker/三分区：18条查询覆盖空BLOB、NULL、NUL、反斜线、0x80/0xff及全部256种字节、重复、升降序/NULL顺序、分组/Join/集合/窗口。三份物理计划保存范围排序、分组、双侧字段2的三桶Hash Exchange。6组参数值分别按文本/二进制输入、原生二进制返回（12组），包含4096字节；bytea_output=escape时仍保持参数内容，Statement/Portal Describe均OID17；4097字节拒绝、无结果行，随后正常查询成功。

C++验证补充：Catalog重新打开、v40拒绝BLOB、有检查CAST持久化、含NUL/空BLOB/NULL的结果流及返回大小拒绝；6000行Parquet Writer按各字段分桶与原生Hash oracle一致；UUID/BLOB两种键分别运行保存计划、分布式Join/聚合、检查点加载与已发布结果核对。

唯一汇总及制品：`runs/blob-validation/report.json`（当前工作区未保留）、`runs/blob-validation/artifact.json`（当前工作区未保留）、`runs/blob-validation/focused.log`（当前工作区未保留）、`runs/pg-resident-accrcj6b/blob-acceptance.json`（当前工作区未保留）。测试注册保留在常规CTest内，不要求每个连续类型切片都跑全量。

这些证据仅为macOS同机多进程；不证明物理多机、Linux、混合版本、未开放的格式/函数或BLOB任务执行中崩溃重算。开发期间修复了测试脚本字符串转义和C++测试SQL字符串拼接，未发生引擎测试失败。
