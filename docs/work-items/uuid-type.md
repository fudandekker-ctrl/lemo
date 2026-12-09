# UUID 类型纵向接入

日期：2026-10-26。起点为main `0a0ec5c`与类型设计文档的合并基线`be8d4ff`。本切片只接通已有DuckDB UUID，不新增物理类型、调度器或SQL执行路径。

本文保留接入当时的类型数量、LocalPlan 版本和验证。现行公共类型与格式边界见[类型设计](../design/types.md)，当前任务能力门禁见[Task 协议](../reference/protocols/task.md)。

## 契约与实现

- 公共TypeKind在末尾追加Uuid（9），无precision/scale，nullable继续属于字段/表达式。Catalog沿现有Schema编码保存该类型；Parquet发现、Worker原生LogicalType及输出Writer接通UUID，不降为VARCHAR。
- LocalPlan v40对输入/输出Schema及嵌套表达式要求UUID最低版本；v39及更旧版本拒绝UUID。master片段生成、源叶、聚合lowering和frontend均保留最低版本。ExecutionPlan外壳不变，名称编码追加uuid；旧值含义不变，不宣称混合版本升级兼容。
- PG映射原生uuid（OID2950），Statement/Portal Describe与结果一致。PG已经验证并规范化的UUID常量/参数由纯C描述导出，公共图以TextLiteral→有检查的UUID CAST表达；未增加表达式枚举或传递PG指针/OID到公共图。原生UUID二进制参数/返回由PG协议处理。
- 接通投影、NULL、同型比较、CASE/COALESCE、COUNT/DISTINCT、分组/分组集、集合、Join键、窗口排序及全局排序的已有链路。相等/排序/Hash沿固定DuckDB原生实现；master保持既有完整键域和Exchange契约。
- 不开放一般PG文本列↔UUID CAST、UUID生成函数、PG UUID MIN/MAX新重载、Iceberg/Hudi读写或其他未登记接口。Iceberg写桥与Hudi dispatch显式拒绝UUID；内部表业务写入未由本切片专项证明，不凭通用Writer已支持推断全入口验收。

固定DuckDB1.4.3的`modules/foundation/common/src/types.cpp::GetInternalType`将UUID映射INT128；`modules/foundation/common/src/types/uuid.cpp::BaseUUID`处理文本/128位/字节转换。PG17.4的`src/backend/utils/adt/uuid.c`负责uuid输入、输出、send/recv及比较。两个引擎的内部内存布局不直接互传；UUID零值、最高位两侧、全1、重复与NULL均需验证。采用的总契约见[标准设计](../design/README.md#type-computation-contract)。

## 验证选择

开发期聚焦：local_plan、catalog、result_stream、worker_local_plan、typed_execution及真实pg_resident_uuid。测试补充v40/旧版本拒绝、Catalog重新打开、实际UUID Parquet读写/分桶、保存ExecutionPlan、检查点加载与已发布查询结果核对/发布恢复；PG专项与固定DuckDB查询比较，覆盖文本结果、二进制参数/返回和两个Describe。

新增pg_resident_uuid注册到常规CTest，独立新建PG部署目录，不替换既有安装。通用公共类型与编码涉及跨模块，最终在代码/文档/环境预检完成后运行一次无过滤主CTest；独立metadata构建未变，不冒充该服务新增UUID能力。原始TPC-DS99批次保持结束，不重启。

## 实际结果与限制

最终主完整CTest一次 **69/69通过，954.80秒**，无名称/标签过滤；包含新增pg_resident_uuid、Hudi/S3、PG、typed_execution、typed_recovery及网络恢复矩阵。现有独立metadata制品 **2/2通过，1.43秒**，未修改/重构建该服务，不证明其新增UUID能力。原始TPC-DS99批次未重跑。

真实resident单机双Worker/三分区专项：19条查询、4组UUID/NULL原生二进制输入返回，Statement/Portal Describe均OID2950；3份物理计划分别保存范围排序、分组、双侧UUID键Hash Join，后者核对两侧字段2的3桶Hash Exchange。C++ Writer在6000行跨chunk数据上按各字段分别分桶并与原生Hash oracle比较；UUID检查点加载与已发布结果恢复核对也通过。

唯一汇总：`runs/uuid-validation/report.json`（当前工作区未保留）；`runs/uuid-validation/artifact.json`（当前工作区未保留）、`runs/uuid-validation/registered-final.json`（当前工作区未保留）、`runs/uuid-validation/final-main.log`（当前工作区未保留）、`runs/uuid-validation/final-metadata.log`（当前工作区未保留）、`runs/pg-resident-twm6vjkp/uuid-acceptance.json`（当前工作区未保留）。

开发失败及复验保留在`runs/uuid-validation/focused*.log`：首次PG专项误继承private-debug环境；检查点测试先错误要求AQE前后布局相同、随后持锁重复获取目录，再误用terminal-query任务resume，均改为核对类型并按发布恢复接口处理。真实接入缺口为范围排序版本丢失和UUID→DOUBLE分桶失败；分别修复后，聚焦typed_execution通过62.85秒、PG专项通过21.73秒。物理计划断言曾依赖错误reason文案，改为检查实际序列化Exchange；最终新增专项23.59秒通过。

本次环境使用匹配当前Portal补丁的既有pg-function-acl安装，首次默认pg-portal不匹配属于环境预检失败；构建过程曾因误重复启动产生静态库冲突，停止重复构建并清理本工作区构建后重建，不能计为引擎测试失败。

开发期发现范围排序将片段版本固定为v39并尝试将UUID转DOUBLE估计桶位置；已保留较高输入版本，并使用固定原生UUID等序的规范文本进行有序桶估计。没有把UUID业务值或Hash键降为文本；每桶仍以原生UUID排序。

结果仅表示macOS同机多进程，不证明物理多机、Linux、新类型全部算子/格式组合或新故障注入矩阵。检查点加载与发布恢复覆盖已有发布结果核对，不等同于UUID任务执行中崩溃重算专项。
