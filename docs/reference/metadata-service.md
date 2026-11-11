# 元信息服务：统一描述与内部 Iceberg 提供者

本页描述第一段实现；目标能力见[设计第 6 节](../design/metadata.md#6-元信息服务)。首段实现及兼容规则保留；本地外部 Iceberg/Hudi 元信息连接器见[外部目录](../guides/tables/external-catalog.md)。不增加外部分区数据读写、索引或事务算法。

## 单表只读事务协议

`BeginReadTransaction(MetadataBeginReadTransactionRequest)` 接收表、transaction_id 和 revision，返回固定版本的 MetadataRead；响应的 transaction_id 是调用方事务身份。`CommitReadTransaction` / `AbortReadTransaction` 接收表和 transaction_id，结束只读事务。内部 pin ID 不在公共 C++ 值、RPC 消息或 CLI 参数中出现。

事务状态为 active/committed/aborted。开始重放只确认原活跃快照；同终态结束重放幂等，冲突终态和终态身份复用拒绝。TM 持久事务与 pin 映射，结束事务时原子解除自己的保护；未增加自动过期。来源适配和管理入口调用事务 API，计算角色只接收固定来源描述。完整生命周期由[元信息设计](../design/metadata.md#描述版本与读取持有)维护。

## 类型化服务接口

内部网络使用 `Metadata` gRPC 服务。目录管理、描述、固定读取和事务均有独立方法与结构化消息，不再区分 CSPARK_METADATA 1/2 或保留通用文本入口。`DescribeCatalog` / `DescribeTable` 返回完整描述；C++ 的基础描述 helper 只提取相应基础信息，扩展描述 helper 保留布局和能力。`DescribeTableVersion` 按明确元信息 URI 返回已登记表版本的完整描述，拒绝空 URI 和其他表的版本；不追随当前表头，不建立 pin 或扫描 manifest。`DescribeLayout` 按明确元信息 URI 读取布局。CLI 的 metadata-rpc 只解析本地命令，再调用这些类型化方法。文件式 metadata-resume/metadata-abort/metadata-reclaim 已退役，不读取或删除历史作业记录；服务端事务和持久化编码不随之退出，恢复边界见[Iceberg 指南](../guides/tables/iceberg.md#持久化原子提交与恢复)。

按版本类型推导要求客户端与元信息服务配套更新；描述接口不开始只读事务。

名称、集合数量、Schema 和布局仍校验。描述不读取 manifests 或数据文件，不建立读取 pin。领域错误通过 gRPC 状态传递，客户端保留原 MetadataErrorCode；PermissionDenied 仍不代表已经实现认证。

## 描述与能力

Catalog 描述在旧信息之外增加 `kind` 和操作能力名称。内部提供者类别为 internal，底层类型仍是 `sqlite-iceberg`；新增外部提供者类别为 external，类型分别是 `iceberg-hadoop-local` / `hudi-cow-local`。旧 managed 标志只表达已有写入管理归属，不代表挂接了第三方连接器。

表描述包含旧表描述、来源身份（原生 Iceberg table UUID，与目录 table ID 分开）、不可变定义版本（元信息 URI）、默认规格 ID、全部历史 PartitionSpec，以及每个字段的 source_id、field_id、name 和 canonical transform（如 `bucket[32]`）。Schema 和布局从同一元信息文件读取，不在目录数据库重复保存。表能力仅声明 table.describe / layout.describe；不据元信息描述推断可执行扫描或写入。当前 Catalog 能力列举既有目录操作，empty、unpartitioned-v2 等后缀表达约束；现有管理的其他拒绝条件仍生效。

未知变换字符串可以保真描述，不由协议解释或转成计算哈希。未知字段类型仍明确拒绝；返回 Unsupported；基础描述保持旧 Validation 分类。固定读取继续保留无分区 v2、Parquet、无 delete files 的执行限制。

CLI：

```sh
./build/cspark metadata-catalog HOST:PORT describe-v2 local
./build/cspark metadata-describe-v2 HOST:PORT local.default.orders
```

输出为对应 v2 类型的编码；旧 describe 命令输出不变。

## 旧 Catalog 数据处理

首段未迁移原数据库结构；外部目录增量新增 external_catalogs 挂接表，并复用全局管理回执，不修改既有内部表头、Schema 存储或事务记录。不合并或改名已有 Catalog，不重写表 ID、warehouse、元信息入口、管理回执、提交记录或读取 pin。多个旧本地 Catalog 继续作为相互隔离的内部管理目录使用，旧 create/rename/drop 行为保留。空数据库仍按既有规则创建 local；“只有一个内置 InternalCatalog”是后续显式迁移目标，本次不强制实施。

旧 managed=false 行保留原值及旧接口 ownership 输出，v2 不把它误报为已经实现的外部连接器。更早一套带 tables/snapshots/write_intents 的 legacy 数据库仍按既有启动检查拒绝，文件保留，需显式迁移；本段不自动转换。

## 模块边界

- `catalog/provider.hpp`：来源无关的目录、Database/Table 访问接口，不包含事务 API。
- `catalog/metadata_rpc_client.cpp` / `metadata_wire.cpp`：类型化调用与 owned 值转换；服务方法在既有 Service 中分派至来源无关 provider 或原事务路径。
- `catalog/catalog_manager.*`：从 iceberg 子目录移出的原目录管理实现；保留 SQLite 管理回执和恢复行为。
- `catalog/iceberg/provider.*`：内部 Iceberg 对象访问、详细定义加载及 Schema/布局映射；复用现有 SqliteStore。
- 现有 Iceberg Service 继续承担进程组装、共享锁、原生文件 IO 和已有读取/事务请求；将管理/描述委托给 dispatcher/provider。IO 由组装层注入，不让公共目录层依赖事务实现。

目录管理、dispatcher 和内部提供者在独立 C++23 服务中分别构建；客户端/公共描述保持 C++17 可用。未重构旧 CatalogStore/ScanPlanner 路径，避免以本段对象整理替代其独立兼容工作。

## 验证边界

扩展既有 metadata_runtime 检查：v1 编码、v2 描述、无 pin/操作副作用、多 Catalog 重启与重放、历史布局及 bucket 参数、未知变换保真、畸形规格拒绝、分区执行仍拒绝。布局测试使用独立的元信息 fixture，不引入生产分区建表/写入能力。既有 iceberg_store 覆盖原子提交接缝；最终验证结果记录在开发进展，源码实现不代替运行证据。
