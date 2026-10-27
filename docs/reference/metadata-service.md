# 元信息服务：统一描述与内部 Iceberg 提供者

本页描述第一段实现；目标能力见[设计第 6 节](../design/metadata.md#6-元信息服务)。首段实现及兼容规则保留；本地外部 Iceberg/Hudi 元信息连接器见[外部目录](../guides/tables/external-catalog.md)。不增加外部分区数据读写、索引或事务算法。

## 协议兼容

保留 `CSPARK_METADATA 1` 及其管理、描述、固定读取和事务命令。v1 的对象编码、原始 `table-layout` 格式、错误编号 1—5 不变。现有客户端继续调用原接口。

新增 `CSPARK_METADATA 2`，支持 `catalog-describe` / `table-describe`，并增量支持发现操作及 `catalog-attach` / `catalog-detach` / `catalog-refresh`；未知操作返回 Unsupported（6），不通过 v2 执行业务表写入。v2 客户端调用 `describe_catalog_v2` / `describe_table_v2`；旧接口不会隐式升级。先升级服务，再使用新描述接口；v2 不向旧服务自动降级，以免把缺失布局/能力的响应当成完整描述。旧管理和事务操作仍走 v1；v2 发现操作沿用既有集合编码。

请求的名称、尾部、集合数量及布局结构受校验。描述接口不读取 manifests 或数据文件，不建立读取 pin。v2 错误保留原 1—5，并预留 PermissionDenied（7）；当前未增加认证机制，不将其宣称为权限实现。

## 描述与能力

Catalog 描述在旧信息之外增加 `kind` 和操作能力名称。内部提供者类别为 internal，底层类型仍是 `sqlite-iceberg`；新增外部提供者类别为 external，类型分别是 `iceberg-hadoop-local` / `hudi-cow-local`。旧 managed 标志只表达已有写入管理归属，不代表挂接了第三方连接器。

表描述包含旧表描述、来源身份（原生 Iceberg table UUID，与目录 table ID 分开）、不可变定义版本（元信息 URI）、默认规格 ID、全部历史 PartitionSpec，以及每个字段的 source_id、field_id、name 和 canonical transform（如 `bucket[32]`）。Schema 和布局从同一元信息文件读取，不在目录数据库重复保存。表能力仅声明 table.describe / layout.describe；不据元信息描述推断可执行扫描或写入。当前 Catalog 能力列举既有目录操作，empty、unpartitioned-v2 等后缀表达约束；现有管理的其他拒绝条件仍生效。

未知变换字符串可以保真描述，不由协议解释或转成计算哈希。未知字段类型仍明确拒绝；v2 返回 Unsupported，v1 保持旧 Validation 分类。固定读取继续保留无分区 v2、Parquet、无 delete files 的执行限制。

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
- `catalog/metadata_dispatch.cpp`：管理与描述请求分派、v1/v2 编码选择，不解释 Iceberg。
- `catalog/catalog_manager.*`：从 iceberg 子目录移出的原目录管理实现；保留 SQLite 管理回执和恢复行为。
- `catalog/iceberg/provider.*`：内部 Iceberg 对象访问、详细定义加载及 Schema/布局映射；复用现有 SqliteStore。
- 现有 Iceberg Service 继续承担进程组装、共享锁、原生文件 IO 和已有读取/事务请求；将管理/描述委托给 dispatcher/provider。IO 由组装层注入，不让公共目录层依赖事务实现。

目录管理、dispatcher 和内部提供者在独立 C++23 服务中分别构建；客户端/公共描述保持 C++17 可用。未重构旧 CatalogStore/ScanPlanner 路径，避免以本段对象整理替代其独立兼容工作。

## 验证边界

扩展既有 metadata_runtime 检查：v1 编码、v2 描述、无 pin/操作副作用、多 Catalog 重启与重放、历史布局及 bucket 参数、未知变换保真、畸形规格拒绝、分区执行仍拒绝。布局测试使用独立的元信息 fixture，不引入生产分区建表/写入能力。既有 iceberg_store 覆盖原子提交接缝；最终验证结果记录在开发进展，源码实现不代替运行证据。
