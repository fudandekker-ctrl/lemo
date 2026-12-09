# 统一元信息描述与内部 Iceberg 提供者

2026-10-23，基线 `265e17d`。本文记录对象描述的第一段接入。当前管理、固定读取和写入事务使用[元信息服务协议](../reference/metadata-service.md)。

## 范围与兼容决定

实现第一段：来源无关的目录/对象访问接口、统一描述分派、类型化 Schema/历史布局/能力、内部 Iceberg 提供者和客户端/CLI。沿用现有文件元信息权威，不另存 Schema。管理器移动到 catalog 根目录，逻辑保持原样。

v1 命令、对象编码及错误范围保留；v2 增量描述，无事务写命令。旧本地 Catalog 的身份、名称、warehouse、隔离、管理回执、原生提交接缝与读取 pin 保留，多个 Catalog 不自动合并。更早 legacy 数据库仍按原规则拒绝自动迁移。详细协议、模块及数据处理见[使用说明](../reference/metadata-service.md)。

不增加外部连接器、分区数据读写、PG 自动发现、索引或 transaction 算法。不删除旧 CatalogClient/ScanPlanner 路径。

## 验证准备与环境

C++17 主构建与 C++23 独立服务使用本 worktree 的独立输出目录。复用主 checkout 已校验的 DuckDB、PG、Iceberg、Arrow、Hudi 依赖；不改变依赖版本。

首次独立配置的 CRoaring CPM 下载遇到网络错误；随后一次本地依赖配置因残留 Arrow 源构建缓存失败。均为配置环境问题，未运行测试。最终从干净的 `.deps/metadata-build-final` 配置，显式复用已存在的 avro-cpp/croaring/nanoarrow/nlohmann_json/utf8proc 源码，设置 `ROARING_USE_CPM=OFF`，Arrow 使用仓库已有 wheel package。没有修改第三方源码或 bootstrap 脚本。

新增布局测试 fixture 初次编译发现 PartitionSpec 返回 unique_ptr，需要移动到 shared_ptr 集合；已修正，未将其记为测试运行失败。

## 验证结果

独立服务最终完整回归 2/2 通过（1.65 秒），聚焦 metadata_runtime 通过。新旧可执行程序互访通过：旧客户端向新服务创建和描述，新旧 v1 描述编码一致；旧服务可重新打开新服务写入的数据库，新客户端 v1 正常，v2 明确拒绝且不静默降级。

主工程仅运行一次最终完整回归：注册原有全部 55 项，无测试缺项；54/55 通过，986.76 秒。唯一失败 s3_table_write 为既有路径字符串断言：保存的扩展目录为 worktree 软链接路径，测试期望 resolve 后的路径。依据原有路径保存行为和测试第 384 行，将本地 `.deps/duckdb_extensions` 物化为相同内容的普通目录后，仅复验该项，1/1 通过（35.85 秒）。未修改产品代码、测试、依赖版本或可执行制品；原始失败保留，不记成首轮 55/55。网络集群检查 204.09 秒通过；既有 Hudi、PG、旧 Catalog 和新元信息闭环均在该回归内。

模块边界检查通过（173 个源码/头），文档本地链接及差异检查通过。目录管理器移动前后字节一致，SqliteStore 原生提交实现未修改。最终可执行文件 SHA-256 在回归前后核对一致。

原始证据在 `runs/metadata-object-model/`：

- `registered-tests.json`：55 项注册清单。
- `main-final.log`：首轮完整回归及原始失败。
- `s3-environment-recheck.log`：环境修正后的单项复验。
- `metadata-final.log`：独立服务 2/2。
- `binary-compatibility.json`：真实新旧程序互访及数据库重开。
- `environment-path-fix.json`：软链接路径环境处理。
- `artifact-sha256.json`、`validation.json`：最终制品及验证摘要。

验证为 macOS ARM64 本机/回环，不外推 Linux、新存储后端或物理多主机。无剩余测试失败。本段实现与设计整理一并本地提交，不推送；第三方连接器、分区执行及其余目标能力仍需另定切片。
