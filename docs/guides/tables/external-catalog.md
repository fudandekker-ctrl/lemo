# 本地 Iceberg/Hudi 外部目录

本页介绍独立元信息服务的外部目录挂接、发现、描述和刷新。外部目录挂接当前只开放元信息操作。目标对象和权威归属见[总体设计](../../design/metadata.md#6-元信息服务)，v1/v2 基础协议见[元信息服务](../../reference/metadata-service.md)。

## 范围

| 连接器 | 来源及发现 | 表描述范围 |
|---|---|---|
| iceberg-hadoop-local | 本地 Hadoop 表 warehouse，单层 namespace/table；metadata 目录为候选标记 | 原生 UUID、Schema/字段 ID、定义文件版本、原生 snapshot、全部 PartitionSpec/Transform |
| hudi-cow-local | 本地 Hudi warehouse，单层 namespace/table；.hoodie 为候选标记 | 现有适配支持的非分区 COW、表版本 8；原生配置与 completed commit metadata 中的 Schema，不扫描 base files |

本段不接 HMS、REST、JDBC Catalog、S3/HDFS；也不将任意 Iceberg metadata 文件所在目录当成 Hadoop Catalog。源目录、元信息和数据文件属于外部系统，挂接与卸载均不获得其生命周期管理权。这里只读元信息；外部 acquire/写入、DDL、分区数据读写和事务算法均未实现。

使用现有 ASCII 大小写敏感名称规则，发现仅列举合法名称的直接子目录，跳过符号链接；直接访问符号链接 namespace/table 或 metadata/.hoodie 目录明确拒绝。挂接时将可访问的 warehouse 保存为规范化绝对路径。Catalog 列表/配置描述不要求远端可用，库表发现与 refresh 要求源目录可访问；不可达返回 IO，不能返回空列表或 exists=false。存在性按来源标记判断，格式能力或详细定义是否合法由 describe 明确报告。

## 最小演示

先按[验证入口](#能力与验证)准备 `external_catalog` 的制品，再从同一次准备的构建回执读取路径。以下命令使用默认构建目录，从仓库根目录执行。

```sh
deps_path() {
  python3 -c 'import json, sys; print(json.load(open("build/test-runner/test-runner.json"))["dependencies"][sys.argv[1]])' "$1"
}
python3 scripts/demo_external_catalog.py \
  --binary build/test-runner/lemo \
  --service "$(deps_path metadata)/lemo-metadata" \
  --iceberg-publisher "$(deps_path oracle)/run" \
  --hudi "$(deps_path hudi)/run"
```

演示脚本消费已有制品。Iceberg Java publisher 用于创建和演进演示表；目录服务通过 iceberg-cpp 读取 Iceberg 元信息，并通过固定 Hudi bridge 读取 Hudi 表定义。

演示创建独立运行目录及真实的本地 Iceberg/Hudi 空表，启动独立元信息进程，依次执行挂接、列库、列表、描述和刷新；再经 Iceberg 原生 API 增加 `note` 字段和 `bucket(x,32)` 规格，重新描述后卸载两个目录。最后关闭自建服务，保留源表、服务数据、逐命令日志和 `transcript.json`。不执行 SQL、不读写分区数据，不演示 Hudi 已提交数据或 timeline 演进。

演示检查两个连接器的目录管理步骤，以及 Iceberg 新增字段和 `bucket[32]` 后的描述。逐命令结果以本次生成的 `transcript.json` 为准。

## 管理接口

```sh
./build/test-runner/lemo metadata-catalog HOST:PORT attach lake iceberg-hadoop-local /warehouse/iceberg attach-lake-1
./build/test-runner/lemo metadata-catalog HOST:PORT attach logs hudi-cow-local /warehouse/hudi attach-logs-1
./build/test-runner/lemo metadata-catalog HOST:PORT describe-v2 lake
./build/test-runner/lemo metadata-namespace HOST:PORT list lake
./build/test-runner/lemo metadata-tables HOST:PORT lake analytics
./build/test-runner/lemo metadata-describe-v2 HOST:PORT lake.analytics.orders
./build/test-runner/lemo metadata-catalog HOST:PORT refresh lake
./build/test-runner/lemo metadata-catalog HOST:PORT detach lake detach-lake-1
```

以下为 v2 元信息请求中的操作名和参数顺序。`catalog-attach OPERATION NAME CONNECTOR WAREHOUSE`、`catalog-detach OPERATION NAME`、`catalog-refresh NAME`，字符串使用现有 quoted 编码；成功返回 ok。v2 另接受 catalogs/namespaces/namespace-describe/tables/table-exists，集合编码与 v1 相同。既有 v1 发现也能观察新挂接，但不改变原编码。v1 外部执行请求仍限制在原 1—5 错误范围；不支持类请求映射为 Validation，v2 使用 Unsupported。

连接配置持久化在 external_catalogs，仅含 id/name/connector/warehouse。Schema、分区规格、快照和外部表头不写入 ice_tables，也不建立 ice_reads 或 ice_operations。挂接变更和成功回执在同一 SQLite 事务完成；与既有内部管理共享 operation ID 冲突域。同身份同参数返回原成功，不同参数 Conflict；失败回滚。旧 attach/detach 回执不重新创建已卸载别名，也不删除后来重新挂接的同名对象。内部与外部目录不能重名；旧内部管理成功回执在名称后来被外部复用后仍可原样重放。

本段不建立 Schema 缓存，每次描述重新访问来源；Catalog 级 refresh 检查来源目录可用，后续访问重新加载。旧内部 Catalog 的 refresh 未增加。连接器类型固定，配置更新暂用 detach+新操作 attach，生成新挂接身份；不实现原位改配置或重命名。

## Iceberg 定位与版本

调用原生 iceberg-cpp TableMetadataUtil 读取文件，直接映射 Schema 与 PartitionSpec；不维护第二份定义。沿 HadoopTableOperations 的版本提示与后继探测方式定位：必须存在可解析的正整数 version-hint.text 和对应 vN.metadata.json，然后检查连续后继版本，使用最新连续已发布文件。允许提示滞后，不枚举 UUID 文件挑选最大值；准备中的 UUID 临时文件不会变成当前版本。

Iceberg Hadoop 本地连接器只接受未压缩 JSON。没有 hint、压缩当前/后继版本、缺失提示版本均明确失败，不回退为另一种目录，不静默使用旧版本。未实现原生 HadoopTableOperations 缺失 hint 时的目录恢复分支。当前 revision 是 Hadoop metadata 文件版本，snapshot 是原生 snapshot，两者分开。source_identity 是原生 table UUID，definition_version 是对应不可变文件 URI；分区规格描述不授权扫描或写入。

## Hudi 原生描述与身份限制

Hudi 连接器通过固定 Hudi 1.0.2 bridge 的 `describe TABLE OUTPUT` 读取 hoodie.properties、active completed timeline 和 commit Schema；空表使用原生创建 Schema。缺少 Schema 明确拒绝，不能退回读取 Parquet footer。pending action、非 COW、非表版本 8、分区表和既有不支持类型明确拒绝。调用使用参数数组启动已部署 Java launcher，不运行 Python/Maven，不拼接 shell 命令；bridge 超过 30 秒返回 IO。

Hudi 的 instant 不转换为 Iceberg snapshot 或 Catalog revision：对应数字字段为 0，definition_version 用配置摘要、原生 completed instant 和 Schema 摘要构成不透明标识。支持的 Avro 表示没有原生字段 ID，因此 Column ID 为此定义版本内的映射，能力中明确返回 `schema.ids.definition-local`；调用方不得跨定义版本假设稳定字段 ID。

Hudi 的 `source_identity` 为规范表路径和配置内容摘要，声明 `table.identity.config-fingerprint`，不是原生 UUID。配置修改可能改变身份；不能保证识别“删除后以完全相同配置重建”的表。该限制不用于提供固定读取或 SQL 执行保证，后续接入执行前必须单独定义身份和固定上下文契约。

## 能力与验证

外部 Catalog 只声明发现/描述、refresh 和 detach，表仅声明描述/布局及必要的身份范围标记，不声明 table.scan 或写入。外部 Catalog 卸载使用显式 detach；新的内部类型化 DropCatalog 请求不接受外部 Catalog；已确认的历史内部管理 operation 重放仍只确认原回执，不作用于后来同名挂接的外部 Catalog。所有外部 namespace/table 管理和业务执行请求均围栏。

Hudi bridge、固定 Java Iceberg 1.9.1 / Hadoop 3.3.6 oracle 及 C++23 metadata 服务均由 runner 的环境阶段准备，不改变生产 iceberg-cpp 版本。需要 JDK 17 和支持 C++23 的编译器。可按需加 `--list` 预览选择；参数及独立阶段见[统一入口](../../testing/runner.md)。

```sh
python3 scripts/run_tests.py --tests external_catalog --prepare-only --prepare-timeout 2400 --java-home /path/to/jdk17
python3 scripts/run_tests.py --tests external_catalog --execute-only --java-home /path/to/jdk17
```

场景覆盖原生发布、版本演进、重启、来源摘要、挂接回执重放和执行围栏；注册或准备成功不等于测试已通过，以该次 runner 报告为准。
