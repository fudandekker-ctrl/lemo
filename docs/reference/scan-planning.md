# 固定快照扫描规划

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

## 数据流与接口

正常类型化规划现按存储字节及打开开销组织完整文件，默认目标 128 MiB、每文件开销 4 MiB；固定来源逐文件统计优先，缺失的本地大小才探测文件系统，未知远端对象单独一组。达到目标的大文件由来源适配查询 footer 行组；master 把连续行组按压缩字节目标组成独立范围任务，范围为原文件半开行号区间。单个大行组不做任意行内拆分；不足两个有效范围、同名 `file_row_number` 列或元数据预算不足时保留完整文件。重复文件输入保留袋重数。

范围进入保存执行图 v5、Task v3 与恢复契约，Worker 按单文件过滤并移除辅助列。扫描任务数与 Exchange 桶数独立，重试沿用保存范围。本地来源仍按原完整文件 RPC 下载，范围减少计算扫描但尚未减少对应网络文件传输；S3/HDFS URI 由 Worker 使用原读取适配。固定 DuckDB 统计可能保守多读边界行组，不能宣称每范围只产生精确字节 I/O。该项的原记录未提供运行验收；本次文档整理没有补充运行结论。

`ScanPlanner::pin(name, revision)` 通过 CatalogClient 读取一次 CatalogSnapshot，再交由 TableFormat 解析。FileIO 负责读取持久元信息与定位数据对象。当前实现 LocalFileIO、S3FileIO、HdfsFileIO 和 IcebergTableFormat；后者使用固定 DuckDB v1.4.3 / Iceberg `1c0c4c60` 扩展，读取真实 Iceberg v2 JSON、Avro manifest list 和 manifest。

元信息 JSON 先读为固定字节，再在临时目录解析；只使用其中的 current-snapshot-id，不枚举目录或读取 latest/version-hint。无 current-snapshot-id 且历史列表为空时按新建空表处理；有历史却缺失当前指针仍拒绝。校验表 UUID、Schema 字段 ID、名字、类型和 required 与 Catalog 一致。扫描结果持有 Catalog 修订号、Iceberg snapshot ID、元信息 URI 和选定文件列表。绑定复制该定义，物理计划保存 source_snapshot，执行及重用计划不再加载最新目录。

SQL CLI 新增 `--catalog HOST:PORT --catalog-table orders --extensions DIR`，可与其他 `--table name=file` 共存，但同名注册拒绝。元信息和数据可使用绝对本地路径、file:/// URI，或通过 --storage s3 使用 S3 对象；原文件须遵守不可变对象约定。读取固定元信息不替代快照保留租约；外部删除/改写可能使运行失败或破坏快照语义。快照过期与未提交孤儿回收分别处理。本地源仍由 Coordinator 传输；S3 对象由 Worker 直接读取，配置与验证见[S3 指南](../guides/storage/s3.md)。

## Iceberg 选择与边界

选择真实 Iceberg 表格式和自有 Catalog，复用 DuckDB 扩展解析 Avro，避免引入自定义 manifest 格式。优点是与现有 DuckDB 内核复用依赖，并可直接对照 iceberg_scan；代价是扩展 ABI/元信息函数行为需固定和测试。采用元信息枚举后由 C++ 分配文件，行组范围已由来源适配支持，分区裁剪按具体路径另定。当前不是 Iceberg REST Catalog。

该 IcebergTableFormat 路径允许平坦 BIGINT/string/boolean/decimal 字段、Parquet 数据文件与已有快照。支持分区表的文件枚举，但尚不裁剪。跳过 DELETED manifest entries，拒绝 delete manifests/files；无文件的空快照使用显式空源任务执行；新建表尚无 snapshot 时使用 snapshot_id=0 标记，Catalog 修订号仍为正数。逐文件核对物理列名、顺序、类型与 Iceberg field ID；缺失列、重命名、类型提升和列映射尚未实现。不会把带 delete files 的表当作普通 Parquet 表扫描。

这些限制属于读取适配范围，不能宣称完整 Iceberg 兼容。append/overwrite 写入与提交前对象验证已由独立写入路径实现，见 [写入说明](iceberg-writing.md)；Schema 演进和过期快照回收尚未实现。依据：[Iceberg 规范](https://iceberg.apache.org/spec/)、[DuckDB Iceberg 函数](https://duckdb.org/docs/current/core_extensions/iceberg/iceberg_functions)。运行行为以本项目固定扩展实测为准。

## 环境与测试

扩展 bootstrap 固定 macOS arm64 与 Linux glibc amd64/arm64 制品校验值，加载时保持签名校验开启；跨平台准备方法见 README：

```sh
python3 scripts/bootstrap_duckdb_extensions.py
uv venv .deps/iceberg-tools
uv pip install --python .deps/iceberg-tools/bin/python 'pyiceberg[sql-sqlite,pyarrow]==0.10.0'
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/iceberg-fixture"
cmake -S . -B build -G Ninja -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/iceberg-fixture"
cmake --build build
ctest --test-dir build -R '^iceberg_scan$' --output-on-failure
```

fixture 目录必须不存在。Python 只生成真实测试表，运行引擎不依赖 Python。扩展归档 SHA-256 固定在 bootstrap 脚本；不自动升级。未配置 CSPARK_ICEBERG_FIXTURE 时不注册该集成测试，不能据默认 CTest 全绿宣称已验证 Iceberg。

测试设计：创建初始无快照表、两个追加快照、一个覆盖快照及删除全部数据后的空快照，通过远程 Catalog 固定旧版本，在目录前进后执行/重用旧计划；与单机 iceberg_scan 对照 NULL、重复行与新增记录。公开 SQL CLI 读取当前快照，验证覆盖快照排除 DELETED 文件，并拒绝表 UUID 和 Parquet 字段 ID 不匹配。该读取测试的覆盖快照由 PyIceberg 生成，不验证 cspark 写入路径；写入和扫描各自查[交付记录](../work-items/README.md)。

## 空源语义

TableDefinition.empty_source 明确区分已知为空与缺失表注册。逻辑层生成一个带 Schema 的空源任务；Worker 构造零行视图，无需 Coordinator 生成或传输空 Parquet。扫描与分组聚合返回零行，全局 COUNT 返回一行0、SUM返回一行NULL。Join 仍走已有两侧交换，空侧输出各分区的零行文件。

快照为空也固定元信息与 Catalog 修订号，后续提交不能改变已绑定计划。无快照初始表使用内部 snapshot_id=0；有真实 snapshot 但已删除所有文件的表保留真实 ID。读取侧 empty 标记不携带路径、URI 或字节数，按对应输入契约校验；它与 LocalPlan v35 的无来源 Empty 叶是不同层次，不能把早期 ScanProject/HashProject 限制套到所有当前零输入关系图。

本地与 S3 集成测试均检查两个空状态，在1和4分区下对照扫描、全局COUNT/SUM、分组及Join。新建空表计划在Catalog更新为非空表后仍保持为空；明确缺失输入不能被当作空源。

读取依赖还包括显式固定的 Avro 扩展 `93da8a1`，由同一 bootstrap 脚本安装；不再依赖用户缓存中的隐式 Avro。写入方案与独立编码验证见 [Iceberg 写入](iceberg-writing.md)。

## 同 Worker 的范围源文件复用

范围任务通过 CoordinatorSource 下载本地源时，Worker 使用既有查询内有界副本存储归并同一 depot/key/字节的下载；每任务保持原 ParquetReadRange，读取同一完整副本的各自范围。独立任务和重复来源的 bag 语义保持，失败或取消遵守原许可/租约退出，关闭查询后删除副本。共享副本与广播 payload 共用 CSPARK_BROADCAST_CACHE_BYTES 容量（默认 256 MiB/4096 条目），容量不足或文件超限回退私有输入下载；URI 直接读取不走此路径。它减少重复整文件下载，不提供网络 byte-range 传输或跨 Worker 共享，首次下载延迟仍存在。

## 显式来源列统计

`discover_parquet_table(files, analyze_columns=false)` 默认发现 Schema/footer 行数、压缩存储字节及有预算的页脚 NULL/包含范围等低成本事实，不读取数据页或全表去重；缺项保留未知。指标、预算与回退详见[统计信息清单](optimizer-statistics.md)。`collect_parquet_column_statistics` 对已固定的本地 Parquet 文件袋执行显式分析；CLI explain/sql 及 coordinator-serve 的 `--analyze-statistics on|off` 默认 off，开启要求至少一个本地 `--table NAME=FILE` 来源。Coordinator 在启动注册阶段采集一次；不对每次查询重扫，不对 Catalog/Iceberg、远端 URI 或运行时 Shuffle 自动采集，不持久化结果。

采集使用固定 DuckDB 的全袋 COUNT(*)、COUNT(DISTINCT column)、NULL 数及变长列非 NULL 字节均值，不相加单文件 NDV。重复路径保留袋重数；列名和路径按 SQL 标识符/字符串分别转义。上限 256 列、10000 文件；超限或来源不匹配报错，不静默退化为抽样。全量精确 DISTINCT 可能消耗较多时间、内存或 spill，因此仅应显式开启。

采集前核对各文件 footer 行数/存储字节、列名/顺序/类型及来源总量；发布前核对实测行数，全部成功才替换列统计，失败保留旧值。仍依赖固定文件不可变约定：同大小同 Schema 的并发改写无法由这些检查可靠检测，检查不等于内容摘要或事务快照。空来源列 NDV/NULL 数均为 0，空或全 NULL 变长列均值未知。C++ 估计和成本使用边界见[数据描述](../design/data-description.md#来源统计与中间关系估计)。

显式列分析还为支持的整数和有限 DATE 采集 min/max，DATE 以epoch天数表示；含无限日期时不提供日期域。空/全NULL列没有端点，UBIGINT/DECIMAL/浮点/字符串等仍无范围提示。端点按字段类型校验，并由规划层区分实测极值与包含范围；默认页脚也可提供受支持范围；不改变公共BoundPlan/Task编码。详见[范围估计契约](../design/data-description.md#estimation-and-join-order)。

## 显式共享本地文件

`coordinator-serve --shared-table NAME=FILE` 声明所有可调度 Worker 在相同绝对路径拥有相同、查询期间不可变的 Parquet 文件。部署方须在启用前核验各副本内容；同路径本身不是副本一致性证明，不做自动发现或跨节点复制。该参数与同表的普通 `--table` 不可混用，且仅支持类型化前端。

master 仍读取本地页脚固定 Schema、统计和行组，把文件及元信息键转换为精确 `file:///absolute/path` 输入；Worker 直接读取本机路径，不从 master 下载。保留重复文件的袋重数、原行组范围和任务恢复身份。该输入沿现有 URI Task/Remote 编码，无版本变更；仅接受无 host、百分号转义、query 或 glob 的绝对路径。Worker 缺失文件或读取失败明确失败，不跳过文件、不回退到另一份来源；清理只移除任务输出，不删除共享源。既有不可变来源约定适用，当前没有新增逐任务 SHA 校验或运行时副本注册权威。

普通 `--table` 保持 CoordinatorSource 文件传输；S3/HDFS 读取不变。共享本地是要求所有候选节点具有副本的部署模式，不提供仅部分节点持有副本时的 locality 调度。验证记录见[共享本地 Q2](../work-items/q2-shared-local-source-20261028.md)。
