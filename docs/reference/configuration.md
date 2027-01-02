# Lemo 配置与参数参考

本页提供产品运行参数的统一查阅入口，维护命名规则、当前入口清单及作用域改名对照。部署步骤分别见[集群](../guides/deployment/cluster.md)、[Worker](../guides/deployment/worker.md)、[frontend](../guides/deployment/frontend.md)、[控制台](../guides/deployment/console.md)与[部署脚本](../guides/deployment/script.md)；算法、权限、资源和恢复语义仍由对应设计/协议维护。

**状态：CLI、环境变量和实例 JSON 仅接受规范作用域名称，旧入口拒绝并提示替代名称。** PG 已仅注册规范名称；下表旧名称保留为迁移对照，不是兼容入口。SparkConf 的固定上游兼容合同不属于本次 Lemo 名称退役。默认值、权限、生效范围和资源恢复权威保持原合同。

本页涵盖 Master、Worker、frontend 和控制台的管理选项、运行环境变量、扩展 PG GUC 及实例配置字段。PostgreSQL/libpq 原生设置、部署描述和开发工具各有独立入口；C++ 内部 options 字段不自动算作公开配置。环境变量、CLI 和配置字段表达同一个语义时只算一项配置，不据入口条目数推断独立调优项数量。

## 常用配置索引

第一次运行先关注下表，其他项可保持默认。表中使用规范名称。

| 目的 | 当前设置 | 查阅 |
|---|---|---|
| 服务连接和实例目录 | 各角色 HOST:PORT、ROOT；DuckDB Frontend `--frontend-duckdb-master-endpoint` | [角色入口](#角色入口) |
| Worker 并发与计算预算 | `LEMO_WORKER_SLOTS`、`LEMO_WORKER_ENGINE_THREADS`、`LEMO_WORKER_ENGINE_MEMORY_BYTES` | [Worker 资源](#worker-资源) |
| Worker spill 上限 | `LEMO_WORKER_ENGINE_MAX_TEMP_BYTES` | [Worker 资源](#worker-资源) |
| 查询并行度 | `lemo.query_partitions` | [PG 会话参数](#pg-会话参数) |
| Task 接纳与执行期限 | `--task-admission-timeout-ms`、`--task-execution-timeout-ms` | [Master 任务与结果](#master-任务与结果) |
| 结果批次大小 | `lemo.query_result_batch_rows`、`lemo.query_result_batch_bytes` | [PG 会话参数](#pg-会话参数) |
| 远端结果位置 | `LEMO_METADATA_WAREHOUSE_URI`、`LEMO_STORAGE_RESULT_ROOT_URI` | [存储设置](#存储设置) |
| PG 认证和来源绑定 | frontend `--frontend-pg-password-file`、bind 的 `--frontend-pg-binding-schema/--frontend-pg-binding-relation/--frontend-pg-binding-source` | [frontend 管理](#frontend-管理) |

## 命名与分类规则

### 参数类别

| 类别 | 定位 | 文档和兼容要求 |
|---|---|---|
| 常用 | 部署、资源和查询常用设置 | 进入常用索引；稳定支持 |
| 高级 | 优化策略、缓存、Shuffle、维护预算 | 保留独立开关和完整参考，不要求普通用户逐项设置 |
| 诊断 | trace、计量输出目录 | 说明采集成本、输出位置和开关语义 |
| 实验 | 显式实验路径、编码对照 | 单列适用条件，不据生产源码存在承诺稳定接口 |
| 状态 | 最近 Query/写入/DDL 身份 | 只读或内部状态，不算用户可调参数 |
| 部署描述 | 镜像、UID、CPU 集、节点和数据摘要 | 由部署指南维护，不与引擎调优混算 |

参数降为高级或实验不删除功能，也不撤销可选优化独立关闭的要求。测试专用变量不纳入产品稳定配置。

### 语义名与入口映射

规范语义名使用 `<scope>_<object>_<property>[_<unit>]`，小写 ASCII 字母、数字和下划线，以字母开头，符合 `[a-z][a-z0-9_]*`。作用域按真实生效对象选择，不按解析参数的进程机械归类。

- `worker`：整个 Worker 的引擎预算、进程准入、缓存及 Shuffle；不能暗示已实现每 Task 固定内存配额。
- `task`：Task 接纳、执行和定义/结果元信息策略；当前由 Master 启动选项提供默认策略。
- `query`：查询分区、优化、AQE、结果批次及消费；可在 Master 配置后续查询策略，不因此获得 SQL SET 入口。
- `master`、`metadata`、`frontend_duckdb`、`frontend_pg`、`console`：角色自身的服务、连接和维护配置。其他 frontend 按协议增加前缀。
- `storage`：被多个角色使用的存储设置。
- `session`：前端会话中的最近查询/操作状态；只读状态与可写查询设置分开。
- `rpc`：共享 RPC 客户端配置。

| 入口 | 目标映射示例 | 是否已接入 |
|---|---|---|
| 配置语义名 | `query_partitions` | 本文规范标识 |
| CLI | `--query_partitions` | 提交命令只接受此名称，拒绝 `--partitions` 和 `--query-partitions` |
| 环境变量 | `LEMO_QUERY_PARTITIONS` | 当前没有这个入口；映射规则不授予新入口 |
| [Console](../guides/deployment/console.md) | `query_partitions` | 页面与 API 默认 2，范围 1..4096 |
| PG GUC | `lemo.query_partitions` | 已接入；旧 `lemo.partitions` 已移除 |

同一参数仅在有实际消费者的入口公开。Worker 资源不能经普通 SQL SET 修改；内部状态不开放写入。规则名和表/Catalog 名等参数值保留自己的语法，不把 CLI 值中的连字符也改成下划线。

### 单位、类型与词义

规范时间参数使用 `_ms`、容量使用 `_bytes`、速率使用 `_bytes_per_second`、比例使用 `_percent`，行数/文件数等明确对象。已有秒制入口迁移时必须换算值并保留等价默认值，不能只改后缀。启停开关用 `_enabled`，能力声明用 `_supported`，不把能力声明误写成可绕过校验的开关；配置文件用 JSON `true/false`，规范 CLI/环境输入按各自消费者解析；旧名称的迁移见下节。

`timeout` 是等待/执行期限，`lease` 是需要续租的有效期，`retention` 是终态记录或文件保留期。0、空值、负值的含义逐项记录：例如 Task timeout=0 关闭固定期限，Worker spill=0 禁止 spill，不能套用全局“0=无限”。

Master 通过 `--master-metadata-endpoint` 连接元信息服务，Console 使用 `--console-metadata-endpoint`。表名中的 `local` 表示逻辑目录名。

## 当前生效与优先关系

1. [start_role.py](../../modules/application/runtime/start_role.py) 校验角色实例字段，把字段转换为命令行和环境设置。启动进程时，实例生成的环境值覆盖同名继承值。Master 和 Worker 可附加 `options` 与 `environment`，不能重复填写角色字段已生成的选项或环境变量。
2. [环境读取接口](../../modules/foundation/common/include/lemo/common/environment_lookup.h)拒绝已退役的 Lemo 设置，即使新旧值相同。登记的布尔设置接受小写 `true/false`、`on/off` 和 `1/0`。显式空字符串不是合法布尔值。C++ `get_environment` 在读取非法值时抛错。[查询跟踪](../../modules/foundation/common/src/query_trace.cpp)优先使用线程内的显式决定，回到进程默认值时遇到配置错误则关闭跟踪。
3. Worker 首次资源配置取环境；已有在线资源管理记录时按持久化状态恢复，不能用“环境变量优先”覆盖已确认在线设置。见[Worker 资源管理](../guides/deployment/worker.md#资源策略与在线管理)。其余启动配置变更按各自消费者重新启动生效。
4. PG GUC 的权限、会话/事务和启动级设置沿 PostgreSQL 原生机制。参数快照影响后续相应操作，不修改正在执行的 Portal。只读状态由系统更新。
5. Master 规划/调度选项是启动配置，作用于此进程随后接收的查询；当前没有为下表全部项提供在线修改或会话覆盖。
6. 存储凭据及连接设置在各角色实际读取/初始化时生效；部署时各角色需一致配置。本文不承诺任意环境设置均可热更新。

## 迁移与兼容边界

以下各表是“旧入口 → 规范语义名”对照。查询分区数的 CLI 直接使用语义名 `--query_partitions`，其余 CLI 使用语义名的连字符形式，环境使用 LEMO_ 加大写语义名，PG 使用 lemo. 加语义名；仅在原本提供的入口公开。

- CLI：master、worker、cluster-submit/cluster-sql、PG 启动器和 Console 的表内旧拼写已退役，报错提示规范名称；规范标量重复拒绝，重复型来源、角色和逐规则选项保持原集合规则。测试内的局部计划参数记法不属于这些公开角色入口。
- 环境：仅接受规范 LEMO 名称；旧名称即使与规范名称同值也拒绝。旧 presence、exact-one 和宽松布尔的外部值解释已退役，迁移时按原实际含义换成规范 true/false，不能机械照抄旧空字符串。
- PG：仅注册规范名称，每个参数保留单一 PostgreSQL GUC 事务栈，支持 SHOW、SET、SET LOCAL、RESET、事务/子事务回滚和 Portal 快照。旧作用域名称不作为别名；加载时发现旧配置则报错并给出新名，加载后 SET 旧名被保留前缀校验拒绝。旧部署须先停 frontend，将 postgresql.conf、postgresql.auto.conf、ALTER ROLE/DATABASE 设置及客户端 SET 中的旧名按表替换，再重启；不要只更新模块而保留旧 PG 配置。
- 实例 JSON：部署器、启动器和 *.startup.json 统一使用规范字段；旧字段拒绝并提示新名。Console 在输出既有诊断响应时单独投影字段，不恢复旧实例输入支持。resources.state 及在线资源恢复合同不变。
- Console 旧秒制选项已拒绝；迁移时乘 1000，例如 3600 秒改为 `--console-result-retention-ms 3600000`，300 秒改为 `--console-cleanup-interval-ms 300000`。支持有限正数毫秒，不截断亚秒精度。
- 本表只描述参数作用域映射。产品标识、FDW、RPC/文件格式与 ABI 已统一为 Lemo，旧产品名称不兼容；详见部署命名边界。PostgreSQL/AWS/Hadoop 等外部标准变量保持原名。

## DuckDB Frontend 配置

| 入口 | 作用 |
|---|---|
| `--frontend-duckdb-master-endpoint HOST:PORT` | 服务必填，连接持有查询的 Master |
| `--frontend-duckdb-role ROLE` | 服务必填，须列入 Master 的角色白名单，1 至 256 字节 |
| `--frontend-duckdb-source NAME` | 可重复，精确匹配已注册的来源名称。与受管 schema 互斥，均不设置时只允许无来源查询 |
| `--frontend-duckdb-managed-schema NAME` | 显式允许读取指定 Master 映射下的所有受管表。表名可省略 schema，不接受其他 schema 或 Catalog 限定。名称使用 1 到 63 个小写字母、数字或下划线 |
| `--query_partitions N` | 每次提交使用的查询分区数，1 至 4096，默认 2 |
| `LEMO_FRONTEND_DUCKDB_ENDPOINTS` | 客户端必填，1 至 16 个不同的前端 HOST:PORT，逗号分隔，不加空格。重复地址合并 |

## 角色入口

```text
lemo standalone init ROOT [选项]
lemo standalone start ROOT
lemo standalone sql ROOT -e SQL | -f FILE
lemo master HOST:PORT ROOT [选项]
lemo worker MASTER HOST:PORT ROOT [选项]
lemo frontend [duckdb] serve HOST:PORT ROOT [选项]
lemo frontend [duckdb] -e SQL | -f FILE
lemo frontend spark-sql -e SQL | -f FILE
lemo frontend pg init|start|bootstrap|stop|status|bind ROOT [选项]
lemo-metadata init ROOT
lemo-metadata HOST:PORT ROOT
```

HOST:PORT 是监听地址，MASTER 是 Master 地址，ROOT 是实例状态目录。端口可用范围按各入口校验，0 仅在支持临时监听的服务入口使用；PG 端口必须 1..65535。`frontend mysql` 尚未实现。正式角色命令、制品与产品名称边界见[名称与兼容入口](../guides/deployment/cluster.md#名称与兼容入口)。Metadata 当前无其他具名启动选项。

### Standalone 单机启动

仅 `--standalone-host` 构建提供此入口。`init` 为新实例生成各角色配置及 Catalog 数据，拒绝覆盖已有实例。`start` 在前台读取各自的配置并按顺序启动。配置远端存储和连接步骤见[单机启动](../guides/deployment/cluster.md#单机启动)。

| 初始化选项 | 默认 | 用途 |
|---|---|---|
| `--master-port` | 19090 | Master 端口 |
| `--catalog-port` | 19092 | Catalog 端口 |
| `--worker-port` | 19091 | Worker 端口 |
| `--duckdb-port` | 19094 | 默认 DuckDB Frontend 端口 |
| `--with-pg` | 关闭 | 额外启用实验性 PG 服务 |
| `--pg-port` | 启用后为 55432 | 指定时启用 PG 并设置端口 |
| `--web-port` | 关闭 | 指定端口时启动使用 DuckDB Frontend 的 Web 控制台 |
| `--password-file` | 随机生成 | 指定时启用 PG 并读取初始单行密码 |

新实例的 `conf/standalone.json` 记录 DuckDB 前端和选用的兼容角色。旧 PG 实例按原目录启动。默认 `business` 映射指向 `local.default`。查询命令从运行实例的 `duckdb-frontend/conf/duckdb-frontend.conf` 读取前端地址，覆盖本次客户端的 `LEMO_FRONTEND_DUCKDB_ENDPOINTS`。实例未就绪或未配置 DuckDB 时拒绝查询。

服务固定监听 `127.0.0.1`，端口必须互异且在 1 到 65535 之间。共享的仓库设置从进程环境读取。Worker 资源在 `worker/conf/worker.conf` 中配置，详见[Worker 资源](#worker-资源)。

## Master 来源与连接

入口 `lemo master`；均在启动时校验。源码：[cluster.cpp](../../modules/application/src/cluster.cpp)。来源名称/角色可重复；端点和目录无隐式跨服务合并。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `--advertise-host` | `master_advertise_host` | 监听 host | 对外公布 host |
| `--frontend-role` | `master_frontend_role` | 无；非空，可重复 | 可信前端角色白名单，不代替 PG 认证和表权限 |
| `--metadata` | `master_metadata_endpoint` | 无；与 --catalog 互斥 | 独立 Metadata RPC |
| `--catalog` | `master_legacy_catalog_endpoint` | 无；与 --metadata 互斥 | 旧 Catalog RPC，非同义 Metadata 地址 |
| `--catalog-table` | `master_catalog_table` | NAME=TABLE，可重复 | 逻辑 Catalog 表映射，需目录服务 |
| `--internal-table` | `master_internal_table` | NAME=TABLE，可重复 | 受管内表映射 |
| `--internal-warehouse` | `master_internal_warehouse_directory` | 无；路径 | 旧内表 warehouse 配置 |
| `--managed-namespace` | `master_managed_namespace` | PG_SCHEMA=CATALOG.NAMESPACE，可重复 | 受管命名空间映射 |
| `--managed-iceberg-scan` | `query_iceberg_scan_planner` | metadata / master，默认 metadata 路径 | 选择扫描准备位置；master 路径需要 Avro 扩展。独立 Master 需 `--master-metadata-endpoint`，standalone 自带元数据服务且拒绝外部端点 |
| `--extensions` | `master_extension_directory` | .deps/duckdb_extensions | 固定 DuckDB 扩展目录 |

## Master 查询规划

<a id="single-table-fragments"></a>
### 默认单表片段规划

[Master](../../modules/application/src/cluster.cpp) 对普通读和只规划 EXPLAIN 默认优先使用单表片段，与调用客户端无关。升级时从启动命令中删除 `--query-single-table-fragments-enabled` 及其值。该参数已移除，继续传入 `on` 或 `off` 都会导致启动失败。

当前只接纳一个固定来源上的直接列投影。过滤条件可使用比较、判空及 AND、OR 组合，表达式中的列和常量必须在[准入范围](../../modules/query/native_planning/src/query/fragment_read.cpp)内。例如 `amount` 为 BIGINT 时，`WHERE amount = 4` 可由 DuckDB 将 INTEGER 字面量无损拓宽后走片段。`WHERE CAST(amount AS INTEGER) = 4` 转换的是列，走标准规划。其他字面量按[绑定规则](../development/develop-execute.md#typed-admission)检查。输出声明为非空时必须核对输入可空性，使用 Parquet 字段映射时还需要独立非空证明。

资格检查要求已有快照，保留过滤下推和列裁剪规则。共享规划宿主、待处理的文件选择器、排序、LIMIT、分组、Join 或 CTE 继续标准规划。单表投影已接纳且优化后扫描被空结果替代时，仍走片段路径，直接交付[零任务结果](../development/develop-execute.md#empty-projection)。命中时保留既有行组切分和小文件合并策略，跳过标准链的读计划配方查找和登记。错误不会触发另一条链重试。

用 [EXPLAIN](protocols/frontend-master.md#planning-only-explain) 查看当前计划，按请求编号在[查询历史](runtime-observability.md)中核对实际选择。范围与恢复验证见 [EXEC-11](../development/develop-execute.md#exec-11)。

### 其他规划设置

高级配置，作用于后续编译。可选开关不得关闭必要准备或安全校验。各规则的实际控制范围与证据见[查询参数评估与验收](query-parameters.md)。行为见[优化开关](../guides/deployment/cluster.md#优化开关使用手册)和[优化器合同](optimizer-framework.md)。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `--join-strategy` | `query_join_strategy` | auto / shuffle / broadcast-right；默认 auto | Join 初始策略，仅可指定一次 |
| `--exchange-reuse` | `query_exchange_reuse_enabled` | on/off；默认 on | 查询内 Exchange 复用 |
| `--reuse-hash-partitioning` | `query_hash_partition_reuse_enabled` | on/off；默认 on | 利用已证明的分区 |
| `--state-aggregates` | `query_state_aggregates_enabled` | on/off；默认 on | 合格聚合的 Partial/Merge/Final |
| `--auto-broadcast` | `query_auto_broadcast_enabled` | on/off；默认 on | 初始自动广播候选 |
| `--auto-broadcast-threshold-bytes` | `query_broadcast_threshold_bytes` | 10485760；有符号 64 位整数，负值关闭候选 | 初始自动广播允许非负估算值等于阈值，AQE 独立设置 |
| `--non-equi-broadcast-max-rows` | `query_non_equi_broadcast_max_rows` | 10000；0 至 18446744073709551615 | 非等值 Inner/Cross 自动广播要求行数已知且不超过上限，0 只允许已知零行 |
| `--native-optimizer-rule` | `query_optimizer_rule` | NAME=on/off，可重复；未指定沿当前规则默认策略 | 逐规则覆盖，当前八项默认开启 |
| 无旧名 | `query_cbo_enabled` | on/off，默认 on | 允许 Catalyst 基于成本估算计划统计，见[开关组合与跟踪](../guides/deployment/cluster.md#cbo-controls) |
| 无旧名 | `query_cbo_join_reorder_enabled` | on/off，默认 on | 允许成本 Join 重排，依赖 CBO 和 `join-order` |
| `--aqe` | `query_aqe_enabled` | on/off；默认 on | AQE 总开关 |
| `--aqe-rule` | `query_aqe_rule` | NAME=on/off，可重复；三项均默认 on | AQE 子规则 |
| `--iceberg-partition-pruning` | `query_iceberg_partition_pruning_enabled` | on/off；默认 on | Master 扫描总开关，关闭会跳过静态值域和动态文件选择器 |
| `--iceberg-join-partition-pruning` | `query_iceberg_join_partition_pruning_enabled` | on/off；默认 on | 总开关开启时控制 Join 等值传播及动态文件选择器。单独关闭仍保留直接过滤 |

以下[固定扫描](scan-planning.md#数据流与接口)参数仅在 Master 启动时设置，按次传入查询规划。两个字节值均为无符号 64 位十进制整数，不带单位后缀。受管表按清单大小合并整文件。默认开启切分时，超过目标的本地文件可能产生额外页脚读取和更多扫描任务，见[受管本地文件切分](scan-planning.md#managed-row-groups)。

| Master 参数 | 默认值 | 作用 |
|---|---|---|
| `--query-source-row-group-splitting-enabled` | on | on/off。按完整 Parquet 行组切分，缺少可靠范围时保留整文件。关闭时跳过受管页脚采集 |
| `--query-source-small-file-packing-enabled` | on | on/off。只合并大小已知且没有行范围的整文件，包括清单提供完整大小的受管 Iceberg 文件。独立于 NDV 开关 |
| `--query-source-partition-bytes` | 134217728 | 必须大于零。行组切分目标与小文件合并目标上限 |
| `--query-source-file-open-cost-bytes` | 4194304 | 可为零。仅在合并小文件时计入每个文件的打开成本 |

Master 直启参数 `--query-dpp-reuse-broadcast-only on|off` 对应 Spark 的 `spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly`，默认 `on`。使用 `off` 并关闭 Exchange 复用时，启用 AQE 和 Master 管理的 Iceberg 分区裁剪的查询可进入独立 DPP 的规划门禁。独立准备还需要两个 Iceberg 裁剪开关均开启、固定快照与分区字段匹配且预计节省量大于准备开销。启用跟踪后，`iceberg_pruning_policy` 记录两个开关和提取值域的来源数量，`dynamic_pruning_policy` 记录广播复用限制、交换复用、统计策略及可用文件选择器数量。是否实际发布键由 `independent_dpp_keys_published` 确认。见[裁剪对照](query-parameters.md#prune-check)。见 [DPP 生产消费者](spark-aqe.md#dpp-与缓存-querystage-的生产消费者)。

`--query-optimizer-rule` 当前接受以下 8 个名称；默认和关闭后的行为由[优化开关手册](../guides/deployment/cluster.md#优化开关使用手册)维护，注册见 [optimizer.cpp](../../modules/query/native_fragment/src/optimizer.cpp)。

```text
filter-pushdown  unused-columns  join-order
runtime-filter  distributed-topn  window-group-limit  merge-count-branches  merge-cte-aggregates
```

`--query-aqe-rule` 当前仅接受 `coalesce`、`broadcast`、`skew`；注册见 [adaptive_options.hpp](../../modules/query/compilation/include/lemo/compilation/adaptive_options.hpp)。

## Master 任务与结果

高级启动配置。Task 接纳期限从等待接纳计算，执行期限从确认提交后计算。开启跟踪时，首次创建调度器的 events.log 中可查 `scheduling_policy`。消费者租约属于结果生命周期，独立于 SQL statement_timeout。来源：[NetworkOptions](../../modules/query/runtime/master/include/lemo/master/scheduling.hpp)、[消费选项](../../modules/query/runtime/master/include/lemo/master/query_service.hpp)。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `--task-timeout-ms` | `task_execution_timeout_ms` | 60000；0..3600000；0 关闭固定期限 | Task 执行期限。远端结果[首次保留与每次读取](query-parameters.md#scheduler-check)的 RPC 期限固定为 60000 ms，不随此值变化 |
| `--admission-timeout-ms` | `task_admission_timeout_ms` | 60000；0..3600000；0 关闭固定期限 | Task 容量等待期限 |
| `--member-lease-ms` | `master_worker_lease_ms` | 60000；500..3600000 | Worker 成员有效期 |
| `--consumer-lease-ms` | `query_result_consumer_lease_ms` | 30000；2000..3600000 | 查询结果消费者租约 |
| `--task-definition-reuse` | `task_definition_reuse_enabled` | on/off；默认 on | 计算定义复用，缺能力仍走原路径 |
| `--task-result-metadata` | `task_result_metadata_enabled` | on/off；默认 on | 成功元信息一次性交接 |
| `--broadcast-metadata-reuse` | `task_broadcast_metadata_reuse_enabled` | on/off；默认 on | Broadcast 输入元信息复用，依赖定义复用/节点能力 |
| `--result-retain-concurrency` | `query_result_retain_concurrency` | 4；1..4 | 远端结果发布前的保留与续租窗口，同一所有者串行 |

## Master 自动 NDV 采集

[常驻 Master](../../modules/application/src/cluster.cpp) 的启动参数。后台采集和规划观测可独立开关，均需要 Metadata 模式。采集还需要状态聚合。只处理已授权的受管表，详见 [N06](optimizer-statistics.md#ndv-maintenance) 和 [N07](optimizer-statistics.md#ndv-observation)。[N08 单键分组文件统计](optimizer-statistics.md#ndv-files)沿用相同开关和扫描预算。首次采集整表和单文件会分别扣费。[N10 装箱任务](optimizer-statistics.md#ndv-packed) 的文件状态缺失时，按相同预算补采。

| 参数 | 默认值 | 范围和行为 |
|---|---|---|
| `--master-ndv-observation-enabled` | off | on/off。规划时按本次读取查询已有近似统计并记录日志，不触发采集。独立的 [CBO 连接键估计](optimizer-statistics.md#cbo-join-key-counts) 不依赖此开关 |
| `--master-auto-ndv-enabled` | off | on/off。关闭时不安装观察回调，不创建采集线程 |
| `--master-auto-ndv-max-rows` | 1000000 | 1..UINT64_MAX，每个窗口允许扫描的总行数 |
| `--master-auto-ndv-max-files` | 128 | 1..UINT64_MAX，按文件出现次数累计 |
| `--master-auto-ndv-window-ms` | 60000 | 1..86400000，固定计费窗口，单位毫秒 |
| `--master-auto-ndv-queue-capacity` | 128 | 1..4096，含执行中的列需求，队满丢弃新需求 |
| `--master-auto-ndv-retry-delay-ms` | 5000 | 1..86400000，无资源时重新检查的间隔，也是失败退避的基数 |

两种维护共享 `--master-auto-rewrite-resource-percent`。默认 10%，按存活 Worker 的总槽位乘比例向下取整。少于 10 个槽位时默认没有维护额度。关闭文件整理仍可单独启用 NDV。设置比例为 0 会让两种维护都等待。

## Master 自动文件整理

高级启动配置；Metadata 模式下自动发现候选。资源比例按现有调度合同计算，不改变表提交权威。来源：[AutoRewriteConfig](../../modules/application/src/cluster.cpp)、[改写限制](../../modules/catalog/metastore/include/lemo/catalog/metadata_client.hpp)。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `--auto-rewrite-enabled` | `master_auto_rewrite_enabled` | on/off；默认 on | 自动文件整理开关 |
| `--auto-rewrite-mode` | `master_auto_rewrite_mode` | independent/embedded；默认 independent | 同机独立进程选表或 Master 内嵌选表 |
| `--auto-rewrite` | `master_auto_rewrite_target` | 未指定；SOURCE,PRINCIPAL，仅一次 | 显式目标；旧 SOURCE,PARTITION,PRINCIPAL 形式仍解析 |
| `--auto-rewrite-resource-percent` | `master_auto_rewrite_resource_percent` | 10；0..100 | 维护资源比例，0 不分配维护额度 |
| `--auto-rewrite-target-bytes` | `master_auto_rewrite_target_bytes` | 67108864；4..67108864 | 目标文件字节数 |
| `--auto-rewrite-bytes-per-second` | `master_auto_rewrite_bytes_per_second` | 8388608；1..INT64_MAX | 维护速率预算 |
| `--auto-rewrite-min-files` | `master_auto_rewrite_min_files` | 4；2..32 | 最少候选文件数 |
| `--auto-rewrite-interval-ms` | `master_auto_rewrite_interval_ms` | 10000；1000..3600000 | 后台检查间隔 |

## Worker 成员设置

入口 `lemo worker`，启动生效；心跳实际节奏还受 Master 返回租约与抖动约束。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `--advertise-host` | `worker_advertise_host` | 监听 host | Worker 公布 host |
| `--heartbeat-ms` | `worker_heartbeat_interval_ms` | 10000；50..60000 | 心跳目标间隔 |

## Worker 资源

环境变量名称以[名称表](../../modules/foundation/common/include/lemo/common/parameter_names.h)为准。标为“沿用”的名称仍有效，只有明确列出的旧名已退役。线程、引擎内存和 spill 是整个 shared 实例预算；槽位是接纳并发。Linux 进程内存准入另有可见 cgroup 约束。已有在线配置的恢复优先关系见[资源管理](../guides/deployment/worker.md#资源策略与在线管理)。源码：[worker.cpp](../../modules/cluster/worker/src/worker.cpp)、[memory_admission.hpp](../../modules/cluster/worker/src/memory_admission.hpp)、[registration.cpp](../../modules/cluster/worker/src/registration.cpp)。

| 环境变量（沿用或迁移） | 规范语义名 | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `LEMO_WORKER_TASK_ACTIVITY_ENABLED`（无旧名） | `worker_task_activity_enabled` | 默认关闭，布尔 | Worker 首次执行片段时读取进程设置。未开启会话追踪时单独记录 [DuckDB 任务活动](../testing/benchmarking.md)，不启用 RPC 追踪 |
| 沿用 `LEMO_WORKER_RESOURCE_MODE` | `worker_resource_mode` | shared；其他模式拒绝 | 一个共享常驻实例 |
| 沿用 `LEMO_WORKER_SLOTS` | `worker_slots` | 2；1..64 | Task 接纳槽位 |
| `LEMO_WORKER_THREADS` → `LEMO_WORKER_ENGINE_THREADS` | `worker_engine_threads` | 4；1..INT32_MAX | DuckDB 实例线程预算 |
| `LEMO_WORKER_MEMORY_BYTES` → `LEMO_WORKER_ENGINE_MEMORY_BYTES` | `worker_engine_memory_bytes` | 512000000；1..INT64_MAX | DuckDB 实例内存预算，非 RSS 硬限制 |
| `LEMO_WORKER_MAX_TEMP_BYTES` → `LEMO_WORKER_ENGINE_MAX_TEMP_BYTES` | `worker_engine_max_temp_bytes` | 未设置保留内核默认；0..INT64_MAX | 仅限制 DuckDB 临时盘溢写，0 禁止该类溢写。[已编码输出](#worker-shuffle-与缓存)单独计费 |
| `LEMO_WORKER_PROCESS_PARTIAL` → `LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED` | `worker_engine_process_partial_enabled` | 默认关闭，布尔 | DuckDB 实例内分段调度，允许未完成的局部任务重新排队 |
| 沿用 `LEMO_WORKER_PROCESS_MEMORY_BYTES` | `worker_process_memory_bytes` | 未设置时取可见的 Linux cgroup 有限上限，显式值为 1..INT64_MAX | 两者都有时取较小值。两者都无时不启用 [RSS 准入保护](../design/worker.md#worker-process-memory-admission) |
| 沿用 `LEMO_WORKER_HEARTBEAT_MAX_FAILURES` | `worker_heartbeat_max_failures` | 60；1..100000 | 连续心跳失败阈值 |

在线管理使用以下位置参数，`PROCESS_PARTIAL` 取 0 或 1。

```text
lemo worker-resources ENDPOINT
lemo worker-resources ENDPOINT REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES PROCESS_PARTIAL
```

更新须提交完整目标配置和当前生效的 `REVISION`。[`REQUEST_ID`](../../modules/cluster/worker/src/resource_configuration.cpp) 为 1..80 字节，使用[字母、数字或连字符](../../modules/foundation/common/include/lemo/common/wire_text.hpp)。新请求使用新 ID。重试须保持原 ID、预期版本和目标配置不变。`SPILL_BYTES` 可为 `default`，显式 0 禁用引擎 spill。返回状态、排空、确认和重启恢复见[Worker 操作说明](../guides/deployment/worker.md#资源策略与在线管理)。

## Worker Shuffle 与缓存

启动前设置环境变量。Worker 在初始化时读取配置，批量拉取在首次创建读取执行器时固定。启用进程跟踪时，`shuffle_policy` 记录文件布局、本地借用、输入和广播预算，`shuffle_output_policy` 记录受管输出及其有效额度，`shuffle_fetch_policy` 记录批量拉取开关。实际写入的批次模式见 `shuffle_writer_timing.buffered`。来源：[server.cpp](../../modules/cluster/worker/src/server.cpp)、[worker.cpp](../../modules/cluster/worker/src/worker.cpp)、[定义缓存](../../modules/cluster/worker/src/task_definition_cache.hpp)。

| 旧名称（已退役）或无旧名的现行设置 | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `LEMO_SHUFFLE_STORAGE` | `worker_shuffle_storage_mode` | direct / consolidated；默认 direct | 文件输出路径的多桶物理布局。受管输出默认开启，设输出内存为 0 后可对比布局 |
| `LEMO_SHUFFLE_LOCAL_READ` | `worker_shuffle_local_read_enabled` | 默认开启，布尔 | 同 Worker 本地借用，关闭后通过传输层读取 |
| `LEMO_SHUFFLE_BATCH_FETCH` | `worker_shuffle_batch_fetch_enabled` | 默认开启，布尔 | 合格的相邻小块成对拉取，关闭后单块请求 |
| `LEMO_SHUFFLE_MEMORY_BYTES` | `worker_shuffle_input_memory_bytes` | 268435456；0..INT64_MAX | 远端输入内存层上限；0 关闭内存层 |
| `LEMO_SHUFFLE_STAGING_BYTES` | `worker_shuffle_input_staging_bytes` | 8589934592；1..INT64_MAX | 输入磁盘暂存预算 |
| `LEMO_SHUFFLE_OUTPUT_MEMORY_BYTES` | `worker_shuffle_output_memory_bytes` | 536870912；0..INT64_MAX | 已编码输出页的独立存储额度。0 关闭受管输出并使用文件路径 |
| `LEMO_SHUFFLE_OUTPUT_DISK_BYTES` | `worker_shuffle_output_disk_bytes` | 8589934592；0..INT64_MAX | 启用受管输出时的磁盘预算；实验路径另有要求 |
| `LEMO_BROADCAST_CACHE_BYTES` | `worker_broadcast_cache_bytes` | 268435456；0..INT64_MAX | 接收端广播缓存的磁盘额度。0 关闭磁盘驻留，本地借用和输入内存仍独立可用 |
| `LEMO_TASK_DEFINITION_CACHE_BYTES` | `worker_definition_cache_bytes` | 67108864；0..17179869184 | 定义缓存总额；总额/单 Query 任一为 0 关闭 |
| `LEMO_TASK_DEFINITION_QUERY_BYTES` | `worker_definition_cache_per_query_bytes` | 33554432；0..17179869184 | 单 Query 定义缓存额度 |
| `LEMO_BROADCAST_METADATA_CACHE_BYTES` | `worker_broadcast_metadata_cache_bytes` | 67108864；0..17179869184 | Broadcast 元信息缓存总额 |
| `LEMO_BROADCAST_METADATA_QUERY_BYTES` | `worker_broadcast_metadata_cache_per_query_bytes` | 33554432；0..17179869184 | 单 Query Broadcast 元信息额度 |
| `LEMO_REPLAY_SHARED_BYTES` | `worker_replay_cache_bytes` | 67108864；0..17179869184 | 重放定义缓存总额 |
| `LEMO_REPLAY_QUERY_BYTES` | `worker_replay_cache_per_query_bytes` | 33554432；0..17179869184 | 单 Query 重放定义额度 |
| `LEMO_WORKER_DISK_CACHE_BYTES`（无旧名） | `worker_disk_cache_bytes` | 1073741824，0..INT64_MAX | Worker 启动时读取的 DISK_ONLY 表缓存总预留额度。0 拒绝新登记，不改变 Shuffle 或引擎 spill 预算 |

[表缓存控制器](../../modules/cluster/worker/src/disk_cache_control.cpp)按登记请求的字节数预留容量。每个 Worker 最多同时保留 64 项登记，每项 1..4096 个分区。该预算不通过 `worker-resources` 调整。

## Master、RPC 与诊断环境设置

高级或诊断环境设置；具体读取时点由源码约束，不统一承诺热更新。HDFS 结果归档保留与消费租约、控制台文件保留是三个不同设置。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| 无旧名 | `master_read_plan_reuse_enabled` | 默认开启，布尔 | Master 创建 scoped compiler 时读取 `LEMO_MASTER_READ_PLAN_REUSE_ENABLED`，控制[单阶段只读定义复用](spark-aqe.md#bound-native-result)。与 PG 会话的 `lemo.query_plan_reuse` 独立 |
| `LEMO_MASTER_BROADCAST_DESCRIPTION_BYTES` | `master_broadcast_description_bytes` | 67108864；0..17179869184 | Master 广播输入描述总预算 |
| `LEMO_MASTER_BROADCAST_DESCRIPTION_QUERY_BYTES` | `master_broadcast_description_per_query_bytes` | 33554432；0..17179869184 | 单 Query 广播描述预算 |
| `LEMO_RESULT_RETENTION_MS` | `query_result_archive_retention_ms` | 28800000；100..604800000 | HDFS 成功结果归档期限；适用的结果交付方式见[结果存储合同](../design/master.md#result-storage-modes) |
| `LEMO_RPC_CHANNEL_CACHE_CAPACITY` | `rpc_channel_cache_capacity` | 128；1..131072 | 未被对端持有者固定的临时 channel 缓存容量；持有和在途引用见[通信契约](protocols/transport.md#客户端生命周期与超时) |
| `LEMO_PG_RPC_TIMEOUT_MS` | `frontend_pg_rpc_timeout_ms` | 500；1..3600000；空值同默认 | PG–Master RPC 期限 |
| `LEMO_QUERY_TRACE` | `query_trace_enabled` | 默认关闭，布尔 | 查询/RPC 诊断，不改变执行/重试权威 |
| `LEMO_AQE_TELEMETRY_DIR` | `master_result_diagnostics_directory` | 未设置 | 远端结果诊断输出目录（当前写 result-remote.txt） |
| `LEMO_GRPC_PYTHON` | `rpc_python_module_directory` | 按环境定位；发行启动器设置 generated | Python 生成协议模块路径，集成项 |
| `LEMO_HUDI_BRIDGE` | `storage_hudi_bridge_path` | 构建提供的路径 | Hudi bridge 入口，集成项 |

读取依据：[Master 查询服务](../../modules/query/runtime/master/src/query/query_service.cpp)、[广播描述预算](../../modules/query/runtime/master/src/query/broadcast_description.hpp)、[RPC 缓存](../../modules/foundation/transport/src/rpc_pool.cpp)、[PG gateway](../../modules/frontend/postgres/src/pg_gateway.cpp)、[C trace helper](../../modules/foundation/common/include/lemo/common/query_trace.h)。trace 和遥测有采集成本；诊断文件不成为执行/恢复状态权威。

## 存储设置

高级环境配置；master、Worker 与 metadata 按各自实际消费者设置。Catalog、Master 和 Worker 必须配置一致的远端仓库。S3/HDFS 权限与连接细节见[S3](../guides/storage/s3.md)、[HDFS](../guides/storage/hdfs.md)。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `LEMO_RESULT_ROOT` | `storage_result_root_uri` | 默认使用远端 warehouse URI 追加 `-query-results`，可指定独立的 s3:// 或 hdfs:// 前缀 | [远端结果根](../guides/deployment/cluster.md#远端结果存储) |
| `LEMO_S3_ENDPOINT` | `storage_s3_endpoint` | 未设置 | 自定义 S3 endpoint |
| `LEMO_S3_USE_SSL` | `storage_s3_ssl_enabled` | true/false；默认 true | S3 SSL |
| `LEMO_S3_URL_STYLE` | `storage_s3_url_style` | vhost / path；默认 vhost | S3 寻址方式 |
| `LEMO_S3_CONDITIONAL_DELETE` | `storage_s3_conditional_delete_supported` | 未设置按 endpoint 判断；自定义 endpoint 需 true | 条件删除能力声明，不是跳过安全校验的开关 |
| `LEMO_HDFS_ENDPOINT` | `storage_hdfs_web_endpoint` | 未设置；按所选后端要求提供 | WebHDFS endpoint |
| `LEMO_HDFS_RPC_ENDPOINT` | `storage_hdfs_rpc_endpoint` | 未设置；原生后端要求提供 | NameNode RPC endpoint |
| `LEMO_HDFS_AUTHORITY` | `storage_hdfs_authority` | 未设置；使用 HDFS 时要求匹配 URI | HDFS 命名空间 |
| `LEMO_HDFS_USER` | `storage_hdfs_user` | 未设置 | HDFS 用户 |
| `LEMO_HDFS_READ_BACKEND` | `storage_hdfs_read_backend` | libhdfspp / webhdfs；未设置/空值为 libhdfspp | 读取后端 |
| `LEMO_HDFS_RESULT_WRITE` | `storage_hdfs_result_write_backend` | native / webhdfs；未设置时按 Worker 的构建能力选择 | HDFS 查询结果写出后端；显式 native 要求制品具备原生写入能力 |
| `LEMO_HDFS_TABLE_WRITE` | `storage_hdfs_table_write_backend` | 未设置按表形状选择；native 可显式选择 | 表写入后端；不扩大已支持的表形状 |

外部标准变量保持原名：`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、可选 `AWS_SESSION_TOKEN`、`AWS_REGION`（未设置时 `us-east-1`）、`HADOOP_CONF_DIR`；认证值不写入文档、示例或源码。其生效方式属于各 SDK/连接器，不追加 Lemo 前缀。

## Metadata 环境设置

高级/诊断设置。warehouse 与既有目录绑定，不可通过改环境变量静默迁移已有表。来源：[warehouse.cpp](../../modules/catalog/transaction/src/iceberg/warehouse.cpp)、[service.cpp](../../modules/catalog/transaction/src/iceberg/service.cpp)、[validated_files.cpp](../../modules/catalog/transaction/src/iceberg/validated_files.cpp)。

| 旧名称（已退役）或无旧名的现行设置 | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `LEMO_METADATA_WAREHOUSE` | `metadata_warehouse_uri` | 初始化和启动时均须设置相同的 `hdfs://` 或 `s3://` URI，与 `data/warehouse.txt` 一致 | warehouse 位置；已有目录与配置须一致 |
| `LEMO_METADATA_ICEBERG_REST_ENDPOINT`（无旧名） | `metadata_iceberg_rest_endpoint` | 使用 `iceberg-rest` 时必填 | [REST 服务根地址](../guides/tables/external-catalog.md#rest-与固定发布)，由 metastore 追加 `/v1` |
| `LEMO_METADATA_ICEBERG_REST_TOKEN_FILE`（无旧名） | `metadata_iceberg_rest_token_file` | 可选文件路径 | [REST 读取器](../../modules/catalog/metastore/src/iceberg/rest_reader.hpp)使用首行作为 Bearer token，要求非空且不超过 16384 字节 |
| `LEMO_METADATA_HDFS_LEASE_CLIENT` | `metadata_hdfs_lease_client_path` | 未设置 | 维护用 Hadoop hdfs 可执行文件绝对路径；需 RPC 地址 |
| `LEMO_METADATA_IO_REUSE` | `metadata_io_reuse_enabled` | 未设置开启，布尔 | 操作内元信息读取复用 |
| `LEMO_METADATA_VALIDATION_REUSE` | `metadata_validation_reuse_enabled` | 远端场景未设置开启，布尔 | 固定文件验证结果复用 |
| `LEMO_METADATA_PARALLEL_VALIDATION` | `metadata_parallel_validation_enabled` | 多文件未设置开启，布尔 | 多文件并行验证 |
| `LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT` | `metadata_manifest_rewrite_min_count` | 100；0 或至少 2 | manifest 整理候选阈值；0 停止新候选触发，不撤销已有维护状态 |
| `LEMO_METADATA_IO_TRACE` | `metadata_io_trace_enabled` | 默认关闭，布尔 | [元信息 I/O 诊断](../../modules/catalog/transaction/src/iceberg/service_algorithms.hpp)。`false`、`off` 和 `0` 均关闭，空字符串无效 |

## Shuffle 实验设置

实验环境项；默认不进入这两条原生路径。源码：[fragment_execution.cpp](../../modules/cluster/worker/src/fragment_execution.cpp)、[output_writer.cpp](../../modules/engine/executor/src/output_writer.cpp)。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `LEMO_NATIVE_SHUFFLE_COPY` | `worker_shuffle_native_copy_enabled` | 默认关闭，布尔 | 适用的 Hash/sparse 单结果 COPY 路径 |
| `LEMO_NATIVE_SHUFFLE_STORAGE` | `worker_shuffle_native_storage_enabled` | 默认关闭，布尔 | 适用的原生 DuckDB 文件路径 |
| `LEMO_SHUFFLE_PARQUET_EXPERIMENT` | `worker_shuffle_parquet_experiment` | baseline / no-bloom / no-dictionary / no-statistics；默认 baseline | Parquet 编码对照；非 baseline 要求 query trace |

两个开关均按[环境布尔值](../../modules/foundation/common/include/lemo/common/environment_lookup.h)读取，接受 `true/false`、`on/off` 和 `1/0`。符合布局条件时须显式设置 `LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES=9223372036854775807`。适用范围和协议要求见[实验写出路径](../design/execution/shuffle.md#native-shuffle-writers)。首次部署保留默认关闭。

## PG 会话参数

PG、CLI 与 Master 共用[查询分区数定义](../../modules/foundation/common/include/lemo/common/query_partitions.h)。迁移时将原先超过 4096 的值调整至有效范围。该限制不改变表分区数和导入文件数量上限。

当前注册 12 个 `lemo.*` GUC。可写项按 PG 权限/事务机制应用；标为状态的项不可经普通 SET 修改。源码：[resident.c](../../modules/frontend/postgres/src/pg/resident.c)、[ddl.c](../../modules/frontend/postgres/src/pg/ddl.c)。规范 GUC 加 `lemo.` 前缀；左侧旧名已移除。

| 旧名称（已移除） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `lemo.master_endpoint` | `frontend_pg_master_endpoint` | 空；PGC_SUSET | 可信 Master 地址，由管理角色设置 |
| `lemo.partitions` | `query_partitions` | 2；1..4096；PGC_USERSET | 业务查询分区数 |
| 无 | `query_plan_reuse` | 布尔，默认 on，PGC_USERSET | 当前会话后续单条 SELECT 可使用[会话计划复用](../design/frontend.md#简单查询的会话计划复用)。SET 为 off 时停止查找和新增，已有 Portal 不受影响。无别名。 |
| `lemo.batch_rows` | `query_result_batch_rows` | 256；1..1024；PGC_USERSET | 结果 wire 批次最大行数，非 DuckDB chunk 大小 |
| — | `console_result_retention_ms` | 0；0..604800000；PGC_SUSET | 控制台在 EOF 后申请保留结果的毫秒数，0 使用普通 PG 释放流程 |
| `lemo.batch_bytes` | `query_result_batch_bytes` | 262144；256..1048576；PGC_USERSET | 结果 wire 批次最大编码字节数 |
| `lemo.write_operation` | `query_write_operation_id` | NULL；PGC_USERSET；32 位小写十六进制 | 客户端管理写操作 ID |
| `lemo.last_query_id` | `session_last_query_id` | 空；PGC_INTERNAL；状态 | 最近确认的 Master Query ID |
| `lemo.last_write_operation` | `session_last_write_operation` | 空；PGC_INTERNAL；状态 | 最近写操作身份 |
| `lemo.last_ddl_operation` | `session_last_ddl_operation` | 空；PGC_INTERNAL；状态 | 最近 DDL 操作 |
| `lemo.ddl_database` | `frontend_pg_ddl_database` | postgres；PGC_POSTMASTER | 受管映射数据库 |
| `lemo.ddl_role` | `frontend_pg_ddl_role` | 空；PGC_POSTMASTER | DDL 恢复角色 |
| `lemo.ddl_library` | `frontend_pg_ddl_library_path` | ../modules/lemo_pg.so；PGC_POSTMASTER | DDL 后台模块路径 |

会话诊断还保留独立的历史入口 `trace`（布尔、默认 off、PGC_USERSET），通过 `SET trace = on/off` 控制后续查询的 trace；SET LOCAL、RESET 和事务回滚由同一个原生 GUC 栈处理。会话决定经 RPC 上下文传递，并在作用域退出时恢复线程原值；无作用域决定时才读取进程级 `LEMO_QUERY_TRACE_ENABLED` 及其兼容名。它不修改查询结果和调度权威。相关行为见[运行日志与诊断事件](runtime-observability.md)。

## frontend 管理

`lemo frontend pg` 调用 [pg_frontend.py](../../modules/frontend/postgres/runtime/pg_frontend.py)。ROOT 是必填位置参数。init 创建部署配置；后续 start/bootstrap/status/stop/bind 读取该部署，修改初始化选项不自动更新已有 PG 数据目录。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| `--deps` | `frontend_pg_dependency_directory` | init；按发行目录 pg 或 .deps/pg-portal 选择 | 固定 PG 安装与 provenance |
| `--module` | `frontend_pg_module_path` | init；发行 lib/lemo_pg.so 或 build/test-runner/lemo_pg.so | 初始化复制的模块路径 |
| `--master` | `frontend_pg_master_endpoint` | init 必填 | PG 连接的 Master |
| `--port` | `frontend_pg_port` | init 默认 55432；1..65535 | PG 端口 |
| `--listen` | `frontend_pg_listen_address` | init 默认 127.0.0.1 | PG TCP 监听地址 |
| `--socket-dir` | `frontend_pg_socket_directory` | 默认使用实例下的 `tmp/socket` | Unix socket 目录 |
| `--allow-host` | `frontend_pg_allowed_host_network` | init 默认空，可重复；CIDR/samehost/samenet | 额外 SCRAM 客户端网络 |
| `--user` | `frontend_pg_user` | init 默认 OS 用户名 | PG 数据库角色，不切换 OS 用户 |
| `--password-file` | `frontend_pg_password_file` | init 必填；其他管理子命令可选 | 单行密码文件；凭据不写入参数清单 |
| `--auth-local` | `frontend_pg_local_auth_method` | init 默认 scram-sha-256；另有 trust/peer | 本地认证方式 |
| `--schema` | `frontend_pg_binding_schema` | bind 默认 business | Foreign Table 所在 Schema |
| `--relation` | `frontend_pg_binding_relation` | bind 必填 | Foreign Table 名 |
| `--source` | `frontend_pg_binding_source` | bind 必填 | Master 来源名 |

`start/bootstrap/stop/status/bind` 均注册 `--frontend-pg-password-file`，实际是否读取由命令操作决定。PG/libpq 自带的 `PGPASSFILE`、`.pgpass` 等认证方式保持原语义；`statement_timeout`、`port`、`listen_addresses` 等 PG 原生参数由 PostgreSQL 管理，不重命名为 Lemo 参数。

## Console

入口 `modules/application/console/server.py`；启动固定。源码：[server.py](../../modules/application/console/server.py)；生命周期见[控制台指南](../guides/deployment/console.md)。

| 旧名称（已退役，迁移对照） | 规范语义名（已接入） | 当前默认值／范围 | 含义 |
|---|---|---|---|
| 无 | `console_duckdb_endpoints` | 未设置 | `--console-duckdb-endpoints`，逗号分隔的 1–16 个前端地址，与 PG 目录互斥 |
| 无 | `console_duckdb_namespace` | 未设置 | `--console-duckdb-namespace`，用于浏览受管表的 `schema=catalog.namespace` 映射，需配置前端及元信息地址 |
| `--frontend-dir` | `console_frontend_directory` | 未设置 | 实验性 PG 目录 |
| `--master` | `console_master_endpoint` | 默认从 frontend 读取。未指定 frontend 目录或传入部署信息文件时必填 | 观测的 Master，需与 frontend 一致 |
| `--catalog` | `console_metadata_endpoint` | 未设置 | Metadata RPC 地址；不是 Master 的旧 Catalog 接口 |
| `--deployment-info` | `console_deployment_info_file` | 未设置 | 部署状态文件。指定后延迟加载前端，跳过逐个 Worker 的 PID 探测 |
| `--port` | `console_port` | 18765 | HTTP 端口 |
| `--ready-file` | `console_ready_file` | 未设置 | 就绪标记路径 |
| `--workspace-root` | `console_workspace_directory` | runs/console | 自有会话工作区 |
| `--result-retention-seconds` | `console_result_retention_ms` | 3600000，正数，最多 604800000 毫秒 | 控制台记录与结果保留时长 |
| `--cleanup-interval-seconds` | `console_cleanup_interval_ms` | 300000，有限正数，毫秒 | 控制台后台清理间隔 |

## 实例文件与部署描述

各角色 `.conf` 均为 JSON；下表右侧是部署器生成的规范字段，左侧为已退役拼写；启动器只接受右侧字段。文件路径和角色本身也是作用域的一部分，查询状态/启动快照不能作为可写配置。

| 文件 | 旧字段 → 当前字段 |
|---|---|
| master.conf | `listen → master_listen_endpoint`；`advertise_host → master_advertise_host`；`state_directory → master_state_directory`；`frontend_roles → master_frontend_roles`；`metadata → master_metadata_endpoint`；`managed_namespaces → master_managed_namespaces` |
| worker.conf | `master → worker_master_endpoint`；`listen → worker_listen_endpoint`；`advertise_host → worker_advertise_host`；`state_directory → worker_state_directory`；`slots → worker_slots`；`threads → worker_engine_threads`；`memory_bytes → worker_engine_memory_bytes` |
| duckdb-frontend.conf | `listen → frontend_duckdb_listen_endpoint`，`state_directory → frontend_duckdb_state_directory`，`master → frontend_duckdb_master_endpoint`，`role → frontend_duckdb_role`。可选 `sources → frontend_duckdb_sources`（数组），`managed_schema → frontend_duckdb_managed_schema`，`partitions → query_partitions` |
| metadata.conf | `listen → metadata_listen_endpoint`；`state_directory → metadata_state_directory` |
| console.conf | `master → console_master_endpoint`；`metadata → console_metadata_endpoint`；`frontend_directory → console_frontend_directory`；`port → console_port`；`workspace_directory → console_workspace_directory`；`deployment_info → console_deployment_info_file`；`result_retention_seconds → console_result_retention_ms`；`cleanup_interval_seconds → console_cleanup_interval_ms` |

Master/Worker 的可选 `options` 和 `environment` 是入口映射容器，保留原名；其中仅可使用规范 CLI/环境名称。Metadata 的 `environment` 允许仓库 URI、Iceberg REST 地址与令牌文件路径、HDFS/S3 存储设置和 `AWS_REGION`。DuckDB Frontend 与 Console 没有这两种覆盖入口。部署描述中的 `storage_environment` 只允许[部署器列出的 HDFS、仓库与结果字段](../guides/deployment/script.md#每次部署的信息放在哪里)。

`start_role.py ROLE --instance-dir ROOT` 省略实例目录时使用当前目录。单角色读取 `conf/<role>.conf`，向 `tmp/<role>.startup.json` 发布启动快照，只包含角色字段，不含 `options` 和 `environment`。`common` 从父目录下的 `master/conf/master.conf` 和 `metadata/conf/metadata.conf` 分别读取配置，两者的元信息端点必须一致。

首次创建 Catalog 使用 `lemo-metadata init ROOT`，或使用 `start_role.py metadata --instance-dir ROOT --initialize-catalog` 读取角色配置，在 `metadata_state_directory` 初始化后退出。普通启动不补建数据库，详见[新部署与换盘](../guides/deployment/script.md#新部署与换盘)。

`master_shared_tables`／`shared_tables` 配置字段及直接文件 CLI 已删除，旧输入明确拒绝；表初始化使用标准 metastore 创建/导入，状态见[元信息设计](../design/metadata.md#部署模式与同一实现)。部署生成的字段无独立引擎默认值，以生成配置为准；不要把配置模板中的示例资源值当作默认值。

整套部署字段仍由[部署脚本指南](../guides/deployment/script.md)和[cluster.json 模板](../../examples/deployment/cluster.json)维护：`version/name/root/control/uid/pg_user`，服务端口、`duckdb_frontend` 的副本列表和受管 schema、`catalog_endpoint`、`pg_client_networks`、控制节点预算，`managed_namespaces`、`storage_environment`（部署描述 version 2，旧 `tables` 文件注册已移除），以及 `nodes[].host/ssh_user/image/cpus/threads/slots/memory_bytes/container_memory_bytes`。这些是部署描述，暂不按引擎参数重命名。模板是示例，实际允许值以 [load_config](../../modules/application/deployment/deploy_cluster.py) 校验为准。

## 提交、维护与部署工具

| 当前命令/入口 | 当前选项 | 目标处理 |
|---|---|---|
| cluster-submit / cluster-sql | `--query-native-plan-file FILE`、`--query-principal ROLE`、`--query_partitions N`（默认 2，1..4096） | 旧 `--native-query`、`--principal`、`--partitions` 已拒绝；`cluster-sql` 还要求一个新的结果目录 |
| cluster-rewrite-files | `--preview FILE` 或 `--partition BIGINT` | 操作模式/分区选择，保留原名；不混为调优配置 |
| deploy_cluster.py prepare | `--source`、`--build`、`--pg-deps`、`--duckdb-root`、`--build-jobs`（默认 4）、`--grpc-prefix`、`--metadata-dependency-cache`、`--metadata-compiler`、`--cache-from` | 构建/打包工具输入，保留原名与原 required 规则 |
| deploy_cluster.py pack | `--source`、`--build`、`--pg-deps`、`--duckdb-root`、`--output`、`--without-metadata` | 制品操作选项，保留原名 |
| deploy_cluster.py plan / preflight | `--config` | 部署配置输入，保留原名 |
| deploy_cluster.py stage / runtime / initialize / start / bind / status / verify / deploy | `--config`、`--bundle` | 部署动作输入，保留原名 |

管理 CLI 的其他端点、表名、operation ID、文件路径等位置参数按各自命令说明使用，不把业务输入列为可调设置。测试私有 `_node` 协议和开发 `prepare_dev.py/run_tests.py` 参数见各自 owner；本页不把它们发布为产品调优 API。

## 维护与核对

新增或修改参数时，同一改动更新当前名称、目标/别名状态、用途、类型、单位、默认值、合法范围/特殊值、实际入口、生效范围/时点、权限和兼容冲突行为。类型由表中的枚举/范围及语义确定：目录/URI/身份是字符串，预算和次数是十进制整数，Console 保留时长和清理间隔使用有限正数毫秒；不得据后缀推断当前解析器支持单位字符串。

当前入口事实以源码为准：Master/Worker CLI 在 [cluster.cpp](../../modules/application/src/cluster.cpp)，实例字段在 [start_role.py](../../modules/application/runtime/start_role.py)，PG 在 [resident.c](../../modules/frontend/postgres/src/pg/resident.c)/[ddl.c](../../modules/frontend/postgres/src/pg/ddl.c)，环境兼容在 [environment.hpp](../../modules/foundation/common/include/lemo/common/environment.hpp)。具体机制和限制继续链接其 owner；映射唯一来源为 [parameter_names.json](../../modules/application/runtime/parameter_names.json)，C/C++ 头由 [parameter_names.py](../../modules/application/runtime/parameter_names.py) 生成，身份测试检查两者一致。本文是当前接口参考和迁移说明，不是运行/生产容量证明。



集合 LP 的 `spark.sql.lazySetOperatorOutput.enabled` 沿 Spark 4.0.1 注册为内部布尔配置、默认 true；默认 Intersect/Except/Union/UnionLoop 输出按当前配置决定缓存，显式 native SetOperationOptions(bool) 可独立覆盖，仅影响描述输出缓存，不启用 PP。
