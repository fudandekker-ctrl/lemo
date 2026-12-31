# 前端部署

<a id="duckdb-frontend"></a>
## DuckDB Frontend

默认在可信网络中运行独立服务。先按[首次部署教程](../getting-started.md#4-启动-common-角色并初始化内表)启动独立 metastore、Master 和 Worker，完成内表初始化。每个副本使用同一角色和授权来源列表。下面两条命令各占用一个终端，省略 `duckdb` 与显式指定等价。

```sh
./build/test-runner/lemo frontend serve 127.0.0.1:19094 runs/first-sql/frontend-a \
  --frontend-duckdb-master-endpoint 127.0.0.1:19090 \
  --frontend-duckdb-role "$(id -un)" --frontend-duckdb-source orders

./build/test-runner/lemo frontend duckdb serve 127.0.0.1:19095 runs/first-sql/frontend-b \
  --frontend-duckdb-master-endpoint 127.0.0.1:19090 \
  --frontend-duckdb-role "$(id -un)" --frontend-duckdb-source orders
```

客户端只配置前端地址。在另一终端执行以下命令，或用 `-f FILE` 提交含一条语句的文件。

```sh
export LEMO_FRONTEND_DUCKDB_ENDPOINTS=127.0.0.1:19094,127.0.0.1:19095
./build/test-runner/lemo frontend -e 'SELECT COUNT(*) FROM orders'
```

结果按行输出，列用制表符分隔，NULL 显示为 `\N`。反斜杠、制表符、换行、回车和零字节会转义。扩容时启动相同版本和配置的新副本，更新客户端地址列表。下线时先从新请求的地址列表中移除实例，再用 SIGTERM 停止。若客户端提示提交状态未知，先核对 Master 记录，不要自动重放。

同一地址池内的客户端共享角色。这里没有 TLS、用户认证或独立会话隔离，请勿开放给不受信任的客户端。前端切换不覆盖 Master 重启、元信息不可用或客户端退出。详见[配置](../../reference/configuration.md#duckdb-frontend-配置)、[支持范围](../../development/capabilities.md#duckdb-frontend)和[切换语义](../../reference/protocols/frontend-master.md#duckdb-client)。

<a id="常驻-postgresql-frontend"></a>
## 实验性 PostgreSQL 入口

参数统一查阅[配置与参数参考](../../reference/configuration.md)。仅接受规范名称；旧 CLI、环境和实例字段须按迁移表更新，PG 同样不接受旧名称。

PG 客户端使用下文的常驻服务和 Portal。可信本地调用可直接跳到 [Spark SQL 本地 CLI](#spark-sql-本地-cli)，无需初始化 PG。

PG 前端的职责和约束见[前端设计](../../design/frontend.md)；P05/P06 的历史实施与验证见[工作项索引](../../work-items/README.md)。本页不承诺完整 PostgreSQL 兼容。

## 一次部署、常驻运行

本例使用独立 metastore，先执行 `python3 scripts/prepare_dev.py --with-metadata`。`build/test-runner/lemo_pg.so` 是 PG 扩展，不链接 DuckDB。需要 checksum-pinned PG 17.4 加仓库中的 Portal core 补丁，默认从独立依赖包消费；PG 路径从 runner 构建回执读取。本例用 Parquet 初始化内表，已有符合示例 Schema 的内表时可跳过导入。首次部署所需的演示数据可按[首次部署教程](../getting-started.md)准备。以下命令从仓库根目录以非 root 用户执行。

各终端先按[远端结果存储](cluster.md#远端结果存储)设置相同的仓库和存储环境，再依次启动 metastore 和 master。

```sh
# 仅首次创建新 Catalog 时执行下一行，重启时跳过
./.deps/test-runner/metadata-build/lemo-metadata init runs/metastore
./.deps/test-runner/metadata-build/lemo-metadata 127.0.0.1:19093 runs/metastore
# 在另一终端启动 Master：
./build/test-runner/lemo master 127.0.0.1:19090 runs/master --master-metadata-endpoint 127.0.0.1:19093 --master-internal-table orders=local.default.orders --master-frontend-role "$(id -un)"
```

在另一个终端启动 Worker。

```sh
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker
```

待 Worker 注册后，按[标准创建和导入](../tables/internal.md#批量-parquet-初始化)初始化 `local.default.orders`。使用教程数据时，可直接沿用[教程第 4 步](../getting-started.md#4-启动-common-角色并初始化内表)中的建命名空间、写 Schema、建表和导入命令，无需重复启动服务。

在终端执行下面的命令，交互输入本次 PG 密码。密码不出现在命令参数中；文件放在仓库外，权限为仅当前用户可读写。已有同名文件时命令拒绝覆盖，可更换路径并同步后续参数。

```sh
python3 - <<'PY'
import getpass
import os
from pathlib import Path

password = getpass.getpass('本次 PG 密码: ')
if not password or '\n' in password or '\r' in password:
    raise SystemExit('密码须为非空单行')
path = Path.home() / '.lemo-first-sql-password'
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, 'w') as output:
    output.write(password + '\n')
print('密码文件已创建:', path)
PY
```

在新终端部署 PG 前端、绑定表并查询。下例使用上面的单行密码文件和 Master 已允许的 PG 用户。首次 `init` 要求 `runs/frontend` 尚不存在，部署目录和 socket 目录的父目录须存在且可写。

```sh
PG_DEPS=$(python3 -c 'import json; print(json.load(open("build/test-runner/test-runner.json"))["dependencies"]["pg"])')
PG_PASSWORD_FILE="$HOME/.lemo-first-sql-password"
./build/test-runner/lemo frontend pg init runs/frontend \
  --frontend-pg-dependency-directory "$PG_DEPS" --frontend-pg-module-path "$PWD/build/test-runner/lemo_pg.so" \
  --frontend-pg-master-endpoint 127.0.0.1:19090 --frontend-pg-password-file "$PG_PASSWORD_FILE" \
  --frontend-pg-socket-directory /tmp/lemo-frontend --frontend-pg-port 55432 --frontend-pg-user "$(id -un)"
./build/test-runner/lemo frontend pg start runs/frontend --frontend-pg-password-file "$PG_PASSWORD_FILE"
./build/test-runner/lemo frontend pg bind runs/frontend --frontend-pg-binding-schema business --frontend-pg-binding-relation orders --frontend-pg-binding-source orders --frontend-pg-password-file "$PG_PASSWORD_FILE"
"$PG_DEPS/install/bin/psql" -X -W -v ON_ERROR_STOP=1 \
  -h /tmp/lemo-frontend -p 55432 -U "$(id -un)" -d postgres \
  -c 'SELECT SUM(amount) FROM business.orders'
```

密码文件由部署者准备，只含一行密码。init 缺省本地及主机认证均用 PG SCRAM，监听 127.0.0.1；后续可使用 PG 原生 `.pgpass`/`PGPASSFILE`，省略命令的密码文件参数。PG 用户缺省为当前系统用户，可在 init 指定 `--frontend-pg-user`，并在 master 配置相同的 `--master-frontend-role`。多角色可重复该选项；它仅是可信 frontend 角色白名单，不能替代 PG 认证、表权限或 RPC 认证。

备份私有 `conf/` 内的 frontend.json 和权限为 0600 的 pg-password。密码和 Master 地址、初始用户名参与保护恢复快照，换盘时保留同一配置和匹配的制品，禁止把密码提交入库。新目录只放回 conf 即可执行 start。临时 PGDATA 只在校验原目录归属且旧进程已停止后重建，初始化和回收使用私有 `tmp/.lemo-pg-staging/data` 中转，启动时清除未完成的副本。恢复失败不放开 TCP。

PGDATA、扩展副本和默认 Unix socket 分别在 `tmp/data`、`tmp/modules`、`tmp/socket`。实例路径过长时，在 init 时用 `--frontend-pg-socket-directory` 指定短路径，外部目录由部署者管理。启动日志和运行日志统一写入 `logs/`，保留策略见[实例布局](script.md#cluster-的本地目录与清理)。

- `init` 在 `conf/` 保存重建所需的配置和密码。
- `start` 按需启动 PG，再根据各自的完成标记安装基础函数和 FDW、DDL 恢复函数及写入回执函数。如果本次命令启动了 PG，安装失败时工具会尝试快速停库。启动时从 Catalog 恢复持久状态。
- `bind` 需要 PG 超级用户。它读取 Master 来源的 Schema，按需创建本地 Schema，再执行 `CREATE FOREIGN TABLE`。同名关系已存在时会报错，重复绑定不会刷新映射。此步骤不导入数据。
- `status` 和 `stop` 管理常驻实例。普通查询直接连接 PG。


## 构建前端及模块边界

日常构建统一使用 `python3 scripts/prepare_dev.py`，模块位于 `build/test-runner/lemo_pg.so`。测试准备、注册检查与执行使用[统一测试入口](../../testing/runner.md)，例如按需用 `python3 scripts/run_tests.py --tests pg_adapter --list` 预览选择，再按所需阶段运行；不直接配置 CMake 或运行 CTest。

源码仍保留 `modules/frontend/postgres/service` 的独立 CMake 组合入口，但 runner 尚未提供独立 frontend-only 构建模式；它不作为另一套用户准备流程。PG 模块不链接 DuckDB 或 libpq；CLI 的 compile-only libpq 客户端属于完整构建。模块分层见[前端设计](../../design/frontend.md)。

## 查询路径与权限

PG 负责解析、绑定、改写和初始规划。符合条件的简单查询可[复用会话内计划](../../design/frontend.md#简单查询的会话计划复用)。业务 SELECT 使用带外部执行标记的 PG 计划，`PortalStart` 在进入 PG Executor 前将它交给 adapter 转换成公共计划。业务查询不生成 CustomScan。编译和执行时分别复查权限。首次取行时，前端刷新固定读取上下文、核对 Schema 并提交计划。Master 按固定版本解析来源，分派 Stage 和 Task。常规远端结果由 Worker 解码成有界类型化批次，Master 转发批次并维护游标，PG 将结果转为客户端协议所需的值。接口见[frontend–master 协议](../../reference/protocols/frontend-master.md)。

每个 Portal 提交一次；分次 Execute 继续拉取同一结果。后台只维持消费续租、不预取下一批；活 backend 挂起时保活，断线主动清理，进程死亡由默认 30 秒 master 消费租约兜底。`--query-result-consumer-lease-ms` 可配置不少于 2000 ms 的期限。停止 PG 用 fast shutdown 关闭事务和远端会话。

SQL 客户端直接连接常驻 PG。需要查看编译结果时，可调用 `pg_catalog.lemo_compile(text)`。它只接受一条引用已登记业务来源的 SELECT，SQL 最多 64 KiB。函数复查权限并返回编码后的 NativeQuery，不提交计算。需要显式交接时可通过 Master 的计划提交接口提交。


## 会话、事务与能力边界

SQL 支持范围统一见[能力矩阵](../../development/capabilities.md)，类型与错误语义见[参考](../../reference/sql-semantics.md)。这里仅规定服务使用边界。

业务读取仅允许 autocommit 或 `BEGIN READ ONLY`，且隔离级别为 READ COMMITTED。每次执行逐表取得固定读取上下文，单个查询不漂移到新 head；多个语句可看到不同业务版本，不承诺跨表原子快照或 PG REPEATABLE READ/Serializable。PG 本地事务仅管理 PG 元信息/会话；业务读取不会加入 PG 本地 WAL、锁或两阶段提交，PG COMMIT/ROLLBACK 不提交或回滚业务表写入。

受管内表写入要求可写的 READ COMMITTED 自动提交会话。除 `INSERT INTO … SELECT` 之外，还有受限的[显式分区覆盖](../tables/internal.md#持久化原子提交与恢复)、[单表 DELETE](../tables/internal.md#pg-单表-cow-delete) 和[单表 UPDATE](../tables/internal.md#pg-单表-cow-update)。写入中断时保留原操作 ID，按[内部表使用说明](../tables/internal.md#pg-写入的持久交接与恢复)核对结果，避免重复提交。

缓存计划每次执行刷新 snapshot，但必须保持全部来源字段 ID、名称、类型和可空性。Schema 变化会拒绝，不会把旧计划套到新 Schema。若在 PG 外修改了来源 Schema，管理员需同步本地映射并重新 PREPARE。经 PG 执行的[受管加列](../tables/internal.md#sql-新增可空列)另有映射更新与恢复流程。PG 不会自动收到远端 Catalog 的失效通知。普通 EXPLAIN 仅取元信息和规划，不提交计算。

Portal 接管、权限、取消和租约的有效合同见[前端设计](../../design/frontend.md)，不由服务部署成功外推当前组合制品、性能或其他平台已验收。

frontend 每个 backend 最多 32 个活动业务 Portal。每个 Portal 同时只消费一个批次，已消费的解码批次在请求下一批前释放；单个 wire 批次最多 1 MiB，解码容器开销另计。Master 保留最近一次批次用于重放。显式本地文件交付的读取实例、暂存及预算另见[结果读取设计](../../design/master.md#结果读取与重启目录)。wire 批次上限与 DuckDB 工作内存、进程 RSS 分别计量。

可用 `SELECT pg_catalog.lemo_execution_stats()` 查看当前 backend 的 Portal 启动/运行及业务 Executor 进入计数。该计数用于验证执行归属，不是查询性能指标。旧部署目录不能直接换入新模块；应使用新 PG 安装和新 frontend 目录初始化。

## 外部参数

PG 17.4 推断 `$1` 等参数类型，原生 Bind 负责文本/二进制解码。PortalStart 将绑定值复制为带类型常量后转换公共计划；不修改共享缓存计划，不在后端保存参数计划缓存。Bind/Describe 不提交，首次 Execute 提交一次，后续 Execute 消费同一次查询。

参数可用于已准入的表达式位置，具体类型/函数/查询形状见[能力矩阵](../../development/capabilities.md)。声明类型、转换和 NULL 性仍由同一 converter 推导；不能将早期参数切片的“仅来源列/聚合参数”限制套到后来已支持的表达式、窗口或子查询。

优先显式声明 PREPARE 参数类型；让 PG 推断时，依据所处运算符/函数签名确定。参数的 PG 类型是客户端表示：窄整数和无符号来源按[类型对照表](../../development/capabilities.md#public-scalar-types)的 PG 查询列绑定；bytea 保留原始字节，业务参数最多 4096 字节；文本仍受公共表达式单值 16384 字节限制。无约束 NUMERIC 参数保留整值 DECIMAL(38,0) 契约，不接收小数或非有限值；不把这个限制误用于有精确 typmod 的来源或全部 DOUBLE 值。时间参数按各自类型边界检查，不能把 DATE 的有限公元范围套到所有时间类型。精确映射、传输与兼容差异见[类型设计](../../design/types.md#3-映射值与计算边界)和[语义差异](../../reference/type-semantics-differences.md)。内部 PARAM_EXEC 只有在已支持的有界转换中消解后才可准入，未处理形状拒绝。

```sql
PREPARE ranged(bigint, bigint) AS
  SELECT COUNT(*) FROM business.orders WHERE user_id >= $1 AND user_id < $2;
EXECUTE ranged(10, 20);
EXECUTE ranged(20, 25);
EXECUTE ranged(NULL, 25);
DEALLOCATE ranged;
```

权限与参数交接的实现合同见[前端设计](../../design/frontend.md)；验证范围以实际所测制品和 runner 报告为准。

内部表读写的正常使用与结果未知处理见[内部表指南](../tables/internal.md)。FROM 派生表及 CTE 的当前边界见[能力矩阵](../../development/capabilities.md)，默认安全多引用内联和显式共享物化分别遵守各自契约。

## 升级与部署隔离

PG Portal ABI 2 保留转换前原始函数 OID 并在每次 Portal 启动复核 EXECUTE 权限。旧 ABI 1 的 PG 安装和 frontend 部署目录应保留；升级不能把新模块覆盖到旧 PG 上。

先运行 `python3 scripts/prepare_dev.py` 获取与当前补丁及工具链匹配的独立依赖包和模块，再从 `build/test-runner/test-runner.json` 读取 PG 路径，使用新的 frontend 目录执行前述 init/start/bind。

当前新部署的 `frontend.json` 使用 `builtin_compatibility_revision=2`，包括 CONCAT_WS 单参数、多参数 COUNT 和仅供转换的标量基数签名。当前 PG 补丁也提供安全 SQL 表达式 UDF 的 inline-only API。旧部署不自动注册或迁移；须使用匹配的新 PG、模块和部署配置。原函数权限在规范化前保存，并在 Portal 使用时重新检查，不仅检查降低后的实现函数。

<a id="spark-sql-本地只读-cli"></a>
## Spark SQL 本地 CLI

支持的 `CAST` 类型名和 `DESCRIBE` 显示名见[类型对照表](../../development/capabilities.md#public-scalar-types)，查询输出的检查方法见[SQL 使用指南](../sql.md#选择列类型与检查结果)。

由可信部署进程设置 `LEMO_SPARK_SQL_MASTER`（master 的 HOST:PORT）、
`LEMO_SPARK_SQL_ROLE`（已配置的 master 前端角色）和
`LEMO_SPARK_SQL_READ_SOURCES`（以换行分隔的精确来源名）。
调用进程必须处于与这些配置相同的信任边界。CLI 适用于可信本地调用，
没有独立的多用户认证。限定表名以点连接为 master 注册名，按配置精确匹配；列名也按来源 Schema 精确匹配。

以下示例沿用上文的 Master 和 `orders` 来源。若独立部署，请换成该 Master 已通过 `--master-frontend-role` 允许的角色。Spark SQL 使用注册名 `orders`，PG 映射名 `business.orders` 只用于上面的 PG 示例。
```sh
export LEMO_SPARK_SQL_MASTER=127.0.0.1:19090
export LEMO_SPARK_SQL_ROLE="$(id -un)"
export LEMO_SPARK_SQL_READ_SOURCES=orders
./build/test-runner/lemo frontend spark-sql -e 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total
FROM orders WHERE user_id > 0 GROUP BY user_id
ORDER BY total DESC, user_id LIMIT 10'
```

`./build/test-runner/lemo frontend spark-sql -f query.sql` 从本地文件读取 SQL。每次调用使用独立会话，`-e` 和 `-f` 二选一。同一次调用中的语句按顺序执行，共享会话设置和临时视图，默认首个错误即终止。
传入 `--hiveconf hive.cli.errors.ignore=true` 后，可在语句边界明确时报告错误并继续使用同一会话，退出码取最后一条语句的状态。无法定位后续语句边界或收到中断信号时终止。

CLI 对每条读取查询只提交一次，等待查询成功后打开结果游标，按序取批输出，随后关闭游标并释放查询。提交回复丢失时不自动重提。取得查询 ID 后若消费失败或被中断，CLI 会尝试取消查询、关闭游标（若已发起打开请求）并释放查询。此前写到标准输出的行可能只是部分结果。

`CURRENT_TIMEZONE()` 默认返回 `UTC`。`SET TIME ZONE 'Z'` 和 `SET spark.sql.session.timeZone=+00:00` 可显式选择等价的 UTC 标识，`RESET spark.sql.session.timeZone` 恢复默认值。其他时区、`LOCAL` 和 `INTERVAL` 形式尚未接入。

`CREATE [OR REPLACE] TEMPORARY VIEW name [(column [COMMENT string_literal], ...)] AS query` 在当前 CLI 会话中登记查询定义，创建时执行来源授权与查询分析。后续语句可引用该视图，`ALTER VIEW name AS query` 可替换其定义和输出列，`DROP VIEW [IF EXISTS] name` 可删除它。`ALTER VIEW name RENAME TO new_name`（也可用 `ALTER TABLE`）重命名局部临时视图，目标须为未占用的单段视图名。其他视图中对旧名称的引用仍按原名称解析。上述命令也接受单段 `IDENTIFIER(...)` 名称。视图引用复用查询作用域，底层数据在执行时读取。
重名的普通 `CREATE TEMPORARY VIEW` 在定义通过来源授权和分析后报 `42P07 / TEMP_TABLE_OR_VIEW_ALREADY_EXISTS`，登记时才替换或新增定义。
`CURRENT_DATABASE()` 和 `CURRENT_SCHEMA()` 返回当前 CLI 会话的命名空间，初始为 `default`，`CURRENT_CATALOG()` 返回 `spark_catalog`。`SHOW CATALOGS [LIKE pattern]` 列出该会话目录，支持与 `SHOW VIEWS` 相同的模式过滤。`USE [NAMESPACE | DATABASE | SCHEMA] namespace` 可切换到 `default` 或读来源白名单中的命名空间。非默认命名空间下，未限定的持久表名使用对应前缀；CTE 和临时视图仍优先匹配，视图定义保留创建时的命名空间。目录固定为 `spark_catalog`。三段表名可加此目录前缀，解析时移除前缀，再按剩余限定名精确授权。
`SHOW NAMESPACES`、`SHOW DATABASES` 和 `SHOW SCHEMAS` 列出 `default` 和读来源白名单中的命名空间，可用 `LIKE` 过滤。非默认命名空间经 Master 校验后输出。指定已知命名空间作为父级时返回空结果。 `SHOW CURRENT NAMESPACE`（也可用 `SCHEMA` 或 `DATABASE`）返回当前目录和命名空间。
`SHOW [ALL | SYSTEM | USER] FUNCTIONS [IN | FROM namespace] [LIKE pattern]` 每行输出一个函数名，去重后排序。
例如 `SHOW FUNCTIONS LIKE 'count*|sum'` 会列出 `count`、`count_if`、`sum`。模式忽略 ASCII 大小写，
可以省略 `LIKE`。不指定作用域时等同于 `ALL`。`SYSTEM` 显示 CLI 支持的函数和操作符，
当前 CLI 没有可注册的用户函数，`USER` 返回空集。命名空间沿用 `SHOW TABLES` 的来源校验。
也可用 `SHOW FUNCTIONS LIKE default.abs` 按命名空间与短名查询。实现和验证边界见[函数列举](../../reference/spark-plan.md#show-functions-definition)。

`SHOW TABLES [IN namespace] [LIKE pattern]` 从读来源白名单选取候选表，并在输出前通过 Master 校验每个匹配来源及前端角色。无前缀来源列入 `default`，带前缀的来源按最后一个点分隔命名空间和表名。结果含命名空间、表名和临时标志，同一会话中的临时视图也出现在匹配结果中。选中的来源校验失败时整条命令报错。
`SHOW VIEWS` 列出当前会话的临时视图，可用 `IN namespace` 或 `FROM namespace` 指定已知命名空间，并用 `LIKE` 过滤名称。局部临时视图也出现在 `global_temp` 的枚举结果中。`DESCRIBE view`、`DESCRIBE view column` 和 `SHOW COLUMNS IN view` 返回临时视图的列元数据。`DESCRIBE` 显示定义时显式登记的列注释。
`SHOW TABLES IN global_temp` 同样列出当前会话的局部临时视图，支持目录前缀和名称过滤。跨会话的全局临时视图尚未接入。

对已登记的可写表，`INSERT INTO [TABLE] target SELECT ... FROM source` 按位置追加全部目标列，复用 Master 的目标快照和事务提交。可信部署进程须设置 `LEMO_SPARK_SQL_WRITE_TARGETS`，以换行分隔明确允许写入的来源名。查询输入仍走读来源授权。成功的 INSERT 不输出结果行。发生提交或确认错误时，诊断包含原操作 ID，CLI 不重新提交写入。内联 `VALUES` 写入仍受 Stage 输入域校验限制。
在目标名后指定列列表或 `BY NAME` 可按列名对齐查询输出。列名不区分 ASCII 大小写。可以在 `INSERT INTO` 前或输入查询开头定义非递归 CTE。 单目标追加也接受 `FROM source INSERT INTO target SELECT ...`。受管 Iceberg v2 目标中省略的可空列填入 `NULL`，省略必填列时报错。将 `spark.sql.defaultColumn.useNullsForMissingDefaultValues` 设为 `false` 后须提供所有目标列。列默认值表达式尚未接入。
`spark.sql.storeAssignmentPolicy` 默认是 `ANSI`，仅接受 `ANSI` 和 `STRICT`。STRICT 沿已接入的 Spark 拓宽规则检查，例如允许 `INT` 写入 `BIGINT`，拒绝 `DOUBLE` 隐式写入 `BIGINT`。旧 `LEGACY` 值及其回绕、饱和和溢出填 NULL 转换路线已移除，设置时即报错。

`TABLESAMPLE (n ROWS)` 在读取输入关系时应用行数限制，先于外层筛选、连接和聚合。n 须为可折叠、非 NULL、非负的 INT，`REPEATABLE (seed)` 对按行截取无影响。百分比和桶采样尚未接入。
支持 SELECT、SELECT DISTINCT、VALUES 和 `TABLE source`，可使用行注释、嵌套块注释及分号分隔的多条语句。
`IDENTIFIER(...)` 可在已接入的表名、列引用和无修饰函数名位置解析字符串字面量及由 `||` 或 `CONCAT` 拼接的常量名称。动态表名沿用来源和目标授权，动态函数名沿用对应函数的参数校验。
同一次 `-e` 或 `-f` 调用支持 SET 和 RESET。可设置项包括 `lemo.sql.rtrim.enabled`、`spark.sql.ansi.enabled`、`spark.sql.groupByAliases`、`spark.sql.orderByOrdinal`、`spark.sql.groupByOrdinal` 和 `spark.sql.binaryOutputStyle`，对后续语句即时生效。
单独执行 `SET` 时，按键名列出当前会话显式设置的配置。`RESET key` 清除指定项的显式设置，`RESET` 清除全部显式设置。已接入的键与值可用反引号包围。
`spark.sql.ansi.doubleQuotedIdentifiers=true` 将普通双引号记号解释为标识符，单引号和带 `r` 前缀的字符串仍可用。默认值为 false。
`spark.sql.timestampType` 默认为 `TIMESTAMP_LTZ`，也可设为 `TIMESTAMP_NTZ`。它控制 `TIMESTAMP '…'` 字面量与 `CAST(… AS TIMESTAMP)` 的类型。`TIMESTAMP(expr)` 是固定返回 LTZ 的转换函数，沿用已接入的 CAST 输入类型和 UTC 语义。
单参数 `TO_TIMESTAMP(expr)` 也遵循该配置，`TO_TIMESTAMP_NTZ(expr)` 和 `TO_TIMESTAMP_LTZ(expr)` 固定目标类型。三者复用现有转换路径，格式参数仍待接入。 单参数 `TRY_TO_TIMESTAMP` 支持现有 UTC 会话中的文本字面量和 NULL，返回类型随 `spark.sql.timestampType` 变化。适配层识别的无效日期或时间文本返回有类型的 NULL。LTZ 接受范围内的整数秒字面量。文本字面量可按 `yyyy-MM-dd` 或 `MM-dd` 格式解析，省略年份时使用 1970，NULL 格式字面量返回有类型的 NULL。逐行字符串及数值、非整数数值、整数秒饱和端点、其他格式及原生范围报错的 TRY 语义仍待接入。
`TRUNC(date, format)` 支持 `WEEK`、`QUARTER`、`MONTH`（同 `MON`、`MM`）和 `YEAR`（同 `YYYY`、`YY`）。格式可以来自列，大小写不敏感，无效格式和 NULL 返回 NULL。输入沿用现有 DATE 转换，时间戳 `DATE_TRUNC` 仍待接入。
`ADD_MONTHS(date, months)` 返回 DATE，目标月份没有原日时取目标月末。月数支持整型和整数字符串，先检查 INT 范围后再运算。
自定义属性可在同一会话中使用 `SET key=value` 保存字符串，使用 `SET key` 读取或用 `RESET key` 清除。支持 `app.mode` 等应用键，Spark、Hive 和 Hadoop 保留前缀继续按已接入配置校验。读取和列出属性时采用 Spark 默认的值遮盖规则。自定义属性只保存在当前 CLI 调用中。
`spark.sql.variable.substitute` 默认为 true，解析前在原语句范围内递归替换 `${key}`。空前缀和 `spark`、`sparkconf`、`hiveconf`、`hivevar` 前缀均读取当前会话配置。未知会话键替换为空串，敏感配置在展开前遮盖，循环引用或产生额外 SQL 的展开报错。环境变量和 JVM 属性来源尚未接入。
默认形式的 `EXPLAIN query` 沿用查询授权，输出 Lemo 的执行计划且不提交查询。当前仅支持默认模式。已完成的读计划显示 `udf_policy` 及可识别的优化前标量绑定，示例见[查询语义环境](../../reference/planning-kernel.md#查询语义环境的固定与执行交接)。
`DESCRIBE [QUERY] query`（或 DESC）通过分析接口返回当前前端支持的查询输出列名和类型，不执行查询。列注释固定输出 NULL。
`DESCRIBE [TABLE] source`（或 DESC）与 `SHOW COLUMNS IN source` 可读取已授权来源的列元数据。列注释未登记，固定输出 NULL。
`DESCRIBE [TABLE] source column` 支持按不区分大小写的列名查询顶层列，返回 `col_name`、`data_type` 和 `comment` 三行，缺失注释显示为文本 `NULL`。
列描述也接受 `DESCRIBE [TABLE] EXTENDED source column` 和 `DESCRIBE [TABLE] FORMATTED source column`。当前绑定不提供列统计，输出遵循 Spark V2 在无列统计时的三行格式。
集合运算支持 UNION、INTERSECT、EXCEPT（含 MINUS 别名）
的 DISTINCT 语义，以及 UNION ALL、INTERSECT ALL 和 EXCEPT ALL。
INTERSECT ALL 和 EXCEPT ALL 支持对输出列执行全局排序，沿用原生 Range Shuffle 的键类型与输入限制。
集合运算按列位置匹配分支，支持同类型列、有符号整数列拓宽，以及精度可保留的整数与 DECIMAL 合并。括号可限定分支，
INTERSECT 优先于 UNION、EXCEPT 和 MINUS；后三者同级并按左结合解析。旧优先级配置 `spark.sql.legacy.setopsPrecedence.enabled` 已移除，SQLConf 不再注册，CLI 的 SET 和 RESET 不再接受该键。投影可用带反引号的列名、`*`、有符号整数字面量或布尔字面量。整数后缀 `Y`、`S` 和 `L` 指定 TINYINT、SMALLINT 和 BIGINT。
`/` 支持整数、浮点数和数值字符串，按 DOUBLE 执行并返回 DOUBLE。字符串与整数成对时先转为 BIGINT，有浮点或字符串操作数时也可混用 DECIMAL。精确 DECIMAL 除法尚未接入。
`SET lemo.sql.rtrim.enabled=true` 是 Lemo 的 Spark CLI 选项，默认关闭。`RESET lemo.sql.rtrim.enabled` 恢复默认。开启时，普通 VARCHAR 的比较、等值 Join、分组、SELECT DISTINCT、查询 ORDER BY 以及窗口 PARTITION BY 和 ORDER BY 键忽略末尾连续的普通空格（U+0020）。前导空格、制表符和不换行空格仍有意义。原值和 LENGTH 保持不变。比如 `SELECT 'a' = 'a ', LENGTH('a ')` 返回 true 和 2。这个选项与 ANSI 开关独立，使用前需同步更新前端、Master 和 Worker。

`spark.sql.ansi.enabled` 在 CLI 默认为 true，本阶段只接入除法和取余的除零处理。`/`、`DIV`、`%`、`MOD` 在非 NULL 输入上除零默认报错，`SET spark.sql.ansi.enabled=false` 后返回 NULL。`RESET spark.sql.ansi.enabled` 恢复默认行为。`TRY_DIVIDE` 和 `TRY_MOD` 仍保留自己的零值分支。该设置不切换类型转换、溢出及其余 ANSI 规则。
CAST 支持有符号整数之间、整数到 DECIMAL、DECIMAL 间的精度和小数位转换（减少小数位时使用 HALF_UP）及 `CAST(NULL AS type)`。DECIMAL 转 FLOAT 时按原始十进制值舍入。DECIMAL 字面量支持小数点、BD 后缀和带 BD 后缀的指数形式，最大精度为 38。
已支持的 CAST 转换也可用 `expr::type` 表达；连续转换从左向右应用，优先于二元算术。
DECIMAL 转 BIGINT，以及小数位为零或精度不超过 15 的 DECIMAL 转 TINYINT、SMALLINT、INT，均向零截断后检查目标值域。
数值转 BOOLEAN 时零为 FALSE，非零为 TRUE。BOOLEAN 转数值时 TRUE 为 1、FALSE 为 0，DECIMAL 目标仍检查精度。
`ABS(value)` 保留有符号整数、浮点数和 DECIMAL 输入的类型，数值字符串转为 DOUBLE，NULL 传播。整数绝对值超出结果类型时报告错误。
`SIGN(value)` 和 `SIGNUM(value)` 将数值或数值字符串转为 DOUBLE，返回带符号的单位值，并保留正负零、NaN 和 NULL。
`SQRT(value)` 和 `CBRT(value)` 将数值或数值字符串转为 DOUBLE。负数的平方根返回 NaN，立方根保留符号，两者传播 NULL。
`EXP(value)` 返回自然指数，`LN(value)` 和单参数 `LOG(value)` 返回自然对数，`LOG2(value)` 和 `LOG10(value)` 分别返回以 2 和 10 为底的对数。`LOG(base, value)` 接受指定底数。这些函数返回 DOUBLE，传播 NULL。对数的非正输入返回 NULL，底数为 1 时按自然对数比值返回 NaN 或带符号的无穷。`PI()` 和 `E()` 返回 DOUBLE 数学常量。
`DEGREES(value)` 将弧度转为角度，`RADIANS(value)` 将角度转为弧度。两者返回 DOUBLE 并传播 NULL。
`RINT(value)` 返回最接近输入的整数值，正好在中间时取偶数。结果类型为 DOUBLE，保留带符号的零、NaN 和无穷，并传播 NULL。
`FACTORIAL(value)` 将整型或整数字符串转换为 INT，对 0 到 20 返回精确 BIGINT，对范围外的 INT 或 NULL 返回 NULL。输入超出 INT 范围时转换失败。
`POW(base, exponent)` 和 `POWER(base, exponent)` 返回 DOUBLE，支持数值和数值字符串参数，并传播 NULL。
单参数 `FLOOR`、`CEIL` 和 `CEILING` 分别向下或向上取整。整数、浮点数和数值字符串返回 BIGINT，浮点 NaN 返回 0，超出范围时取 BIGINT 端点。DECIMAL 返回 scale 为 0 的 DECIMAL，精度沿用 Spark 的单参数规则。
带 scale 的 `FLOOR`、`CEIL` 和 `CEILING` 按 Spark 的隐式转换和精度规则返回 DECIMAL，支持整数、浮点、DECIMAL 和数值字符串。scale 须为可折叠的非 NULL INT。极小的负 scale 下，朝零方向取整返回零，非零结果超出 DECIMAL 精度时报告错误。
STRING 转有符号整数接受可选正负号和 ASCII 十进制数字，去掉首尾 ASCII 空白和控制字符后检查类型值域。小数、指数和下划线写法会报错。
STRING 转 DECIMAL 当前接受 ASCII 定点十进制文本，使用 HALF_UP 舍入并检查精度。字符串中的指数写法尚不支持。
STRING 转 FLOAT 或 DOUBLE 接受 ASCII 十进制文本、指数和 NaN、Inf、Infinity。十六进制浮点字符串和浮点类型后缀尚不支持。
DOUBLE 转 FLOAT 使用最接近值舍入，正负上溢分别产生正无穷和负无穷。
FLOAT 和 DOUBLE 转有符号整数时向零截断，再检查目标值域。NaN 和无穷值会报错。浮点值恰好为 2^63 且目标为 BIGINT 时返回 BIGINT 最大值。
STRING 转 BOOLEAN 时去掉首尾的 ASCII 空白与控制字符，忽略大小写。接受 `t/true/y/yes/1` 和 `f/false/n/no/0`，其他拼写在求值时报错。
浮点字面量支持 `F`（FLOAT）、`D`（DOUBLE）后缀和科学计数法，无后缀的指数形式为 DOUBLE。
加、减、乘及取余（% 和 MOD）支持 FLOAT 和 DOUBLE，包括与整数、DECIMAL 混合的运算。
DECIMAL 可与 DECIMAL 或有符号整数执行加、减、乘，推导精度超过 38 时，现支持仍可保留原小数位的情况，以及操作数精度之和恰为 38 时对乘积进行的舍入。



`LENGTH`、`LEN`、`CHAR_LENGTH`、`CHARACTER_LENGTH`、`OCTET_LENGTH` 和 `BIT_LENGTH` 支持字符串或二进制操作数，返回 INT 并传播 NULL。字符长度以 Unicode 码点计数，字节和位长度以存储字节计数。
`X'00FF'` 生成 BINARY 字面量，接受大小写十六进制字符，位数为奇数时在前面补零。CLI 默认以 UTF-8 显示 BINARY 值，也可用 `spark.sql.binaryOutputStyle` 切换为 BASIC、BASE64、HEX 或 HEX_DISCRETE。结果仍采用同一套 TSV 控制字符转义。
STRING 转 BINARY 保留原始 UTF-8 字节，支持字符串表达式和列值。ANSI 模式拒绝整数转 BINARY。
`HEX` 将 STRING 和 BINARY 的字节输出为大写十六进制。整数按 BIGINT 编码，负数使用 64 位补码。
`CAST(binary AS STRING)` 和 `STRING(binary)` 将合法 UTF-8 的 BINARY 解码为 STRING，并传播 NULL。当前解码器拒绝无效 UTF-8。
`BIN` 将有符号整数或可转换为 BIGINT 的字符串输出为二进制字符串，负数使用 64 位补码。
`UNHEX` 将十六进制文本转换成 BINARY。奇数位在首位补零，非法字符返回 NULL。
`TO_BINARY(str, fmt)` 和 `TRY_TO_BINARY(str, fmt)` 支持不区分大小写的 `UTF-8`、`UTF8` 格式字面量。 `TRY_TO_BINARY` 省略格式时按 HEX 解码，也接受显式的 `HEX`。HEX 文本非法、格式字面量未知或格式为 NULL 时，`TRY_TO_BINARY` 返回 BINARY 类型的 NULL。严格 HEX 解码、Base64 解码、可折叠的非字面量格式，以及 TRY 模式捕获输入表达式求值错误的行为仍待接入。
`BASE64` 编码 BINARY 或 STRING 的字节。默认每 76 个字符用 CRLF 分行，设置 `spark.sql.chunkBase64String.enabled=false` 可关闭分行。
`ISNULL(expr)` 与 `ISNOTNULL(expr)` 分别等价于 `expr IS NULL` 与 `expr IS NOT NULL`，结果类型为 BOOLEAN。

`ISNAN(expr)` 检查数值是否为 NaN，对 NULL 返回 FALSE。`NANVL(expr, replacement)` 仅在首个参数为 NaN 时求值并返回替换项，首个参数为 NULL 时返回 NULL。

`NULLIFZERO(expr)` 把与零相等的值转换为 NULL，并保留输入类型。`ZEROIFNULL(expr)` 把 NULL 转换为零，结果采用输入与整数零的共同类型。

`TYPEOF(expr)` 解析参数并返回其已绑定的 Spark SQL 类型名。未定型的 NULL 返回 `void`，有类型的 NULL 返回对应类型名。参数值不参与求值。当前覆盖 CLI 已接入的标量类型。

`ENCODE(str, charset)` 接受 UTF-8 字符集字面量（不区分大小写），输出 BINARY。NULL 输入或字符集返回类型为 BINARY 的 NULL。其他编码和动态字符集尚未接入。 双参数形式 `DECODE(bytes, charset)` 按相同规则接受 UTF-8，返回 STRING，非法 UTF-8 字节由原生解码器报错。 三参数以上的 `DECODE(expr, search, result [, search, result] ... [, default])` 按 NULL 安全等值返回首个匹配结果。省略默认值时，未匹配返回 NULL。

`OVERLAY(input PLACING replacement FROM pos [FOR len])` 和逗号参数形式支持 STRING 和 BINARY。输入和替换值须为同一类型。STRING 按 Unicode 码点计数，BINARY 按字节计数。省略长度或给出负长度时使用替换值的长度，长度为零时插入。

`FIND_IN_SET(word, csv)` 按逗号拆分文本，用二进制排序规则查找第一个匹配字段。位置从 1 开始，未匹配返回 0，NULL 输入返回 NULL。
`REVERSE` 按 Unicode 码点反转 STRING。组合附加符会和其他码点一起反转。数组反转尚未接入。
`CONCAT` 和 `||` 支持字符串拼接及 BINARY 值之间的拼接，任一输入为 NULL 时返回 NULL。`CONCAT()` 返回空字符串。字符串拼接可隐式转换当前支持转为 STRING 的标量。
`CONCAT`、`||` 和 `CONCAT_WS` 走字符串分支时将合法 UTF-8 的 BINARY 值转换为 STRING。全 BINARY 的 `CONCAT` 和 `||` 保持 BINARY 输出；旧配置 `spark.sql.function.concatBinaryAsString` 已移除，SET 和 RESET 不再接受该键。
`CONCAT_WS(separator[, value ...])` 用分隔符拼接字符串和可转换为字符串的标量。NULL 分隔符返回 NULL，NULL 值会被跳过，空字符串值会保留。
`TRIM`、`BTRIM`、`LTRIM` 和 `RTRIM` 默认去除 ASCII 空格，也可指定要去除的字符集合。`TRIM([BOTH|LEADING|TRAILING] [characters] FROM value)` 支持指定方向。两参数函数形式中，BTRIM 的原字符串在前，其余三种的字符集合在前。
`LIKE` 和 `NOT LIKE` 区分大小写，支持 `%`、`_` 和 NULL。默认转义符为反斜线，单模式形式可用 `ESCAPE` 指定一个字符。
`LIKE(value, pattern[, escape])` 使用同样的匹配规则，可选转义字符须为字符串字面量。非 ASCII 转义字符须位于 Unicode 基本多文种平面，且模式须为字面量。
`LIKE ANY`、`LIKE SOME` 和 `LIKE ALL` 接受非空模式列表，按 SQL 三值逻辑合并结果。谓词中的 `NOT LIKE ANY` 和 `NOT LIKE ALL` 会先对每个模式取反，再合并。
`ILIKE`、`NOT ILIKE` 及其量化形式先将输入和模式转为小写，再应用相同的匹配规则。也可调用 `ILIKE(value, pattern[, escape])`。
`SUBSTR` 和 `SUBSTRING` 支持逗号参数及 `FROM position [FOR length]` 语法，按 Unicode 码点截取字符串。位置从 1 起算，0 等同于 1，负位置从末尾倒数。`LEFT`、`RIGHT` 分别从首尾截取，非正长度返回空字符串。以上函数传播 NULL。
`SUBSTR` 和 `SUBSTRING` 对 BINARY 输入按字节截取并返回 BINARY，保留 NUL 和非 UTF-8 字节。
`POSITION(needle IN value)` 和 `LOCATE(needle, value[, start])` 返回从 1 起算的字符位置，未找到时返回 0。POSITION 也接受逗号参数。显式提供 NULL 起点时返回 0。
`LPAD` 和 `RPAD` 支持字符串的左侧或右侧补齐，默认补 ASCII 空格。空填充串仍可截短原字符串。`REPEAT` 重复给定字符串，`SPACE` 生成给定数量的 ASCII 空格，非正次数返回空字符串。
两种填充函数也支持 BINARY 源值及 BINARY 填充值，按字节计长，默认填充零字节。当前经十六进制文本使用原有 INT 长度接口，请求长度放大两倍后须在 INT 范围内。STRING/BINARY 混用时，合法 UTF-8 二进制值转换为 STRING 后填充；无效 UTF-8 的兼容行为仍待接入。旧配置 `spark.sql.legacy.lpadRpadAlwaysReturnString` 已移除，SET 和 RESET 不再接受该键。
`ASCII` 返回首个 Unicode 码点，空字符串返回 0。`CHR`（别名 `CHAR`）将非负整数的低八位解释为字符，负值返回空字符串。两者传播 NULL。
`STARTSWITH`、`ENDSWITH` 和 `CONTAINS` 按默认二进制排序规则匹配字符串前缀、后缀和子串。空查找字符串匹配任意非 NULL 字符串，任一参数为 NULL 时返回 NULL。
`INSTR(string, substring)` 按默认二进制排序规则查找子串，返回从 1 起算的字符位置，未找到返回 0。`REPLACE(string, search[, replacement])` 替换所有匹配的子串，省略 replacement 时删除匹配项。两者接受字符串参数并传播 NULL。
有符号整数、BOOLEAN 和 DECIMAL 可显式转换为 STRING，也会在上述字符串函数需要字符串时隐式转换。DECIMAL 使用保留小数位的普通十进制文本。
`DATE '2024-2-29'` 支持 0001 到 9999 年的公历日期。可省略月或日，缺省值为 1。完整日期后由空格或 `T` 分隔的后缀按 Spark 日期解析规则忽略。
`TIMESTAMP_NTZ '2024-2-29T1:2:3.123456'` 支持同一日期范围及无时区的本地时间。缺省时间字段为 0，小数秒超过六位时截断。带时区后缀的字面量会被拒绝。
DATE 和 TIMESTAMP_NTZ 可以显式互转，DATE 转换后时间为午夜，TIMESTAMP_NTZ 转换后保留日期。公元 0001 至 9999 年的这两类值也可转换为 STRING，字符串函数会按需要隐式转换。
`YEAR`、`QUARTER`、`MONTH`、`DAY`、`DAYOFMONTH` 和 `DAYOFYEAR` 接受 DATE 或 TIMESTAMP_NTZ 并返回 INT，NULL 输入返回 NULL。
`DAYOFWEEK` 从星期日的 1 起算，`WEEKDAY` 从星期一的 0 起算，`WEEKOFYEAR` 返回 ISO 周序号。三者沿用相同的输入和 NULL 规则。
`MONTHNAME` 和 `DAYNAME` 沿用 DATE 转换和 NULL 规则，返回三个字母的英文月份或星期缩写。
可以将字符串字面量显式转换为 DATE 或 TIMESTAMP_NTZ。上述日期字段函数也会将字符串字面量隐式转换为 DATE，采用相同的格式与年份范围。实际求值时，无效日期会报告转换错误。
字符串列支持 `yyyy`、`yyyy-M` 和 `yyyy-M-d` 转 DATE，省略的月或日默认为 1。完整日期可带空格或 `T` 引导的时间后缀。年份可带正负号并使用 4 至 7 位数字，结果仍受 DATE 值域限制。`LAST_DAY` 返回输入日期所在月的最后一天。
单参数 `TO_DATE(expr)` 和 `DATE(expr)` 复用 DATE 转换。带格式参数的 TO_DATE 尚未接入。
`MAKE_DATE(year, month, day)` 从年月日构造 DATE，NULL 输入返回 NULL，无效日期按 ANSI 模式报错。
`HOUR`、`MINUTE` 和 `SECOND` 接受 TIMESTAMP_NTZ 或 DATE，返回 INT 并传播 NULL。DATE 按午夜处理，SECOND 只取整数秒部分。
`EXTRACT(field FROM value)` 和 `DATE_PART('field', value)` 支持 Spark 的日期和本地时间字段及其别名。日历字段返回 INT，秒字段返回保留微秒的 DECIMAL(8,6)。DATE_PART 的字段需为字符串字面量或 NULL。
`DATE_ADD`（含别名 `DATEADD`）和 `DATE_SUB` 返回加减指定天数后的 DATE。起始值可用 DATE、TIMESTAMP_NTZ 或可转换为 DATE 的字符串，天数可用 INT、SMALLINT、TINYINT 或可转换为 INT 的字符串。NULL 输入返回 NULL。
日期加减运算符支持 `date + days`、`days + date` 和 `date - days`，其中天数为 INT、SMALLINT 或 TINYINT。未定类型的 NULL 天数返回 DATE 类型的 NULL。
`DATEDIFF(end, start)` 和两参数 `DATE_DIFF(end, start)` 返回有符号 INT 天数。输入可为 DATE、TIMESTAMP_NTZ 或日期字符串字面量，按公历日计算并传播 NULL。
`UNIX_DATE(date)` 返回自 1970-01-01 起的有符号 INT 天数，接受 DATE 并传播 NULL。
`DATE_FROM_UNIX_DATE(days)` 将自 1970-01-01 起的有符号天数转换为 DATE，接受 INT、SMALLINT、TINYINT 和可转换为 INT 的字符串，并传播 NULL。结果受执行引擎的有限 DATE 值域约束。
字符串支持普通引号、raw 前缀、相邻字面量拼接和默认转义规则。
SELECT 和 WHERE 支持简单 CASE 与条件 CASE，省略 ELSE 时返回已推断类型的 NULL。聚合查询可在投影 CASE 中引用聚合结果或分组列，也可将行级 CASE 用作聚合参数。含 Unicode 的字符串投影当前需要显式 ASCII 别名。共享计划协议拒绝含 NUL 的文本。
FROM 支持已登记来源及别名，也支持非相关派生表 `FROM (SELECT ...) AS t`。派生表可省略别名，底表仍须在允许名单内。
VALUES 也可作为 FROM 输入，默认列名为 col1、col2 等。当前支持字面量行、整数类型拓宽、整数与 DECIMAL 的共同类型、浮点数与其他数值类型混合时提升为 DOUBLE及可从同列其他值推断类型的 NULL。

`FROM RANGE(end)`、`RANGE(start, end[, step[, numPartitions]])` 接受整数常量表达式，输出非空 `BIGINT` 列 `id`，终点不包含在结果中。第四参数校验为正整数，实际分区由执行端决定。当查询要求 Range 输入 Stage 直接输出到 Exchange 时，现有执行路径仍可能拒绝，例如在嵌套 `LIMIT` 后过滤该序列。
支持非递归 `WITH t AS (SELECT ...) SELECT ... FROM t`，定义可以引用同一 WITH 中排在前面的定义，内层定义可以遮蔽外层同名定义。CTE 和派生表支持按位置指定列别名，别名数量须与输出列数相同。
SELECT 和 WHERE 支持非相关标量子查询及 EXISTS。标量子查询须返回一列，空结果视为 NULL，多行报错。WHERE 支持单列 `IN (SELECT ...)` 和 `NOT IN (SELECT ...)`。
`FROM a, b` 沿 Spark 默认优先级生成无条件内连接，后续显式 JOIN 以此前累积的连接为左侧。尚未接入 `spark.sql.ansi.relationPrecedence` 配置。
INNER、LEFT、RIGHT 和 FULL JOIN 的 ON 可用 `alias.column` 限定列，用 AND 连接多个键或附加比较。也支持 `USING (column, ...)`，无前缀的连接键及 SELECT * 使用合并后的键。NATURAL JOIN 自动使用同名列，CROSS JOIN 支持无条件的笛卡尔积。每个来源都须在允许名单内。
无 FROM 的查询按单行输入应用 WHERE，支持 COUNT(*) 和按投影中的常量分组。
ON 和 WHERE 支持 AND、OR、NOT、括号、IS NULL 和 IS NOT NULL，
以及列间比较和有符号整数列与整数字面量的比较。支持 NULL 安全等值比较 `<=>` 及等价的 `EQUAL_NULL(a, b)`。JOIN ON 可使用非等值或 NULL 安全条件，执行沿用原生 Join 的准入规则。WHERE 支持值列表 IN、NOT IN，以及 BETWEEN 和 NOT BETWEEN。
标量比较和 IN 值列表使用 Spark ANSI 的浮点数值提升规则。标量比较中，字符串与有符号整数比较时转为 BIGINT，与 FLOAT、DOUBLE 或 DECIMAL 比较时转为 DOUBLE，与 BOOLEAN、DATE 或 BINARY 比较时转为对应类型。 DATE 与 TIMESTAMP_NTZ 比较或推导共同类型时，DATE 转为当天零点的 TIMESTAMP_NTZ。

支持 `AS` 输出别名，`GROUP BY` 可引用来源列、输出别名或 SELECT 列位置。同名来源列优先于别名。
`GROUP BY ALL` 推导 SELECT 列表中的非聚合项，已解析为来源列或别名的 ALL 保留普通名称语义。若 SELECT 列表无法推导分组键，且有聚合项混用裸列，则报告 `UNRESOLVED_ALL_IN_GROUP_BY`。
已登记表上的 SELECT 投影支持 `ROW_NUMBER()`、`RANK()`、`DENSE_RANK()` 和 `NTILE(n)`。NTILE 桶数须为可折叠的正 INT，省略时为 1。OVER 内须有排序键，可使用表达式分区和排序。完整单分区窗口还支持 `PERCENT_RANK()` 和 `CUME_DIST()`。
已支持的普通聚合可作为 SELECT 窗口投影，支持按表达式分区、排序、显式 ROWS 帧以及 RANGE 帧，整数排序键可使用整数偏移，DATE 排序键可使用 INT 天数偏移，DECIMAL 排序键可使用能按键类型精确表示的小数偏移，FLOAT 和 DOUBLE 排序键可使用整数或小数偏移。带数值偏移的 RANGE 帧目前适用于无 PARTITION BY 的窗口。聚合窗口拒绝 FILTER 和 DISTINCT。排名和聚合窗口可用于 SELECT 表达式内，并可用 `OVER w` 或 `OVER (w)` 引用同一 SELECT 块中的 `WINDOW w AS (...)`。命名窗口可直接引用一个内联窗口定义。
窗口内可用 `DISTRIBUTE BY` 表示分区、`SORT BY` 表示排序，或单独用 `CLUSTER BY` 指定分区。ROWS 帧和整数 RANGE 偏移支持整数常量算术。
DATE 的全局 RANGE 窗口可使用 `INTERVAL n DAY` 天数偏移，TIMESTAMP_NTZ 还可组合整数 DAY、HOUR、MINUTE 及支持小数秒的 SECOND 区间，也可用引号形式的日时区间，例如 `DAY TO SECOND`。两种排序类型均可用整数 YEAR、MONTH 或 `INTERVAL 'y-m' YEAR TO MONTH` 表示日历月份偏移。


`FIRST`（`FIRST_VALUE`）、`LAST`（`LAST_VALUE`）和 `ANY_VALUE` 可用于聚合和窗口。默认保留 NULL，可用布尔字面量第二参数或 `IGNORE NULLS`、`RESPECT NULLS` 指定策略。`FIRST(expr IGNORE NULLS)`、`LAST(expr IGNORE NULLS)` 和 `ANY_VALUE(expr IGNORE NULLS)` 也可在括号内指定策略。需要稳定的窗口首尾值时，请在窗口中指定确定的行顺序。
空输入上的全局 `FIRST` 在保留 NULL 模式下，以及直接对某些内联 `VALUES` 使用有序窗口时，仍可能被现有执行路径拒绝。
`LEAD` 和 `LAG` 支持常量整数偏移和默认值。窗口须有 ORDER BY，目标行不存在时才会使用默认值。当前采用保留 NULL 的语义。
`NTH_VALUE` 在有 ORDER BY 的全局窗口中按从 1 起算的位置取值，位置须为可折叠的正 INT。当前采用保留 NULL 的语义，帧内行数不足时返回 NULL。



直接以 VALUES 为输入的排名目前受原生 Stage 输入域校验限制。
支持按列或标量表达式执行 `GROUPING SETS`、`ROLLUP` 和 `CUBE`，可与普通分组键混用，也可在 GROUPING SETS 内嵌套分组项。被分组集省略的键输出 NULL，重复分组集会保留。SELECT 和 HAVING 支持 `GROUPING(key)` 及 `GROUPING_ID()`。分组集最多允许 64 个不同分组键，使用 `GROUPING_ID` 时最多 31 个键。显式列出的 GROUPING_ID 参数须与分组键顺序一致。
普通 `GROUP BY` 可使用标量表达式作为分组键，SELECT 和 HAVING 可以引用该表达式或在其结果上继续计算。
分组表达式先解析输入列。默认允许引用 SELECT 别名，例如 `GROUP BY user_id % k`；设置 `spark.sql.groupByAliases=false` 可关闭别名查找。
也可用 `GROUP BY keys WITH ROLLUP` 或 `GROUP BY keys WITH CUBE`。默认将普通分组键和分组集中的 INT 字面量解析为从 1 起算的 SELECT 序号，关闭 `spark.sql.groupByOrdinal` 后按常量分组。`GROUPING_ID` 固定返回 BIGINT。
Hive 兼容语法 `GROUP BY keys GROUPING SETS (...)` 按前置键列表确定 `GROUPING_ID` 位序。某个键未出现在任何分组集时，该键在所有结果行中为 NULL。
旧分组配置 `spark.sql.legacy.integerGroupingId` 与 `spark.sql.legacy.groupingIdWithAppendedUserGroupBy` 已移除，SET 和 RESET 不再接受这些键。
聚合包括`COUNT(*)`、`COUNT(column, ...)`、`COUNT(DISTINCT column, ...)` 以及 `MIN(column)`、`MAX(column)`、有符号整数列的
`SUM(column)` 和 `AVG(column)`。聚合参数也可使用当前支持的字面量，单参数聚合可加 DISTINCT。已支持的普通聚合可使用 `FILTER (WHERE predicate)`，仅将条件为 TRUE 的行送入该聚合。整数 AVG 返回 DOUBLE。多列 COUNT 仅计入所有参数都非 NULL 的行，DISTINCT 按列值组合去重。整数 SUM 返回 Lemo 的 DECIMAL(38,0)。`ORDER BY` 接受
输出列名、别名或从 1 起算的 SELECT 列位置及 ASC/DESC、NULLS FIRST/LAST，默认升序 NULL 在前、
降序 NULL 在后。排序引用 SUM 别名时使用公开的 DECIMAL 值。
`COUNT()` 不接受空参数；单个表限定星号 `COUNT(t.*)` 被拒绝，可使用 `COUNT(*)` 或显式列参数。旧许可配置 `spark.sql.legacy.allowParameterlessCount` 和 `spark.sql.legacy.allowStarWithSingleTableIdentifierInCount` 已移除。
`COUNT_IF(predicate)` 返回满足布尔条件的行数，结果为 BIGINT。FALSE、NULL 和空输入不增加计数。可用于 GROUP BY、聚合 FILTER 和已接入的窗口规格。
`BOOL_AND` 与 `EVERY` 判断非 NULL 输入是否全为 TRUE，`BOOL_OR`、`ANY` 与 `SOME` 判断其中是否有 TRUE。输入全为 NULL 或为空时返回 NULL，也可用于聚合 FILTER 和已接入的窗口规格。

`STD`、`STDDEV` 和 `STDDEV_SAMP` 计算样本标准差，`VARIANCE` 和 `VAR_SAMP` 计算样本方差。`STDDEV_POP` 和 `VAR_POP` 计算总体标准差与方差。结果类型为 `DOUBLE`。只有一个非 NULL 输入时，样本函数返回 NULL，总体函数返回零。空输入或全 NULL 输入返回 NULL。
旧统计配置 `spark.sql.legacy.statisticalAggregate` 已移除，不再切换为旧 NaN 行为。

`CORR`、`COVAR_SAMP` 和 `COVAR_POP` 返回 `DOUBLE`，跳过任一参数为 NULL 的输入行。只有一对有效输入时，相关系数和样本协方差返回 NULL，总体协方差返回零。多对输入中任一列零方差时，当前 CORR 沿用原生聚合结果，Spark 4.0.1 默认 ANSI 模式的除零错误仍待接入。需要在分布式 DISTINCT 展开中计算可能失败的转换时，当前仍可能拒绝查询。

`SKEWNESS` 与 `KURTOSIS` 分别计算总体偏度和超额峰度，返回 `DOUBLE`。空输入或全 NULL 输入返回 NULL，非空零方差输入返回 NULL。

`REGR_COUNT`、`REGR_AVGX`、`REGR_AVGY`、`REGR_SLOPE`、`REGR_INTERCEPT`、`REGR_R2`、`REGR_SXX`、`REGR_SYY` 和 `REGR_SXY` 按 `(y, x)` 顺序接收因变量和自变量，跳过不完整的输入对。`REGR_COUNT` 返回 `BIGINT`，其余返回 `DOUBLE`。

`BIT_AND`、`BIT_OR` 和 `BIT_XOR` 保留输入的整数类型，跳过 NULL，空输入或全 NULL 输入返回 NULL。
普通 SELECT 的 `ORDER BY` 也可引用未投影的可见输入列。无修饰列名先匹配输出名称，限定列名按输入关系解析。聚合查询可引用未投影的分组列及已接入的聚合函数，分组集也可按 `GROUPING` 或 `GROUPING_ID` 排序。单独的 `ORDER BY ALL` 在找不到同名列时按 SELECT 输出顺序展开全部列，并将同一排序方向和 NULL 位置应用到每个键。DISTINCT 查询要求排序列出现在投影中。
`ORDER BY` 也接受已接入的标量表达式，例如 `ORDER BY amount + 1` 或 `ORDER BY amount > 0 DESC NULLS LAST`。INT 字面量可按会话设置解释为输出列序号，`1 + 0` 按常量表达式处理。集合操作末尾的排序表达式按集合输出列绑定。
HAVING 支持分组列、输出别名和已接入的聚合调用，包括未出现在 SELECT 列表中的聚合。
LIMIT 和 OFFSET 接受非负 `INT` 字面量及已接入的整数常量运算，LIMIT ALL 保留全部剩余行。已识别的非整数类型、NULL、负数和列引用按 Spark 的 `INVALID_LIMIT_LIKE_EXPRESSION` 错误分类。输出为不含表头的制表符分隔行，NULL 为
`\N`，反斜线和行列分隔符会转义。查询使用 Lemo 的 DuckDB 计算语义。
