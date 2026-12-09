# 常驻 PostgreSQL frontend

参数统一查阅[配置与参数参考](../../reference/configuration.md)。规范名称已接入；旧 CLI/环境/实例字段兼容，PG 设置须按迁移表更新。

当前生产入口采用 Portal 引擎。职责和约束见[前端设计](../../design/frontend.md)；P05/P06 的历史实施与验证见[工作项索引](../../work-items/README.md)。本页不承诺完整 PostgreSQL 兼容。

## 一次部署、常驻运行

先按 README 执行 `python3 scripts/prepare_dev.py`，`build/test-runner/lemo_pg.so` 是 PG 扩展，不链接 DuckDB。需要 checksum-pinned PG 17.4 加仓库中的 Portal core 补丁，默认从独立依赖包消费；PG 路径从 runner 构建回执读取。输入须是实际存在的受支持 Parquet 文件。首次部署所需的演示数据和密码文件可按[首次部署教程](../getting-started.md)准备。以下命令从仓库根目录执行。

在第一个终端启动 master。

```sh
./build/test-runner/lemo master 127.0.0.1:19090 runs/master --master-shared-table orders=/absolute/orders.parquet --master-frontend-role "$(id -un)"
```

在第二个终端启动 Worker。

```sh
./build/test-runner/lemo worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker
```

待 Worker 注册后，在第三个终端部署 frontend、绑定表并查询。示例显式使用与 master 白名单相同的 PG 用户。

```sh
PG_DEPS=$(python3 -c 'import json; print(json.load(open("build/test-runner/test-runner.json"))["dependencies"]["pg"])')
./build/test-runner/lemo frontend pg init runs/frontend --frontend-pg-dependency-directory "$PG_DEPS" --frontend-pg-module-path "$PWD/build/test-runner/lemo_pg.so" --frontend-pg-master-endpoint 127.0.0.1:19090 --frontend-pg-password-file /secure/pg-password --frontend-pg-socket-directory /tmp/lemo-frontend --frontend-pg-port 55432 --frontend-pg-user "$(id -un)"
./build/test-runner/lemo frontend pg start runs/frontend --frontend-pg-password-file /secure/pg-password
./build/test-runner/lemo frontend pg bind runs/frontend --frontend-pg-binding-schema business --frontend-pg-binding-relation orders --frontend-pg-binding-source orders --frontend-pg-password-file /secure/pg-password
"$PG_DEPS/install/bin/psql" -X -W -v ON_ERROR_STOP=1 \
  -h /tmp/lemo-frontend -p 55432 -U "$(id -un)" -d postgres \
  -c 'SELECT SUM(amount) FROM business.orders'
```

密码文件由部署者准备，只含一行密码；工具不保存密码。init 缺省本地及主机认证均用 PG SCRAM，监听 127.0.0.1；后续可使用 PG 原生 `.pgpass`/`PGPASSFILE`，省略命令的密码文件参数。PG 用户缺省为当前系统用户，可在 init 指定 `--frontend-pg-user`，并在 master 配置相同的 `--master-frontend-role`。多角色可重复该选项；它仅是可信 frontend 角色白名单，不能替代 PG 认证、表权限或 RPC 认证。

init 只执行一次，复制构建模块、初始化 PG 数据目录、记录模块摘要和连接配置；start 常驻启动并首次安装函数/FDW，后续不重建。bind 通过 PG 原生函数读取 master 的固定来源 Schema，再创建空的 Foreign Table 映射，不导入业务数据。`status`/`stop` 管理该实例。普通查询不调用此 Python 工具、不启动子 PG。

Catalog 来源在 master 使用 `--master-legacy-catalog-endpoint ENDPOINT --master-catalog-table orders=CATALOG_NAME --master-extension-directory /absolute/.deps/duckdb_extensions`，当前此入口为 LocalFileIO Iceberg；绑定仍使用同一 bind 命令。PG 只持有映射和计划，不解析 Iceberg、不读取 Parquet，也不加载 DuckDB。

## 构建前端及模块边界

日常构建统一使用 `python3 scripts/prepare_dev.py`，模块位于 `build/test-runner/lemo_pg.so`。测试准备、注册检查与执行使用[统一测试入口](../../testing/runner.md)，例如按需用 `python3 scripts/run_tests.py --tests pg_adapter --list` 预览选择，再按所需阶段运行；不直接配置 CMake 或运行 CTest。

源码仍保留 `modules/frontend/postgres/service` 的独立 CMake 组合入口，但 runner 尚未提供独立 frontend-only 构建模式；它不作为另一套用户准备流程。生产模块不链接 DuckDB 或 libpq；CLI 的 compile-only libpq 客户端属于完整构建。模块分层见[前端设计](../../design/frontend.md)。

## 查询路径与权限

PG 解析、绑定、改写和原生初始规划后，frontend 保留真实 PG 初始计划，在 PortalStart 分派至独立引擎，经 adapter 转公共计划；业务不生成 CustomScan，不调用 PG Executor。权限在编译及实际执行时显式复核。首次取行重新取得固定读取上下文、核对 Schema、提交自有计划；master 按固定版本解析来源并沿用共享 Query/FIFO/Stage/Worker。常规远端结果在 Worker 解码成有界类型化批次，Master 转发批次并维护游标。PG 通过类型输入函数和原生协议返回结果。接口见[frontend–master 协议](../../reference/protocols/frontend-master.md)。

每个 Portal 提交一次；分次 Execute 继续拉取同一结果。后台只维持消费续租、不预取下一批；活 backend 挂起时保活，断线主动清理，进程死亡由默认 30 秒 master 消费租约兜底。`--query-result-consumer-lease-ms` 可配置不少于 2000 ms 的期限。停止 PG 用 fast shutdown 关闭事务和远端会话。

SQL 客户端直接连接常驻 PG；需要显式计划时，可由 `pg_catalog.lemo_compile(text)` 获取 NativeQuery，再通过 master 的计划提交接口交接。没有 Python、私有 PG 或 master 重新解析 SQL 的回退。


## 会话、事务与能力边界

SQL 支持范围统一见[能力矩阵](../../development/capabilities.md)，类型与错误语义见[参考](../../reference/sql-semantics.md)。这里仅规定服务使用边界。

业务读取仅允许 autocommit 或 `BEGIN READ ONLY`，且隔离级别为 READ COMMITTED。每次执行逐表取得固定读取上下文，单个查询不漂移到新 head；多个语句可看到不同业务版本，不承诺跨表原子快照或 PG REPEATABLE READ/Serializable。PG 本地事务仅管理 PG 元信息/会话；业务读取不会加入 PG 本地 WAL、锁或两阶段提交，PG COMMIT/ROLLBACK 不提交或回滚业务表写入。内部表新增受限自动提交 INSERT INTO … SELECT；它不加入 PG 本地事务，写入中断可能结果未知，需按操作 ID 核对，见[内部表使用说明](../tables/internal.md)。

缓存计划每次执行刷新 snapshot，但必须保持全部来源字段 ID、名称、类型和可空性。Schema 变化会拒绝，不会把旧计划套到新 Schema。管理员需同步 ALTER FOREIGN TABLE 映射、重新 PREPARE；不声称已经具备远端 Catalog 自动失效通知。普通 EXPLAIN 仅取元信息和规划，不提交计算。

Portal 接管、权限、取消和租约的有效合同见[前端设计](../../design/frontend.md)，不由服务部署成功外推当前组合制品、性能或其他平台已验收。

frontend 每个 backend 最多 32 个活动业务 Portal。每个 Portal 同时只消费一个批次，已消费的解码批次在请求下一批前释放；单个 wire 批次最多 1 MiB，解码容器开销另计。Master 保留最近一次批次用于重放。显式本地文件交付的读取实例、暂存及预算另见[结果读取设计](../../design/master.md#结果读取与重启目录)。wire 批次上限与 DuckDB 工作内存、进程 RSS 分别计量。

可用 `SELECT pg_catalog.lemo_execution_stats()` 查看当前 backend 的 Portal 启动/运行及业务 Executor 进入计数。该计数用于验证执行归属，不是查询性能指标。旧部署目录不能直接换入新模块；应使用新 PG 安装和新 frontend 目录初始化。

## 外部参数

PG 17.4 推断 `$1` 等参数类型，原生 Bind 负责文本/二进制解码。PortalStart 将绑定值复制为带类型常量后转换公共计划；不修改共享缓存计划，不在后端保存参数计划缓存。Bind/Describe 不提交，首次 Execute 提交一次，后续 Execute 消费同一次查询。

参数可用于已准入的表达式位置，具体类型/函数/查询形状见[能力矩阵](../../development/capabilities.md)。声明类型、转换和 NULL 性仍由同一 converter 推导；不能将早期参数切片的“仅来源列/聚合参数”限制套到后来已支持的表达式、窗口或子查询。

优先显式声明 PREPARE 参数类型；让 PG 推断时，依据所处运算符/函数签名确定。参数的 PG 类型是客户端表示：窄/无符号来源使用其明确拓宽映射；bytea 保留原始字节，业务参数最多 4096 字节；文本仍受公共表达式单值 16384 字节限制。无约束 NUMERIC 参数保留整值 DECIMAL(38,0) 契约，不接收小数或非有限值；不把这个限制误用于有精确 typmod 的来源或全部 DOUBLE 值。时间参数按各自类型边界检查，不能把 DATE 的有限公元范围套到所有时间类型。精确映射、传输与兼容差异见[类型设计](../../design/types.md#3-映射值与计算边界)和[语义差异](../../reference/type-semantics-differences.md)。内部 PARAM_EXEC 只有在已支持的有界转换中消解后才可准入，未处理形状拒绝。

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

先运行 `python3 scripts/prepare_dev.py` 获取与当前补丁及工具链匹配的独立依赖包和模块，再从 `build/test-runner/test-runner.json` 读取 PG 路径，使用新的 frontend 目录执行前述 init/start/bind。包身份变化不会覆盖旧依赖包，部署目录由操作者分别管理。`--pg-deps` 仅用于通过来源校验的现成只读安装，不负责修补旧安装；依赖包导入见[统一入口](../../testing/runner.md#编译缓存与固定依赖复用)。

当前新部署的 `frontend.json` 使用 `builtin_compatibility_revision=2`，包括 CONCAT_WS 单参数、多参数 COUNT 和仅供转换的标量基数签名。当前 PG 补丁也提供安全 SQL 表达式 UDF 的 inline-only API。旧部署不自动注册或迁移；须使用匹配的新 PG、模块和部署配置。原函数权限在规范化前保存，并在 Portal 使用时重新检查，不仅检查降低后的实现函数。
