# 常驻 PostgreSQL frontend

当前生产入口采用 P06 Portal 引擎，P05 是旧路径历史证据。标准职责和约束见[设计 3.1](design/README.md#31-常驻-pg-frontend实现约束)；实现与验证记录见[P05](work-items/P05-resident-frontend.md)。本页不承诺完整 PostgreSQL 兼容。

## 一次部署、常驻运行

先按 README bootstrap 固定的 PG 17.4 / DuckDB 并构建，`build/cspark_pg.so` 是 PG 扩展，不链接 DuckDB。需要 checksum-pinned PG 17.4 加仓库中的 Portal core 补丁，默认安装到 `.deps/pg-portal`，原 `.deps/pg` 保留。以下各个常驻角色在各自终端启动；输入须是实际存在的受支持 Parquet 文件：

```sh
./build/cspark coordinator-serve 127.0.0.1:19090 runs/master --table orders=/absolute/orders.parquet --frontend-role "$USER"
./build/cspark join-worker 127.0.0.1:19090 127.0.0.1:19091 runs/worker
python3 scripts/pg_frontend.py init runs/frontend --master 127.0.0.1:19090 --password-file /secure/pg-password --socket-dir /tmp/cspark-frontend --port 55432
python3 scripts/pg_frontend.py start runs/frontend --password-file /secure/pg-password
python3 scripts/pg_frontend.py bind runs/frontend --schema business --relation orders --source orders --password-file /secure/pg-password
psql 'host=/tmp/cspark-frontend port=55432 dbname=postgres' -c 'SELECT SUM(amount) FROM business.orders'
```

密码文件由部署者准备，只含一行密码；工具不保存密码。init 缺省本地及主机认证均用 PG SCRAM，监听 127.0.0.1；后续可使用 PG 原生 `.pgpass`/`PGPASSFILE`，省略命令的密码文件参数。PG 用户缺省为当前系统用户，可在 init 指定 `--user`，并在 master 配置相同的 `--frontend-role`。多角色可重复该选项；它仅是可信 frontend 角色白名单，不能替代 PG 认证、表权限或 RPC 认证。

init 只执行一次，复制构建模块、初始化 PG 数据目录、记录模块摘要和连接配置；start 常驻启动并首次安装函数/FDW，后续不重建。bind 通过 PG 原生函数读取 master 的固定来源 Schema，再创建空的 Foreign Table 映射，不导入业务数据。`status`/`stop` 管理该实例。普通查询不调用此 Python 工具、不启动子 PG。

Catalog 来源在 master 使用 `--catalog ENDPOINT --catalog-table orders=CATALOG_NAME --extensions /absolute/.deps/duckdb_extensions`，当前此入口为 LocalFileIO Iceberg；绑定仍使用同一 bind 命令。PG 只持有映射和计划，不解析 Iceberg、不读取 Parquet，也不加载 DuckDB。

## 独立构建前端

已准备固定 PG 17.4 后，可仅构建前端及必需公共库，无需配置 DuckDB、SQLite、CURL 或 Python：

```sh
cmake -S services/frontend -B build/frontend-only -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build/frontend-only
ctest --test-dir build/frontend-only --output-on-failure
```

制品为 `build/frontend-only/frontend/cspark_pg.so`。部署时给 init 增加 `--module /absolute/build/frontend-only/frontend/cspark_pg.so`；master/worker 仍另行部署。独立 CTest 仅验证 adapter，不代替真实 PG/master/worker 集成验证。根入口也支持 `-DCSPARK_FRONTEND_ONLY=ON`，应使用独立构建目录。

生产模块不链接 libpq；CLI compile-only 客户端及历史 debug 编译工具在完整构建中保留。模块分层和公共契约边界见[前端整体设计](design/frontend.md)。

## 查询路径与权限

PG 解析、绑定、改写和原生初始规划后，frontend 保留真实 PG 初始计划，在 PortalStart 分派至独立引擎，经 adapter 转公共计划；业务不生成 CustomScan，不调用 PG Executor。权限在编译及实际执行时显式复核。首次取行重新取得固定读取上下文、核对 Schema、提交自有计划；master 按固定版本解析来源并沿用共享 Query/FIFO/Stage/Worker。结果在 master 转成有界类型化批次，由 PG 类型输入函数和原生协议返回；PG 不执行本地业务扫描。接口见[frontend–master 协议](frontend-master-protocol.md)。

每个 Portal 提交一次；分次 Execute 继续拉取同一结果。后台只维持消费续租、不预取下一批；活 backend 挂起时保活，断线主动清理，进程死亡由默认 30 秒 master 消费租约兜底。`--consumer-lease-ms` 可配置不少于 2000 ms 的期限。停止 PG 用 fast shutdown 关闭事务和远端会话。

原有 C++ `bind_sql` 默认通过 `CSPARK_FRONTEND_DSN` 和 libpq 调用常驻 compile-only 函数，复核调用方的固定来源，无 Python/私有 PG 回退。缺少 DSN 明确报错。`cspark explain --table ... --sql ...` 可走此路径；普通查询优先用 psql/libpq 直接连接 frontend。

C++ 默认入口的历史私有编译回退仅 `CSPARK_PRIVATE_PG_DEBUG=1` 可用；手工 Python 适配工具保留为历史开发 fixture，不由正常服务调用；历史 CTest 明确开启该兼容 fixture，生产 `pg_resident` 禁止此标志。master 旧 SQL 接口也需显式 `--sql-compat on`，不作为正常执行链路。

## 当前能力与边界

| 范围 | 当前行为 |
|---|---|
| Simple Query | 受支持的扫描/投影、WHERE、多键分组、SUM/COUNT/MIN/MAX/AVG/HAVING、数值算术/CAST、CASE/COALESCE、多来源内等值 Join（含自 Join、多个等值条件）、全局 ORDER BY、LIMIT/OFFSET |
| Extended Query | Parse/Bind/Describe/Execute、外部参数类型推断和文本/二进制绑定、限行挂起及继续、缓存计划；SQL PREPARE/EXECUTE 同样支持参数，各 Portal 绑定独立 |
| 类型 | 来源 INTEGER/BIGINT/TEXT/BOOLEAN/DATE/DOUBLE，另支持 DECIMAL(p,s) 原样投影、NULL 判断、排序及聚合（精确 NUMERIC typmod 映射，含四则算术及数值 CAST）；NULL 保留，整数/DECIMAL 的 SUM 为 cspark DECIMAL(38,s)，整数输入 s=0，以 PG NUMERIC 暴露；DOUBLE SUM 保持 DOUBLE；不采用 PG SUM(int4) 的 int8 上限；Date 字面量转 ISO，不依赖 DateStyle；文本限 C collation |
| TINYINT / 无符号整数 | 来源原生，扫描显式拓宽到PG有符号整数/NUMERIC(20,0)，保留完整值域，见[映射及运算边界](work-items/integer-types.md) |
| TIME / TIMESTAMPTZ | 微秒TIME/OID1083；UTC时间点/OID1184，原生参数/结果、键操作、MIN/MAX；客户端按PG会话时区显示，见[完整边界](work-items/temporal-types.md) |
| TIMESTAMP | 无时区微秒、OID1114；NULL/BC/infinity，文本/二进制参数和返回、既有键操作及MIN/MAX，见[完整边界](work-items/timestamp-type.md) |
| BLOB / bytea | 原生bytea/OID17；Parquet任意字节、空与NULL、文本/二进制参数、原生协议返回和既有键操作；字面量/参数4096字节，见[完整边界](work-items/blob-type.md) |
| UUID | 原生uuid/OID2950；Parquet来源、常量与类型化NULL、文本/二进制参数及返回、比较/分组/Join键/排序；一般文本列CAST和新函数重载未开放，见[范围](work-items/uuid-type.md) |
| 错误与取消 | 保持 PG 原生解析/权限/取消 SQLSTATE；远程状态保留有界诊断，无法结构化归因时 XX000；传输故障 08006，不按错误字符串猜测重试语义 |
| 本地 PG 路由 | 系统目录、会话设置和必要的本地表达式；普通本地用户关系及用户函数在改写/内联前递归拒绝，工具命令不能把业务结果写入 PG 本地表；业务 FDW 逃逸到本地执行明确拒绝 |
| 内部表写入 | 受限 autocommit INSERT INTO … SELECT，目标须注册为内部表；原子回执后返回行数，见[内部表](internal-tables.md) |
| 尚未支持 | VALUES/RETURNING/UPDATE/DELETE、多语句/跨表事务、物化 CTE、关联/表达式子查询、窗口/外连接/一般函数、COPY、CTAS/SELECT INTO/物化视图、DO/CALL、本地数据表创建、WITH HOLD/SCROLL；无完整 JDBC/PG 兼容承诺 |

业务读取仅允许 autocommit 或 `BEGIN READ ONLY`，且隔离级别为 READ COMMITTED。每次执行逐表取得固定读取上下文，单个查询不漂移到新 head；多个语句可看到不同业务版本，不承诺跨表原子快照或 PG REPEATABLE READ/Serializable。PG 本地事务仅管理 PG 元信息/会话；业务读取不会加入 PG 本地 WAL、锁或两阶段提交，PG COMMIT/ROLLBACK 不提交或回滚业务表写入。内部表新增受限自动提交 INSERT INTO … SELECT；它不加入 PG 本地事务，写入中断可能结果未知，需按操作 ID 核对，见[内部表使用说明](internal-tables.md)。

缓存计划每次执行刷新 snapshot，但必须保持全部来源字段 ID、名称、类型和可空性。Schema 变化会拒绝，不会把旧计划套到新 Schema。管理员需同步 ALTER FOREIGN TABLE 映射、重新 PREPARE；不声称已经具备远端 Catalog 自动失效通知。普通 EXPLAIN 仅取元信息和规划，不提交计算。

当前聚焦证据来自 macOS ARM64 回环网络；包括真实 psql/libpq、SCRAM/权限、Portal 挂起、取消/timeout/子事务清理、Worker 替换、断线、backend SIGKILL 和 master 不可达。真实 Catalog 版本竞态、缓存 Schema 拒绝、提交/取批响应丢失、提交未知及完成竞态也已聚焦验证；P05 历史完整回归 49/49 仅属于旧路径；新路径最终完整回归 50/50 通过，见 [P06](work-items/P06-result.md)。未做缓存复用、AQE、性能基线、物理多主机或新的 Linux 常驻服务验证。

frontend 每个 backend 最多 32 个活动业务 Portal。每个 Portal 同时只消费一个批次，已消费的解码批次在请求下一批前释放；单个 wire 批次最多 1 MiB，解码容器开销另计。master 游标保留最近编码批次、一个待发行和一个 DuckDB chunk，构造下一批时短暂共存新旧编码；结果实例配置共享 64 MB 内存预算。DuckDB 预算不是进程 RSS 硬上限，chunk 的原生分配不等于 wire 上限；未做堆峰值/容量或性能基线测量。

可用 `SELECT pg_catalog.cspark_execution_stats()` 查看当前 backend 的 Portal 启动/运行及业务 Executor 进入计数。该计数用于验证执行归属，不是查询性能指标。旧部署目录不能直接换入新模块；应使用新 PG 安装和新 frontend 目录初始化。

## 外部参数

PG 17.4 推断 `$1` 等参数类型，原生 Bind 负责文本/二进制解码。PortalStart 将绑定值复制为带类型常量后转换公共计划；不修改共享缓存计划，不在后端保存参数计划缓存。Bind/Describe 不提交，首次 Execute 提交一次，后续 Execute 消费同一次查询。

参数用于已有 WHERE、内连接条件/过滤、布尔组合、NULL 测试、HAVING 及 LIMIT/OFFSET。SELECT 输出仍仅来源列或支持聚合，聚合参数仍须来源列。支持 int4/int8、boolean、uuid/bytea（文本/二进制；bytea业务参数最多4096字节）、C collation text、有限 date（公元 1—9999 年），以及已有 DECIMAL(38,0) 可表达的整值 NUMERIC（包括二进制 numeric）。不支持类型、内部执行参数、分数 numeric、NaN/Infinity 和超范围日期明确拒绝；NULL 保留类型。字符串仍受公共计划单值 16384 字节限制。日期输入由 PG 按会话 DateStyle 解码，出站规范化 ISO。

```sql
PREPARE ranged AS
  SELECT COUNT(*) FROM business.orders WHERE user_id >= $1 AND user_id < $2;
EXECUTE ranged(10, 20);
EXECUTE ranged(20, 25);
EXECUTE ranged(NULL, 25);
DEALLOCATE ranged;
```

实现、验证和平台边界见 [P07](work-items/P07-bound-parameters.md)。

T02 新增内部表 SELECT/受限自动提交 INSERT SELECT：真实常驻 PG、master、Worker、内部 transaction 和独立 Parquet oracle 已验证，未使用私有 PG debug。完整回归首轮 57/58，唯一既有 scheduler_retry 进程观测断言单项原码复验通过；详情与剩余限制见 [T02](work-items/T02-resident-internal-tables.md)。

普通 FROM 子查询与安全内联非递归 CTE 已接通；默认单引用或显式 NOT MATERIALIZED、非易变 SELECT，保留内外层类型/NULL、排序和 LIMIT，详见[作用域交付](work-items/relational-scopes.md)。
