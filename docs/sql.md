# 有限 SQL 入口

SQL 经 `compile_sql(sql, catalog, partitions)` 编译成统一执行计划，再由现有网络 Coordinator 和 DuckDB Worker 执行。入口使用固定版本 libpg_query（PostgreSQL 17.4 parser）产生 Protobuf AST，C++ 转换器明确检查支持范围，再生成执行计划。没有手写 SQL 词法/语法解析，也不把整条查询作为单机计算回退。PG 语法支持不代表完整 PG 语义兼容。

## 运行

按 README 启动两个 Worker，并生成 `runs/input/a.parquet`、`b.parquet` 后：

```sh
./build/cspark explain \
  --table orders=runs/input/a.parquet --table orders=runs/input/b.parquet \
  --partitions 4 \
  --sql 'SELECT user_id, SUM(amount) AS total FROM orders WHERE amount >= 20 GROUP BY user_id'

./build/cspark sql runs/sql-sum \
  --table orders=runs/input/a.parquet --table orders=runs/input/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102 --partitions 4 \
  --sql 'SELECT user_id, SUM(amount) AS total FROM orders WHERE amount >= 20 GROUP BY user_id'

./build/cspark sql runs/sql-join \
  --table orders=runs/input/a.parquet --table users=runs/input/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102 \
  --sql 'SELECT o.user_id, o.amount AS order_amount, u.amount AS user_amount FROM orders AS o JOIN users AS u ON o.user_id = u.user_id WHERE o.amount > u.amount'
```

重复 `--table name=file` 将多个文件注册到同一表；注册名必须是小写、未引用标识符，未引用 SQL 标识符由 PG 折叠为小写，引用标识符保留大小写；支持 PG 注释和带引号的输出别名。CLI 会逐文件读取 Parquet 元信息并核对同表的列名、顺序和类型；支持 BIGINT、VARCHAR、BOOLEAN、DECIMAL，其他类型明确拒绝。扫描/投影不再要求固定列名；聚合支持任意受支持分组列和 COUNT 参数，SUM 参数目前要求 BIGINT；Join 支持两侧不同结构、同类型单列等值键。路径作为参数传递，支持空格和引号；文件在查询期间必须保持不变。结果在新查询目录的 `result.parquet`，计划在 `plan.txt`。跨主机使用 `--advertise-host HOST`。

`explain` 不需要 Worker、不创建查询作业，但会读取本地 Parquet 元信息，验证文件存在和结构一致，再展示逻辑计划与阶段图。它不扫描数据行，也不证明数据满足额外 NOT NULL 约束。元信息检查使用自动清理的临时目录。

## 支持范围

- 单表 `SELECT *` 或任意顺序的已有列投影，支持 `AS` 别名。
- `WHERE`：列、整数/DECIMAL 常量及 DATE 字面量的 `= <> != < <= > >=` 比较、`IS NULL` / `IS NOT NULL`、AND、OR、括号；AND 优先于 OR。支持负整数，遵守 DuckDB NULL 比较语义。
- 一项整数/DECIMAL `SUM(表达式)`、`COUNT(*)` 或 `COUNT(表达式)`；可按单个列分组，也可全局聚合。COUNT 忽略被计数列的 NULL；空输入全局 COUNT 为 0、SUM 为 NULL。
- 两表 `JOIN` 或 `INNER JOIN`，条件只能是两侧同类型列等值。Join 列必须加表名/别名限定；表别名可省略 `AS`。允许 Join 后过滤及列投影，保留重复匹配。
- 一条 SELECT，可带结尾分号。SQL 最长 64 KiB，SELECT 最多 1024 个目标，过滤表达式嵌套上限为 128。

输出名冲突必须用 AS 区分。SUM 使用 DECIMAL(38,s) 保留参数标度，整数 s=0，COUNT 输出 BIGINT；不保证行序。尚不支持字符串常量、表达式投影、多个聚合、聚合 Join、DISTINCT、ORDER BY、LIMIT、HAVING、子查询、Outer Join、DDL/DML 或多条语句。遇到超出范围的语法会在网络提交前报错。

## 执行与边界

单表过滤下推到每个源文件任务。SUM/COUNT 先做局部聚合，然后 Shuffle 并合并；全局聚合内部使用 NULL 分组键，确保空输入仍产生正确的一行结果。Join 沿用双边 Shuffle，过滤在分区内 Join 后执行。

SQL 计划的列选择、顺序、命名和 COUNT 类型转换在 Worker 执行，Coordinator 收集结果；普通扫描现在使用 ScanProject，在 Worker 完成投影和过滤，每文件产生一个结果，不额外 Shuffle。已有基础统计 Broadcast 选择（见后文），没有代价优化器或谓词跨 Join 下推。显式 C++ 计划仍是可信内部接口，允许自定义 SQL；严格语法限制针对 SQL CLI/编译器入口。

网络测试用真实 Worker 运行 19 种查询，每种检查 1、4 个分区，通过双向 EXCEPT ALL 对照单机 DuckDB。涵盖重复行、NULL、最小 BIGINT、超过 2^53 的 payload、空表、全局/分组 SUM/COUNT、过滤和 Join，另测试非法 SQL 拒绝、SQL CLI 和离线 EXPLAIN。原有失败重试测试继续覆盖共用执行路径；本轮不是跨物理主机或性能测试。

## 解析器依赖

`python3 scripts/bootstrap_pg_query.py` 下载固定提交 `1c1a32ed2f4c7799830d50bf4cb159222aafec48`（tag `17-6.1.0`），验证 SHA-256 后构建静态库。源码和许可证保留在 `.deps/pg_query/`。依赖自带 protobuf-c，正常构建无需安装 protobuf 编译器或 PostgreSQL 服务。已下载的归档可用 `--archive PATH` 离线安装。上游：[libpg_query](https://github.com/pganalyze/libpg_query/tree/1c1a32ed2f4c7799830d50bf4cb159222aafec48)。

前端现通过 `bind_sql` 产生独立 LogicalPlan，再用 `lower_logical_plan` 生成物理计划；EXPLAIN 先打印逻辑层，再打印阶段图。C++ TableCatalog 的值为 TableDefinition（files + schema），CLI 文件注册自动发现实际结构；按列顺序分配查询内 ID，nullable 保守标记为 true。C++ 目录的自定义结构已可用于单表扫描/过滤/投影；聚合和 Join 均使用通用 Schema；Join 左右输入分别验证。迁移边界见 [前端说明](frontend.md)。

ScanProject 的网络测试另覆盖自定义列名和 VARCHAR/BOOLEAN/DECIMAL，多文件重复输入、输出顺序与重复行，任务 Schema 编解码，源文件类型不符和 NOT NULL 违约不得发布最终结果。CLI 已自动发现结构，C++ TableDefinition 仍可显式提供 ID 和 NOT NULL 合约。

## 自定义列的命令行查询

```sh
./build/cspark explain --table products=/data/products.parquet   --sql 'SELECT label AS name, price, enabled FROM products WHERE id >= 2 OR label IS NULL'
./build/cspark sql runs/products-query --table products=/data/products.parquet   --worker 127.0.0.1:9101 --worker 127.0.0.1:9102   --sql 'SELECT label AS name, price, enabled FROM products WHERE id >= 2 OR label IS NULL'
```

示例输入列为 `id BIGINT, label VARCHAR, enabled BOOLEAN, price DECIMAL(12,2)`。同一文件重复注册保留重复行，只做一次结构读取；空文件也检查其结构。结构读取仅适用于本地 Parquet，远程存储与持久 Schema ID 由后续 FileIO/Catalog 阶段实现。

通用聚合的补充网络测试覆盖 VARCHAR、BOOLEAN、DECIMAL 分组，BIGINT SUM、VARCHAR COUNT、NULL 组、过滤后空输入以及多文件重复行；分别运行 1、4 个分区，公开 SQL CLI 也核对字符串分组结果。Hash 协议固定 DuckDB v1.4.3。


## 显式 Broadcast Join

sql、explain 和 insert 接受 `--join-strategy shuffle|broadcast-right|auto`，默认 shuffle。C++ compile_sql/compile_insert_sql/lower_logical_plan 的 JoinStrategy 参数提供同样选择。broadcast-right 目前仅支持已有的 INNER equi join，不含 Join 的 SQL 显式指定广播会被拒绝。

广播计划按源文件轮转分配左侧 probe 输入，既不按连接键重分区，也不把右侧复制成 P 个文件。右侧每个源任务以 BroadcastRows 发布一个完整结果（partition 0），每个 Join 任务引用全部右侧结果；左侧各行只进入一个 Join 任务。没有左侧文件分配的分区不创建 Join 任务，显式空表仍通过类型化空文件保持契约。EXPLAIN 显示 file_round_robin 和 broadcast_rows。

例：在原 sql/explain/insert 参数中加入 `--join-strategy broadcast-right`，查询使用 `SELECT l.user_id,r.amount FROM orders l JOIN users r ON l.user_id=r.user_id`。应使用已知较小的右表；显式 broadcast-right 不应用自动阈值；auto 的规则见下文，目前没有左右交换。全量右表会被每个 probe 任务读取，尚无 Worker 级广播缓存或网络传输次数保证；左侧仍经过 ScanProject 中间文件。实际成本包括右侧大小乘以 Join 任务数，不能声称每 Worker 只传一次。


## Footer 统计与自动 Join 策略

本地 discover_parquet_table 和 Iceberg 固定快照扫描通过 DuckDB v1.4.3 的 parquet_file_metadata 读取行数与文件字节数，不扫描数据行。统计和文件集合保存在同一个 TableDefinition；Iceberg 仅统计该快照的 live 文件，不包含 DELETED 或历史快照文件。初始/删除后的空表为零行零字节；本地重复注册同一文件保留 bag 语义，其行数/字节数重复计入，但 footer 只读取一次。累加溢出拒绝，不回绕为小表。S3 会增加 footer 元信息访问，未声称零额外请求。

`--join-strategy auto` 在 Join 右侧统计完整且同时满足下列条件时使用 BroadcastRight，否则使用 Shuffle：

- 存储字节数不超过 8 MiB；
- 行数不超过 100000；
- 右侧存储字节数 × probe 任务数不超过 64 MiB。

probe 任务数取左侧输入文件数与指定分区数的较小值，类型化空源视为一个输入。乘积检查采用除法避免溢出。EXPLAIN 显示右侧行数、存储字节数、probe 数、阈值和最终选择；统计未知明确回退 Shuffle。auto 可用于非 Join 查询，不改变其计算计划。默认仍为 shuffle，可显式 broadcast-right 覆盖自动策略。

这些是基于完整输入文件集合的规划统计：不估算过滤选择率、键基数、倾斜、解压后大小或哈希表内存，也不包含网络协议、重试和中间文件开销；64 MiB 是规划复制量阈值，不是内存安全保证或实测网络上限。本地文件在规划后须保持稳定，自行构造或改变 TableDefinition 的调用方应同时更新/清除 statistics，未知统计不要写成零。

Q6 增加乘法、BETWEEN、DATE/INTEGER 和精确数值比较，后续算术扩展增加数值加减法，详细类型与溢出约束见 [Q6 实现](tpch-q6.md)。
