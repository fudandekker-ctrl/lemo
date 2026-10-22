# 统一 SQL 入口

SQL 经完整 PG 17.4 分析、改写和规划，转换为 cspark 自有 BoundPlan，再生成分布式执行计划。默认 CLI、C++ API 和控制台已统一到同一个 PG 实现。明确拒绝不支持的语义，不使用旧 parser/binder 回退。

```sh
./build/cspark explain --table orders=runs/input/a.parquet --sql 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY user_id HAVING COUNT(*) > 0'
./build/cspark sql runs/query --table orders=runs/input/a.parquet --worker 127.0.0.1:9001 --sql 'SELECT SUM(amount) AS total FROM orders'
```

重复 `--table orders=FILE` 注册同一表多个文件；当前允许一个或两个注册来源；同一注册来源可自连接。Catalog 来源仍通过 `--catalog` / `--catalog-table` 固定快照，外部 Iceberg 通过 PG Catalog 工具生成绑定计划。显式 `--bound-plan FILE` 是已编译输入，不是另一套 SQL 实现。

支持 INTEGER/BIGINT/TEXT/BOOLEAN/DATE 来源，直接列投影、基础比较、AND/OR、NULL 判断，单字段分组、多 SUM/COUNT/MIN/MAX、受限 HAVING。SUM 采用 DECIMAL(38,0)，COUNT 为 BIGINT；空输入、NULL 和溢出规则见[聚合说明](pg-aggregation.md)。结果保存到新查询目录的 `result.parquet`；未指定全局 ORDER BY 不承诺顺序。

双来源单等值 INNER JOIN 支持列投影，以及 Join 后单键/全局 SUM/COUNT/MIN/MAX。两侧注册名不同或同一表自连接都保留独立关系身份；列名重叠时使用限定名，输出名须唯一。

```sh
./build/cspark sql runs/join-query --table orders=runs/input/a.parquet --table users=runs/input/users.parquet --worker 127.0.0.1:9001 --join-strategy shuffle --sql 'SELECT o.user_id, SUM(o.amount) AS total, COUNT(*) AS n FROM orders o JOIN users u ON o.user_id=u.user_id GROUP BY o.user_id'
```

`--join-strategy shuffle|broadcast-right|auto` 适用于双来源计划和显式 BoundPlan v3；单表拒绝非 shuffle 策略。Join HAVING、外连接、多等值键、DECIMAL 来源/算术、INSERT SELECT、AVG、多字段分组、任意 CAST/函数、全局 ORDER BY/LIMIT、CTE/子查询、DISTINCT 等明确拒绝。

运行时需要 Python 和预先准备的 PG 17.4：`python3 scripts/bootstrap_pg.py`。CMake 用 `-DCSPARK_PG_FRONTEND_DEPS=PATH` 指定，运行时同名环境变量可覆盖。每次编译只创建和停止自己的私有 PG，不使用用户已有数据库。源码入口与验证见[前端说明](frontend.md)。
