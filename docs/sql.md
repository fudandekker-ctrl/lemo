# 统一 SQL 入口

SQL 经完整 PG 17.4 分析、改写和规划，转换为 cspark 自有 BoundPlan，再生成分布式执行计划。正常业务使用常驻 PG 协议入口；C++ API / CLI explain 通过 `CSPARK_FRONTEND_DSN` 调用同一服务的 compile-only 接口，显式 BoundPlan 则复用已编译输入。部署及事务边界见[常驻 frontend](resident-frontend.md)。明确拒绝不支持的语义，不使用旧 parser/binder 回退。

```sh
./build/cspark explain --table orders=runs/input/a.parquet --sql 'SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY user_id HAVING COUNT(*) > 0'
./build/cspark sql runs/query --table orders=runs/input/a.parquet --worker 127.0.0.1:9001 --sql 'SELECT SUM(amount) AS total FROM orders'
```

重复 `--table orders=FILE` 注册同一表多个文件；常驻入口最多 128 个关系来源；同一注册来源可自连接。Catalog 来源仍通过 `--catalog` / `--catalog-table` 固定快照，外部 Iceberg 通过 PG Catalog 工具生成绑定计划。显式 `--bound-plan FILE` 是已编译输入，不是另一套 SQL 实现。

支持 SMALLINT/INTEGER/BIGINT/REAL/DOUBLE/TEXT/BOOLEAN/DATE/DECIMAL(p,s) 来源，直接列投影、基础比较、AND/OR、NULL 判断，多字段分组、多 SUM/COUNT/MIN/MAX/AVG 与 HAVING。整数/DECIMAL 的 SUM 采用 DECIMAL(38,s)（整数输入 s=0），DOUBLE 的 SUM 保持 DOUBLE，COUNT 为 BIGINT；空输入、NULL 和溢出规则见[聚合说明](pg-aggregation.md)。结果保存到新查询目录的 `result.parquet`；未指定全局 ORDER BY 不承诺顺序。

BLOB来源映射PG bytea（OID17），保留任意字节及空BLOB/NULL区别，支持既有比较、分组/Join键和排序。业务字面量/参数最多4096原始字节；返回仍受行/批次字节上限约束，一般文本CAST、二进制函数及外部格式未开放，见[BLOB范围](work-items/blob-type.md)。

UUID来源已接Parquet及PG原生uuid（OID2950），支持投影、类型化NULL/字面量/参数、同型比较、COUNT/分组/去重、Join键与排序；参数和结果均可使用PG原生二进制格式。一般文本列CAST、UUID生成函数、PG UUID MIN/MAX重载及外部格式读写未开放，完整范围见[UUID接入](work-items/uuid-type.md)。

DECIMAL 映射使用精确 NUMERIC(p,s)，精度或小数位改变时拒绝旧映射；原样投影、排序及 SUM/MIN/MAX 保持精度规则，四则算术、CASE/COALESCE 及数值 CAST 已接入。原始 SQL 与类型不改写，见[算子扩展记录](work-items/operator-extension.md)。

多来源 INNER JOIN 可组合，支持多个等值键和残余过滤、Join 后多键/全局聚合与 HAVING。不同表及同一表自连接都保留独立关系身份；列名重叠时使用限定名，客户端结果标签允许重复；内部Schema保持唯一名称，字段引用按稳定ID处理。

已有公共类型范围内的 INNER/LEFT/RIGHT/FULL 支持 `JOIN … USING` 和 `NATURAL JOIN`。合并列按 PG 的 USING 列表/NATURAL 列序输出，随后是左、右非合并列；FULL 合并键保留 COALESCE，NULL 键互不匹配，重复行保留。支持限定输入列、Join/USING 别名和已有派生关系；无共同列 NATURAL 沿 PG 无键连接语义执行。见 [USING/NATURAL 记录](work-items/join-using-natural.md)。

```sh
./build/cspark sql runs/join-query --table orders=runs/input/a.parquet --table users=runs/input/users.parquet --worker 127.0.0.1:9001 --join-strategy shuffle --sql 'SELECT o.user_id, SUM(o.amount) AS total, COUNT(*) AS n FROM orders o JOIN users u ON o.user_id=u.user_id GROUP BY o.user_id'
```

正常 PG 输出 BoundPlan v4 类型化算子图；显式共享根使用 v5；显式 v1/v2/v3 计划保持兼容。`--join-strategy shuffle|broadcast-right|auto` 可选择 Join 分布；v4 的 auto 当前保守采用 Hash。全局 ORDER BY 支持多字段、升降序与 NULLS FIRST/LAST；LIMIT/OFFSET 支持非负整数及外部参数，LIMIT NULL 表示无限制。当前 Gather 到一个最终任务完成排序/截断，直接有限Sort→Limit可先按v24 LocalTopK裁剪分区候选，再完成原全局排序/截断；无一般分布式范围排序。AVG 与 `/` 返回 DOUBLE；CASE 的分支统一为公共结果类型，数值 CAST 支持 INTEGER/BIGINT/DOUBLE/DECIMAL(p,s)。PG SQL 的浮点类型拼写为 `double precision`。标量白名单支持固定列表 IN/NOT IN、NOT、文本 SUBSTRING（二/三参数）与 CONCAT、LIKE/NOT LIKE（含 ESCAPE）；动态数组及任意类型转文本不开放。支持普通 FROM 子查询和安全内联非递归 CTE：默认不可变多引用或显式 NOT MATERIALIZED 的非易变 SELECT；逐层保留字段位置、类型/NULL 及排序/LIMIT。显式 MATERIALIZED 的不可变非递归 SELECT 已接查询内共享根；一般自动公共子计划复用、超出当前契约的关联/表达式子查询、未开放的排名函数/偏移滑动窗口、一般函数、非数值 CAST 仍拒绝；普通 DISTINCT、外连接和集合运算见下文当前范围。详细边界见[作用域交付](work-items/relational-scopes.md)。PG 解析/常量折叠与节点内计算仍有语义差异，见[独立记录](type-semantics-differences.md)。

常驻 PG 另支持注册内部 Parquet 表的受限自动提交 `INSERT INTO … SELECT`：按目标顺序提供全部列且类型精确匹配，仅 writable autocommit、READ COMMITTED；VALUES、RETURNING、UPDATE/DELETE、显式或多语句写事务仍拒绝。上述 `cspark sql` SELECT 示例不代表通用写入入口，独立 Iceberg 服务也未开放 PG 直接 INSERT。部署、权限及提交回执见[内部表读写](internal-tables.md#常驻-pg-的内部表读写)。

运行时需要常驻固定 PG 17.4 服务及其 Foreign Table 映射；配置 `CSPARK_FRONTEND_DSN` 为原生 libpq DSN，并让上述 SQL 中的表名/Schema 与已部署映射一致。重复 `--table` 的来源名称和固定 Schema/snapshot 必须与服务返回绑定匹配。Python 只用于一次 bootstrap/部署与历史 fixture；逐查询私有 PG 仅 `CSPARK_PRIVATE_PG_DEBUG=1` 明确启用。源码边界见[前端说明](frontend.md)。


纯 RANK/DENSE_RANK/ROW_NUMBER 窗口允许已有类型和表达式范围内的 ROWS/RANGE/GROUPS/EXCLUDE 帧，排名仍按分区和排序计算。混合聚合继续检查聚合帧支持范围；聚合GROUPS/EXCLUDE另沿v48接通；RANGE值偏移与其他窗口函数仍按[能力矩阵](development/sql-capabilities.md)逐项补齐。见[排名帧记录](work-items/ranking-and-distinct.md)。

`DISTINCT ON` 按键域和 ORDER BY 选取一条完整行，NULL 键归同一域；非键列不会被独立聚合。没有 ORDER BY 或有并列时选中行不保证稳定，PG 的 ORDER BY 前缀检查仍适用；临时排名字段不对外返回。见[选首行记录](work-items/ranking-and-distinct.md)。

LAG/LEAD 支持已有类型的一至三个参数、INTEGER 正/零/负/NULL 偏移及当前行默认值。目标行存在且为 NULL 时仍返回 NULL；仅目标越界时使用默认值。v50支持已有表达式范围内的可失败参数按需执行，与同spec聚合/排名共享行顺序；NULL offset不计算value/default，仅越界计算当前行默认值。IGNORE NULLS和其他新类型未开放。详见[当前契约](design/README.md#lag-lead-v45)与[验证](work-items/sql-foundations.md)。

## UNION ALL

正常 PG 路径支持来源绑定及已有算子范围内的 UNION ALL，可用于 FROM 派生表和安全内联 CTE。分支按列位置统一公共类型/可空性，重复行不去重；分支与外层 ORDER BY/LIMIT 独立保留，Union 自身不承诺顺序。普通 SELECT DISTINCT 与 UNION DISTINCT 使用完整分组去重，NULL 属同组；INTERSECT/EXCEPT 的 DISTINCT/ALL 已接通，按完整双 Gather 行域保留 NULL 与重复次数。精确共同DECIMAL超过38仍拒绝；v52已接VALUES/无来源常量与业务来源混合分支。内部采用已有 UnionAll/Narrow/Stage，不引入 SQL 回退或共享计算；证据见[交付记录](work-items/architecture-evolution.md#union-all-slice)。

## LOWER / ROUND 与去重增量

显式SMALLINT/INTEGER/BIGINT CAST在除法、派生列、CASE和聚合输出重定型后仍保留，结果列及Describe使用显式目标类型。根查询GROUP BY分别保留“先CAST再分组”和“先分组再CAST”的域；不满足重定型后分组条件的SELECT/HAVING报错。嵌套重定型分组CAST等限制见[缺口清单](development/sql-foundations.md)，转换仍采用既有精度、溢出及ties-even规则。

LOWER 按 C locale 仅转换 ASCII A—Z，非 ASCII 保持，保留 NULL。ROUND 支持数值单参数和带整数 scale 的形式；DECIMAL scale 必须非 NULL 固定整数，动态 DECIMAL scale 拒绝。INTEGER/DOUBLE 允许执行期 scale；PG 原生单参 FLOAT8 ROUND 保持 ties-to-even，NUMERIC 签名保持 ties-away；来源和 SQL 保持原样，PG 自身不支持的函数签名仍在绑定时报错。Statement/Portal 描述、原始 99 条结果和限制见[持续补齐记录](work-items/architecture-evolution.md#operator-completion)，类型差异见[独立说明](type-semantics-differences.md)。

当前无排序整分区 SUM/COUNT/MIN/MAX 窗口已接通（LocalPlan v7，先 Gather 单任务），保留明细行与类型/NULL；移动ROWS与GROUPS/EXCLUDE已沿v19/v48接通，RANGE值偏移仍待补；v10 的累计 frame 与 v11 排名增量见下文。见[设计与范围](design/README.md#whole-partition-window)。

LocalPlan v8 已接无排序整分区 AVG 和数值 ABS，保留来源类型，AVG 输出可空 DOUBLE；v10/v11 的累计窗口与排名范围见下文。见[本批设计](design/README.md#window-average)。

LocalPlan v9 已接 RANK 分区/排序/peer 跳号语义，先 Gather 单任务，输出非空 BIGINT；其他排名函数与有序聚合 frame 不由此开放。见[本批设计](design/README.md#rank-window)。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，移动ROWS与GROUPS/EXCLUDE已沿v19/v48接通，RANGE值偏移仍待补。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](design/README.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。同spec混合排名/聚合已接通，PERCENT_RANK/CUME_DIST见v46；移动ROWS和GROUPS/EXCLUDE见v19/v48，NTILE与RANGE值偏移仍待补；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集、子查询与CTE的当前范围见[能力矩阵](development/sql-capabilities.md)。

FIRST_VALUE/LAST_VALUE/NTH_VALUE已沿LocalPlan v49接入当前整分区、ROWS、无偏移RANGE、GROUPS和EXCLUDE帧，保留输入类型及NULL；NTH使用当前行INTEGER索引，NULL/越界返回NULL，非正数报错。v51开放已有受控可失败表达式的按需求值：value只在所选帧行计算，index在当前行计算，NULL索引/越界/空帧不访问value；具体范围见[帧取值契约](design/README.md#frame-values-v49)与[能力矩阵](development/sql-capabilities.md)。


共享CTE的当前契约与验证见[标准设计](design/README.md#cte-materialized-sql)。MATERIALIZED是PG前端的显式保留控制，不表示Spark采用相同SQL语法；C++ master保留全局规划/调度/AQE职责。共享根保留完整求值域，未引用定义不执行；一般STABLE/volatile/递归/修改仍拒绝，不能通过该语法运行任意UDF。默认CTE继续安全内联；原始99仍有空关系计划和超时缺口，不通过改写原SQL放宽验收。

不相关EXISTS/NOT EXISTS的InitPlan已转换为自有存在性关系，按行判断，NULL值不等于空集，结果BOOLEAN NOT NULL；多列输入、全局聚合与原LIMIT/OFFSET保持。条件CASE/COALESCE内的可失败EXISTS仍明确拒绝，需补参数需求域，见[契约](design/README.md#exists-initplan)与[持续清单](development/sql-foundations.md)。

LocalPlan v35支持PG恒假Result的类型化空关系与无来源图，COUNT全局空初值、普通分组/ROLLUP、集合/外连接/标量及权限界限见[空关系契约](design/README.md#empty-relation-v35)；非空literal/VALUES沿[v52](design/README.md#literal-relation-v52)接入，保留完整列定型、NULL/重复与既有表达式门禁；内部子查询参数、LATERAL和未开放日期转换等限制见[缺口清单](development/sql-foundations.md)。

TIMESTAMP来源映射PG timestamp without time zone（OID1114），固定微秒；保留NULL、BC与正负infinity。支持既有同型比较、分组/Join键、排序和MIN/MAX；不自动接收TIMESTAMP_S/MS/NS；TIMESTAMPTZ是独立类型。前端映射只接受缺省精度或timestamp(6)，其他精度需后续独立契约，见[TIMESTAMP范围](work-items/timestamp-type.md)。

TIME（OID1083）固定微秒，区分00:00:00和24:00:00；TIMESTAMPTZ（OID1184）保留UTC时间点，由PG会话TimeZone决定客户端显示，不保留输入的原始偏移量或命名时区。支持原生键操作和MIN/MAX，外表精度只接受缺省或6；TIMETZ、INTERVAL及时间函数族未开放，见[TIME/TIMESTAMPTZ范围](work-items/temporal-types.md)。

TINYINT/UTINYINT/USMALLINT/UINTEGER/UBIGINT来源保留原生类型；PG外表分别声明SMALLINT/SMALLINT/INTEGER/BIGINT/NUMERIC(20,0)，扫描边界显式CAST后按PG可见的较宽域计算。UBIGINT最大值18446744073709551615精确保留；不把它转为BIGINT或DOUBLE。原生新整数算术函数族尚未开放，不承诺PG表达式具备原始窄/无符号域的溢出行为。[实现边界](work-items/integer-types.md)，[剩余类型](development/sql-capabilities.md#remaining-types)。
