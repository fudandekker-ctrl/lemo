# TPC-H 能力基线与实施计划

> 2026-10-22 前端统一说明：本文旧 SQL 能力/复现记录属于历史版本。当前单表 PG 主线明确拒绝 Join、DECIMAL 来源/算术和 INSERT SELECT；底层执行/存储能力保留。当前入口及依赖见 [frontend.md](frontend.md)。

当前进展：Q6 已在真实生成数据上完成分布式结果对照，见 [Q6 实现与验证](tpch-q6.md)。以下矩阵保留改动前的审计基线，其余 21 条未宣称可执行。

## 结论与口径

2026-10-22：固定查询集的 **22/22 条 SQL 可被 PostgreSQL 17.4 parser 解析；22/22 在当前绑定入口的结构检查中被拒绝**。尚未进行真实 TPC-H Schema 绑定、物理计划或分布式执行；不能把这一结果称为跑通 TPC-H。

查询来自 [DuckDB v1.4.3 固定提交](https://github.com/duckdb/duckdb/tree/d1dc88f950d456d72493df452dabdcd13aa413dd/extension/tpch/dbgen/queries)，与项目计算内核版本一致。逐文件 URL/SHA-256 保存在 `scripts/tpch/query-manifest.json`，下载后不改 SQL。这里使用 DuckDB 的查询变体，例如 Q15 是 CTE；不是完整 TPC 官方规范、数据生成/刷新流程或可发布的认证成绩。版本与参数固定后再做性能比较，参见 [DuckDB TPC-H 说明](https://duckdb.org/docs/current/core_extensions/tpch)。

探针向 Binder 注册八个仅有占位结构的空关系，目的是越过“表不存在”，观察最先触发的结构限制；**占位结构不是 TPC-H Schema，不用于类型或执行验证**。本轮所有拒绝发生在实际列绑定之前。表中后续缺口由原始 SQL 与当前源码逐项对照推导，不是绕过首个错误后实测得到的全部错误列表。

## 22 条查询矩阵

全部 parser 通过；表中“首拒绝”为实测，后续列是实现规划。所有查询的物理计划和执行均未到达。

| 查询 | 首拒绝 | 继续推进所需的主要能力 |
| --- | --- | --- |
| Q1 | SELECT 子句（ORDER BY） | DATE/CAST、DECIMAL 算术和 SUM/AVG、多项聚合、双键分组、全局排序 |
| Q2 | SELECT 子句（ORDER BY/LIMIT） | 五表隐式连接、字符串/LIKE、相关标量 MIN 子查询、多键 Top-N |
| Q3 | SELECT 子句（ORDER BY/LIMIT） | 三表隐式连接、未限定列解析、日期/字符串、表达式聚合、三键分组、Top-N |
| Q4 | SELECT 子句（ORDER BY） | 日期、相关 EXISTS/半连接、分组后排序 |
| Q5 | SELECT 子句（ORDER BY） | 六表连接与多连接谓词、日期/字符串、算术聚合、排序 |
| Q6 | 需要列引用（SUM 的参数为乘法） | DATE/CAST、DECIMAL 常量与乘法、BETWEEN、DECIMAL 全局 SUM |
| Q7 | SELECT 子句（ORDER BY） | 派生表、六个关系实例、EXTRACT、日期范围、表达式聚合、多键分组 |
| Q8 | SELECT 子句（ORDER BY） | 派生表、八个关系实例、CASE、EXTRACT、多聚合与聚合后除法 |
| Q9 | SELECT 子句（ORDER BY） | 派生表、六表连接含复合关联条件、LIKE、EXTRACT、算术与多键分组 |
| Q10 | SELECT 子句（ORDER BY/LIMIT） | 四表连接、日期/字符串、DECIMAL SUM、多键分组、Top-N |
| Q11 | SELECT 子句（HAVING/ORDER BY） | 三表连接、表达式聚合、非相关标量聚合子查询、HAVING |
| Q12 | SELECT 子句（ORDER BY） | 隐式双表连接后聚合、CASE、IN 列表、日期、多项 SUM |
| Q13 | SELECT 子句（ORDER BY） | 派生表列别名、LEFT JOIN、ON 中残余谓词、NOT LIKE、两层聚合 |
| Q14 | FROM 必须只有一个源节点 | 隐式双表连接后聚合、CASE/LIKE、DATE、DECIMAL 算术、聚合结果表达式 |
| Q15 | SELECT 子句（WITH/ORDER BY） | CTE 与重复引用、分组别名、日期、表达式 SUM、标量 MAX 子查询 |
| Q16 | SELECT 子句（ORDER BY） | 隐式连接、COUNT DISTINCT、IN/NOT IN、LIKE/NOT LIKE、多键分组 |
| Q17 | FROM 必须只有一个源节点 | 隐式连接、相关标量 AVG、DECIMAL SUM/除法、字符串过滤 |
| Q18 | SELECT 子句（ORDER BY/LIMIT） | 三表连接、IN 聚合子查询及 HAVING、多键分组、Top-N |
| Q19 | FROM 必须只有一个源节点 | 隐式连接后聚合、OR 分支中的连接条件、IN/BETWEEN、算术与字符串 |
| Q20 | SELECT 子句（ORDER BY） | 嵌套 IN、相关 SUM、复合关联条件、LIKE、日期、排序 |
| Q21 | SELECT 子句（ORDER BY/LIMIT） | 多表连接、自相关 EXISTS/NOT EXISTS、非等值残余谓词、聚合及 Top-N |
| Q22 | SELECT 子句（ORDER BY） | 派生表、SUBSTRING、IN、标量 AVG、相关 NOT EXISTS、多项聚合 |

首个笼统错误不能代表唯一缺口：只放开 ORDER BY 检查并不能运行 Q1。真实数据入口还有独立限制：`src/table/table.cpp::parse_type` 目前只识别 BIGINT/VARCHAR/BOOLEAN/DECIMAL，不识别 DATE、INTEGER；不得通过把日期改为字符串、把查询删除子句或整体送入单机 DuckDB 来报告通过。

## 架构改动位置

- `include/cspark/common/schema.hpp`、`src/common/schema.cpp`、`src/table/table.cpp`：DATE 与实际输入整数类型；同步任务/计划编解码、DuckDB 输入输出校验。旧检查点兼容或显式版本拒绝必须一起处理。
- `include/cspark/common/expression.hpp`、`src/common/expression.cpp`、`src/frontend/sql.cpp`：类型化常量、CAST、算术、BETWEEN；精度/标度、NULL 和溢出规则必须显式定义。DuckDB 能执行某个表达式不代表 Binder 已支持它。
- `include/cspark/plan/logical.hpp`、`src/plan/logical.cpp`：从固定单 SELECT 结构迁移为可组合的 Scan/Filter/Project/Aggregate/Join/Sort/Limit 节点。先实现首批所需节点，后续再加入子查询、CTE、Semi/Anti/Outer Join。
- `src/plan/plan.cpp`、`src/plan/plan_codec.cpp`、`src/runtime/task_execution.cpp`：将节点降为已有 Stage/Task/Exchange；保留 attempt、Schema、固定快照、恢复与取消契约。

当前 `LogicalPlan` 只有一个 `group_key`，聚合枚举只有 SUM/COUNT，验证限定一到两个关系及单项聚合；物理生成器按固定查询形态分支。Q3 不能靠增加 parser 分支解决，需要可组合计划及连接后的聚合。

## 第一批实施顺序与验收

首批仍为 Q1/Q6/Q3，依赖顺序调整为 **Q6 → Q1 → Q3**：Q6 先提供类型与表达式基础，避免同时引入多表和排序。

| 步骤 | 具体交付 | 通过门槛 |
| --- | --- | --- |
| 1. 类型与表达式 | DATE、输入整数类型、DECIMAL 常量/乘法、日期 CAST、BETWEEN；协议同步 | 真实 Parquet 类型往返；比较边界/NULL/溢出；旧查询继续正确，未知语义明确拒绝 |
| 2. Q6 闭环 | 表达式 SUM、局部 SUM 与最终合并、正确的空输入结果 | 原始 Q6 在两个 Worker、1/4 分区执行，对照固定 DuckDB；计划证明有分布式局部计算 |
| 3. 聚合节点与 Q1 | 多项聚合、多键分组、AVG 的 SUM+COUNT 状态、最终全局排序 | 原始 Q1 正确；不可平均局部 AVG；重复分组/全 NULL/空分区/倾斜输入覆盖 |
| 4. 连接树与 Q3 | 多源名字解析、隐式等值连接提取、三表 Join→Aggregate→Sort/Limit | 原始 Q3 正确；至少两次连接，分布式聚合；EXPLAIN 展示计划，失败重试结果保持不变 |

Q1 首版允许在 Coordinator 对最终聚合结果全局排序，但必须标明汇聚规模。Q3 可采用 Worker 局部 Top-N 后全局合并，必须在完整聚合之后截断，不能提前截断 Join 或局部分组结果。第一批不加入 CBO、相关子查询或完整 SQL 兼容。

## 数据、结果与回归规则

固定 DuckDB 1.4.3、查询 SHA 和数据生成参数；先用 SF=0.01 建立八表基线，再到 SF=0.1/1。首次生成时保留原始类型和行数，将表分成至少两个文件；这些数据运行尚未进行。另配小型定向夹具覆盖 NULL、重复行、日期边界、空输入、大额 DECIMAL 和不同分区分布。

- 整数/DECIMAL 精确比较，普通无序结果使用双向 `EXCEPT ALL`。
- ORDER BY 单独验证排序键；并列行按未定义顺序处理。LIMIT 截断并列组时验证结果属于合法边界集合，不能擅自给原查询补排序键。
- AVG/除法若返回浮点，先固定输出类型及绝对/相对误差规则，独立校验 NULL/NaN；不能为通过而事后调大容差。
- 每个步骤只跑相关测试；首批最终代码、文档和环境就绪后做一次完整回归。首批未完成前不发布 TPC-H 性能成绩。

## 本轮复现

探针仅链接已有库，不修改引擎或注册常驻服务。macOS 当前构建：

```sh
mkdir -p .deps/tpch-audit
c++ -std=c++17 -Iinclude -I.deps/duckdb -I.deps/pg_query \
  scripts/tpch/frontend_probe.cpp \
  build/libcspark_network.a build/libcspark_tasks.a build/libcspark_executor.a \
  .deps/pg_query/libpg_query.a -L.deps/duckdb -lduckdb -lcurl -pthread \
  -Wl,-rpath,"$PWD/.deps/duckdb" -o .deps/tpch-audit/frontend_probe
python3 scripts/tpch/audit.py --probe .deps/tpch-audit/frontend_probe \
  --output runs/tpch-capability-new
```

需先按 README 完成项目构建。Linux 链接还需 `-lcrypto`，本探针的 Linux 编译未验证。离线时加 `--queries .deps/tpch-audit/queries`，仍逐文件验证摘要；输出目录必须不存在。原始报告为 `runs/tpch-capability-baseline/report.json`，复制的原始查询保存在同目录 `queries/`。报告只记录最早结构拒绝，后续实现应使用真实 Schema 扩展探针，再把“未测试”推进为实际绑定/计划/执行结果。

探针检查另覆盖可绑定的有效 SQL、无效语法及篡改查询摘要拒绝；证据与审计时源码/静态库摘要见 `runs/tpch-capability-baseline/audit-evidence.json`。本轮只增加盘点工具和文档，未修改引擎，未重复完整引擎回归。
