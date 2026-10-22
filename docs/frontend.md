# 前端分层与当前边界

当前路径：libpg_query 的 PostgreSQL AST → `bind_sql` 自有逻辑计划 → `lower_logical_plan` 物理阶段图 → DuckDB 局部 SQL。

## 已实现

`schema.hpp` 定义独立于 DuckDB/PG 的 DataType、ColumnField 和 Schema。列具有表内 ID、名称、类型及 nullable 属性；类型模型目前可表达 BIGINT、INTEGER、DECIMAL(p,s)、BOOLEAN、VARCHAR、DATE。Schema 校验拒绝重复 ID/名称、非法小数精度和非法标识符。

`expression.hpp` 定义不可变共享的 BoundExpression 树。列引用使用关系 ID + 列 ID，区分自连接的两侧；保留生成局部 SQL 需要的列名和关系别名。过滤中的比较、AND/OR、IS NULL/IS NOT NULL 通过类型工厂构造，拒绝异类型比较及非 BOOLEAN 的逻辑参数。普通比较的 nullable 来自操作数；IS NULL/IS NOT NULL 的结果不可空。数值比较已增加显式无损公共 DECIMAL 转换，非数值类型仍要求一致；规则见 [Q6](tpch-q6.md)。

`sql.cpp` 已将 PG 过滤 AST 转换成该表达式树，之后才渲染 DuckDB SQL。所有实际列绑定经由 Schema 查找；输出别名与表达式列名统一做标识符引用。`plan.hpp` 的阶段输入/输出改为 Schema，原 RowSchema 枚举已删除。计划边界检查和 Worker 的 DuckDB DESCRIBE 校验使用同一套结构定义；EXPLAIN 输出列 ID、类型、空值性。

`logical.hpp` 定义带 Schema 的 TableDefinition、BoundRelation、BoundProjection 和 LogicalPlan。绑定计划持有表定义副本，不保留 PG 指针，也不引用可变目录；过滤、分组和投影使用绑定列身份。逻辑计划验证聚合参数类型、未分组投影、Join 列归属、输出结构和过期绑定。`src/logical.cpp` 独立生成物理计划，EXPLAIN 分别输出两层。

## 尚未完成

SQL CLI 已逐文件读取 Parquet 元信息，提供真实 Schema 并拒绝混合结构；扫描/过滤/投影可运行自定义列名和 BIGINT/VARCHAR/BOOLEAN/DECIMAL。聚合已支持任意受支持分组列、任意 BIGINT SUM 参数和任意类型 COUNT 参数；Join 已使用独立左右 Schema，支持同类型单列等值键。发现的列 ID 按列序分配，只用于当前查询，不是持久 Catalog ID；nullable 保守为 true。

新增 ScanProject 任务操作携带输入/输出 Schema，Worker 按声明检查名字、类型及数据中的 NULL；违反 NOT NULL 时拒绝发布结果。旧操作保留原协议和结构约束。通用扫描每文件一任务，输出分区标签为 0，不做无用的取模 Shuffle；输出列表通过生产任务身份区分。独立逻辑计划目前只表达一个 SELECT scope（最多双表 Inner Join、一项聚合和一个分组键）；还不是任意嵌套关系树或代价优化器。

HashProject 用于通用聚合及 Join 两侧交换；JoinProject 在分区内执行连接、过滤和投影，校验左右结构和空值性。持久 Catalog 与远程存储已接入，当前执行与事务状态见 `roadmap.md`，接口与限制见 `catalog.md`、`network.md` 和 `iceberg-writing.md`。

## 验证

`ctest --test-dir build -R '^(frontend|network_cluster)$' --output-on-failure`

frontend 测试检查列身份、空值性推导、非法类型组合和结构拒绝，并真正执行带引号列名和 NULL/OR 条件，验证表达式生成的行为。network_cluster 对照原有 SQL、聚合、Join 和实际 Worker 故障恢复。A 基线完整回归已通过 6/6（26.11 秒），覆盖 frontend、executor、task_protocol、scheduler_retry、network_cluster 和 aggregation；验证限本机多进程。
