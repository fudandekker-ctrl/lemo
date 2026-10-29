# PG Query 接入 DuckDB 原生规划首片

2026-10-29。用户授权先提交自动切分，再接通 PG Query 真实 SQL 入口。
自动切分已提交为 `9db7122`，前置 Hash Stage 为 `bbb7964`，均未推送。
本片是受限可选闭环，不是全 SQL 主路径替换。

## 范围与使用

```sql
SET cspark.native_planning = on;
SET cspark.partitions = 5;
SELECT l.user_id AS "Key", r.amount AS "value"
FROM business.orders l JOIN business.orders r ON l.user_id = r.user_id
WHERE l.user_id < 100 AND (r.amount IS NOT NULL OR l.amount IS NULL);
```

默认开关关闭。首片支持两个直接映射来源、显式 INNER JOIN ON、同类型整数直接列等值键、
列投影，以及整数/布尔/文本常量、比较、AND/OR、NULL 测试及比较适配所需 CAST。
源为固定本地 Parquet 或 typed empty，桶数 1..4096。包含自 Join、重复列标签及重复行。
参数在规划/执行前拒绝（PREPARE 本身可能只分析、不规划）；聚合、ORDER/LIMIT、派生查询、
多 Join、外连接、RLS/lateral、一般函数/算术投影和写入不在本片范围，明确 0A000，
不切换旧路线。其他原生类型的完整 PG 语义兼容未在本片验收。

## 入口、adapter 与公共规划职责

1. post_parse_analyze 捕获原函数/运算符 EXECUTE 身份和权限，原生模式不执行旧 Query
   类型/聚合改写。原 PG analyze/rewrite 完成后，在既有 planner hook 分支进入新出口，
   保留 READ COMMITTED、autocommit/BEGIN READ ONLY、表权限及形状检查，跳过业务
   `standard_planner`。普通非业务 PG 查询仍由 PG 自己规划。
2. adapter 从 Query 取 RangeTblRef/JoinExpr/quals/targetList，核对注册来源 Schema，
   复用窄 C ABI 导出 owned 字段/常量/比较/投影值。没有导入 PG Join 算法或 Plan。
   内部列名称唯一，PG 原 targetList 保留面向客户端的标签，重复标签不会覆盖列身份。
3. 迁移载体复用受限 v3 值结构，增加 `BoundPlan.native_query` 和独立信封
   `CSPARK_NATIVE_QUERY 1 "CSPARK_BOUND_PLAN 3 ..."`。目前仍复用原比较类型一致性校验及
   必要整数比较域 CAST，不声称已退出 BoundPlan 或迁移全部函数/类型。
   信封拒绝递归包装、聚合、INSERT、未知版本和尾随字段；原 v1–v7 编码保持。
4. `native_planning/query.cpp` 在 master 的入口组合层将值转换为 DuckDB
   SelectNode、JoinRef、ColumnRef/Constant/Comparison/Conjunction/Operator/CastExpression，
   不生成业务 SQL。DuckDB 公共 Binder/Planner/Optimizer 生成完整原生图，随后调用
   `lower_native_query` 自动切出 3 Stage 和 Hash Exchange。
5. `cspark_entry` 组合调用新桥接库；frontend、PG、协议与 master 基础库不链接 DuckDB。
   旧 BoundPlan lowering 显式拒绝原生标记，不把原生请求当旧逻辑计划执行。
   固定来源授权、Schema/快照核对及选中 Attempt 权威沿现有服务；不新增调度或恢复状态。

`PlannedStmt` 仍作为 PG 缓存/Describe/Portal 所需的元数据外壳，包含原目标列、rtable、
permission infos、Query 依赖和 externalExecution，不包含业务 PG 物理计划。
通过原生 `extract_query_dependencies` 及现有函数依赖记录参与失效；执行时继续复查表/函数权限
和映射。缓存计划的载荷标记决定路线，后续切换 GUC 不重解释已有计划。
现有 read_context 刷新、submit_cursor_plan、游标读取、取消和释放保持，PG Executor 围栏不变。

## 源码依据与保留差异

项目实际读取 `frontend/pg/{resident,plan_adapter,runtime}.c`、`frontend/{pg_adapter,
pg_gateway}.cpp`、`plan/{bound_plan,bound_relational,statement,logical}.cpp`、
`master/query/query_service.cpp`、`master/planning/bound_plan.cpp`、`cli/cluster.cpp`、
`native_planning/{fragment,task,stage,split}.cpp` 和既有 PG resident/adapter 测试。
采用已存在的权限元信息、C ABI 异常隔离、source binding、异步 Session、Query/Portal 生命周期。
没有复制一套 Analyzer/优化器，不用原 PG standard_planner 的结果还原新路线语义。

PG 固定 17.4，runner 核验安装为 `pg-test-20261028-91a68f1e`，
归档 SHA-256 `c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7`，
补丁 SHA-256 `91a68f1e30f181c9ed79daed43070490e97a7814e06442fb98b35b10529a387b`，Portal ABI 2：

- `src/backend/tcop/pquery.c` 的 externalExecution 路由和 Executor 防误入：继续使用
  PORTAL_EXTERNAL_SELECT；本片不修改 PG core。
- `src/backend/utils/cache/plancache.c` 的 Query 依赖、角色/RLS 及 search_path 保存流程；
  `src/backend/optimizer/plan/planner.c` 的 PlannedStmt 元信息赋值，
  `src/include/optimizer/optimizer.h` 的公开 extract_query_dependencies 接口。
- `src/test/regress/sql/plancache.sql` 的 PREPARE/EXECUTE、失效与输出 TupleDesc 不变场景；
  `privileges.sql` 的表 SELECT/函数默认 EXECUTE 权限场景。

保留 PG 的协议/绑定/权限/缓存职责，仅替换选定查询的业务规划入口；不是迁移整个 PG planner。
DuckDB 固定 2.0.0，源归档 SHA-256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：
检查 `parser/{statement/select_statement,query_node/select_node,tableref/joinref}.hpp`、
`parser/expression/{columnref,constant,comparison,conjunction,operator,cast}_expression.hpp`，
用上游构造器构建原生 AST，不解析业务 SQL文本。Binder/Planner/绑定替换及上游测试证据
沿用[自动切分记录](duckdb-native-auto-stage.md#实际读取的源码与采用差异)。
Stage/Hash 继续沿已核对的 Spark 4.0.1 原则，本片未重新审计 Spark 调度/AQE。

## 实际验证、首次失败及未覆盖范围

全部入口均用 runner，从 `--list` 开始；本树 build、固定只读依赖、build/jobs 各 4。
新的 `pg_native_query` 是现有 resident fixture 的 native-query case，真实 PG backend、
master 和两个 Worker，10k 同键来源只用于已派发 Join 的取消场景，不改其他测试强度。

- 与单 DuckDB 的 Counter 袋语义对照：过滤、NULL、重复键、自 Join、空文件来源。
- 原生 Query wire 标记、输出别名、重复标签；PREPARE/EXECUTE 和开关切换后的缓存计划。
- 非授权角色在 cached EXECUTE 上的 SELECT 撤销和运算符 int8eq EXECUTE 撤销，均 42501；
  恢复授权后可执行。聚合/排序/LIMIT/外连接/参数拒绝且能继续后续查询。
- Extended Portal Execute 2 行后 Suspended，再读取余下结果，保持同一结果域。
- 等待含数据 Hash 桶的消费 Task 派发后发送 PG CancelRequest，返回 57014；后续普通查询及
  原生查询均成功。业务 PG executor_entries/custom_scan_plans 均为 0。
- C++ pg_adapter 和 bound_plan 增加信封往返、版本/尾随拒绝、聚合/INSERT 拒绝，以及原生
  标记不能进入旧 lowering 的检查。

首次 runner 注册预检失败为新测试不在首个 integration 标签声明中，修正标签后正常注册；
不是测试体失败。首次真实 PG 失败报告 `20261029T054608Z-79357183`：比较适配产生的 CAST
未转换到原生节点，已补充上游 CastExpression。其后的两次 fixture 断言错误分别是误要求
查询释放后仍保留 plan.txt，以及误以为 PREPARE 必定触发 planner；未改变产品语义。
增加双 Worker/取消后，`20261029T055136Z-e4416a28` 的业务断言通过但清理失败：
fixture 临时字典覆盖日志句柄列表，已改为专用变量。上述均非依赖/bootstrap 故障。
修复后聚焦 `pg_native_query` 通过，报告 `runs/test-runner/20261029T055324Z-efe51e2e/report.json`。

最终一次范围回归选中 `pg_native_query pg_network_frontend pg_adapter pg_gateway bound_plan
native_fragment native_fragment_network module_boundaries`，**8/8 通过**。
覆盖新 PG 闭环、旧 PG 默认路径、值协议、gateway、原生切分与模块依赖边界；
未改的底层调度、Registry 和 Shuffle 状态机复用前置证据，不重复全仓/表格式回归。
报告 `runs/test-runner/20261029T060151Z-5e891e16/report.json`，执行明细 `command-005.log`，
最终源码指纹 `bc6758deb8457c264711c6636936e2c37d3e969319324b422fe331de1d30518c`。
Python AST 静态语法、文档本地文件链接/围栏及 `git diff --check` 通过，收尾仅补文档。
未覆盖整个 SQL 兼容矩阵、任意函数/参数/多 Join/RLS、
其他表格式/对象存储、master 崩溃恢复或物理多机，不据本片打开默认开关。
本片改动尚未提交，无推送。
