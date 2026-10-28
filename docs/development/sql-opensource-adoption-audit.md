# SQL 基础能力：固定范围的源码审计与候选借鉴方案

日期：2026-10-28。审计制品：`3e55c37`，分支 `codex/work-20261028`。本阶段只读实现及测试源码、核对依赖并编写本报告；没有修改实现、配置、测试或既有能力声明，没有构建、运行测试、合并、提交或推送，也没有建立持续目标。下列 SQL 是待确认的候选验收输入，**本次均未执行**。

推荐：保留现有执行闭环，先将纯关系的关联字段映射与逐算子传播组织成公共转换规则，再将已有延迟状态与消费边界接到这些规则。不要先建第二套 planner，也不要先换 wire 节点。具体 PG 计划的首错顺序必须与结果语义、已采用的求值保护分开决定。本文是一次有结束条件的候选方案，不表示原八项已经全部完成。

后续用户已单独授权实施并确认错误/可失败表达式范围，记录在[实施工作项](../work-items/sql-domain-adoption.md)。本文保留审计当时的固定基线，不把后续结果回填为审计运行证据。

## 1. 基线、来源与事实等级

### Git 和工作区

| 对象 | 实际状态与本次使用方式 |
|---|---|
| 本地 main、本工作树 | 均为 `3e55c37`；开始审计时本工作树干净。没有远端配置，无法把“最新”解释为远端最新 |
| 交付提交 `2729db7` | 已在 main 的合并历史内；`3e55c37` 的第二父提交明确合入该交付。不是用旧分支代替当前 main |
| `codex/sql-foundations` | `ab89fe8`，相对 main 的独有提交仅新增原计划；原文件位于用户指定的 `4cd3` 工作树，已读取；没有合并该分支 |
| `codex/main-work-20261027` | 检查时为 `6686445`；与 main 的公共祖先 `6f51e4a`。独有四个提交为 `c0ebfa6`、`b40f70d`、`b5d17a3`、`6686445`，包含 RBO、统计、CBO/AQE 与 Join 顺序工作；同时缺少 main 后续 SQL 提交，不是 main 的线性后继 |
| 其他工作树未提交内容 | 主工作树有未跟踪 `.DS_Store`；`f26c` 有 `relational_statistics.hpp`、`logical.hpp`、`table.hpp` 修改；`4cd3` 当时干净。均未改动。不以另一工作树的修改作为本基线能力 |

活动优化器分支与本方案可能相交于 `relational_optimizer.cpp`、关系属性、表达式移动及完整输入域；未来整合必须重新比较最终制品。本次不审计其 CBO 正确性，也不建议为方便而覆盖任一侧。

交付前再次读取Git发现外部状态变化：`codex/sql-foundations`分支与`4cd3`工作树已不在登记中，`ab89fe8`提交对象仍可读取。本任务没有执行删除/归档/清理。上表这两项是审计开始时的快照；main、本工作分支与活动优化器分支提交未变。原计划内容已经读取，不依赖已消失的工作树才能理解本报告。

### 固定依赖和检查范围

| 来源 | 固定版本及实际检查 |
|---|---|
| DuckDB | `scripts/bootstrap_duckdb.py` 固定 **1.4.3**；主工作树现有源码归档 SHA256 实测为 `b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`，与脚本一致。`plan_subquery.cpp`、`flatten_dependent_join.cpp`、`window_aggregator.hpp` 与归档逐字节一致。复用现有源码，并仅向 `/tmp/cspark-sql-audit-20261028/duckdb-tests/` 提取下文测试阅读，没有安装或运行引擎 |
| PG | `scripts/bootstrap_pg.py` 固定 **17.4**；现有归档 SHA256 实测为 `c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7`，与脚本一致。阅读主工作树 `.deps/pg-portal/postgresql-17.4/` 的 SubPlan/HAVING 源码；cspark core 补丁及 adapter 另行区分，不称为无修改 PG |
| Spark | 参考版本 **4.0.1**，不是生产依赖。既有差异文档固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。Decorrelate/subquery、两个optimizer测试及CTESubstitution均从官方tag读取后，与该SHA的文件逐字节比较一致；windowExpressions/SubquerySuite直接从该SHA读取。阅读坐标列在第4节，不升级版本 |
| 本 worktree 的安装 | 本树没有 `.deps/`，此次不 bootstrap；借用其他工作树的文件只作阅读，不推断本树可构建或安装与计划 ABI 已匹配 |

以下 **S** 表示当前制品中读取到的源码事实，**H** 表示既有交付文档记载的历史验证，**P** 表示本次建议或静态推论。H 不等于在 `3e55c37` 重跑；没有对历史日志逐一重算或重审全部原始制品。

有效职责依据：[总体设计](../design/README.md)、[frontend](../design/frontend.md)、[类型](../design/types.md)、[模块归属](../reference/modules.md)、[SQL 语义](../reference/sql-semantics.md)、[类型差异](../reference/type-semantics-differences.md)。能力/历史入口为[能力矩阵](capabilities.md)、[详细转换契约](../reference/sql-foundations.md)、[交付记录](../work-items/sql-foundations.md)、[main 集成记录](../work-items/sql-foundations-main-integration.md)。

文档冲突需显式披露：`sql-semantics.md` 的窗口段仍写 RANGE 偏移/GROUPS/EXCLUDE/FILTER 未开放，以及可失败 LAG 参数拒绝；当前 `local_plan.hpp`、Worker、能力矩阵和更详细的 `sql-foundations.md` 已有对应实现。类型设计的一般 UDF 未开放表述，也应与当前受控 SQL 表达式内联区别阅读。旧 closeout 中 main/分支状态和 v66 不是本次 Git/v68 状态。本次仅指出冲突，不顺手修改这些文件。

## 2. 先固定候选验收清单

本节先于下文差距分类固定。数据集只有公共已支持类型、确定性内置表达式；不因规则组合新增函数族或类型。`o(id,k)` 含 `(1,1),(2,1),(3,2),(4,NULL),(5,9)`；`r(k,g,v)` 含 `(1,10,7),(1,10,7),(1,20,NULL),(2,10,8),(NULL,30,9)`；另备有相同 Schema 的零行 r。用于业务入口时由现有 fixture 提供来源，不把下面逻辑数据定义解释为新增写表能力。比较袋而不是未声明的物理顺序；确需赢家的 SQL 使用完整、确定的排序键。

| ID | 必须保持的不变量与固定输入族 | 正向/错误验收判据 |
|---|---|---|
| A1 | 字段身份/共同类型：同名列 JOIN、派生/VALUES/CTE/集合共同类型；19 个已有 kind 的已有读写签名按现有用例复用，重点加精确 Decimal、UUID、BLOB 和 NULL 候选 | 不按标签绑定；Statement/Portal Describe 与结果相同；Decimal 不经 DOUBLE。无损扩宽保持；未知 CAST 不假装已完成 |
| A2 | 关联域与袋：严格等值、`r.k<o.k`、OR、外层重复键/NULL、两层及祖先引用；内层 JOIN 与外连接 | 外层重复行保留；域内 NULL 等价只用于域回接，不改变业务严格比较；每个字段有声明域；外连接补 NULL 不被改成内连接 |
| A3 | 标量：过滤后的 0/1/2 行，2 个相同值、2 个 NULL；非固定分组键；CASE/COALESCE 包住标量及已有三类生成错误状态 | 0 行 typed NULL；1 行保持值；实际消费的 2 行必错；未消费分支不触发已有延迟守卫。不能 MIN 或 LIMIT 1 掩盖多行 |
| A4 | EXISTS、IN/ANY/ALL：空集、NULL 左值、NULL RHS、重复、NOT、SELECT/WHERE/HAVING；内外层分组后消费 | TRUE/FALSE/UNKNOWN 完整，空 ANY=false、空 ALL=true；true-only 只能用于已证明不需要 UNKNOWN 的位置 |
| A5 | 空聚合/HAVING：全局 COUNT/MIN/MAX、显式分组、重复 grouping sets、输入/结果 HAVING、固定键和非等值关联 | 全局空 COUNT=0、MIN/MAX=NULL，显式缺组是零行；HAVING 可删除全局结果；不能 COALESCE 伪造组；已消费聚合参数错误不能被输出 FALSE 隐藏 |
| A6 | 每域 DISTINCT/排序/切片：UNION ALL 与 UNION/INTERSECT/EXCEPT ALL/DISTINCT；相关 ORDER BY、常量/外部参数 LIMIT/OFFSET、WITH TIES | 分支按相同域映射；集合按完整行重复数；先原关系后切片，OFFSET 用行号、ties 用排名；NULL/负边界及零 LIMIT 沿既有消费契约；不新增行相关边界 |
| A7 | 窗口：排名/聚合/LAG/LEAD/FIRST/LAST/NTH/NTILE；ROWS/GROUPS/EXCLUDE、已有 RANGE 类型；完整消费者、同序有限消费者、纯 Filter 和关联关系中的窗口 | 分区完整、域隔离、peer/空帧正确；目标 value 与当前 offset/default 分开；已有可失败参数保护不退化。输出依赖 Filter/共享消费者用第 7 节明确选择的有限代表例验收，不能默认拒绝即完成 |
| A8 | 非递归 CTE：单/多引用、MATERIALIZED、同名遮蔽、嵌套声明、CASE 消费；VALUES 独立/派生/JOIN/CTE/集合；现有 SRF/SQL 内联用例复用 | 词法解析不变、原共享根不复制成多生产者；权限与求值域保留；共享物化不承诺尚未定义的任意副作用 |
| A9 | 求值与接入保护：CASE/FILTER、参数 custom/generic、同一错误和两个竞争错误、ACL 撤销/替换、缓存与已有保存计划 | 分开记录必须消费/禁止提前消费/首错选择；原 ACL 不随化简消失；Bind/Describe 不调度；不能回退 PG 业务 Executor。旧版本拒绝不认识的能力 |

这些组不是无限笛卡尔积。候选正向见下列 Q01–Q12；A1/A7/A8 的已有类型、帧、SRF/UDF样本由当前专项用例索引复用，未来实施前只需固定条目 ID 和 oracle，不新增查询族。新反例破坏 A1–A9 中任一条，则修复其所属规则；若不能闭环，明确该项未完成。新类型、函数、递归模型、多 SRF zip 和另一套兼容目标不自动进入。**原范围内拒绝只是现状，不能作正向验收通过或八项完成依据。**

### 最小正向组合与结果基准（未执行）

```sql
-- Q01：非等值域 + 全局空聚合。按 o.id：0,0,3,0,4。
SELECT o.id,(SELECT count(*) FROM r WHERE r.k<o.k) FROM o ORDER BY o.id;

-- Q02：非固定分组标量；k=1 有 g=10/20 两组，必须基数错误。
SELECT o.id,(SELECT min(v) FROM r WHERE r.k=o.k GROUP BY g) FROM o;

-- Q03：全局与显式缺组不可混同。仅 id=5：0,NULL,NULL。
SELECT (SELECT count(*) FROM r WHERE r.k=o.k),
       (SELECT min(v) FROM r WHERE r.k=o.k),
       (SELECT count(*) FROM r WHERE r.k=o.k GROUP BY r.k)
FROM o WHERE id=5;

-- Q04：全局结果被 HAVING 删除：NULL；COUNT=0 的 HAVING 则返回0。
SELECT (SELECT count(*) FROM r WHERE r.k=o.k HAVING count(*)>0),
       (SELECT count(*) FROM r WHERE r.k=o.k HAVING count(*)=0)
FROM o WHERE id=5;

-- Q05：量化三值。逐域记录空、NULL和命中，不只比较WHERE保留下来的行。
SELECT o.id,7=ANY(SELECT v FROM r WHERE r.k=o.k),
       7<>ALL(SELECT v FROM r WHERE r.k=o.k),
       NULL::integer=ANY(SELECT v FROM r WHERE r.k=o.k)
FROM o ORDER BY o.id;
-- 期望：id1/2=(true,false,NULL)，id3=(false,true,NULL)，
-- id4/5=(false,true,false)。NOT IN与<>ALL同义。

-- Q06：不同分支引用不同外字段；域必须取两侧引用的并集。
SELECT o.id,(SELECT count(*) FROM (
  SELECT v FROM r WHERE r.k=o.k
  UNION ALL SELECT v FROM r WHERE r.k=o.id
) s) FROM o ORDER BY o.id;
-- 本数据为6,4,1,0,0；另以两侧相同含NULL袋输入检查
-- UNION/INTERSECT/EXCEPT ALL/DISTINCT的重复数，不把域列加入公开输出。

-- Q07：关联窗口在每个域重新计算；本数据为1,1,1,NULL,NULL。
SELECT o.id,(SELECT rn FROM (
  SELECT row_number() OVER (ORDER BY g,v NULLS LAST) rn
  FROM r WHERE r.k=o.k
) s WHERE rn=1) FROM o ORDER BY o.id;

-- Q08：按域先选行再做基数；$1/$2固定为Portal外部整数参数。
SELECT o.id,(SELECT v FROM r WHERE r.k=o.k
             ORDER BY g,v NULLS LAST LIMIT $1 OFFSET $2) FROM o ORDER BY o.id;
-- 参数(1,0)、(1,2)、(0,0)、(NULL,NULL)、(1,-1)、(-1,0)。
-- 复制为 ANY 与 EXISTS；WITH TIES用FETCH FIRST形式另验重复7的两行基数。

-- Q09：未选分支不消费生成错误；选中时重复相同值也报错。
SELECT o.id,CASE WHEN id=5 THEN
  (SELECT v FROM r WHERE r.k=o.k) ELSE 0 END FROM o ORDER BY o.id;
-- 将id=5改为id=1应报错。COALESCE前项非NULL/NULL各一例。

-- Q10：声明域遮蔽；MATERIALIZED根仍是同一查询内的共享生产者。
WITH c AS MATERIALIZED (SELECT k,v FROM r)
SELECT o.id,(WITH c AS (SELECT 42::integer v) SELECT v FROM c),
       (SELECT count(*) FROM c WHERE c.k=o.k),
       EXISTS(SELECT 1 FROM c WHERE c.k=o.k) FROM o ORDER BY o.id;

-- Q11：有Schema的VALUES关系，统一共同类型与NULL、袋。
WITH c(k,v) AS (VALUES (1,1::numeric(20,2)),(1,NULL::numeric(20,2)))
SELECT o.id,c.v FROM o LEFT JOIN c ON o.k=c.k ORDER BY o.id,c.v NULLS LAST;
-- 同一c再作为UNION ALL/INTERSECT/EXCEPT输入，核对列序/Describe。

-- Q12：总性HAVING是输入门控还是聚合后过滤，不能混为一条规则。
SELECT o.id,(SELECT count(*) FROM r WHERE r.k=o.k HAVING o.id=5)
FROM o ORDER BY o.id;
-- 期望NULL,NULL,NULL,NULL,0；加入局部分组HAVING及count(*)>0
-- 作为A5已有固定键专项的对应条目，保留原参数/FILTER错误检查。
```

Q01/Q02/Q06/Q07 是需要公共组合规则补齐的正向候选，不声称已复现其当前拒绝或错误；静态依据见第 4 节。Q08/Q09 等已有路径作为防退化输入，不把它们重新包装成待造能力。

## 3. 原八项状态（S 与 H 分开）

| 原范围 | 已具备 S | 部分具备及真实缺口 S/P | 证据位置；H的边界 |
|---|---|---|---|
| 1 已有成果整合 | main 已含 operator-extension 与后续 SQL；公共19类型、LocalPlan v68、BoundPlan v4；Scalar/Semi/Anti/Mark/Empty/Values/IntegerSeries 已有节点及校验 | 本 worktree 无安装；SQL 与 main 的属性/Exchange 组合尚无本制品结果证据。另一优化器分支没有合入，不预先要求本任务吸收它 | `common/schema.hpp`、`protocol/local_plan.hpp`/codec、main集成记录。H：集成构建/边界/注册检查，不是联合SQL回归 |
| 2 窗口函数 | 排名、LAG/LEAD、FIRST/LAST/NTH、NTILE；value/offset/default 与初始化已有专门需求处理 | GraphAdapter内`window_prefix_safe`局部函数要求独占及受控排序/纯输入Filter；输出依赖/可失败Filter、不同序、多共享消费仍受限。缺组合证明及需求边界，不能写成窗口函数缺失 | `pg_operator_graph.cpp:1016` 后；Worker `limit_window_evaluation/has_demand_window`及窗口构图。H：window-prefix/partition-window-prefix等历史专项，无当前main统一重验 |
| 3 窗口帧 | ROWS/GROUPS/EXCLUDE、精确/浮点RANGE、DATE/TIMESTAMP日历、TIME及TIMESTAMPTZ纯微秒；帧初始化与空帧补偿 | TIMESTAMPTZ月/日没有会话时区/tzdb公共权威；有限消费组合仍部分受限。IGNORE NULLS/窗口DISTINCT不因上游有而默认扩入 | `LocalRowsFrame/LocalRangeFrame/LocalCalendarOffset`；校验 `local_plan.cpp:330–361`，Worker窗口与空帧路径；H：v48–v65各专项，不同类型非同批全集 |
| 4 VALUES | `normalize_values`按所有行推导共同类型；owned Values与单行种子，参数/安全子查询单元格；master单逻辑分区或输入Gather，Worker原生关系 | lateral/空语法VALUES拒绝；可失败单元格有限消费只在已证明图形接通。是需求与关联传播缺口，非缺字面量关系节点 | `plan_adapter.c::normalize_values`、GraphAdapter Values/`protect_deferred_*`、`relational.cpp::choose_relational_implementation`；H：literal relation、Describe、保存恢复专项 |
| 5 子查询/非递归CTE | 词法QueryScope/CorrelationScope、字段重绑定；等值标量/聚合、比较/OR EXISTS、ANY/ALL、嵌套生成状态；CTE内联/共享根及声明域封闭性证明 | 公共算法未覆盖非等值聚合域、非固定分组标量、集合/窗口中的一般关联传播；总性白名单与结果/输入需求相互交织。非关联Scalar已经完整有基数检查，不能因无SINGLE名重造 | `decorrelate_scalar/quantified/relation_quantified`、`grouped_correlation_keys`、`unsafe_grouped_expression`、`inline_safe_ctes/correlation_cte`；H：M2/M3及后续分批，深度样本不证明任意递归组合 |
| 6 关系组合 | JOIN全族、GroupingSets、HAVING、DISTINCT/ON、集合ALL/DISTINCT、Sort/TopK/Limit、相关ROW_NUMBER/RANK切片；主链字段映射/共享物化 | 普通关系执行已有，缺的是关联域穿越阻塞算子及保持需求的规则；`setOperations/windowClause/groupingSets`在若干去相关入口显式门禁；PG流式Unique需求未证明 | adapter `correlated_ordered_relation`、`decorrelate_quantified`；Worker原生SetOperation，master分布规划；H：135条等专项是对应旧制品，不能拼成当前main全部组合已验 |
| 7 表达式与类型 | 公共推导、精确CAST/DECIMAL、typed NULL、CASE/FILTER、19类型链路、ACL身份、v58/v67/v68守卫；Worker直接原生绑定 | PG折叠/ROUND、SUM宽度、文本locale及时间规则尚有登记差异；没有一般异常捕获值化合同，v68只识别3类错误。不是所有DuckDB函数/类型已接通 | `common/expression.cpp`、adapter定型及`function_checks`、Worker表达式；类型差异清单。H：逐类型专项，不证明全部签名、格式或常量/列/参数等义 |
| 8 扩展评估 | IntegerSeries关系及受控单目标SRF；IMMUTABLE无表SQL标量内联、默认/命名参数、原函数依赖/权限 | 多目标zip/输入相关LATERAL尚未闭环；递归工作表、非内联/原生UDF生命周期确缺契约。扩展项此阶段是评估交付，不默认全部实施 | adapter `expand_sql_functions/integer_series_call/standalone_target_series`，`LocalNodeKind::IntegerSeries`、类型设计扩展前提；H：H9–H15及SQL-UDF专项；一般重放/复杂参数次数不外推 |

## 4. 公共机制对照与最小差距

上游坐标前缀：Spark **SOpt**=`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/`，**STest**=`sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/`；DuckDB 路径均从 v1.4.3 仓库根起。以下不以函数名相同证明等价；每行均列算法前提、表示和本项目差距。

| 语义问题 | 上游实际源码/算法与前提 | 对应测试（本次阅读，未执行） | cspark事实 → 真正差距 → 最小借鉴 |
|---|---|---|---|
| 关联域/重复/NULL | Spark SOpt `DecorrelateInnerQuery.scala::apply/decorrelate/rewriteDomainJoins`：outer引用集合→新属性域→去重外参数→域回接；`EqualNullSafe`用于域映射。`canPullUpOverAgg`仅允许可证明1:1的属性/扩宽CAST等式，否则走域内计算。Duck `flatten_dependent_join.cpp::Decorrelate/PushDownDependentJoinInternal`携带correlated_map/base_binding，非delim时使用行号身份 | STest `DecorrelateInnerQuerySuite`的 equality/non-equality、duplicated output attributes、project alias；Duck `test/sql/subquery/scalar/test_correlated_subquery.test` 的重复/NULL/多行 | `QueryScope`/`CorrelationScope`、精确键/NULL-safe Join/Project/Distinct/shared_roots已有。缺“所需域字段、外引用映射、存在列、输出映射”递归返回值和覆盖规则。先用转换期描述、现有图生成域关系；不自动新增DomainJoin wire。只对总性/可重复计算域做按值去重，不能合并有观察差异的外行 |
| 标量零/一/多行 | Spark SOpt `subquery.scala::PullupCorrelatedPredicates.guaranteedToReturnOneRow`与`RewriteCorrelatedScalarSubquery.constructLeftJoins`选择LeftSingle或LeftOuter。Duck `plan_subquery.cpp::PlanUncorrelatedSubquery`为FIRST+COUNT+CASE error；相关 `PlanCorrelatedSubquery`使用SINGLE/依赖连接 | Spark `sql/core/src/test/scala/org/apache/spark/sql/SubquerySuite.scala`的non-aggregated correlated scalar、0 rows；Duck `test_scalar_subquery.test`、`test_correlated_subquery.test`，含相同值多行 | Worker `ScalarSubquery`已FIRST+COUNT并在>1错误；相关候选用COUNT及`__cspark_scalar_value`，v68分离错误。缺的是非固定分组/更一般域的接入，不是Single执行器。每域COUNT(*)必须包括NULL行；候选值只在<=1时有语义。保持按需守卫，不能照抄上游立即error而提前失败 |
| IN/ANY/ALL三值 | Spark `RewritePredicateSubquery.rewriteExistentialExprWithAttrs`区分谓词消费/ExistenceJoin及NOT IN空值；Duck `plan_subquery.cpp` MARK并保留空/NULL；相关MARK需要域内统计而非RHS全局NULL | STest `RewriteSubquerySuite`的NOT-IN nested inside OR、SPARK-50091；Duck `test/sql/subquery/any_all/test_correlated_any_all.test`的NULL外值+空集、NULL RHS、聚合左值 | nullable单列Mark、v66多条件true-only Mark已校验并执行；`decorrelate_relation_quantified`三次存在性标记组合TRUE/NULL/空域，ALL取反向比较ANY的NOT。纯候选复制有证明；可失败RHS不能复制。先复用该真值重建并让域内关系只生产一次；不把v66多键Mark改成nullable或混用其Schema |
| 空聚合/HAVING | Spark `DecorrelateInnerQuery`聚合分支和`RewriteCorrelatedScalarSubquery.evalAggregateOnZeroTups/evalSubqueryOnZeroTups/constructLeftJoins`：存在列区分缺组/真实NULL，用原空输入表达式结果修复，再处理HAVING。Duck flatten聚合分支添加域键、必要时LEFT delim、COUNT binding替换为CASE | Spark SubquerySuite SPARK-15370在Project/HAVING/Aggregate、SPARK-43098 no COUNT bug with group-by；Duck `test_correlated_grouping_set.test`，其中带HAVING一例是skip，不算可用正例 | `empty_aggregate_value`、present_slot、原HAVING/empty_having、fixed-group路径已有。缺可组合的“原本全局还是显式分组/空结果存在性”传播；把COUNT按函数名一律补0不足。保留显式分组零组、HAVING删除行；迁移空输入求值规则时仅解释既有白名单，不能执行未知函数作编译证明 |
| Project/Filter/Join与HAVING位置 | Spark Decorrelate按算子递归、保留缺失属性、Join双侧域对齐，外连接不简单拉谓词；PG17.4 `optimizer/plan/planner.c:1009–1067`只在无聚合/volatile/subplan及合适grouping条件下移动/复制HAVING | Decorrelate suite SPARK-43780 inner/non-equi/left join及preserves predicates；RewriteSubquerySuite SPARK-50091防聚合塞入Join条件 | `move_grouped_local_having`、独立外层HAVING、聚合前后`attach_params`已有。缺统一的域/输出/消费属性，而不是再造聚合前后两套执行系统。保留原来源类型及ACL，按字段身份映射；GROUPING SETS缺键不能被普通GROUP BY规则替换 |
| DISTINCT/集合算子 | Spark Decorrelate `underSetOp`、`pushDomainConditionsThroughSetOperation`、`pushDomainConditionsThroughSemiAntiJoin`：各分支引用取并集，重新映射对应域字段；集合去重/计数包括域。Duck flatten SET_OPERATION/DISTINCT分支按统一列序附域列并更新binding | Decorrelate suite SPARK-36124 UNION、INTERSECT ALL、EXCEPT ALL/DISTINCT；SubquerySuite set ops检查新增域组键与Join条件 | `union_targets`与Worker SetOperation已有；相关普通DISTINCT/ON已有选行或分组。去相关前门禁不是执行节点缺失。迁移双分支域映射及计数规则；私有域字段不泄漏结果Schema，分支CAST不得跨越各自LIMIT；错误状态不能作为业务DISTINCT键 |
| ORDER/LIMIT/OFFSET | Spark Decorrelate Offset/Limit：按域ROW_NUMBER筛选；Duck flatten LIMIT：提取紧邻Order到窗口，按域行号，offset+limit饱和；明确拒绝非常量limit/offset | Decorrelate suite SPARK-36191 limit/order/aggregate；Duck `test_correlated_subquery.test`的LIMIT0、仅OFFSET及ORDER | `correlated_ordered_relation/slice_relation/global_slice`已有ROW_NUMBER/RANK、参数化v67、精确20位结束位置与NULL/负值守卫。复用并作为公共规则的终结步骤；不退回上游常量限制，也不把全局聚合输入置空替代结果切片。域从等值固定键推广到显式域时再补映射 |
| 窗口穿过关联域 | Spark Decorrelate Window给partition/output补domain字段，当前断言不允许window表达式本身有outer引用。Duck flatten WINDOW改写绑定并给各窗口partition追加域 | Decorrelate suite三个window测试，其中correlated columns inside预期断言失败；Duck `test_correlated_window.test`也有一例明确unsupported | 现有完整分区/帧/排名/取值执行可复用。缺窗口关系内的域传播；先支持“相关过滤在窗口下、窗口参数为本层字段”的Q07，不能把上游禁例当支持。窗口参数直接混合外字段另列具体需求，不能偷换为全部窗口已完成 |
| 帧/peer/取值需求 | Duck `function/window/window_value_function.cpp::WindowLeadLagExecutor::EvaluateInternal`、`WindowValueLocalState`，`include/duckdb/function/window/window_aggregator.hpp::EvaluateSubFrames`保持有序不交叠子帧；Spark `expressions/windowExpressions.scala::NthValue/NTile`要求foldable参数 | Duck `test/sql/window/test_lead_lag.test`、`test_ntile.test`、`test_window_groups.test`、`test_window_range.test`、`test_window_exclude.test_slow`代表段落 | cspark已有帧描述、空帧补偿与按需value；动态offset/NTH/NTILE与PG兼容增量不能被Spark常量前提覆盖。Worker自有deferred window处理不能直接用Duck提前物化参数替代。缺的是消费者需求合成，不是帧计数算法；用既有完整分区+消费标记演进 |
| 非递归CTE/词法与共享 | Spark `analysis/CTESubstitution.scala::apply/traverseAndSubstituteCTE`按作用域解析定义；Duck flatten MATERIALIZED_CTE/CTE_REF改写关联字段绑定。PG inline规则为当前接入参考 | Duck `test_correlated_subquery_cte.test`；cspark现有CTE撤权/遮蔽/共享用例源码 | `inline_safe_ctes`、`cte_scope/correlation_cte`、候选声明者memo、`shared_roots`/Dataset shared_materialization已有。复用词法与生产者身份，域传播不能按引用者重新选CTE；不迁移Spark的名字优先级配置作为PG方言。不可变共享/内联保持当前明确选择 |
| 条件需求/错误状态 | PG `executor/nodeSubplan.c::ExecScanSubPlan`明确标量与ANY/ALL语义；HAVING迁移见上。上游去相关不是cspark的PG物理首错模拟器；Duck侧副作用测试skip | cspark `tests/protocol/local_plan_test.cpp:197`后v68编码/非法状态；`tests/worker/local_plan_test.cpp:306`后NULL候选、未选CASE/空输入；resident nested-slice、multi-aggregate、mixed-group-control等 | v68只有None/Cardinality/NegativeOffset/NegativeLimit；`capture_sort_demands/sort_plan_demand/distinct_plan_demand/aggregate_transition_binding`还读取实际PG计划顺序。现有机制保留；缺跨算子的统一需求描述、一般异常值化。先统一已有3类状态的传播；算术/CAST异常不凭空宣称已可延迟，是否扩契约见D2 |

### 实际源码获取入口

- [Spark DecorrelateInnerQuery 4.0.1](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala)、[subquery规则](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala)、[计划测试](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuerySuite.scala)、[谓词改写测试](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/RewriteSubquerySuite.scala)。
- [Spark结果测试固定commit](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SubquerySuite.scala)、[窗口表达式固定commit](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala)。
- [DuckDB subquery binder 1.4.3](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/query_node/plan_subquery.cpp)、[依赖连接消除](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/subquery/flatten_dependent_join.cpp)、[量化测试](https://github.com/duckdb/duckdb/blob/v1.4.3/test/sql/subquery/any_all/test_correlated_any_all.test)、[scalar测试目录](https://github.com/duckdb/duckdb/tree/v1.4.3/test/sql/subquery/scalar)。
- [PG17.4 SubPlan](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/executor/nodeSubplan.c)、[PG17.4 planner](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/optimizer/plan/planner.c)。

Duck/PG归档校验及关键文件一致性已核对，不代表检查了整树无本地修改。Spark额外猜测的两个文件路径返回404，GitHub tree API返回限流403；未把这些失败当作上游缺能力的证据。已取得的具体源码/测试足以支撑上表有限结论。

## 5. 正常执行、错误与恢复：借鉴时必须带上的前提

当前链路是 PG解析/绑定/ACL和初始Plan → C adapter → `pg_operator_graph.cpp` owned BoundPlan → master `relational.cpp`/Dataset/RDD → LocalPlan校验/编码 → Worker `local_plan.cpp`原生DuckDB绑定。PG Query的词法信息可以辅助转换；不要把本方案理解成直接Query替换既定Plan入口。

正常纯域关系可以用现有Project/Distinct/Join/Window/Aggregate/SetOperation表达：先从当前外输入导出需要的域字段，去重只减少内层纯计算，再按域回接**原外输入**保留重复数。非等值谓词留在域内Filter，不能越过聚合/窗口。全局聚合带存在列及空输入修复；显式分组按域保留多组并检查标量基数。NULL域回接采用NULL-safe，原`r.k=o.k`仍严格等值。

错误路径不能机械复制上游：cspark的候选及三类错误状态已延迟到消费，CASE未选分支/外层空输入不消费；错误状态未知/负计数要拒绝，不能伪装NULL。不同域的状态不能混合，DISTINCT不能因为状态不同改变业务重复数；共享根不能为每个消费者重算。总性白名单目前承担“可以暴露所有域/复制候选”的证明，公共规则取代局部路径前必须给等价证明或采用更强的域内消费实现，不能先删除白名单。

上游相关源码不提供cspark的Stage/Attempt恢复合同。本次没有审计Spark调度恢复或Duck崩溃恢复；不称为迁移这些机制。候选若仅生成现有公共图，继续现有wire版本、固定读取、Stage输入和Attempt输出选择；若新增字段/错误种类，则涉及codec最低版本、保存计划、Worker拒绝未知合同、master新造片段、持久重放和结果发布前验收，必须单独评审。本次只核对接口入口，不重新证明所有恢复分支。

## 6. 有限候选实施计划（待授权）

下列是最多四个实施批次的候选依赖顺序，不是工期估计，也不是本次授权。D1–D3确认后才能冻结相应验收预期。若某批输入已由现有路径满足，则复用并缩减该批；不能为凑批次重写。全部批次只对A1–A9负责，不追求全部PG或Spark兼容。

| 批次 | 输入与前置依赖 | 输出、涉及模块 | 验收标准与可替代处理 | 明确不包含 |
|---|---|---|---|---|
| B1 纯关联域与结果恢复 | D1确认；当前scope/字段/共享根、总性证明、Scalar/Mark；固定Q01–Q05/Q09/Q12 | adapter转换期域描述（所需外字段、映射、存在列、scalar证明/计数）；先覆盖Project/Filter/inner及outer Join、Aggregate/HAVING。优先生成现有owned图，GraphAdapter校验；master/Worker复用 | A2–A5正向闭环：非等值COUNT、非固定分组标量的零/一/多组、NULL/重复和HAVING；计划无残留外部引用，字段可追溯；原等值/固定组/三值专项保持。可替代`decorrelate_scalar`中纯聚合与非聚合分支反复提键/造存在列、量化纯候选重复构造的一部分；删除前逐条对应旧用例 | 不迁移Join顺序/分布策略；不新增运行期Apply/SINGLE，不开放易变/副作用，不处理一般异常捕获；不移除现有可失败状态路径 |
| B2 阻塞与多分支的域传播 | B1域返回值、纯表达式前提；现有排序/帧/集合节点及参数切片 | 同一规则访问器增加Distinct、SetOperation、Sort/Limit、Window；集合两侧统一域字段并重绑定，窗口追加域分区；接Q06–Q08。主要adapter/GraphAdapter，公共校验按已有能力加强 | A6及A7纯结果组合：集合ALL/DISTINCT袋、不同分支outer引用、每域排名/切片、原参数切片与WITH TIES。正向Q06/Q07必须执行成功而非新门禁。可替代`correlated_ordered_relation`局部包装与若干顶层`windowClause/setOperations`一刀切门禁的已覆盖部分 | 不增加窗口函数/类型，不扩到窗口表达式直接任意outer引用、行相关LIMIT、LATERAL；不把窗口完整分区改成截断输入 |
| B3 既有需求和状态的可组合传播 | D1与D2明确选择；B1/B2；现有v58/v67/v68和deferred-window机制 | 转换期统一“无需求/当前行/目标行/帧/完整输入/共享生产者”描述，保留具体表达式依赖；仅已有三类错误状态穿过选定聚合、HAVING、排序、集合和窗口消费边界。adapter/GraphAdapter/Worker、master消费屏障（需要时） | A3/A5/A7/A9；固定原nested-slice、multi-aggregate、mixed-group-control、filtered/partition-window-prefix代表项；加D2选定的输出依赖Filter和共享消费者实例。区分未消费不报错、已消费必错与D1首错策略；可替代重复需求分类/状态组装和部分PG证明旁路，逐路径等价后才删除 | 不做通用异常捕获/TRY，不新增SQLSTATE全集，不根据估计行数消去错误；不因无法证明就把原范围内查询全部拒绝并称完成。若D2选择一般可失败表达式，该部分需明确扩契约，不能偷偷计入本批 |
| B4 八项复核与有限整合交付 | B1–B3冻结制品、A1–A9条目、D3差异选择、部署环境先准备完成 | 保留八项表；VALUES/现有表达式类型/SRF/SQL内联回归映射，修订唯一责任文档中的已证实边界与滞后描述；只修规则引入或原固定清单暴露的缺口 | 原范围结果、计划不变量、权限/Describe/缓存、受影响保存恢复；按测试规则对最终制品一次范围匹配验收。当前main源码冲突组合若继续在交付中，须按仓库规则纳入最终整合验证，不以旧分支专项替代。已有覆盖quick不重复；可删除的局部实现须有“替代规则→旧用例→新断言”清单 | 不合并活动CBO分支、不推送；不默认TPC-DS全量/容量/物理多机；不启动递归/UDF运行时/新时区库；不自动增加第五批 |

本方案优先保留 adapter 的等价转换职责，用**编译期**域/需求记录组织规则；不是把全局优化搬进frontend。若B1证明现有图确实不能表达某个A项，再提交最小计划字段提案，列校验/版本/执行/恢复影响，不预先重构。

实施验收分三类：计划结构断言（域字段、引用消除、共享身份、类型/NULL/计数）、结果袋/显式顺序与错误需求、PG接入权限/缓存及受影响重放。上游测试只提供反例结构；PG用于已采用的关系/权限与明确求值增量，Duck用于已采用的计算类型，不能统一选一个引擎包办oracle。既有记录中SQLSTATE可能为远端XX000，是否提升为另一兼容目标须单独确认。

## 7. 需要用户决定的具体事项

### D1：求值约束和具体PG首错顺序的完成边界（推荐先确认）

源码证据：`sort_plan_demand/distinct_plan_demand`读取Sort/Result/HashAggregate等形状；`capture_sort_demands/aggregate_transition_binding`取同次PG的aggregate transition身份；Worker v68只按编译生成的状态消费。现有保护真实存在，本方案不擅自删除。

可讨论输入：

```sql
PREPARE demand(integer,integer) AS
SELECT min((SELECT v FROM r ORDER BY g LIMIT $1 OFFSET $2)),
       max((SELECT v FROM r ORDER BY g LIMIT $2 OFFSET $1))
FROM o;
-- (-1,-2)：两个参数切片都失败；(-1,0)/(1,-1)分别检查单个必需错误。
-- 外包CASE FALSE、HAVING FALSE以及参数custom/generic时，分别登记
-- 原PG是否消去输入，与cspark必须消费的表达式域；本次不预测首个SQLSTATE。
```

备选一：保持所有已承诺需求保护及当前已实现首错兼容；新增通用规则只承诺已消费必错/未消费不提前错，不把某个PG计划的竞争错误顺序新增为完成条件。**推荐**。现有首错实现先保留，未来替换如改变历史行为仍须列出影响并确认。

备选二：将同次PG custom/generic物理消费/transition顺序也作为所有新增组合的正式契约。影响是继续携带/证明PG计划身份，流式Unique、增量Sort及跨Stage多错误组合都需要覆盖；不再是仅移植Spark/Duck关系规则能完成的任务。

不能选择“扩大未定义行为而忽略错误结果”。无论选哪项，结果、基数、三值、CASE/FILTER既有保护、聚合输入已消费错误均不能降低；只决定未被正式采用的多错误竞争与计划偶然行为。

### D2：这一轮需求统一做到哪一层

具体证据：`pg_operator_graph.cpp::window_prefix_safe`只接独占同序/纯输入Filter；v68 DeferredErrorCode只有三类；`unsafe_grouped_expression`拒绝任意算术/CAST等可失败生产者。下面两例属于原窗口/表达式组合范围，不能仅靠新拒绝宣称完成：

```sql
-- W1：窗口输出依赖Filter改变需扫描到哪里；e不是原始输入谓词。
SELECT * FROM (
 SELECT id,lag(CASE WHEN id=3 THEN 1/(id-id) ELSE id END)
              OVER (ORDER BY id) e FROM o
) w WHERE e IS NOT NULL ORDER BY id LIMIT 1;

-- W2：共享窗口生产者，两个消费者有不同需求；不能取前缀交集。
WITH w AS MATERIALIZED (
 SELECT id,lag(CASE WHEN id=3 THEN 1/(id-id) ELSE id END)
              OVER (ORDER BY id) e FROM o
)
SELECT e FROM (SELECT e FROM w ORDER BY id LIMIT 1) a
UNION ALL SELECT e FROM (SELECT e FROM w ORDER BY id DESC LIMIT 1) b;
```

备选一（推荐有限方案）：B3覆盖已有三类生成状态的组合传播，以及W1/W2各一类已有窗口可失败参数的消费域，不添加一般异常捕获。固定正向/错误预期后实施；其他一般算术RHS明确仍未完成，不把八项总体标为全部完成。

备选二：本轮目标要求任意既有可失败表达式跨所有这些算子同样组合。则需要额外最小合同：表达式总性/失败性与可重复性属性、状态产生与消费位置、有限错误类别/载荷、共享需求合成及版本兼容；现有整数状态不能无依据装下任意异常。先评审该合同及每算子合法转换，不能当成普通换函数实现。影响主要是common/protocol/adapter/master/Worker及重放，仍不改变角色权威。

选择有限路线是有限阶段交付，不是以拒绝查询完成原总目标。W1/W2本次没有运行，不声称是复现失败；源码门禁和消费限制是当前证据，授权后须先确认其绑定计划和目标需求。

### D3：已采用方言与类型差异是否在本轮迁移

证据：[类型差异清单](../reference/type-semantics-differences.md)登记PG先折叠、ROUND/SUM/文本等；`normalize_numeric`/公共推导和Worker函数合同按入口适配。例子：`SELECT 5/2`及列/参数版本；`SELECT round(2.5::numeric)`与`round(x)`；`SUM(integer)`当前Decimal(38,0)；`SELECT lag(v,k) OVER(ORDER BY id)`的动态偏移、动态NTH/NTILE区别于Spark foldable约束。

推荐：本轮保持已明确采用的Duck计算方向与当前登记兼容例外；A1检查表示/精度/Describe一致，既有差异不被无声改变。需要消除常量/列/参数差异时，逐签名决定折叠前规范化或保留兼容例外，纳入固定清单后再实施。不能只替换Worker的ROUND，更不能把PG已折叠值当Duck计算证据。默认不新增完整多方言模式。

### D4：三个确实缺公共契约的扩展议题（只评估，不默认实施）

| 议题及SQL/证据 | 选项与影响；推荐 |
|---|---|
| TIMESTAMPTZ日历RANGE：`ORDER BY ts RANGE BETWEEN INTERVAL '1 day' PRECEDING AND CURRENT ROW`；`local_plan.cpp:350`明确拒绝月/日，`LocalCalendarOffset`有三分量却没有session timezone/tzdb权威。跨DST的日不是固定24h | ①继续仅纯微秒，日历项明确未完成；②固定UTC日历（与会话PG可能不同，需采用）；③传递命名时区+tzdb版本并参与缓存/恢复，保持日历语义。推荐本轮①，需日历能力时再从②/③选择，不能把day直接转微秒 |
| 递归：`WITH RECURSIVE t(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM t WHERE n<3) SELECT * FROM t`；公共图为DAG、没有工作表/迭代与停止权威，adapter明确拒绝recursive CTE | ①只记录扩展差距；②限定Worker内递归并定义完整任务/取消/资源/重试；③master迭代工作表与持久状态。推荐①；②③均不是普通非递归CTE规则移植，未审计其完整上游恢复机制，不作工时判断 |
| 非内联/原生UDF：`CREATE FUNCTION f(int) RETURNS int LANGUAGE plpgsql ...`后业务`SELECT f(k) FROM o`；`expand_sql_functions`仅允许安全IMMUTABLE无表SQL表达式，公共计划无函数实现版本/分发/状态生命周期 | ①保留安全SQL内联；②静态原生注册+稳定ID/摘要/ACL/重放；③动态库或其他语言隔离。推荐①；②须函数权威和Worker实现匹配合同，③更大范围。不能由Duck向量接口存在推导通用UDF已接通 |

多SRF zip/输入相关生成器属于普通关系扩展的后续候选，若原目标仅为扩展评估，写清现有IntegerSeries与缺失行展开/zip规则即完成评估；不是本轮隐含实施。非固定分组、非等值关联聚合、集合与窗口域传播则是B1/B2普通实现事项，不能一并归为上述架构决策。

## 8. 推荐路线与本阶段停止条件

建议确认D1备选一、D2有限路线、D3保持登记语义，D4继续只评估；然后另行授权B1→B2→B3→B4。先证明现有图能承载域传播，已有闭环直接复用；必要公共字段须以具体无法表达的不变量提出，不预设重构。每批的输入/输出/排除项与A1–A9绑定，新增边界先归属，不能不断追加必做批次。

本阶段已交付：八项状态、固定候选清单/SQL、公共机制及上游测试对照、有限批次和具体待决定事项。结论是**已有执行原语较完整，关联域/需求的可组合转换仍有实质实现缺口；一般异常值化、时区权威、递归和非内联函数不能从既有节点推导出来**。源码审计不是运行正确性证明，也没有给完成比例或剩余天数。

文档静态检查：本报告的本地链接目标存在，代码块成对；仅新增本文件，无实现文件改动。没有运行任何构建或测试，未重审全部历史日志，未检查上游完整调度/崩溃恢复；上述不确定性保留。报告文件保持未提交。

交付后停止。没有授权实施或引擎验证；本报告不触发构建、测试、合并、提交、推送或持续推进。
