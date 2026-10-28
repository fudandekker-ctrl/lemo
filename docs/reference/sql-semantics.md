# SQL 与分布式计算语义参考

本文集中解释当前关键语义及实现边界；支持清单只在[能力矩阵](../development/capabilities.md)维护，类型基准见[类型设计](../design/types.md)。版本号表示最早格式门禁或当前兼容点，不是开发时间线。固定参考为 PG 17.4、DuckDB 2.0.0 与 Spark 4.0.1。

<a id="joins"></a>
<a id="set-operations-slice"></a>
<a id="null-safe-hash-join"></a>
<a id="computed-join-keys"></a>
<a id="duplicate-result-labels"></a>
## Join、集合与字段身份

等值 Join 保留原键和残余谓词，NULL 安全等值使用 NOT DISTINCT 语义。安全计算键与扩宽 CAST 可以通过私有 Project 准备，整个谓词仍须通过可失败求值门禁；不能为路由提前执行会失败的输入。

外连接仅在 NULL 扩宽侧改变可空性；Semi/Anti 只输出保留侧，重复行遵循袋语义。固定 DuckDB 1.4.3 等值加残余 Semi/Anti 有独立重复行反例：Anti 用左外连接存在标记，Semi 用任务局部行身份及实际 Inner 匹配保留原袋，详见[反例及修正](../work-items/shuffle-distribution.md)。不要删除这些适配仅因为存在同名原生算子。

Mark/IN/NOT IN 保留右侧全局空/NULL 域与 SQL 三值逻辑；非等值外连接仍须完整匹配域。USING/NATURAL 沿 PG 合并列和列序，FULL 合并键保留 COALESCE。

UNION ALL 保留分支袋与各层排序/LIMIT，自身不声明顺序。DISTINCT/UNION DISTINCT 使用分组等价类；INTERSECT/EXCEPT ALL 按完整行重复次数计算，NULL 属同一等价类。共同 DECIMAL 精度超过 38 时拒绝，不以有损转换掩盖。

显示标签与内部字段身份分开。PG 结果允许重复标签；每层重绑定稳定 ID 与子节点序号，内部列名唯一，不能按名称猜测关联。

<a id="windows"></a>
<a id="whole-partition-window"></a>
<a id="window-average"></a>
<a id="rank-window"></a>
<a id="cumulative-window"></a>
<a id="ranking-family"></a>
<a id="window-multi-count-v32"></a>
<a id="lag-lead-v40"></a>
<a id="lag-lead-v45"></a>
## 窗口与排名

同一逻辑窗口分区完整落到一个 Task；有 PARTITION BY 时按完整键 Hash，无键 Gather，Worker 排序后原生执行。窗口保留明细行与原 frame，同 spec 排名与聚合共享顺序。

聚合窗口支持完整分区、无偏移累计 ROWS/RANGE 和显式移动 ROWS；聚合 RANGE 值偏移、GROUPS/EXCLUDE 及窗口 FILTER 已按类型和表达式范围接入，窗口 DISTINCT 仍未开放；详细边界见[帧与参数契约](sql-foundations.md)。纯 RANK/DENSE_RANK/ROW_NUMBER 的 PG frame 不决定排名计算，可接受已支持类型范围内的偏移/GROUPS/EXCLUDE 形状；不能据此放开混合聚合帧。并列排序的 ROW_NUMBER 和 DISTINCT ON 不承诺稳定选中行。

LAG/LEAD 使用 LocalPlan v45：已有类型的一至三个参数，INTEGER 正/零/负/NULL 偏移，同类型默认值与 RESPECT NULLS。目标行存在且值为 NULL 时仍返回 NULL，只有越界才使用当前行默认值。允许安全逐行偏移，区别于 Spark 的常量限制；可失败参数按已开放的消费域延迟求值，目标 value 与当前行 offset/default 分开；IGNORE NULLS 仍拒绝，有限消费者范围见[详细契约](sql-foundations.md)。见[专项](../work-items/lag-lead.md)。

<a id="aggregation"></a>
<a id="multi-argument-count-contract"></a>
<a id="multi-count-v31"></a>
<a id="multi-count-partial-merge"></a>
<a id="multi-group-partial-merge"></a>
<a id="partition-local-distinct"></a>
<a id="covariance-v33"></a>
<a id="correlation-v34"></a>
<a id="regr-count"></a>
<a id="regression-means-v37"></a>
## 聚合、状态与空域

COUNT 返回非空 BIGINT；无分组空输入 COUNT=0，其他现有聚合通常为 NULL；普通分组空输入无组。SUM(integer/DECIMAL) 为 DECIMAL(38,s)，DOUBLE SUM 保持 DOUBLE；MIN/MAX 保留输入类型。完整规则见[聚合参考](aggregation.md)。

多参数 COUNT 按整行参数的非 NULL 条件计数；DISTINCT 按整个参数向量去重，不能用 ROW 包装替代该 NULL 契约。普通 COUNT 可沿既有 partial/merge，DISTINCT 和 complete-only 混合保留完整组。FILTER 保护各个可失败输入，同时保留全被过滤的组，不提前计算被屏蔽参数。

COVAR/CORR/REGR_AVGX/REGR_AVGY 使用成对非 NULL 输入与 nullable DOUBLE；统计最终值不当作可加状态。CORR 对零方差按 PG 规范为 NULL。REGR_COUNT 降低为既有双参数 COUNT，空域和未匹配关联行返回 0；保留 PG DOUBLE 参数绑定，不能宣称大整数先转 DOUBLE 后仍精确。

REGR_AVGX/AVGY DISTINCT 保留 PG 整对去重域，不等同 AVG(DISTINCT x/y)。BOOL_AND/EVERY、BOOL_OR 复用既有 MIN/MAX 等价降低，不据此开放任意自定义聚合。原函数 EXECUTE 权限在降低后仍须复核。

GroupingSets 保留显式 set、重复集合、GROUPING 位与真实 NULL/合成 NULL 区别；空总计仍产生所需初值。纯分组/整行 DISTINCT 可分区预去重后完整键 merge，不代表一般 Expand 或子集 Deduplicate 已实现。

<a id="expressions"></a>
<a id="null-safe-equality-v26"></a>
<a id="boolean-tests"></a>
<a id="text-padding-v27"></a>
<a id="null-if-v28"></a>
<a id="extrema-v29"></a>
<a id="concat-ws-v30"></a>
<a id="text-repeat-v36"></a>
## 表达式与错误边界

PG 窗口支持函数可能改写 `frameOptions` 而保留原 offset 表达式。转换器遵循 PG 17.4 执行器，只导出当前边界标志仍启用的 offset；例如 NTILE 的帧优化后，不初始化已失效的原始边界。有效边界的 NULL、负数与求值错误检查继续保留。

IS DISTINCT FROM / IS NOT DISTINCT FROM 和六种布尔真值测试返回 BOOLEAN NOT NULL。NULLIF 保留第一结果类型并仅求值其左表达式一次；不表示通用共享表达式或 UDF 已开放。

GREATEST/LEAST 忽略 NULL，全 NULL 返回 NULL，使用显式共同类型。CONCAT_WS 仅分隔符决定 NULL 性，跳过 NULL 内容并保留空串；只开放文本签名，单参数重载由 managed PG 兼容注册。

LPAD/RPAD 按 Unicode 码点处理长度；NULL、负长度、空填充与分配上限保持显式规则。REPEAT 按 UTF8 字节重复、非正次数为空串、严格 NULL 传播，并在分配前检查 PG 实际字节上限 1073741819；不表示 BINARY/ARRAY 重复已开放。

已有 LOWER 使用 C locale 的 ASCII 大写转换，非 ASCII 保持。浮点 ROUND 保留 PG ties-even 等兼容差异，见[差异清单](type-semantics-differences.md)。cspark 的关系改写仍保留显式兼容求值边界；任务内 LIMIT、TopK、HAVING 和输出裁剪服从固定 DuckDB 的优化及错误处理，允许消除未消费计算。不得以强制中间物化重新求值已消除的子树。

<a id="cte"></a>
<a id="cte-two-step-authorized"></a>
<a id="cte-shared-root-runtime"></a>
<a id="cte-materialized-sql"></a>
## CTE 与复用

默认不可变多引用非递归 SELECT CTE 安全内联；显式 MATERIALIZED 使用 BoundPlan v5 查询内共享根。词法作用域、独立引用字段、完整生产者求值域及未引用定义不执行的规则保留。递归、易变、修改型和一般 STABLE/UDF 不由该入口开放。

共享根经 Dataset/RDD 形成单生产者中立物化 Stage，各消费者独立布局。已有 Hash/Broadcast Exchange 仅在生产计算、分发契约和位置字段映射可证明一致时保守复用，不代表任意子图自动物化、一般子查询结果复用或成本选择完成。见[共享 SQL 证据](../work-items/architecture-evolution.md#cte-materialized-sql)与[Exchange 记录](../work-items/exchange-semantic-reuse.md)。

<a id="empty"></a>
<a id="empty-relation-v35"></a>
## 有类型空关系

PG 恒假 Result 可转换为有 Schema 的零行 Empty，沿零来源图、单分区零输入 Task 到 DuckDB LogicalEmptyResult。不得借用业务表、伪造文件或制造一行 NULL。全局 COUNT=0/SUM=NULL，普通分组无组，ROLLUP 空集合按分组集契约产生总计。

恢复使用原保存 DAG、选中 Attempt 和重试预算，不依赖 PG 重编译。一般非空 literal/VALUES 与完整空关系传播优化未由 Empty 叶自动开放。未合入实验与反例保留在[历史状态](../history/development-snapshot-2026-10-27.md)。

<a id="distribution"></a>
<a id="distribution-ordering-slice"></a>
<a id="shuffle-distribution-completion"></a>
## 分布与结果顺序

窗口、等值 Join、集合与分组集按完整等价域分发。组合键使用固定 DuckDB hash 的 DECIMAL(20,0) 私有值路由，原始键和完整谓词保留，Hash 碰撞不能代替语义比较。预算不足或证明不充分时回退完整域。

末端 Sort 可后接 Project/Filter，使用共享前缀与 leading-key MIN/MAX 建立 RangeBucket，桶内按完整 SortOrder 排序、最终按桶号交付；NULL 去相应端点，同 leading key 不分裂。这是插值分桶，没有 Spark 采样/分位点/倾斜均衡保证。有限 Sort→Limit 可先 LocalTopK，再 Gather 候选做全局排序/截断。一般内部范围/顺序满足仍受限制。

单键分布沿用仅在键、桶数、原分区编号及中间变换都可证明一致时免去 Exchange；计算键、多键属性传播、外部 bucket 和自动广播选择不由此完成。当前实现与反例见[Shuffle 交付](../work-items/shuffle-distribution.md)和[属性沿用](../work-items/hash-distribution-satisfaction.md)。

<a id="extensions"></a>
<a id="udf-contract-next"></a>
## 尚未开放的扩展契约

受控SQL表达式函数已具备[安全内联路径](sql-foundations.md#sql-expression-udf)，一般SQL函数、原生和Python UDF尚未开放。PG接受函数、IMMUTABLE标记或能够inline，不独立证明权限、缓存失效、参数求值次数、错误/NULL、版本和Worker分发契约成立。实际内联边界以该路径为准，历史拒绝基线见[反例记录](../work-items/architecture-evolution.md#sql-udf-admission)，原生扩展前提见[函数扩展契约](../design/types.md#函数扩展的前置契约目标尚未实现)。
