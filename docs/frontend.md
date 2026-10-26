# 前端分层与当前边界

当前新增分布策略见[Hash/Range Shuffle 补齐](work-items/shuffle-distribution.md)：分区窗口、等值外/Semi/Anti、集合/分组集与组合分发键已接入；末端 Sort 可范围分发。有分区键的窗口按键Hash，无分区键仍Gather；实际分布由master选择。

生产入口依赖可重放 PG core Portal 补丁，旧 CustomScan 路径不作为默认回退。正常入口为[常驻 PG frontend](resident-frontend.md)：固定 PG 17.4，复用原生认证/会话、解析/绑定/改写/初始规划，业务 Foreign Table 只映射受控来源，在 Portal 分派处经 adapter 将业务计划交 master。PG backend/Portal/DestReceiver 返回最终行、错误和取消，业务查询绕过 PG Executor；不执行本地业务扫描，不加载 DuckDB。

```text
psql / libpq → 常驻 PG 17.4
  → src/frontend/pg/resident.c（PG hook、FDW、权限与能力门禁）
  → src/frontend/pg/plan_adapter.c（PG 计划与表达式导出）
  → src/frontend/pg_operator_graph.cpp（窄 C ABI、自有类型化算子图）
  → src/frontend/pg_gateway.cpp（异步传输、固定上下文刷新、Portal 消费）
  → master SubmitPlan / Query / Stage / Worker
  → master 有界结果批次 → pg/runtime.c → PG Datum / 原生协议
```

缓存描述仅含可复制自有计划；运行句柄在每次执行独立建立。PG 错误只在 C++ 调用返回后触发，PG API 不在后台助手线程调用。取消/事务及子事务回调主动清理，master 消费租约兜底 backend 死亡。源码和构建归属见[模块表](modules.md)，协议见[frontend–master](frontend-master-protocol.md)。

C++ `bind_sql` 在 `src/frontend/sql.cpp` 通过 libpq 和 `CSPARK_FRONTEND_DSN` 调用常驻 compile-only 函数，再核对调用方的固定 Schema/snapshot。`compile_sql` 仍是 CLI 组合入口，调用 frontend 和 master lowering；frontend 不链接 master/Worker/Catalog 实现或 DuckDB。

支持多来源（含重复来源自连接）的内等值 Join、多个等值条件与残余过滤、直接列投影、多字段分组、SUM/COUNT/MIN/MAX/AVG 与 HAVING，以及全局 ORDER BY、LIMIT/OFFSET。DECIMAL(p,s) 来源精度和小数位保持；整数/DECIMAL 的 SUM 为 DECIMAL(38,s)，DOUBLE 的 SUM 保持 DOUBLE，MIN/MAX 保持输入类型，COUNT 为 BIGINT。正常 PG 输出 BoundPlan v4（显式共享根使用 v5；来源契约与类型化算子图），旧 v1/v2/v3 继续读取。外部参数支持既有表达式及 LIMIT/OFFSET；新增 DOUBLE、四则算术、CASE、COALESCE 和数值 CAST；普通 FROM 子查询及安全内联非递归 CTE 已接通（默认不可变多引用及显式 NOT MATERIALIZED 可内联；显式 MATERIALIZED 的不可变 SELECT 走查询内共享根，递归/易变仍拒绝），内层排序/LIMIT 与外层类型重绑定保留。支持来源绑定及已有算子范围内的 UNION ALL，保留分支类型/NULL、重复行和各层排序/LIMIT；普通 SELECT DISTINCT 与 UNION DISTINCT 复用完整分组去重，INTERSECT/EXCEPT 的 DISTINCT/ALL 已接通（LocalPlan v6，双 Gather 完整域）；DISTINCT ON 沿已有排名/过滤保留完整首行；v52已接独立VALUES、ValuesScan和混合业务来源的非空常量Result，v57补安全子查询单元格和完整输入行展开，见[契约](design/README.md#input-values-v57)；可证明为空的Result已接v35；剩余表达式/相关输入边界见[缺口清单](development/sql-foundations.md)。一般自动公共子计划复用、超出已支持子查询契约的内部参数/关联形状、未开放的排名函数/偏移滑动窗口、一般函数/非数值转换等仍拒绝。LAG/LEAD采用v45描述并由v50补齐已有表达式参数按需求值，当前契约与验证见[标准设计](design/README.md#lag-lead-v45)和[持续交付](work-items/sql-foundations.md)。PG OID/slot 只在前端内部存在，公共列引用使用直接子节点序号和稳定字段 ID。文本限定 C collation，Date 常量采用 ISO；无完整 PG/JDBC 兼容承诺。

历史私有 PG/Python 实现在 `src/frontend/private_sql.cpp` 及 `tools/pg_frontend/`，C++ 默认入口仅显式 `CSPARK_PRIVATE_PG_DEBUG=1` 可回到该实现，手工 Python 工具仅保留历史 fixture；相应 CTest 用作历史语义/执行兼容 fixture。默认路径没有私有启动回退。`experiments/pg_frontend` 仍只保留历史说明。当前实施证据见[P05](work-items/P05-resident-frontend.md)，不从 U03 等历史交付推断当前服务完成度。

单表 DECIMAL 来源现支持正常映射、原样投影与 IS NULL。映射精确保存 NUMERIC(p,s)，每次执行校验 typmod；C++ 适配从固定 Schema 取得列的精度/小数位，不从 NUMERIC OID 猜测。SUM/MIN/MAX 和排序复用完整类型；算术和数值转换已接入，见[算子扩展](work-items/operator-extension.md)。

内部模块的权威详细设计见[PG frontend 整体设计](design/frontend.md)。生产扩展链接 `cspark_frontend_runtime`，libpq compile-only 和历史 debug 工具留在独立的 `cspark_frontend` 构建目标；生产扩展不再链接 libpq。

当前补齐的 LOWER/ROUND、SELECT DISTINCT/UNION DISTINCT 及精确范围见[持续补齐记录](work-items/architecture-evolution.md#operator-completion)；后续 COUNT DISTINCT、外连接和 INTERSECT/EXCEPT 增量以标准设计及最新交付为准，窗口仍拒绝。

当前 INTERSECT/EXCEPT DISTINCT/ALL 的 PG SetOp 适配、类型/NULL 与完整 Gather 边界见[标准设计](design/README.md#set-operations-slice)；LEFT/RIGHT/FULL 和左右 Anti 见[外连接交付](work-items/architecture-evolution.md#outer-join-slice)。

当前无排序整分区 SUM/COUNT/MIN/MAX 窗口已接通（LocalPlan v7，先 Gather 单任务），保留明细行与类型/NULL；移动ROWS与GROUPS/EXCLUDE已沿v19/v48接通，整数/DECIMAL RANGE偏移与一般非偏移边界见[v55](design/README.md#exact-range-v55)，FLOAT/DOUBLE偏移见[v56](design/README.md#floating-range-v56)，INTERVAL偏移仍待补；v10 的累计 frame 与 v11 排名增量见下文。见[设计与范围](design/README.md#whole-partition-window)。

LocalPlan v8 已接无排序整分区 AVG 和数值 ABS，保留来源类型，AVG 输出可空 DOUBLE；v10/v11 的累计窗口与排名范围见下文。见[本批设计](design/README.md#window-average)。

LocalPlan v9 已接 RANK 分区/排序/peer 跳号语义，先 Gather 单任务，输出非空 BIGINT；其他排名函数与有序聚合 frame 不由此开放。见[本批设计](design/README.md#rank-window)。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，移动ROWS与GROUPS/EXCLUDE已沿v19/v48接通，整数/DECIMAL RANGE偏移与一般非偏移边界见[v55](design/README.md#exact-range-v55)，FLOAT/DOUBLE偏移见[v56](design/README.md#floating-range-v56)，INTERVAL偏移仍待补。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](design/README.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。同spec混合排名/聚合已接通，PERCENT_RANK/CUME_DIST见v46；移动ROWS和GROUPS/EXCLUDE见v19/v48，NTILE见v54，整数/DECIMAL RANGE偏移与一般非偏移边界见[v55](design/README.md#exact-range-v55)，FLOAT/DOUBLE偏移见[v56](design/README.md#floating-range-v56)，INTERVAL偏移仍待补；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集与子查询的后续 v12—v15 实现见标准设计 remaining-relational-contracts；本段仅记录 v11 历史切片。

FIRST_VALUE/LAST_VALUE/NTH_VALUE已沿LocalPlan v49接入当前整分区、ROWS、无偏移RANGE、GROUPS和EXCLUDE帧，保留输入类型及NULL；NTH使用当前行INTEGER索引，NULL/越界返回NULL，非正数报错。v51开放已有受控可失败表达式的按需求值：value只在所选帧行计算，index在当前行计算，NULL索引/越界/空帧不访问value；具体范围见[帧取值契约](design/README.md#frame-values-v49)与[能力矩阵](development/sql-capabilities.md)。

## 本轮分组集与子查询交接

LocalPlan v12 显式分组集与 GROUPING；v13 单列非关联标量基数节点；v14 有界等值关联全局聚合/EXISTS 等价转换与 Semi Join；v15 非关联单列等号 IN/NOT IN Mark Join。converter 在 PG 缓存描述前逐层定型、权限/白名单检查；Query 辅助等价展开保留空聚合默认值与外连接存在标记，不选择 Join 顺序/分布/成本。PG PlannedStmt/Plan 仍是初始规划交接，纯 C 描述/adapter 输出自有关系语义，master 独立规划 Dataset/RDD/Exchange/Stage/Task，Worker 原生执行。InitPlan.setParam 与 SubPlan.paramIds 只在对应作用域转成自有结果/右列，不能当作任意 PARAM_EXEC 准入。显式MATERIALIZED共享CTE已沿v5接入；不相关EXISTS InitPlan已按存在性关系接入，条件可失败子图仍需需求域；一般相关Apply、跨两个消费子节点的IN操作数等仍待补。完整契约与验收见标准设计和当前开发状态。
