# SQL 基础能力收口审计

本审计按用户最初八项范围固定收口清单，不使用完成百分比。审计制品为 `codex/sql-foundations` 的 `2e0a44f`，已通过 `5030f41` 合入本地 main `ba53a9b`。以下“已具备”只指记录的主路径，不代表完整 PostgreSQL 兼容。架构仍遵循[标准设计](../design/README.md)；详细契约见[SQL 实现说明](../reference/sql-foundations.md)，历史批次与证据见[交付记录](../work-items/sql-foundations.md)。

## 原八项对照

| 原范围 | 已具备的主路径 | 本次收口剩余 |
|---|---|---|
| 1. 已有成果整合 | operator-extension 已在 main；保留类型布局，LAG/LEAD 版本迁至 v45，后续 LocalPlan 最高 v66。已再次合入 main 的 Exchange/Hash 与文档重组，构建、适配器、模块、Exchange 专项通过 | 无新增整合实现；最终报告须明确分支尚未合回 main、未推送 |
| 2. 窗口函数 | FIRST/LAST/NTH、NTILE、PERCENT_RANK、CUME_DIST；LAG/LEAD value/default、帧取值和动态 NTH 索引按请求行求值。W3 对照 10 条结果及两条错误边界 | M1 已修复并验证同序无分区有限消费者；Filter/分区后有限需求仍列独立边界 |
| 3. 窗口帧 | GROUPS/EXCLUDE；整数、DECIMAL、浮点 RANGE；DATE/TIMESTAMP 日历、TIME 与 TIMESTAMPTZ 微秒偏移；与排名、取值、聚合、FILTER 组合及空帧修复 | 会话时区相关的 TIMESTAMPTZ 月/日偏移需契约讨论；其他有限消费者边界单独披露 |
| 4. VALUES | 独立、派生子查询、JOIN、非递归 CTE、集合输入；有类型 NULL、精度、参数、安全子查询单元格与保存恢复 | 无新增主路径；可失败单元格与 LATERAL 保留限制 |
| 5. 子查询与 CTE | 非关联标量/EXISTS/IN/ANY/ALL；纯相关 EXISTS 比较与布尔组合；等值相关标量及聚合、基数守卫；非递归内联/共享 CTE；多层 EXISTS 新探针通过 | M2 已验纯等值关联过滤下的 IN/ANY/ALL；M3 已验两层相关标量、内层纯聚合生产者 |
| 6. 关系组合 | JOIN/聚合/HAVING/分组集/DISTINCT/集合/排序/LIMIT/OFFSET 已有组合修复和 PG 对照；修复排序后标量守卫、目标 SRF 与 DISTINCT ON/GROUPING 的顺序 | 无新增主路径；复杂动态 LIMIT、任意 DISTINCT ON 相关结果等作为明确后续边界 |
| 7. 表达式与类型 | main 的公共类型布局；显式整数 CAST、共同类型、日期时间、NULL、CASE/COALESCE、分组字段身份与精度修复 | M4 已验 UUID/bytea 相关标量候选值贯通；不能把基础类型支持外推为所有子查询组合支持 |
| 8. 扩展评估 | INTEGER/BIGINT generate_series 关系/受控目标 SRF；纯控制参数；不可变、无表 SQL 标量 UDF 内联、默认/命名参数和权限变更已验 | 递归 CTE、非内联 UDF 的具体契约见下；输入相关 SRF 等仍明确受限 |

## 固定主路径待办与验收

本列表用于下一轮实施顺序。发现其他边界时先分类、记录；不自动升级为同等必做项，也不删去已有已知错误。

| 编号 | 固定范围 | 最小验收 |
|---|---|---|
| M1（已验） | LAG/LEAD 当前行 offset 表达式需求域；见交付记录 M1 | 同序无分区 LIMIT/OFFSET：未请求行错误不触发；请求行错误保留；NULL、零/负偏移及越界 default，目标 value 仍按目标行取值 |
| M2（已验） | 纯等值关联过滤下的单列 IN/ANY/ALL | true/false/NULL、空 RHS、重复、NULL 外键；SELECT 与谓词组合；保留 SQL 三值逻辑和完整关联条件 |
| M3（已验） | 两层相关标量生产者、内层纯聚合 | 直接相关 MAX 嵌入外层相关标量；零/一/多行及 NULL；嵌套 EXISTS 通过证据保持。一般 Apply 不作为本项隐含交付 |
| M4（已验） | 已有 UUID/bytea 类型的等值相关标量 | 非 NULL、类型 NULL、无匹配与多行基数错误；既有整数/BOOLEAN 路径不回退；不得借 PG 本地执行绕过 C++ |

完成每项后独立提交、更新本表和能力矩阵。M1–M4 已完成聚焦验收，接下来以原八项主路径和复用证据进行一次范围匹配的最终验收；不循环扩大到完整 PG 兼容。确实无法在现有契约下闭环时，提供具体源码/SQL 证据和最小方案供用户决定。尚有明确实现缺口时，总目标保持 active。

## 初始诊断证据

`python scripts/test_pg_resident.py build/cspark .deps/pg-sql-inline build/cspark_pg.so --case closeout-audit`，基线 `2e0a44f`。独立未加载扩展的 PG 提供期望结果；诊断逐项记录结果，不以存在缺口伪装测试通过。

- 产物：`runs/pg-resident-90s3eojk/closeout-audit.json`；日志：`runs/sql-foundations/closeout-scope-audit.log`。
- 8 个探针：多层 EXISTS 1 项匹配；LAG/LEAD offset 两项在未请求 id=22 处错误（远端 XX000）；关联 ANY/ALL、多层标量、UUID/bytea 标量五项明确拒绝（0A000，unsupported predicate SubPlan contract）。
- UUID/bytea 的更深根因尚未在此诊断证明；需要沿转换纯度检查、候选聚合和类型校验定位，不能仅凭拒绝推断 DuckDB 不支持。
- 复用 main 整合后的 135 条 PG 结果、8 条门禁、8 条基数错误；W3 窗口 10 条结果及两条错误、Worker 专项和模块检查。尚未重跑完整 CTest、恢复、物理多机或容量验收。

## 独立后续边界与验证限制

这些边界不等于已通过，也不因列入后续而静默放行：窗口输出依赖/可失败 Filter、分区有限消费者、多窗口共享排序和日历帧错误优先级；可失败子查询整个 RHS 的延迟需求、混合内外层表达式与一般 Apply；带可失败表达式/未证明类型组合的 DISTINCT ON 相关输出、动态 LIMIT/OFFSET；LATERAL/输入相关生成器、多 SRF zip/ROWS FROM 与其他 SRF 类型；SQL UDF 复杂重复/未用参数；新路径的通用持久重放。远端错误目前可能是 XX000，不能宣称已与 PG SQLSTATE 完全对齐。原广域 RPC/容量超时证据仍未关闭。

## 确需架构或语义决定

- 递归 CTE：公共计划是 DAG，尚无工作表/迭代节点；即使 DuckDB 有递归内核，也需定义 master 与 Worker 对工作表、UNION 去重、停止、取消、资源和恢复的权责。最小方案与固定依赖证据见交付记录的 extension-assessment。
- 非内联/原生 UDF：需定义函数登记、版本、二进制和状态生命周期；现有不可变无表 SQL 内联主路径不需要这套新契约。
- TIMESTAMPTZ 日历 RANGE：当前自有计划缺少会话时区/tzdb 权威；`src/protocol/local_plan.cpp` 明确拒绝月/日分量，纯微秒已有支持。需要先决定时区语义归属，不能把日历日默认为固定 24 小时。


## M1–M4 后的诊断复核

M4制品基于 `0f1d13d`（加本批候选聚合修复），`runs/pg-resident-03oc6ruw/closeout-audit.json` / `runs/sql-foundations/batch-m4-audit.log` 中八个探针全部与独立PG结果匹配。M1–M4独立验收与提交记录见交付记录；这八条并非原八项的全部验收，也不覆盖上列后续边界。下一步完成证据覆盖核对与一次范围匹配的最终检查，不能仅凭探针全绿宣布总目标完成。


## 最终制品的聚焦收口（793b9db）

四组固定主路径在同一最终制品上顺序执行一次，43条独立PG结果、6条错误边界全部通过。注册快照仍为102项；没有将它称为全CTest通过。日志和逐项产物索引为 `runs/sql-foundations/final-acceptance/manifest.json`：

| 专项 | PG结果 | 错误边界 | 产物 |
|---|---:|---:|---|
| window-prefix | 15 | 3 | runs/pg-resident-fauqlyjj/window-prefix-acceptance.json |
| correlated-quantified | 14 | 0 | runs/pg-resident-4y05arw_/correlated-quantified-acceptance.json |
| nested-scalar | 6 | 1 | runs/pg-resident-9koxrgs_/nested-scalar-acceptance.json |
| typed-scalar | 8 | 2 | runs/pg-resident-2zq6yk9b/typed-scalar-acceptance.json |

原八项代表性历史产物均已在当前worktree重新读取并记录SHA256与条目数量，索引为 `runs/sql-foundations/final-acceptance/evidence-index.json`；它明确标为历史复用，不代表在793b9db重跑。详细批次含版本/类型、窗口帧、VALUES、子查询/关系组合、SRF/UDF及恢复证据，仍以交付记录和原制品的具体范围为准。尚无整个原八项在最新main上的联合验收证明。

核对时本地main已前进至 `e230bbf`，相对已整合的 `ba53a9b` 新增Q14/Q64 Dataset/Exchange、优化器开关、固定来源统计MapJoin和部署文档。本分支未纳入该批，不能称为最新main集成；不为本轮正确性收口自动扩大成性能优化整合。当前分支未合回main、未推送。

M1–M4固定主路径已完成，不等于原目标无剩余。现有有限消费者/可失败生产者等属于明确实现边界，不能冒充只能等待用户架构决定的事项；递归工作表、非内联UDF版本权威与TIMESTAMPTZ日历时区才是前述具体契约讨论项。后续按这些边界的实际SQL影响继续判断，保持总目标active，不用阶段性验收或历史证据标记全部完成。


## Filter需求的具体缺口与已完成切片

`runs/pg-resident-7jpg6g_k/window-consumer-audit.json` 证明有限Filter消费者曾既提前报错，也因Filter下推隐藏PG要求的错误。现已实现纯原始输入Filter、无分区同序的扫描前缀边界，替换该形状的临时拒绝：原生COUNT FILTER标记所需扫描前缀，投影依赖防止丢弃行窗口错误被下推隐藏。取值窗口八条PG结果（含6000行跨chunk/OFFSET）、两条请求错误和输出依赖Filter门禁已验；NTILE/聚合另有六条PG结果及三条初始化/帧错误，具体产物见交付记录。窗口输出依赖/可失败谓词、分区和不同排序等继续受控，不外推为所有消费者完成。历史诊断和临时门禁记录保留在work-items，不作为当前支持面的结论。

分区窗口进一步闭环了显式分区键ASC NULLS LAST加窗口键、或省略最外层ORDER BY的独占消费者有限前缀，包含纯输入Filter/OFFSET；master复用Gather以避免Hash阶段提前发布全部窗口结果。无有限需求/共享生产者保持原Hash，其他分区顺序及共享需求继续列限制，具体源码与失败/修复证据见交付记录。

直接返回的内层非聚合标量已补非负基数状态提升，已验两层/三层及外层LIMIT/CASE需求；不是一般可失败RHS或Apply。内层未证明组合表达式、谓词及未固定组后键仍按具体限制披露。

固定相关键上的直接嵌套标量组后消费已验GROUP BY/ROLLUP/HAVING、NULL/重复及有限需求；未固定相关键与一般内部表达式仍列明确限制。

searched CASE/COALESCE/布尔短路中的生成嵌套标量状态也已按分支域提升；简单CASE词法参数域已另行补齐；一般算术失败RHS等仍未证明，不把“条件域已接”外推到所有表达式。

关联量化比较已扩至纯全局COUNT/MIN/MAX及HAVING零/一行输入，保留空RHS、实际NULL、外层NULL和组后ROLLUP；非等值相关的多组RHS与可失败聚合仍列具体限制，不再把全部“关联聚合ANY/ALL”称为未接。

等值相关显式分组多行RHS已进一步完成16条PG结果与非等值/保留关联的需舍入常量门禁验证，保留原分组/HAVING及NULL关系域。通用adapter规范化单侧BOOLEAN、分离聚合前/后参数域，既有135条组合结果/8门禁/8基数错误和19条全局聚合量化结果保持；不靠SQL形状或嵌套层数枚举，仍保留非等值、分组集、行数裁剪、内部子链接和可失败RHS限制；后续纯显式GROUP BY内的DISTINCT ON已复用相关域选行关系，不再统一列为缺口。

已补混合有符号整数/DECIMAL比较的无损扩宽及相关键，PG纯Group节点也统一进入既有分组表示；INT64最小值附近精确比较、普通/常量分组空输入与NULL已验。窄化和其他可失败转换继续作为明确限制。

DISTINCT ON相关标量已沿既有ROW_NUMBER与标量COUNT守卫补齐纯等值、同类型或可精确统一整数/NUMERIC相关键的不同键/返回值形状：每个相关域先按原排序选行，再检查结果基数。MATERIALIZED CTE、多个键、ROLLUP、CASE未消费分支与相同值/全NULL多组错误均有专项对照；剩余未证明类型组合、可失败表达式与动态/未证明有界RHS是实现事项，不能列为等待用户决定。历史失败诊断与修复证据见交付记录。量化子查询复核还发现清除DISTINCT ON会把应为false的ANY变为true；现复用选行关系后再作三值比较，未证明形状不删除选行。

组后量化消费进一步统一到同一关系转换：普通RHS仅暴露相关键，分组RHS保留原组并追加局部键；DISTINCT ON保持先选行。SELECT/HAVING、ROLLUP/COALESCE以及COUNT/MIN/MAX左值沿已物化分组域接入，原输入参数/FILTER仍在聚合前。当前阶段与边界证据见交付记录，不再把所有组后普通量化列为未支持。

纯等值相关的固定非负ORDER BY LIMIT/OFFSET已接既有ROW_NUMBER/RANK窗口切片，支持标量/量化、普通DISTINCT、DISTINCT ON及显式分组/HAVING后再裁剪、WITH TIES和ALL/NULL边界；原关系先完成，窗口行号与同序排名分别处理跳过/结束。纯全局COUNT/MIN/MAX及HAVING也按至多一行结果保留/删除接入，正数OFFSET/LIMIT 0删除结果，不能改成空聚合输入。动态边界及可失败RHS等仍列具体实现边界。没有删除有界输入来扩大支持。

原PREPARE成功/EXECUTE失败的纯等值相关参数切片缺口已接入v67消费守卫与符号边界关系转换。custom/generic矩阵覆盖标量、量化、聚合、EXISTS、DISTINCT/分组/同序选行、空域、NULL和有限消费；动态结束位置在精确20位NUMERIC域计算，不溢出BIGINT或冻结缓存参数。其他行相关/可失败边界仍属具体实现事项，不是等待用户架构决定。

组合复核修复了普通单引用CTE中未选CASE仍触发参数切片负值错误的问题：在添加内部守卫前展开受控简单投影，MATERIALIZED保持原生产域。两种缓存模式46条结果/4条需求错误与原CTE专项通过；嵌套参数切片已接v68多类别有序状态提升：普通标量消费前两条生产结果，受控Sort按实际custom/generic计划区分全部输入、排序前缀和无需求；条件、空域、复制CTE及权限保留。普通DISTINCT已接实际HashAggregate/完整Sort输入域；全局COUNT/MIN/MAX及相关键固定的GROUP BY已接可失败聚合的输入/FILTER/HAVING，多个聚合按实际PG transition身份与原行位置选首错，结果CASE/COALESCE/严格NULL已接同次消去证明；独立总性HAVING合取项已接输入/结果双重过滤；外部BOOLEAN参数与无独立控制的总性聚合谓词OR已保留聚合后需求及同次原生transition证明；总性CASE/COALESCE/严格NULL混合HAVING已接同次常量化与实际恒假输入Result证明，保留generic消费及仅输出恒假的输入错误；纯外层行的独立总性HAVING已按关联域控制候选与最终错误守卫，保留FALSE/NULL不消费输入及空组区别，候选生产关系与状态仍整体校验总性；只有HAVING关联的封闭总性全局聚合候选已接既有InitPlan零/一行结果，外部非递归CTE按声明域递归证明无行依赖且整体验证总性后也可作候选来源，保留物化与共享关系，整数字段/外部参数到NUMERIC的完整值域扩宽也进入总性证明；普通GROUP BY的总性本层HAVING合取项已在原始生产赋号前移入输入WHERE，保留分组集及剩余聚合HAVING的需求边界；固定关联分组的完整键表达式已接聚合外结果CASE及混合HAVING控制，保持输入错误与custom/generic需求绑定，显式分组WHERE恒假/NULL的零组需求已接同次原生证明；未证明的混合HAVING需求域、流式去重、未证明的transition身份/聚合需求、非固定分组/分组集/窗口/集合等中间边界和一般可失败RHS仍待实现，不能标为架构阻塞。
