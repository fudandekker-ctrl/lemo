# Q14/Q64 执行计划比较与本次收尾

本次分支 `codex/exchange-semantic-reuse`，从 `main` 的 `55517b0` 开始；已交付代码截至 `9f56c57`。后续收尾只完善技术设计、保存分析结论及核对已有证据，不继续开发分层迁移、广播策略或 SQL 优化。总体契约见[标准设计](../design/README.md)，分层职责见[数据描述与规划分层](../design/data-description.md)。

## 已交付与验证范围

| 提交 | 已实现行为 | 实际验证及边界 |
|---|---|---|
| `8629f10`、`79a8c43` | 已有 Hash/Broadcast Exchange 的保守语义复用；消费字段映射及编译期来源证据 | 基本执行及原始 Q14/Q64 精确结果通过；不新增任意子图物化；[完整记录](exchange-semantic-reuse.md) |
| `9f56c57` | RDD 降低中沿用已有精确单键 Hash 分布，支持 InnerJoin、Filter、直接投影 | 两个 core 测试及九个既有/五个新增 Worker 场景通过，Q14/Q64 精确结果通过，但两条 SQL 未命中该规则；[完整记录](hash-distribution-satisfaction.md) |

| SQL | 原始基线 Stage/Task | Exchange复用后及当前 Stage/Task | 结果 |
|---|---:|---:|---|
| Q14 | 137 / 185 | 65 / 101 | ordered_equal，100行 |
| Q64 | 83 / 125 | 56 / 92 | ordered_equal，0行 |

不把 Stage 减少等同耗时收益。此前单次 SQL 请求样本：基线 Q14/Q64 为7.103/4.888秒，Exchange复用最终样本4.855/3.158秒，单键沿用最终样本4.587/3.577秒；环境、缓存和开发任务并发未受控，不能据此归因或承诺稳定提速。单键沿用对这两条图没有额外结构收益。

cspark 为本机 macOS ARM64 双单槽 Worker，Spark 为 `.194` Linux x86_64 单机双 Executor，数据为原 DuckDB 1.4.3 TPC-DS SF0.01，原SQL/Schema及输入摘要核对一致。实际对照 Spark 3.5.2，设计参照固定 Spark 4.0.1，二者不混称。同机多进程不作为物理多机、容量或匹配硬件性能证明。

按用户要求仅做基本功能与两条SQL；未运行当前制品完整99条、完整CTest或复杂恢复矩阵。本次最后仅改文档，进行内容、链接和diff核对，复用上述代码制品证据，不重复引擎回归。

## 剩余 Exchange 的完整数量与范围

以下是保存物理计划中的 Exchange 定义计数；Spark排除ReusedExchange引用，实际Stage另从事件日志统计，不能把两者等同。

| 查询/计划 | Hash | Broadcast | Gather | Range | 实际Stage |
|---|---:|---:|---:|---:|---:|
| Q14 cspark当前 | 43 | 6 | 14 | 0 | 65 |
| Q14 Spark默认 | 14 | 7 | 1 | 0 | 24 |
| Q14 Spark关闭广播、保留复用 | 31 | 0 | 1 | 0 | 34 |
| Q64 cspark当前 | 48 | 2 | 3 | 1 | 56 |
| Q64 Spark默认 | 4 | 13 | 0 | 1 | 20 |
| Q64 Spark关闭广播、保留复用 | 48 | 0 | 0 | 1 | 51 |

当前cspark两条图各有两个无Exchange Stage。原始计划中E表示Exchange身份，S表示Stage身份；身份不按编号连续出现，不能根据最大编号计数。

### Q14：63个Exchange

| 生产计算分组 | 全部Exchange编号 |
|---|---|
| cross_items及维表/重复分支 | E1/2/3/4/5/8/9/10/11/14/15/16/17/18/20/95/96/101/102/103/106 |
| 主查询三渠道Join | E19/21/22/23/24/62/65/66/105/107/108/109 |
| avg_sales事实输入Hash | E25/27/29 |
| 三渠道销售分组 | E34/77/120 |
| avg_sales六条结果链 | E31/32/33、E41/42/43、E74/75/76、E84/85/86、E117/118/119、E127/128/129 |
| ROLLUP | E130/131/132/133/134 |
| 最终结果 | E135 |

| 具体机会 | 当前根因及Spark对照 | 后续主要归属 |
|---|---|---|
| E32/42/75/85/118/128，六处再次Gather | Complete AVG已为单Task；ScalarSubquery仍无条件Gather。Spark只有一次SinglePartition后完成最终AVG/标量结果 | Dataset单分区保证及Gather满足；RDD核对具体域 |
| E22/65/108，SemiJoin后同item键Hash | E19/62/105已建立左侧item分布；当前传播白名单不含LeftSemiJoin | Dataset保留左侧分布的证明；RDD兼容校验 |
| E15/17/101/103，同品牌三列再次Hash | INTERSECT前后保留三列值，但隐藏Hash列裁剪后重算；未证明集合算子/复合表达式分布。Spark的NULL安全物理键可能展开为coalesce/isnull，不能机械对比算法 | Dataset集合输出属性、复合键表达式及NULL契约 |
| 六套avg_sales结果链的15个重复Exchange候选 | 完整离线Stage指纹为三组各六份；adapter为多消费者clone标量子图；Gather未开放复用，AVG/ScalarSubquery/可失败表达式祖先证明未补。Spark使用ReusedSubquery | Dataset物理准备的已有边界等价复用，保留参数/基数/错误及输出生命周期 |
| E95/96/101/102/103/106与E9/10/15/16/17/20 | web引用多了整数/NULL占位列与投影组合，最终裁掉；内部规范化不等价，不能直接宣称六个已可省 | C++关系列裁剪/投影组合，随后Dataset复用 |
| E130–134五路ROLLUP | 当前逐set建立四个Hash和总计Gather，总计另有无Exchange的S63；Spark为Expand加一次包含grouping_id的分组Hash | 语义展开与Dataset物理降低，保留合成NULL/真实NULL及重复set行袋 |

E34/77/120来自不同渠道的完整分组，当前需保留，Spark也有对应三条Hash。E135承担最终TopK结果汇总，职责不能删除。其他日期→item、item→日期等换键交换在当前Hash策略下需要保留，改变广播选择才可能减少搬运。item的E3/21/107还存在输出宽度/排列差异，不能按同表名直接合并。

### Q64：54个Exchange

| 生产计算分组 | 全部Exchange编号 |
|---|---|
| 维表输入与预连接 | E1/2/3/5/7/11/21/23/26/27/29/30/33/59 |
| 主事实链两份前缀/分支 | E4/6/8/9/10/12/17/20/22/24/25/28/31/32/34/36/58/60/62/63/66/69/70/72/74 |
| cs_ui Join/聚合/内部排序 | E13/14/15/16/18/53/54/56 |
| cross_sales聚合 | E38/76 |
| 最终自连接 | E77/78 |
| 全局排序边界 | E79/80/81 |

| 具体机会 | 当前根因及Spark对照 | 后续主要归属 |
|---|---|---|
| E16/54 Gather与其后的内部Sort | cs_ui SQL无ORDER BY/LIMIT；BoundPlan n59/n163却恢复了PG物理顺序，SubqueryScan的restore_order是源码落点。Spark只有后续SortMergeJoin需要的分区内排序，没有该全局Gather | adapter区分语义要求；Dataset保留真正排序、消除无要求的物理Sort |
| E18/56再次按item分发 | E15/53最终分组本有item桶，内部Gather/Sort破坏布局；去掉后还需补聚合结果/Filter/Project的分布传播 | Dataset属性与满足，RDD落实 |
| E53/54/56/58/60分别重复E15/16/18/20/22 | 五组完整离线Stage指纹相同，SUM/退款加法及Sort/Gather祖先阻断复用；年份过滤前是公共前缀。E21为1999、E59为2000，二者不能合并 | Dataset已有输出等价证明；与排序消除项重叠 |
| 主链大量换键Hash | store→cdemo→hdemo→item/ticket→promo→item→income_band→sold_date→address→item→customer组合→current_hdemo→first_sales_date→first_shipto_date→current_address，单键沿用不能覆盖。Spark广播维表，关闭广播后Stage由20增到51 | Dataset广播/Hash成本选择，关系层提供合理Join树 |
| E27广播cd2、E28/66复合Hash及E29客户输入 | 当前先以婚姻状态不等式连接cd2，再用客户和cd2组合键Join；Spark先接customer，再按cd2键广播Join，婚姻状态不等式作残余谓词 | C++逻辑Join重关联；Dataset选实现，不能仅替换广播开关 |
| E38/76完整分组 | 当前输入按current_addr分布，不能证明15列完整分组共址。Spark连续广播保留item分布，分组含item所以无该聚合Shuffle | Dataset Join输出和聚合分布推导，依赖上游策略选择 |

E13/14复合item/order Hash不能自动满足E15按item聚合；Spark广播returns后仍保留按item合并的Hash。E77/78当前从15列Hash改到最终三列Join，不能直接省，Spark也保留两侧交换；可另行考虑聚合提前选合法分组键子集，但属于分布选择而非已满足判断。E79/80为Range边界min/max汇集与广播，E81为Range分发；Spark也有范围建立与全局排序工作，不能根据文本缺少两个Exchange就宣称两个职责可删。

## 后续边界与复现入口

上述是只读分析：可消除表示SQL与现图显示没有该额外分发需求；候选仍需等价及实现证明，均未生成新执行图验收。重分区消除、结果复用和策略改变互有重叠，不能相加为承诺Stage数或耗时；原始Q64为空，不作为大规模效果证明。

后续先按[分层设计](../design/data-description.md)把现有关系级物理属性与满足决策收敛到Dataset，再以具体Q14/Q64机会作功能闭环。语义排序交接和Join顺序各留在adapter与逻辑层，RDD保留具体分区校验，继续只复用已有独立执行/发布边界。采用基本功能和两条SQL验证，不用构造场景替代原SQL收益证据。

详细本地证据位于本worktree的 `runs/q14-q64-stage-comparison/`，该目录被Git忽略，不随分支合并自动复制：

- `remaining-exchange-analysis.html/json`：117项生产键、消费者、判断与Spark对应；`q14/q64-exchange-inventory.json`为逐项原始提取。
- `q14/q64-current-execution.json`、`q14/q64-current-classification.json`：最终图及完整结构指纹，候选不等同可执行复用证明。
- `spark/q14-default-physical.txt`、`spark/q64-default-physical.txt`及no-broadcast计划、timing和原事件日志：实际Spark 3.5.2对照。
- `exchange-final-q14-q64/report.json`、`hash-satisfaction-final-q14-q64/report.json`及对应telemetry下execution.plan：原始SQL与最终制品结果。
- `hash-satisfaction-core.log`、`hash-satisfaction-final-basic3.log`、两轮final-artifacts及summary：聚焦验证和制品摘要。

主线合并可复用上述分支证据，但有源码冲突或组合风险时按实际影响选择基本验证，不把分支测试报告称为合并后全仓验收。合并窗口确认提交已包含并保留所需本地证据前，不清理本worktree或runs。本文只记录本次基线交付与后续入口，不授权继续实施。
