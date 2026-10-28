# 优化器统计信息清单与缺失策略

本页维护统计信息的含义、获取成本及使用规则。层次职责见[数据描述](../design/data-description.md#来源统计与中间关系估计)，来源操作见[扫描规划](scan-planning.md#显式来源列统计)，本轮验收见[交付记录](../work-items/statistics-information-policy.md)。

## 信息清单

| 指标 | 含义及默认获取 | 获取不到时 |
|---|---|---|
| rows | 固定文件袋行数；本地 Parquet footer，保留重复文件重数 | 独立 rows_known=false；不是零行 |
| stored bytes | 压缩存储字节；本地文件元数据，可按袋累加 | 独立 data_bytes_known=false；不是零字节 |
| NULL count | 按字段 ID/类型绑定的 NULL 行数；各行组均有合法计数才累加 | not-in-metadata / incomplete-metadata；缺项不能当作 NULL0 |
| min/max | 支持有符号整数、窄无符号整数及有限 DATE；完整行组覆盖的包含范围 | 缺失、非法、无限日期或不支持类型均未知；极值精确标记与包含范围分开 |
| NDV | 不含 NULL 的全袋不同值数；仅单个完整列块的合法可选值，或空/全NULL→0、已知非NULL且单点范围→1 | 多文件/行组 NDV 不能相加；一般精确 NDV requires-scan |
| 平均有效载荷宽度 | 非 NULL VARCHAR 的 UTF-8 / BLOB 字节平均值；默认未知 | requires-scan，不以压缩列块大小除行数代替 |
| 定长字段宽度 | 规划类型模型，origin=type-model；不是实测内存 | 不支持类型不建立额外精确事实 |
| logical bytes | 行数乘 NULL 标记和非NULL有效载荷的模型估计 | 变长宽度缺失时未知；已证明全NULL/空输入除外；溢出未知 |
| 单列常见值频率 | 显式完整分析的有符号整数列；每列最多16项，每来源最多16列，NULL另计 | 未采集/类型不支持/列预算超限分别记录，沿原NDV估计回退 |
| 直方图、联合NDV、相关性、可合并sketch | 当前未实现 | 未知，不假装存在均匀实测分布 |
| DuckDB Hash表内存、CPU/I/O成本 | 当前未实现 | 不能把压缩字节或有效载荷当作内存保证 |
| AQE实际输出规模 | 既有有效 Attempt 输出的 rows/bytes | 沿现有输出验收和候选回退；本片不新增Shuffle列统计 |

## 获取边界

默认本地 Parquet 发现会读取页脚列统计，不读数据页、不做去重扫描。列统计最多256列，每个来源最多10000个列块元信息条目；预算不足放弃这次部分列事实、记录 budget-exceeded，保留已有行数/字节及已提供统计。重复路径保留袋重数，但同一文件页脚缓存复用。远程URI/不支持来源标记 unsupported-source，不自动远程采集。

显式 `--analyze-statistics on` 仍是独立完整扫描入口，默认 off，获取全袋精确 NDV、NULL、变长均值和受支持范围；不自动触发。页脚收集不会覆盖已有显式分析值。没有固定来源统计时不会凭空建立零行统计。本地文件仍须遵守不可变约定；核对Schema、行数和大小不构成事务快照或内容摘要。

每个可选指标独立保存来源（provided/parquet-footer/full-scan/derived/type-model）和未知原因。rows_known 与 data_bytes_known 独立；兼容已有聚合初始化的默认 true 表示其数值已知，包括真实零。元信息非法、预算不足、未采集和不适用分别可辨；explain显示前四列的来源和原因。全NULL列没有均值/极值，不应伪造0平均宽度。

## 信息不全时的使用顺序

1. 先使用语义及有效事实建立证明，再使用点估计。exact、upper、estimated、unknown 分开；row_upper仅是证明的上界。
2. 没有NDV仍可用范围证明域外相等/范围过滤为空、两侧域不相交。NULL安全Join还须检查NULL匹配，不能套普通Join空证明。
3. 没有总行数仍可用精确NULL计数估计 IS NULL；NULL0可证明相应过滤为空/保留。AND只有部分条件已知时保留可证明子集上界，不冒充独立性点估计；OR缺项保留父上界。
4. 点估计仅在相关输入存在时使用均匀范围/NDV及独立性假设；Join中间结果的NDV上界可在均匀max-NDV模型中作为假设，输出仅标estimated，不升级为精确计数或证明。这些是假设，不能证明某个值实际存在。非NULL比例不能拿上界计数当实测分母/分子。
5. Project沿用直接字段事实；外连接先利用零匹配/空侧证明，再保守推导NULL扩展；单个直接分组字段可由精确NDV和NULL计数得到组数，即使输入总行数未知。
6. 变长宽度缺失使logical bytes未知；CBO Join顺序和候选比较不把upper行数当点估计。缺信息、溢出或预算不足保留原方案/Hash。旧auto-mapjoin要求来源rows和stored bytes均已知。扫描打包对未知本地大小可探测文件系统，未知远端对象单独分区。

依赖顺序是来源身份/Schema → 各指标独立可用性 → 关系证明/估计 → CBO策略与顺序 → AQE实际输出反馈。统计只影响策略，不证明分布满足，也不改变公共计划协议、Catalog持久化或Attempt输出权威。后续可在此契约下添加高成本采集或新估计器，不要求所有指标同时存在。

当前估计模型的代表查询误差与框架交接缺口见[实测记录](../work-items/optimizer-framework-audit.md)；统计信息齐全不代表均匀/独立性假设成立。

## 单列常见值估计

显式 `--analyze-statistics on` 在原完整分析之后，对前16个受支持的 TINYINT/SMALLINT/INTEGER/BIGINT 列额外分组计数，按频率降序、值升序保留前16项。不采样，不逐文件合并 Top-K；重复文件仍按固定来源袋计数。NULL不进入该列表；空/全NULL列可有已采集的空列表。保留统计有预算，GROUP BY 的计算/内存成本不因此有常数上界，仍使用现有 DuckDB 资源和 spill 路径；默认页脚路径不额外扫描。类型不支持或第17个受支持列保持未知，记录原因。

直接同类型整数 `列 = 常量` 优先使用常见值频率：命中时为该计数/来源行数；未命中时为剩余非NULL行数/剩余NDV，再按行数归一化，并以列表最小频率封顶。无列表保持原均匀NDV估计。范围、普通不等值、NULL安全比较、跨表Join及其他类型不新增频率模型；AND/OR仍沿既有组合假设。

输出依然标 estimated，原证明行数上界不因频率收紧，未命中不直接证明空。绑定校验拒绝超预算、重复值、非正计数、顺序/类型/范围非法、超过非NULL总数及NDV覆盖矛盾。列表仅沿保持原行袋的直接字段Project、Sort和窗口字段传播；Filter、Join、Aggregate、Limit等改变行袋后清除，不将来源频率当中间关系实测。explain仅显示列表条目数及来源，不输出值明细。不新增公共BoundPlan/Task协议、Catalog持久统计或AQE权威。

固定 PG 17.4 算法依据、差异与验收见[单列常见值工作项](../work-items/common-value-statistics.md)。
