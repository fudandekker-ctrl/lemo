# 原生 FETCH WITH TIES

本篇记录早期 Query23/Composition15 接入。现行语法字段、版本和动态参数准入见[查询协议](../reference/protocols/bound-plan.md)，Range 路径的并列键保留见[算子设计](../design/planning/operators.md#with-ties-range-field-identity)。

## 范围与表示

旧PG专项已支持常量/外部参数的FETCH WITH TIES，含相关子查询RHS条件；原生入口此前直接拒绝。
Query23 / Composition15为每个owned block保存with_ties，缓存签名包含该语法标记；旧Query22及以下含义不变。
数量与OFFSET沿现先OFFSET后COUNT的绑定与错误合同，NULL OFFSET为0、NULL COUNT无限、负数拒绝。
没有新增Worker算子或Task能力版本。

## 固定源码与适配

实际审阅PostgreSQL17.4 `src/backend/executor/nodeLimit.c` OFFSET/COUNT初始化、零数量不读child及边界tuple比较。
DuckDB2.0.0的LimitModifier/LogicalLimit没有TIES字段，固定归档的源码、头与测试搜索未找到直接实现。
采用Spark4.0.1 `WindowGroupLimitExec`、`WindowGroupLimitEvaluatorFactory` 的Rank路径及`InferWindowGroupLimit`条件作成熟窗口机制参照；
这是基于DuckDB原生窗口节点的兼容组合，不声称DuckDB已有TIES或迁移Spark局部peer裁剪。

正数数量在完整ORDER比较域计算ROW_NUMBER和RANK，筛选 `row_number > offset AND rank - offset <= count`，
避免offset+count溢出；现有owned slice上下界均不超过INT64_MAX，减法保持有界。
NULL/零数量继续普通LIMIT路径，不生成排名。
普通SELECT/DO在既有owner/carrier阶段保留隐藏排序键并只计算一次，筛选后再做可延迟的最终scalar投影；
DISTINCT/Set先形成自己的行域再排名。保留ProjectSet、聚合及窗口阶段，最后显式恢复完整ORDER。
首批采用完整Single域，禁止局部TopN截断边界同行；相关域仍由原scope及DuckDB Binder去关联处理。

## 验证

`native_analysis`新增Query/分析codec、真实native恢复执行和隐藏非输出排序键、offset同行、NULL/零数量、maxbound、
延迟abs错误、DISTINCT/DO/Set场景。`pg_native_with_ties`覆盖PG参数、相关scope、Describe和权限。
`20261029T221928Z-115a4a3b`构建准备通过；`20261029T222002Z-97027d44`中native_analysis（真实内核执行/codec）及pg_adapter通过。首轮PG遇文本CAST节点适配缺口，补既有CAST映射后，`20261029T222328Z-c3ef563f`的pg_native_with_ties通过（4.78秒）。该联合run中lifecycle另有参数边界失败，不记为整批通过。一般外层动态LIMIT不是本专项已证明的旧用例，仍需独立按现有能力矩阵审计，不据此宣称全部动态边界已迁移。
