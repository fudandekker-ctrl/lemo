# 关系作用域、FROM 子查询与安全 CTE

日期：2026-10-24。基线 `3a8de8721bbdff79638550caadfb083eb5911d17`，原工作区干净。第一阶段只完善已有关系算子的组合转换；PG、C++ master/Worker 和 DuckDB 的职责不变。

## 实现与源码对应

| 能力 | 当前实现 | 验证入口 |
|---|---|---|
| 查询作用域与来源身份 | `src/frontend/pg/plan_adapter.c` 的 QueryScope 区分各层 rtable，按 resno/位置解析派生字段；真实来源统一进入现有绑定。PG 扁平化后的来源次序另行对应，不能直接使用分析树局部下标 | resident 的重复来源、派生表 Join、内层重名列经列别名消歧 |
| 由内而外定型 | 子 Query 先复用 C++ converter 推导；NormalizeContext 刷新外层 Var 的 OID/typmod/collation，并重新解析运算、聚合与 CAST。类型规则仍在现有 GraphAdapter；实际子图 View 的 Schema 决定类型、NULL 与字段 ID | DECIMAL(18,2)/(38,0)/(38,38)、NULL、AVG/除法、外层 SUM/CAST/简单 CASE、折叠常量的内部 typmod、Statement/Portal Describe |
| 普通 FROM 子查询 | SubqueryScan 的独立 subplan 接入 graph_plan，引用按子输出位置转换；PG 已拉平的子查询沿原算子路径转换 | 过滤、聚合、别名、空结果、双 Worker 三分区实际结果 |
| 安全非递归 CTE | inline_safe_ctes 按 PG 17.4 inline_cte 的词法层级匹配及 IncrementVarSublevelsUp 调整，转换为派生关系后共用同一路径。默认只允许单引用非易变 SELECT；显式 NOT MATERIALIZED 可多引用 | 链式 CTE、嵌套同名遮蔽、列别名、显式多引用内联、拒绝默认多引用/显式物化/递归 |
| 各层排序/LIMIT | SubgraphResult 保留基于字段位置的排序属性；PG 辅助 Sort 只提供属性，经投影/有序聚合/Join 重绑定，在内层 LIMIT/派生边界重建公共 Sort。最外层 SQL 顺序仍由现有独立元数据固定 | 内外方向相反、多层 LIMIT/OFFSET、NULL 顺序、LIMIT 0、参数 NULL/0、关闭 PG hash 路径后的分组/MergeJoin |
| 能力门禁 | 每层 validate_scope/validate_from 在 PG 折叠前检查表达式、过滤、Join、HAVING；InitPlan、SubPlan/PARAM_EXEC 不被冒充普通值 | 窗口、外连接、关联/LATERAL、表达式子查询及被 false 掩盖的不支持函数拒绝 |

没有新建公共计划、优化器或调度体系；BoundPlan v4、Dataset/RDD、LocalPlan 和 master AQE 代码未改。输出类型推导仍复用 `src/frontend/pg_operator_graph.cpp`，不是另一套 Describe 公式。当前正常入口仍从 PlannedStmt/Plan 导出图，不宣称已经改成 Query 逻辑计划导出或完成通用逻辑/物理分层。

## 开发过程

初轮真实 resident 检查在最终显示列重名处拒绝：公共 Schema 要求名称唯一。该既有公共契约保留，新绑定用例给结果明确别名；原始 TPC-DS SQL 不改。此后新增外层 SUM/CAST 用例确认必须在同一遍变换中刷新 Var 并重解父表达式，避免旧 PG 函数签名接新类型。简单 CASE 的 CaseTestExpr 同步更新参数类型，PG 折叠的 NUMERIC Const 恢复声明的 typmod，防止只在最外层修复类型。此前一轮聚焦 resident 通过（67.49 秒），新增边界用例将由最终集合覆盖。开发原始 99 条探测为 26/99 精确一致；开发日志在 `runs/relational-scopes-validation/`，不是最终全仓验收。

预检还发现历史 `build/frontend-only` 缓存指向 vanilla `.deps/pg`，Portal ABI 检查在配置阶段拒绝；未进入测试。保留该旧依赖，另建 `build/relational-scopes-frontend` 指向与主构建相同的 `.deps/pg-internal`，独立重建后再验收。这是环境故障，与引擎测试失败分开记录。

## 最终验证

状态：完成，完整回归通过。先完成构建、模块边界、Python/文档差异和注册预检，再运行一次完整主 CTest，包含真实 PG resident、其全部前后端交接、typed execution/recovery 与网络系统场景。虽然运行时只改 PG C 层，嵌套图可改变下游算子组合，因此保守选择完整 68 项；独立 metadata 及 frontend adapter 另验收，避免漏掉独立构建。完整集合覆盖的 quick 不再追加。

原始 99 条使用同一 `runs/tpcds-sf001/`、DuckDB 1.4.3、SF=0.01、原 SQL/24 表原类型和文件摘要；两个独立 Worker 在本机回环执行。最终报告保存逐条 compile/execution/comparison、oracle 和来源检查，并与 `runs/scalar-functions-final/report.json` 的 18/99 对照。DOUBLE 比较采用已有精确值规则，无容差；有 ORDER BY 检查序列，其他结果比较行袋。

最终原始查询结果：[报告](../../runs/relational-scopes-final/report.json)、[逐条状态](../../runs/relational-scopes-final/query-status.md)。**26/99 执行且精确一致，27 条编译接受、72 条编译拒绝，Q19 保留原有分布规划失败，0 条结果不一致。** 原有 18 条全部保留；新增 Q21、Q34、Q46、Q62、Q65、Q68、Q73、Q79。新增查询结果行数为 Q21=5、Q34=4、Q46=93、Q62=6、Q65=0、Q68=16、Q73=0、Q79=84；不能把两个空结果当作非空语义证明。oracle 99/99、正常来源映射 24/24；原始 SQL、Schema 和 Parquet 文件摘要均由原 runner 固定清单核验，未改 SQL 或类型。汇总：[summary.json](../../runs/relational-scopes-validation/summary.json)。

剩余 73 条首次错误：外层形状 19、内层形状 6、安全内联门禁 14、窗口 10、内部执行参数 9、外连接 4、聚合 2、无 Join 谓词 3、Q19 缺少跨输入等值键 1、ROUND 2、LOWER 1、collation 1、GROUPING 1。这些不是互斥功能盘点；补一个拒绝条件仍可能暴露更深缺口。物化和无谓词 Join 没有通过改 SQL 绕开。

独立 metadata **2/2（0.82 秒）**、干净 frontend-only 构建及 adapter **1/1（1.49 秒）**；模块边界 206 文件、Python 语法、68 项注册和 tier/area 标签预览、文档本地链接、diff 检查通过。源码/测试/构建输入与二进制共 **336 个摘要**固定在 [validated-inputs.json](../../runs/relational-scopes-validation/validated-inputs.json)，最终原始 99 条结束后复核均未变化；完整主回归结束后再次复核，336 个摘要全部未变化。日志在 `runs/relational-scopes-validation/`。

最终主完整回归一次 **68/68 通过，743.09 秒**，包含 Hudi/S3/Iceberg、PG resident 与 Catalog、typed recovery、全部拆分网络故障矩阵，network_cluster 44.78 秒。最终 resident 83.12 秒通过。主日志：[main-ctest.log](../../runs/relational-scopes-validation/main-ctest.log)，独立日志：[metadata](../../runs/relational-scopes-validation/metadata-ctest.log)、[frontend](../../runs/relational-scopes-validation/frontend-ctest.log)。最终没有真实测试失败，历史独立构建环境问题已在验收前修复；开发初次重名列拒绝单独保留，不追改成全绿。完整回归已覆盖 quick，文档收尾不再重跑引擎。

复现：

```sh
cmake --build build
ctest --test-dir build -j 1 --no-tests=error --output-on-failure
ctest --test-dir .deps/metadata-build -j 1 --output-on-failure
cmake -S services/frontend -B build/relational-scopes-frontend -G Ninja -DCMAKE_BUILD_TYPE=Debug -DCSPARK_PG_FRONTEND_DEPS="$PWD/.deps/pg-internal"
cmake --build build/relational-scopes-frontend
ctest --test-dir build/relational-scopes-frontend -j 1 --output-on-failure
.deps/iceberg-tools/bin/python scripts/tpcds_baseline.py --output runs/relational-scopes-repeat --dataset runs/tpcds-sf001
```

本轮转换、测试及标准文档作为一个完整功能边界本地提交，不推送。生成数据和验证日志保持在忽略目录，不提交凭据/数据；验收制品由上述摘要固定。

## 保留边界与最小后续方案

- 默认多引用或显式 MATERIALIZED CTE 不能按复制子图实现一次求值/共享结果。证据是 PG 17.4 `subselect.c` 的内联条件与 CteScan/InitPlan 执行模型；当前 adapter 无此结果绑定。最小后续方案是独立讨论 CTE producer、现有物化输出引用与有效 Attempt/generation 的关系，再接通引用，不能仅删除拒绝条件。
- 关联与表达式子查询仍需要 Apply/Semi/Anti、NULL-aware 或标量单行基数契约；窗口、外连接、集合运算、DISTINCT/分组集、一般函数不在本轮。纯常量无真实来源的派生表仍拒绝，不新增单行关系算子。安全屏障/LATERAL 也不放开。
- 最终显示列名仍必须唯一；中间字段以位置和现有字段 ID 绑定。若要支持最终重名，应先讨论公共 Schema 的显示名/身份分离及 PG 描述交接，不在本轮调整核心契约。
- Q19 的既有分布规划失败与新增暴露的笛卡尔/无谓词连接保持原限制；不顺手扩 Join lowering。
- 当前排序可 Gather 到一个 Task，不新增 TopN、范围排序或性能结论；子查询支持不表示已经接通通用逻辑优化或 AQE 重规划。
- 小规模数据包含空答案及 NULL/零聚合。真实非空/NULL fixture 补充语义证据，但不证明全 TPC-DS 兼容、Linux 新路径或物理多主机验证。
