# NativeQuery 与 SourceBinding 交接值

## 当前格式与交接

生产输入已拆为两种值，旧 BoundPlan 不再是正常或显式历史执行合同。本文沿用原链接位置，避免文档索引出现第二个协议所有者。

| 值 | 内容 | 不包含 |
|---|---|---|
| NativeQuery | owned 查询作用域、关系/字段身份、表达式、参数及结果 Schema；交固定 DuckDB Binder/Planner/Optimizer | 历史算子图、旧线性 Scan/Project 树、Worker 运行状态 |
| SourceBinding | 来源名称、Schema、可选固定 SourceSnapshot | 可执行查询、物理文件清单、优化或调度决策 |
| StatementPlan | 一个 NativeQuery 及单个可选 SourceBinding INSERT 目标 | 嵌套 INSERT、PG 本地执行授权 |

实现入口为 [NativeQuery](../../../include/cspark/plan/native_query.hpp)、[来源绑定](../../../include/cspark/plan/source_binding.hpp)和 [Statement](../../../include/cspark/plan/statement.hpp)。权限和来源刷新由 [frontend–master](frontend-master.md)合同维护。

## 查询编码

NativeQuery 使用 `CSPARK_NATIVE_QUERY VERSION "PAYLOAD"`，准入版本为现有 native v2–v23。v2–v8 的 owned 平面查询值和 v9 之后的作用域组合值都交同一个原生 Binder，不进入旧关系优化/lowering。具体表达与功能准入以代码校验和[能力矩阵](../../development/capabilities.md)为准。

文本读写上限 4 MiB；RPC 与 PG C ABI 使用更窄的 512 KiB 预算。native 版本、内层版本、结果 Schema 和作用域必须相互一致；分析模板不能作为执行查询。旧 `CSPARK_BOUND_PLAN`、native v1 的历史包装以及分析 magic 均不能通过生产查询解码入口。

网络 `NativeQuery` 消息仅包含独立 native payload，不保留旧图/线性字段，也不能混入 SourceBinding。内部协议要求匹配构建的 frontend/master，不提供旧查询消息与新消息混用的滚动兼容保证。

## 来源元数据编码

SourceBinding 的文本 magic 为 `CSPARK_SOURCE_BINDING 1`，顺序携带引用来源名、Schema 字段数、各字段 ID/名称/类型/precision/scale/NULL 性，以及可选 table_id、catalog_revision、metadata_uri、snapshot_id。名称、Schema 和快照使用来源描述校验；解码最多 10000 字段，文本预算 512 KiB，拒绝 NUL、截断和尾随内容。

网络使用独立 `SourceBinding` 消息。来源固定身份不等于物理文件绑定；master 按固定 Schema/快照解析实际输入，重试不追随 latest。来源与 INSERT 目标的元数据读者不制造查询树。

## Statement 编码

SELECT 直接使用 NativeQuery 编码。INSERT 使用 `CSPARK_STATEMENT 2 INSERT "NATIVE_QUERY" "SOURCE_BINDING"`，整体不超过 512 KiB。输入结果宽度/类型必须匹配目标 Schema，目标须有有效固定快照。旧 Statement v1 不再受支持。

## 测试隔离

旧 BoundPlan 的值、protobuf、codec 和 lowering 位于 `tests/legacy` 及测试 fixture 库，只为已有 LocalPlan/Stage、故障边界和参考结果构造测试数据。它们不编入生产角色，也不提供用户可调用的历史查询执行入口。测试保留不代表生产仍支持旧 SQL 规划链。
