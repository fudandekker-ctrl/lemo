# 组合式算子扩展与 TPC-DS 验证

日期：2026-10-24。起点 main `3582e13`，工作区已有单机多进程闭环、TPC-DS 基线和 DECIMAL 来源接入改动；本轮沿用并保留，未提交/推送。架构入口仍为[标准设计](../design/README.md)，开发扩展位置见[算子扩展说明](../development/extending-operators.md)。

BoundPlan v4 和 LocalPlan v2 属于当时的执行路径。现行前端交接见 [NativeQuery 与 SourceBinding](../reference/protocols/bound-plan.md)，当前支持范围见[能力矩阵](../development/capabilities.md)。

## 当时完成的范围

- 正常 resident PG 输出 BoundPlan v4：来源契约 + 类型化组合图，取消单表/双来源固定形状限制；旧 v1/v2/v3 保留兼容。
- 多来源内等值 Join（含重复来源）、多个等值条件与残余过滤，复用二输入 InnerJoin；多字段分组、Join 后聚合与 HAVING。
- Sort/Limit 原生节点：全局多键排序、升降序、NULLS FIRST/LAST、LIMIT/OFFSET、LIMIT 0/NULL 与外部参数。LocalPlan v2 增加有界参数，v1 字节布局保持。
- DECIMAL SUM/MIN/MAX，SUM 为 DECIMAL(38,s)，MIN/MAX 保持输入类型，验证极值、NULL、空输入、溢出和 stale typmod；算术仍拒绝。
- 公共 OperatorContract 声明元数和分布作用域。master 生成显式 Gather/Hash，公共 RDD/ExecutionPlan 重验全局计算域，Worker 构造 DuckDB 原生算子。未增加调度器、RPC、输出发布或恢复状态机分支。

零/单键聚合复用已有 partial/merge；多键聚合初版按首键 Hash 后完整分组。Join 按第一个跨输入等值键 Hash，原生节点验算全部谓词。全局排序/截断 Gather 为一个任务，保持后续 Limit/最终投影的局部顺序。

## 开发中发现并修正

PG MergeJoin/GroupAggregate 可能提供隐含顺序而省略 Sort；直接照搬 PG 物理算子会出现行袋正确但 ORDER BY 错误。因此保存 SQL 语义排序要求，在 Limit 前显式建立全局排序，不依赖 PG 的局部算法。测试包含具有 NULL 的复合自连接与精确输出次序。

多层 Join 中 PG 的 OUTER/INNER slot 不能被全局源表达式签名替代。adapter 改为直接子节点字段绑定，最终可见投影引用根输出位置；PG 消去的常量/函数依赖分组字段保留为附加键。原始 Q42/Q52 和定向非空常量分组验证此边界。

开发新增用例曾因两侧 Join 键都被常量过滤而被 PG 优化成无谓词笛卡尔积，触发受支持范围拒绝；改用仍在当前算子范围内的常量分组 fixture。未宣称支持笛卡尔积，也未改写任何 TPC-DS 查询。

## 最终基线

数据和原始 99 条 SQL 沿用 `runs/tpcds-sf001`，24 表、277,976 行、SF=0.01；逐条校验 SHA。正常双 Worker、多进程路径。完整报告：`runs/operator-extension-tpcds/report.json`，逐查询状态：`runs/operator-extension-tpcds/query-status.md`。

- DuckDB oracle 99/99 完成；lemo 6/99 编译、执行且精确顺序一致：Q3、Q25、Q42、Q52、Q55、Q96。其余 93 条明确拒绝，无已接纳查询执行失败或结果差异。
- 上轮正常 lemo 为 0/99；本轮所有原始 SQL 和来源类型保持不变。oracle 配置采用 PG 默认 NULL 排序（ASC LAST、DESC FIRST），记录于报告；未通过 SQL 改写取得一致。
- Q42/Q52/Q55 在标准数据上有非空聚合结果，Q3/Q25 为空；Q96 的小规模标准数据结果为 0，另在 resident 测试保留原 SQL、完整四表来源 Schema，构造重复/NULL/反例数据，得到非空 count=2，并断言两 Worker 均完成任务且发生交换。
- 93 条首个拒绝：复杂业务形状 41、来源/RTE 形状 26、内部执行参数 9、不支持聚合 4、比较/算术运算符 4、函数/CAST 3、表达式节点 2、外 Join 2、非列聚合参数 2。首错会遮蔽更深层缺口，不能把分桶数当成独立功能需求数。

## 验证

环境预检：主/独立元信息构建完成，68/2 项测试注册齐全；模块边界检查 206 文件通过，Python 编译和 diff whitespace 通过。全新 frontend-only 构建及 pg_adapter 1/1 通过，验证前端不引入 DuckDB/master/worker 依赖。

聚焦检查修正字段绑定后，resident 正常会话/双 Worker 算子/DECIMAL/参数/取消/权限测试通过；其余 protocol、dataset、typed_execution、typed_recovery、internal 和 catalog 聚焦场景通过。typed_recovery 增加全局排序/截断的已选 Attempt 重用、重启丢失重算和预算耗尽；原有模式保留。

最终冻结制品回归：主 CTest **68/68**，730.14 秒；独立元信息 **2/2**，0.50 秒；frontend-only **1/1**。主回归只完整运行一次，无失败和环境/bootstrap 故障；先前开发失败已在上文保留。日志和汇总位于 `runs/operator-extension-validation/`。验收前后所有记录的源码、脚本和二进制摘要一致，99 条原始查询摘要逐条复核一致。

## 限制与后续

- 当前是单机独立进程及 loopback 网络验证，未证明物理多机、Linux、新版本混合集群、容量或性能。新增协议使用匹配的所有角色二进制。
- 全局 Sort/Limit 单任务 Gather；没有范围排序、局部 TopN、组合键 Hash 或多键 partial/merge 优化，不能据此推断大数据性能。
- CTE/子查询、窗口、外 Join、AVG、DISTINCT、算术/CASE、一般函数/CAST、笛卡尔积等仍有缺口；PG PARAM_EXEC 仍拒绝。下一轮应按首错和语义依赖选择共同缺口，而非逐查询特判。
- 小数据有空结果，原始 SQL 验证不等于全部算子均在非空路径得到覆盖；本轮用定向非空、重复、NULL、溢出与恢复场景补关键语义。
