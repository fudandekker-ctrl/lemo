# Q75 保留侧 Inner/Left Join 重关联

本文记录 Q75 在历史 BoundPlan 路径上的诊断。当前 PG 计划交接见 [NativeQuery 与 SourceBinding](../reference/protocols/bound-plan.md)，Join 的保留侧及 NULL 语义见[SQL 语义参考](../reference/sql-semantics.md#joins)。

## 问题和范围

基线 main `88bd403`，自动 MapJoin 默认开启。三节点 SF10 Q75 单次19.6915s，
历史 Spark 热轮中位数6.9114s，100行与旧lemo逐值逐行一致。该比较非同期、非稳态。
业务SQL本来先关联Books商品，再关联退货；PG导出的初始BoundPlan已经把商品Join放在Left Join后。
仅生成计划的 `join_collapse_limit=1` 对照恢复原显式Join顺序，未将该参数改为产品默认。
PG FDW统一10000行和固定扫描成本只是接入占位，不能代表真实来源统计。

C++规则原来在Left Join边界停止重排。最新原计划中Books来源9944行，store分支在关联
Books前仍处理27504533行，先物化约655MB，再经退货Left Join物化约234MB。
本批只在master原关系规则内补齐保留侧重关联，不更改PG职责、来源统计、MapJoin阈值或运行时权威。

## 实现合同

沿 `reassociate-join` 开关，`reassociate_left_join` 使用
`(A LEFT JOIN B ON ab) INNER JOIN C ON ac` → `(A INNER JOIN C ON ac) LEFT JOIN B ON ab`。
支持上层左右输入镜像和两层之间的单消费者直接投影；ac必须可证明只引用A/C，且有等值连接键。
原Left输出必须为直接字段，原Join和投影边界不得共享；A/B/C仅允许已证明的Input、Project、
Filter、InnerJoin区域，不穿过共享根、聚合、Limit、窗口或其他Join种类。

新早期Inner Join使用私有字段身份。Left Join保留原输出字段及补NULL语义，并带出C字段；
原根改为Project，完整保留公共Schema、最终算术及其候选行求值边界，不做DISTINCT或假设键唯一。
每次改写重验BoundPlan；原16轮/256改动、10000节点/字段及深度预算保持。
单向降低待处理形状，重复优化须幂等；独立来源、固定快照和共享根合同不变。

新路径使用严格可失败性门禁：移动的输入及两个Join谓词含窄化CAST、潜在溢出等需验收表达式时拒绝。
旧Inner-only规则的固定前缀等例外没有扩大；最终输出的检查表达式留在两个Join之后。
不实现右侧/Full/Anti/Mark重关联、一般成本搜索、外连接消除或通用Apply。

## 实际读取的上游依据

- PostgreSQL **17.4**，runner只读依赖覆盖`91a68f1e`中的固定源码：
  `src/backend/optimizer/README` 的Valid OUTER JOIN Optimizations identity 1及不可跨nullable侧的反例；
  `src/backend/optimizer/path/joinrels.c::join_is_legal` 的SpecialJoinInfo左右关系域合法性检查；
  `src/test/regress/sql/join.sql` 的outer Join、非匹配行、NULL及嵌套Join测试片段。
  采用identity 1保留侧条件及补NULL/重复行约束；适配为既有owned字段坐标，不引入PG规划状态。
- Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
  [joins.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala)：
  实际核对ReorderJoin的InnerLike输入、重排后恢复投影，以及EliminateOuterJoin的独立null-rejecting条件。
  本批采用PG明确的outer identity，不声称Spark ReorderJoin直接覆盖该形状；未全面审计Spark所有外连接规则。

上游测试均未执行。改写失败或证明不足保留原图；实际计算错误仍经现有Worker与查询失败清理返回。
本批没有新的失败恢复机制、调度状态或wire协议。

## 验证证据

选择`bound_plan`与`typed_execution`，通过统一runner预览注册、准备与执行。
计划测试覆盖镜像/NULL-safe、开关关闭、输入不变、幂等及nullable侧引用、计算Left输出、共享根、
Limit、移动输入窄化CAST和Join条件窄化CAST的拒绝。
真实Worker保存计划codec往返，32种镜像×NULL-safe×空来源×Hash/Auto组合以双向EXCEPT ALL核对袋语义，
另覆盖最终checked投影的被过滤行不报错、存活行仍报错、空输入不报错。

迭代保留原始失败：首个新反例错误使用改变输出类型的算术导致Schema拒绝；修正反例后发现
新规则需额外禁止窄化CAST，已收紧新路径；本机同时有其他大型构建，执行测试一次超时，
没有放宽超时或停止其他工作。首次远端调用把prepare-target用于执行模式，被runner参数检查拒绝，
未开始测试；随后拆分prepare-only与正常执行。最终Linux Release通过`bound_plan`、`typed_execution`，2/2通过，分别2.25s和60.79s；
报告`runs/q75-analysis-20261029/rewrite/linux-build-report.json`（原远端runner
`20261029T121353Z-e9b87b5c`）。测试数据、故障断言和90秒上限未变。
本机最终计划反例通过`20261029T120635Z-e4468a87`，文档静态检查通过
`20261029T120938Z-a4818397`，没有重跑全仓或上游测试。

## Q75 实测

保持默认MapJoin on、PG规划参数、数据及资源不变，仅替换master CLI
`84855ed7…`；未改动的Worker与PG模块复用原制品。Q75单次
**19.6915s → 13.0128s**，减少约**33.92%**；100行逐值逐行完全相同。
18个Stage、333个Task保持。物理计划显示三路商品Inner Join均位于退货Left Join之前；
store分支进入退货Join的数据从27504533行/约655MB缩至2688213行/约76MB。
相较历史Spark热轮中位数6.9114s仍约1.883倍，没有宣称剩余差距已消除。

制品/来源摘要、原始计划/统计、结果和比较保存在
`runs/q75-analysis-20261029/rewrite-source-identity.json`、`rewrite/`及`rewrite-comparison.json`。
单轮比较仍受缓存与共享主机负载影响；未重复99条或Spark。
诊断记录不授权输出复用，最终Worker空闲核对后已停止本任务容器。

当前改动未提交、未推送，main未修改。
