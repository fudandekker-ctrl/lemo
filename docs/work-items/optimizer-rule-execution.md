# 规则执行与诊断框架

基线 `e7651c6`。用户授权推进规则执行和诊断、具体策略不扩展，本地提交不推送。当前契约见[框架参考](../reference/optimizer-framework.md#规则执行与诊断契约)。不处理前轮TCP连接超时根因，不通过改变并发/超时/故障强度换取通过。

## 实现边界

内置逻辑描述共用设置及执行，保留原16项逻辑/10项物理开关和执行顺序、默认值、规范化变化预算及主/CBO各自轮数预算。新增固定三阶段、停止原因、规则汇总、可截断事件及逻辑根映射；传播到规划/编译结果。事件0/截断不改变计划；无改写不伪造内部候选拒绝原因。成功改写后统一校验图、公开Schema、版本/共享根及固定来源身份/快照；非法候选和日志记账异常抛错，输入只读。explain沿现有strategy给阶段摘要及节点统计省略数，typed bindings仍完整。未新建wire/统计缓存/策略搜索/AQE激活路径。

`bound_plan`反例覆盖描述和执行顺序、阶段关闭、成本阶段缺Catalog、收敛、轮数/变化预算、规范化耗尽、事件0/1/上限、确定性、事件与rewrite区间、全父关闭仍拒非法输入、公开Schema/来源身份/版本/非法图候选、编译传播与统计文本截断。原26开关独立性、NULL/求值/共享/顺序与成本搜索反例继续执行。resident optimizer-next添加阶段摘要/截断标记断言，保留原SQL行袋、搜索on/off/显式策略与恢复拒绝断言。

## 验证选择

开发聚焦bound_plan与resident optimizer-next已通过。最终全部消费者构建，模块边界、Python语法、文档链接/锚点及diff检查，预览注册和标签后，运行前轮47项完整影响范围一次；含内部表/Catalog来源、全master、PG类型/规划/真实执行、默认Iceberg扫描及网络/typed恢复。同制品补充AQE off完整31场景。不改元信息、Hudi/S3/HDFS特有协议或依赖，不跑这些独立存储批次，不宣称全仓/多机/性能。首次失败及任何补验分别记录。

开发后段只读检查补充了改写日志缩减导致计数下溢的保护；此前正在运行的范围批次主动停止，原始日志单独保留，不能作为完整通过。最终修订重新构建全部消费者及bound_plan聚焦后，再运行选定47项范围。

原始证据保留于 `runs/optimizer-rule-execution/`，生成数据不提交。## 最终结果

全部消费者构建、模块边界（224个源码/头文件）、Python语法、13处修改/新增链接及锚点、diff及注册/47项标签预览检查通过。最终制品完整选定范围首次 **46/47通过**，541.24秒；唯一失败typed_execution为 `network coordinator: no reachable workers`，不是新的改写/诊断断言失败。现场根目录 `/var/folders/ff/vh9xx0px0d90_cc0tg0vt76m0000gn/T/cspark-typed-execution-56590` 及首轮日志保留。这个错误来自调度backend启动时没有通过健康/容量探测的Worker；具体失败连接及根因未定位，不宣称环境故障或已修复。

同一源码/测试/脚本和二进制，仅补验完整typed_execution **1/1通过**，74.60秒。不改超时、并发、数据、故障或断言；47项均有通过证据，但不是一次47/47。完整pg_resident在本轮168.42秒通过，新增阶段/省略标记断言及原搜索/结果/开关/完成态拒绝恢复均通过；不能据此宣称前轮连接超时根治。开发进度一度按已运行数量误报typed_execution通过，完成态结果已按首次失败与补验分开校正。

默认AQE typed恢复 **31/31**随完整CTest通过；同制品AQE off矩阵 **31/31**。既有统计对照工具因消费explain文本，额外通过其独立optimizer-audit入口 **13条查询/26组对照**，分类仍为8 exact /12 estimated /6 upper；它不在默认pg_resident中，不重复已覆盖quick。`347`个生产源码/测试/脚本及主要二进制摘要在完整范围、失败项补验、AQE off和统计工具检查间一致。

主二进制SHA-256：`cbe469af2e0a312fc092365b9425006632b14be925aefc1b64707e906f7c448b`。证据：`registration.json`、`selection.json`、`preview.log`为注册与选择；`artifact.json`为最终制品，`development-artifact.json`及`development-interrupted-regression.log`为停止的开发批次；`regression.log`、`typed-execution-recheck.log`、`results.json`分别保存首轮完整、单项补验及结构化结果；`recovery-matrices.json`指向两份31场景原始报告，`aqe-off-recovery.log`为关闭日志；`calibration.log`/`calibration.json`保存工具兼容检查及原始26组路径。`focused-bound.log`/`focused-resident.log`保留各聚焦证据，resident聚焦发生在最后记账边界保护之前，最终完整pg_resident覆盖相同断言。原始目录均位于 `runs/optimizer-rule-execution/`。

本地提交、不推送。未扩展具体策略、CBO成本公式或AQE优先级；CBO/AQE候选拒绝原因结构化及运行时反馈映射仍是后续框架工作。不宣称完整优化器、全仓/多机验证或性能收益；Worker/TCP可达性问题仍未关闭。
