# CBO候选决策与诊断

基线 `eb38ce0`。用户授权框架优先推进CBO候选和诊断，具体策略不扩展，本地提交不推送。契约见[CBO候选参考](../reference/optimizer-framework.md#cbo候选决策与诊断契约)。

## 实现与边界

把原Hash/Broadcast选择拆成纯候选评估和已有实现落地；结构化区分构建合法性、统计/资源比较资格、模型成本及最终选择，保留原全部准入、门槛、成本公式和严格比较/平局顺序。记录输入CountEstimate质量/来源、回退侧和原因；Hash无成本回退不伪造零成本。原左深搜索只加入区域/最优完整方案汇总、计数和回退原因，不改候选枚举/剪枝/预算。模型ID和传输/中间有效载荷单位明确分开，诊断按原事件预算有界保存并传播到编译结果；截断不影响优化。未新增策略、持久化字段、采集、统计缓存、AQE行为或依赖。

纯评估和编译反例覆盖分数成本、Hash/左右广播、同成本、1分区、已有Hash属性/关闭满足、半连接非法侧、缺行数/upper/缺字节/缺上界、行/载荷/复制量门槛、变长宽度估计与精确/全NULL、不支持算子和键、非法分区数、显式策略/关闭、诊断0/1截断及编译传播。原CBO搜索反例保留，新增原成本/最优方案、单位/轮次/输入及计数的结构化断言，0/1诊断不改变搜索结果。真实resident optimizer/optimizer-next聚焦通过，保留原搜索、左右构建、显式覆盖及SQL行袋断言，并增加候选原因文本断言。

## 验证选择

全部消费者构建和聚焦完成后做模块边界、Python语法、文档链接/锚点、diff、CTest注册/标签预检，运行前轮47项完整影响范围一次；覆盖master、PG类型/关系规划、Worker原生执行、内部表/Catalog来源、默认Iceberg扫描及全部网络/typed恢复。同制品补AQE off完整31场景与消费explain的独立13查询/26组统计工具，不重复已覆盖quick。未改Hudi/S3/HDFS特有协议、Catalog/TX服务或依赖，不运行这些独立存储批次，不宣称全仓、多机或性能。

原始证据保留于 `runs/cbo-candidate-decisions/`。本轮不处理前轮Worker/TCP可达性根因，不改并发/超时/故障强度；实际失败及必要补验分别记录，生成数据不提交。## 最终结果

全部消费者构建、bound_plan及resident optimizer/optimizer-next开发聚焦通过；最终代码构建复核为ninja no work，bound_plan再次通过。模块边界（225个源码/头文件）、Python语法、9处修改/新增链接和锚点、diff、注册/47项标签预览检查通过。

最终选定范围 **46/47通过**，494.27秒；唯一失败pg_resident在既有窗口参数PREPARE语句连接Coordinator时errno60超时，34.55秒。现场 `runs/pg-resident-ayt4xgzi/` 保留。失败前新增候选原因、原CBO左右构建、显式覆盖、搜索on/off/NULL/范围/外连接等专用场景均通过；原生typed_execution及其他46项通过。

同一源码/脚本/二进制补验完整pg_resident，**仍失败**，109.58秒，在另一条既有RIGHT JOIN查询连接Coordinator时errno60超时，现场 `runs/pg-resident-qelgmj7k/` 保留。该次候选、搜索及SQL行袋断言仍通过，另通过DISTINCT ON、排名窗口及49条JOIN USING/NATURAL对照。未调超时/并发/断言/数据/故障，不再第三次盲重试；未查明连接失败根因，不归类环境故障、不宣称完整常驻集成或47/47通过。

默认AQE完整typed恢复矩阵随CTest **31/31**，同制品AQE off **31/31**。消费explain的独立optimizer-audit工具 **13条查询/26组对照通过**，分类仍为8 exact /12 estimated /6 upper。`348`个生产源码/测试/脚本（含新增诊断头文件）及主要二进制摘要在整批、失败项补验、AQE关闭与统计工具检查间一致。

主二进制SHA-256：`d1e73656c8fbf723d6f0ced5ffe2ae471d3b92b05e22ad20615a7d10ef35091a`。证据目录 `runs/cbo-candidate-decisions/` 中，`registration.json`、`selection.json`、`preview.log`为注册/范围；`artifact.json`、`preflight.json`为最终制品与预检；`regression.log`、`first-last-test.log`、`pg-resident-recheck.log`和`results.json`分别保留整批及补验；`recovery-matrices.json`指向两份31场景原始报告，`aqe-off-recovery.log`为关闭日志；`calibration.json`/`calibration.log`指向26组原始报告；`focused-*`保留各开发入口及现场，聚焦发生在最后诊断输入/索引字段补充之前，最终两次pg_resident均覆盖同一专用断言。生成数据不提交。

本地提交，不推送。CBO框架及专用行为已验证，完整常驻集成仍有上述未关闭失败；未扩展策略/阈值/成本公式或AQE优先级，不宣称全仓、多机、稳定性根治或性能收益。
