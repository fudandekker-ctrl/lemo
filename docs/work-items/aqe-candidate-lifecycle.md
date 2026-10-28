# AQE候选、核验和激活诊断

基线 `830fa8f`。用户授权框架优先推进AQE候选决策、核验和激活诊断，具体策略不扩展，本地提交、不推送。详细契约统一维护于[master参考](../design/master.md#aqe-候选核验和激活诊断)。

## 实现边界

原纯选择器增加可选固定三项诊断，保持二输入skew→broadcast→coalesce、单输入coalesce和原稀疏门禁。关闭、未产生候选、稀疏抑制、被前序选择覆盖、选中及不适用分别表达；不猜测每个变换内部的拒绝理由。Query-local有界观察器在原Coordinator/AdaptivePlanWriter边界记录输入stage/generation、证明/当前图/候选/前序链核验、不可变记录发布、writer快照、输出/Stage/Coordinator安装和激活结果。

started/completed/failed/stopped及预算拒绝分开；发布成功不等于激活成功。观察器和导出均尽力而为，不参与调度、有效输出选择或恢复，硬崩溃可没有诊断。原多对象安装非事务保证、异常围栏及持久重放职责不变，无新公开wire/依赖/策略开关。默认advisory JSON有1024事件上限及固定计数，可单独关闭/选择诊断目录。

Dataset聚焦覆盖候选开关、优先覆盖、单输入、稀疏回退、观测开关/0与1条截断、正常/异常/提前返回scope、真实非法物化证明拒绝、发布与激活分离，以及真实owner安装拒绝不记成功。resident optimizer增加事件顺序/同stage-revision核验、发布、各owner安装和激活断言，以及关闭观察器仍有原合并与相同行袋。typed恢复脚本在原SIGKILL/重启/丢输出/预算场景中损坏advisory文件，验证依旧按持久链恢复且不重新执行AQE候选/发布/激活；保留既有故障和结果断言，不用诊断取代验证。

开发期修正新头文件前置声明和测试局部名称遮蔽编译问题；Dataset、resident optimizer与CBO 3场景恢复聚焦已通过。这些是开发验证，不替代最终制品范围验收。

## 验证选择

全部消费者构建，检查模块边界、Python语法、文档链接/锚点、diff及注册/标签后，对最终制品运行前轮47项完整影响范围一次。包含master、PG规划与真实执行、内部表/Catalog来源、默认Iceberg扫描、全部网络/typed恢复；同制品补AQE off完整31场景和消费explain的13查询/26组统计工具。原31场景的断言、故障强度及预算保持，新增诊断断言不掩盖原返回码/失败原因。

未改Catalog/TX、Hudi/S3/HDFS特有协议或依赖，不运行独立存储系统批次，不宣称全仓/多机/性能；前轮连接/Worker可达性根因不在本片修复。原始证据保留于 `runs/aqe-candidate-lifecycle/`，实际失败和补验分开报告，生成数据不提交。## 最终结果

全部消费者构建、模块边界（226个源码/头文件）、Python语法、13处新增/修改链接及锚点、diff、注册及47项标签预览检查通过。Dataset、resident optimizer及CBO 3场景恢复开发聚焦通过；恢复脚本最后只调整诊断断言位置，保留原失败返回码优先，最终两份31场景覆盖该修订。

最终选定范围 **46/47通过**，362.58秒。唯一失败pg_resident为既有排名窗口查询的 `cluster capacity wait deadline exceeded`，80.77秒；Coordinator日志此前记录两名Worker的errno60连接超时及任务丢失。现场 `runs/pg-resident-okl5l214/` 保留；QueryService已清理该失败SQL的job，所以没有留存该SQL的advisory文件，服务日志保留。新增AQE候选、核验/发布/各owner安装/激活顺序、关闭观察器及原策略/行袋断言在失败前已通过。

同一源码/测试/脚本和二进制补验完整pg_resident，**仍失败**，33.29秒，在既有 `EXECUTE rank_frame_parameters(0,0)` 连接Coordinator时errno60超时；现场 `runs/pg-resident-dogkb1pt/` 保留。新增专用场景再次通过。没有修改并发/超时/故障/断言来获取通过，不作第三次盲重试；连接根因仍未定位，不归类环境故障或宣称全47项通过。

默认AQE完整typed恢复 **31/31**随CTest通过；同制品AQE off **31/31**。原SIGKILL、Worker重启、丢输出与Attempt预算条件保持；全部恢复先损坏advisory，再按真实持久计划/回执完成原结果/围栏核验，resume快照无candidate/publication/activation事件。消费explain的独立统计工具 **13条查询/26组对照通过**，8 exact /12 estimated /6 upper。`349`个生产源码/测试/脚本（含新头文件）及主要二进制摘要在整批、补验、AQE关闭和工具检查间一致。

主二进制SHA-256：`8dc1bdaac159ce764eebf8eddc717f8284954ee34eb79f3b098b3043bf34f94d`。证据目录 `runs/aqe-candidate-lifecycle/` 中，`artifact.json`/`preflight.json`为最终制品与预检，`registration.json`/`selection.json`/`preview.log`为注册和范围；`regression.log`/`first-last-test.log`/`pg-resident-recheck.log`/`results.json`分别保存整批和补验；`recovery-matrices.json`指向两份31场景报告，`aqe-off-recovery.log`为关闭日志；`calibration.log`/`calibration.json`指向26组工具材料；`sample-broadcast-diagnostics.json`及`sample-coalesce-diagnostics.json`保留本轮实际发布/安装/激活事件样例；`focused-*`及`development-build-*`保留聚焦和开发编译材料。生成数据不提交。

验证了既有门禁拒绝、scope异常、完整安装顺序、SIGKILL恢复和Attempt预算；没有逐一注入所有安装子步骤的分配失败、发布后文件系统异常或64条修订耗尽。诊断不证明多对象原子性、无条件清理或所有崩溃点覆盖。普通关闭/截断仅影响观察；硬崩溃、执行前构造失败和导出失败仍可能无诊断。

本轮本地提交、不推送，具体AQE策略、优先级、阈值、持久协议和原安装/恢复权威不变。完整常驻集成仍有上述未关闭失败，不宣称全仓、多机、性能或网络稳定性根治。
