# 优化器预计/实际反馈关联

日期：2026-10-28。工作区 `f26c/cspark`，基线 `1dfe824`。用户授权框架优先接通预计/实际关联，具体策略不扩展；本地提交，不推送。

## 实现边界

原 `RelationalCompilation` 有绑定与 fragment links，但 lowering 返回 ExecutionPlan 时丢弃证据；Stage 统计只给出运行时选中输出，不能凭同名节点与估计直接拼接。

本轮沿原 compiler→QueryService→Coordinator 增加 master 本地 `CompiledQuery` 与不可变反馈快照，保留完整原逻辑身份、优化后估计及可证明的整个 Stage/port 覆盖。生产 PG 解析绑定、C++ 规划调度、DuckDB 局部执行的职责不变。旧回调仍可仅返回 ExecutionPlan；写入、兼容编译/恢复缺证据时明确不可用。没有新策略、自动调参、全表扫描、wire 或恢复权威。

实际反馈从最终选中 manifests 生成，区分行数比较、上界、未知和存储字节；不拿存储字节比较逻辑字节。融合、重复读取、模糊覆盖及 AQE Stage 定义变化保守未知。默认 256 节点、每节点 64 个选中身份，文本 1MiB。快照/生成/文件失败不使已成功的查询失败，失败查询和恢复清理残留。接口及所有未知原因以[框架契约](../reference/optimizer-framework.md#预计与实际反馈关联)为唯一维护位置。

## 验证选择与结果

开发聚焦 `stage_statistics` + `typed_execution` 2/2 通过（43.70s）。新增契约覆盖完整 Stage/port 与源读取、identity alias、估计/精确/上界/零行/未知、错 query/原计划、重复 Task/Attempt、缺物化、变化 Stage/上游生产谱系、快照独立性和预算。真实 RBO 开关/Hash/Broadcast 场景生成反馈；通过阻塞诊断临时路径验证反馈写入失败不改变正确查询结果。PG 主路径另在原 AQE Portal 场景检查反馈与原计划摘要，SIGKILL 恢复检查缺编译证据。

最终范围按 master 编译/查询、frontend、plan、recovery、console 标签及 internal_tables/aggregation/module_boundaries 选择 53 项。未选 21 项为 Worker 局部资源/执行器与独立 storage/catalog 实现，未改变这些模块的协议或实现；精确名单和理由在 `runs/optimizer-feedback/selection.json`。C++ 全部目标构建完成，模块归属/依赖检查通过（229 源码/头文件），Python 辅助脚本语法及 diff 预检通过。构建中既有缺省成员初始化警告不作本轮新增故障。

审阅阶段补齐了未变 Stage 的传递输入谱系核验，相应 `stage_statistics` 聚焦 1/1 通过（0.41s）。此前已启动的范围预检主动停止，保存 `acceptance-pre-lineage-aborted.log`，不计作完整验收；重新链接全部目标后对最终制品进行以下验收。

最终范围一次验收 **53/53 通过**（541.91s），无失败复验；不是全仓库 74 项重跑。PG 常驻场景在本轮已通过（107.12s），实际保留样例位于 `runs/pg-resident-tkgp2z9p/`：`aqe-off/optimizer-feedback.txt` 有完整物化关联与 exact-match，`main-path-aqe/optimizer-feedback.txt` 将改写后的边界标未知，`main-path-aqe-crash.json` 指向的恢复 Query 中报告 `missing-compilation-evidence`。原始注册、选择、构建和报告保留于忽略目录 `runs/optimizer-feedback/`，不进入 Git；不把旧版本测试或不同制品的通过拼成当前一次整批结果。

## 剩余限制

不测 DuckDB 融合片段内部各算子的实际基数或逻辑有效载荷；不持久化反馈编译证据来支持恢复后关联；不对已改写 AQE Stage 仅凭相同 ID 宣称完整覆盖。当前诊断不参与 CBO/AQE 决策，不是性能收益证明、生产规模验证或所有优化器能力完成。

交付为一个本地提交，未推送；工作区运行时制品及变更源码摘要见 `runs/optimizer-feedback/artifact.json`。本轮仅框架关联，不扩展具体策略。
