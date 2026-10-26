# Hash/Range分布补齐 main集成

main基线`2b6053b`，来源`codex/operator-architecture-review`截至`3642a57`（功能`cc2defb`、S3目录别名测试`3642a57`）。保留main的框架开销优化、AQE trace/metrics与默认开启策略、v36/v37协议文档、AGENTS原则及roadmap。

## 证据复用与验证选择

来源交付记录保存完整68项初跑67通过、S3断言修正后单项通过、metadata 2/2与33条真实PG专项，以及后续相对目录/软链接专项通过；不改写成一次68/68。对应runs报告当前main目录不可见，因此只作为来源记录，不宣称已重新审计原制品摘要。

main自来源共同基线17a318e增加AQE增量写入、快照复用、激活比较与策略开关；来源增加LocalPlan v38/v39、Task v5、ExecutionPlan v12、按键及Range执行。合并制品与两边任何已验收制品均不相同，按docs/testing.md“运行源码组合/公共语义变化”规则，对最终制品一次运行当前注册完整68项，另验独立metadata构建；原计划的AQE off组合恢复因用户最新指令取消，不再追加。复用来源33条PG专项结论，不重复运行独立专项或原始99；相关普通前端/Worker/分布/恢复接口随完整范围覆盖。

## 合并处理

生产源码自动合并后逐项核对coordinator的保序结果拼接与AQE观测并存、encode_plan新增版本与独立验证快照输出并存、计划精确比较覆盖原结构所有成员，新Range枚举不被当作Hash处理。未改变来源算子语义或main选择/发布权威。

测试冲突保留双方：typed_recovery支持shuffle/window/range场景及main的--aqe on/off、保存策略检查和测试专用环境选择；S3采用来源相对目录/别名检查及samefile身份断言。协议文档保留v36/v37并追加v38/v39；main当前文档不被较旧状态覆盖。

## 集成验证

构建、模块边界216文件、Python语法、23处现有本地链接/锚点及差异预检通过。证据目录runs/shuffle-main-integration；只在最终源码/测试冻结后运行完整范围，不把过滤验证称为全仓通过。验证限macOS ARM64单机进程，不证明Linux、物理多机、容量或稳定性能。

## 清理边界

目标worktree在开始时已不存在且未登记；保留来源提交到merge完成，再确认祖先关系并删除分支。其他type-design、trace-timing worktree及stash不属于本次清理范围。仅本地提交，不推送。

## 最终检查与用户收尾范围

用户明确要求不再追加测试、尤其不做性能争论或性能测试，直接合并提交。本次没有运行性能基准或重跑原始99。收到指令时已启动的主CTest实际上已经结束：62/68通过（2336.60秒）；hdfs_bridge、hudi_cow、pg_resident整项超时，pg_internal为socket读取超时，cluster_service为容量等待期限失败，typed_execution为RPC读取失败后无存活Worker。未取得这些失败项的复验结论，不写成全量通过，也不将其全部归为已确定环境故障。

超时期间主机现场曾记录loadavg约204、swap使用约1.6GiB，且存在其他专项进程；这是环境观测，不能排除合并制品问题。按用户指令不调整超时、数据、断言或引擎来追绿，不继续诊断/补验。独立metadata 2/2通过（1.65秒），默认开启的typed_recovery及网络恢复矩阵通过；AQE关闭与新分布的独立组合恢复未执行。运行源码、测试与binary/module摘要在验收期间未变。

实际结果、源文件归属对照、冻结摘要与原始失败日志保存在[集成证据](../../runs/shuffle-main-integration/summary.json)及同目录。该合并按用户最新收尾指令交付，剩余6项失败与关闭策略组合验证属于未解决验证风险。
