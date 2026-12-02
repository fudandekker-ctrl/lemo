# lemo 三阶段测试、单轮 TPC-DS 与选定 SQL trace

在当前 checkout 工作，先按仓库 AGENTS.md 和 [runner owner](../../../docs/testing/runner.md#nightly-测试与显式归档)理解授权。本文维护执行方法；脚本参数、固定负载、认证、资源、比较规则和归档口径以 owner 为准。

## 判断本次操作

| 用户意图 | 执行边界 |
|---|---|
| 讨论流程、解释历史报告 | 只读，不构建、部署或启动测试 |
| 修改脚本或文档但明确不验证 | 完成修改，不构建、部署、运行测试或远端验证；交付明确未验证 |
| 编译打包 | `build_package.py`，成功生成基础包；不安装或执行测试 |
| 安装部署 | `install_deploy.py` 消费基础包，准备数据、配置、资源及服务；成功意味着测试环境就绪 |
| 执行测试 | `run_tests.py --nightly-deployment ...` 消费已安装部署，直接运行工作负载、oracle 和报告；不隐式编译或部署 |
| 保存／保留／归档结果 | 只对用户指定的完整结果执行独立归档，不重新测试 |

不要在三个阶段之间插入 `--check-only`、环境监察或另行预检。必要来源、数据和就绪检查由所属阶段内部完成，阶段失败就保留报告并停止。`--list` 是可选的本地选择预览，不是执行前必做步骤。已有匹配基础包或已安装环境时可复用，不为提交号或聊天切换重复准备。

完整运行授权包含必要编译打包和安装部署，不为普通准备再次确认；用户限定只测试、不构建、只修改或指定制品时遵从限制。配置、认证、容量、数据或实际代码失败不能通过降规模、换旧制品或盲目重建绕过。

## 选择完整观测或单轮快照

- 完整 nightly：SF10、全部 99 SQL、lemo 与 Spark、R0 预热及 R1–R3 正式轮。
- lemo 单轮：SF10、全部 99 SQL 各一次、无独立预热；执行同文件 DuckDB oracle，Spark 仅使用已有完整原始基线，不启动 Spark 工作负载。
- 选定 SQL trace：只执行用户指定的 SQL；trace、oracle、诊断预算及比较边界由 [runner 专项](../../../docs/testing/runner.md#选定-sql-的-rpc-trace-诊断)维护，不冒充完整 nightly。

基础包的编译等级、优化、并发和缓存属于第一阶段参数；规划路径、Worker 数量、模式及基线属于安装参数，第三阶段使用同一模式消费部署。改变部署参数时生成新部署，不在测试入口隐式换实例。

```sh
python3 scripts/build_package.py --build-type Release --build-jobs 16
python3 scripts/install_deploy.py --tpcds-lemo-once --nightly-prepared /absolute/PACKAGE --planning-engine spark --worker-count 2 --spark-baseline /absolute/previous-nightly-directory
python3 scripts/run_tests.py --tpcds-lemo-once --nightly-deployment /absolute/DEPLOYMENT
```

Spark 基线须有完整原始证据，不能只给 HTML、归档索引或汇总。数据、SQL、资源及环境兼容规则仍保留；构建镜像或 CPU affinity 的例外只按用户已授权范围处理并记录。历史 Spark 与当前单轮存在版本、时间和冷热差异，耗时仅作历史参考，不声称同期或稳定加速。单轮不进入完整 nightly 趋势。

## 共享、所有权与失败

功能、正确性及普通 nightly 默认共享；只有明确的性能实验或独占要求才在安装时使用 `--nightly-exclusive`。默认站点、动态资源分配、来源缓存、增量 workspace、超时和固定数据不因拆阶段改变。

安装成功后服务仍运行，原资源登记随部署保留；第三阶段接管同一份登记，拒绝并发消费。测试结束或失败只清理本次容器，不删除共享依赖或基础包。不再需要的已安装环境可通过第三入口的 `--cleanup-deployment` 显式释放。

按阶段分别报告构建／打包失败、安装环境或就绪失败、SQL 执行错误、oracle 差异、比较证据缺失及清理异常。不要把任何来源校验失败算作 SQL 断言失败，也不要把构建成功当作测试通过。

## 执行跟进与交付

已启动的命令持续等待终态，约每分钟同步阶段、进度和异常；工具返回 session/cell 表示尚未完成，不以后台启动结束回合。用户明确只修改或脱离跟进时按其授权处理。

结果包含实际源码／制品、三阶段完成状态、SQL 与 oracle 结论或未执行原因、清理情况及可点击的本次 `nightly.html`；不可用时链接真实 JSON 报告。仅修改未验证时明确标注，不沿用旧成绩。归档、提交和推送分别按用户授权执行。
