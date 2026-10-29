# main 全量测试与遗留断言修复（2026-10-28）

## 范围与制品

用户要求从 main 新建 worktree，运行全部测试并修复错误。基线为 `f1fa8f4ad580741405479e5e164b1b01d6e2b2ce`；工作目录 `/Users/dekker/.codex/worktrees/b8f4/cspark`，分支 `codex/full-regression-fixes-20261028`。保留原 main 的未跟踪文件、安装与构建，不推送。

测试范围为主构建源码声明的全部 100 项、独立 metadata 构建的 2 项，以及四个未注册 Python 辅助检查（共 17 个用例）。对 `add_test(NAME ...)` 与配置后的注册 JSON 逐项比较，并核对主构建标签。没有将已退役查询重启恢复重新注册成能力。

## 环境与首次结果

macOS ARM64；主构建 Debug/C++17，独立 metadata Release/LLVM 19/C++23。复用固定 DuckDB 2.0.0、匹配当前补丁 SHA256 的 PG 17.4、checksum-pinned Iceberg/Avro/Arrow，两个构建目录均在本 worktree。新建本地 Iceberg fixture。测试移除 HTTP 代理变量，使用真实本机进程和模拟 S3，未连接真实远程 S3/HDFS。

首次缺少 metadata oracle 路径，运行中的 99 项不重复启动，随后注册补齐为 100 项。该轮 74/99 通过、25 项失败，耗时 703.25 秒；漏项 external_catalog 后续实际运行。原始 `main-tests.log` 与 JUnit 保留。该轮 C++ 制品保持基线，但 Python 测试在运行期间开始迭代，因此这是故障发现记录，不作为冻结基线或最终制品一次通过的证据。独立环境故障：旧 Hudi oracle 不认识会话操作，已在本 worktree 重建；原 Python DuckDB 1.4.3 无法加载 2.0.0 扩展，另建 `.deps/test-tools`，安装 DuckDB 2.0.0 / PyIceberg 0.10.0 / PyArrow 26.0.0 / Moto 5.2.4，未改旧环境。

## 修复与边界

- master 规划的 `std::invalid_argument` 仍走通用 XX000；补齐规划阶段 0A000 映射，保持显式 ClusterQueryError、Worker 能力拒绝与原生提交未知状态的原有优先级。新增 plan_service 检查，同时明确普通 Worker 失败仍为 XX000。不按消息字符串分类。
- resident、共享 SQL 计划、网络/扫描、FIFO 与 Hudi 测试仍读取已删除的 master `.remote/.selected/stages.log` 或调用退役 resume-query。改用 live Attempt、Worker inventory、最终 stage statistics 和 AQE advisory 诊断；停止 PG 后的 saved BoundPlan 执行仍实际校验结果、输入身份与无 master 恢复文件。通用重复 submit 幂等性仍由 Worker 组件测试覆盖，Hudi 故障项通过 inventory 定位正在执行的唯一原生 Attempt，继续真实杀 Worker/Java writer、验证新 Attempt 与原生回滚围栏。
- AQE 测试不再要求磁盘修订发布；综合项保留真实 Exchange 未提交门控和 master SIGKILL，检查零行交付/08006、无结果发布、原计划诊断未变，并显式关闭自有 Worker 查询（不承诺崩溃后自动资源回收）。继续检查候选规则、生产者 generation/完整块数、proof/output/stage/coordinator 安装先于激活、最终选中任务域、行结果与观察关闭。
- 类型化执行/标量测试的少数断言仍要求未消费计算报错。按既有任务内 DuckDB 权威，改为检查被裁剪后的空结果或 LIMIT/OFFSET 返回行；保留实际消费的收窄、溢出、标量多行错误及失败不发布结果。
- S3 原生提交测试从完整物理表交接开始，通过测试二进制的专用入口调用既有原生提交实现；不恢复 master 查询。保留 Prepared 身份拒绝、选中回执/文件损坏、并发操作锁、提交各回执点 SIGKILL、丢成功响应核对、历史快照与 Worker 清理失败检查。没有给产品增加恢复命令或改变表格式提交机制。

## 实际检查的开源证据

PG 17.4 安装旁的 pinned `postgresql-17.4/src/backend/utils/errcodes.txt` 中 0A000/FEATURE_NOT_SUPPORTED，以及 `src/backend/parser/parse_expr.c` 对不支持行扩展/跨库引用的分类；项目 `pg_gateway.cpp::guard` 已将 invalid_argument 映射到相同 SQLSTATE。本次只补齐异步 master 规划的传播，不改变 PG 解析/绑定或规划算法。

从固定 DuckDB `v2.0.0-source.tar.gz` 实际读取 `src/optimizer/pushdown/pushdown_limit.cpp`（LIMIT 0 变 EmptyResult）、`src/execution/operator/helper/physical_streaming_limit.cpp`（OFFSET/limit 消费域与结束）、`test/sql/limit/test_limit0.test`、`test/sql/limit/streaming_limit_pipeline_flush.test` 与 `test/sql/subquery/scalar/coalesce_subquery.test`。采用既有任务局部优化/求值权威，不引入额外中间物化。摘取源码保存在原始证据目录的 `upstream/`。

没有迁移新的 Spark/DuckDB 机制，没有改变调度、状态权威、恢复或表提交语义；未运行上游测试，未重新系统审计上游调度/存储实现。测试适配依据当前[master 内存态契约](../design/master.md#adaptive-plan-evolution)与[任务内错误边界](../reference/sql-semantics.md#表达式与错误边界)，不把历史恢复测试当作现行产品承诺。

## 验证记录

所有原始日志、注册名单、构建日志及结果位于本 worktree `runs/full-regression-20261028/`。首次失败与聚焦复验分开保存，不覆盖首次日志。最终准备完成后仅统一执行一轮完整注册集合；若此后发现问题，只按新增改动/未解决失败补验，并在结果中明确范围。

### 最终结果与证据复用

- 主构建 100 项完整回归实际运行一次，96/100 通过。`bound_plan_contracts` 使用已移除的 Python `fetch_arrow_table()`，按已安装 DuckDB 2.0 的实际 `to_arrow_table()` 接口修正；仅该独立测试脚本变化，不影响其余通过项。
- `s3_scan`、`pg_gateway`、`typed_execution` 在宿主机睡眠期间超时。`pmset` 记录 22:07:15 Clamshell Sleep、维护唤醒与多次再睡眠，22:39:59 恢复 FullWake；保存为 `host-sleep.log`。完整轮次墙钟 2491.83 秒含睡眠，不作为测试性能结果，也不将这些超时认定为已证明的产品缺陷。
- 保持所有测试超时、数据规模和故障条件不变，使用仅随子命令存活的 `caffeinate -i -s`，具名补验上述 4 项，4/4 通过，合计 63.89 秒。原全量的 96 项通过证据保留复用；没有再跑整个集合。最终主工程是逐项补验后的 100/100，不能表述为某次完整轮次 100/100 一次通过。
- 独立 metadata 2/2 通过；辅助脚本 resident binding 3、Hudi oracle ownership 5、HTTP observer 4、profile summary 5，共 17/17 通过。
- 注册 JSON 逐名/标签核对通过；模块归属/include 边界、Python 语法、修改文档的本地文件链接及 `git diff --check` 通过。

完整轮次原始记录为 `final-tests.log` / `final-results.xml`，补验为 `final-gap-tests.log` / `final-gap-results.xml`；独立服务为 `metadata-final-tests.log` / `metadata-final-results.xml`。`final-artifact.json` 记录运行/测试脚本与 46 个可执行制品 SHA256；`final-gap-artifact.json` 确认运行制品未变并记录唯一追加脚本改动；`consolidated-results.json` 逐项指出结果来源，保留原始失败结果而不改写。全部证据在本 worktree 的 `runs/full-regression-20261028/`。

未验证真实远程 S3/HDFS、Linux 或物理多机部署；本次不提供性能改进或 master HA/重启恢复承诺。该阶段源码与报告随后按用户交接要求，与统一测试入口整合为一个本地提交，未推送、未合入 main；新增入口的审查修复与组合验证单独记录于[测试入口工作项](test-runner-20261028.md)。不将此前全量结果改写为新入口的一次 all 通过。

## main 合并补验（2026-10-29）

`68b0b38` 合入 main `2920fe7`，无冲突，合并提交 `6706efe`。保留 main 的 TPC-DS Q9 条件 DECIMAL AVG 与非关联 IN 路由修复。相对源分支，新增运行交互仅沿这两项选择 `pg_conditional_decimal_avg`、`pg_quantified_subquery`；复用上述全量逐项补验及入口整合证据，不重复全仓或未改变的入口契约测试。

按统一入口先 `--list`，使用本 checkout 独立 `build/test-runner` 构建并核对实际注册，测试 jobs=2、构建 jobs=4。首次补验中 AVG 通过（16.31秒）；另一个测试启动前，显式只读复用的来源 worktree Python 路径已消失，CTest 报 Not Run，不能算产品测试失败或通过。原报告 `runs/test-runner/20261029T000614Z-167c4372/report.json` 及 JUnit 保留。

随后由统一入口在本 checkout `.deps/test-runner/` 准备独立固定版本 Python 环境，仅补跑未执行的 `pg_quantified_subquery`，通过；报告 `runs/test-runner/20261029T000723Z-33d6a27e/report.json`。两项最终有效结果均通过，非一次运行2/2通过。准备和测试未改产品实现，也未降低超时、数据或断言。此前分支全量100项、metadata 2项和辅助17项仍属于其各自制品，不宣称本合并制品完成一次完整回归。

本轮仅补上述受影响交互，未重跑99条TPC-DS、上游或物理多机测试；差异检查通过。原有未跟踪文件保留，其他 worktree、分支与进程未清理，未推送。
