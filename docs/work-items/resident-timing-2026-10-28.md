# resident 专项分段计时与重复准备分析（2026-10-28）

## 范围与制品

在 `3e55c37` 源码及已修复的[测试环境](test-environment-repair-2026-10-28.md)上，仅为 scripts/test_pg_resident.py 增加显式启用的观测；默认关闭。未改 C++/PG 实现、SQL、断言、数据量、等待、并发、注册或故障条件。PG 使用 `.deps/pg-test-20261028-91a68f1e`，主构建链接 DuckDB 1.4.3。本机 macOS ARM64 串行运行；同时有其他 worktree 的测试活动，不作为独占机器性能基准。

公开计时口径与命令由[测试规则](../testing/README.md#8-resident-专项分段计时)维护。记录从 artifacts 创建后至 cleanup 完成，分段互不重叠；实际执行列是专项正文，包含 oracle 校验、场景专用准备和恢复，不能当作纯 SQL/引擎时间。独立 oracle 的公共 initdb/ready 单独计时。没有跨场景数据或进程复用。

原始证据：[测量 JSON](../../runs/resident-timing-20261028/measurements.json)、[首次六项 CTest](../../runs/resident-timing-20261028/ctest.log)、[首次 JUnit](../../runs/resident-timing-20261028/ctest.xml)、[最终三项 CTest](../../runs/resident-timing-20261028/final.log)、[最终 JUnit](../../runs/resident-timing-20261028/final.xml)、[原脚本对照](../../runs/resident-timing-20261028/controls.json)、[制品摘要](../../runs/resident-timing-20261028/artifact-hashes.json)。每个实际 artifacts 目录保留 timing.json、输入和服务日志，汇总记录保留其绝对路径。

## 最终计时

单位为秒；服务准备合并初始 coordinator、Worker、PG init 与 start/bootstrap，来源绑定单列。

| 专项 | 结果 | 数据准备 | 初始服务准备 | 来源绑定 | oracle 启动 | 专项正文 | 清理 | 分段合计 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| window-initialization | 通过 | 0.045 | 1.068 | 1.048 | 0.368 | 3.615 | 0.406 | 6.549 |
| sql-udf-contract | 通过 | 0.042 | 0.968 | 0.781 | 0.000 | 3.132 | 0.490 | 5.412 |
| lag-lead | 失败，正文未完成 | 0.046 | 1.057 | 1.516 | 0.000 | 15.545 | 0.320 | 18.485 |

窗口初始化与 SQL UDF 在首次和最终观测均通过。最终三项合计 CTest 墙钟 30.95 秒，2/3 通过；LAG/LEAD 失败不能作为完成该专项的正常耗时。当前 38 个 CTest 入口使用此 resident 脚本，本次没有全跑，不能将样本均值乘 38 宣称全量耗时或提速收益。

首次六项总墙钟 75.54 秒，2/6 通过。正常生成计时文件的五项如下；失败行只用于定位已发生准备和失败位置，正文不作正常性能统计：

| 专项 | 结果 | 数据准备 | 初始服务准备 | 来源绑定 | oracle 启动 | 专项正文 | 清理 | 分段合计 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| uuid | 失败，正文未完成 | 0.053 | 1.091 | 0.792 | 0.000 | 3.766 | 0.253 | 5.956 |
| expression-exists | 失败，正文未完成 | 0.042 | 0.946 | 0.758 | 0.357 | 28.796 | 0.391 | 31.290 |
| window-initialization | 通过 | 0.085 | 1.302 | 0.901 | 0.378 | 4.261 | 0.296 | 7.223 |
| calendar-range | 失败，正文未完成 | 0.043 | 0.978 | 0.930 | 0.384 | 2.455 | 0.296 | 5.086 |
| sql-udf-contract | 通过 | 0.044 | 0.994 | 0.978 | 0.000 | 3.616 | 0.210 | 5.842 |

## 首次失败、计时修正与对照

- UUID：既有计划版本断言失败，实际 wire 为 CSPARK_BOUND_PLAN 4。未加计时的 HEAD 原脚本在同一二进制/依赖上也复现。
- calendar-range：业务查询返回 `matching operator lacks a proven partition key`，未计时原脚本也复现。
- lag-lead：空输入 LAG 查询返回相同分区键错误；未计时原脚本也复现。第一次新增计时又因原分支复用 args 变量为字符串，在进入 finally 时触发 AttributeError，导致计时文件和原清理未完成。这是本次引入的问题，已改为预先保存独立 timing_enabled/timing_case；仅停止本次 artifacts 目录的 PG，检查未遗留其 cspark 子进程，保留全部文件。最终重跑保留原分区键失败，timing.json 的 body_ok=false、cleanup_ok=true，未再出现计时异常。
- expression-exists：在目标 generate_series/CTE SQL 中发生 master 连接超时（08006/errno 60）。未复跑或定位根因，既不能归类为 bootstrap 问题，也不能声称由计时造成或已修复。

原脚本对照仅为隔离新观测的影响，不改旧断言或产品实现；三个对照均退出 1，具体错误与实际日志保留。首次失败、控制和最终运行不能拼接为六项通过。其余专项与完整引擎回归未运行。

## 重复准备与优先级

### 1. 优先减少来源绑定的进程开销

普通样本在执行分支前绑定 22 个来源，UUID 额外一个，LAG/LEAD 额外十个。每次 run 调用 pg_frontend.py bind，而该命令分别用 psql 获取 cspark_source_ddl 和执行 BEGIN/DDL/COMMIT，即普通专项重复启动 22 个 Python 和 44 个 psql 子进程。各专项仍需要真实生成和执行 DDL，不可缓存跨场景 Schema 或权限结果。

样本 binding 为 0.758～1.516 秒；最终通过的两个样本约 0.78 和 1.05 秒。最小候选是在单个专项内批量绑定，减少解释器与连接启动，同时保持每表的来源检查、DDL 顺序、事务和错误边界。先单独测量这些子进程/连接成本，再选择实现方式；这一整段时间不是全部可消除的开销，未证明具体收益。

### 2. 服务准备是第二候选，先保持专项隔离

初始服务准备在本次有效记录中约 0.95～1.30 秒，其中 frontend init 与首次 start/bootstrap 约 0.73～0.85 秒；公共 oracle 启动另约 0.36～0.38 秒。不同专项会改函数、角色/权限、缓存计划、GUC，部分明确停 PG 后恢复，直接跨专项共享 postmaster 会改变验收条件。优先评估减少同一 fixture 内重复命令；若后续考虑模板数据库或批量会话，必须保留独立运行入口、映射/权限隔离和故障/恢复边界，不用现成业务 PG 替代 oracle。

### 3. 数据准备优先级低

通用 fixture 虽包含各专项未必使用的 TPC-DS 小表，测得仅 0.04～0.085 秒。相比 binding 和服务启动，它不是主要成本。按场景裁剪数据还会引入依赖清单维护，目前不建议为这点耗时优先拆 fixture 或引入共享缓存。

### 4. 正文与失败等待需要单独分析

最终两个成功样本正文约 3.13 和 3.62 秒，包含查询、oracle 对照、缓存/权限及错误检查。当前观测没有继续将这一段拆成 SQL、oracle 和恢复；不能断言这几秒均为引擎计算。expression-exists 的 28.80 秒正文含超时，LAG/LEAD 的 15.55 秒正文未完成，不用来估算正常耗时。已有产品/断言失败应另开明确修复范围；不通过缩短 timeout 或跳过失败来报告提速。

## 交付与验证边界

Python 编译、diff 格式、本地链接与计时求和/正值检查通过；原脚本与计时版的业务代码差异仅为计时调用和 finally 包装。最终观测的正常提前 return、公共 oracle 启动及真实异常后的清理均取得证据。未做全仓回归、跨平台测量、默认 resident 全包或并行试验。尚未实施绑定批量化、数据库模板或跨专项复用。未提交、未 push。
