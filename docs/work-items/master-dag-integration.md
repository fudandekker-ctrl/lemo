# DAG 边界 main 集成与网络测试提速

日期：2026-10-23。输入 main `da763fe`；源 `codex/master-dag-boundaries`，基线 `265e17d`，三个完整提交 `90fafca`、`134459e`、`6c7e83c`。保留历史合并提交 `69328a3`。不推送；按用户要求只做影响范围短验收，网络项另作一次优化前诊断及一次优化后验收，不运行全仓库/存储/PG 全套大回归。

## 合并与边界

CMake、src/include、标准设计与模块说明自动合并；冲突仅在开发入口和交付索引，保留双方记录并统一当前目标。保留 E04 资源策略、main 测试标签/拆分与 oracle 单次物化。三个源提交保持原边界：DAG/输出管理归位、QueryService 取消/发布终态、Backend 查询关闭。没有异步镜像、全局调度或 Shuffle 重构。

源分支首次 55/55 只属于 90fafca；后两提交的短测和最终编译记录原样保留，不冒称分支末端已有全量结论。合并后 Debug 全目标构建、模块边界检查（173 源码/头）通过；7 项必要短测 **7/7，通过，16.61 秒**：master_control、cluster_registry、consumption、typed_recovery、scheduler_retry、bound_plan_network、network_dag_recovery。涵盖状态所有权、关闭委托、取消/发布终态、资源注册及实际网络恢复；不代替未运行的格式写入、Linux/物理多机或全仓库验收。

## 耗时定位与优化

对合并版本仅加入分段计时后运行一次原网络综合项，全部历史场景通过；计时累计 **179.30 秒**（不含未计时的尾部析构等）。普通 SQL 编译/执行组 **109.676 秒**，类型化 SQL 组 **52.833 秒**，合计约 91%。前八组 fixture、传输、表 sink/发布、去重、并发和 40-source 合计约 2.53 秒；Shuffle 修复 4.44 秒、级联修复 1.13 秒、最终镜像恢复 2.76 秒；晚到结果/跨节点重试 2.44 秒，Worker SIGKILL 0.85 秒。主要开销是每次 SQL 编译重复构建扩展、initdb、启停私有 PG，不是这些故障等待。

优化仅涉及历史测试 fixture：由 Python wrapper 拥有一个私有 PG，61 次编译逐次重建来源 schema/表、保留本次 snapshot，以新 psql backend 真实编译；不缓存计划。不修改生产路径的类/服务或正常 resident frontend；query.py 无测试 socket 时仍走原独立 Planner，测试 socket 要求显式 private debug 和相同 deps。每次请求串行，失败后下一次仍重建映射，退出关闭自有 PG。

测试正文的自动字节对照通过：去掉新增计时后，与合并提交的 SQL、循环、数据、断言和故障代码完全一致。保留 EXCEPT ALL 重复/NULL 检测、两种分区执行、所有拒绝、取消、SIGSTOP/SIGKILL、恢复及预算；没有缩短任何超时/等待或降低故障计算量。原 63 个测试名保留，新增真实 PG session 短测，现注册 64 项并完整分类。

优化后 **network_cluster 通过，46.38 秒**（包含 wrapper 初始化及清理）；普通 SQL 组 **18.730 秒**，类型化 SQL 组 **6.468 秒**。对比优化前分段累计，整体少约 133 秒、约 74%；统计边界略有不同，不作为严格同机稳定性能基准。网络/故障组仍完整执行，不以跳过场景换时间。

新增 `pg_private_session` 最终通过 **5.40 秒**，覆盖 Schema/字段类型/表与 snapshot 隔离、旧列/旧表拒绝、错误后可继续、deps 不匹配、debug 门，以及相同请求在默认独立 Planner 与复用 Planner 的 wire 完全一致。开发首次测试因 fixture 默认演示 search_path 为 p01 而失败，已改为专用 cspark 初始映射；修复后短测 3.20 秒通过，补充独立模式等价检查后最终 5.40 秒通过。属于测试 fixture 实现缺陷，不是环境/bootstrap 故障，不隐藏该次失败。

最终只运行 pg_private_session 与优化后的 network_cluster，**2/2 通过，总计 51.83 秒**；没有重新跑已覆盖的其他短测或完整大回归。默认独立编译路径仍由等价测试实际执行。单项约 46 秒已明显低于原三分钟，仍包含逐次 Python/psql/DDL 及真实网络故障成本，不承诺后续机器上固定耗时。

## 证据与清理

日志 `runs/network-timing/`：build.log、merge-short.log、before.log、before-timings.txt、timings.json、configure-final.log、build-optimized.log、session-check.log（原失败）、session-check-fixed.log、after.log、optimized.xml、registered.json。源工作树三个交付目录共 9 份验证日志已保存在 `runs/network-timing/source-evidence/`；不备份无关依赖或生成数据。

已验证三个提交均为 main 祖先、源工作树无未提交修改；优化提交 `774ed46` 后再次确认 main 与源工作树干净、源 HEAD 为 `6c7e83c`，已删除 `codex/master-dag-boundaries` 分支及 `/Users/dekker/.codex/worktrees/73cc/cspark`。必要日志先行保留，其他工作树保留。macOS ARM64、本地/回环，未验证 Linux、物理多机、异步镜像或新 Shuffle 能力。
