# P07：PG 已绑定参数到查询计划

日期：2026-10-23。基线：`c4373fe`。工作分支：`codex/pg-bound-parameters`；独立 worktree，不修改 main 工作区。

## 范围

接通 Extended Query 和 SQL PREPARE/EXECUTE 的 PARAM_EXTERN。PG 保留类型推断、Bind 文本/二进制解码和 Portal；adapter 在 Portal 内复制参数 Datum，转换为类型化常量。缓存 PlannedStmt 不携带绑定值、不被修改；每个 Portal 生成独立公共计划，后续 Execute 沿用同一次后端查询。

保持当前只读业务 SQL 形状；外部参数用于已有比较、布尔组合、NULL 测试及单表 HAVING，输出仍要求来源列或已支持聚合。类型为 int4/int8、boolean、C collation text、有限 ISO 范围 date，以及当前 DECIMAL(38,0) 可表达的整值 NUMERIC。不引入 ORDER BY/LIMIT、写入、新类型或后端参数计划缓存。文本和布尔需要补齐常量表示及原生执行桥接；不新增算子。

内部执行参数、不支持类型、缺失/类型不匹配、超出既有常量语义的值明确报错，不回退 PG Executor。PG planner 不使用绑定值做常量折叠，避免 NULL 等绑定将业务形状折叠为不同本地计划。

## 验收与状态

聚焦检查 4/4 通过（pg_resident、pg_adapter、bound_plan、local_plan，45.45 秒）；模块边界及差异检查通过。最终完整回归 50/50 通过，632.21 秒，0 失败、0 跳过。聚焦扩展 pg_resident：多次绑定、多/重复参数、NULL、文本/二进制各类型、两个 Portal 隔离及限行续取、错误/Close/回滚/取消和连接复用；检查业务 Executor/CustomScan 计数为零。完成代码、文档与环境检查后运行一次完整 CTest，证据随后回填。

## 最终实现与验证

- `src/frontend/pg/resident.c` 在分析阶段检查外部参数类型，保留 PG 类型推断与本地安全门禁。`plan_adapter.c` 先检查分析树，再以无绑定值的 PG 计划规划；Portal 适配用 `ParamListInfo`、`datumCopy`、`makeConst` 生成私有常量，不改缓存 Query/PlannedStmt。参数门控 Result 条件转换为公共 Filter。
- `runtime.c` 在 PortalStart 接入已绑定参数，EXPLAIN/ANALYZE 也传递参数；后端首次 Execute 的提交、续取、取消和清理沿用已有生命周期。无 PG core 补丁改动。
- 公共计划、编解码及 Worker 补齐已有 text/boolean 类型的常量表示；Worker 直接构建 DuckDB 原生常量，不重新解析参数 SQL，不引入新类型或算子。部署需同步 frontend/master/worker，旧接收端拒绝未知表达式。
- `scripts/test_pg_parameters.py` 作为现有 pg_resident 的验收片段，覆盖 auto/force_custom_plan/force_generic_plan、推断类型、重复绑定、多参数、重复引用、NULL、各支持类型文本/二进制、混合格式 Join、单表 HAVING、SQL PREPARE/EXECUTE 与 EXPLAIN、独立 Portal（含引用型 text）、限行续取、Close、回滚与保存点恢复。测试专用 probe 注入 PARAM_EXEC、缺失及类型不匹配，均拒绝且连接可继续使用。取消/timeout 用真正参数化 EXECUTE 验收。

最终 pg_resident 的参数验收前后，业务 Executor entries / CustomScan plans 始终为 0。取消及错误路径检查结束记录 Portal starts=98、runs=102、completed=92、cleaned=98；完成数小于启动数包含 Close、回滚、取消等已清理的未完成查询，不代表泄漏。完整记录见 [P07-validation.json](P07-validation.json)。

最终命令：`ctest --test-dir build -j1 --stop-on-failure --output-on-failure --output-junit runs/p07/final.xml`。日志和 JUnit 为本 worktree 的 `runs/p07/final.log`、`runs/p07/final.xml`。冻结清单覆盖源代码、测试、构建配置、补丁、主程序和 PG 模块；最终回归前后摘要一致。聚焦 4/4、模块边界、文档链接及差异检查通过。完整回归已覆盖聚焦，不追加重复 quick/delivery。

## 开发失败与环境修复

开发期聚焦分别暴露纯参数 NULL 条件的 PG Result 门控、SQL PREPARE 延迟规划，修正实现与对应拒绝检查后通过。最初完整回归在 18 项通过后停于 s3_table_write 的路径断言：worktree 复用的扩展目录为软链接，Python resolve() 与持久上下文保存路径不同。复制扩展依赖到 worktree 后，该项环境检查通过（35.08 秒）；源码、测试和二进制未改变，再进行上述最终完整回归。中断日志为 `runs/p07/environment-interrupted.log`，不把环境问题描述为参数实现失败，也不把中断轮次算作最终通过。

## 交付边界

本 worktree 基线 `c4373fe`，分支 `codex/pg-bound-parameters`。本任务没有修改、切换或合并 main，未 push；执行期间 main 出现其他会话的并行改动，本任务未触碰。依赖为独立 worktree 内的生成目录，既有 PG/DuckDB 安装复用读取，DuckDB 扩展目录使用本地副本。

验证平台为 macOS ARM64、真实 PG 17.4 backend、多进程及回环网络；未验证 Linux、物理多机、容量或性能。无本任务剩余阻塞。不新增写入、ORDER BY/LIMIT、类型或后端参数计划缓存；输出仍限来源列和已有聚合，分数 NUMERIC、特殊 numeric/date、不支持类型和内部执行参数拒绝。
