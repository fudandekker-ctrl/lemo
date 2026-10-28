# SQL foundations main 集成

## 范围与基线

本次将交付提交 `2729db7` 合入 main `8ab0d76`，不恢复已暂停的持续目标，不扩展 SQL 功能，不推送。操作时 `codex/sql-foundations` 已前进到 `ab89fe8`；该提交仅新增开源借鉴计划，不属于本次合并，故合并明确以 `2729db7` 为第二父提交。保留来源分支、工作树、其依赖、构建与运行证据，以及其他活动工作树。

分支验证与缺口以[交付证据](sql-foundations.md)及[收口审计](../development/sql-foundations-closeout.md)为准；本记录只维护合并处理和本次检查，不复制或拼接分批通过数字。递归工作表、非内联 UDF、TIMESTAMPTZ 日历时区权威及仍未证明的需求域等继续保留原边界。

## 合并处理

- `docs/development/README.md`：保留 main 的 Dataset/Exchange、优化器开关与 MapJoin 进度，接入 SQL 分支状态；当前最高 LocalPlan 为 v68，明确目标暂停。
- `scripts/test_pg_resident.py`：保留 main 的 `physical-properties` 场景以及来源分支新增的全部场景选择。
- `src/frontend/pg/plan_adapter.c`：保留 main 的 `CSPARK_ORDER 3` / `NESTED_ORDER` 元数据及 SubqueryScan 保序条件，同时保留分支为 Result 标量守卫恢复输入顺序的处理。不是整文件选择任一侧；两者的运行组合尚未验收。
- `src/master/planning/relational.cpp`：先保留分支的 `lower_zero_limit_inputs` 再进行优化，同时保留 main 向 DatasetGraph 传递 `optimizer.physical` 的配置及原优化策略。

自动合并还涉及 Stage 编译、类型化计划校验和测试等；main 的兼容桶/完整生产 Exchange 复用、物理属性与分支新算子的组合不等同于分支原制品。Worker 局部执行、LocalPlan 协议、PG core 补丁及 frontend 部署脚本与 `2729db7` 一致；规划与 PG adapter 仍有 main 增量，因此不能宣称合并源码与分支完全相同。

## 验证范围

采用 macOS ARM64 独立构建目录 `build/sql-foundations-main-integration`，不覆盖已有 build 制品；复用来源工作树的 `.deps/pg-sql-inline` 固定 PG 安装以及主仓库 DuckDB。PG 安装路径仍属于来源工作树，因此本次不清理该工作树。

本次只做构建、模块边界、Python 语法、文档链接、差异及测试注册检查，不启动 SQL/CTest 引擎回归，不把暂停目标重新启动。来源收尾明确保留的未重跑范围继续存在。由于有运行源码冲突与跨功能组合，完整 main 联合回归仍未完成；构建或注册成功不能代替该验收。

- 完整默认构建成功，193 个构建步骤完成；保留 PG adapter 的两处 copyObject 指针类型告警及测试代码的编译告警，没有将告警称为测试失败。
- 模块归属/include 边界检查通过，覆盖 221 个源码/头文件；变更 Python 文件 AST 解析通过。
- 变更 Markdown 的 402 个本地文件链接目标存在；无合并冲突标记，diff 检查通过。
- 初次配置缺少可选测试 Python，仅注册 46 项；补入来源制品相同的现有 Python、fixture 和 metadata 路径后，注册预览为 105 项。只检查注册及 resident 场景参数合法性，没有执行测试；可选服务和 fixture 的运行可用性未验证。
- 构建记录：`runs/sql-foundations-main-integration/build.log`；补齐可选配置记录：同目录 `configure.log`；注册快照：同目录 `registration.json`。这些诊断不是恢复权威。

未运行完整 CTest、独立 metadata 验收、SQL 正确性/恢复、TPC-DS、性能、Linux 或物理多机验证。尤其 PG 顺序处理及新 SQL 节点与 main 默认 Exchange/属性优化的组合仍需后续单独授权验收，不宣称 main 全仓通过。
