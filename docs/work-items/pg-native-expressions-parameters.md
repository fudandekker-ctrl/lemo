# PG 原生表达式与参数

2026-10-29。前置 PG Query 首片已提交 `1aed21b`，无推送；本阶段保持显式开关、
两个直接来源的单 INNER 等值 Join、固定本地 Parquet/typed empty 范围。

本篇保留早期 v2 查询表示及测试范围。当前参数类型、入口和使用边界见[前端部署指南](../guides/deployment/frontend.md#外部参数)与[查询协议](../reference/protocols/bound-plan.md)。

## 当时的实现与边界

原生 v2 值信封解除旧 BoundPlan v3 的列投影限制。独立校验字段身份、声明类型、
结构深度/大小、操作符白名单和结果签名；不复制算术类型推断或优化器。
入口构建 DuckDB 原生表达式，由其 Binder/Planner 定型、优化，再沿既有单 Join Stage 切分。
支持加减、CAST、COALESCE、CASE、abs、NOT；不包含乘除、任意函数或聚合。
NUMERIC 输出要求显式固定精度/标度。其他类型的完整 PG 兼容尚未验收。

PG 缓存计划保存类型化 NULL 模板及内部 Query 副本，不缓存实参。Portal 适配沿现有
ParamExternData/paramFetch 和 DatumCopy 路径复制当前值，重新导出 owned 值并比较结果
Schema；Query 指针和 PG OID 不进入 master。首批参数为整数、布尔、text，保持 PG 原始
类型检查、权限、缓存失效与 Describe。不支持的参数类型明确拒绝。

原生值使用 `LEMO_NATIVE_QUERY 2 "LEMO_NATIVE_VALUES 1 ..."`，旧原生 v1 仍可读取，
内部头不能混用。旧 BoundPlan v1–v7 不变，旧 lowering 继续拒绝 native 标记。
所有投影保守声明 nullable，避免实参 NULL 与非 NULL 改变缓存结果描述。
常量折叠消去 Join 后的 LogicalEmptyResult 编译为同一 Task/Stage 协议下的单 Stage 空结果，
不增加调度状态或执行回退。非空查询继续复用原 Hash Exchange、覆盖及 Attempt 选择。

## 实际源码依据

先检查项目 PG Query→owned adapter→值 codec→native query→Stage 调用链、参数复制和
已有 resident/adapter/计划测试，再检查固定依赖源码。

- PostgreSQL 17.4：`src/include/nodes/params.h` 和
  `src/backend/executor/execExprInterp.c::ExecEvalParamExtern`，核对 paramFetch、声明类型
  一致性、NULL 与值分离。缓存/Describe/权限的源码依据见[前端参考](../reference/frontend.md#绑定缓存与权限的源码依据)。
  归档 SHA-256 `c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7`，
  补丁 SHA-256 `91a68f1e30f181c9ed79daed43070490e97a7814e06442fb98b35b10529a387b`，ABI 2。
- DuckDB 2.0.0：`parser/expression/{case,function,cast}_expression.hpp`、Value cast 接口，
  `src/planner/binder/expression/bind_case_expression.cpp`、
  `src/planner/expression/bound_case_expression.cpp`；使用原生 CASE 返回类型合并、布尔
  条件转换和原生表达式序列化，不在 adapter 执行 CASE。
  实际阅读 `test/sql/projection/coalesce_error.test`、`test/sql/parser/switch_case.test`，
  采用短路求值及 NULL 分支语义。
  归档 SHA-256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。

保留差异：PG 先绑定并声明输出类型，DuckDB 原生结果必须匹配该签名；仅有限函数映射，
不是整个 PG 函数/类型迁移。本阶段无新 Spark 调度机制，复用前置 Stage 证据；
未重新审计完整优化器、故障恢复和 AQE。

## 验证

聚焦报告 `runs/test-runner/20261029T063419Z-a0680fe7/report.json`：
pg_native_query、pg_adapter、bound_plan 3/3 通过。覆盖真实 PG、master、双 Worker，
同 pinned DuckDB 比较袋语义；CASE/COALESCE 未选分支溢出不执行，选中溢出后可重新绑定。
此前一次 adapter 失败是 v1 断言未随预期 v2 协议更新，已修正；不是环境故障。

场景包括加减/CAST/abs/CASE/COALESCE、整数/布尔/text/NULL、generic/custom 缓存计划、
文本与二进制 Bind、statement/Portal Describe 一致、错误参数后重绑、常量空结果。
保留原有权限撤销、Portal 分批读取、取消和 PG Executor 零进入断言。
计划测试覆盖 v1 兼容、v2 往返、未知函数、错误元数/输出类型和降级拒绝。
最终范围回归选中 pg_native_query、pg_network_frontend、pg_adapter、pg_gateway、
bound_plan、native_fragment、native_fragment_network、module_boundaries，**8/8 通过**。
报告 `runs/test-runner/20261029T064346Z-d0e11d31/report.json`，明细 `command-005.log`。
预检曾发现构建配置 stale，通过 runner prepare-only 刷新后执行回归；不是产品测试失败。
Python 语法、文档本地链接/围栏及 diff 检查通过。最终回归后仅更新验证记录。
未覆盖物理多机、全 SQL 兼容或 master 崩溃恢复；默认开关继续关闭。
本阶段未提交，无推送。
