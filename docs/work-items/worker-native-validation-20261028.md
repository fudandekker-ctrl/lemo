# Worker 原生计算与输出校验边界（2026-10-28）

## 制品与范围

基于本地 main `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，分支 `codex/worker-native-validation`。独立 worktree，不包含原 main 工作目录的未提交变更。仅调整 Worker 任务内执行和输出校验；协议版本、Schema、输出布局、文件完整发布及 Attempt 权威不变。

`execute_local_output` 原先按 expression_requires_acceptance 及节点类别，逐个物化非根聚合、GroupingSets、ScalarSubquery 和可失败投影/过滤，再读取 Parquet 继续执行。Writer 和 materialize 的 validate_chunk 又逐行逐列 GetValue，DECIMAL 使用 ToString 检查精度。

修复后所选输出绑定为一个原生 DuckDB 查询；取消检查、执行错误传播和任务原子发布保留。validate_chunk 保留列数、类型和 NOT NULL 输出约束，后者使用 UnifiedVectorFormat、selection 和 validity 检查，不读取普通有效值。DECIMAL 精度检查由原生运算/CAST 承担。expression_requires_acceptance 保留保守可失败分类，继续服务 master 关系改写和已有窗口惰性参数适配，不作为通用物化指令。没有清空分类或仅特殊处理 NULL CAST。既有窗口兼容适配未重构；本次不宣称移除所有专用求值边界。

## 固定开源源码

实际读取现有 checksum-pinned `DuckDB v2.0.0-source.tar.gz`（bootstrap 源码 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）：

- `extension/core_functions/aggregate/distributive/sum.cpp`，`DecimalSumOperation::Finalize`：检查最终值是否严格位于 ±10^38 内，溢出抛 OutOfRangeException。无需在输出再把 DECIMAL 转字符串检查。
- `src/function/cast/decimal_cast.cpp`，`DecimalScaleUpCheckOperator`、`TemplatedDecimalScaleUp`：根据源/目标 precision/scale 选择有检查或已证明安全的转换。
- `modules/query/optimizer/src/filter_pushdown.cpp`：矛盾过滤可产生 LogicalEmptyResult，任务内不强迫已裁剪子树执行。
- `test/sql/aggregate/aggregates/test_sum_decimal_overflow.test`：正负、窗口、导入聚合状态溢出以及最大有效值；`test/sql/cast/decimal_constexpr_limits.test`：宽度 18/19/28/38、正负和舍入边界。
- 匹配 C++ 头文件中的 UnifiedVectorFormat/ValidityMask：按选中行检查非空约束，支持 dictionary selection，不以底层未选中 NULL 拒绝输出。

采用上游优化、求值和错误权威，不迁移其进程布局或依赖。不新增物理类型：本次没有发现需要新物理类型才能解决的适配问题。没有运行上游测试，也未系统审计其全部运算、Reader 或 Parquet 实现；后续具体类型缺陷应在适配或上游定位，不恢复通用逐值预检。

## 验证选择与环境

只选择 `local_plan`、`native_plan`、`worker_local_plan`，覆盖表达式分类消费者、原生输出 Schema/NULL、融合执行及任务错误发布。没有更改 master 优化规则、线协议和文件布局，不运行全仓或网络/恢复测试。注册预览、命令及日志在本 worktree `runs/worker-native-validation-20261028/`。

配置首次使用默认 PG 路径缺失，随后原目录 pg-portal provenance 与本分支补丁不匹配；改为已存在且匹配的 `/Users/dekker/code/ai/cspark/.deps/pg-test-20261028-91a68f1e`，未修改任何现有安装。Release 构建复用 `/Users/dekker/code/ai/cspark/.deps/duckdb` 固定 2.0.0。

新增融合用例覆盖算术→收窄 DECIMAL CAST→非根 SUM→投影，以普通文件作为临时路径，证明不需要 checked Parquet。原“false filter 也必须触发隐藏聚合溢出”断言改为允许原生消除；另保留被消费 SUM 的原生溢出及不发布半成品。新增输出非空、selection 排除底层 NULL 和类型不匹配用例。

首次 local_plan/native_plan 通过；Worker 首次因新增夹具改变输出后遗留不可达 filter 而失败（计划合法性检查，非计算失败），修正夹具仅保留 scan/sum 后单独重跑。首次日志保留为 tests-first.log。

## 未验证范围与状态

用户要求限制测试量，本次未跑全仓回归。原三机 SF10 Q2 环境访问凭据在当前会话不可用，未重跑同条件 Q2，也未以历史数字或不同数据规模作本次性能证据；只证明移除强制屏障和逐值字符串检查的代码路径及聚焦正确性。旧 main 工作目录的 Q2 证据完整保留，不能与本分支制品合并宣称性能验收。

本记录随修复提交到 `codex/worker-native-validation`，未推送；详细最终结果见后续结果段。

## 最终结果

- Release 受影响目标构建成功。local_plan 0.32 秒、native_plan 0.38 秒、worker_local_plan 修正夹具后 6.56 秒通过；前两项未重复运行。
- git diff --check 通过。文档相对文件链接检查通过。没有新增 include 或模块依赖。
- 运行日志和本分支 diff 摘要保留在上述 runs 目录，未清理任何原目录制品。
