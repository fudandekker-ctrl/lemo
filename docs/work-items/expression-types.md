# Converter、DOUBLE、表达式与 AVG

日期：2026-10-24。工作区基于 main `3582e13`，保留前轮未提交的单机多进程、TPC-DS 和组合算子改动；本轮在其上继续实现，未提交/推送。前轮证据为 6/99 查询与主回归 68/68，本轮证据独立记录。总体架构仍以[标准设计](../design/README.md)为准。

以下路径与证据属于早期转换器切片。现行结果类型和计算差异以[语义参考](../reference/type-semantics-differences.md)为准。

## 实现

- `plan_adapter.c` 的分析入口导出纯 C 描述，调用 `pg_operator_graph.cpp` 的共享类型推导；用合法 PG coercion 节点将结果映射到 OID/NUMERIC typmod，修正 sort/group 元数据。转换后的算术/聚合/CAST 按实际参数类型重解 PG 函数签名，取消仅改顶层 SUM Aggref OID 的特判。输出签名随现有 externalBindings 缓存（内部 LEMO_ORDER 2），最终公共投影恢复该签名，防止 PG 常量折叠改变声明精度。
- Portal 使用公共结果 Schema 映射同一 OID/typmod；Parse/Describe 不调度 Task，外部参数的值仍在各 Portal 独立固定。内部 INSERT 的输入 SELECT 也走 converter，仍受原事务和精确目标类型限制。
- 公共 DOUBLE（float8）、Parquet 来源识别、BoundPlan/LocalPlan/Task/结果与保存计划类型读写、结果写出及 PG 文本/二进制映射。新增枚举保持旧值，wire 上界集中到 Last，未知节点/算术操作明确拒绝。
- 新 SQL 数值四则、正负号、CASE（searched/simple）、COALESCE、INTEGER/BIGINT/DOUBLE/DECIMAL(p,s) CAST。推导和构造集中在 common；协议做类型/元数/NULL 校验，Worker 构建 DuckDB 原生表达式。历史直接计划的扩宽助手保持兼容。
- AVG 展开为 SUM/非 NULL COUNT，合并状态后 CASE(count=0,NULL,sum/count)，结果 DOUBLE。相同参数的 AVG/显式 SUM/COUNT 共用状态。零/单键继续已有 partial/merge，多键仍复用完整组计算域；未增加调度、输出发布或恢复状态。

未修改 PG core 补丁或 Portal ABI，没有新增另一套执行器/全局优化器。原始 SQL 文件及来源类型不变；内部表达式和输出 coercion 属于 converter 的计划适配，不是改写 TPC-DS 输入。

## 已有覆盖与补缺口

原有 worker/local_plan、typed_execution 已覆盖数值 CAST、精度溢出及被后续聚合/过滤掩盖的错误；保留并复用。扩展现有测试，不新增重复测试入口：

- local_plan：DOUBLE/CASE/除法 wire roundtrip、非法 CASE 元数。
- pg_adapter：无 PG/DuckDB 依赖的共享 DECIMAL 乘法、除法和 AVG 类型推导。
- pg_resident：正常 PG → 双 Worker、3 分区；数值四则/CAST、simple/searched CASE、显式类型 NULL、CASE COUNT 结果、未选分支溢出、非恒定除零 Infinity、DOUBLE 来源及 AVG/SUM 共存、空/全 NULL/分组 HAVING、非等量分区合并。
- 语句 Describe/Portal Describe 逐列检查名称、OID 和 DECIMAL typmod，未 Execute 时无 Task；AVG 的 float8 二进制返回。
- 复用已有真实 Worker SIGKILL/替换场景，查询同时返回 COUNT 与 AVG；原有取消、超时、子事务、权限、backend SIGKILL 和租约矩阵保留。
- 参数用例把已支持的 DOUBLE 和参数投影由拒绝改为正确结果断言；保留不支持类型、错误格式及 unconstrained NUMERIC 非整值拒绝，避免按缓存 scale=0 静默舍入。

## 开发中修正与证据边界

开发曾发现：合法 PG cast 在参数类型归一化后需要重解，不能保留旧签名；AVG 与 SUM 重复状态会触发 native chunk width 不符，改为转换层状态复用；typed NULL、COUNT 推导占位不能改变 CASE 分支类型；常量折叠后必须从缓存输出签名恢复 DECIMAL 精度。修复后定向验证，日志保留 `/tmp/lemo-expressions-*` 与各 `runs/pg-resident-*`，不把中间失败当作最终制品失败。

自定义 fixture 起初使用 `DOUBLE` 拼写，PG 拒绝；改为两引擎都接受的 `DOUBLE PRECISION`。仅改自定义测试，原始 TPC-DS 无此修改。

Q7/Q26 的 PG `20` / DuckDB `20.0` 为 DOUBLE 显示差异：比较器核对实际 OID=701，再比较精确 DOUBLE 值；**不使用容差**，保存原文本和 raw_text_equal。非 DOUBLE 列仍精确比较，ORDER BY 保持逐行次序，不能用行袋比较代替排序验证。定向浮点测试使用公开的 1e-12 阈值，适用边界与基线分开。

## 最终验证

预检：模块边界 206 文件通过；Python 编译、diff whitespace 检查通过。注册集合主 CTest 68 项、独立元信息 2 项。独立元信息构建/测试 **2/2**（0.86 秒）；全新 frontend-only 构建及 pg_adapter **1/1**（0.58 秒），保持前端不依赖 DuckDB/master/worker。

最终原始 99 条报告：`runs/expression-types-final/report.json`，逐条状态 `query-status.md`。DuckDB oracle 99/99 完成；lemo **10/99** 执行且精确顺序一致：Q3、Q7、Q25、Q26、Q42、Q43、Q50、Q52、Q55、Q96；相比上轮新增 Q7/Q26（AVG）、Q43/Q50（条件聚合）。其余 **89 条明确拒绝**，无已接纳后的执行失败或结果差异。通过查询额外逐条核对实际/参考列数和行宽一致。

首个拒绝分桶：复杂业务形状 37、来源/RTE 26、表达式节点 10、内部参数 9、普通函数 3、不支持聚合 1、外 Join 2、比较/运算符 1；首错遮蔽深层缺口，不能把数量当成独立功能需求数。

一次完整回归尝试因补充复查确认常量折叠的 Schema 不一致而主动中断，退出码 130；中断前 19 项通过，不作为完整验收。旧日志保留 `main-ctest-before-output-signature.log`，探针失败与修复用例均保留；这是实现缺口，非 bootstrap 故障。修复交付制品变化后，对最终制品重新运行一次完整回归。最终主回归 **66/68**（727.44 秒）：frontend 的旧 fixture 把新支持的 DOUBLE 当作非法来源；network_cluster 在 `cancel_future.wait_for(3s)` 发生一次轮询退出超时。只更新 frontend 测试：保留 DOUBLE 发现的正向断言，非法来源改用仍不支持的 TIMESTAMP；运行时代码未再改变。两项复验 **2/2**（53.14 秒）：frontend 5.53 秒，network_cluster 原码 47.56 秒。沿用其他 66 项完整回归证据，不再重复整个套件，不声明一次全绿；取消时序失败未复现，但仍保留待跟踪风险，未借此修改核心框架。

最终基线、完整回归与复验间运行源码及二进制摘要一致；只有上述 frontend 测试源码变化。原始 99 条 SQL、24 份来源 Schema 与 24 个 Parquet 摘要再次复核一致。汇总 `summary.json`，日志目录 `runs/expression-types-validation/`。原始数据沿用 `runs/tpcds-sf001`，SF=0.01、24 表、277,976 行；最终执行后核对 SQL/来源 manifest 与运行源码/二进制摘要。

## 保留限制

独立差异文档：[PG/lemo/DuckDB 类型和数值语义](../reference/type-semantics-differences.md)。保留 PG 常量折叠/错误和部分舍入差异、既有有界 SUM、38 位共同精度限制、unconstrained NUMERIC 参数整值契约、一般函数/非数值转换缺口；没有完全 PG 或 DuckDB SQL 兼容声明。

CTE/子查询、窗口、外 Join、DISTINCT、IN 等剩余表达式/查询结构仍有缺口；全局排序单任务 Gather、多键聚合完整行 Hash 的性能限制未变化。仅 macOS ARM64 单机多进程/loopback；物理多机、Linux、混合版本升级及大规模性能未验证。
