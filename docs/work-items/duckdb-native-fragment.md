# DuckDB 原生规划与跨实例片段首片

本篇记录原生片段的早期跨实例验证。当前片段编码、恢复与准入由[任务协议](../reference/protocols/task.md)维护。

2026-10-29。基线 `47224538306dc4bdac89be23572d465426a0a515`，分支
`codex/duckdb-distributed-planning-20261029`。用户授权先实现原生规划、输入替换、
序列化及独立实例重建的闭环。本片没有切换生产查询入口、修改 BoundPlan/wire、
接入网络 Worker 或加入新的分布式算子。目标见[总体方案](../design/planning.md)。

## 实际实现

- 新增 `lemo_duckdb_planning`，源码
  [fragment.cpp](../../modules/query/native_fragment/src/fragment.cpp)，入口
  [fragment_compilation.hpp](../../modules/query/native_fragment/include/lemo/native_planning/fragment_compilation.hpp)。无生产调用方，
  与 PG、master、Worker、Catalog、存储和 executor 实现库隔离。
- `plan_native_query` 接受原生 SQLStatement，调用 Planner::CreatePlan / Optimize，
  保留原生 ColumnBinding，不走 ExtractPlan 或 ColumnBindingResolver。
  遵守连接的优化配置，测试覆盖开启与关闭；未定型参数和非 SELECT 拒绝。
- 使用注册 table function 提供来源标签与 Schema，统计保持未知。
  来源代理自身不能执行，不创建空业务表或用零行统计参与优化。
- 直接使用 DuckDB BinarySerializer/Deserializer 保存/重建原生图和来源 bind data，
  不生成 SQL、不转回 BoundPlan/LocalPlan。接收端注册合同须匹配源标签和 Schema。
- 接收端先以 LogicalPlanStatement 初始化 Binder 的新 table index 域，再绑定调用方的
  显式输入 QueryNode。用投影保持扫描裁列后的输出布局，通过原生 ColumnBindingReplacer
  替换上层引用。重复引用分别绑定，保留多次扫描/Join 的袋语义。
- 执行测试将恢复后的图交给原生 LogicalPlanStatement，由 DuckDB 完成本地物理规划和执行。
  描述中的输出名称留在片段外壳；本片尚未接生产结果 descriptor，原生提交的默认列名
  不被宣称为 PG 返回名称。未复制 Analyzer、类型系统或局部优化器。

当前准入是 registered proxy scan、Project/Filter、ComparisonJoin/CrossProduct、
Order/Limit/TopN、Empty/Dummy；其他原生节点明确拒绝。本片的“片段”是以来源端口为边界的
原生查询图，不包含对任意内部算子区域的自动 Stage 切分。测试用输入 QueryNode
表达上游输出来源，不说明生产扫描代理或快照解析已经完成。

NativeFragment 为内部同制品实验值：版本、结果签名及有限大小的原生载荷。
它不是新生产网络协议，也不是可接收任意不可信客户端载荷的安全接口；
未承诺跨 DuckDB 构建、扩展组合、CPU 平台或历史版本兼容。
来源 identity 是调用方声明且双方校验的固定标签，不等于已向 Catalog 核验真实数据快照。

## 上游实现依据与差异

实际读取固定 DuckDB **2.0.0** 本地源码归档，来源 SHA-256 及前期审计见
[证据](../reference/planning-kernel.md#111-依赖身份和阅读方式)。
本片在编辑前再次核对了以下源码及上游测试片段，没有执行上游测试：

| 上游路径 / 机制 | 采用点及适配 |
|---|---|
| `src/planner/planner.cpp::CreatePlan/Optimize` | 沿原生绑定/去关联/优化入口，不在 master 另做这些变换；切在位置绑定前 |
| `src/planner/binder/statement/bind_logical_plan.cpp` | 沿原生 max table index 初始化机制，为接收输入分配不冲突身份 |
| `modules/query/optimizer/src/column_binding_replacer.cpp::AddReplacements/VisitOperator` | 输出宽度与顺序不变时替换引用，不写一套表达式遍历重映射器 |
| `src/planner/operator/logical_get.cpp::GetColumnBindings/ResolveTypes/Serialize/Deserialize` | 保留 column_ids/projection_ids 的输出语义；自定义 source codec 防止重读 latest 或持有进程指针 |
| `src/function/table_function.cpp` 和相关头 | 注册 metadata-only scan，未知基数，无过滤/类型/复杂表达式下推能力声明 |
| `test/api/test_plan_serialization.cpp::test_helper` | 采用原生规划、优化、序列化的执行顺序；本项目另加不同实例与原上下文销毁场景 |
| `test/api/serialized_plans/test_plan_serialization_bwc.cpp` 的反序列化执行段 | 采用接收 ClientContext 下解码再 LogicalPlanStatement 执行；不据此声称一般 BWC |

正常路径为规划/序列化→销毁规划实例→接收解码→合同检查→输入绑定/引用替换→局部执行。
身份、类型、函数、版本或输入集合不匹配时在重建阶段报错；执行错误继续由 DuckDB 返回。
两者后接收连接均须能继续工作。本片没有 Task/Attempt，所以没有新增恢复或重试权威。
Spark 调度、AQE、网络故障及聚合状态机制未在本片重新审计或迁移。

## 测试选择

入口统一为 runner；先执行 `--list`，新增测试后再次核对注册。
原 `native_fragment` 中独立的编解码合同现迁入 [fragment_codec_test.cpp](../../modules/query/native_planning/tests/fragment_codec_test.cpp)，注册为 `native_fragment_codec`，标签 core/plan、TIMEOUT 30。旧直接 Stage 断言已退役；历史运行结果中的原入口名称不表示新入口已通过。

| 入口 | 选择理由 |
|---|---|
| native_fragment | 原生绑定仍为字段身份、原生裁列、别名、函数、Join、NULL、自连接及重复次数；计划序列化后原实例完全销毁；新实例输入替换与重建 |
| native_fragment | 12000 行来源形成 6000 行上游结果，跨多个 DataChunk 追加到另一实例；上游实例销毁后执行消费片段，逐行检查 NULL、字符串和数值 |
| native_fragment | 开/关优化、空输入、受限输入 QueryNode、重复重建；metadata-only source 不可执行；缺/重/错输入、注册来源或类型不匹配、函数缺失、版本错、截断/尾随载荷、输出类型错及真实转换错误 |
| native_plan | 同一固定 DuckDB 上既有原生提交入口的相关回归 |
| module_boundaries | 新模块、构建归属、include 方向与隔离约束 |

PG、分布式网络、表格式和全套计算测试未选：新库没有生产调用方，未改已有计算实现或协议。
不以这份证据替代下一阶段的网络 Worker、Shuffle、取消、资源或快照验收。

## 环境与迭代结果

使用本 worktree 的 `build/test-runner`，构建/测试并行度各 4。
只读依赖覆盖由 runner 验证：

- DuckDB：`/Users/dekker/code/ai/lemo/.deps/duckdb`，官方固定 archive/library/全部匹配头文件。
- PG：`/Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e`，版本/Portal 补丁来源匹配。
- 未借用其他 checkout 的 build，也未修改它们的安装和依赖。

首次只读预检指定旧 `.deps/pg`，因版本/补丁来源不匹配退出；这是依赖选择问题，未运行测试。
随后选择匹配的只读安装，准备成功。
首次新增库编译在调用 Binder 私有 overload 处失败，已改走公开 SQLStatement overload；
这是实现编译错误，不是产品测试失败。runner 将准备命令失败归为 environment-failure，
不能把这个通用状态误解成依赖/bootstrap 故障。原始日志保留于
`runs/test-runner/20261029T042137Z-5ba543fd/command-003.log`。

聚焦迭代：

- `runs/test-runner/20261029T042239Z-676d95dc/report.json`：首版 native_fragment 通过。
- `runs/test-runner/20261029T042531Z-271ab3b7/report.json`：加入多批次中间结果后通过。

最终验收在代码、文档及环境预检完成后执行一次：

```sh
python3 scripts/run_tests.py --suite ut \
  --tests native_fragment native_plan module_boundaries \
  --duckdb-root /Users/dekker/code/ai/lemo/.deps/duckdb \
  --pg-deps /Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e \
  --build-jobs 4 --jobs 4
```

**结果：3/3 通过**。报告与原始输出保留于
`runs/test-runner/20261029T042849Z-41dbb8cc/report.json` 和同目录 `command-005.log`。
制品前已通过只准备/注册检查，报告为
`runs/test-runner/20261029T042814Z-619479a2/report.json`。

- 最终 runner 源码指纹：`20382e04009514f568d0781bd37cab085d8fe5ee56a2512f6e4915045468e319`。
- `native_fragment_test` SHA-256：`2b015a06ed4c5f067e7adeb18a065cd5e4b89a3193466a82931179be35470f0d`。
- `native_fragment` 约 1.00s、`native_plan` 约 0.60s、模块边界约 0.09s。
- 文档内容、本地链接及 diff/新增文件空白检查通过；最终测试后只补充本节证据，不重复执行测试。
- 变更尚未提交或推送；没有改变其他工作树、活跃服务或生产数据。

## 剩余边界

当前只证明同一进程内、不同数据库/连接实例之间的原生片段复用。
尚未证明跨进程/网络重建、自动内部区域切分、Parquet/Shuffle 传输、原生聚合状态、
Delim/CTE/窗口复杂形状、PG Query builder、生产权限/Describe 或旧路径退出。
优化前后中间值 NULL 性和稳定字段身份与现有公共 Schema 的集成也留到实际协议接入。
整个分布式规划复用方案尚未完成；下一步应接现有两 Worker 的输入/输出合同。
