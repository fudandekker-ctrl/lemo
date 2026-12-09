# Q14 / Q64 SQL 框架墙钟分解

以下是旧制品的两条 SQL 诊断。当前选定 SQL 的采集及报告流程见[Runner trace 专项](../testing/runner.md#选定-sql-的-rpc-trace-诊断)。

本轮只定位现状，不增加执行优化。运行提交1fa7860，基于上一轮Worker执行区间观测，
继续导出PG、Gateway、Master原始区间并对齐到同一次SQL请求。只运行Q14/Q64，各3次；
无并发构建/测试、无监测空窗、无按延迟剔除样本。
同一SF0.01、Debug、AQE off、两Worker各单槽、telemetry开启；
SQL180s、Coordinator180000ms、frontend RPC10000ms不变。

## 可相加的SQL总墙钟

每条选SQL总耗时居中的那次，所有分项来自该次实际区间。各行互斥、相加等于SQL，
并非各阶段独立中位数的拼接；未观测部分保留原名。
分类优先级：Stage内先Worker执行，再只有取数，再Worker其他工作；没有Worker活跃
时按准备/完成覆盖组合分类，二者同时存在时独立列出。之后才列scheduler_turn、
DAG poll覆盖及未归属。Stage外的Master规划优先于提交RPC，防止提交与异步规划重叠。
单机epoch加单调时钟偏移用于对齐，不代表物理多机同步时钟验证。

|互斥分项|Q14秒|Q64秒|
|---|---:|---:|
|Worker执行|1.900952|1.151598|
|Worker仅取数/等输入|0.295049|0.167854|
|Worker其他工作|0.295057|0.217143|
|前端转换与Portal准备|0.605130|0.260192|
|Master全局规划|0.677026|0.306464|
|执行初始化/校验|0.160239|0.037986|
|计划与恢复上下文保存|0.367310|0.196417|
|提交与来源刷新RPC|0.191342|0.106225|
|Stage内准备/提交，无Worker活跃|0.607210|0.368462|
|Stage内结果确认，无Worker活跃|0.209673|0.139362|
|准备与结果确认同时覆盖，无Worker活跃|0.109013|0.059188|
|仅调度控制轮覆盖，无Worker活跃|0.055060|0.024139|
|仅DAG等待覆盖，无Worker活跃|0.581553|0.532210|
|结果交付/统计/清理|0.311343|0.358489|
|Stage内尚未归属|0.019340|0.008750|
|其他边界/尚未归属|0.236191|0.139794|
|Stage启动：首Task构造前|0.246530|0.140328|
|**总计**|**6.868018**|**4.214602**|

|SQL|代表样本|3次SQL秒|Worker执行占比|
|---|---|---|---:|
|Q14|round 1|6.868018, 7.153585, 6.154171|27.68%|
|Q64|round 2|4.205533, 4.214602, 4.308219|27.32%|

Worker执行仍约27%–28%，含任务本地规划、算子执行与输出生成，不是纯CPU或纯算子时间。
六次结果均与独立oracle精确一致；Task数Q14=185、Q64=125，BoundPlan及PG输出OID
与前次制品相同，所有区间覆盖完整、无dropped spans。该诊断增加日志/区间导出工作，
不将本批绝对时间与旧批次直接比较为优化收益或回归。

## 现在已能定位的主要部分

1. **执行前处理**：Q14前端转换/Portal准备.605s、Master规划.677s；Q64分别.260s/.306s。
   PG planner本身Q14仅.001042s，Q64 .027835s，不能把前端总量叫作PG planner开销。
2. **计划与恢复记录**：Q14 .367s、Q64 .196s覆盖save_plan、save_execution_context、
   describe_plan。其中上下文保存会遍历本地来源并计算指纹，同时验证上下文与计划；
   该区间不是“只写磁盘”，不能归因于fsync或据此删除恢复记录。
3. **Stage启动**：Q14 .247s、Q64 .140s位于首Task构造前，且没有其他已记录控制阶段覆盖。
   源码路径包含execution.plan指纹、StageOutputTracker/MaterializationState和DAGScheduler
   构造，后两者均涉及validate_plan。现在证明的是区间位置，尚未证明各个函数的独立成本。
4. **任务链路空窗**：无Worker活跃时，准备/提交分别覆盖.607s/.368s，结果确认.210s/.139s，
   两类同时覆盖.109s/.059s；这几行是互斥墙钟。原始task_prepare/result_validate等累计值
   不能再加到它们上面。
5. **DAG等待**：.582s/.532s只有DAG poll等待覆盖，没有Worker或已记录准备/完成/控制轮覆盖。
   poll内部含锁与可中断10ms条件等待；调度器收到任务集事件会通知它。观测到等待不等于
   证明固定10ms都可删，也不说明等待原因全是调度器睡眠。按毫秒级Master选择事件估算，
   其中约.171s/.113s与“Worker结束、Master尚未选择”重叠；剩余大头还需追踪
   异步工作入队/就绪、调度器唤醒与事件交接，而不能全归为状态传播。
6. **清理**：Q14 cleanup_workers .206s、Q64 .260s，明显大于depot关闭和本地删除；
   这一段调用Worker close_query及资源账本finish_query。对应源码还会取消/停止连接并
   回收已结束任务，不能只按RPC次数估算或跳过回收。结果交付/统计/清理表项还包含
   Gateway cleanup .045s/.048s及统计导出等，完整子区间见原始ledger。

Q14 Stage未归属仅余.019340s，Q64 .008750s；Stage外其他边界约.236s/.140s，
其中query_wait未归属.127s/.074s，Gateway其他.040s/.033s，SQL其他.070s/.033s。
这些保留为未细分工作，包括序列化、轮询尾延迟、会话交接和观测导出等候选；
没有源码或区间证据前不强行命名为纯框架CPU。

## 下一处定位顺序

优先补异步“入队→开始→完成→调度器消费→DAG接收”的事件时刻，解释DAG等待.582s/.532s；
同时拆分Master规划和Stage首Task前初始化中重复验证/编码的占比。对重复验证的优化
必须先确认对象所有权与可信调用边界。恢复记录保存则需区分编码/校验/来源指纹/发布，
保持持久化模型不变。Worker释放成本作为独立完整行为边界处理。

本轮没有提出改变恢复持久化、输出权威或PG/C++/DuckDB职责。

## 复现和验证

`LEMO_QUERY_TRACE=1`开启同机PG/Gateway/Master区间；
`LEMO_QUERY_TRACE=1`保留Worker执行、流水取数与Attempt区间。
所有观测只作诊断，不参与执行授权或恢复。原先control coverage语义保持，
新增dag_poll作为嵌套诊断，不改变既有coverage mask。

历史文件汇总工具（已随 RPC 边界追踪收敛移除）读取现有report/query-cycles、
PG日志、Gateway/service timeline、coordinator/control intervals和Worker本地区间，
输出sql-breakdown.json；拒绝不完整覆盖、dropped spans和Stage标量/区间不一致。
`--self-test`覆盖并发准备/结果不重复相加、流水分类继承及提交RPC/规划重叠去重。

证据根目录：本worktree `runs/framework-breakdown/`。
`artifacts/candidate`为冻结制品，`run_breakdown.py`记录运行方法，
`final-pair-metadata.json`保存完整参数、顺序、hash及空闲/监测记录；
`final-{1,2,3}-candidate`保存原始PG/Worker日志、report和各类trace，
`comparison.json`保留全部6个样本与分组映射，`make_report.py`复现汇总与trace导出。
`q14-median-sql-trace.json`和`q64-median-sql-trace.json`可导入Perfetto/Chrome Trace：
第一轨是可相加的SQL互斥账本，其余轨是各阶段区间并集，代表覆盖而非CPU线程。

相关验证：stage_statistics、master_control、pg_gateway三项通过；pg_resident一次完整
相关场景通过（含取消、超时、断连、Master恢复），模块边界/构建/diff检查通过。
只有时间观测和分析脚本变化，不重复无关恢复/存储矩阵，不声称全仓库重验。
所有提交仅在本地，未推送。
