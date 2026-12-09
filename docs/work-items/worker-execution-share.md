# SQL 中 Worker 实际执行占比：2026-10-27 历史测量

本记录回答固定历史制品中“SQL总墙钟里有多长时间至少一台Worker在执行”，不代表当前 HEAD 的执行占比或优化收益。
Q14/Q64 的后续同轴互斥分解见[框架墙钟分解](q14-q64-framework-breakdown.md)。现行性能比较的采样和证据口径见[基准测试说明](../testing/benchmarking.md)。
测量运行提交e82abdd（基于唤醒优化b6a8948），仅新增可选Worker区间观测。
2026-10-27，同机SF0.01、Debug、AQE off、两Worker各单槽、telemetry开启，
SQL180s/Coordinator180000ms/frontend RPC10000ms不变。
每条3次，无并发构建/测试、无监测空窗，全部保留，结果精确一致。

## 明确定义

- 分母：客户端一次SQL完整请求的request_seconds。
- 分子：`WorkerNode::execute`真实区间扣掉流水输入的裸露等待后，跨全部Task和Worker取并集。
  含本地校验/规划、DuckDB执行、消费输出/结果生成，**不是纯算子CPU时间**。
- 取数等待：此时没有任何Worker执行，但至少有一个Attempt正在取数/等流水输入。
- Worker其他：既无Worker执行也无取数等待，但存在Attempt的连接准备、文件/元数据等工作。
- Attempt外：没有已记录Attempt执行区间；包含PG/adapter、Master规划/准备/调度/恢复/收尾等，
  也有未细分等待，不能全称为纯框架CPU。

采用执行优先的互斥归类：并发取数如果被另一Worker执行覆盖，就只算执行。
四项相加恰好等于SQL总时间，避免把并发/嵌套累计值混在一起。
旧的task_execute_ns是各Task累计墙钟；旧active union包含取数和其他Worker工作，
二者都不能当作这里的执行占比。原始区间由同机wall epoch加单调时钟偏移构造；
不用于未同步时钟的物理多机结论。

## 五条SQL现状

每条选择SQL总耗时居中的那次，表中所有时间和占比均来自同一实际样本。
最后一列是3次实际执行占比的最小–最大值，不能把独立中位数相除。

|SQL|SQL总时间/s|Worker执行并集/s|同次执行占比|3次占比范围|
|---|---:|---:|---:|---:|
|Q93|0.364701|0.074950|20.55%|11.23%–23.70%|
|Q01|0.604412|0.120733|19.98%|19.28%–23.34%|
|Q14|6.763619|1.890475|27.95%|27.08%–29.82%|
|Q64|4.590472|1.304220|28.41%|21.56%–28.41%|
|Q88|2.315033|0.545028|23.54%|21.77%–23.54%|

## Q14 的100%分解

同一次round3样本，总计6.7636185秒，185个Task。

|互斥类别|秒|占SQL总时间|
|---|---:|---:|
|至少一台Worker执行|1.890475|27.95%|
|仅取数/输入等待，无Worker执行|0.306217|4.53%|
|仅Worker其他工作，无执行/取数|0.285621|4.22%|
|已记录Attempt区间外|4.281306|63.30%|

同次累计执行2.120910s，与执行区间累计值校验一致；跨Worker去重后只有1.890475s，
两者的差值来自并行执行。活跃并集2.482313s，占36.70%，比实际执行占比27.95%高，
因此之前约37%的说法只描述Attempt活跃，不能回答执行占比。

同次Stage墙钟4.356962s，SQL减Stage为2.406657s；Stage减Attempt活跃并集约1.874649s
（同机边界的近似归属），两者构成Attempt外4.281306s。下一步定位应优先针对
这两块，而不是继续用Worker累计执行下降代替框架墙钟下降。

Stage外已有计时：Master规划.655840s、Coordinator setup .376599s、cleanup .274892s、
前端query_convert .287621s。它们不是Stage外的完整互斥分解，不能据此给剩余部分
强行命名。Stage内已有任务准备累计.549765s、恢复文件写入累计.428646s、
scheduler_turn累计.429324s、结果校验累计.231499s、选择累计.162312s，均可能重叠；
文件fsync累计仅.013433s，当前证据不支持把主要差距解释成fsync。

Q93三次SQL为.344232/.845345/.364701s，执行占比11.23%–23.70%，说明短查询
分母波动明显；没有按耗时剔除这次慢样本。该波动本身仍需归因。

## 原始证据、实现与验证

`LEMO_QUERY_TRACE=1`只增加本地诊断，不绕过校验、不影响输出权威或恢复协议。
每个Attempt在Worker session的`execution-traces/*.intervals`保存attempt/fetch/execute/
pipeline/pipeline_consume实际起止。诊断失败不能改变任务结果；分析脚本拒绝缺失、
不完整、重复Task、倒退区间或与原计数不符的样本。文件位于Task可回收目录外，
供本地fixture收集，不增加远程RPC协议。

新脚本历史文件汇总工具（已随 RPC 边界追踪收敛移除）将流水裸露等待扣除、
跨Worker取并集并输出`worker-intervals.json`；`--self-test`覆盖并行去重、流水等待/消费
嵌套和100%互斥覆盖。worker_local_plan通过，新增验证真实Worker区间身份、完整性和边界；
原流水重复行、错误/取消、计时和Attempt隔离断言保持。

原始数据位于本worktree `runs/framework-status/`：
`final-{1,2,3}-candidate`的report、query-cycles、worker-intervals和Worker session目录；
`status-comparison.json`保留全部15个样本及代表样本选择，`final-pair-metadata.json`
保留参数、SHA256和空闲监测；`artifacts/candidate`是冻结制品，`run_status.py`复现运行。
构建、模块边界和diff检查通过；只完成本次区间观测影响范围验证，不声称重跑全仓库。
本轮没有新增优化，因此不将这批带额外观测的时间与上一批直接比较为性能回归或收益。
