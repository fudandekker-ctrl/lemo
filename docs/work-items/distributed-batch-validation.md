# 分布式批处理提交验证与修复

日期：2026-10-24。起点 f08a6a2，独立分支 codex/global-task-scheduling。用户本轮授权先构建/测试既有提交，再继续实现。此前“未编译、未运行”是历史状态，不能作为本轮通过证据。

## 范围和结果

构建：cmake --build build -j 4，成功。67 个注册测试中选择 42 项，覆盖模块边界、Worker、调度/资源、文件/对象扫描、PG 常驻和网关、协议、AQE、typed 执行、结果消费、DAG/恢复及聚合。未运行无关 Catalog、Hudi、事务写入专项及独立元信息服务，不称为全仓回归。

首轮 40 项 34 通过、6 失败；增加对象扫描后又定位一项 S3 样例问题。最终制品范围验收中 41/42 通过，唯一剩余 network_cluster 的并行计时问题修复后单独通过（44.55 秒）；新增计时协议检查随 worker_local_plan 单独通过（1.39 秒）。因此所选 42 项均有对应通过证据，并非一次 42/42 运行。计时修复仅改变命令 14 的版本/校验，其他已通过场景不消费该端点，复用其证据；不重复运行已覆盖检查。

原始日志（本地忽略生成文件）：runs/distributed-validation.log、runs/distributed-validation-final.log、runs/distributed-acceptance.log、runs/network-acceptance.log、runs/timing-validation.log；迭代定位日志保留在 runs/remaining-validation*.log、runs/core-validation.log、runs/scan-validation.log。环境未出现 bootstrap 阻塞，失败分别如下，未归咎为环境故障。

## 生产修复

- 小文件合并：read_parquet(list) 可将后续物理类型隐式转为首文件类型。Worker 改为逐文件核对完整名称/类型，再 Union；原 aggregation 错误输入隔离场景现拒绝 DOUBLE/BIGINT 混合并阻止结果发布。
- 提交前能力检查：异步 prepare 的 NetworkError 原来直接终止查询；现进入既有 Worker 丢失/重试路径，原预留和重试预算不放宽。真实 pg_resident SIGSTOP/SIGKILL 与替代 Worker 场景通过。
- AQE 统计：端口 0 的 port_partitions 与兼容 partitions 两份表示必须一致，防止编码比较遗漏新表示中的修改。dataset 的破坏统计检查现通过。
- 并行预取计时：Worker timing v4 明确分类指标累计并行输入耗时，允许至多四倍外层取得墙钟时间；v1/v2/v3 保留旧校验，总阶段关系不放宽。新增 v4 合法/越界和 v3 拒绝检查，真实 network_cluster 通过。

## 检查代码修复

修正重复变量、缺失头文件、物理 qualifier 与 typed partition_count、单来源不应使用 Join-only v3、按 ID 排列的 Stage 不应假定首项是扫描。AQE 链样例显式创建逐行后继；合并目标按实际物化大小设置。篡改只读 journal 前先取得写权限并确认写入成功，避免伪造负例。

网络样例的任务总数和 Join 端口大小对照保存并重放后的有效计划，不再假定每文件一任务；40 来源容量场景保留 legacy 42 任务以继续施加原有并发压力。已清理的输入目录允许不存在，身份结果与选中回执摘要比较；不要求已回收文件仍存在。

## 限制

本机 macOS ARM64、回环网络，未做物理多机、基准或生产验收。后续新增源文件复用不自动继承本次通过结论，须另作影响范围验证。未合并 main、未推送。

## 后续切片：范围源文件复用验收

基线 61a388a，构建 cmake --build build -j 4 成功。新增 worker_local_plan 检查通过（2.08 秒）：真实 Worker 上两个独立任务分别读取同文件前后两个范围，各输出 2 行；transport files_sent 仅增加 1，close_query 确认后缓存根为空。独立缓存检查覆盖字节准入、活跃持有阻止回收、关闭归还容量以及跨查询重新下载。

影响范围验收：typed_execution、pg_resident、consumption、file_tables、s3_scan、iceberg_scan、network_cluster、network_dag_recovery、network_resume_recompute，共 9/9 通过，65.35 秒。此组与上述 Worker 检查合计 10 个具名检查；Worker 检查已覆盖本片新样例，不再次重复。日志为 runs/source-reuse-build.log、runs/source-reuse-unit.log、runs/source-reuse-acceptance.log。没有运行完整 67 项。

正常入口接入在 Worker 输入准备：仅范围非空的 CoordinatorSource 申请既有查询内缓存；来源 domain 与 Exchange 摘要键隔离，持有跨越执行并由 close_query 回收；失败与容量不足保持既有回退/取消路径。未修改 Remote/Task wire、来源快照权威或输出选择。尚无真实多机或性能数据，缓存共享不能称为网络范围传输。

## main 集成与证据保留

2026-10-24，用户授权切回原目录并合并 main。目标目录 `/Users/dekker/code/ai/cspark`，合并前 main 为 `3b46712`，来源 `codex/global-task-scheduling` 为 `8cf3b27`，两侧工作区均干净。main 没有独立新增提交，56 个来源提交以 fast-forward 整体合入；合并后 `git diff --exit-code 8cf3b27 HEAD` 通过，完整文件树与已验收来源一致，无运行源码冲突或额外功能组合。

按 docs/testing/README.md 的一致制品证据复用规则，本次不重复运行引擎测试。复用上文批处理 42 项分次通过、源文件复用 10 个具名检查，以及 input-compute-pipeline.md 的最终 9/9 验收；不声明 main 全仓重验。20 份原始日志已复制到原目录 `runs/global-task-scheduling-integration-8cf3b27/`，该目录为本地忽略制品。原目录已有 build 未在本次重新构建，不能将其旧二进制视为最新源码的构建结果。

收尾仅更新集成记录和开发入口，不改变已验收运行源码；已合并的独立 worktree 与本地分支按既有偏好清理，不推送。后续工作目录为原目录，分支为 main；P2–P5 仍按流水化计划逐片推进。
