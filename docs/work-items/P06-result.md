# P06：PG backend Portal 执行入口替换

状态：完成，最终主仓库完整回归 **50/50** 通过（599.60 秒，0 失败、0 跳过）。日期：2026-10-23。基线 `5437e90` 加未提交的模块整理；未提交、未 push。目标与授权见[任务卡](P06-frontend-modules.md)，权威设计见[前端设计](../design/frontend.md)。

## 行为与实现

真实 PostgreSQL 17.4 backend 保留连接、SCRAM/权限、会话、原生协议及编译优化。PG 原始计划记录外部执行归属和编译来源描述，在 PortalStart 经 adapter 转公共查询计划，PortalRun 首次实际执行时固定上下文并交 master/worker。业务不生成 CustomScan，不创建 QueryDesc/EState/PlanState，不调用 PG Executor。

补丁保存在 `patches/postgresql/0001-portal-engine.patch`，从固定原包重放，独立安装 `.deps/pg-portal` 并记录 `portal-build.json`；旧 vanilla `.deps/pg` 保留。生产构建检查补丁摘要和 Portal ABI，旧部署需新目录初始化，不能静默回退。

Portal runtime 使用 TupleDesc/虚拟 Slot/DestReceiver，原生文本和二进制发送继续由 PG 完成；Bind/Describe 不提交任务，分次 Execute 沿用一个查询。权限显式复核，失败 Portal 也会取消/关闭/释放；内存上下文兜底和 master 租约保留。EXPLAIN/ANALYZE、前向游标及 SQL PREPARE/EXECUTE 接入独立路径。

公共查询库与执行库分开，生产模块不链接 DuckDB/libpq 或 master/worker/Catalog/TM 实现。Worker 取消验收发现的连接异常析构问题补充显式 ClientContext::Destroy，避免 v1.4.3 在栈展开期间跳过任务清理；不承诺一般 fatal/internal 故障恢复。

## 验证口径

新路径 pg_resident 包含同 backend 身份、运行计数、零业务 Executor/CustomScan、Bind/Describe 无提交、计划复制/文本读写、故意进入 Executor 被拒绝、文本/二进制、限行继续、EXPLAIN/ANALYZE、前向游标、原生认证与权限、取消/timeout/子事务、断线、backend SIGKILL、Worker 替换和 master 丢失。

pg_resident_catalog 覆盖真实 5 个版本、稳定字段 ID、head 竞态、缓存执行刷新/Schema 拒绝、Submit/Fetch 丢响应、取消竞态、Datum 和超大行错误回收。executor 增补 100 轮取消后异常销毁连接与共享数据库继续可用。

旧 CustomScan 全回归 49/50 的失败、初期补丁编译问题、测试在 Sync 自动结束事务后的错误 Portal 存续预期及重复读取上下文问题均为开发证据，不计为本版最终通过。首轮 patch 编译修正定位及枚举分支；最终补丁已从干净原包重新构建。没有把这些实现/测试问题计作 bootstrap 下载故障。

## 最终证据

最终回归命令：`ctest --test-dir build -j1 --stop-on-failure --output-on-failure --output-junit runs/p06-portal/final.xml`。源码、测试、补丁、主程序、PG 扩展及 patched postgres 的回归前后摘要一致。详细环境、补丁摘要和测试制品见 [P06-validation.json](P06-validation.json)。日志为 `runs/p06-portal/final-ctest.log`，JUnit 为 `runs/p06-portal/final.xml`。

真实 backend 的业务路径记录：Portal starts 20、runs 22、completed 18、cleaned 20；**PG Executor entries 0、CustomScan plans 0**。其中两个只准备未完成查询的 Portal 也已清理，不能把 starts 与 completed 的差值解释为泄漏。测试用独立连接强行进入 Executor 被 core 拒绝，主连接仍保持零进入；复制/文本序列化及反序列化保留业务归属与来源描述。

最终独立前端构建完成，动态依赖仅系统 C/C++ 运行库；adapter 独立用例 1/1 通过。部署拒绝 vanilla PG 的负例通过，旧 postgres 文件摘要未变。100 轮取消后异常销毁连接检查包含于最终 executor 用例；不重复 quick 或追加同制品完整回归。

配置迁移遗漏导致的首次不完整回归、补充负数 FETCH 拒绝前的不完整回归均保留在 `runs/p06-portal/`；最终上述 50/50 对应冻结后的最终制品。未提交、未 push。

## 边界

首批只读 SQL/类型/事务及明确拒绝范围保持，未新增业务参数或写入。PG 本地事务只服务编译/目录/会话，不是业务表事务。TableDefinition 历史物理字段仍保留但出站公共计划拒绝。当前仅 macOS ARM64、多进程与回环网络；未验证 Linux 新补丁、物理多机、HA、容量/性能或 PG 上游完整回归。独立构建不是运行路径证明，路径结论以真实 PG 测试为准。
