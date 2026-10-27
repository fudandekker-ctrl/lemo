# P05：PostgreSQL 常驻 frontend 交付

状态：完成，最终完整回归 49/49 通过。M02 已先完成并提交为 `5185fd0`，P05 实现验收基线为 `32de8d5`。未 push。标准设计仍唯一，参考文件的长期约束已归入[设计 3.1](../history/architecture-snapshot-2026-10-27.md#31-常驻-pg-frontend实现约束)。

## 实现结果

业务查询从常驻 PG 17.4 的原生连接进入，复用认证、会话、解析、绑定、改写和初始规划；顶层 CustomScan 将整条受支持业务查询转换为自有 BoundPlan，提交 master，沿用 M02 的计算图、Stage/Shuffle、共享调度和 Worker 原生 DuckDB 执行。结果、错误及取消通过 PG 原生协议返回。

| 环节 | 实现与关键边界 |
|---|---|
| 常驻部署 | `scripts/pg_frontend.py` 一次 init / start / bind，复制模块并记录 SHA-256；默认 PG SCRAM。正常查询不启动私有 PG/Python/构建过程 |
| PG 接入 | `src/frontend/pg/resident.c`：FDW 元信息映射、analyze/planner hook、CustomScan、PG 原生权限/类型转换/Portal/中断；不执行本地业务扫描 |
| 自有计划 | `pg_adapter.cpp` / `pg_bridge.h`：窄 C ABI 接收类型化描述，PG OID/指针/回调不出站，稳定字段 ID/Schema/snapshot 由共享契约校验 |
| 计划与生命周期 | `pg_gateway.cpp` 每次执行刷新固定读取上下文、复核 Schema、提交一次；后台线程不调用 PG API并屏蔽 PG 信号，活 Portal 只续租不预取下一批 |
| master 接纳 | `query_service.cpp`：幂等 SubmitPlan、ReadContext、QueryStatus 和消费租约；按固定 Catalog revision 解析，无 SQL 回编译；仍用共享 Query/FIFO/Worker |
| 分批结果 | `result_cursor.cpp` / `result_stream.cpp`：master 自有结果文件逐 chunk 读取，稳定 Schema/token、序号、精确行/字节限制、最近响应重放、关闭与释放分离 |
| 失败与回收 | 原生错误、事务/子事务/内存上下文清理；未知提交 Cancel 围栏；断线主动关闭，SIGKILL 由 master 租约回收；失败清理不覆盖原 PG 错误 |
| 默认编译入口 | `bind_sql` 经 libpq / `CSPARK_FRONTEND_DSN` 调用同一常驻服务的 compile-only 函数；C++ 私有回退仅显式 `CSPARK_PRIVATE_PG_DEBUG=1`，无默认隐藏回退 |

PG 模块构建依赖检查和动态依赖表均不含 DuckDB；master 可注入固定来源解析器，不链接 frontend。共享协议无角色运行状态，Source/FIFO/消费状态分别仍由对应角色持有。

本轮没有 PG core 补丁。PG 源包为 PostgreSQL 17.4，SHA-256 `c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7`；DuckDB 保持 v1.4.3。

## 验证

最终回归命令：

```sh
ctest --test-dir build -j1 --output-on-failure --output-junit runs/p05-final-32de8d5.xml
```

最终结果：**49/49 通过，0 失败、0 跳过，593.25 秒**。逐项结果、生产场景报告和制品摘要见 [P05-validation.json](P05-validation.json)。构建、146 源/头模块边界、Python 语法、PG 归档摘要及 Git whitespace 预检通过。当前验证环境为 macOS 13.5.1 ARM64、回环 TCP/Unix socket、多真实进程。

生产验证与历史兼容分开：`pg_resident` / `pg_resident_catalog` 禁止私有 PG debug 标志；历史 CTest 明确启用该 fixture，不把它冒充常驻服务证据。

- 真实 psql、直接 libpq 和原生协议客户端：Simple、无业务参数的 Extended、Describe 的 NUMERIC、Execute 2/3/剩余行、缓存多次执行、NULL/Unicode/日期/整数/布尔/精确 SUM/MIN/MAX/COUNT；DateStyle 改变不影响已绑定日期的自有 ISO 表示。
- 原生 SCRAM 错误密码/成功认证、42501 权限、解析错误、0A000 参数与副作用拒绝；CTAS/SELECT INTO/物化视图、EXPLAIN/ANALYZE 包装、临时数据表、DO、用户函数和嵌套本地关系不能落入 PG 业务执行。普通 EXPLAIN 检查无新调度或 Query 身份。
- 实际 CancelRequest、statement_timeout、SAVEPOINT 子事务清理、Worker SIGKILL/替换、断线、backend SIGKILL 租约回收、master 不可达后的本地 PG 会话恢复。
- 真实 Catalog/Iceberg 5 个 revision 和非连续字段 ID：固定 v1 响应后、Submit 前推进 head 到 v2，同次仍读 v1；下次缓存执行刷新 v2；Schema 变化在提交前拒绝，更新 PG 映射并重编译后恢复。
- 测试代理丢弃已接受的 Submit/Fetch 响应：相同身份/游标/序号重试；两次 Submit 响应丢失、提交未知时取消、已完成取批的取消竞态；NUL 转 Datum 和协商超大行错误均释放远端状态。
- Codec/游标/流、计划服务、资源及完整历史执行/存储/恢复检查，覆盖双上限、畸形 wire、EOF、幂等关闭和不可跳过失败行。

两次未完成的全量运行保留：`179cb5c` 在路由复核发现 Utility 门禁缺口时主动中止；`9a8729c` 暴露真实 FIFO 容量检查/预留竞态后停止。这些不是 bootstrap 故障，也不计为最终通过。FIFO 修正为同一 Registry 容量锁内检查前序资格及预留，未放宽严格 FIFO 断言；确定性竞态单测和三个相关测试各连续 3 次通过。开发过程与证据路径见[实施记录](P05-resident-frontend.md)。

## 使用与限制

部署、连接、Catalog 配置和 Schema 更新步骤见[常驻 frontend](../guides/deployment/frontend.md)，接口见[frontend–master 协议](../reference/protocols/frontend-master.md)。

业务仅只读、READ COMMITTED 的语句级固定上下文，支持 autocommit 或 BEGIN READ ONLY。PG 本地事务只管理 PG 元信息/会话，不参与业务表事务、WAL、提交或两阶段事务；多语句可见不同业务版本，不承诺跨表原子快照。Schema 变化要求管理员同步 Foreign Table 并重新 PREPARE，未做远端自动失效通知。

业务参数化、写入、复杂 SQL、完整 PG/JDBC 兼容均未承诺；SUM 采用 cspark DECIMAL(38,0)，以 PG NUMERIC 表示。内部 RPC 依旧可信集群，转交 principal 不是密码认证或完整业务授权系统。消费帧最多 1024 行/1 MiB，容器及 DuckDB chunk 开销另计，64 MB 实例预算不是 RSS 硬上限。

未加入跨查询结果缓存复用、AQE 或性能基线；不宣称规模容量、生产可用性、物理多主机、master/PG HA 或本轮 Linux 常驻服务验证。历史 Linux 基线不能替代当前制品证据。
