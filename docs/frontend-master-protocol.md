# frontend–master 计划与结果契约（P05 实施中）

服务职责以标准设计 3.1、4 节为准。本页描述正在接入的接口；计划提交已实现，类型化批次、结构化错误、消费租约及 PG 服务路由尚未完成，不能据此认为常驻 frontend 已交付。

## 自有计划提交 v1

现有受信任集群服务封装新增：

```text
CSPARK_CLUSTER 1 submit_plan 1 "request-id" PARTITIONS "frontend-principal" "CSPARK_BOUND_PLAN ..."
```

request-id 沿用 1..80 字符集群身份，分区 1..10000，principal 必填且不超过 256 字节，计划文本不超过 512 KiB（整体仍受现有 1 MiB 消息限制）。公共 BoundPlan v1/v2/v3 均由共享校验器解析，不能携带任意物理文件绑定。语义版本和来源 Schema/固定快照仍属于公共计划。

master 使用入口注入的 `ClusterPlanResolver` 处理身份授权、固定来源解析和 lowering，接着复用既有 Query/FIFO/Stage/Worker 生命周期。该回调与 SQL 编译回调分开；plan-only 服务不安装 SQL 编译器也可运行。尚未在默认 coordinator CLI 中启用该回调，PG frontend 还未调用它。

请求身份绑定规范化计划、principal 和 partitions；相同内容重发返回 accepted，不重新解析来源或执行。不同计划/配置/身份、跨 SQL/Plan 接口复用身份、未知版本及畸形计划拒绝；释放后的身份不能重新执行。原 status/cancel/release 及结果文件接口暂时保留。

principal 是受信任 frontend 转交的身份上下文，不是 RPC 自身的认证证明；此增量不宣称 master 公网访问安全或完整业务权限系统。PG 认证及授权映射须在实际 frontend 链路中另外接通。

## 当前验证

`plan_service` 启动真实 master 服务与注册 Worker，直接提交自有 SUM 计划并取回结果，确认没有 SQL 编译器也实际完成计算。覆盖请求重放、身份/配置/计划冲突、未知版本、畸形计划和幂等释放。与 `master_control` 聚焦 2/2 通过；模块边界检查通过。

尚无 OpenResult/FetchBatch/CloseResult 接口，当前 Parquet 文件交付不能冒充分批有界结果。结构化查询错误、提交未知时取消、消费租约和故障回收须继续实现后验证。
