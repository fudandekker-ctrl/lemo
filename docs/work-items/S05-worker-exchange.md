# S05 Worker 直接交换中间输出

基线 `c6b1aeb`，独立 worktree，本次本地提交，未推送。用户要求：Master 只管理中间输出元数据，Worker 之间直接传文件，丢失重算；本次不跑测试。

## 实现

- Coordinator 选择输出时保存 Worker `/objects` Manifest、位置、incarnation 和摘要；不再创建 mirror、不向 depot 发布中间文件、不设置 fallback。
- 新增 Worker 命令 18：会话围栏内接收完整预期 Manifest，要求与已完成 Attempt 完全一致，在 Worker 本地计算文件 SHA-256/核对长度，只回传摘要。读取结束再次确认 Attempt 未被清理。文件不存在、会话改变或结果退役返回 unavailable。
- 恢复只向原 Worker 确认 Manifest 和摘要，与持久选择记录比较；无法确认则撤销旧选择，重提生产任务。不读取或重建 Master 镜像。历史 checkpoint 的旧 fallback 字段允许读取，但恢复后的新输入绑定不保留 fallback。
- 下游通过现有 ShuffleReader 向生产 Worker 拉取。缺失仍通过 fetch_failed/input index 精确撤销对应生产 Attempt，并沿现有 DAG 机制补算；保留健康兄弟任务与重试预算。
- 最终结果单独在 DAG 完成后拉到 final-input，核对摘要并交给原结果汇总/表交付流程；丢失重新调度对应任务。该目录随查询清理。远端表发布仍沿原 Catalog receipt 流程，不经此目录。

本文记录中间 Exchange 切换时的历史边界；master 本地输入 depot 现已删除，来源统一由 Worker 直接读取存储，当前合同见[扫描规划](../reference/scan-planning.md)。旧 check_local_selection/fetch_remote_selection 工具保留历史 fixture 兼容，Coordinator 正常与恢复路径不再调用。

## 验证与限制

按用户要求，**没有运行测试、基准或业务查询**。Debug 编译链接通过，模块边界检查 177 文件通过，差异空白检查通过。已调整网络测试的镜像假设，补充元数据 RPC 不发送文件字节、摘要一致与过期会话拒绝的测试代码，仅编译未运行。

当前 Master/Worker 必须一起升级以提供命令 18；旧 Worker 没有此接口。Parquet 完整块下载、长度检查及已有网络超时策略保留；未实现流式传输、独立 Shuffle 服务、传输中 SHA 校验、AQE、提前块回收或性能优化。摘要由 Worker 扫描本地文件计算，容量和故障场景运行正确性均未在本次验证。
