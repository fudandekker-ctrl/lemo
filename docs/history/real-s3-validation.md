# 固定 MinIO 条件删除不合格反例

保留原因：该后端的读写成功不能推出安全回收资格；此反例直接解释自定义 S3 端点默认禁用删除的约束。

2026-10-22 在单台 Ubuntu 24.04 ARM64 VM 中运行独立 MinIO、Catalog、Worker 和当时的 CLI，非 Moto。MinIO 固定为 RELEASE.2025-09-07T16-13-09Z、提交 `07c3a429bfed433e49018cb0f78a52145d4bedeb`，Go 1.24.2 源码构建；归档 SHA-256 为 `c9598dcce3440977e79f787f2ba0e7e4d92c8d556bd51e7cef3785bafd6635f3`。版本字符串为 DEVELOPMENT.GOGET，不冒称官方预编译制品。

## 通过的链路

- 原生 SigV4 条件 PUT：同 URI 再次发布被拒绝，原字节不变；错误签名被真实服务拒绝且未创建对象。
- 原生 append/overwrite 的新快照，以及保留的旧快照，与 PyIceberg 读取结果一致，覆盖重复值和 NULL。
- Catalog 完成 overwrite 提交后丢失响应；删除本地 SELECT 输入后再次执行，仍可恢复且该请求只提交一次。
- 独立 Worker 直接查询对象存储，结果与参考数据袋语义一致；完成一个任务，Coordinator 源文件传输及 unknown 输入字节均为零。

## 条件删除不合格

对私有探测对象发送 `If-Match: "wrong-etag"` 的 DELETE，服务返回 **204**，对象随后 GET 为 404。两轮结果一致。因此该版本忽略了 cspark 回收依赖的前置条件，不能阻止 GET 核验后对象被替换再误删的竞争。

脚本记录 `conditional_delete=false`、`status=not_qualified_for_reclamation`，并跳过原生回收调用。**不要对该后端运行 `reclaim-s3`、`reclaim-s3-request` 或依赖条件删除的回收流程。** 回收要求后端按 [AWS DeleteObject 条件请求语义](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html) 原子拒绝不匹配的 ETag；不能用额外一次 HEAD/GET 消除竞争。

## 当前约束与证据边界

自定义端点默认禁止原生删除；只有部署方取得匹配后端版本的条件删除证据后才可设置 `CSPARK_S3_CONDITIONAL_DELETE=true`，见[S3 指南](../guides/storage/s3.md)。不能为消除测试失败而打开能力声明，也不能把普通读写通过写成后端完全合格。

旧报告曾位于忽略的 `runs/minio-validation/` 和 `runs/conditional-delete-guard/`；本次整理没有核验其可访问性。旧 CLI 自动化脚本已退役，当前可用入口及缺口见[真实 S3 方法](../testing/environments/s3.md)。历史证据不覆盖当前引擎制品、其他 MinIO 版本、AWS、TLS/IAM、凭据刷新、物理多机、性能或容量。
