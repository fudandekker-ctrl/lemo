# 真实 S3 兼容服务验证

2026-10-22，在 Ubuntu 24.04 ARM64 虚拟机中，以独立 MinIO、Catalog、Worker 和 SQL CLI 进程验证；未使用 Moto。结果是**读写与事务通过，但该后端不具备 cspark 安全回收所需的条件删除能力**，不能标为完整 S3 后端验证通过。

## 固定服务与复现

测试服务从 MinIO [RELEASE.2025-09-07T16-13-09Z](https://github.com/minio/minio/releases/tag/RELEASE.2025-09-07T16-13-09Z) 源码构建，提交 `07c3a429bfed433e49018cb0f78a52145d4bedeb`。Go 1.24.2，`CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -p 4 -trimpath`。自建二进制版本字符串为 `DEVELOPMENT.GOGET`，因此以源码归档和二进制摘要标识，而非声称它是官方预编译制品。

`runs/minio-validation/artifact.json` 记录源码 URL、SHA-256、提交、构建命令、服务二进制和测试脚本摘要；`go-build-info.txt` 记录依赖。源码归档 SHA-256 为 `c9598dcce3440977e79f787f2ba0e7e4d92c8d556bd51e7cef3785bafd6635f3`。

按 Linux 构建说明准备引擎、扩展和 Python 集成环境后运行：

```sh
.deps/iceberg-tools/bin/python scripts/test_real_s3.py \
  --server /path/to/minio-linux-arm64 \
  --binary build/cspark --extensions .deps/duckdb_extensions \
  --output runs/real-s3-new
```

脚本要求新输出目录，创建随机临时测试凭据，仅监听随机回环端口，清除子进程代理变量。退出时停止自己启动的服务，保留日志和报告。它只启动私有 MinIO，不接受生产服务端点。使用 `report.json` 区分测试异常与后端资格失败；退出码 2 表示条件删除不合格，不能当作通过。

## 通过的链路

- 原生 SigV4 条件 PUT：同 URI 再次发布被拒绝，原字节不变；错误签名被真实服务拒绝且未创建对象。
- 原生 append/overwrite 的新快照，以及保留的旧快照，与 PyIceberg 读取结果一致，覆盖重复值和 NULL。
- Catalog 完成 overwrite 提交后丢失响应；删除本地 SELECT 输入后再次执行，仍可恢复且该请求只提交一次。
- 独立 Worker 直接查询对象存储，结果与参考数据袋语义一致；完成一个任务，Coordinator 源文件传输及 unknown 输入字节均为零。

## 条件删除不合格

对私有探测对象发送 `If-Match: "wrong-etag"` 的 DELETE，服务返回 **204**，对象随后 GET 为 404。两轮结果一致。因此该版本忽略了 cspark 回收依赖的前置条件，不能阻止 GET 核验后对象被替换再误删的竞争。

脚本记录 `conditional_delete=false`、`status=not_qualified_for_reclamation`，并跳过原生回收调用。**不要对该后端运行 `reclaim-s3`、`reclaim-s3-request` 或依赖条件删除的回收流程。** 回收要求后端按 [AWS DeleteObject 条件请求语义](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html) 原子拒绝不匹配的 ETag；不能用额外一次 HEAD/GET 消除竞争。

## 证据与未验证项

`runs/minio-validation/report.json` 与 `evidence.tgz` 保存两轮命令、Catalog、查询结果、Worker 统计和报告。导出归档排除了服务对象目录、服务启动日志和夹具数据库；完整私有目录仍在验证虚拟机中。没有修改引擎代码，也未重复无关 CTest 回归。

本结果不是 AWS S3、TLS/IAM、凭据刷新、物理多机、性能或生产容量验证；MinIO 在这里仅为固定版本的兼容性测试服务。

后续保护：自定义 S3 端点的原生删除已默认关闭，只有部署方为合格后端显式设置 `CSPARK_S3_CONDITIONAL_DELETE=true` 才能进入存储 I/O。当前 MinIO 验证脚本额外检查默认删除被拒绝且对象保留；其后端能力检查仍返回不合格，不能开启该配置。

删除保护的后续实测证据在 `runs/conditional-delete-guard/`：Linux 原生二进制对未配置能力的自定义端点拒绝回收，原对象保留；同一次运行的发布、提交恢复和查询继续通过。独立错误 ETag 探测仍返回 204，所以报告继续退出 2，而不是宣称后端修复。对应 macOS S3 范围回归为 2/2，日志为 `runs/conditional-delete-regression.log`。
