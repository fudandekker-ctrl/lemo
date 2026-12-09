# Catalog 来源元数据与查询入口

业务查询按[SQL 指南](../sql.md)通过 PG frontend 提交到常驻 master。需要核对旧 Catalog 中某个 Iceberg 表解析出的来源时，可用 `catalog-export`：

```sh
./build/test-runner/lemo catalog-export HOST:PORT TABLE STORAGE EXTENSIONS SOURCE_NAME
```

`HOST:PORT` 是旧 Catalog RPC 地址，`TABLE` 是 Catalog 表名，`STORAGE` 取 `local`、`s3` 或 `hdfs`。将 `EXTENSIONS` 替换为包含固定签名 Avro 扩展的目录，`SOURCE_NAME` 填写导出绑定使用的来源名。S3 和 HDFS 使用调用进程的存储配置。

命令将来源名、Schema 和解析所得的固定快照作为 [SourceBinding](../../reference/protocols/bound-plan.md#来源元数据编码) 写到 stdout。输出用于核对来源绑定，命令不会提交 SQL 或注册来源。常驻服务注册和绑表见[部署指南](../deployment/frontend.md)。若要查看独立元信息服务中挂接的 Iceberg/Hudi 目录，请使用[外部目录管理接口](external-catalog.md#管理接口)。
