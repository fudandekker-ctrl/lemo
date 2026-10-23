# C03 Catalog 首期管理

基线：main `c4373fe`；2026-10-23。用户已授权设计、实现和验证，保持 Catalog/TM 同进程。

## 范围与实施顺序

1. 标准架构 6.1 固定接口、名称解析、幂等与兼容边界。
2. CatalogManager 增加原子管理回执、Namespace 管理、结构化描述；沿用 SQLite 和 Iceberg namespace sentinel。
3. 服务新增管理 RPC、表发现及无扫描描述；客户端提供类型化接口，CLI 提供管理入口；原 TM API 保留。
4. 扩展现有 runtime 测试：真实 RPC/客户端、隔离、属性、名称规则、冲突、重启、幂等、无 pin/无扫描；做相关聚焦验证。
5. 完成文档、环境预检后，最终一次运行主构建及独立服务完整 CTest，记录证据。

## 文件责任

CatalogManager 管目录管理及回执；SqliteStore 继续管 Iceberg 适配与事务；service.cpp 组合请求；metadata_client 管 C++17 值协议；CLI 只组合。沿用现有文件，不增加角色依赖。

## 验收

创建 Catalog → 创建空 Namespace → 属性替换 → 创建表 → 列举/存在/描述 → acquire/release → 重启，身份、属性和指针保持。跨 Catalog/Namespace 同名表隔离；描述不读取 manifest 或数据文件、不新增 pin；空 Namespace 可删除，非空或留有事务证据拒绝。管理同身份重放/不同内容冲突、非法名称、缺失对象、旧建表自动创建 Namespace 兼容。已有 TM 追加/覆盖/恢复由最终回归覆盖。

## 非目标

外部表注册、表改名/删除、Schema 演进、SQL DDL、PG 自动映射、分区、GC、HA、Linux/物理多机验证。

## 当前验证

- 独立服务 Release 构建通过；主 C++17 构建通过。
- `ctest --test-dir .deps/metadata-build -R '^metadata_runtime$' --output-on-failure`：1/1 通过。
- `ctest --test-dir build -R '^metadata_loop$' --output-on-failure`：1/1 通过（20.66 秒）；真实进程重启与管理 CLI，移走当前 manifest-list 和全部数据文件后描述/存在性/列举成功，读取 pin 数量不变。
- `python3 scripts/check_module_boundaries.py`：160 个源码/头文件通过。

状态：完成。最终主仓库完整 CTest 50/50、独立服务 2/2 通过；见[C03 交付](C03-result.md)及[验证记录](C03-validation.json)。平台仍为 macOS ARM64、本地存储与回环网络。

