# U02：Catalog 接入本地测试页面

2026-10-22，用户授权在现有测试页面选择自有/外部表、查看结构和固定快照、提交动态 PG 查询，并验证更新后的历史隔离。起点 `a74f845`，不修改 C++ 引擎、Catalog/RPC 或公共计划协议。

## 实施

- 启动参数新增 `--catalog-config`、重复的 `--catalog-table` 和 `--extensions`。仅目录表启动与原有 Parquet/演示模式并存；挂载只读，显式列出的表可在页面选择，不扩大为上游全目录枚举或连接配置编辑。
- 新增同源 `POST /api/catalog/resolve`，复用 C01 子进程解析。配置经 stdin 传入，不复制到页面或查询记录。解析返回会话 token；提交校验 token/表对应关系，每次查询保存实际私有 binding.json 和公开 query.json。
- 页面区分当前表信息与本次查询固定快照；快照 ID/revision 使用字符串保留精度。源类型、UUID、元信息位置、字段 ID/类型/可空性均来自真实解析。
- 每次执行/EXPLAIN 重新解析表头并固定一次，不在排队/编译后自动追随新 head。历史恢复只读旧结果和旧绑定，再次提交读新 head；失效/错误来源明确拒绝，无静默回退。
- 新增可复现示例 `scripts/console_catalog_demo.py`：独立自有 Catalog 服务、独立第三方 PyIceberg SQL Catalog 和真实 Iceberg 数据。它是可选测试夹具，不接管已有目录。

使用和复现见 [控制台说明](../guides/deployment/console.md)。没有新增包或前端构建依赖。

## 验证

开发聚焦 HTTP 测试通过：仅目录表启动、精确 ID 和真实结构、EXPLAIN 无任务、内部/外部表先固定再推进后仍读旧结果、刷新后读新结果、历史不改写、完整 Parquet、错误 token/跨表/未知表/目录不可达拒绝。测试用例计数的初始断言错误已修正；未发生环境/bootstrap 故障。

浏览器实测自有表结果 11；外部表旧快照结果 50，推进上游后新查询为 777，历史回看仍为原快照与 50。1280px 与 390px 视口无横向溢出，浏览器无 warning/error。窄屏是浏览器模拟，非物理设备验证。

最终代码/文档就绪后，执行一次范围匹配回归：原控制台 **11 组通过**，新增 Catalog 控制台 **4 组通过**。复用已验证的 C01 引擎制品，不重复无关 C++ 24 项回归。JS 语法、Python 编译与 diff 空白检查通过。

机器记录与源码/制品摘要见 [U02-validation.json](U02-validation.json)。原始报告为 `runs/console-catalog-final-legacy.json`、`runs/console-catalog-final.json`。浏览器证据为 `runs/console-catalog-ui/history-pinned.jpg` 和 `narrow.jpg`；前者同时展示当前新表头与历史旧查询快照/结果。

本次保留测试页面 `http://127.0.0.1:18765`，会话 `runs/console/session-f8t7p_x6`。可选择本地文件、自有 internal.sales.inventory、外部 lake.sales.payments；浏览器验收推进后的实时示例分别为 SUM(stock)=999 和 SUM(value)=777。服务和独立示例 Catalog 均继续运行，停止命令见控制台说明，旧会话文件保留。

## 边界

本地单用户测试服务；外部 Iceberg 只读。挂载配置和可选表列表变化需重启。当前历史按服务会话保存，旧会话不自动导入。执行查询与页面当前选择可以不同，以查询详情固定来源为准。上游回收旧数据导致执行失败，不改读新快照。

仅实测本地 Catalog/第三方 SQL Catalog、macOS ARM64、PG 17.4、DuckDB 1.4.3 和两个真实 Worker。未验证远端第三方部署、物理多机、生产鉴权或完整表生命周期。网页未新增建表、写入或删除入口。
