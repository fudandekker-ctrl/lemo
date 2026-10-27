# U01：本地 SQL 测试控制台

2026-10-22，用户授权为现有引擎增加测试页面，查看提交 SQL、执行计划与资源。基线 `9986048`。实现位于 main，未 push。

## 交付范围

`tools/console/server.py` 和 `web/` 提供本地 SQL 工作台、真实 EXPLAIN/执行、实际 Stage/Attempt、精确结果预览/Parquet 下载、历史与 Worker 资源。没有引入前端构建依赖或修改 C++ 引擎、调度、协议。运行和边界见 [控制台说明](../guides/deployment/console.md)。

复用 `compile.py` 的私有 PG 路径；为控制台进程退出增加 SIGTERM 清理、专用子进程组和调用方指定新建 run-dir，避免遗留自己的 initdb/PG。不接入或停止已有数据库。

演示环境为 20,000 行、两个 Parquet、两个真实 Worker，共四个执行槽。实际界面通过 HTTP 数据更新，没有伪造资源或查询状态。资源预算、RSS、累计耗时和端到端耗时分别标注；未知值保持未知。预览故障不会改变已发布查询的成功状态。

## 验证

开发聚焦 HTTP/真实引擎检查已通过，包含 SQL、PG、失败 SQL、空输入、100 行预览上限、完整结果下载、EXPLAIN 无任务提交、并发/历史、同源/Host/参数拒绝、外部 Worker 保留及预览辅助错误。另对 PG 初始化与服务启动中断执行独立清理检查。

最终代码/文档就绪后执行一次范围匹配回归：Console 集成脚本和受影响 PG 桥接 CTest。C++ 引擎未改变，不重复整套存储/网络回归。结果：Console 11 组集成检查全部通过；`pg_bound_plan` 1/1 通过（5.95099 秒）。JS 语法、Python 编译及 diff 空白检查通过。原始报告见 `runs/console-final-api.json`、`runs/console-final-pg.xml` 和 `runs/console-final-pg.log`。

浏览器人工交互覆盖工作台、EXPLAIN、原生执行、PG 入口、实际计划、结果和状态；浏览器还覆盖失败 EXPLAIN、历史筛选与恢复、快捷键、日志和统计；无浏览器 warning/error。1280px 和 390px 视口均无横向溢出，窄屏为浏览器模拟，非物理手机验证。截图位于 `runs/console-ui/workbench.jpg`、`resources.jpg`、`narrow.jpg`。本次已启动服务地址为 `http://127.0.0.1:18765`，运行数据位于 `runs/console/session-gr5lok9a`。测试环境 macOS ARM64，现有 DuckDB 1.4.3/Python 环境及 PG 17.4；无网站发布和外部服务写入。

## 限制

仅本地测试服务；无认证/多用户隔离，不支持网页配置 Catalog/S3/HDFS 或 INSERT。默认原生 SQL 支持有限子集；PG 入口仍为固定五字段映射。当前历史按会话管理，旧会话日志保留但不自动导入。页面关闭不取消查询；服务退出是进程中断，不是假称的引擎取消。未验证物理多机或生产部署。
