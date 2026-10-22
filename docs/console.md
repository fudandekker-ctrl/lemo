# 本地 SQL 测试控制台

控制台位于 `tools/console/`：无需 npm 安装，原生 HTML/CSS/JS 页面加 Python 标准库 HTTP 服务，调用现有 cspark CLI、真实 Worker RPC 和 DuckDB 结果读取。它是本地测试工具，不是多用户或生产服务，不对外部署。

## 启动

需要已编译的 cspark 和含 DuckDB 1.4.3 的 Python。当前仓库已有 `.deps/iceberg-tools/bin/python`，可直接使用；无此环境时按基线文档准备，不需要安装前端依赖。

```sh
.deps/iceberg-tools/bin/python tools/console/server.py \
  --demo --binary runs/bound-plan-final-build/cspark --port 18765
```

打开终端打印的 `http://127.0.0.1:18765`。启动时生成 20,000 行、两个文件的确定性五字段 orders 表，包含 NULL、负值、重复键；启动两个独立本地 Worker，端口自动分配。所有输入、日志和查询结果保存在新建的 `runs/console/session-*`，不会覆盖已有测试目录。

`--binary` 请指向你要测试的实际构建。省略时按修改时间从 `build/cspark` 和 `runs/*/cspark` 选择最近制品，这是方便启动的启发式，不证明制品与当前源码一致。端口占用时选新端口；`--port 0` 可让系统分配，不会终止已有监听进程。

PG 入口自动检查固定五字段 orders Schema 和已准备的私有 PG 安装。可显式指定：

```sh
.deps/iceberg-tools/bin/python tools/console/server.py \
  --demo --binary runs/bound-plan-final-build/cspark \
  --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01 --port 18765
```

默认先找本仓库 `.deps/p01`，不存在时可复用同机兄弟目录 `cspark-p01/.deps/p01`。缺少依赖时仍可使用原生 SQL，PG 选项禁用；不会在网页点击时隐式构建 PG。新环境先用 `python3 experiments/pg_frontend/run.py --prepare-only` 准备私有依赖。

服务仅监听 127.0.0.1，校验 Host、POST Origin 和 JSON 类型，无第三方脚本/CDN。不要将其通过反向代理暴露为远程服务；本切片没有账号、权限或租户隔离。

## 页面功能

- SQL 编辑器、示例、清空、⌘/Ctrl+Enter、1–64 分区以及原生入口的 Shuffle/Auto/Broadcast right 选项。
- 「查看计划」调用真正的 EXPLAIN，不提交 Worker 任务。「执行 SQL」先规划，再运行真实分布式查询；执行开始后用持久化 plan.txt 替换预览，明确标识实际计划。
- 原生入口使用注册表名 orders；PG 入口使用 p01.catalog_orders，经过真实 PG→公共计划→现有执行图，仅限固定五字段单表子集。PG 不支持的能力直接报错，无静默 fallback。
- 结果显示精确整数/DECIMAL 文本、类型、NULL、完整行数与文件大小，最多预览 100 行，可下载完整 Parquet。不承诺无排序查询的行序。
- 实际 Stage 图、任务数量与生产者依赖，Attempt 的最后状态、Worker 地址及真实 CLI/编译日志。失败信息在结果/计划与日志中可见。
- Coordinator 阶段耗时、最终有效 Stage 分区行数/存储字节。EXPLAIN 没有执行统计；失败查询也不补造成功统计。
- 本次会话的执行历史，可按状态筛选并回看计划、结果和日志。服务重启是新会话；磁盘证据保留，页面会识别会话切换，暂不导入旧会话历史。
- Worker 在线状态、RPC 槽位/运行/排队、任务线程和内存配置预算，以及本地拥有进程的 ps RSS/平均 CPU。累计完成次数、执行/拉取时间和字节来自 worker-stats。

后台每两秒采样，页面每两秒读取，采样失败会显示不可达或未知，不填模拟值。RSS 是进程实测值，配置预算不是进程硬上限；CPU 是 ps 报告的进程平均值，不是瞬时利用率。累计 Attempt 时间不是查询端到端耗时，发送字节不等于纯 Shuffle 流量。预览读取是辅助功能：即使预览失败，引擎已经发布的成功结果仍可下载，不会被改写为失败。

控制台最多同时运行两个查询进程，最多接收八条未完成请求；Worker 自身继续执行已有准入和资源预算规则。前端不实现新的调度、AQE 或执行器。

## 自有数据与已有 Worker

```sh
.deps/iceberg-tools/bin/python tools/console/server.py \
  --binary build/cspark \
  --table orders=/absolute/a.parquet --table orders=/absolute/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102 --port 18765
```

可重复注册表和文件。未指定 `--worker` 时自动创建本地 Worker；有外部 Worker 时不再创建本地节点。外部 Worker 的内存/线程配置与进程 RSS/CPU 无法从现有协议获知，页面明确显示未知，关闭控制台也不停止它们。

本地 Worker 启动参数：`--local-workers 2 --threads 4 --memory-bytes 512000000`，均为每 Worker 的任务配置总预算，固定两个槽位均分；不是修改系统物理资源。页面只查看节点配置，变更预算需重启自己启动的 Worker。为诊断开启已有任务 profile，不改变协议。

当前网页数据源只接本地 Parquet 注册；虽然底层引擎已有 Catalog/S3/HDFS 能力，网页尚未提供它们的配置或写表入口。也不提供伪装成成功引擎取消的进程终止按钮。

## 退出与文件

在启动服务的终端按 Ctrl+C，或对其打印的 PID 发送 SIGTERM。服务停止自己的 CLI 进程和本地 Worker，并保留 query.json、编译日志、执行计划、events、统计与 result.parquet。停止服务造成的查询中断不等于引擎接受的取消；使用外部 Worker 时正在执行的远端任务可能继续运行。

为清理调用方私有 PG，`tools/pg_frontend/compile.py` 增加 SIGTERM 清理和可选 `--run-dir`。控制台将私有实例放入查询目录。初始化阶段的 initdb 临时子进程也以调用方专属进程组清理；不访问或终止用户已有 PG。

## 验证

```sh
node --check tools/console/web/app.js
.deps/iceberg-tools/bin/python scripts/test_console.py \
  --binary runs/bound-plan-final-build/cspark \
  --pg-deps /Users/dekker/code/ai/cspark-p01/.deps/p01
ctest --test-dir runs/bound-plan-final-build -R '^pg_bound_plan$' --output-on-failure
```

Console 检查会新建自己的会话和随机 HTTP/Worker 端口，覆盖真实 SQL/PG、计划、结果下载、NULL/预览上限、失败、并发、历史、同源校验、外部资源未知值、外部 Worker 保留、预览故障保留成功结果、PG 初始化/启动中断后的清理。开发中曾发现 initdb 临时单用户进程的 PID 文件与普通 PG 服务不能用相同停止方式处理，已改为专属子进程组清理并覆盖实测。没有为此修改 C++ 引擎或重跑无关存储回归。

浏览器交互验收与最终范围匹配回归记录见 [控制台交付](work-items/U01-result.md)。未声称物理多机、生产安全或完整 SQL/Spark 兼容。
