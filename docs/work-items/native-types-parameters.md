# 原生公共类型字面值与 Portal 参数

整体目标的 M1 首批，基线 `886791b`，跟踪见[整体迁移](native-planning-completion.md)。
本批只补现有公共 PG 表示的类型值与参数，不新增数据类型、不更换协议，也不切默认入口。

## 实现边界

- `native_parameter` 以现有 `owned_type` 的 PG 映射为准检查外部参数；值仍通过
  `owned_expr` 当前 Portal 私有 Const 导出，缓存验证阶段使用类型化 NULL。
- 日期、UUID、BYTEA、TIME、TIMESTAMP、TIMESTAMPTZ 复用原有规范化值转换；
  owned 原生表达式使用既有 `Cast(TextLiteral(VARCHAR), target)`，不把显示文本当作目标类型。
- DuckDB Binder 决定实际 CAST 和函数类型，Worker 继续接收原生片段；无新增 Task 能力。
- NUMERIC 必须保持公开固定 precision/scale 与稳定结果签名；不把无限精度参数或新类型作为
  本批自动开放能力。原生复用固定 NUMERIC cast 对直接外部参数的 typmod，复制导出用 Param 节点，
  不修改缓存 Query；无固定 typmod 的分数 NUMERIC 参数仍拒绝，有限整数域按DECIMAL(38,0)导出。
- 既有 DATE 范围、BYTEA 计划值长度限制、UTC 时间点规范、C collation 等边界继续保留；
  Simple/Extended、Describe、缓存重绑定及 NULL/二进制值不能随值改变类型。

## 上游与源码依据

实际固定版本为 PostgreSQL17.4、DuckDB2.0.0（沿既有依赖来源与 SHA，未升级）。
DuckDB `src/common/types/value.cpp::DefaultCastAs` 与
`src/planner/binder/expression/bind_constant_expression.cpp` 保留类型化常量并交 CAST 内核，
使用现有 Cast/VARCHAR 载体可避免另造类型编码。PG send/receive 与现有 owned Const 导出
决定文本/二进制绑定进入 Datum 后的读取；精确文件与采用差异随本批源码核对补齐。
未运行上游测试。

## 验证计划

选定 `pg_adapter`、`bound_plan`、`native_fragment`、`pg_native_query`、`module_boundaries`。
原因分别是C ABI到owned类型、codec/校验、原生跨实例CAST、PG真实text/binary/NULL/缓存交接、模块规则。
未改Stage/Exchange/Task/调度，复用既有网络恢复证据，不运行无关全仓回归。
统一 runner 已按具名列表预览；最终代码冻结后准备并运行一次该范围，失败仅补相应证据。

实际源码核对补充：

- PG17.4 `execExprInterp.c` 2534–2571：外部Param当前值、paramFetch及ptype检查；继续沿原生前端缓存/Portal分离。
- PG17.4 `numeric.c` 1280–1317、1322起：typmod与定标规则；本批不提前调用PG执行器做值cast，
  只将显式固定cast的参数导出typmod保留给原生Binder。
- PG17.4 `timestamp.c::timestamp2tm` 1901–1937：`tzp=NULL`不按session时区旋转，
  既有导出TIMESTAMPTZ再追加+00；换session时区不改变时间点。
- PG17.4 `date_send`/`time_send`/`timestamp_send`/`numeric_send`/`uuid_send`：
  测试按2000epoch、microseconds、base10000 NUMERIC及16-byte UUID构造真实binary参数，不把binary转成text绕测。
- DuckDB2 `src/function/cast/string_cast.cpp` 的DECIMAL、TIMESTAMP_TZ、BLOB、UUID casts；
  `test/sql/types/blob/test_blob_cast.test` 的逐字节`\xNN`值与empty/NULL边界，
  timestamp/decimal cast测试作为类型语义来源。本批未运行上游回归。

owned/Task codec后销毁原规划实例，在独立DuckDB实例恢复并执行14个PG类型表示的literal/NULL；
PG新增9类型联合prepared语句的16次text/binary/NULL/过滤空域绑定与3个字面值查询，
验证generic/custom缓存、结果OID、Describe稳定及UTC/Asia/Kolkata时区重绑定。
准备报告 `runs/test-runner/20261029T152821Z-889b6a56/report.json` 已通过；
最终五项报告 `runs/test-runner/20261029T152924Z-c93c3b13/report.json`，结果待收尾。

首轮5项结果：4项组件通过，PG检查在新Python oracle处理TIMESTAMPTZ时因未安装pytz失败，
报告中的异常来自oracle的Python绑定/返回转换，尚非产品差异。保持runner依赖环境不变，
oracle将时间点规范到UTC TIMESTAMP比较，真实PG TIMESTAMPTZ OID与text/binary Portal校验保持；
随后只补验PG入口，不重复已通过组件。

PG第一次补验 `runs/test-runner/20261029T153141Z-08069320/report.json` 暴露产品门禁遗漏：
普通single-source native v4不设置native_composition，固定NUMERIC参数逻辑未生效。
两处门禁改为native_query，使旧/新原生builder共同覆盖，非原生旧路径不变；
当前值仍不写缓存Query。再次仅补验PG，报告
`runs/test-runner/20261029T153347Z-79d46b56/report.json`：新增16次Portal与3条literal全部通过，
随后旧游标用例发现新增Python块覆盖共享expected变量，属于测试隔离缺陷。
将新增块预期变量独立命名，不改变引擎，再补验PG：
`runs/test-runner/20261029T153526Z-64af0878/report.json`：通过，44.98秒。
本批五项选定检查均有有效通过证据；组件结果复用首轮四项，PG使用最终代码/测试报告。
本记录与实现一并本地提交，不推送；尚未完成M1的全部表达式迁移，默认原生开关仍关闭。
