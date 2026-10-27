# 19种公共类型与设计收口 main集成

日期：2026-10-26。main基线`0a0ec5c`，来源`codex/type-design`截至`ec95865`。来源已在`be8d4ff`合入该main基线，本次为无冲突快进；运行源码、构建定义和测试逐字与来源最终提交一致。合入后仅增加本集成文档及当前入口摘要，不继续新增类型。

## 内容与边界

公共类型共19种，LocalPlan最高v44。既有9种类型之外接入UUID、BLOB、微秒TIMESTAMP/TIME/TIMESTAMPTZ，以及TINYINT/UTINYINT/USMALLINT/UINTEGER/UBIGINT。窄/无符号整数在PG边界显式精确拓宽，原生来源Schema保持；当前操作和格式门禁不扩大。逻辑/物理类型、NULL、二进制、时间和剩余类型取舍统一见[类型详细设计](../design/types.md)。后续未开放类型不因进入roadmap而自动获得实施授权。

## 复用验收记录

依据[测试规则](../testing/README.md)，本次无新增运行组合、依赖变化或源码冲突，不重复已覆盖的引擎测试，不运行性能基准或原始TPC-DS99。

| 来源切片 | 原记录实际结果 | 复用范围 |
|---|---|---|
| [UUID](uuid-type.md) | 主完整69/69、独立metadata 2/2 | 当时完整制品与UUID交接，不外推为v44全量 |
| [BLOB](blob-type.md) | 相关范围7/7 | bytea参数/结果、原生存储、键操作及既有UUID邻接路径 |
| [TIMESTAMP](timestamp-type.md) | 首次6/7，修正测试SQL别名后单项1/1 | 7项最终覆盖；不改写首次运行 |
| [TIME/TIMESTAMPTZ](temporal-types.md) | 相关范围7/7 | 微秒时间/UTC与相邻TIMESTAMP路径 |
| [窄/无符号整数](integer-types.md) | 首次9/11，修正夹具后catalog_service/frontend 2/2 | 最终11项覆盖、55条真实PG查询及参数/计划/类型范围；首次运行后引擎未改 |

已核对上述提交内交付说明及测试修复范围；原始runs报告、制品指纹和实测probe不在当前checkout，未声称重新审计它们。本次复用的是来源交付记录，不将跨版本累积结果说成最终v44一次全量通过。来源明确未覆盖的新类型执行中崩溃重算、Linux、物理多机、未开放格式/算术等仍未验证。前次Hash/Range集成的6项失败没有在本次重新复验，不因本次合入被追改为通过。

## 本次集成检查

- 主目录构建通过；模块归属/include边界216文件通过。
- CTest只做注册预览，共73项；新增5个真实类型专项均有integration/frontend标签，未启用private-debug。注册预览不是测试通过。
- 公共TypeKind为19种，类型最低版本及剩余类型设计沿来源收口；源码/测试/构建与ec95865无差异。
- 本地文档链接/锚点及差异检查；当前进展更新集成状态。

[本次汇总](../../runs/type-main-integration/summary.json)、构建日志及注册快照保存在同目录。没有新引擎或性能运行结论，仅本地提交、不推送。来源worktree在开始时已不存在且未登记；确认完整合入后删除已合并分支，保留其他活跃分支/worktree和stash。
