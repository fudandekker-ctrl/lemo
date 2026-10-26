# SQL 基础能力补齐交付证据

工作基线 main `2197639`；任务范围和未完成项见[缺口清单](../development/sql-foundations.md)。只在 macOS ARM64 单机多进程验证，不代表物理多机、Linux、性能或完整 PG/Spark 兼容。

## A：operator-extension 与 main 类型的 v45 联合验证

main `de2d981` 已合入四个 operator-extension 提交，无需再次合并。未发现需要修改生产运行代码的版本/类型兼容错误；修正 `scripts/test_pg_resident.py` 中残留的旧分支 v40 断言为 v45。

Worker 既有 writer fixture 补 DOUBLE，覆盖全部19种公共类型；新增同一6000行来源上的每类型 LAG/LEAD、NULL、跨 chunk、边界及 wire roundtrip，双向 EXCEPT ALL 检查值与重复次数。resident LAG/LEAD 新增 UUID/BLOB/TIMESTAMP/TIME/TIMESTAMPTZ 及5种窄/无符号整数的来源位置 oracle，既有动态参数、peer、Describe、ACL 和失败门禁继续保留；共100条查询检查。该批不改变公共协议或执行语义。

构建为本 worktree 独立 `build/`，只复用原仓库固定 DuckDB、PG function-acl、Python 与 metadata 依赖路径；没有覆盖旧PG安装或原仓库构建。检查测试注册6项后执行相关集合：首次4/6通过，Worker新增夹具用了被拒绝的窄转换、resident保留v40断言。修正夹具后中间补验又发现新增oracle的关键字别名未写AS；修正后Worker 1/1通过（6.40秒），resident 1/1通过（47.61秒），其余原轮次 pg_adapter/local_plan/typed_execution/typed_recovery 4项通过证据复用。不是一次6/6，也未运行全仓回归。

日志：`runs/sql-foundations/batch-a-tests.log`、`batch-a-worker-retest.log`、`batch-a-resident-retest.log`、`batch-a-worker-final.log`、`batch-a-resident-final.log`。最终resident实际制品包含100条检查，详见对应 `runs/pg-resident-*/lag-lead-acceptance.json`。模块边界218文件、Python语法和diff检查通过。

剩余：可失败 LAG/LEAD 参数、六种窗口函数、帧扩展、VALUES及系统组合仍按清单继续；本批不是总目标收尾。

## B1：PERCENT_RANK / CUME_DIST v46

公共节点与mixed ranking输出追加两种kind，结果DOUBLE NOT NULL；v46沿v45布局，旧版本拒绝新kind。GraphAdapter统一推导与实际结果类型；PG准入及窗口形状允许两种内置函数；master新造片段保留版本；Worker直接绑定原生排名，无SQL执行回退。原恢复比较器已逐字段比较节点kind及ranking向量，不新增平行状态。

固定源码：PG17.4 `utils/adt/windowfuncs.c::window_percent_rank/window_cume_dist`，DuckDB1.4.3 `function/window/window_rank_function.cpp`；分区/peer/单行定义与既有排名完整输入契约一致。新节点不携带NTILE参数或帧敏感取值语义。

构建、模块边界、Python语法与diff通过；预览后执行 `pg_fractional_ranking/pg_adapter/local_plan` 3/3（31.32秒），其中resident29条查询含NULL/重复peer/ASC/DESC/多键/分区、无关帧、空/单行、混合SUM/LAG、子查询过滤与TopK。Worker新增6000行跨chunk同spec聚合/分数排名及wire roundtrip，整项1/1（6.93秒）。`test_typed_recovery.py --case fractional`三种保存DAG恢复通过：选中输出、Worker重启后lineage重算、原预算；生产cspark resume与双向EXCEPT ALL比较。不重复无关系统回归，最终总任务验收另按影响选择。

证据：`runs/sql-foundations/batch-b-focused.log`、`batch-b-worker.log`、`batch-b-recovery.log`，对应 `runs/pg-resident-*/fractional-ranking-acceptance.json` 与 `runs/typed-recovery-_k9ywkyg/`。该批没有证明NTILE、FIRST/LAST/NTH或新帧完成。
