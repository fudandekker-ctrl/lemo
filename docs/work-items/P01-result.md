# P01 实现结果

状态：真实 PG planner 最小切片已实现；实验回归记录见下方。仅修改 `experiments/pg_frontend/**` 和本文，没有接入生产 `compile_sql`、公共 BoundPlan 或根 CMake。

## 基线、依赖与接入机制

- 基线：`8748eafdd600dc00feb2bb61187c646e17d56fec`（handoff-v1），分支 `codex/p01`，独立 worktree `/Users/dekker/code/ai/cspark-p01`，无 push。
- PostgreSQL **17.4** 官方源码：`https://ftp.postgresql.org/pub/source/v17.4/postgresql-17.4.tar.bz2`；SHA-256 `c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7`，与官方同目录 `.sha256` 一致。独立 `.deps/p01`，未使用系统 PG 或现有数据库。
- 本机：macOS ARM64，Apple Clang 14.0.3，Python 3.10。源码配置 `--without-icu --without-readline --without-zlib`，PGXS 编译独立 C 扩展；PG 头文件/二进制均来自该安装。
- 调用链：`cspark_export(text) → pg_parse_query → pg_analyze_and_rewrite_fixedparams → pg_plan_query → PlannedStmt / Plan / Expr 遍历 → 自有 JSON`。EXPLAIN JSON 仅作为旁证，不参与转换；没有 SQL 文本二次解析或 EXPLAIN 字符串反解。

## 已实现边界

`fixtures/catalog.json` 是独立 Catalog 的**模拟输入**：`orders-fixture / revision 7` 映射到私有 PG `p01.catalog_orders`；定义稳定 field_id、名称、类型、NULL 属性以及三行样例。驱动从夹具创建表/数据并 ANALYZE，实际统计为三行/一个数据页。没有连接生产 Catalog，不证明并发 Schema/快照一致性。

支持单表扫描、过滤、投影和无分组 SUM。输出格式 `cspark-p01 / version 1` 是实验私有格式，包含表 ID/revision、带类型输出、稳定字段引用、过滤表达式以及 NULL 语义；不导出 PG 指针、实例 OID 或计划内存结构。为保留过滤依赖列，scan 保守保留全部五列，尚未实现精确列裁剪。

PG 的聚合参数可能引用 child slot 而非原表列；导出通过子计划 targetlist 将 OUTER_VAR 解析回字段身份。`sum(amount), sum(id)` 专门覆盖 child slot `[1,2]` 对应字段 `[2,1]` 的重排，避免误把 slot 当 field_id。

INTEGER SUM 输出 BIGINT；BIGINT SUM 输出 PG 无界精确 NUMERIC。输出 nullable 统一为保守 true。SUM 忽略 NULL，空输入/全 NULL 返回 NULL；驱动另以真实 PG 查询核实。**尚未证明 NUMERIC 与 DuckDB DECIMAL 的精度、溢出或舍入等价，不执行导出计划。**

绑定表达式在 planner 常量折叠前检查；`lower('ABC')` 等不支持函数即使可折叠也拒绝。操作符与 SUM 限定 pg_catalog；未知类型/节点、其他聚合、混合非 SUM 聚合输出、Join、CTE、GROUP BY、SORT/LIMIT 等拒绝。强制使用索引路径的样例实际进入 planner，并因残留未知计划节点拒绝。

## 复现与验证

从仓库根一条命令完成下载校验/构建、扩展编译、初始化、启动、导出、校验和停止：

```sh
python3 experiments/pg_frontend/run.py
```

每次使用全新 runs 子目录和私有 Unix socket，不监听 TCP。`finally` 只检查本次新建 data 目录的 postmaster.pid，覆盖启动部分成功后异常的清理；结果记录 stopped 状态，保留日志，不删除其他实例。重复调用生成新的数据库；已有 --run-dir/data 会拒绝复用。

纯 fixture 验证独立于 PG：

```sh
python3 experiments/pg_frontend/validate.py experiments/pg_frontend/fixtures/filter_plan.json
```

最终范围回归由两次全新数据库调用组成，用来覆盖任务要求的重复运行；每个通过样例内部另编译两次比较稳定导出。通过/拒绝的逐项结果、实际 PG 版本、Catalog 输入、统计、停止状态写入每次 `result.json`；每个通过样例保留自有计划 JSON 和独立 EXPLAIN JSON。

最终验证 **通过**（2026-10-22）：

| 范围 | 结果 |
|---|---|
| `runs/p01/final-a/result.json` | 7 个真实 PG 正例、12 个预期拒绝、7 个校验器负例；repeat_equal=true，stopped=true |
| `runs/p01/final-b/result.json` | 全新数据库重复上述结果，全部通过，repeat_equal=true，stopped=true |
| 独立纯 fixture 验证 | 1 个 fixture 通过，7 个畸形计划拒绝 |
| 扩展构建 | PGXS 编译/链接无警告 |

机器可读交付摘要：`experiments/pg_frontend/validation-summary.json`，含实际 PG 构建版本、两次结果计数与被测源码 SHA-256。完整运行数据/日志保留在本 worktree 的上述 runs 目录，未纳入 Git。最终实验不依赖根 CTest；根集成回归由集成人负责。

开发过程出现过一个扩展源码编译错误（SeqScan 的 scanrelid 应从内嵌 Scan 访问），已修复；另发现 PG 会按成本重排两个 AND 条件，已将导出 fixture 更新为真实计划的顺序。这些属于实现/fixture 修正，不是 bootstrap 故障。PG 源码下载、校验、配置、构建和安装成功；构建日志中的主机 locale fallback 提示未造成失败。

## 未验证与下一步接口提案

- 当前使用 **PG 单机成本和 ANALYZE 统计**，没有分布式属性、网络成本、候选连接顺序、Exchange、局部/最终聚合或 AQE。三表 Join/成本注入留给后续实验。
- 不运行分布式执行，不做 DuckDB 结果对照，不声明 Spark/PG 全兼容。Linux、物理多机以及生产 PG 运行维护未验证。
- 类型/表达式白名单仅覆盖本实验；NUMERIC、溢出、Collation、函数身份/版本需要进入公共语义契约。生产接入应明确 stable field_id 与 child-slot 的区别，以及 NULL/空输入语义。
- 建议先确认公共带类型关系树、Catalog 固定 revision/snapshot 映射和能力拒绝规则，再接生产入口；当前 JSON 不应直接晋升公共 BoundPlan。
