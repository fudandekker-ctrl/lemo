# 公共带类型计划 v1（整理前历史快照）

> 本页保留各版本格式、反例与验收引用。早期“当前”“尚未”仅适用于对应基线；当前接口见[文档导航](../../README.md)。

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

2026-10-22：用户确认的最小切片已实现。公共契约为 `include/cspark/plan/bound_plan.hpp` 和 `src/plan/bound_plan.cpp`，不是 P01 实验 JSON，也不直接传递 PostgreSQL 原生 Plan。默认 `--sql` 已统一使用真实 PG 与同一 BoundPlan；显式计划用于已编译输入。

后续 C01 已增加自有/外部目录解析及动态 PG 映射，见 [Catalog 查询](../guides/tables/catalog-query.md)。公共计划编码及算子范围保持 v1；下面固定演示命令仍兼容。

后续 P04 为分组/多聚合/HAVING 引入显式 [v2 契约](aggregate-v2.md)，v1 的编码和语义保持兼容。本文下面的 v1 单 SUM 范围仍只描述 v1。

## M02 公共双来源契约 v3（当前增量）

`BoundPlan::relational` 复用已有类型化 `LogicalPlan`，支持两侧单等值 INNER JOIN、Filter、列投影，以及一个分组键或全局的 SUM/COUNT/MIN/MAX。两侧关系 ID 独立于注册表名，列按关系 ID 和稳定字段 ID 绑定。Schema 与固定快照随各关系保存；文件、对象位置、统计信息和 `empty_source` 不得写入公共计划，由 Master 按注册名解析并逐项核对，之后进入同一 DatasetGraph/Stage 编译器。Hash、BroadcastRight、Auto 策略沿用现有选择与诊断。

v3 文本以 `CSPARK_BOUND_PLAN 3` 开始，随后为 semantics、relations、每个 relation 的 ID/注册名/别名/snapshot/schema、join 表达式、可选 filter/group、projections、输出 schema 和 end。表达式递归编码 kind/type/nullability/relation_id/column_id/qualifier/name/integer/children；类型编号与 v1 相同，表达式及聚合枚举只追加。字符串使用 `std::quoted`；4 MiB、10000 项计数、累计 100000 项和 64 层表达式限制。所有公共表达式先核对来源绑定，再复用局部表达式语义校验；错误参数个数、NULL 声明、类型、未知算子或尾随内容在派发前拒绝。

PG 双表导出已接入公共 v3：`cspark_export_multi` 遍历真实 HashJoin/SeqScan/Agg，按各节点的 OUTER_VAR/INNER_VAR 槽位解析来源字段；`relational.py` 映射稳定字段 ID 和两侧固定快照。CLI 按各关系的快照分别 pin 内部 Catalog 或外部 metadata；重复来源须固定到一致的 Schema/快照。真实 PG→两个进程 Worker 的 Hash/Broadcast Join 后投影及多聚合已验证，包含双表头前进后仍读旧固定快照。v1/v2 编解码与单表语义保持兼容；Join HAVING、外连接及多个等值键仍明确拒绝。

## 职责与支持范围

```text
SQL
  → 私有 PG 17.4 analyze/rewrite/planner
  → 真实 Plan/Expr 导出（动态 cspark-pg；兼容旧 P01 JSON）
  → tools/pg_frontend/adapt.py
  → BoundPlan v1：Scan → [Filter] → Project 或 Aggregate(SUM)
  → 校验固定来源、稳定字段、类型、NULL 与能力
  → DatasetGraph v2 → 自动 Stage/Task v2 → Worker 原生 DuckDB 逻辑计划
```

公共 C++ 层不依赖 PG 指针、OID、Python 或 PG 运行环境；Python/PG 仅用于显式前端编译。公共表示包含 format_version、semantic_version、来源注册名、可选固定快照、来源 Schema 和按依赖顺序排列的节点。节点和表达式是结构化数据，公共计划不携带任意 SQL。

v1 只接受单表 Scan、可选单个 Filter、最终 Project 或一个无分组 SUM。Filter 可嵌套 AND/OR、IS NULL/IS NOT NULL，以及整数/scale=0 DECIMAL、BOOLEAN、DATE 的同语义比较；支持带类型整数、NULL 和有限 ISO 日期常量。字符串比较、字符串/布尔常量、NOT、算术投影、聚合表达式参数、多聚合、分组、Join、排序、Limit、UDF 和未知节点明确拒绝。Project 和 SUM 参数仅引用稳定来源字段。文本可投影，不在本切片引入跨引擎 collation 比较承诺。

来源支持现有 INTEGER、BIGINT、DECIMAL、BOOLEAN、VARCHAR、DATE 类型。投影保留类型；SUM 支持 INTEGER、BIGINT 与 scale=0 DECIMAL，统一返回 nullable DECIMAL(38,0)。PG 的 SUM(INTEGER) 返回 BIGINT、SUM(BIGINT) 返回无界 NUMERIC；适配器显式映射到本契约的有界结果，不声称完整 PG 语义兼容。

SUM 忽略 NULL，空输入/全 NULL 总是恰好一行 NULL。局部结果和最终合并结果都检查 `[-(10^38-1), 10^38-1]`，超界失败且不发布查询结果。局部累加器也有界，因此局部结果超界即失败，即使其他分区可能抵消。这是明确的有界状态语义。DuckDB 的底层 HUGEINT 范围比 DECIMAL(38,0) 宽；同类型 CAST 不能保证检查 38 位界限，M02 现在由原生输出批次验收检查声明精度，底层整数加法溢出也传播为失败；不再生成计算 SQL。

无分组 SUM 下，每个来源分区执行类型化局部 Aggregate，输出 nullable DECIMAL 状态；Gather 的唯一消费者执行最终有界 SUM，不再制造合成分组列。`--partitions 4` 不把全局 SUM 拆成四个结果。沿用现有调度/重试/发布与检查点；续跑依赖已保存 ExecutionPlan，不重新调用 PG 或重新读取 latest。

M02 已将公共 v1/v2 lowering 统一迁移到类型化计算图，保存为 ExecutionPlan v3。公共 BoundPlan 的 v1/v2 编码和固定读取语义仍兼容；旧 ExecutionPlan v1/v2 继续按保存的 SQL 任务契约恢复，不重新调用新 lowering。`build_bound_graph` 供固定布局规划和测试使用，随后统一调用计算图编译器；没有另造故障修复计划。

## 身份与固定读取

字段引用是来源 Schema 的稳定 field_id，不是列位置、PG Var slot 或显示名称。绑定时逐项检查来源字段 ID、名称和类型；来源允许使用保守 nullable=true，但不能把实际 nullable 字段声明为 NOT NULL。

Catalog 来源的快照包含 table_id、catalog_revision、metadata_uri、snapshot_id。执行入口按计划要求的 revision 调用 ScanPlanner.pin，再逐项核对，不能先读 latest 然后覆盖版本字段。初始无快照表允许 snapshot_id=0；已有快照不得缺失身份。计划与实际来源的 snapshot 模式不匹配也拒绝。表头前进不改变已固定查询。

C01 外部 Iceberg 来源通过显式 `--external-iceberg SOURCE` 选择只读解析。此时 `catalog_revision` 表示挂载配置版本，并非上游事务 revision；执行用不可变 metadata URI 固定读取并核对 UUID、schema、snapshot ID，不调用内部 Catalog。来源类型和挂载信息保存在 `binding.json`，裸 v1 计划不编码所有权或连接配置；必须连同 binding 保存重放证据。

本地 `--table NAME=FILE` 来源无 Catalog 快照，必须使用 snapshot=0 的模式标志（表示无 Catalog 绑定，区别于上段有绑定且 snapshot_id=0）。其文件集合由调用方注册，Coordinator 按现有执行上下文固定内容指纹，恢复核对原内容。公共计划自身不证明本地文件在编译时与执行时相同；本地模式不是 Iceberg 快照承诺。

## 版本化文本协议

使用 `encode_bound_plan` / `decode_bound_plan` / `read_bound_plan`。最大 4 MiB，最多 3 个关系节点、10000 个字段/输出、10000 个表达式，表达式深度小于 64。字符串采用 `std::quoted` 的引号和反斜杠转义；不是 JSON 字符串转义。未知版本、未知节点、负数计数、重复身份、畸形表达式、缺失/越界字段、错误类型/NULL 声明和尾随内容拒绝。

固定类型编号：0=BIGINT、1=DECIMAL、2=BOOLEAN、3=VARCHAR、4=DATE、5=INTEGER；后接 precision、scale，非 DECIMAL 两者必须为 0。未来不能通过调整 C++ 枚举顺序改变 v1 含义。节点编号从 1 连续递增，input 必须指向紧邻上游，Scan input=0。输出字段有自身 ID；表达式引用仍属于来源字段空间。v1 的 `sum` 节点就是当前唯一的 Aggregate 能力，不表示任意聚合函数注册。

示例（BIGINT id/amount，来源注册名 orders，本地模式）：

```text
CSPARK_BOUND_PLAN 1
semantics 1
source "orders"
snapshot 0
schema 2
field 1 "id" 0 0 0 1
field 2 "amount" 0 0 0 1
nodes 3
node 1 scan 0
outputs 0
node 2 filter 1
expr compare 2 0 0 0 ">" 2
expr column 0 0 0 1 "" 0
expr integer 0 0 0 0 "10" 0
outputs 0
node 3 sum 2
outputs 1
field 1 "total" 1 38 0 1
expr column 0 0 0 2 "" 0
end
```

## PG 桥接与运行

默认演示入口保留五字段 `p01.catalog_orders(id INTEGER, amount BIGINT, label TEXT, active BOOLEAN, day DATE)` 映射，ID 为 1..5；下面命令属于此兼容入口。C01 的 `--binding` 则从真实目录安装动态结构，支持非连续字段 ID；私有 PG 表保守可空，源计划保留真实约束，避免优化器删掉合法 NULL 过滤。当前生产桥接不复制行、不注入模拟统计；冻结的 P01 实验仍保留其原始模拟统计。源数据始终由 C++ 读取，不由 PG 执行整个查询。

```sh
python3 tools/pg_frontend/compile.py \
  --sql 'SELECT SUM(amount) AS total FROM p01.catalog_orders WHERE id > 10' \
  --source orders --output runs/orders.bound
```

首次校验下载并构建固定 PG 17.4；默认 `.deps/p01`，可用 `--deps PATH` 指向同机已校验私有安装。每次新建本任务的 PG data 和 Unix socket，不监听 TCP；退出时停止自身实例。计划输出旁保留 `.pg.json`，构建和 PG 日志在 runs。不能复用用户已有数据库。也可用 `adapt.py PG_JSON NEW_PLAN --source orders` 转换已有真实导出。

启动两个现有 Worker 后：

```sh
./build/cspark explain --bound-plan runs/orders.bound \
  --table orders=/absolute/a.parquet --table orders=/absolute/b.parquet
./build/cspark sql runs/orders-query --bound-plan runs/orders.bound \
  --table orders=/absolute/a.parquet --table orders=/absolute/b.parquet \
  --worker 127.0.0.1:9101 --worker 127.0.0.1:9102 --partitions 4
```

这里 Parquet 必须与上述五字段映射一致。对于两字段 id/amount 表，可以使用前一节公共计划或 C++ API，也可通过 C01 动态绑定编译；默认演示适配器不会静默补列。

Catalog 模式：编译时额外传 `--snapshot trusted-binding.json`，其中恰好包含 `table_id`、`catalog_revision`、`metadata_uri`、`snapshot_id`；这是来自受信任 Catalog 固定结果的外部绑定，不是 PG 实例 OID。执行时改用 `--catalog HOST:PORT --catalog-table orders --extensions DIR`。C++ 独立核验绑定身份、Schema 与真实 Iceberg 元信息。`--bound-plan` 与 `--sql` 互斥；双来源 v3 可指定 `--join-strategy`；拒绝时不静默退回旧绑定器。

## 验证与限制

- `bound_plan`：编码往返、版本/结构/表达式/字段/NULL 拒绝、非顺序稳定字段 ID、固定快照各字段核对及单一最终消费者。
- `bound_plan_network`：两个真实 Worker，投影/过滤/SUM 袋语义对照，空 Parquet 与显式空来源，全 NULL，大 BIGINT 精确和，底层整数溢出、跨局部结果的 DECIMAL 范围溢出，以及真实 Worker SIGKILL 后重新选择 Attempt。
- `pg_bound_plan`：真实 PG 17.4 编译、结构转换、两个 Worker 执行；双向 EXCEPT ALL；允许 NULL 的 id、日期过滤、错误版本/字段拒绝；真实五类型 Iceberg 表经独立 Catalog 提交后，计划固定旧 revision，表头更新后仍读取旧快照。
- 既有 `iceberg_scan` 增加公共计划 CLI 的历史版本验证。为上述完整链路补齐现有 Iceberg int/date 映射，未改任务/网络/检查点协议。

`pg_bound_plan` 需 `CSPARK_PG_FRONTEND_DEPS` 和 `CSPARK_S3_TEST_PYTHON`（含 DuckDB/PyIceberg/PyArrow），以及已安装 DuckDB 扩展；未注册该测试的构建不能声称验证了真实 PG 链路。最终证据见 [P02 交付](../work-items/P02-result.md)。未验证 Linux、物理多机、通用 Catalog 镜像、分布式成本规划、AQE、全量 SQL 或完整 PG/Spark 兼容。

## P07 参数常量

外部参数在 frontend Portal 内替换为已绑定常量，公共计划及后端不含参数槽位。v1/v2 的表达式追加 `boolean`（值 `t`/`f`）与 `text`（引号编码字符串，单值最多 16384 字节），NULL 保留类型。v3 关系表达式及局部计划在原枚举末尾追加 BooleanLiteral、TextLiteral，既有序号不变；布尔 integer 字段仅 0/1，文本使用 name 字段。Worker 直接创建 DuckDB BoundConstantExpression。类型和 SQL 形状不增加；旧接收端遇到未知表达式明确拒绝，部署需同步更新 frontend/master/worker。

## 后续 LocalPlan v4 能力

外层 BoundPlan v4 沿用，内嵌 LocalPlan v4 追加无键 NestedLoopJoin 与原生 Average。缺省连接谓词明确表示全部行对，非等值内连接保留原谓词并由 master 独立选择右 Broadcast 后备实现；不放宽旧 equi Join 的分布校验。DECIMAL AVG 保持源参数类型、完整组计算及可空 DOUBLE 输出。具体职责和兼容界限以[标准设计](../design/README.md)及[实际交付](../work-items/architecture-evolution.md#nested-loop-slice)为准；本文较早的 v1/v2/v3 能力表是历史范围。

## 后续 LocalPlan v5 能力

外层 BoundPlan v4 沿用，v5 内嵌片段追加外连接与左右 Anti，以及 DATE±INTEGER 天数。匹配与输出 Schema 分别校验，输出只在 NULL 扩宽侧改变可空性；固定来源不变，发布/Attempt 不进入前端计划。详见[标准设计](../design/README.md)和[实际验收](../work-items/architecture-evolution.md#outer-join-slice)。无来源 Result、表达式/关联子查询和物化共享结果不在本切片。

## 后续 LocalPlan v6 能力

外层 BoundPlan v4 不变；v6 追加 Intersect、IntersectAll、Except、ExceptAll。两个子节点须先对齐到完全相同的 Schema，输出保留该 Schema，无谓词、聚合或输出表达式。普通 DISTINCT/UNION 路径仍复用已有算子。全列 NULL-equal、重复次数及完整输入域由[标准设计](../reference/sql-semantics.md#set-operations-slice)明确；不引入第二套计划或共享 producer。

## 后续 LocalPlan v7 能力

BoundPlan v4 外层不变，v7 增加 WindowAggregate：一个 child，expressions 为分区键，aggregates 为整分区 SUM/COUNT/COUNT(*)/MIN/MAX；输出 Schema 严格保留 child 前缀，再追加结果。既有版本/节点含义不变，旧版本拒绝新节点。私有 PG winref 不能进入公共字段身份。范围与未开放 frame 见[标准设计](../reference/sql-semantics.md#whole-partition-window)。

## 后续 LocalPlan v8 能力

外层 BoundPlan v4 不变，v8 沿用 v7 布局，在 WindowAggregate 的 aggregates 中接纳既有 Average kind（数值参数、可空 DOUBLE），另接数值 Scalar(abs)。旧 v7 仍拒绝这两种新增语义，普通聚合原 Average 的版本与含义不变。参数类型/字段身份、完整输入域和外层 LIMIT 边界沿原契约，见[标准设计](../reference/sql-semantics.md#window-average)。

## 后续 LocalPlan v9 能力

BoundPlan v4 外层不变，v9 追加 WindowRank：分区 expressions、排名 sort_keys、child Schema 前缀和一个非空 BIGINT 结果；无聚合/谓词/limit，RANK 过滤用独立 Filter。v1–v8 拒绝新 kind，编码字段布局不变。排序键确定 peers，结果不承诺最终顺序，见[标准设计](../reference/sql-semantics.md#rank-window)。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，偏移/GROUPS/EXCLUDE 仍拒绝。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](../reference/sql-semantics.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。混合排名/聚合的同一 spec、NTILE/PERCENT_RANK、偏移/GROUPS/EXCLUDE 仍拒绝；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集与标量子查询的公共契约方案为待讨论，尚未实现。


## BoundPlan v5：查询内共享完整关系根

外层格式v5沿用v4来源与LocalPlan图，在最后一个relation之后、operators之前增加`shared_roots COUNT NODE_ID...`。ID即该公共图内稳定生产者身份，必须存在且唯一，最多10000个；v4携带该元数据拒绝，v4原编码不变。元数据不携带PG CteScan编号、参数槽位、文件、Task Attempt或跨查询缓存身份。每个引用仍用普通Project重映射自己的字段，不能把输出显示名当作字段身份。

master将共享根绑定到完整关系结果的Dataset/RDD，StagePlanner先产生中立Single布局输出，再让消费者的Hash/Broadcast/Gather/Narrow依赖读取它。共享根本身如有Partial/Merge聚合，边界位于最终完整Dataset之后。共享根的身份Project与完整Schema不可被优化器删除、穿透或按单个引用裁剪；共享Sort不能被某个消费者的TopK融合吞掉。多输出Operator的共享生产者在中立物化中保留完整输出；不同布局的Exchange只发布自身需要的端口，不能借额外端口重新融合生产者。

保存执行DAG与Task读写协议无需新增CTE节点或版本：拓扑、端口、选中Attempt和既有AQE决策链就是恢复契约。已有有界优化可继续优化消费者，不能因有效计划与原计划字节不同就判为错误；需要分别检查原图不变、有效决策可重放、共享生产者分区和布局未被非法重写。46d36fa时PG前端尚未生成v5，该提交只完成公共共享根到执行/恢复的链路；后续PG贯通见下一段，仍不能将v5支持表述为完整CTE/Spark能力。


PG converter现保留显式MATERIALIZED且不可变的非递归SELECT；查询局部作用域按ctelevelsup/名称找到定义，再按输出位置刷新Var和CTE/RTE签名。C++异常安全ABI追加仅适配用的SHARED_ROOT标记：一个已转换的PG子计划ID只生成一个根标记，adapter将其改成v5 shared_roots，引用扫描转换为独立Project；标记不是LocalPlan或Worker节点。默认确定性多引用/NOT MATERIALIZED继续内联并生成v4。CTE_SUBLINK的特殊内部参数只表示PG生产者身份，不作为标量值/参数绕过传递；相关SQL、类型、权限与恢复证据见[贯通记录](../work-items/architecture-evolution.md#cte-materialized-sql)。


## LocalPlan v35 空关系与零来源公共图

BoundPlan v4/v5图仅在内嵌v35时可relations=0/inputs=0；片段校验仍要求合法可达的Empty叶及非空输出Schema，不是允许任意无来源计算。PG恒假Result可引用已裁剪的子查询属性，转换只保留其类型签名；普通非空literal/VALUES业务分支仍不开放。存储/调度/错误和权限边界见[标准设计](../reference/sql-semantics.md#empty-relation-v35)，原始SourceSchema与比较标准不改变。


## LocalPlan v36 文本REPEAT

新增注册Scalar `repeat`，最低v36；两个参数为VARCHAR和有检查转换的INTEGER，结果VARCHAR、NULL严格传播。沿既有Scalar参数/结果字段编码，无新增节点或外壳字段；adapter和master生成片段均根据注册契约提升版本，旧v35拒绝。Worker原生绑定及分配前字节上限见[标准设计](../reference/sql-semantics.md#text-repeat-v36)。


## LocalPlan v37 成对回归均值

聚合enum追加RegressionAvgX=13、RegressionAvgY=14，复用双参数arguments；只接受恰好两个DOUBLE和nullable DOUBLE结果，最低v37。旧版本拒绝新kind，保存图和任务片段均保留原参数对域；master提升片段版本。普通/去重/FILTER用完整组，窗口沿已有完整/累计/移动帧；详细边界见[标准设计](../reference/sql-semantics.md#regression-means-v37)。
