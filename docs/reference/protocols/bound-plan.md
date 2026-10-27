# BoundPlan 公共关系计划

BoundPlan 是 frontend/adapter 与 C++ master 的 owned 计划契约。源码为 [bound_plan.hpp](../../../include/cspark/plan/bound_plan.hpp)、[基础 codec](../../../src/plan/bound_plan.cpp)、[关系 codec](../../../src/plan/bound_relational.cpp)和[图 codec](../../../src/plan/bound_graph.cpp)。SQL 支持范围由[能力矩阵](../../development/capabilities.md)维护。

## 当前格式与交接

普通 PG 关系图使用 BoundPlan v4；显式查询内共享根使用 v5。内嵌 LocalPlan 的版本独立于 BoundPlan 外层版本，不得将 BoundPlan v5 与 LocalPlan v5 混为一谈。生产编译通过 resident PG，不逐查询启动 Python/私有 PG。

| 内容 | 契约 |
|---|---|
| 关系来源 | 注册名、独立关系身份、Schema 与固定读取引用；同一来源可多次出现 |
| 字段 | 稳定 field ID、类型、可空性；表达式按直接子节点序号和字段 ID 绑定 |
| 关系图 | owned 类型化节点、输出 Schema、关系根；v5 另有查询内共享根元数据 |
| 参数 | PG 在 Portal 私有执行描述中绑定为类型化常量，不改共享缓存计划 |
| 不携带内容 | PG OID/指针、DuckDB 内存对象、Worker 地址、Attempt 或物理文件定位 |

PG 的展示标签可重复；内部 Schema 和字段身份保持唯一，不能按显示名称猜测绑定。权限元数据由 PG Portal ABI 管理，不作为通用后端函数注册。

## v4/v5 编码结构

源码核对：2026-10-27，工作树运行源码基线 `c01c4db`；本节是源码核对，没有新增运行验收。[图 codec](../../../src/plan/bound_graph.cpp)按下列顺序读写。下图为字段结构示意，省略重复项，不是可直接执行的计划文件：

```text
CSPARK_BOUND_PLAN 4 或 5
semantics 1
relations N
relation ID "注册名" "别名"
snapshot 0，或 snapshot 1 "table_id" revision "metadata_uri" snapshot_id
schema F
field ID "名称" type_kind precision scale nullable
...其余来源...
shared_roots R ROOT_ID ...     # 仅外层 v5 有此行，位于全部来源之后
operators "完整的 CSPARK_LOCAL_PLAN 文本"
end
```

`operators` 是一个整体引号字符串，内部使用[LocalPlan 编码](task.md#localplan-编码与版本字段)；不能直接嵌入未转义的多行文本或按 JSON 转义解析。v4 不编码 `shared_roots`，v5 由该列表标记关系图中已有节点，不能另附第二套算子图。

图解码上限为 4 MiB 且拒绝 NUL；最多 128 个来源，每来源 Schema 最多 10000 字段，共享根最多 10000 个。来源数必须与 LocalPlan 输入端口数相同、对应 ID/Schema 完全匹配，公共图恰有一个输出；零来源要求内嵌 LocalPlan 至少 v35。来源 ID 为唯一正数，注册名非空且名称/别名各不超过 256 字节；共享根 ID 不重复且必须存在。字段类型及 nullable 继续经过公共语义校验，这些防护上限不是容量保证。

公共来源拒绝文件、对象 URI、统计、行组和物理空源标志；它们由 master 固定解析。外层 v5 不降低内层最低版本，旧接收端未知版本应拒绝，不能通过复制生产者降级共享计划。

## 身份与固定读取

Catalog 来源按保存的 table ID、revision、metadata URI 和 snapshot 核对，Schema 中字段身份、类型和可空性必须兼容。不能先读取 latest 再覆盖为旧版本。固定读取上下文由 frontend 每次实际执行刷新，同一次执行的 retry/resume 不更换来源。

本地文件来源不等于 Catalog 快照。物理文件及内容指纹由执行上下文固定；公共 BoundPlan 自身不证明编译时与执行时文件内容相同。外部目录的挂载配置版本不是上游事务 revision；重放还需要来源绑定配置。详见[元信息设计](../../design/metadata.md)。

## 校验和版本兼容

文本前缀为 `CSPARK_BOUND_PLAN VERSION`，字符串使用 C++ `std::quoted`，不是 JSON。解码入口拒绝未知版本、畸形结构、尾随内容、错误字段身份、类型/NULL 声明和超出预算的图。具体计数与大小上限由对应版本 codec 校验，不把 v1 的节点上限套到 v4/v5 关系图。

| 外层版本 | 保留意义 |
|---|---|
| v1 | 显式单来源旧投影/过滤/单 SUM 契约 |
| v2 | 保留单来源分组、多聚合与 HAVING 格式，字段见[兼容读取](#v1v3-兼容读取) |
| v3 | 旧类型化关系描述，独立关系和字段身份 |
| v4 | 类型化组合关系图，正常 frontend 输出 |
| v5 | 在 v4 语义上保存显式共享根，单生产者与独立消费者映射 |

旧格式继续按原定义读取；不通过扩展旧枚举含义静默重解释保存计划。逐版本文本示例和原验收保留在[历史协议快照](../../history/bound-plan-snapshot-2026-10-27.md)。旧快照中的 SQL 拒绝项不定义当前入口能力。

## v1–v3 兼容读取

兼容 reader 仍属当前接口；它们的限制只约束相应保存格式，不约束普通 v4/v5 SQL 入口。当前字段依据[基础 codec](../../../src/plan/bound_plan.cpp)和[v3 codec](../../../src/plan/bound_relational.cpp)：

| 格式 | 字段顺序与版本约束 |
|---|---|
| v1/v2 公共头 | `CSPARK_BOUND_PLAN VERSION` → `semantics 1` → `source` → `snapshot` → `schema/field` → `nodes` → 各节点 → `end`；最多 3 个节点、单来源，输入必须符合该线性形状 |
| v1 节点 | `node ID kind input`，Filter 后有 predicate，随后 `outputs` 及结果 field/expr；根为 Project 或单个 SUM，参数是来源列 |
| v2 聚合根 | `node ... aggregate ...` 后依次 `group 0/1`、可选 group field/expr、`aggregates N`、每项 `aggregate FUNCTION`/结果 field/`argument 0/1`/可选 expr、`having 0/1`/可选 expr，最后 `outputs`；旧函数枚举为 sum/count/count_star/min/max，最多一个直接组键 |
| v3 | `CSPARK_BOUND_PLAN 3` → `semantics 1` → `relations 2` → 两个 relation/snapshot/schema → `join` → `filter 0/1` → `group 0/1` → `projections` → 输出 Schema → `end`；必须有双来源 Join |

v1/v2 的 `field` 行为 `ID "name" kind precision scale nullable`，递归表达式由 `expr` 标签、表达式 kind、公共类型、可空性及该 kind 的载荷组成；v3 使用自身递归关系表达式布局，不能用 v1 字段顺序解析。表达式的数值与字段身份检查继续由对应 reader/validator 执行。旧 SUM 采用有界 DECIMAL(38,0)，旧聚合的错误和 NULL 约束不能因新 SQL 能力增加而静默改变。

需要操作现有制品时，使用 `decode_bound_plan`/`encode_bound_plan` 等公共接口，不手工将版本号改大或把新节点塞进旧格式。历史文本样例可用于对照，实施兼容修改时以上述现行 codec 与验证器为准。

## 共享根与空关系

共享根保留完整生产者字段和求值域；独立引用通过 Project 映射字段身份，外层消费过滤或 LIMIT 不裁掉生产者错误。v5 共享根沿既有 Dataset/RDD/Stage 和恢复链路，不建立第二套调度权威。

有 Schema 的 Empty 叶可形成零来源图，合法 Task 可以零输入；不能制造来源文件或一行 NULL 替代零行。一般非空 literal/VALUES 仍需独立能力。语义见[关系语义参考](../sql-semantics.md)。

## 开发与验证入口

扩展路径见[算子开发指南](../../development/extending-operators.md)，测试选择见[验证规则](../../testing/README.md)。真实 PG/Worker、类型、权限、NULL/空输入和保存计划恢复的历史证据见[工作项](../../work-items/README.md)，不从 codec 往返推断完整 SQL 支持。
