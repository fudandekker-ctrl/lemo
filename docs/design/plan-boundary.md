# 前后端计划边界草案

文档效力：以[已确认架构原则](decisions.md)为准。本文的具体字段、机制和实验方案为实施参考，可在任务内细化；跨模块契约在消费方依赖前确认。

状态：广泛目标仍为 D01/D02 讨论草案。用户随后确认的单表最小切片已落地为 [公共计划 v1](../bound-plan.md)：Scan/Filter/Project/单项无分组 SUM、固定来源、类型/NULL/溢出校验。仅该子集的字段与编码已落实；以下 Join、排序、分布属性与计划版本切换等仍未实现。

## 关系表示：表达要计算什么

每个节点具有 node ID、子节点、输出列 ID/类型/nullable、绑定表达式及语义版本。列引用用输入节点和稳定列身份，不依赖 s/l/r 等 DuckDB 别名。输出列名仅用于展示/返回；同名列不等于同一列。

| 节点 | 必须明确的内容 |
|---|---|
| Scan | 固定表/快照引用、字段映射、扫描能力；不直接携带凭据 |
| Filter | BOOLEAN 条件、NULL 处理；不得跨不安全函数/语义边界下推 |
| Project | 表达式与输出身份映射 |
| Join | 两个输入、连接类型、条件；起步仅已有语义范围的 Inner Join |
| Aggregate | 分组表达式列表、聚合函数/参数、结果类型；物理拆分需单独状态契约 |
| Sort | 键、方向、NULL 顺序、排序规则与全局要求 |
| Limit | count/offset 与所依赖排序；无排序不擅自保证稳定行序 |

这是目标能力，不表示所有节点现在可执行。不支持的组合在能力验证阶段拒绝。禁止只保留一条全局 SQL 字符串让调度器猜测依赖。

## 物理表示：表达怎样分布式计算

物理节点引用逻辑来源和输出结构，带 required/provided 分布与排序属性。分布候选包括 Single、Hash(keys, hash_semantics, partitions)、Broadcast 和 Unknown；排序属性独立定义，局部有序不能冒充全局有序。各 Exchange 独立描述布局，不复用一个全查询 partition_count 作为完整契约。

Exchange 描述逻辑生产者/消费者、分布变换、输出 Schema 和物化边界。片段表达边界内可由单节点完成的运算；DuckDB 适配层生成局部 SQL。具体任务数量和输入分片由阶段化确定，Worker 选择和 Attempt 则由调度器决定。

计划信封建议包含 format/semantic/capability 版本、query ID、plan revision、父版本、快照集合、root、结果契约和策略解释。编码方案由 D02 决定，禁止直接序列化 PG 指针/OID 或 C++ 对象内存。

## 三个贯穿例子

### 扫描过滤

`SELECT order_id FROM orders WHERE amount > 10`：关系树为 Project(Filter(Scan))。Scan 输出至少包含 order_id 与 amount；过滤后才移除 amount。物理上可形成一个局部片段，结果无需全局顺序，不应人为添加 Hash Exchange。

### 分组聚合

`SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id`：关系树为 Aggregate(Scan)。物理上为局部聚合 → Hash Exchange(customer_id) → 最终聚合。局部状态类型、最终类型及空输入规则显式声明；不能仅用输出列名猜测状态合并。

### 三表连接

`SELECT o.order_id, p.name FROM orders o JOIN customers c ON o.customer_id=c.id JOIN products p ON o.product_id=p.id WHERE c.region='华东'`。

关系树可表示两个 Join 与客户侧 Filter。全局规划比较合法连接顺序和数据移动：小客户结果可以广播，产品侧可能广播或按键 Shuffle。每个 Join 的输入分布必须相容；第一次按 customer_id 分区不代表第二次按 product_id 已满足分布要求。

运行时 AQE 只能在满足物化与未提交边界时修改后续策略；没有边界不能假定任意时刻都能重新决定整个查询。这个例子是设计验收输入，当前双表限定尚不能执行它。

## 检查、错误与恢复

编译出口检查列引用、类型/函数、快照、能力与分布属性；阶段化检查 DAG 无环、边 Schema 相容、聚合状态合法；Worker 再核验能力和输出。任何检查失败都不能生成成功结果。

未知版本必须拒绝，不能按旧默认值解释。外部 Catalog 更新不会改变已导出的快照；能力变化需派发前再检查。计划恢复必须引用原始语义/快照与有效版本；跨前端实现只承诺契约明确支持的兼容性。

具体 AQE 切换状态机、已物化输出跨版本复用、检查点升级由 D02 后续设计，当前文本不能替代这三个协议。

## 迁移与验收

先在独立 fixture 中验证可组合节点及往返，不替换旧计划格式。随后将已有扫描/聚合/双表 Join 逐项映射到新表示，生成现有执行图进行结果对照，再扩展三表和多聚合。接口提交先合并，消费方分支按同一版本接入。

验收需同时包含正例和非法边/类型/分区/版本的负例，及 NULL、重复行、空输入、精确小数。计划描述正确不等于结果正确；SQL、协议、恢复和网络用例分别提供证据。
