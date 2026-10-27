# 首片五项既有失败修复

日期：2026-10-27。工作区：`codex/main-work-20261027`，Git 基线 `6f51e4a2457bb2d30997e174967000b319d9f531`，保留未提交的 RBO 首片改动。授权范围为修复[首片记录](rbo-first-slice.md)中的五个失败测试；不删除原失败证据，不把首片18/23追改成全绿。

## 根因与改动

| 测试 | 根因与修复 |
|---|---|
| pg_resident、pg_lag_lead | 来源无关 Empty 已有单分区保证，Gather 要求可被 Narrow 满足；执行图校验仍只接受 Gather 标签，导致空侧 FULL JOIN、空输入 LAG 被拒绝。保存图现在逐端口证明一个消费者 Task 读完同一生产端口全部块；普通单文件仍不能证明完整域。 |
| pg_resident_integer_types | 等值自连接的两个消费者可引用同一 Hash Exchange，旧断言固定要求两个生产 Exchange。改为严格要求一个正确键/桶数的生产 Exchange、三个桶任务各有两个消费端口；同一错误断言在 temporal/timestamp/blob/uuid 的调用处一起统一。 |
| typed_execution | diamond 的 Filter 保留上游 Hash 属性，后继 Hash 要求变成 Narrow，执行图融合为两Stage；旧测试固定要求三个Exchange、四Stage。新断言核对一个共享Exchange和两个Narrow输入；关闭hash-satisfaction的对照仍要求四Stage。保留结果行袋、双读多重性、保存图、共享生产者输出丢失、恰好一次修复和发布核验。 |
| typed_recovery | 固定期待diamond/shared等旧图形的生产者数量。改为从已保存图提取全部非结果Stage的Task身份，与SIGKILL前的attempt-0选择记录逐一精确比较；保留源图不重编译、Worker重启、丢失回复、重算、共享输出只修复一次、原预算和禁止Master镜像的断言。 |

生产源码修改 `src/plan/typed_execution.cpp` 的完整域证明，以及 `compute_graph.cpp` 已有的单分区计算边界保留条件；不修改分布选择、Worker、调度或恢复状态机，不改公共wire版本。完整域读取校验的唯一接口说明见[执行计划参考](../reference/protocols/execution-plan.md#分布聚合与输出)。

## 聚焦验证

- 新增 bound_plan 反例：空输入LAG的Narrow、FULL JOIN混合Gather/Narrow；漏读多任务生产者、复制消费者、用普通文件伪装完整域均拒绝。
- pg_lag_lead、pg_resident_integer_types 聚焦2/2通过；共享Hash测试辅助函数的重复Exchange、缺少一侧消费端口、错误键反例通过。
- `typed_execution_test --fixed-layout-only` 通过共享Exchange/diamond结果、持久图和损失修复；该选项只提供开发期聚焦入口，不改变CTest注册集合，正常typed_execution仍执行该场景。
- `test_typed_recovery.py` 默认28场景聚焦通过，原SIGKILL/Worker重启/预算和失败注入保持。
- 开发中漏读反例最初复制了Global Empty生产任务，先被全局单任务校验拒绝；改为合法的分区生产者，明确命中匹配算子的完整覆盖拒绝。

聚焦日志在 `runs/existing-five-fixes/focused-{pg,diamond,recovery}.log`。这不是最终组合制品完整验收。

首次28项运行27/28通过（366.48秒）；原先五项首个失败均已越过，pg_resident推进到原始Q49后发现：Gather被满足后，单分区匹配计算失去了StagePlanner原来通过Gather依赖识别的独立边界，向多任务Union融合时被完整域校验拒绝。沿已有物化逻辑保留单分区Keyed计算边界，并新增重复消费单分区窗口的Union反例。保留 `before-single-domain-boundary.log` 和对应制品摘要；这一运行不是后续修订制品验收。

边界修订后 bound_plan 及 `test_pg_resident.py --case rank-window` 聚焦通过，含原始非空Q49的9行结果、排名间隙、NULL/方向、多窗口及嵌套/LIMIT；日志为 `focused-rank-window.log`。

## 最终验证选择与环境

沿用本worktree独立Debug构建、固定DuckDB1.4.3/PG17.4、原有依赖链接和测试Python，不重建或清理共享安装。完成代码/文档/构建、模块边界、Python语法和注册/标签检查后，对最终制品运行一次所选范围。

原23项范围全部保留，追加四个同一自连接测试辅助函数调用场景 pg_resident_temporal、pg_resident_timestamp、pg_resident_blob、pg_resident_uuid，以及 task_protocol，共28项。覆盖普通/保存计划校验、前端类型/窗口/连接、物理属性/复用、原生Worker执行、共享输出修复与恢复。另对同一恢复矩阵运行一次`--aqe off`，验证关闭自适应时同一保存图身份检查。

不修改无关Catalog/TM、Hudi、S3/HDFS读写及依赖，不运行这些独立系统集成或TPC-DS性能批次；范围验收不代表全仓库或多机/生产验证。

## 最终结果

最终构建通过；固定修订制品的28项范围回归 **28/28通过**，488.10秒，包括原先五项失败的完整测试。没有放宽原超时、修改注册集合、减少SQL/数据规模或故障强度。该制品运行期间二进制、生产源码和测试脚本摘要保持一致；未对同一通过制品重复运行已覆盖的quick集合。

默认AQE恢复矩阵在该次CTest中执行，28场景通过；随后同一制品的 `test_typed_recovery.py --aqe off` 也28场景通过。两份原始 `recovery-acceptance.json` 的位置、场景数和摘要记录在 `runs/existing-five-fixes/recovery-matrices.json`。

`build/cspark` SHA-256：`0e129235dae414c1f1ee6d49a37f3d645d084c870e93a3a97c9aefeb340d39dc`。完整代码/测试/二进制摘要在 `artifact.json`；注册、标签和选择在 `registration.json` / `selection.json`；回归结果在 `regression.log` / `results.json`，构建为 `build.log`，关闭AQE恢复日志为 `aqe-off-recovery.log`。以上文件均位于本worktree的 `runs/existing-five-fixes/`，生成数据不提交。

模块边界、Python语法、测试辅助函数错误检测、修改内容/新本地链接锚点及diff检查通过。原RBO改动保留，本轮仅本地提交、不推送；本机回环范围验收不代表main集成、全仓库、多机容量或性能验证。
