# 优化器框架审计与估计对照

> 历史实施与验收记录：其中主动扫描补齐来源统计的入口和专属测试已于 2026-10-29 删除。当前只读取页脚/已有元信息，缺失保持未知；已有统计消费与执行期实际统计保留。以下旧命令和数字仅对应当时制品，不能作为当前能力或运行指引。见[当前统计契约](../reference/optimizer-statistics.md)及[删除记录](remove-scan-statistics-20261029.md)。

基线 `70b03a0`。本轮执行用户确认的RBO审计及代表查询估计对照，并落实“框架认真做好，具体可插拔策略按需低成本开发”的优先级。审计结论与后续验收见[框架参考](../reference/optimizer-framework.md)。本轮交付是源码审计、可复用开发入口和实测证据；未实施后续规则执行器/候选接口重构，未增加生产规则、成本模型、动态插件ABI或改变生产默认值。本地提交，不推送。

## 来源与方法

固定Spark v4.0.1的RuleExecutor、Optimizer、CostBasedJoinReorder和AdaptiveSparkPlanExec逐项对照；具体链接集中在框架参考。本地检查规则开关/执行顺序、单步与最终校验、统计重新计算、CBO资格/单位、Dataset/RDD分布检查及AQE持久激活/恢复路径。诊断缺口不自动等于结果正确性缺陷，源码审计不替代恢复运行验收。

新增 `scripts/test_pg_resident.py --case optimizer-audit`，复用已有真实PG→adapter→Master/Worker及DuckDB oracle，`optimizer_calibration.py`仅负责开发诊断。13条固定合成SQL，对本地页脚与显式全袋分析分别explain，共26组；实际结果使用原生resident查询并与单机DuckDB完整行袋对比。为了可靠定位最终结果节点，仅在诊断explain关闭remove-identity-project，其余规则保持默认，CBO/AQE默认设置不变。两种统计模式描述同一查询结果，不宣称实际执行了两套物理策略。

入口按原始BoundPlan的唯一result输出定位节点；找不到该节点统计时明确unknown，不拿最后一个节点冒充根。当前有界文本explain仅是开发桥接，不是稳定机器API。检查exact等于实际行数、实际不超过证明上界；estimated正行数用双向倍率q-error，零/非零单独标记，不用加1掩盖零误差。报告保存二进制及来源文件摘要、SQL、模式、节点、分类、预计/实际行数和误差；保存各bound与explain，不产生新的生产观测/反馈权威。

## 实测结果

26组共 **8 exact、12 estimated、6 upper**；本组没有unknown。13条SQL的原生结果均与独立DuckDB行袋一致，所有exact及证明上界断言通过。下表是查询输出行数，不能泛化为中间节点误差分布或实际性能。

| 查询形状 | 实际行数 | 页脚模式 | 显式分析模式 | 启示 |
|---|---:|---|---|---|
| 均匀等值 | 1 | 1000 upper | 1 estimated | 精确NDV改善均匀假设 |
| 整数范围 | 17 | 18 estimated | 18 estimated | 均匀范围约1.06倍 |
| 热点键 | 900 | 91 estimated | 91 estimated | 约9.89倍，精确NDV不提供频率 |
| 稀有键 | 10 | 91 estimated | 91 estimated | 9.1倍，不能共用热点修正系数 |
| 同向相关条件AND | 10 | 9 estimated | 9 estimated | 独立性是假设，约1.11倍 |
| 相互排斥的相关条件 | 0 | 9 estimated | 9 estimated | 零/非零误差，未假装精确空 |
| 域外范围 | 0 | 0 exact | 0 exact | 范围证明不依赖NDV |
| NULL计数 | 200 | 200 exact | 200 exact | 低成本NULL信息有效 |
| 未支持LIKE | 500 | 1000 upper | 1000 upper | 安全上界，完整扫描统计也不等于谓词支持 |
| 单字段分组 | 11 | 11 exact | 11 exact | 此文件可选页脚NDV有效，不代表所有写入器都有 |
| LIMIT/OFFSET | 7 | 7 exact | 7 exact | 语义可独立建立精确输出规模 |
| 均匀等值Join | 23 | 529 upper | 23 estimated | NDV改善Join模型 |
| 带计算键的零匹配LEFT JOIN | 23 | 529 upper | 529 upper | 计算键范围未推导，保守回退而非错误精确估计 |

结果支持先把估计假设、候选拒绝原因和节点映射纳入框架。暂不据13条合成查询改默认模型、添加直方图/频繁值采集或许诺性能收益。

## 验证范围及证据

仅新增独立开发case及辅助脚本，现有默认分支/CTest注册不变，生产源码和二进制不变。最终先完成Python语法、模块边界、文档链接/锚点和diff检查、注册/标签预览，再运行新增case及完整既有pg_resident一次，覆盖共用启动/绑定/清理和默认SQL路径。不重跑未改的47项引擎/故障矩阵，也不以基线证据宣称新制品全部运行验证。无新增依赖，沿用固定DuckDB1.4.3、PG17.4和现有Python安装。

开发首次启动因新fixture的VARCHAR别名缺少AS被DuckDB拒绝，修正fixture后26组通过；原始错误单独保留，不归类产品回归失败。首次完整pg_resident失败，用时157.50秒，错误为既有浮点AVG/SUM场景的 `cluster capacity wait deadline exceeded`。Coordinator日志在此前记录两名Worker连接errno60超时并失去任务；Worker日志有已提交输出。尚未查明连接超时根因，不能简单归类环境/bootstrap故障，也不宣称框架缺陷已修复。统计、CBO、Join顺序及前三组较大SQL场景已在失败前通过。同一源码/脚本/二进制不作任何修改，对同一完整入口补验；保留两次结果，未调并发、故障强度或超时。

## 最终验证与限制

新增optimizer-audit最终运行通过：**13条查询、26组统计对照**，8 exact / 12 estimated / 6 upper，全部原生结果行袋、exact与上界检查通过。最终报告含3个来源文件摘要。生产源码与 `70b03a0` 无差异，主二进制SHA-256仍为 `caaf453701911a4128d7f1d6faa0b605ecbf7037370a2ea6018a0726a436dd18`；审计与两次完整入口验证期间源码/脚本/二进制摘要一致。模块边界、Python语法、14处新增/修改本地链接及锚点、diff检查、既有CTest注册/标签预览通过；不新增CTest注册。

**完整pg_resident两次均未通过。** 首次157.50秒为上述容量等待超时；同一制品补验41.73秒，在既有LEFT JOIN USING查询连接Coordinator时errno60超时。补验前统计、CBO、Join搜索、DISTINCT ON及排名窗口检查通过。不改并发/超时/资源策略、不作第三次盲目重试；没有足够证据将其归类环境故障，也没有修复根因。本轮不报告完整常驻集成通过，基线曾通过的47项不能替代这两次结果。

证据位于 `runs/optimizer-framework-audit/`：`calibration.json`为完整26组报告，`calibration.log`指向 `runs/pg-resident-iwiwkeu4/` 的全部BoundPlan/explain/来源及原生运行现场；`artifact.json`与`preflight.json`为制品/预检；`registration.json`、`preview.log`为注册与标签；`regression.log`、`pg-resident-recheck.log`和`results.json`分别保留两次失败及结构化结果；`first-fixture-failure.log`为首次开发fixture错误。生成数据不提交。

本轮审计及开发工具本地提交，不推送。生产框架重构仍是后续实施项；网络/调度超时另待定位，不以本次框架审计宣称修复。
