# 统计信息清单、低成本采集及未知回退

> 历史实施与验收记录：其中主动扫描补齐来源统计的入口和专属测试已于 2026-10-29 删除。当前只读取页脚/已有元信息，缺失保持未知；已有统计消费与执行期实际统计保留。以下旧命令和数字仅对应当时制品，不能作为当前能力或运行指引。见[当前统计契约](../reference/optimizer-statistics.md)及[删除记录](remove-scan-statistics-20261029.md)。

基线 `6686445`，用户授权仅完善RBO/CBO/AQE统计基础，本地提交、不推送。三部分契约见[统计信息策略](../reference/optimizer-statistics.md)，不新增远程采集、自动全扫描、持久化、直方图或成本搜索算法。

本轮增加独立rows/bytes可用性及逐指标来源/未知原因；默认从本地Parquet页脚读取有预算的NULL/包含范围及可证明简单NDV，保留显式全袋扫描入口。缺失变长宽度保持逻辑字节未知，范围/NULL证明不再强依赖其他无关指标，部分AND保留上界，CBO不比较仅有上界的点成本。扫描及旧广播入口避免把未知占位0当事实。

开发验证包含bound_plan的组合缺失、独立基础计数、部分AND/OR、未知宽度、外连接零匹配和合并/预算反例；resident statistics-contract以带/不带统计的真实Parquet对照默认页脚与显式分析及原生查询结果。首次开发断言暴露PG跨类型比较有显式CAST，受支持的直接同类型比较用显式BIGINT字面量验证；没有扩展CAST估计范围或削弱未知回退。

最终验收计划：所有消费者构建及模块边界、Python语法、文档链接/diff检查后，预览注册/标签，运行前轮43项影响范围并加内部表及resident catalog相关来源路径；同制品另跑AQE off恢复矩阵。范围包含规划、前端、Worker真实执行、默认Iceberg扫描及全部master恢复；不改Catalog服务/Hudi/S3/HDFS特有契约，不重复这些独立存储系统批次，不宣称全仓或性能收益。原始证据保留于 `runs/statistics-information-policy/`，生成数据不提交。

首次范围检查在pg_resident的原有Join搜索断言失败：新增NDV上界门禁过严，阻断中间关系继续估计。保留已完成日志并主动停止尚未完成的批次；修正为允许有界NDV参与明确标estimated的均匀Join模型，仍拒绝上界行数/NULL计数当作点人口比例。最终修订重新构建并聚焦检查后再运行完整选定范围，首次未完成批次不当作通过证据。

## 最终结果

最终修订全部消费者构建、模块边界（224个源码/头文件）、Python语法、修改/新增文档链接及锚点、diff检查通过。最终选定范围 **47/47通过**，557.72秒。默认AQE恢复矩阵随CTest **31/31**；同一制品AQE off恢复矩阵 **31/31**，均保留CBO选择、进程故障、Worker丢失重算和预算围栏。源代码/测试/脚本及主要二进制共346个摘要在最终回归与补充矩阵间一致。

首轮被停止的范围检查保留于 `first-interrupted-regression.log`，不能视作一次完整通过；其中pg_resident的Join搜索断言在最终修订中通过，最终完整pg_resident为149.87秒。开发同类型比较修订及首次错误日志也单独保留。默认统计信息完整/缺失和显式分析的真实Parquet聚焦检查通过；修订后的optimizer-next和bound_plan聚焦通过，最终47项再次覆盖这些行为。

证据：`registration.json`、`selection.json`、`preview.log`记录注册/标签/47项选择；`artifact.json`与`first-artifact.json`区分制品；`regression.log`、`results.json`记录最终结果；`recovery-matrices.json`指向两份31场景原始报告，`aqe-off-recovery.log`为关闭日志；`focused-*`保留开发路径证据。均位于 `runs/statistics-information-policy/`，生成数据不提交。主二进制SHA-256为 `caaf453701911a4128d7f1d6faa0b605ecbf7037370a2ea6018a0726a436dd18`。

本轮本地提交、不推送。未验证完整仓库、真实多机性能或统计误差分布；不宣称完整CBO/AQE或稳定提速。
