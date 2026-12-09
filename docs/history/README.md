# 仍有解释价值的历史资料

这里仅保留能解释现行约束或验证边界的历史事实，不保留阶段计划、累计进度和重复交付快照。已删除内容可由 Git 追溯；文档整理不删除运行现场、依赖安装或部署数据。

| 资料 | 保留理由 |
|---|---|
| [Linux ARM64 早期验证](linux-validation.md) | 明确旧 VM/工具链证据不能替代当前平台验收；保留代理继承造成环境失败的经验 |
| [真实单机 HDFS](real-hdfs-validation.md) | 区分真实服务互操作、新查询恢复与同查询自动恢复，保留观测前提 |
| [固定 MinIO 条件删除反例](real-s3-validation.md) | 解释读写通过仍不具备安全回收资格，以及默认禁止删除的原因 |

TPC-DS 固定基线和正式归档从 [Nightly 历史索引](../testing/nightly-history/README.md)查阅。单轮 lemo 基线的历史 Spark 与 oracle 来源见[基线来源及摘要](../testing/baselines/round-01/baseline-provenance.json)。

当前操作见[使用手册](../guides/README.md)，测试准备与证据规则见[测试文档](../testing/README.md)。历史中的通过、失败只属于其固定环境，不定义当前能力；本地忽略的运行目录不保证仍可访问。
