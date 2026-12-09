# Dropwizard Metrics 固定来源

Spark 4.0.1 根 pom.xml 固定 Metrics 4.2.30。事件总线所需原生指标依赖按该版本移植；固定提交为 `b1eefab928c6e783320780ae457e3438285b1d91`，tag `v4.2.30` 经官方仓库引用解引用核对。实际采用的源文件、对应测试及许可证摘要见[source-map.json](source-map.json)，[LICENSE](LICENSE)为固定提交原文。这里不引入JVM或Java库运行时。

机制、当前消费者、必要后继与验证只维护在[调度参考](../../docs/reference/spark-scheduler.md#listener-metrics-foundation)，本目录仅保留第三方来源与许可，不建立进度或待办台账。
