# Scala 动态作用域运行时接缝

Scala 2.13.16 `scala.util.DynamicVariable` 及 `scala.util.control.ControlThrowable` 的 C++ 适配，服务于固定 Spark 4.0.1 的 listener-thread 标记。源码、版本、官方 URL 与 SHA256 见 [source-map.json](source-map.json)，版权见 [NOTICE](NOTICE) 和 [LICENSE](LICENSE)。Scala tag 的 commit 查询未成功，不声称已核 commit；固定内容以该 SHA256 为准。

OpenJDK 17u `jdk-17.0.13+11` Java 线程及 LinkedBlockingQueue 文件仅用于核对构造时继承、NEW/start/join/退出语义，没有移植 GPL 代码，也不声称 Spark 固定该 JDK 补丁版本。实现使用 C++ 标准库。

实现范围、原生适配、测试来源缺口与后续宿主安装由 [scheduler owner](../../docs/reference/spark-scheduler.md#listener-thread-context) 唯一维护。
