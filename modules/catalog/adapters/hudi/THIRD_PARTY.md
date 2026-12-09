# Hudi prototype dependencies

Production adapter: Apache Hudi 1.0.2 (Apache License 2.0), Apache Hadoop 3.3.6,
Apache Avro 1.11.4, Apache Parquet 1.13.1 and Kryo 4.0.2. Coordinates are explicit
in [pom.xml](pom.xml); Maven resolves their transitive dependencies. Hudi binary SHA-256
values are pinned in [artifacts.json](artifacts.json) and checked by provisioning. Full transitive
dependency locking and redistribution packaging are not implemented.

Independent test oracle: Apache Spark 3.5.7 / Scala 2.12 and Apache Hudi Spark 3.5
bundle 1.0.2, with a separate classpath in the [Hudi oracle POM](../../tests/oracle/hudi/pom.xml). Not used for normal
lemo execution. Byte Buddy 1.14.18 (Apache License 2.0) is test-only and
provides deterministic fault boundaries via the optional test Java agent.

Artifacts come from Maven Central (`https://repo.maven.apache.org/maven2`).
Preserve upstream LICENSE/NOTICE files contained in the dependency JARs when
redistributing them; this repository does not vendor the JARs.

Source reference: Apache Hudi `release-1.0.2`, commit
`2abfbc14032ccf4aeb1dea34ed3a05cb1f9f00b3`,
<https://github.com/apache/hudi/tree/release-1.0.2>.
