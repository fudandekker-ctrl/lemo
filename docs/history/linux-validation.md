# Linux ARM64 早期验证的适用边界

保留原因：说明早期跨系统证据的环境和限制，以及代理继承造成的环境故障；不作为现行构建教程。

2026-10-22 在同一物理主机上的独立 Colima VM，使用 Ubuntu 24.04 ARM64、Linux 6.8、glibc 2.39、GCC 13.3、CMake 3.28.3、DuckDB 1.4.3 与当时的 PG parser 路径。19 个旧 CTest 首轮 17 个通过；清除子进程继承的不可达宿主机 HTTP 代理后，失败的 HDFS/S3 两项复验通过，没有修改引擎断言。不能改写为一次全绿。

该证据不覆盖当前 DuckDB 2.0.0、gRPC、NativeQuery 和独立 C++23 metadata 制品，也不证明 Linux AMD64、物理多机、HA、真实 AWS、认证或生产容量。VM 与宿主机在同一物理机，不计作物理多机性能证明。

旧构建命令、固定19项注册和临时目录路径已删除；当时材料曾位于忽略的 `runs/linux-arm64-validation/`，本次整理未核验其可访问性。验证当前 Linux 制品时使用[Linux 环境指南](../testing/environments/linux.md)与 runner，按实际注册选择测试；不要复制 macOS 对象文件、venv 或旧 parser 安装。

真实后端反例另见[HDFS](real-hdfs-validation.md)和[S3 条件删除](real-s3-validation.md)。
