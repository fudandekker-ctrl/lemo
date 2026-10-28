# 测试环境与注册修复（2026-10-28）

## 范围与制品

承接[测试组织审计](test-organization-audit-2026-10-28.md)，在 `3e55c37` 当前源码上修复本地验证环境及生成注册。未修改运行源码、测试定义、断言、并发、等待或数据规模；既有文档编辑和 `.DS_Store` 保留。未提交、未 push。

## 修复内容

- 所有已发现旧 PG 安装的 Portal 补丁摘要均与源码不同，故在 `.deps/pg-test-20261028-91a68f1e` 新建 PostgreSQL 17.4 安装，未覆盖原目录或停止既有进程。bootstrap 校验固定归档摘要，并生成与当前补丁 `91a68f1e30f181c9ed79daed43070490e97a7814e06442fb98b35b10529a387b` 一致的 portal-build.json，Portal ABI 为 2。
- 先保存原 build/CMakeCache.txt 与 CTestTestfile.cmake，再在原 build 重新配置，显式设置新 CSPARK_PG_FRONTEND_DEPS 并清除 CSPARK_PQ_LIBRARY 缓存。主工程 `cmake --build build -j 2` 成功；缓存与 otool 实际动态依赖均指向新安装的 libpq。
- 重新生成注册后，105 个入口与源码分类清单逐项一致，无遗漏、额外或层级重复：core 28、integration 63、system 14。全部命令不再引用旧 pg-function-acl。原 74 项/缺少 31 项的问题已消除。
- Python 环境可导入 DuckDB 1.4.3、PyArrow 26.0.0、boto3 和 Moto；metadata、Hudi 适配/oracle、metadata oracle、httpfs/Avro 扩展及既有 Iceberg fixture 路径存在。路径存在/导入成功不等于相应系统测试已通过。metadata 构建 dry-run 为 no work to do，保留正在被其他验证使用的二进制，未重编或重跑其独立测试。
- 部署指南的旧 pg-function-acl 示例改为明确的新目录示例；测试预检规则补充补丁摘要、libpq 缓存及重新配置后的逐项注册核对。

原始证据在 [result.json](../../runs/test-environment-repair-20261028/result.json)、[注册快照](../../runs/test-environment-repair-20261028/registration.after.json)、[配置日志](../../runs/test-environment-repair-20261028/configure.log)、[构建日志](../../runs/test-environment-repair-20261028/build.log)。PG configure/build/install 日志保存在上述新依赖目录。

## 选定验证与结果

此次是同版本依赖与陈旧注册修复，选取环境交接专项，而非宣称当前全部引擎功能重新验收。先预览确认 7 个入口均存在，再串行运行：

| 入口 | 选择原因 | 结果 |
|---|---|---|
| module_boundaries | 当前源码归属与 include 检查 | 通过 |
| pg_adapter | 新 PG 头文件下转换模块组件契约 | 通过 |
| pg_custom_scan | 新 PG 原生 Portal/扩展 ABI | 通过 |
| pg_private_session | 私有 Planner 与新依赖的隔离及 wire 一致 | 通过 |
| pg_sql_udf | 此前漏注册、依赖 inline-only PG 补丁的真实主路径 | 通过 |
| pg_window_initialization | 此前漏注册、含独立 PG oracle 的 Worker 执行专项 | 通过 |
| metadata_loop | 既有独立服务与新 frontend/master/Worker 的真实交接 | 通过 |

7/7 通过，32.72 秒，命令和逐项时间见 [focused.log](../../runs/test-environment-repair-20261028/focused.log) 与 [JUnit](../../runs/test-environment-repair-20261028/focused.xml)。本次没有 bootstrap 失败或测试失败。构建仍报告 PG adapter 指针类型及部分测试结构体缺省字段初始化警告，未为环境修复扩大到源码修改。

未运行其余 98 项、独立 metadata 两项、物理多机或性能验证；历史失败未据此宣称修复。新 105 项的完整耗时仍未知。源依赖版本没有升级，不改变部署支持范围。

## 下一步耗时分析

环境修复完成后，优先对 resident 专项的通用数据生成、master/Worker 启动、PG init/start、业务执行/oracle、清理分别计时。现有七项时间仅用于环境专项，不代表所有 SQL 专项平均成本；先拿准备成本占比，再决定按场景减少无关 fixture 或严格隔离地复用准备。Hudi 和综合 pg_resident 的历史慢项继续按原审计候选分析；本轮未增加计时实现、改并发或量化提速收益。
