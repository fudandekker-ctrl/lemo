# 其他私有 PG 慢测试复用

日期：2026-10-23。本轮测试优化基线为元信息合并 `3d0a8ff`；该合并本身按用户要求不追加测试，详见[独立合并记录](metadata-integration.md)。本记录只描述实际改动的测试入口及其验证。

## 检查及改动

frontend_test 有多次 bind_sql/compile_sql，scan_test 在本地 Iceberg 与 S3 两种入口均多次编译固定来源。此前每次经 query.py 创建独立 Planner，重复编译扩展、initdb 和启停。仅修改三个 add_test 的命令前缀，接到已验证的 test_network_planner.py：保留 frontend_test/scan_test 的全部原参数，S3 子进程继续使用专用测试 Python 和原有 AWS/Moto 环境。会话只在单次测试内拥有，依赖、私有模式门、每请求映射重建与真实编译规则保持。

没有修改 tests/、scripts/、tools/ 下任何测试/fixture 正文，没有减 SQL/断言、改快照/NULL/类型/分区验证、删故障或缩超时。原 64 个已注册测试名完整保留；元信息源 external_catalog 已补齐 system/table 分类，但主目录缺测试 oracle launcher，仍按原可选条件未注册，本次也不准备它或跑该元信息测试。

其他 Python PG 测试多数已按 Planner 批量导出；仍独立的映射组包含明确的单独关闭检查或不同 fixture 生命周期，本轮不扩大修改。正常 resident PG 接入不使用 private debug，不套 wrapper。Hudi/Java oracle 场景未改，不运行它们来验收本次前缀变更。

## 仅相关验证

配置通过，构建只选择 frontend_test、scan_test、cspark（9 个增量构建步骤），为三个修改入口准备当前制品；未构建或验证独立元信息服务，未重新运行 metadata/runtime/external_catalog/demo。元信息合并历史证据不改写。

`ctest --test-dir build -j 1 --no-tests=error -V -R '^(frontend|iceberg_scan|s3_scan|pg_private_session)$'` 一次运行 **4/4 通过，总计 49.77 秒**，无失败及复验。

| 修改入口 | 真实编译请求数 | 本次整项耗时 | 历史独立 PG 整项耗时 |
|---|---:|---:|---:|
| s3_scan | 24 | 21.98 秒 | 70.56 秒 |
| iceberg_scan | 24 | 13.37 秒 | 63.57 秒 |
| frontend | 11 | 6.75 秒 | 27.91 秒 |

另外 pg_private_session 为 7.63 秒，覆盖来源/类型/旧表/错误后恢复、deps/debug 门和默认独立编译 wire 等价。历史耗时来自 runs/table-scheduling-integration/main.log，对应旧制品与当时负载；未为做严格性能基准重复跑三套原长测试，不将上表当作受控性能实验。请求计数证明三项共 59 次真实编译由各自一次 PG 准备承载，未缓存响应。

记录：runs/private-pg-expansion/configure.log、build.log、registered.json、related.log、related.xml。差异及文档相对链接检查通过。平台仍限 macOS ARM64、本地/回环。

不 push；源 metadata worktree 保留。没有把这些测试结果声明为元信息分支合并制品的新增完整验证。
