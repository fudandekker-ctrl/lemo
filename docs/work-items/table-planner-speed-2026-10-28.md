# 表测试私有 Planner 复用提速（2026-10-28）

## 后续方向纠正

用户通过侧聊指出历史私有编译 PG 不属于目标执行路径，应移除专用路径并迁移有效覆盖，而不是继续优化。现已撤回本轮三个 CMake wrapper 前缀，保留日志和补丁 `runs/table-planner-speed/withdrawn-optimization.patch`。下文是被撤回方案的历史证据，不是当前注册或交付状态。正式 resident PG 及其绑定提速保留。消费者审计见[私有编译路径退役](private-planner-retirement.md)。

## 范围与依据

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，承接本 worktree 的 resident 来源绑定优化，第二项仅修改 CMake 中 internal_tables、file_tables、hudi_cow 三个测试命令前缀。原脚本、Python、参数、断言、SQL、数据规模、超时、RUN_SERIAL、SIGKILL、丢失响应、恢复与回收条件保持。当前契约见[测试规则](../testing/README.md#7-其他私有-pg-重复准备)。

实际检查链路：测试脚本 → CLI internal-sql/file-sql/hudi-sql → src/frontend/private_sql.cpp → tools/pg_frontend/query.py → compile.py::Planner；复用已有 scripts/test_network_planner.py::Session 和其 test_network_planner_session.py 隔离测试。Planner 的正常路径逐次 make、initdb、启停 PG；wrapper 在单项内持有一个 PG，每请求删除旧 schema、重建当前映射，通过新 psql backend 真实编译并适配固定来源身份。不缓存计划、映射、数据或结果，不跨测试共享进程。

未改变产品机制或迁移上游实现，因此没有新的上游机制源码检查/迁移声明。Hudi 仍采用原有 Java writer、独立 Spark oracle 和原生恢复逻辑，未改变其版本或提交语义。hudi_distributed 不走 SQL 编译路径，增加 Planner 没有收益，未修改。并发与资源互斥也未修改。

## 环境与注册

本 worktree 单独配置 build；忽略目录 .deps 链接到主目录既有依赖，build/cspark 链接到主目录既有二进制，仅复用，不重新构建或写入主目录构建。PG 显式指定主目录 `.deps/pg-test-20261028-91a68f1e`；保留原依赖和进程。CMake 配置成功。

新注册 107 项，对照先前保存的主目录 105 项无缺失，多出 pg_domain_adoption、transport_rpc；这是现有源码和旧生成注册的差异，本次未新增测试名。三个修改项的命令、标签、debug 环境和串行属性逐项核对。未以主目录旧注册作为完整源码注册。未重新构建或证明借用二进制与当前全部源码等价，不作当前源码全仓通过声明。

## 选定验证

先运行未套 wrapper 的 internal_tables，真实 Worker、历史版本、丢失响应、重启、SIGKILL 与回收通过。该次没有可靠的整项计时，不为补基准重复运行。随后只对最终修改入口和既有 wrapper 隔离检查串行验收一次：

`ctest --test-dir build -j 1 --no-tests=error --output-on-failure -V -R '^(internal_tables|file_tables|hudi_cow|pg_private_session)$' --output-junit <本worktree>/runs/table-planner-speed/final.xml`

注册已预览并核对四个名称，不因文档收尾或后续提交追加相同测试。主程序未改，不追加无关引擎全量、metadata 或 hudi_distributed。此前 resident 绑定的验证证据继续按原范围保留，不拼成一次全仓通过。

最终 **4/4 通过，85.62 秒**，无环境/bootstrap 或产品失败。

| 入口 | 耗时 | 实际编译请求数 |
|---|---:|---:|
| internal_tables | 4.27 秒 | 14 |
| file_tables | 1.91 秒 | 2 |
| hudi_cow | 76.80 秒 | 12 |
| pg_private_session | 2.63 秒 | 6 |

三个修改入口合计 28 次真实编译，只准备三次私有 Planner；复用检查覆盖类型/来源身份隔离、旧映射拒绝、编译错误后恢复、依赖/debug 门拒绝，以及默认独立模式与复用模式 wire 一致。没有为本次改动重复运行之前已通过的 resident 绑定专项。

历史成功日志的 internal_tables 为 37.96～40.92 秒，hudi_cow 为 112.22～126.27 秒，见既有[审计](test-organization-audit-2026-10-28.md)。历史制品、负载和本次不同，不将差值视作本次受控提速比例；本次修改前内部表通过用于确认测试路径，未记录受控耗时。完整 107 项总耗时与并行收益仍未验证。

证据位于 `runs/table-planner-speed/`：configure.log、registration.json、selected.txt、before-internal.log、final.log、final.xml、environment.json（依赖/借用二进制身份与摘要、注册差集）。生成目录不提交。未提交、未 push。
