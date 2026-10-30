# 内部表测试直接计划迁移（2026-10-28）

基线 `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9`，承接[退役审计](private-planner-retirement.md)。本片只迁移 internal_tables，保留其他未提交改动。

## 实现与契约

internal-sql 增加与主 CLI 相同的 --native-query 输入，与 SQL 二选一；现有 source 选择、Catalog revision、snapshot、sink、事务 prepare/commit/resume/abort/reclaim 完全沿用，不修改状态权威、正常 resident SQL 分支或公共计划格式。

internal_plan_fixture 只用于测试：普通写入输入经现有 discover_parquet_table，读取则经真实 CatalogClient.load 指定 revision 与 InternalTableFormat.plan；调用已有 source_binding/encode_bound_plan 生成投影全部两列的 owned 计划。分别保留内部表稳定字段 ID 11/29、真实固定 snapshot 与外部 Parquet 的来源类型，不用一个无 snapshot 的静态计划替代所有读取。运行时照常严格核对来源。测试清除 private debug/socket 和 resident DSN，CMake 保留原超时、串行与标签，不再开启 private debug。

原断言保留：初始空表、append/overwrite、重复/NULL bag 对照、历史 revision、丢失 commit 请求/回复、删除计算输出、Catalog 重启、幂等恢复、过时 overwrite 拒绝、abort/reclaim、调用者在提交后被 SIGKILL 和 native 状态确认。增加固定旧 snapshot 计划在当前读取下拒绝且不产生 job 的检查；原历史 revision 明确选中时仍能读取。没有 SQL 编译兼容性覆盖声明。

实际检查 internal_execution.cpp → lower_bound_plan → transaction sink 与 src/table/internal.cpp 的 snapshot 描述，以及 CatalogClient/source_binding 的已有契约。只扩展输入组合和测试组织，没有修改事务、调度或表格式机制；未作新的上游实现移植声明。

## 环境与验证

在独立 worktree 实际构建 cspark/internal_plan_fixture，依赖复用既有安装，不写主目录。初次 fixture 编译缺少 discover_parquet_table 的声明头文件，在环境预检阶段修正 include table/table.hpp 后构建通过；不是已运行的产品测试失败，原构建日志保留。

配置、注册 JSON 逐项核对 internal_tables 新参数、无 private debug、原 RUN_SERIAL；模块归属/include 边界通过。共享 CLI 仅改变 internal-sql 输入分支，其他产品入口/机制不变，故按行为只最终运行 internal_tables 一次，不追加整套 table/system/metadata 或重新跑已验的 Hudi/扫描。

`ctest --test-dir build -j 1 --no-tests=error --output-on-failure -V -R '^internal_tables$' --output-junit <worktree>/runs/internal-direct-plan/final.xml`

**1/1 通过，4.16 秒**（CTest 整批 4.17 秒）。没有环境/bootstrap 或测试体失败；新增旧快照拒绝、原未知提交/重启/历史读取/实际 SIGKILL 与回收场景完成。未作同制品独占负载的前后耗时基准，不按历史 38～41 秒推算固定加速比例。

证据 runs/internal-direct-plan：configure.log、build.log（首次缺 include）、build-fixture-final.log、module-boundaries.log、registration.json、final.log/final.xml、artifacts.json。新运行 binary 与前一分布式 Hudi 被测 binary 分别记录，不能拼接为当前全仓通过。未运行正式 resident internal、metadata 或全仓回归，未验证跨平台/生产。未提交、未 push。
