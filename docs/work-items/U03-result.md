# U03：模块目录与单表 PG 前端统一

日期：2026-10-22。起点 `604d324`。实现、模块迁移与验证记录作为一个完整本地提交交付，未 push。用户确认先统一单表，其他 SQL 能力明确拒绝。

## 变更

实现、公共头文件和 C++ 测试分别迁入 `src/<module>/`、`include/cspark/<module>/`、`tests/<module>/`：common、executor、storage、plan、frontend、runtime、catalog、table、transaction、cli。CMake 明确拆出 common/storage/plan/frontend/table/transaction 目标，runtime 不再包含 SQL 编译器，executor 不再混入存储和 Iceberg 实现。实际依赖及剩余耦合写入[唯一架构入口](../design/README.md)，不新增并列设计稿。Catalog 当前仍复用运行时 NetworkClient，此轮未拆独立传输库。

默认 `--sql` 和 C++ `bind_sql` 均调用完整 PG 17.4，转换为与显式计划入口相同的 BoundPlan。`bind_sql` 返回值变为 BoundPlan；生产 AST 自有绑定器、libpg_query 构建依赖及其 bootstrap、实验目录的另一份 PG C 实现与驱动已移除。保留 v1/v2 计划读取与执行，PG 导出 C 实现仅剩 `tools/pg_frontend/pg_frontend.c`。

统一支持一个注册来源，INTEGER/BIGINT/TEXT/BOOLEAN/DATE、基础过滤与列投影、单键分组、多 SUM/COUNT/MIN/MAX 和受限 HAVING。Join、DECIMAL 来源/算术、INSERT SELECT 等明确拒绝，无旧 binder 回退。原 Join/表写入/恢复的底层执行接口保留；S3 测试改用显式物理写入 fixture 继续验证真实 Worker、提交未知、重启及发布清理，没有把前端拒绝当作写入验证成功。

PG 依赖由 `scripts/bootstrap_pg.py` 按原 17.4 源码 SHA-256 安装到本仓库 `.deps/pg`。每次编译私有启停，不连接已有数据库；Python、PG 安装及适配脚本是运行时依赖。运行时缺失直接拒绝，不隐式下载/构建。`CSPARK_PG_FRONTEND_DEPS` 环境变量可覆盖构建时路径。

## 验证过程

开发中先构建及聚焦验证。已修复私有 PG 搜索路径与导出函数定位、真实 PG 编译带来的旧测试超时、写入 fixture 的分区范围；旧拒绝用例中现已支持的多聚合/隐藏 HAVING 已校正；扫描测试的新拒绝断言已按实际 PG 错误前缀修正。开发中的旧 30 秒前端时限与 300 秒网络时限曾中断聚焦测试；已确认停止前者的私有 PG，后者进入真实网络任务后超时。对仅含可丢弃结构的私有 initdb 使用 --no-sync，并调整完整场景时限。不属于依赖/bootstrap 故障。

最终代码、文档与环境就绪后，完整回归只运行一次：**27/27 通过，438.72 秒**，其中 `network_cluster` 168.27 秒，`s3_scan` 63.95 秒，`iceberg_scan` 56.17 秒。原 27 项全部保留，没有通过省略环境依赖缩小范围。

最终本地控制台 11 组、Catalog 控制台 5 组全部通过，覆盖真实 HTTP、精确结果、真实阶段图、固定快照、并发、历史、下载与私有 PG 清理。本轮没有另做人工浏览器截图验收。构建无 warning/error，Python 编译、JS 语法、diff 空白检查通过。依赖 bootstrap 成功，无 bootstrap 故障；本轮没有验证物理多机。

机器记录、实际源码/制品摘要及逐项结果见 [U03-validation.json](U03-validation.json)。最终默认制品为 `build/cspark`，PG 运行依赖为本仓库 `.deps/pg`，不再依赖兄弟 checkout。日志为 `runs/unified-pg-final.log`、`runs/unified-pg-final.xml`、`build/Testing/Temporary/LastTest.log`、`runs/unified-pg-final-console.log` 和 `runs/unified-pg-final-console-catalog.log`。

## 复现

```sh
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_PG_FRONTEND_DEPS="$PWD/.deps/pg" \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/pg-aggregate-final-fixture"
cmake --build build -j 4
ctest --test-dir build --output-on-failure
```

完整集成回归须具有 DuckDB/PyIceberg/PyArrow/Moto 环境和 Iceberg fixture，不能通过省略依赖缩小本轮 27 项范围。fixture 可使用 `scripts/create_iceberg_fixture.py` 在新目录生成。

## 边界

本轮验证限 macOS ARM64 和本机独立 Worker 进程。没有物理多机、Linux 本轮制品、分布式成本优化、常驻 PG 服务、完整 PG/Spark 兼容或性能倍数结论。历史卡片可保留搬迁前路径和能力记录；当前源码与本轮支持范围优先。
