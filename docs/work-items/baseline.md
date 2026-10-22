# B00：第一批分支基线

基线入口为本地不可移动标签 `handoff-v1`。使用 `git rev-parse 'handoff-v1^{commit}'` 读取完整 SHA；交接时须记录实际 SHA，不能仅依赖可变分支名。标签在验证和提交完成后创建。本批没有配置远端或 push。

## 纳入范围与状态

包含现有 C++ 原型、测试、依赖 bootstrap、历史专题文档、已确认架构原则和三张首批实现卡。Q6 之后留下的五个变化文件为 expression.hpp、expression.cpp、sql.cpp、frontend_test.cpp、network_test.cpp；本次保留它们，补齐算术文档并以当前源码重新回归。Q1/Q3 仍未完成。

依赖、构建、测试运行数据不入库；历史 runs 报告在其他机器不保证存在。旧文档中“无 Git”“下一步”等日期记录属于当时状态，本文件与 work-items 入口描述新交接基线。

## 本轮环境与结果

环境：macOS ARM64，Apple Clang 14.0.3，CMake 3.28.0，Ninja；DuckDB 1.4.3、项目固定 libpg_query。测试 Python：PyIceberg 0.10.0、PyArrow 26.0.0、Moto 5.2.4、DuckDB 1.4.3。

验证状态：本次全新构建目录 `runs/handoff-build` 编译通过，使用新生成的 `runs/handoff-fixture`；完整 CTest **19/19 通过，137.76 秒**，包括算术扩展和网络集群测试。没有修改生产代码，也没有重复运行整套回归。机器可读摘要与源码摘要见 [baseline-validation.json](baseline-validation.json)；本机完整日志为 `runs/handoff-regression.log`。真实 Linux/物理多机及外部 HDFS/MinIO 服务没有在本轮重测；测试中的模拟对象存储和本机进程不能证明这些环境。

## 新 worktree 复现

先按 README 安装 C++17 编译器、CMake、Ninja、SQLite 开发库、libcurl；Linux 另需 OpenSSL 开发库。所有命令在新 worktree 根目录执行：

```sh
python3 scripts/bootstrap_duckdb.py
python3 scripts/bootstrap_pg_query.py
python3 scripts/bootstrap_duckdb_extensions.py
uv venv .deps/iceberg-tools
uv pip install --python .deps/iceberg-tools/bin/python 'pyiceberg[sql-sqlite,pyarrow]==0.10.0' 'pyiceberg-core==0.6.0' 'pyarrow==26.0.0' 'moto[server]==5.2.4' 'duckdb==1.4.3'
mkdir -p runs
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py "$PWD/runs/baseline-fixture"
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" -DCSPARK_ICEBERG_FIXTURE="$PWD/runs/baseline-fixture"
cmake --build build
ctest --test-dir build -N
ctest --test-dir build --output-on-failure
```

fixture 目录必须全新，二次复现用新名字并更新配置。基础依赖/扩展由 bootstrap 校验；Python 顶层测试依赖固定但未冻结全部传递依赖，记录实际环境。平台不支持或下载失败是环境阻塞，不能改用少注册测试而称完整通过。

新终端可以从同机已校验 .deps 复制制品或显式配置路径，但不共享可变 Python 环境、不共享 build/runs。新路径必须独立生成 fixture，历史 fixture 中有绝对路径，不能直接复制后使用。

P01 是独立 PG 实验，有自己的依赖与验证，不以根 CTest 通过替代 PG 实验成功。S01/E01 开发期间按任务卡聚焦，最终只做一次范围匹配回归。
