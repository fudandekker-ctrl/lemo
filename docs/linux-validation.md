# Linux 构建与验证

## 已验证范围

2026-10-22 在独立 Colima 虚拟机中验证 Ubuntu 24.04 ARM64、Linux 6.8、glibc 2.39、GCC 13.3、CMake 3.28.3。使用 DuckDB 1.4.3、固定版本 libpg_query、curl 8.5、OpenSSL 3.0.13、SQLite 3.45.1；parser 和引擎均在 Linux 原生编译。

工作目录放在虚拟机本地磁盘 `/tmp/cspark-linux-arm64`；源码从 macOS 只读挂载复制，DuckDB 使用已校验的 Linux ARM64 制品。复制来的 parser 先 `make clean` 再构建，禁止复用 macOS 对象文件或 Python 虚拟环境。

19 项 CTest 已全部获得通过证据：首轮 17/19，通过修正测试环境后仅补跑失败的 `hdfs_transport` 和 `s3_write`，2/2 通过。首轮失败分别为 HTTP 502 和 S3 回执元信息缺失；清除继承的代理后均消失，未修改引擎代码。测试覆盖进程调度与恢复、SQL、Catalog、Iceberg 互操作、Moto S3 和模拟 WebHDFS。

## 构建与运行

Ubuntu 安装 `build-essential cmake ninja-build libsqlite3-dev libcurl4-openssl-dev libssl-dev python3-venv`。在独立源码目录按 README bootstrap 核心库、parser 和扩展。集成环境安装：

```sh
python3 -m venv .deps/iceberg-tools
.deps/iceberg-tools/bin/pip install 'duckdb==1.4.3' \
  'pyiceberg[sql-sqlite,pyarrow]==0.10.0' 'pyarrow==26.0.0' 'moto[server]==5.2.4'
.deps/iceberg-tools/bin/python scripts/create_iceberg_fixture.py .deps/iceberg-fixture
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCSPARK_S3_TEST_PYTHON="$PWD/.deps/iceberg-tools/bin/python" \
  -DCSPARK_ICEBERG_FIXTURE="$PWD/.deps/iceberg-fixture"
cmake --build build -j 2
```

fixture 目录必须新建。本地模拟服务测试不应走外部代理；本次验证使用：

```sh
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  -u ALL_PROXY -u all_proxy ctest --test-dir build --output-on-failure
```

需要代理下载依赖时分别配置下载环境，不要将不可达的宿主机回环代理继承给虚拟机测试。

## 结果与边界

`runs/linux-arm64-validation/` 保留构建日志、首轮与补验日志、版本清单、二进制 SHA-256、Python 依赖版本及 `evidence.tgz`。归档包含三轮聚合输入、结果、计划、性能记录和构建配置。

聚合基线每轮 150,000 行、3 个输入文件、4 个分区、2 个 Worker：三轮与 DuckDB 袋语义结果一致，每轮 7 个任务 profile 完整，分布式端到端中位数 101.53 ms。固定先跑单机再跑分布式，没有清缓存，虚拟机仅 2 CPU/4 GiB；不作平台性能对比或生产容量结论。

后续已补充 [真实单机 HDFS 验证](real-hdfs-validation.md)。Linux AMD64、真实 S3、HDFS HA/认证、物理多机故障和性能仍未验证。当前结果不等于这些验证，也不证明完整 PostgreSQL、Spark 或 Iceberg 兼容。
