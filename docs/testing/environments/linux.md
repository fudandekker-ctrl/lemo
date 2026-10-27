# Linux 验证环境

本文维护环境准备方法，不声明当前制品通过。历史 Ubuntu ARM64 结果和制品摘要见[历史记录](../../history/linux-validation.md)。按[测试规则](../README.md)选择最终集合，并以当前源码注册项为准，不沿用历史测试总数。

工作目录使用独立 Linux 本地持久磁盘。不要复用 macOS 对象文件、Python 环境或动态库；`/tmp` 可能在重启时清理，长期证据放持久目录。核心依赖和构建以[项目 README](../../../README.md)为准，下面是既有集成 fixture 的准备方式。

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


## 环境故障排查

历史 HTTP 502 与 S3 回执缺失由继承的宿主机代理导致；先排除代理和 fixture/bootstrap 故障，再判断引擎失败。不要通过删除真实断言让环境错误变成通过。真实服务分别按[HDFS](../../guides/storage/hdfs.md)与[S3](../../guides/storage/s3.md)准备。
