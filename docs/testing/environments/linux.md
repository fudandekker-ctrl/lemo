# Linux 验证环境

本文维护准备方法，不声明当前制品通过。历史 Linux 环境的适用边界见[平台记录](../../history/linux-validation.md)。使用独立 Linux checkout 和本地持久磁盘；不复用 macOS 对象文件、Python 环境或动态库，不把 `/tmp` 作为长期部署目录。

## 系统依赖与日常构建

Ubuntu 系统依赖由部署者安装：

```sh
sudo apt-get update
sudo apt-get install build-essential cmake ninja-build python3 python3-venv \
  patch bison flex libsqlite3-dev libcurl4-openssl-dev libssl-dev patchelf
python3 scripts/prepare_dev.py
```

版本、依赖包复用和离线导入见[统一入口](../runner.md#编译缓存与固定依赖复用)。主程序在 `build/test-runner/cspark`，PG 安装从构建回执读取。第三方包须匹配当前 Linux 架构、工具链及实际系统库；平台下载支持不代表该制品已完成平台验证。

## 集成环境与执行

按受影响行为选择测试；下面只示范扫描与模拟对象存储，不代替全部回归：

```sh
python3 scripts/run_tests.py --tests iceberg_scan s3_scan s3_write --list
python3 scripts/run_tests.py --tests iceberg_scan s3_scan s3_write --prepare-only --build-jobs 2 --jobs 2
python3 scripts/run_tests.py --tests iceberg_scan s3_scan s3_write --check-only --build-jobs 2 --jobs 2
python3 scripts/run_tests.py --tests iceberg_scan s3_scan s3_write --execute-only --build-jobs 2 --jobs 2
```

runner 管理固定 Python、扩展、fixture 和构建回执；Python 集成环境需要兼容的 Python ≥3.11，可通过 `--venv-python` 指定。不手工 pip 安装、复制 venv 或直接配置 CMake/运行 CTest。metadata、Hudi 和真实服务另按所选测试准备 C++23 工具链、JDK 或外部服务，不因主工程构建成功假设已就绪。

## 环境故障排查

历史本地模拟服务曾因继承宿主机不可达代理而出现 HTTP 502 和 S3 回执缺失。下载阶段需要的代理与回环服务访问分别配置；需要排除代理时只调整本次 runner 的环境，不修改其他终端：

```sh
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  -u ALL_PROXY -u all_proxy python3 scripts/run_tests.py \
  --tests iceberg_scan s3_scan s3_write --execute-only --build-jobs 2 --jobs 2
```

该命令要求准备已完成。先区分依赖/fixture 故障与产品失败，不能删除断言或放宽时限获得通过。真实服务见[HDFS](hdfs.md)与[S3](s3.md)；模拟服务结果不证明真实后端互操作。
