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

版本、依赖包复用和离线导入见[统一入口](../runner.md#编译缓存与固定依赖复用)。主程序在 `build/test-runner/lemo`，PG 安装从构建回执读取。第三方包须匹配当前 Linux 架构、工具链及实际系统库；平台下载支持不代表该制品已完成平台验证。

## 集成环境与执行

按受影响行为选择测试。下面示范扫描与模拟对象存储，可按需加 `--list` 预览。单次执行可由 runner 准备并运行：

```sh
python3 scripts/run_tests.py --tests storage_s3_contract storage_s3_engine_contract storage_s3_metadata_contract --build-jobs 2 --jobs 2
```

需要分开准备和执行时，先用同一测试选择和构建配置运行 `--prepare-only`，再用 `--execute-only` 消费匹配制品。执行阶段会校验准备回执。

Runner 管理固定 Python、扩展、fixture 和构建回执。使用仓库固定 wheel 创建集成测试环境时，须使用 CPython 3.12，可通过 `--venv-python` 指定。仓库内用于该隔离环境的 Linux wheel 当前覆盖 x86_64；Linux ARM64 的系统或 C++ 制品支持须与 Python 集成夹具的可用性分别核对。材料清单及只读 Python 环境复用见[统一入口](../runner.md#仓库内固定下载材料)。metadata、Hudi 和真实服务另按所选测试准备 C++23 工具链、JDK 或外部服务。

## 环境故障排查

历史本地模拟服务曾因继承宿主机不可达代理而出现 HTTP 502 和 S3 回执缺失。下载阶段需要的代理与回环服务访问分别配置；需要排除代理时只调整本次 runner 的环境，不修改其他终端：

```sh
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  -u ALL_PROXY -u all_proxy python3 scripts/run_tests.py \
  --tests storage_s3_contract storage_s3_engine_contract storage_s3_metadata_contract --execute-only --build-jobs 2 --jobs 2
```

该命令要求已有与测试选择匹配的准备回执和制品。若仅需让本地夹具绕过代理，也可按本次实际回环地址设置子进程的 `NO_PROXY` / `no_proxy`，保留下载阶段需要的配置。先区分依赖/fixture 故障与产品失败。真实服务验收见 [HDFS](hdfs.md) 和 [S3](s3.md)。
