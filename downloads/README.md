# 固定下载材料

此目录保存 macOS ARM64 与 Linux x86_64 准备所需的固定原始归档、Python wheels、Rust crates 和原生 HDFS Git bundle。清单和 SHA-256 由 [manifest.json](manifest.json) 管理，大文件通过 Git LFS 保存。

首次检出后执行 `git lfs pull`，再按[统一准备入口](../docs/testing/runner.md#repository-downloads)操作。准备脚本只读使用这些材料；安装、解包和编译输出仍在 `.deps/`、`build/`，不写回此目录。材料缺失、LFS 指针未展开或摘要不符时停止，不自动下载外网文件。

本地默认使用此目录，也可通过 `prepare_dev.py --downloads-dir /absolute/materials` 或 runner 同名参数选择另一份完整材料。远端 nightly 读取宿主固定目录，源码快照不携带归档；路径和首次放置要求见上述统一入口。
