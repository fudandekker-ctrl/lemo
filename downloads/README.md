# 固定下载材料

此目录保存 macOS ARM64 与 Linux x86_64 准备所需的固定原始归档、Python wheels、Rust crates 和原生 HDFS Git bundle。清单和 SHA-256 由 [manifest.json](manifest.json) 管理，大文件通过 Git LFS 保存。

首次检出后执行 `git lfs pull`，再按[统一准备入口](../docs/testing/runner.md#repository-downloads)操作。准备脚本只读使用这些材料；安装、解包和编译输出仍在 `.deps/`、`build/`，不写回此目录。材料缺失、LFS 指针未展开或摘要不符时停止，不自动下载外网文件。

本地默认使用此目录，也可通过 `prepare_dev.py --downloads-dir /absolute/materials` 或 runner 同名参数选择另一份完整材料。远端 nightly 读取宿主固定目录，源码快照不携带归档；路径和首次放置要求见上述统一入口。

日常 native 的 Boost 头文件直接使用清单中的 Boost 1.84.0 源归档，并逐对象校验，不另行在线下载。cppgc 首次冷启动还需要逻辑项 `cppgc-sources.tar.gz`：可以通过 `python3 scripts/prepare_dev.py --prepare-materials-only` 显式取得固定 Git 对象并登记内容命名归档。该模式只准备材料、不编译，是允许联网及更新此目录的显式操作；普通准备始终只读。未备齐时，`--preflight-only` 会列出缺项并在编译前停止，不能以本机已缓存 collector 包宣称冷材料齐全。
