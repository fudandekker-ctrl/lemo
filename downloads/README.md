# 固定下载材料

此目录保存 macOS ARM64 与 Linux x86_64 准备所需的固定原始归档、Python wheels、Rust crates 和原生 HDFS Git bundle。清单和 SHA-256 由 [manifest.json](manifest.json) 管理，大文件通过 Git LFS 保存。

首次检出后执行 `git lfs pull`，再按[统一准备入口](../docs/testing/runner.md#repository-downloads)操作。准备脚本只读使用这些材料；安装、解包和编译输出仍在 `.deps/`、`build/`，不写回此目录。材料缺失、LFS 指针未展开或摘要不符时停止，不自动下载外网文件。

本地默认使用此目录，也可通过 `prepare_dev.py --downloads-dir /absolute/materials` 或 runner 同名参数选择另一份完整材料。显式指定目录后，缺项会报错，准备入口只读取该目录。远端 nightly 的 `--downloads-dir` 指向远端宿主目录，源码快照不携带归档；路径和首次放置要求见上述统一入口。

日常 native 的 Boost 头文件直接使用清单中的 Boost 1.84.0 源归档，并逐对象校验，不另行在线下载。

cppgc 的源码与可选预编译材料放在 `cppgc/` 并登记清单。正常准备依次选择已有合格缓存、匹配平台/工具链/SDK/构建类型/ABI 的预编译包、固定源码构建。预编译包只在全部身份和文件校验通过后导入独立缓存；其它身份不匹配则使用源码，匹配项损坏则停止。材料始终只读，编译结果不自动写回这里。

材料维护使用两个显式入口，均不编译：

- `python3 scripts/prepare_dev.py --prepare-materials-only`：取得固定 Git 对象，验证全部仓库及 GN 完整祖先后登记逻辑项 `cppgc-sources.tar.gz`。
- `python3 scripts/prepare_dev.py --export-cppgc-package-only`：从已验证安装导出 `cppgc-prebuilt-<identity-key>.tar.gz`，缺少已有安装时停止。可指定 `--build-type`、`--cppgc-root` 或 `--cppgc-dependency-cache`。

实际文件使用内容命名，清单记录大小、SHA-256，预编译项另记录完整身份；不同配置可以并存。首次检出须取得对应 LFS 对象。`--preflight-only` 只验证本次可用的缓存或材料，不导入、不编译；本机缓存命中不代表其它平台的冷材料齐全。

产品名称统一后，使用旧目标名和库名的 cppgc 预编译包已退役，不提供旧名称兼容导入。
当前清单提供本次验证的 macOS ARM64 / Debug 新命名包，导出 `lemo_cppgc` 目标和 `liblemo_cppgc.a`；精确编译器、SDK、ABI、来源身份及摘要见清单。
其它工具链、平台或配置没有匹配包时，正式准备入口仍从固定源码构建。归档测试逐包核验全部声明，并验证匹配包的实际无编译导入。
