# 统一测试入口

远端打包测试使用 [nightly 总入口或独立阶段](#nightly-测试与显式归档)；各阶段内部完成其检查，不另跑独立预检。日常开发构建用 `prepare_dev.py`，本地测试与工程检查用 `run_tests.py`。调用已有 bootstrap、CMake、CTest 和 Python 辅助检查的逻辑只在该入口内部维护；新增依赖或测试类别先扩展入口，不能由调用者临时拼装环境。部署用途仍可按部署指南操作。不得通过借用其他活动 checkout 的依赖或构建、绕过依赖来源校验作为准备捷径；编译等级、缓存策略和规模可用正式参数选择；特殊依赖/工具链工作须先说明默认流程不能满足任务的原因。

HDFS 原生结果写出为可选依赖，通过 `--with-hdfs-writer` 接入日常准备或测试；只读外部安装使用 `--hdfs-writer-root` 并核对来源回执。默认从统一独立组件缓存消费只读安装；首次缺包时，固定来源、锁定的 Rust 依赖及工具链由 `bootstrap_hdfs_extension.py` 在当前工作区准备，不使用系统包管理器。归档的连接错误、短传输和固定 SHA256 不匹配均使用同一有界重试；摘要通过后才发布缓存，持续失败保留 `.download` 现场。已退役的 HDFS 结果夹具 自动选择此依赖，模拟 native 调用并使用真实 DuckDB writer 验证候选生命周期；真实 HDFS 原生协议仍需独立实例验收。

生产 NativeRead 与 AQE observer 共享正式 HeapHost，完整 native 主工程配置自动选择 standalone cppgc，日常 `prepare_dev.py` 无需再指定 `--with-cppgc`（兼容参数保留）。主工程内的聚焦测试也配置同一链接图；独立 `LEMO_FRONTEND_ONLY`、script-only、metadata 和辅助 SDK 合同不因此准备 cppgc。`bootstrap_cppgc.py` 固定 V8/GN 来源，以独立 C++17 配方构建完整 collector，不安装 JavaScript runtime；主工程仍为 C++17。默认独立缓存为 `~/.cache/lemo/cppgc-v1`，可用 `--cppgc-dependency-cache` 指定；`--dependency-reuse off` 使用 checkout 内安装。`--cppgc-root` 只读消费带完整包回执的安装，来源、工具链、SDK、配置或实际文件不匹配即拒绝，不能借另一个 checkout 的 build。CMake 仅消费包导出的 `lemo_cppgc` 目标、公共头及固定 ABI 配置；正常准备沿现 immutable cache 的来源/工具链/官方 RTTI 回执核验复用，不改配方或关闭缓存。完整 native 配置缺失该包即拒绝，`lemo_spark_read_application` 公开链接 `lemo_planning_heap`，不退回第二 executor。环境准备、构建和执行仍按下述正式阶段分开；依赖合同测试不证明 LP/PP 全图已迁移，也不解除 AQE 回链保护。

日常 C++ + PG 开发准备只需从仓库根目录执行：

```sh
python3 scripts/prepare_dev.py
```

该固定入口先调用 runner 的 `--list`，再以 `--prepare-only` 在同一进程中依次准备依赖和构建 `build/test-runner/lemo` 与 `build/test-runner/lemo_pg.so`，核对 `module_boundaries` 注册，不执行测试。默认 Debug、自动资源预算、已有 ccache 与独立依赖包；不准备 Python 测试包、DuckDB 扩展、Iceberg/Hudi。只需要环境时用 `--phase environment`（兼容 `--dependencies-only`），只构建已有环境用 `--phase build`。只准备环境时它不配置或编译项目，不声明运行制品就绪。可用 `--build-jobs N`、`--build-type TYPE` 覆盖。重复执行走同一构建目录的增量构建，输出总耗时、依赖包命中耗时及独立报告。后续测试仍按所改行为使用 runner 选择，复用同一依赖包；不由模型重新拼装 bootstrap 流程。根 CMake 配置检查 runner 注入的 `LEMO_MANAGED_BUILD`，拒绝意外绕过；这不是防恶意绕过的安全边界。

日常准备在任何依赖编译、GN backend probe 或主工程构建前，统一核验五项基础依赖（DuckDB、PG、gRPC、Boost、cppgc）的可复用安装或必需材料。只校验本次尚需准备的输入，已有合格安装不因材料目录缺文件而强制重建。报告 `dependency_preflight` 按组件列出 reuse/import-prebuilt/prepare/prepare-headers/blocked、来源和全部阻塞原因；缺料、摘要/LFS/工具链或显式路径不合格时聚合报告并停止，不先编完其它依赖再发现后续缺项。该门禁属于日常 native 基础依赖；独立 metadata、可选表格式/HDFS 工具仍沿其现有专项准备合同。

只检查能否开始准备而不构建，执行 `python3 scripts/prepare_dev.py --preflight-only`。它先预览选择，再只读验证缓存或材料，保存 `preflighted` / `environment-failure` 报告；不调用 bootstrap、环境安装、编译或 CTest。与需要已有完整制品的 `--check-only` 不同，它允许冷启动时只持有源码材料。`--phase build` / `--execute-only` 仍只消费已有制品，不隐式准备材料。`--list` 仍只预览选择。

cppgc 按“已有合格缓存/当前 checkout 安装 → `downloads` 中匹配的预编译包 → 固定源码构建”选择。预编译包的逻辑名为 `cppgc-prebuilt-<identity-key>.tar.gz`，完整身份包含固定来源、构建配方、平台/架构、编译器/SDK、构建类型与 ABI；SHA-256/大小、包内身份、文件摘要及 collector 回执全部通过才导入。不同身份的包不参与选择；匹配项损坏则报错并保留，不绕过校验改走源码。导入在受锁保护的私有暂存目录校验后原子发布，不执行 GN 或编译，也不改写材料。缓存命中不要求材料齐全；`--check-only`/只读构建阶段不自动导入。包封装采用固定 v1 配方标识；只改发现/导入逻辑不使原合格缓存失效，布局变化须更新该标识。

无匹配预编译包时，从材料清单逻辑项 `cppgc-sources.tar.gz` 导入固定 Git 对象；逐仓库校验 commit/fsck，GN 额外核验完整祖先、官方 initial-commit 标签对象和根提交，全部满足后才探测 backend、生成和构建。源码归档与预编译归档都放在 `downloads/cppgc/` 并登记清单；解包/构建输出仍在独立缓存或当前 checkout。正常入口调用原 bootstrap 时强制 `--offline`，不自动 Git fetch。已有私有源码目录也须通过同样检查，不覆盖损坏现场。

macOS 从源码构建 GN 时，使用 GN 原最低部署版本与已选 SDK 声明的最低版本中较高者，并在生成及编译 GN 后恢复固定生成器。此部署目标仅用于 GN 工具本身。SDK 设置摘要和 bootstrap 脚本摘要继续参与 cppgc 制品身份校验。

需要首次取得或更新这份源码材料时，显式运行 `python3 scripts/prepare_dev.py --prepare-materials-only`。这是允许联网的材料操作，使用原固定来源/commit，按正式 runner 的超时和子进程组管理获取，不执行 CMake/GN/编译。它核验并生成内容命名归档，最后原子更新所选材料目录的 `manifest.json`；普通准备不写材料目录。源码获取失败报告为环境失败，不生成虚假的完整归档。归档是 Git LFS 材料，发布该材料时需连同清单保留；本地缓存命中不证明仓库已经备齐冷启动归档。

将已经校验的 cppgc 安装导出为预编译材料，运行 `python3 scripts/prepare_dev.py --export-cppgc-package-only`（可配合 `--build-type`、`--cppgc-root` 或 `--cppgc-dependency-cache`）。该模式只读取已有完整安装，重新验证导出归档后更新材料清单，不缺包构建、不执行主工程准备。归档按身份和内容摘要命名，可并存多个平台/配置；共享缓存内容及权限保持不变。

集中收集编译错误时，可显式使用 `python3 scripts/prepare_dev.py --build-keep-going`，或在已有 runner 选择上追加 `--build-keep-going`。该开关仅给主工程 Ninja 构建传入 `-- -k 0`，使错误后仍可推进独立构建边；默认命令不变，`--build-jobs`、准备超时和依赖/制品回执校验保持原合同。构建失败仍以非零状态退出并记录原始命令、日志和失败，不执行后续测试；依赖和独立 metadata 等辅助构建不受影响。`--list`、`--check-only`、`--execute-only` 不因此触发构建，内置 nightly 的显式 `--nightly --prepare-only` 也透传该开关，仅收集主工程编译错误，不因此运行 SQL；CI 策略不由此改变。

C++/PG 主工程和独立 C++23 metadata 服务共用环境准备、项目构建和测试执行三个阶段：runner 的 `--environment-only` 只准备所选依赖（含 gRPC 安装），`--build-only` 只读核验依赖后配置和编译项目，`--execute-only` 只读核验依赖及构建回执后执行测试。后两种模式缺少或过期的依赖/制品会失败，不隐式补建；原 `--prepare-only` 和默认测试命令保留组合行为。各阶段通过既有校验和构建回执交接，不放宽来源、工具链或文件校验。

metadata 的 Iceberg/Arrow 固定输入准备与校验归环境阶段，服务配置和编译归构建阶段，注册核验与 CTest 执行遵循相同 runner 流程。输入回执记录准备脚本、平台 wheel 清单和实际依赖内容摘要；构建和测试模式只读校验，缺失、过期或修改立即失败。metadata 构建继续使用专属 C++23 编译器与独立目录，保留 `clang++` 驱动调用路径而非替换成链接目标 `clang`；切换编译器导致 CMake 丢弃参数时至多重放一次并核对构建类型、Hudi 路径和 compiler launcher。构建回执记录编译器身份、构建类型、环境参数及服务/测试产物摘要；测试前拒绝源码、配置或产物变化。默认组合入口也调用这些相同实现，不保留环境准备时编译服务的分支。

```sh
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --environment-only
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --build-only
python3 scripts/run_tests.py --tests iceberg_store metadata_runtime --execute-only
```

内置 nightly 在专属容器中调用 `prepare_dev.py --phase all` 组合环境与构建阶段，然后打包并执行测试；组合调用只校验依赖一次，独立阶段入口保持可用；PG 离线源码的放置与依赖准备由统一入口负责，打包依赖路径从构建回执获取。`--pg-source-archive` 提供只读离线 PG 源码，归档仍须通过 bootstrap 的固定摘要校验。用户要求跑 nightly 已包含必要环境准备与构建；代理按制品核验结果自动串联现有阶段，无需另行确认。执行命令本身仍只消费现成制品。远端挂载路径属于环境配置，不代表已编译依赖；修改依赖配方仍可能触发必要的重建，职责拆分本身不构成耗时改善的实测证据。

固定 DuckDB 的普通与诊断准备共用补丁及函数生成流程；Decimal 工厂的导出标记由函数元数据传入固定生成器，生成后的头文件仍按独立固定摘要校验，避免生成步骤覆盖补丁声明。 JSON transform/writer 两个既有工厂使用 `DUCKDB_EXTENSION_API` 显式导出：固定源码的 JSON 静态扩展默认隐藏符号，而 Linux 的 `DUCKDB_API` 为空；仅有头文件声明不足以证明共享库具备可链接符号。补丁和导出头摘要共同参与包身份，配方变化通过正式入口构建新包，不原地修补旧包。

固定DuckDB SDK还导出 `source/extension/core_functions/include/core_functions/scalar/generic_functions.hpp`，供native adapter核对真实builtin原型。bootstrap/cancellation/诊断SDK及独立包均沿原入口携带该文件；新增输出参与回执/密封校验，旧只读安装缺失时明确拒绝，不能手补或修改其它checkout。独立包额外核固定归档及该文件SHA256，CMake沿DuckDB类型target传递include根；只增加声明出口，不复制计算内核或更换引擎版本。范围、具名证据与未验证平台见[Least必要接缝](../reference/catalyst-expressions.md#least-native-prerequisite)。 Like/MultiLike接缝另需固定`core_functions/scalar/list_functions.hpp`，由独立包的同一checksum staging表导出，供首次绑定核对list_value/list_transform真实builtin；不修改既有只读SDK、不改变bootstrap/引擎二进制配方。具体资格与恢复范围归[Like owner](../reference/catalyst-expressions.md#like-family)。 FLOAT/DOUBLE normalizer另按同一固定校验和staging表导出`core_functions/scalar/math_functions.hpp`，核对真实isnan原型；不复制ABI声明、不改变引擎二进制配方或旧只读SDK，来源与限定范围归[浮点owner](../reference/catalyst-expressions.md#floating-point-normalization)。


独立包按固定校验和导出 `core_functions/scalar/string_functions.hpp` 和 `core_functions/scalar/blob_functions.hpp`。前者提供 REPEAT、HEX、BIN、UNHEX 等函数的工厂声明，后者提供 UTF-8 编解码工厂声明。导出清单参与 SDK 身份计算，保留原引擎版本和旧只读 SDK。绑定资格见 [物理重载行为](../reference/planning-kernel.md#scalar-behavior) 和 [REPEAT LP owner](../reference/planning-kernel.md#bound-repeat)。

固定字段 DATE EXTRACT 按同一表导出 `core_functions/scalar/date_functions.hpp`，认证 DatePart 的实际选中 overload；仅增加固定归档声明出口，不修改旧只读 SDK 或引擎版本。来源、重绑和未验证边界见 [DATE EXTRACT LP owner](../reference/planning-kernel.md#bound-date-extract)。

metadata 第三方依赖通过固定 Iceberg/gRPC 的上游 CMake install/export 生成独立 C++23 包，服务仅消费导入目标。默认缓存为 `~/.cache/lemo/metadata-v1`；`--metadata-dependency-cache` 可指定独立缓存，`--metadata-dependency-archive` 在缺包时导入匹配归档。`--dependency-reuse off` 改为当前 checkout 内独立包。身份包含平台、SDK、C/C++ 编译器路径/实际内容/版本、CMake、构建类型、环境参数、固定来源与依赖配方；服务源码与工作区路径不进入包身份。包按 runner 的 `--build-jobs` 预算并行读取并逐文件校验实际摘要及权限，并核对外部 C++ 运行库、Snappy/zstd 的实际文件；不匹配则拒绝复用并保留现场。导入包不要求生产方源码或构建目录存在；系统运行库仍须满足记录的兼容性要求。归档不自动上传外部制品库。固定 Iceberg 安装导出的适配仅补齐静态核心的 Zlib 相依，以及已有 FileIO 调用所需的原样 `arrow_io_internal.h`；打包入口显式运行固定 nlohmann JSON 单头文件版本的安装规则，核验要求包内同时包含 `include/nlohmann/json.hpp` 和 `include/nlohmann/json_fwd.hpp`。安装导出阶段不修改上游库代码，也不借用生产方源码 include 路径。解包阶段对固定 Iceberg 源码应用的[工具链兼容补丁](../../modules/catalog/service/THIRD_PARTY.md)同时计入准备回执和依赖包身份。包消费强制固定各 CMake 包的查找目录，避免旧 `*_DIR` 缓存混入另一个安装。

依赖包的身份只包含实际构建配方和固定输入，缓存校验/导入流程修改不使库包失效。当前 checkout 的依赖构建树按工具链和固定来源登记复用，配方改变后仍通过 CMake/Ninja 推进必要的增量构建；不借用其他 checkout 的对象文件。归档依赖的版本探测不向上读取 lemo Git HEAD，固定上游来源由包回执保存。

metadata 单独选择只准备自己的依赖，不准备 DuckDB/PG，也不配置主工程。CMake 配置复用要求请求参数、相关 CMake 源码摘要和实际 CMakeCache 摘要都匹配；变化时重新配置，源码编译仍由 Ninja 的依赖图推进。完整依赖内容校验没有改为时间戳校验。报告的 `timings` 区分环境准备/校验、构建/制品校验及测试执行，`elapsed_seconds` 记录入口整体耗时；阶段未完成时以状态和命令日志为准。

`--debug-link-mode standard|fast` 控制 Apple Debug 链接时是否跳过相同函数合并，默认 fast；`standard` 独立关闭该优化。fast 保留完整调试信息，可能增加二进制大小；Release 不受影响，其他平台保留原链接行为。该选项通过开发入口与 runner 一致传递，不改变依赖包的 ABI 或复用主工程的 C++17 库。

<a id="boost-planning-statistics"></a>
测试声明按模块维护在 `modules/*/tests/registration/`，跨模块夹具在 `tests/registration/`；根 CMake 仅按原执行顺序调度。runner 的测试选择与目标发现通过 `scripts/cmake_test_sources.py` 读取同一批项目注册源，不执行 CMake 来推测测试，也不因移动声明而缩小可选范围。metadata 的独立 CMake 入口现归 `modules/catalog/service/`。

## 规划统计的固定 Boost 头文件

native 准备包含 Boost 1.84.0 standalone Multiprecision/Config 头文件快照，用于 Catalyst 规划统计计数；不改变现有 DuckDB/PG/gRPC 封存依赖包的身份。固定模块提交及 183 个源对象的 Git blob/大小见 [boost-headers.json](../../scripts/boost-headers.json)，许可证见[来源说明](../../third_party/boost/README.md)。该依赖不用于 frontend-only 或 metadata 单独构建。

`prepare_dev.py` 和 runner 自动调用固定配方，默认通过统一组件发布器取得只读 Boost 包，以 `LEMO_BOOST_ROOT` 传给 CMake；缺包时才在本 checkout `.deps/test-runner/` 准备并发布。`--dependency-reuse off` 保留 checkout 内安装。每个源对象先核对大小和 Git blob，安装原子发布后保存源/输出 SHA256 回执；复用逐字节核验，额外文件、符号链接或损坏目的目录拒绝并保留。`boost_headers` 是离线来源/安装合同测试。

默认从统一材料目录中逻辑项 `boost.tar.bz2`（固定 Boost 1.84.0 完整源归档）提取所需头文件和许可证，并对全部 183 个对象继续核对 Git blob/大小；不编译完整 Boost SDK、不修改原归档。也可通过 `--cache-from` 只读导入已有固定源对象；显式 `--downloads-dir` 不回退其它下载目录。默认安装不逐文件访问 raw GitHub/API；缺项、错误对象或损坏归档在构建前失败。`boost_headers` 及 `native_preflight` 覆盖离线安装、冷输入、缺项和拒绝边界。

<a id="repository-downloads"></a>
## 仓库内固定下载材料

本地依赖准备默认使用当前项目的 `downloads/`。首次用到某个归档时，已有文件先核对固定大小及 SHA-256。若只有 Git LFS 指针，或归档缺失但 Git 索引中有对应指针，runner 核对指针与清单后通过 Git LFS 补齐该对象，再校验内容并原子写入本地材料目录。展开并校验成功后，只同步对应材料的 Git 索引状态，避免 LFS 指针展开被误报为修改；索引中的指针与待展开材料不一致时拒绝准备，保留已暂存变更。已展开且校验通过的 LFS 材料在本地准备阶段也同步索引状态，支持旧材料和索引锁冲突后的重试；纯检查及显式外部材料目录不更新索引。内容损坏或来源不符时保留原文件并报错。此行为适用于 `prepare_dev.py` 和 `run_tests.py` 的本地依赖准备。使用 `--offline` 可禁止这一步的 LFS 获取，纯检查、纯编译、仅执行及 nightly 也不自动获取。归档的来源、固定 SHA-256、大小和路径记录在 `downloads/manifest.json`。

选择 `repository_downloads` 时，普通准备阶段展开并校验完整材料清单，随后工程检查只读消费。
`--offline` 和显式外部材料目录仍禁止自动获取；`--execute-only` 不补料。
材料缺失或损坏在准备阶段明确失败，不通过跳过清单项取得通过结果。


`prepare_dev.py` 和 `run_tests.py` 均接受 `--downloads-dir /absolute/materials`，通过 `LEMO_DOWNLOADS_DIR` 将外部材料目录传给子进程。显式指定的材料目录按只读输入使用，缺项立即报错。解包、安装和编译输出仍归当前 checkout 的 `.deps/`、`build/`。工具发行包可从 `downloads/tools/` 引导安装 Git LFS。

`prepare_dev.py`、runner 环境准备及对应 bootstrap 自动从该目录取得 DuckDB/httpfs、gRPC、PostgreSQL、Iceberg/Arrow、libhdfspp、Rust 工具链/crates 和 HDFS Git bundle，沿用各 bootstrap 原有固定摘要及安装回执校验。下载目录是只读输入，材料复制/解包/构建仍在当前 checkout 的 `.deps/`，保留其他 worktree 隔离。缺项、损坏、配方 pin 与清单不一致均立即报错，不回退外网。已有合格安装或编译制品仍优先复用；不为迁移材料目录强制清缓存或重复构建。

Python 准备使用 CPython 3.12（默认优先选择已安装的 `python3.12`，可显式 `--venv-python`），从 `downloads/python/` 以 `--no-index --require-hashes` 和固定 requirements 安装，禁止索引查询及版本检查。当前材料覆盖 macOS ARM64、Linux x86_64；其他平台或 Python ABI 需先将对应版本及摘要的材料加入清单。原生 HDFS writer 从固定 Git bundle 导入原始 commit 后，Cargo 在离线模式下消费完整锁定 vendor 源码，不访问 crates.io 或 GitHub。

`python3 scripts/run_tests.py --tests repository_downloads --list` 后执行同一选择，可核验全量归档和缺失/损坏/LFS 指针拒绝行为；`--tests repository_downloads_python` 经 runner 在自己的隔离 Python 环境验证本地 wheel 安装。不运行引擎或 SQL。远端 nightly 只使用宿主机的一份固定材料目录：站点 `downloads_dir` 默认 `remote_parent/lemo-downloads`，也可用 `--nightly --downloads-dir /remote/materials` 覆盖（此时参数是远端宿主路径，不是本机路径）。首次可显式执行 `python3 scripts/build_package.py --initialize-downloads`，仅允许默认共享路径不存在且使用本仓库展开的材料。入口在本地和远端分别校验清单文件，独立暂存后无覆盖发布，并在打包目录记录 `downloads-initialized.json`。已有目录或冲突时停止。材料更新时补齐归档并更新清单；nightly 不自动重传材料。源码快照只保留下载清单、Python requirements 和说明，排除归档/wheels/crates；准备前先核对远端清单与当前项目一致，再以只读 `/downloads` 挂载，容器内经同一个 `--downloads-dir /downloads` 读取。缺目录或清单不匹配直接停止，已有材料继续逐个验证固定摘要。大文件通过正式 Remote 以至多 16 MiB 的块传输，每块确认目标偏移与长度，共享原有的按大小计算的总时限（默认最低 300 秒），但不再以延长时限替代材料复用。更新依赖时同时修改原 pin、归档及清单，不将安装目录、对象文件、凭据或测试数据加入此目录。

## 选择范围与模式

`--suite ut|it|e2e` 按行为边界选择测试，`--suite check` 选择静态、编译/链接、文档和来源一致性等工程检查。`tooling` 是责任域；`--suite tooling` 保留历史工程入口范围，可跨多个行为层级及 check，不能与三个行为层级相加计算覆盖。`--suite all` 包含上述入口，远端与专项的显式选择限制保持。分类规则见[测试架构](README.md#按边界分层)。

所有 Python 辅助入口和 check 均由受管 pytest 执行并写入 case 报告。纯 API fixture 仍由原编译器和链接器验证，pytest 只执行已构建的原二进制，不给 fixture 增加框架链接依赖。必须保持解释器身份的入口由 pytest 调用原受管 Python 工作流，按整个工作流报告。仅文档或模块边界检查会准备 pytest 环境，不因此准备引擎依赖；API 编译合同仍准备其原有构建依赖。

普通 runner 执行按 UT → IT → E2E → check 顺序推进。每层包含本次选择的 main、metadata 和辅助入口，全部结束后才进入下一层；空层跳过。`--suite all` 不再混合调度不同层级，同层 CTest 仍使用原 `--jobs`、资源槽位、串行声明及超时，准备和构建继续按完整选择统一完成。普通测试失败会记录并继续后续层，取消或执行异常停止推进。报告记录各阶段状态和耗时，各构建目录的 JUnit XML 按层分别保存，避免后续阶段覆盖前面的证据。

Iceberg SQL DDL 的受审 CREATE/ADD COLUMN 拒绝 case、普通固定种子读取/EXPLAIN/事务拒绝、终态读取故障及旧版读取兼容、分区读取/布局/准入与 COW 只读/拒绝白名单 、resident 受审只读 helper 家族（含条件 DECIMAL、量化子查询、窗口帧、生成器、LAG/LEAD、窗口值/排名及表达式关联）、类型、会话/协议白名单、普通查询/Describe/参数/扩展描述符、分布式读取/优化器/AQE、可复位的局部 DDL/UDF，以及 PG oracle 子查询/需求家族，Catalog 13 项分种子准入、Internal 只读/拒绝及 probe/Describe、Console 九项检查及 Spark INSERT 拒绝及独立目标写入检查按[共享夹具合同](README.md#共享环境与-case-隔离)在同一次 pytest 入口内复用服务，其他场景继续独立运行。COW 零行写入仍产生 Attempt 文件与 GC 回执，使用独立夹具，不进入只读种子池。环境只由本轮夹具创建；切换配置或进入独立场景前先关闭。`LEMO_E2E_SHARED_ENVIRONMENTS=0` 恢复逐 case 独立路径，仍使用相同入口和 case 选择，不改变断言或资源预算。报告保留环境启动及 case 分项耗时的链接；相关 `e2e_shared_environment` UT 通过正式 runner 选择，验证夹具所有权、白名单、清理未知时停止复用和状态污染拒绝，不启动 PG 或计算服务。

<a id="iceberg-read-fixtures"></a>
本地自动重写的独立进程和内嵌模式各跑四个布局，每项使用独立夹具。选择器每轮只查询一个命名空间的待办，因此这两组将单文件输入和重写目标一起放在 `dates`，并检查输入表头不变。前三个布局在确认低于阈值的快照后仍等两次 `dates` 轮询，验证同一快照只预览一次。多列分区布局直接验证重写结果。

模拟 HDFS 的 `pg_hdfs_iceberg --case hdfs_result_disk_replacement` 停掉 Catalog 并保留 `data/`、移除 `tmp/`，更换 Master、两个 Worker 和 PG 的本地目录后按原 ID 导出。代理把恢复页长限制为一条，先向 Master 返回重复游标并要求启动失败，再重启并逐项核对 Master 和 Worker 的清单。同时检查实例目录、PG 日志回收和符号链接保护。PG 只复制 conf，检查错误的密码文件权限被拒绝，再用错误密钥确认无法覆盖 Catalog，再验证角色继承、跨角色列授权、默认权限、函数撤权、视图依赖和自引用拒绝、初始化锁和中断清理、回滚、已提交数据、写入和 DDL 回执。另暂停结果清单恢复和 PG 投影发布，检查成员查询和结果 RPC 的恢复门禁与 DDL 确认顺序。`publication_receipt_without_manifest` 覆盖终态交接压缩后原回执确认，Begin、Seal 和 Commit 中断场景覆盖未决记录保护。模拟 HDFS 的 create_published_restart_recovery 与 add_column_recover_after_frontend_restart 还会重建 PGDATA。 `pg_hdfs_iceberg_auto_rewrite_worker_proof` 核对保护端口占用、复制身份和注册前退出。 `deployment_common_s3_warehouse` 用 S3 夹具验证换盘重开与到期清理。

模拟 HDFS 的 `pg_hdfs_iceberg_auto_rewrite_unsealed` 在文件创建中暂停 Worker，移走 Master 目录，逆序排列预览。要求旧参与者退出前保留读取保护及原操作，退出后放弃未封存操作并只发布一次替代合并。

模拟 HDFS 的 `pg_hdfs_iceberg_auto_rewrite_mode_recovery` 在封存后杀停 Master，移走原目录，用相同服务地址和新目录从 Catalog 恢复。重放响应丢失后再次重启，要求原操作只发布一次且追加数据保留。

原 Master 实例目录下的模式切换恢复 `pg_iceberg_auto_rewrite_mode_recovery` 只静态注册已创建的 `orders`。选择器列举 `local.missing_namespace` 收到 `NOT_FOUND` 后，夹具才追加第三个同分区文件，并核对待恢复日志中的 `managed:auto:native_crash` 和原操作 ID。观察缺失映射与等待提交共用 35 秒等待预算。两次 Master 故障分别覆盖已封存写入的恢复和提交回执丢失后的重放。

本地和模拟 HDFS 的七个具名 identity 分区 DDL 用例各自独立启动，只绑定 `business.input`，保留空写入、分批追加和 `dates` 下的分区校验。它们不准备无关的 `orders`、`sql_created` 和 `sql_created_peer`。

本地 `pg_iceberg_sql_ddl` 和模拟 HDFS `pg_hdfs_iceberg_sql_ddl` 中列入 `LOCAL_DDL_INDEPENDENT_CASES` 的用例各自启动服务，保留空写入、分批追加及三行输入核对。它们跳过分区用的 `dates` 和跨命名空间检查用的 `sql_created_peer`。其中 CREATE 用例准备 `sql_created`，只绑定 `business.input`，其余用例保留 `orders`，包括 DROP 权限检查所需的源。共享 DDL 的表和命名空间保持不变。

Iceberg 夹具通过 SQL 准备托管输入。只有旧 Schema 写入候选、真实 HDFS 分区恢复、GC 和 Manifest 重写需要额外的 `source.parquet`，同一夹具按需生成一次。

以下场景在 PG 初始化期间依次启动 Worker 并加载 PyIceberg，三项都成功后才启动 PG。

- 本地 identity 分区 DDL、上述独立 DDL、具名读写及共享的 COW、普通种子读取和 Range 组。
- 模拟 HDFS 的具名 DDL（含准入组）、具名读写及共享的 `basic:empty` 和 `basic:seeded` 组。夹具仍先验证错误配置被拒绝及同目录重新启动，并在启动 PG 前配置 PyIceberg 的 HDFS 路径映射。

未按用例筛选的完整脚本、恢复专项及真实 HDFS 保持原有准备流程。`timing.json` 的 `worker_start_frontend_init_oracle` 记录这段重叠墙钟。比较优化前后的总耗时应使用包含进程启动和导入的 pytest 或 runner 测试时间。

在 `pg_iceberg` 和 `pg_hdfs_iceberg` 中，`--case prepared_empty_append` 先执行原 `prepared_filtered_append` 的单行追加，再核对空追加的行数、表头和数据。`--case publication_receipt_without_manifest` 先执行原 `publication_receipt_replay` 的回执重放，再临时移走 manifest list，确认能凭回执重放，恢复文件后核对数据。两个原短用例不再单独注册。真实 HDFS 入口 `pg_hdfs_iceberg_real` 的选择保持不变。

`pg_iceberg` 和 `pg_hdfs_iceberg` 默认各为[连续注册的六个读取场景](README.md#共享环境与-case-隔离)启动一次 `basic:seeded` 环境。Range 自连接使用 `--query-join-strategy shuffle` 保留分布式排序准备路径，避免小表广播后改走单分区排序。该策略适用于 `basic:range` 共享组、独立的 `read_range_close_journal_restart` 及关闭共享后的 Range 单例。模拟 HDFS 的普通读写入口不包含 Range 用例。

`read_range_preparation_cancel` 在 Worker 暂停期间核对取消请求与读取身份，恢复后验证 PG 返回 `57014`、原读取已中止、读取日志排空且会话可继续查询。PG 可能在执行退出前用完释放重试。夹具确认同一执行的取消终态后，如尚无释放记录，就用该执行对应的 `request_id` 调用 [ReleaseQuery](../reference/protocols/frontend-master.md#consumer-submit-documentation-drift)。无论由谁释放，原 40 秒预算内都必须观察到同一执行、同一请求的 `query_released`。该用例保留默认消费租约，耗时不代表失联消费者自然到期的回收延迟。

本地完整 SQL DDL 入口使用 `python3 scripts/run_tests.py --tests pg_iceberg_sql_ddl --build-type Release`。除准入拒绝外，显式纳入的正常 CREATE、局部 ALTER 和发布冲突 case 也复用同一服务基座；准备、对象回收、终态历史与失败退出遵循上述共享夹具合同。注册中先连续运行共享 case，再关闭宿主执行独立恢复流程；`--case ID` 仍可只运行其中一项，报告保留其独立结果及分项耗时。HDFS DDL 保留原有入口和分组。

<a id="iceberg-schema-recovery"></a>

`pg_iceberg_schema_recovery` 仅运行完整 Schema 演进及恢复流程；`pg_iceberg_create_recovery` 仅运行原 CREATE recovery-only 流程。DROP 与普通 CREATE 的具名覆盖仍由 `pg_iceberg_sql_ddl` 承担。

本地 `--tests pg_iceberg_sql_ddl --case optional_column_schema_change` 验证空表和已有数据时的可空列变更，检查原字段及快照保持不变，并用 SQL 和 PyIceberg 核对旧行补 NULL、新行显式 NULL、空字符串和普通文本。需要完整的 Schema 故障恢复覆盖时，运行 `--tests pg_iceberg_schema_recovery`。本地具名加列用例不再重复执行这条故障链。模拟和真实 HDFS 的同名用例、未指定 DDL case 的完整脚本流程仍执行原故障链。用例注册及资源预算不变。

`pg_resident_protocol_recovery --case worker_replacement` 与 `pg_native_lifecycle_recovery --case replace_killed_worker_during_query` 共用测试专用 Worker 可执行程序；它复用真实 Worker 与默认注册参数，在测试显式布防后，通过已有状态回调等待真实 Attempt 进入 running，并同步暂停进程。测试确认进程已停止后将其杀掉，启动普通生产 Worker，校验原 PG 查询的结果、替换 Worker 的执行计数及查询清理；上述两个具名 Worker 替换用例将测试 Master 成员租约设为 3000 ms（原生生命周期仍支持整族选择时使用该配置；resident-lifecycle 整族选择保留默认租约），Worker 按注册回执自动调整心跳；其他用例及生产默认租约不变，Task 超时不变。正式选择为 `python3 scripts/run_tests.py --tests pg_resident_protocol_recovery --case worker_replacement --build-type Release`。分项耗时与被杀 Attempt 身份写入本次报告的 `pytest/*-worker-replacement.json`，其范围不含初始数据/服务准备和最终夹具退出。

`pg_correlated_slice_errors` 的两个 LIMIT 0 ACL 用例与同族其他已审核用例复用服务，每次使用新会话，清理本次创建的角色、函数及授权，并核对 PG 目录与权限快照；状态不一致时停止复用。已审核 correlated-slice 选择仅创建、导入和绑定 `items` 受管种子表，不准备 TPC-DS 表；公共本地 oracle 小样本生成保留。未知 case 或其他测试族沿用完整准备，不通过缺失依赖缩小验收。

`parameter-acl/cached_column_revoke`、`expression-exists/zero_limit_still_checks_column_permissions`、`lag-lead/cached_function_permission_revocation` 与各自同族用例复用服务。三者保留列或函数权限拒绝断言，恢复授权后通过既有独立结果 oracle 验证继续执行，并清理自有角色、prepared statement 及参考会话设置；LAG 的 PUBLIC 函数授权在失败退出时也恢复。三个测试族的共享 case 前后核对 PG 目录与权限快照，内置函数范围包含 `lag`。`parameter-acl` 两个已审核 case 仅导入和绑定 `items`，未知选择仍完整准备；`expression-exists` 与 `lag-lead` 的种表按下文依赖集合准备，不调整样本数据规模或超时。

原生窗口的 `prepared_window_read_permissions`、RANGE 的 `prepared_range_permissions`、窗口值的 `prepared_window_function_permissions` 与统计聚合的 `cached_statistical_function_permissions` 复用各自同族共享宿主。四例保留缓存计划撤权后的 `42501`，恢复授权后用既有独立 DuckDB 行袋/数值 oracle 核对结果；退出清理自有角色和 prepared statement，函数 PUBLIC 权限在失败时也恢复。四族共享 case 前后核对 PG 目录与权限，内置函数快照包含 `lag` 与 `stddev_pop`。各族按下文 `SHARED_HOST_SEEDS` 准备所需种表，超时设置不变。

多参数 COUNT、regr_count、GROUPING SETS 的具名缓存撤权用例及 generate_series 的 execute/LIMIT 0 两个撤权用例复用各自同族宿主，前后检查 PG 状态。角色、prepared statement 及 PUBLIC 函数授权按自有对象和恢复责任在异常退出时清理；保留 `42501`，恢复后用独立 DuckDB 数值/行袋 oracle 或既有显式序列结果验收。多参数 COUNT 的参考查询显式排除任一参数为 NULL 的行。函数状态快照包含 `count`、`regr_count`、`generate_series`；两个权限组别名仍独立执行，超时不变；受管种表准备采用下文的最小集合。

已审核 COUNT 与 GROUPING SETS 的共享选择仅准备 `native_values`、`native_empty`；生成器仅准备 `orders`。按场景处理器及已注册用例维护种表白名单，未知选择完整准备，原独立权限组别名不进入共享。十二个 `column_*` 及同族已审核的二十个角色、会话身份、表权限/撤权用例共用专用 orders-only Resident 宿主。每例保留原 libpq 结果/错误码/命令标签及事务身份断言，退出关闭 reader、回滚未完成事务、恢复控制连接身份、清理本例角色授权并恢复 `pg_hba.conf` 字节与重新加载配置；PG 状态围栏仍逐例检查。SCRAM 错误密码认证用例保持独立，私有宿主拒绝其他 case；未知和整族选择保留完整种表准备。

<a id="resident-policy-pool"></a>

[共享清单](../../scripts/resident_shared_cases.py)中的 `shared_replay_policies` 按用例选择宿主内可复用的 CLI 重放服务。本段列出的分布式测试族每种策略使用一个 Master 和两个 Worker。全局窗口、分区窗口、分布式排序、集合运算、子查询和生成器的常规重放使用 `--aqe off`。分布式 LIMIT 额外指定 `top-n=off`，分布式聚合分别保留 `--state-aggregates on` 和 `off` 两种策略。仅做 PG 检查的用例不启动重放服务。

上述测试族中，读取独立 Worker 日志、切换其他策略、仅检查 Explain 或预期 CLI 执行失败的用例不复用策略服务。进入这些用例前先回收已有池，之后按需重新启动。各用例保留计划和结果断言，需要运行计划时按查询 ID 读取。每例完成后按 ID 释放成功提交并取得回执的 CLI 查询，等待基础服务和重放服务空闲。固定策略或追踪配置失配、清理失败时停止复用。服务日志保存在宿主的 `policy-pool-<代次>`，查询结果和计划证据按 case 隔离。固定策略池与 TopN 采用相同的计时和记录格式。

原生排序的 `pg_native_query_ordering_distributed` 和 `pg_native_query_ordering_cte` 沿用每个重放 Master 一个 Worker 的配置。连续的默认排序用例共享一组服务，连续的 `distributed-topn=off` 用例共享另一组。切换前先回收前一组，同一时刻只保留一组。每个入口中唯一的 `distributed-topn=on` 用例仍单独启动重放服务。每例保留独立 PG 会话、参考结果、计划和输出目录，按查询 ID 释放并确认空闲。仅检查 Explain 的用例不进入共享重放组。

`offset_worker_coverage` 只重放能提供 OFFSET 输入阶段证据的 `offset_unordered`。`window_worker_coverage` 和 `set_worker_coverage` 只重放参与双 Worker 断言的分布式场景。按原查询和阶段身份检查两名不同 Worker 的发布日志，其他场景保留各自的具名测试，整族执行仍覆盖全部查询。

`distributed-topn` 已审核共享用例在宿主内复用同策略测试 Master/Worker；每例仍释放 CLI 查询、确认查询与 Worker 空闲，失败丢弃宿主。同一池最多四种策略，AQE 配置改变前先回收旧池，不扩大原四策略峰值；服务在宿主退出时统一清理。`policy_preparation` 单独计时，`policy-pool.json` 记录池代次和端点供核查复用。

Join 的 `prepared_outer_join_and_permissions`、Join tree 的两个 `prepared_join_tree_revoke_*` 和 scope 的 `prepared_scope_and_permissions` 在每次真实 reader 执行成功后撤销 `orders` SELECT，保留原 EXECUTE/EXPLAIN `42501`，恢复授权后用独立 DuckDB 有序参考校验原 prepared statement；退出回收自有角色、授权和 statement。Join reader 同时保有 `native_values` 权限，避免由其他表缺权掩盖目标撤权；四例复用各自同族宿主并逐例核对 PG 状态，Join tree 权限组别名仍独立。已审核 joins/join-trees 仅准备 `orders`、`native_values`、`native_empty` 三张种表，scope 的审核选择仅准备 `orders`、`native_values`、`native_empty`、`native_hot`；未知选择完整回退，数据与超时不变。

`native-query-scopes/relation_alias_binding` 沿原 DDL 流程检查类型不匹配 `0A000`，恢复类型后核对行袋，退出删除自有临时外表；现与同族用例复用服务，PG 状态围栏确认临时关系与授权已恢复。已审核 `resident-relations` 仅准备 `orders`、`items`、`money`、`floating`；`resident-windows` 在这四张基础表之外保留固定 Q12/Q49/Q51/Q63 依赖的九张 TPC-DS 表。声明含 TPC-DS 表时仍沿原样本构造准备完整本地参考，只裁剪受管创建、导入和绑定。保留原样本、结果/类型/NULL/顺序/边界断言及双 Worker 检查和退出 drain。未知选择保持完整准备。

[Resident 共享清单](../../scripts/resident_shared_cases.py)中的 `SHARED_READ_SEEDS` 按族声明受管种表集合，适用于共享宿主和清单内的单例。只用 `business.items` 或内联数据的场景统一绑定 `items`。分布式聚合还绑定单文件的 `aggregate_single`，集合运算还绑定 `native_values`，聚合需求检查保留 `orders`。其他已审核场景按需绑定订单、金额、日期或 JOIN USING 的来源表，均跳过无关的 TPC-DS 表。未列入同族共享清单的具名选择沿用原有准备。独立 PostgreSQL 参考会话、DuckDB 参考数据和逐例结果及错误检查保持不变。

同一清单的 `SHARED_HOST_SEEDS` 只用于共享宿主启动，按测试族准备所需受管表的并集。原生类型、参数和标量检查按需使用 `orders`、`items` 和 `native_values`。整数、时间、BYTEA、UUID、条件 DECIMAL 和量化子查询保留各自的类型样本。窗口帧、延迟偏移、分数排名和 slice 族保留 `items` 绑定。独立启动、二进制协议恢复和未列出的测试族沿用原有准备方式。

原生聚合、集合运算、RANGE、窗口、排序和连接键测试按 `SHARED_HOST_SEEDS` 导入和绑定所需表。排序与窗口值保留 `window_cte_split` 的两个输入分片。连接键和聚合执行的显式连接策略还会核对 `orders` 和全部原生输入文件的注册路径，因此保留这五张表。独立参考查询仍使用原始 Parquet 文件。

多参数 COUNT 的三个 E2E 入口按连续参数个数合并为具名用例。普通聚合与 DISTINCT（4–99）每组 4 列，窗口（2–100）每组最多 8 列。每个参数个数占一列，逐行核对列数和结果。DISTINCT 通过物化 CTE 构造含重复元组和 NULL 的六行输入。原来的单个参数个数 ID 改为范围 ID，例如 `python3 scripts/run_tests.py --build-type Release --tests pg_native_query_counts_arity_window --case window_arity_98_to_100`。分组范围见 [COUNT_ARITY_BATCHES](../../scripts/resident_shared_cases.py)，NULL 位置、重复元组、空输入、超限拒绝及协议场景仍单独注册。

原生查询的订单自连接参考结果只在需要时由 DuckDB 计算，同一用例的结果比较与 EXPLAIN ANALYZE 行数检查复用该结果，跨用例不共享。窗口帧 GROUPS 的同值组按原始 Parquet 的布尔键及 NULL 顺序构造，仍以独立公式逐行核对 PG 聚合结果。其他窗口帧用例跳过这项输入准备。

`lag-lead` 和 `window-values` 的共享环境按[用例组及表清单](../../scripts/resident_shared_cases.py)准备受管表。普通组只导入和绑定 `items`、`money`。`pg_lag_lead_typed` 另需 `small_numbers`、`real_numbers` 和 `floating`，`pg_lag_lead_native_types` 只需十张 `lag_*` 表。`pg_window_values` 使用 `items`、`money`、`small_numbers`、`real_numbers` 和含 `lag_double` 的十一张类型表。组别参与共享环境匹配，宿主拒绝跨组用例。独立运行仍按原测试族准备，未知用例不进入共享环境。

已审核 `expression-exists` 仅创建、导入和绑定 `items`。`resident-values` 保留五张基础表（`orders`、`items`、`money`、`floating`、`date_values`）和固定 Q71 的六张来源表（`web_sales`、`catalog_sales`、`store_sales`、`date_dim`、`time_dim`、`item`）。仍按原完整本地样本构造独立参考，Q71 原 SQL、SHA 和类型保留；未知选择完整准备，全部具名结果/类型/NULL/顺序/错误及权限断言不减。

`pg_distinct_on_protocol` 的 `hidden_order_permission_and_cached_revoke` 与同族已审核用例复用服务；权限撤销仍检查隐藏排序列与缓存计划的 `42501`，恢复列权限后用独立 DuckDB 结果核对再次执行，并在退出时清理自有角色及 prepared statement。共享 case 前后核对 PG 目录与权限快照。已审核 `distinct-on` 选择只创建、导入和绑定 `items`、`using_left`、`using_right` 三张受管种表；公共本地 oracle 小样本生成保留，未知选择沿用完整准备。

`pg_native_query` 的四个 `bind_function_revocation_*` 用例复用服务，关闭独立 reader 的事务/Portal、恢复内置函数 PUBLIC 权限并清理自有角色；native-query 共享 case 前后核对 PG 状态快照。四个用例使用独立的共享宿主配置，仅导入和绑定 `orders`；五个 `revoked_join_*`、`revoked_scan_*`、`revoked_function_execute` 用例使用另一个仅含 `orders` 的共享宿主配置，逐例恢复权限、清理自有 prepared statement 和角色，并验证恢复后可以继续执行。整族其他共享用例仍保留完整种表；两个权限组别名保持独立执行。

### 手动原生分配诊断

`native_allocation_probe` 是需要显式输入的诊断程序，不注册为 CTest，
不属于 UT/IT/E2E 或 check，也不进入 `--suite all` 的计数。
通过原准备入口只构建工具并保存制品回执：

```sh
python3 scripts/run_tests.py --tests module_boundaries --prepare-target native_allocation_probe --prepare-only --build-type Release --build-jobs 4
```

`module_boundaries` 在这里用于选择正式主工程配置；`--prepare-only` 不运行测试。
构建成功后显式执行诊断程序，例如读取调用方提供的编码计划及其 Stage：

```sh
LEMO_DIAGNOSTIC_PLAN=/absolute/plan.txt LEMO_DIAGNOSTIC_STAGE=39 LEMO_DIAGNOSTIC_OUTPUT=/absolute/fresh-output build/test-runner/native_allocation_probe
```

默认 `LEMO_DIAGNOSTIC_MODE=dump` 导出片段及原生逻辑子树。计划、Stage 和诊断输出
由调用者指定；没有计划或原生 Shuffle 专项选择时返回错误，不产生“跳过测试”。
`LEMO_DIAGNOSTIC_NATIVE_SHUFFLE`、`LEMO_DIAGNOSTIC_NATIVE_BUCKETS` 和
`LEMO_DIAGNOSTIC_WORKER_NATIVE_SHUFFLE` 仍可分别选择原有自带输入的诊断模式，
其值为尚不存在的输出目录。观测结果不计作自动 IT 验收或性能收益证明；
普通回归继续使用已有原生规划、Shuffle 和 Worker 合同测试。

### 本机测试资源采样

显式添加 `--sample-test-resources`，在每个所选执行层记录 runner 子进程树的 CPU 时间、RSS 和进程数。依赖准备与构建不计入；共享夹具的启动、case 执行和清理均计入。原始样本写入报告目录的 `resources-<layer>.jsonl`，汇总位于 `report.json` 的 `execution_phases[].resources`。一次选择多个入口时只报告整层进程树，不能将层峰值归给某个入口；需要单项归因时单独选择该入口。

采样通过本机 `ps` 每次观测后等待约 100 毫秒，包含观测开销；RSS 求和可能重复计算共享页，并非唯一物理内存。CPU 是已观察进程累计值，短命进程、退出前未采到的尾部和脱离父链的进程可能遗漏，因此不是精确总 CPU。采样错误写入汇总，不替代测试结果；无样本或有错误时不能认定资源测量完整。此开关不改变槽位、线程、内存预算或超时，不提供硬隔离，也不自动用于远端或 nightly。

<a id="local-ut-defaults"></a>
### 本机 UT 执行约定

当前开发机（macOS、10 个逻辑 CPU、16 GiB 内存）的日常 UT 默认显式使用测试并发 2、构建并发 2：

```sh
python3 scripts/run_tests.py --suite ut --jobs 2 --build-jobs 2
```

精确选择 UT 时沿用这两个并发参数。用户显式指定时可以覆盖；其他机器、远端和 nightly 不继承本机约定。此约定不修改 runner 无参数时按资源计算的默认策略，也不提供 CPU／内存硬限额；资源紧张时应降低并发。

该组合已完成一次全量 UT 验证。并发 4 的完整运行曾使 `catalyst_query_ingress` 达到原有 30 秒上限，并发 2 时该项用时 23.21 秒；这些观察仅支持本机的保守执行选择，不证明最优并发或稳定性能收益。不调整测试超时、数据规模、资源权重或故障强度来适配此约定。

<a id="aqe-it-shared-fixture"></a>
### IT 共享夹具

普通语义夹具使用 `tests/support/semantic_call_site.hpp` 的 `LEMO_TEST_SEMANTIC_CALL_SITE()` 提供 native-safe、无捕获的文件/行号来源，避免每个派生 RDD 重复解析本机调用栈；Aggregate、AQE、Join/Gather、Window、Range、Limit/CollectLimit/TakeOrdered、Union、Coalesced 和 LocalTable 执行夹具使用同一 helper。已有具名 `set_call_site` 仍可覆盖来源。新增语义夹具沿用该入口；若测试职责是调用栈或来源传播，明确使用真实采集或专用来源，不套用语义 helper。生产采集、Read Planning 真实栈断言、请求来源隔离、RDD inline-stack 指标及 PG E2E 服务入口保留原路径；这不表示这些入口都需要或都不需要符号化。Read Planning 等已有轻量回调仍保留。诊断这些链路时可在 runner 前设置 `LEMO_AQE_CHAIN_TIMING=1`，逐轮记录准备、初始规划、边界合同、结果工厂与拒绝检查、协调器创建、执行、oracle/断言及清理的互斥区间。该开关默认关闭，计时输出不是无观测性能成绩；恢复失败分支未单独拆出 oracle 和清理阶段。

`native_rdd_sample_aggregate`、`native_rdd_sample_count_star`、`native_rdd_sample_count_value` 和 `native_rdd_sample_count_other` 显式使用 4 个聚合 Shuffle 分区，并检查降低后的每个 Stage 不超过 4 个 Task；它们验证小数据的跨分区语义，不承担默认 200 分区的规模验收。独立的 Sample 采样入口及生产默认配置不因此改变。

Sample 组合夹具可设置 `LEMO_SAMPLE_TIMING=1`，记录输入准备、并行规划墙钟、Worker 准备、协调器准备、实际执行、结果读取及显式清理；分别列出两个规划 profile 的累计耗时、oracle 耗时和 SQL 数量。profile 相互重叠，oracle 也嵌套在其中，不与总墙钟相加。`measured_wall` 截止汇总打印前，不包含随后局部对象的自动析构；失败路径不输出完整统计。该开关默认关闭，诊断轮次不作为无观测性能成绩。

同一准入组至少选择两项，且每项原 `PROCESSORS` 已占满本次 `--jobs` 预算时，runner 才启用 run-local 共享夹具。资源有剩余时保留原并行路径，避免共享批次串行化或阻塞其他测试。准入表统一维护在 `tests/support/it_shared_cases.def`，C++ 夹具和 Python 适配共同消费；当前包括 AQE Source Driver/Extended Source Chains、Gather Join、Gather Sort、Aggregate、Aggregate Window、Sample/Generate、普通 Range、RDD Source、AQE 私有执行及 Range Preparation 共十个资源组。完整核查状态归[IT 台账](it-fixture-reuse.json)。

共享组在独立 CTest 批次执行，原入口名称、GoogleTest 场景结果、`PROCESSORS`、`RUN_SERIAL` 和每入口 300 秒超时保留。单项选择、不同数据组以及 `LEMO_IT_SHARED_ENVIRONMENTS=0` 使用原独立进程路径；直接调用 CTest 不启用复用。多个共享组依次交给同一宿主实现，各组分别创建环境，不跨组保留服务。

IT/E2E 共用 `scripts/shared_test_environment.py` 的进程组、私有 socketpair 控制通道、状态、启动/关闭计时和回收实现，各自创建独立实例、进程及报告目录，不跨层共享服务。`scripts/it_shared_environment.py` 保留 IT 准入及 CTest 桥接；`scripts/e2e_shared_environment.py` 仅适配 E2E 启动模式、目录及超时，保留 E2E 准入、环境池和场景隔离。E2E 启动的 `preparing`/`ready` 共用一个总截止时间，case 的原超时和外围单一预算保持；IT 保留原准备预算。报告目录仍分别使用 `test-shared-*`、`e2e-shared-*` 前缀。`tests/support/shared_worker_fixture.hpp` 管 C++ 可选双 Worker、只读输入指纹、诊断与场景清理。沿用 E2E 的 JSON 场景/关闭信封及 `environment.json`、`seconds_by_phase` 格式，继承 FD 的 `LEMO_E2E_SHARED_FD` 为兼容保留。共享准备有独立的 300 秒总上限，`preparing` 消息不重置预算；随后每场景继续受原 CTest 超时约束。启动时间单独记录，不能只比较场景耗时宣称整体提速。
共享夹具异常退出时，只有子进程已确认退出且其自有 `environment-cleanup.json` 明确记录 `cleanup_confirmed=true`，才跳过对退役进程组的重复信号；信号与退出竞态中的权限错误也必须重新核对这两个条件。仍存活或清理未确认时保留强制回收与失败，不将权限错误视为清理成功。

RDD Source 与 AQE 私有执行组使用同一宿主的数据模式，不额外启动共享 Worker。RDD Source 直接读取共享固定文件；AQE 将固定输入复制到每场景私有目录，再保留原 Worker、file-backed 配置及恢复/取消生命周期。Range Preparation 只共用默认 Worker，各自输入、oracle 和规划 runtime 独立。

每场景保留独立查询、规划 owner 和输出目录；前后检查 Worker 未完成工作与固定输入指纹，排空异步诊断后检查场景日志及 stderr 中的清理未知状态。场景拥有的 Query 若曾返回 `draining`，夹具以原 Query ID 向本环境 Worker 重试 `close_query`，在 10 秒确认期限内取得成功并核对 Worker 排空后才回收场景目录；RPC 错误、超时和明确的清理未知仍失败，不把历史 `draining` 日志当作最终确认。失败或清理未知时停止该环境接纳后续场景，并停止后续组的共享复用；失败现场和环境报告保留。HTML 中每项链接同一环境证据及自身阶段耗时。恢复、取消、生命周期和缓存初始状态场景逐项核查后决定，不因具备 Worker 就强制共享。具体复用与清理结果以当次报告为准，接入本身不表示运行验收或已证明提速。

本地 `pg_iceberg_master_scan_typed_partitions` 和 `pg_iceberg_partition_key_operations` 按[共享夹具合同](README.md#共享环境与-case-隔离)分别合并完整类型裁剪组和分区键操作组的准备。多字段分区仍独立分组。单项选择沿用原种子，全部断言、数据、注册次序、串行限制和期限不变。

Iceberg 夹具启动时通过既有 `bind_test_source` 完成来源绑定：来源 DDL 查询仅对 SQLSTATE `08006` 且消息精确为 `lemo: metadata planning registry busy; retry` 的响应进行短暂等待及重试，使用新连接并共用原 45 秒绑定预算。映射 DDL 仅执行一次，其他错误、连接失败或预算耗尽明确失败。Resident 其他调用默认不启用重试，保留原单次行为。

### 增量验证使用现有入口

本地聚焦验证可直接执行。需要核对选择时，先加 `--list` 预览。下例使用同一个已注册的会话参数用例，执行时由 runner 复用当前 checkout 的依赖和构建目录。

```sh
python3 scripts/run_tests.py --tests pg_resident_session_guc --case guc_savepoint_rollback --list
python3 scripts/run_tests.py --tests pg_resident_session_guc --case guc_savepoint_rollback
```

只有依赖、源码及构建回执已匹配时才使用 `--execute-only`；源码改变后使用正常组合模式增量构建，不能跳过回执校验。构建参数保持与已有制品一致。

内置远端 nightly 准备已有固定 workspace，按构建镜像与当前 checkout 身份选择，通过 `sync_build_source` 更新变化文件并保留依赖、build 与 Ninja 状态。编译打包和远端原生测试共用 `snapshot_build_source`：按旧 manifest 仅传变化文件，HEAD 相同时不传 Git bundle，完整 manifest 继续校验未传文件；无旧 manifest 时使用完整快照。每次创建运行证据目录不等于重新创建编译目录；快照生成/传输仍与远端增量同步是两个步骤。正式远端编译打包使用 `python3 scripts/build_package.py`，它包含构建输入检查与发布打包，不能承诺只有 diff 传输。

当前没有通用的远端 `--tests ... --case ...` 容器执行入口；上述本地命令不自动转为远端执行。需要这一模式时在原 runner/远端模块中补齐，复用现有 workspace、用户与权限、挂载、资源锁和清理；不得临时拼接 SSH/Docker 脚本。选定 TPC-DS SQL 的远端 trace 使用本文现有专项入口。

PG resident 测试执行（含 `--execute-only`）与 `--check-only` 在依赖准备前拒绝 root；`--list`、仅环境、仅构建与 `--prepare-only` 不要求普通用户。frontend 初始化也在调用外部程序和创建目录前核对有效 UID、目标父目录可写性和已有 socket 目录的归属/可写性。`--user` 指数据库角色，不能切换操作系统用户；容器执行方须事先选好普通用户及可写目录。既有构建和依赖制品校验仍由 runner 完成，不自动降权或递归修改目录所有者。


`master_dispatch_timing` 是本地派发分段 mock：100/1000 个逻辑 Worker、真实调度与元数据编码、单个异步回复线程，不执行 SQL 或网络 RPC。默认输出阶段分位数；设置 `LEMO_DISPATCH_TIMING_OUTPUT` 为可写 CSV 路径可保留逐 Task 数据。还记录提交到最后预留/编码发送/模拟回执/控制线程running的时间、整批结果完成时间及同区间进程CPU时间和任务步数；另按running→成功状态→读取回调→确认回调→selected拆分结果推进等待（mock回调本身返回常量，不执行SQL/结果I/O）；CPU包含mock、计时回复线程和结果路径，不是Master独占CPU。channel缓存另以相同128项临时容量、三轮交替顺序比较无持有/有效对端持有的循环重建；不建立端点连接，也不将独立缓存微测量计入派发延迟或当作真实集群吞吐、网络延迟证据。

`master_batch_finalization` 是无网络、无调度/Worker线程的白盒验证：合法准备额度内，直接调用生产接纳函数，对照100/1000候选、1/16/64/256步预算和不同成功数；核对实际访问计费、拒绝项的均衡等待、未访问项的原有期限和pending资格。未访问项预置较早的重试期限，防止整批收尾被相同状态掩盖。真实资源接纳入口验证64/256项ready在1/256预算下零进展不自唤醒，释放真实发送额度后可以重新接纳，成功且耗尽预算时仍自唤醒，普通推进已耗尽预算时仍保留唤醒。另覆盖Attempt耗尽失败、前一TaskSet拒绝后剩余预算可供后一TaskSet使用、普通状态推进提前退出仍完整恢复已dequeue事件的期限；原收尾函数整批/单项五轮交替微测量只说明孤立helper成本。准备项持有现行额度；发送阻塞使用每Worker四项真实发送额度及旧协议不兼容候选，不执行真实RPC。`LEMO_BATCH_PROBE_OUTPUT` 可指定已存在目录，保存 admission.csv / finalization.csv；finalized列由生产访问前缀推导，未在热路径加计数器，未访问项期限断言独立防止多余收尾。该验证不代表端到端或远端收益。

`master_scheduler_events` 使用真实共享调度宿主、DAG事件等待和受控异步Backend，检查无事件时不刷新/查状态、通知先于等待、取消与停服、容量变化、Query锁与选择锁竞争恢复、执行/准入到期、唯一根Stage可选准备截止/移动期限上限、重算次数耗尽的失败交付以及Registry容量订阅；不执行SQL或物理多机通信。测试等待包含独立的有界观察期限，不能据此声称生产尾延迟或集群吞吐。

`master_result_progress` 直接运行 GoogleTest，按 `ResultHandoff` 和 `ResultProgress` 分别记录快照交接与结果推进用例。前者使用单线程结果池验证读取、兼容回退及确认复用同一快照，覆盖采样开关、非法父上下文、确认失败后的线程状态恢复，以及缺失快照、旧 Attempt 和旧注册代次在确认前被拒绝。后者是独立结果推进白盒 mock：同步测试所有者调用真实Query/TaskSet状态转换，使用四线程有界结果池、真实完成邮箱和测试宿主5ms有界通知等待；不派发、无网络或SQL。gate断言两个读取额度及确认串行标志占到future被控制线程消费；消费后立即按空闲容量通知依赖项，重复提示去重且不会唤醒整批任务，普通无资源变化的唤醒不改变既有期限。为排除偶然定时到期，确认通知断言在确认等待项没有周期期限后，再经真实future消费验证直接入队。覆盖退休、取消、detach、读取/确认失败、旧Attempt/轮次不被重新激活及迭代器清理；实际填满四线程结果池和256项队列时，入池拒绝等待容量通知而不立即通知整批依赖；跨TaskSet验证退休确认排空后将Query确认槽交给仍有效的同查询任务集。100/1000逻辑Worker均16槽，同样1024个已提交Task分别从成功状态、摘要或PreparedTaskResult就绪开始推进，各三轮；测试不再替生产补通知。`confirmed` 只说明预先准备好确认后的发布路径成本；不同预置阶段不能作为等价端到端加速或分摊重叠瓶颈百分比。`LEMO_RESULT_PROGRESS_OUTPUT` 保存逐轮CSV，区分回调执行与前置等待；同步结果驱动不等同生产宿主完整路径或真实I/O。

`transport_channel_cache` 在无网络条件下核对千对端、分域、并发创建、共享引用、回收和在途引用；`cluster_registry` 核对有效成员、重入、过期、失败注册与销毁的传输引用交接。

`transport_channel_reuse` 是默认 IT，使用单个本地 mock gRPC 服务，在两项临时缓存预算下检查可复用的两个回环端点、三个端点引起的淘汰重连，以及持有三个对端引用时的复用。服务核对真实请求和 TCP peer。

`transport_channel_reuse_scale` 是显式性能专项，使用单个本地 mock gRPC 服务、100/1000 个不同回环端口，在同为 128 项临时缓存预算下，比较无对端持有与 `retain_rpc_peer` 持有时的真实 TCP/RPC 复用；各工作集先预热，再执行 1024 次串行请求，交替持有/不持有顺序运行三轮。服务回复包含请求标签与实际 TCP peer；记录 channel 新建、同目标 peer 变化及逐请求耗时，不执行 Worker/SQL。测试在独立进程中将文件描述符软限额至少提高到 4096 以容纳千个监听端口与千对本地 socket，退出恢复原值；硬限额不足时报环境缺项。`LEMO_CHANNEL_RPC_OUTPUT` 可指定逐请求 CSV 路径。串行回环测试不证明多机并发派发吞吐，也不将 peer 不变视为绝对未重连证明。

```sh
# 跨层选择 pg_adapter（UT）与 transport_rpc（IT），省略 --suite 即使用 all
python3 scripts/run_tests.py --tests pg_adapter transport_rpc --list
# 准备依赖、构建所选目标并核对实际注册；不执行测试
python3 scripts/run_tests.py --tests pg_adapter transport_rpc --prepare-only
# 只读校验已准备的依赖、源码/配置摘要及注册快照；过期立即失败
python3 scripts/run_tests.py --tests pg_adapter transport_rpc --check-only
# 实际执行：自动增量准备和构建，不需要先手动 bootstrap 或 pip
python3 scripts/run_tests.py --tests pg_adapter transport_rpc
# 单个 SQL 场景，报告只声明该 case
python3 scripts/run_tests.py --tests pg_optimizer --case money_left_input
# 默认回归，包含独立元信息构建和默认辅助检查
python3 scripts/run_tests.py --suite all
# 工程检查与跨层工具集合。整组均包含需要原生构建的入口
python3 scripts/run_tests.py --suite check
python3 scripts/run_tests.py --suite tooling
# 只读预览正式入口产品行为
python3 scripts/run_tests.py --suite e2e --list
# 仅检查文档及检查器反例，不要求构建工具或引擎依赖
python3 scripts/run_tests.py --suite tooling --tests documentation
```

| 参数 | 含义 |
|---|---|
| `--suite ut` | 模块契约，含独立 metadata 的 UT，例如 `iceberg_store_unit` |
| `--suite it` | 真实交接，含独立 metadata 的 `iceberg_store` 和 `metadata_runtime` |
| `--suite e2e` | 正式入口产品行为及该层的辅助入口 |
| `--suite check` | 主工程和辅助入口中归为 `check` 的工程检查，含文档和编译、链接合同 |
| `--suite tooling` | 跨层兼容范围。主工程包含 check 及指定的行为测试，辅助入口按 [runner](../../scripts/run_tests.py) 的 `TOOLING_AUXILIARY` 名单选择，仍遵守专项显式选择规则 |
| `--suite all` | 默认范围，覆盖主工程、独立 metadata 和辅助入口。只按名选择的本地和远端专项不会自动运行，例如 `pg_resident_tpcds_local`、`transport_channel_reuse_scale`、`cluster_membership_gc` 和 `deployment_standalone`。最后一项还需 `--standalone-host`。缺少可选依赖不能用来缩减应注册的集合 |
| `--tests NAME ...` | 在所选范围内按名称精确过滤。拼错、层级不匹配或空集合都会失败。跨层选择可省略 `--suite`，例如 `--tests pg_adapter transport_rpc` |
| `--case NAME` | 只选一个支持该参数的入口，传入该入口声明的 case ID。脚本工作流按[注册声明](../../scripts/e2e_case_selection.py)解析，Spark SQL 另有具名场景表。报告只覆盖实际选择的用例 |
| `--spark-sql-regression-manifest PATH` | 与 `--tests spark_sql_grouping` 配合，可用 `--case upstream_sql_replay` 单选回放。使用 `scripts/spark_sql_inventory.py --file-index` 生成的清单，逐条对照 Spark 4.0.1 的结果值和输出列类型。有状态文件通过 CLI 的 `-f` 在同一会话中按原顺序执行。已确认无会话依赖的 `ceil-floor-with-scale-param.sql`、`inline-table.sql`、`cte-nested.sql`、`try_arithmetic.sql`、`try_cast.sql` 与 `try_aggregates.sql` 逐条启动会话，以核对中间的预期错误。逐条报告保存在本次夹具目录，回放失败时保留生成的 SQL 文件 |
| `--spark-sql-regression-input NAME` | 选择清单中的输入相对路径，默认 `linear-regression.sql`。当前夹具仅支持无需配置指令且能在单个 CLI 会话回放的文件，其他文件可能需要补齐夹具或比较器 |
| `--jobs N` / `--build-jobs N` | 分别控制测试资源槽位和构建并发；PG bootstrap 的 make 也遵循 build-jobs |
| `--rerun-failed REPORT_JSON` | 只重跑该报告的失败/跳过/未运行项；核对所属 checkout，保留原报告，产生新报告。具名 case 会保留 |
| `--build-dir PATH` | 默认使用本 checkout 的 `build/test-runner`。纯脚本和基础目标见[环境与隔离](#环境与隔离)，同进程宿主见[standalone 准备](#standalone-同进程宿主准备)。拒绝外部路径和已有未受管构建 |
| `--prepare-target TARGET` | 须选中主工程入口。用 `--prepare-only` 或 `--build-only` 追加构建制品（lemo、lemo_pg、cluster_membership_server_fixture、cluster_service_fixture、output_benchmark 或 native_allocation_probe）并将摘要记入构建回执；保留原测试选择，不追加其 Python 测试依赖。也可随 `--list` 预览或用于环境、材料准备及预检，这些模式不构建追加目标 |
| `--build-type TYPE` | Debug（默认）、Release 或 RelWithDebInfo |
| `--prepare-timeout SECONDS` | 单条准备/构建命令的等待上限，默认 7200 秒（2 小时）；不修改 CTest 既有超时 |
| `--report-dir PATH` | 本 checkout 内的新目录；不覆盖旧报告 |
| `--cache-from DEPS` | 可重复指定并按顺序读取多个来源。普通下载归档仅在目标缺失时复制；metadata 缓存内容不同时按既有规则改名保留旧文件，再复制当前来源。仍由 bootstrap 检查固定摘要，不修改来源，不复制库、构建或查询数据 |
| `--pg-deps / --duckdb-root / --extensions-dir / --test-python` | 显式只读复用安装。版本/摘要不匹配则拒绝，绝不向该路径执行安装或修复 |
| `--dependency-reuse auto/off` | 默认 auto，使用 worktree 外的独立依赖包；off 只使用当前 checkout 或显式路径，不能作为日常提速路径 |
| `--dependency-cache PATH` | 独立包缓存，默认 `~/.cache/lemo/native-v1`，也可由 `LEMO_DEPENDENCY_CACHE` 指定；禁止放在 Git 登记的任一 worktree 内 |
| `--dependency-archive PATH` | 缓存缺失时导入匹配本机平台/工具链/配方的 `.tar.gz` 依赖包，逐文件核验后发布，不编译依赖 |
| `--native-package-only` | runner 的仅依赖准备模式，须配合 native 选择和 `--prepare-only`；日常使用 `prepare_dev.py --dependencies-only` |
| `--grpc-prefix PATH` | 显式只读 gRPC 安装，核对完整构建身份和实际文件摘要；须使用 cached 模式，不匹配即拒绝 |
| `--venv-python PATH` | 用于新建隔离测试环境的 CPython 3.12；与只读 --test-python 互斥。默认优先探测 PATH 中的 python3.12 |
| `--java-home / --metadata-compiler` | 指定 JDK 17、独立元信息 C++23 编译器 |

有状态回放包含预期错误时，夹具通过 `--hiveconf hive.cli.errors.ignore=true` 保留会话，并按诊断语句编号对照 SQLSTATE 和错误条件。
预期错误后的结果仍须逐条匹配，诊断与结果分别读取。

UT/IT/E2E 的目标责任及现有入口映射见[测试架构](README.md#测试架构)。各层互斥，旧 `system` suite 已撤销；原名入口用 `--tests` 选择，不能将旧 system 集合视为新 E2E 集合。任一显式名称不属于所选层次即失败，即使同时有其他名称匹配，也不静默执行部分选择。

辅助 pytest 入口的入口耗时读取 JUnit XML 的 `testsuite.time`（pytest 会话总耗时），不使用逐用例耗时之和。CTest 入口沿用 CTest 的入口耗时；命令记录中的进程耗时单独保留。XML 缺失、损坏或套件时间无效时不补零，HTML 显示缺失，覆盖提示明确写为“入口有耗时记录”。

普通 HTML 报告在顶部列出测试入口数、未采集用例的入口数，以及已采集用例的通过、失败、跳过和未执行数。接入 GoogleTest 的 C++ UT 由 CTest 按原入口调度。每个入口的 GoogleTest XML 记录具名用例，原始 XML 随本次报告保存。其余只提供入口级结果的 CTest 测试计入未采集用例的入口数。GoogleTest 为测试构建依赖，源码提交与归档 SHA-256 在 `cmake/GoogleTest.cmake` 中固定。

`--check-only` 要求已有匹配的 runner 构建快照；首次使用或改变源码、依赖路径、构建类型、测试槽位后，执行正常运行或 `--prepare-only` 更新。`--list` 的源码名单与预检后的实际注册名单分别记录，不能用前者冒充运行证据。独立服务与未注册辅助项仅在所选范围需要时执行。

## 固定 DuckDB / httpfs 取消适配

原生依赖使用 DuckDB v2.0.0 源归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`），以及 httpfs `77392a72077a85897db2519fae11e2c0da972b8a` 归档（SHA256 `59ba72ff83edabde5a2d05d9731ac01623d13fe95d3e809c84428a711fb42a16`）。准备入口应用 `patches/duckdb`、`patches/httpfs`，静态链接 httpfs 和 DuckDB 源归档自带的 ICU。Worker 使用同一 DuckDB 制品执行带时区的日历运算。首次准备需要 C++ 编译器、Ninja、OpenSSL 开发文件和较长编译时间。`--build-jobs` 控制并发，内核依赖使用 Release 构建。

DuckDB 先应用请求取消补丁，再应用 [异步写入顺序补丁](../../patches/duckdb/0003-async-write-submission-order.patch)。顺序补丁让受管写入按照取出顺序进入底层队列，避免顺序写入的 Shuffle 输出在同一批次内等待排在后面的数据。受管表 TEXT 分区的精确 Parquet 统计使用[按列统计补丁](../../patches/duckdb/0004-exact-string-partition-statistics.patch)。该内部选项复用 DuckDB 原有字符串统计和 Parquet footer，配置在未序列化的原生表写入回调。httpfs 仍应用原有请求取消补丁。

内置远端准备沿用该入口，按[共享依赖流程](#nightly-测试与显式归档)复用带补丁、工具链身份匹配的 DuckDB 安装，缺包时在自己的增量构建目录准备并发布；站点依赖目录保持只读，旧官方 DuckDB 不能作为当前内核。构建容器允许访问固定源码下载地址，所有下载仍核对摘要；不会写入站点依赖目录。

原生 Decimal 工厂的导出通过 `0012` 的固定函数元数据与 `0015` 的生成器补丁共同生成，防止生成头覆盖导出声明。JSON 的两个既有工厂沿 `0013/0014` 使用 DuckDB 的 `DUCKDB_EXTENSION_API`，保留扩展隐藏可见性构建下的显式导出。补丁、生成声明与固定摘要共同校验；不通过手补已发布 SDK 或关闭摘要校验取得可链接制品。

补丁、准备脚本、库、头文件、源码归档和 `cancel-build.json` 纳入内容回执；后者记录完整工具链身份，工具链变化隔离可写 CMake 构建树，同工具链的补丁变化保留增量对象；旧官方二进制依赖不能作为取消适配的合格制品。可用 `--cache-from` 复制下载归档，但不会修改来源安装。后续复用核对字节与配方，不仅检查 `v2.0.0` 版本字符串。动态 Avro/Iceberg 仍使用固定签名扩展，兼容性以实际加载与扫描回归为准，不能外推到任意同版本扩展。

`typed_execution` 的文件丢失注入显式使用 direct Shuffle 与磁盘输出（仅该测试的环境配置），保证删除真实非空分区后验证生产任务重算；不依赖Worker默认的内存输出布局，也不取消删除成功或重算断言。

## resident 专项的夹具与公共检查

`--tests pg_resident` 当前只注册了 `two_worker_query_acceptance`。选择其他 PG 场景时，使用对应的独立入口和该入口注册的用例 ID。例如 `--tests pg_optimizer --case money_left_input`。[PG 夹具](../../scripts/test_pg_resident.py)内部接受的 `optimizer`、`trace-contract` 等参数不能直接当作 `pg_resident` 的 runner 用例。入口声明见[主工程注册](../../tests/registration/main.cmake)。

Spark source AQE 的正式 PG 聚焦入口使用 `--tests pg_resident_direct_join_aqe pg_resident_shared_aqe_rejection pg_resident_shared_branches_aqe_off pg_resident_shared_aqe_recovery`，分别核对双输入读取合并、共享图拒绝后继续、AQE 关闭与共享 Shuffle 丢失恢复。使用当前已注册入口，不将脚本内部保留的旧 case 名直接作为 runner 可选承诺。普通 PG 多层 Hash 聚合与 Join 后聚合使用 `--tests pg_resident_multi_hash_on pg_resident_multi_hash_off pg_resident_multi_hash_coalesce_off pg_resident_join_aggregate_on pg_resident_join_aggregate_off pg_resident_join_aggregate_coalesce_off`；双输入中间 Join 的两侧独立丢失/旧通知恢复用 `--tests pg_resident_join_aggregate_loss_first pg_resident_join_aggregate_loss_second`；各入口核对正常、NULL、空输入的完整结果和 live Portal 任务/安装观测。`native_aqe_source_drivers` 继续补充底层交接，不替代 PG E2E。适用边界与历史证据见 [AQE 参考](../reference/spark-aqe.md#pg-单-hash-source-aqe-入口)。

同一消费 Stage 中共享 Shuffle 的位置绑定与恢复使用 `--tests native_aqe_read_occurrences native_aqe_read_occurrences_loss native_aqe_read_occurrences_coalesce_off native_aqe_read_occurrences_missing_proof`。该 IT 固定两份完整读取区间，覆盖实际 Worker、开关、错误位置认证及共享文件丢失；默认规则行为仍由下方普通 PG 专项验收。
普通按列 repartition 重复引用的初始身份交接使用 `--tests native_aqe_repartition_shared native_aqe_repartition_shared_loss native_aqe_repartition_shared_coalesce_off native_aqe_repartition_shared_reuse_off`，覆盖默认规则、真实共享块丢失及两个独立开关；机制和证据边界见 [AQE owner](../reference/spark-aqe.md)。
初始准备与配置快照使用 `--tests native_aqe_initial_preparation_profile_off native_aqe_initial_preparation_conf_off native_aqe_initial_preparation_conf_on native_aqe_initial_preparation_extension native_aqe_initial_preparation_post_planner`。后两项保留实际共享图，检查准备扩展在 lowering 前执行及重复 source action 的身份稳定。



跨 Inner SHJ 分支共享输入及默认规则的 PG 专项使用 `--tests pg_resident_cross_join_reuse_on pg_resident_cross_join_reuse_off pg_resident_cross_join_reuse_coalesce_off`。三项使用普通 master、双 Worker 和固定六桶数据，保留完整 DuckDB 结果袋、选中任务及 source revision 证据。 直接 UNION ALL、不含外层聚合的同机制专项为 `--tests pg_resident_cross_join_direct_reuse_on pg_resident_cross_join_direct_reuse_off pg_resident_cross_join_direct_coalesce_off`，同时核对多个 Result 读取组的实际缩减。

同一 Join 复用输入的 PG 专项使用 `--tests pg_resident_join_aggregate_reuse_on pg_resident_join_aggregate_reuse_off pg_resident_join_aggregate_reuse_aqe_off pg_resident_join_aggregate_reuse_coalesce_off pg_resident_join_aggregate_reuse_terminal_on pg_resident_join_aggregate_reuse_loss_first`。普通场景沿正式 master；最后一项使用原 AQE 故障夹具，在两个端口共用块被删除后核对单 map 补算与旧通知围栏。

[Spark AQE 夹具](../../scripts/pg_spark_aqe.py)仍保留 `spark-ordered-region` 和 `spark-shared-shuffle` 两个内部场景。前者检查自连接聚合的有序 Inner Join Region 和结果行袋，后者检查两个输入端口共用 Hash Shuffle 生产 Stage。两者均未注册为 `pg_resident` 的可选用例。上面的复用专项通过时，不能据此认定这两组断言也已运行。

Source 候选图重新 lowering 与安装的聚焦选择为 `--tests native_aqe_source_graph`，使用同一 native AQE 可执行制品的独立场景，覆盖运行时空计算、独立关闭与新 Hash cut/旧 cut 退休；Job 元数据和回执边界由 `native_job` 补充。登记或单项通过不代表完整 AQE 恢复矩阵通过，状态归 [AQE 参考](../reference/spark-aqe.md)。

`pg_aggregate_demand` 对有限消费、可失败参数的分区窗口显式核对 Stage 前能力拒绝，依据[单任务准入](../design/planning/compilation.md#stage-生成前的单任务检查)；同组无分区窗口、过滤、LIMIT/OFFSET、零需求及帧内错误继续对照原生结果，不能把本地 oracle 的执行资格等同于分布式准入。

AQE 崩溃夹具的 Exchange 闸门同时识别普通任务及定义缓存任务提交。共享 Shuffle 输入通过只读 `Cluster.ShuffleMetadata` 解析固定快照，核对两侧各三个实际块、端口覆盖和生产者身份后阻止消费任务提交；不关闭生产缓存、不转发消费任务、不把诊断计划作为恢复权威。

以下各组按场景拆分注册。每个名称均可单独传给 `--tests`，下述范围由组内各入口共同覆盖。

`pg_partitioned_window`、`pg_partitioned_window_frames`、`pg_partitioned_window_consumers` 和 `pg_partitioned_window_execution_policy` 共用内部分组 `partitioned-window`。正式 PG/生产 master/双注册 Worker/三分区验证完整窗口分组、原生排序与帧、无分区回退及独立开关。

`pg_distributed_set_ops`、`pg_distributed_set_ops_multiset`、`pg_distributed_set_ops_consumers`、`pg_distributed_set_ops_runtime_ntile` 和 `pg_distributed_set_ops_execution_policy` 共用内部分组 `distributed-set-ops`。双 Worker、三分区比较普通 DISTINCT、EXCEPT/INTERSECT ALL/DISTINCT 的完整行袋，覆盖 NULL、浮点等价、首键碰撞、空域、嵌套集合、窗口与内部宽值，以及独立优化开关。协议和缺失双侧输入证明由 `task_protocol`、`native_fragment_codec` 承接。

`pg_distributed_aggregates`、`pg_distributed_aggregates_distinct`、`pg_distributed_aggregates_groups` 和 `pg_distributed_aggregates_consumers` 共用内部分组 `distributed-aggregates`。固定关系拆成三个真实输入文件，双 Worker 验证全局/多键/计算键聚合、FILTER、统计函数、DISTINCT 分支、空输入/全 NULL、ROLLUP/CUBE/重复及空分组集合、嵌套/HAVING/窗口消费者；部分聚合 on/off 的合法路径比较行袋与浮点容差；非空多分区的全局聚合及含空分组集合的 ROLLUP/CUBE/重复集合在 off 路径检查精确的原始行 Gather 能力拒绝，空输入及重复空集合仍验证结果。有限错误需求、codec/协议篡改归各自现有合同入口。

完整排序由 `pg_distributed_order` 和 `pg_distributed_order_types` 覆盖。分布式 Top-N 的内部分组为 `distributed-topn`，按行为选择以下入口。

- `pg_distributed_topn` 检查基本排序、隐藏键、计算键、NULL 和浮点数。
- `pg_distributed_topn_bounds` 检查越界、空输入、零行和重复行，`pg_distributed_topn_consumers` 检查不同消费场景。
- `pg_distributed_topn_deferred` 与 `pg_distributed_topn_errors` 检查延迟求值及错误边界，`pg_distributed_topn_ties` 检查 WITH TIES。

三文件、双 Worker 验证 OFFSET、多键/计算键/隐藏键、NULL 顺序、重复行袋、空/零/越界/大 LIMIT、Join/集合/聚合/窗口输入、嵌套及窗口消费者、WITH TIES的重复别名、多键、NULL/倒序、OFFSET与空域；各可执行路径对照完整有序结果。关闭 `distributed-topn` 后，能够确认 `TopN(GlobalFinal)` 会汇集多分区原始行的用例，检查 `ExplainPlan` 在 Stage 生成前拒绝。有限消费载荷覆盖直接/嵌套/隐藏计算键、倒序与多载荷，并交叉验证内核 TopN 与分布式 Top-N 开关。能执行的路径继续检查排序键和选中行的必要转换错误。codec 载荷及旧 Worker/降级拒绝归片段/Task 协议测试。

resident 查询按产品行为拆分。下表列出入口示例，完整名单见[注册声明](../../tests/registration/main.cmake)。

| 入口 | 拥有的场景 | 源码 |
|---|---|---|
| `pg_resident` | 公共绑定和代表查询、固定 Q96/Q19、双 Worker 活动及 drain | `test_pg_resident.py` |
| `pg_resident_windows` | 排名、整窗/累计窗、帧与 NULL/空输入、固定 Q49/Q51/Q63/Q12 | `pg_resident_windows.py` |
| `pg_resident_relations` | 集合 DISTINCT/ALL、Outer Join、派生表/CTE、嵌套排序和 UNION 行袋 | `pg_resident_relations.py` |
| `pg_resident_values` 与 `pg_resident_value_*` | 标量；比较与算术；条件表达式；文本；数值、聚合和时间；参数重绑定、跨关系值语义及固定 Q71。每组独立启动夹具，沿用 300 秒上限 | `pg_resident_values.py` |
| `pg_resident_aqe` | live Portal 下的聚合/Join coalesce、物化快照、安装顺序、最终行袋及拒绝旧 resume 入口 | `pg_resident_aqe.py` |
| `pg_resident_protocol` | 认证、角色、Schema 与表列权限 | `pg_resident_lifecycle.py` |
| `pg_resident_protocol_clients`、`pg_resident_protocol_queries`、`pg_resident_protocol_parameters` | 客户端、查询与参数协议 | `pg_resident_lifecycle.py` |
| `pg_resident_portal_schema`、`pg_resident_portal_lifecycle` | 输出类型、只描述不执行及原生节点往返 | `pg_resident_lifecycle.py` |
| `pg_resident_protocol_cancellation` | 参数查询取消、超时与保存点 | `pg_resident_lifecycle.py` |
| `pg_resident_protocol_recovery` | Worker 替换、断连、backend 终止及 Master 丢失 | `pg_resident_lifecycle.py` |

上表的窗口、关系、值和 AQE 入口使用夹具内部分组 `resident-windows`、`resident-relations`、`resident-values` 和 `resident-aqe`；仍经同一启动与清理夹具，显式传递所需服务和 oracle，不依赖先执行其他入口所留下的局部变量或会话。浮点/NULL 比较归共享 `pg_resident_comparison.py`。保留原 Schema 数据、双 Worker/三分区及 300 秒期限；大包的逐 Worker 活动检查归 `pg_resident`：正式 Transport.Stats 核对 executions/bytes_sent 为正，成功 Attempt 另从自有 Worker 日志按 endpoint/incarnation 核对；传输计数不冒称完成数或专属 Shuffle 消费字节，不要求独立 AQE 场景中的每台 Worker 都读取 Exchange（来源任务可以独立放置）。`pg_native_query` 的分层归属见下表，其他专属分支后续逐步拆解。单独运行专项不代表公共检查或其他入口也已通过。

[值语义用例](../../scripts/pg_resident_values.py)把相同输入上的布尔、条件、类型比较和极值表达式合并投影，按列核对有序结果和 NULL。六种数值类型保留 36 个有序类型对，每对覆盖九种比较运算。类型化 NULL 与极值用例还核对 PG 返回的列数和类型 OID。单行文本函数和日期边界的 EXTRACT 每批最多 16 列，日期提取结果按 Decimal 精确比较。集合运算、连接、拒绝和恢复查询保留独立断言。

选择原生查询专项时，先按下表定位夹具，再核对[实际注册的入口和用例](../../tests/registration/main.cmake)。同一内部分组可拆成多个 E2E 入口，第一列只列代表名称。例如 `native-query-counts` 的窗口参数个数检查可以用 `--tests pg_native_query_counts_arity_window --case window_arity_98_to_100` 选择，单跑 `pg_native_query_counts` 不会包含这项检查。

`pg_native_query_checks.py` 仅维护公共 codec/Explain 与 pinned DuckDB oracle 比较，场景通过显式参数接收所需 helper，不共享其他测试的连接、Prepared Statement 或权限状态。

| 入口示例 | 夹具内部分组 / 源码 | 该分组的场景 |
|---|---|---|
| `pg_native_query` | `native-query` / `pg_native_query_core.py` | 基础查询、编译/Explain/Analyze/CLI 一致性、单源扫描/聚合、缓存与关系/函数 ACL |
| `pg_native_query_ordering` | `native-query-ordering` / `pg_native_query_ordering.py` | 排序/Top-N/LIMIT/OFFSET、NULL/空域、聚合/Join 排序消费者、CLI Explain、参数与负值错误。共享 CTE 对照单桶 Gather、双桶共享 Shuffle 接 Range、局部候选、真实单分区及归约输入 |
| `pg_native_query_protocol` | `native-query-protocol` / `pg_native_query_protocol.py` | 原生查询 Portal 分批/回滚、真实 Join 已派发后取消、错误码和后续会话可用性 |
| `pg_native_query_scalars` | `native-query-scalars` / `pg_native_query_scalars.py` | 公共标量计算、NULL/三值逻辑、整数除法、表达式参数重绑定及溢出后恢复 |
| `pg_native_query_parameters` | `native-query-parameters` / `pg_native_query_parameters.py` | 混合标量表达式的 generic/custom 参数、非法输入、文本/二进制/NULL 绑定、Describe/Portal |
| `pg_native_query_types` | `native-query-types` / `pg_native_query_types.py` | DATE/UUID/BYTEA/TIME/TIMESTAMP/TIMESTAMPTZ/FLOAT/DOUBLE/DECIMAL 公开字面值与参数编码、稳定类型、时区重绑定 |
| `pg_native_query_joins` | `native-query-joins` / `pg_native_query_joins.py` | LEFT/RIGHT/FULL 等值外连接、NULL 扩展、ON/WHERE、空输入、聚合/排序消费者、缓存撤权 |
| `pg_native_query_join_keys` | `native-query-join-keys` / `pg_native_query_join_keys.py` | 非等值/计算键/非整数键 Join、完整输入域、Outer NULL/重复/空域、ON/WHERE、参数与消费者 |
| `pg_native_query_join_trees` | `native-query-join-trees` / `pg_native_query_join_trees.py` | 多关系身份、left/right-deep/bushy Join、组合外连接、聚合/Top-N、参数/缓存撤权 |
| `pg_native_query_inner_join_lineage` | `native-query-inner-join-lineage` / `pg_native_query_join_trees.py` | 三表 Inner Join 的分区复用与重新分区、结果行袋 |
| `pg_native_query_scopes` | `native-query-scopes` / `pg_native_query_scopes.py` | 派生作用域、DISTINCT/UNION 行袋与局部排序、共享 CTE、投影裁剪、需求错误和缓存撤权 |
| `pg_native_query_ordered_exists` | `native-query-ordered-exists` / `pg_native_query_scopes.py` | EXISTS 右侧重复值、NULL 与空输入 |
| `pg_native_query_set_operations` | `native-query-set-operations` / `pg_native_query_set_operations.py` | INTERSECT/EXCEPT DISTINCT/ALL、完整元组/重复次数、NULL/空域、嵌套消费者、排序与参数重绑定 |
| `pg_native_query_windows` | `native-query-windows` / `pg_native_query_windows.py` | 排名/聚合窗、ROWS/GROUPS/帧排除、动态边界、过滤/排序消费者、参数/关系 ACL |
| `pg_native_query_window_values` | `native-query-window-values` / `pg_native_query_window_values.py` | LAG/LEAD/FIRST/LAST/NTH/NTILE、FILTER/统计窗口、默认/动态控制、消费者、参数、Describe/Portal/函数 ACL。动态 NTILE 对照多分区原始行后备拒绝、Range、真实单分区和已归约 CTE 输入，并核验窗口位于物化 CTE 内和读取外部共享 CTE 的两条路径 |
| `pg_native_query_range` | `native-query-range` / `pg_native_query_range.py` | 数值与日历 RANGE、无约束 NUMERIC cast、负 offset/空需求、精度/interval 参数重绑定、Describe/Portal/ACL |
| `pg_native_query_aggregates` | `native-query-aggregates` / `pg_native_query_aggregates.py` | DISTINCT/FILTER/统计聚合描述、NULL/空输入、消费者、参数和原函数 ACL |
| `pg_native_query_grouping_sets` | `native-query-grouping-sets` / `pg_native_query_grouping_sets.py` | GROUPING SETS/ROLLUP/CUBE、重复集合/NULL provenance、GROUPING 类型、参数/Portal/ACL |
| `pg_native_query_counts` | `native-query-counts` / `pg_native_query_counts.py` | PG 多参数 COUNT/REGR_COUNT、NULL 元组、DISTINCT/FILTER、窗口、2..100 参数及超限、Describe/Portal/ACL。浮点 STRUCT 的复核范围见[较早制品记录](README.md#较早制品的回归记录2026-11-04-起) |
| `pg_native_query_aggregate_execution` | `native-query-aggregate-execution` / `pg_native_query_aggregate_execution.py` | Join 后分组 Hash/全局 Gather、状态结果、HAVING、溢出与后续可用性、空输入/NULL、参数与公开类型 |

原大包末尾依赖 `native_single`、`native_left/right/full/multi`、`native_composition` 的缓存撤权检查分别迁回 core、joins/join_trees、scopes；各组自行准备权限角色。windows、window_values、range、aggregates、grouping_sets 与 counts 各自建立原 `native_window_reader` 角色，不依赖先运行另一组。原 SQL、错误/Describe/缓存/Portal 断言保留，独立运行所需前提各自准备；E2E 不再固定 Stage 数/ID、旧策略文字、片段 scope/protocol 编号或强制无 Gather。公共原生路径、禁用 fallback、EXPLAIN 不执行与 ANALYZE 执行、行袋/顺序和元信息仍由这些入口验证；节点、分布/端口、优化选择和能力号的合同归现有物理/codec/Worker 入口。不扩充功能覆盖或调整数据规模/超时。单独运行 `pg_native_query` 只覆盖该入口的用例。

旧计划形状断言按上述责任整理，产品入口验证行袋/顺序、错误、Describe、缓存和 Portal，物理/codec 入口维护节点、分布、端口及能力号合同。拆分或注册完成不代表这些入口已运行通过；历史有界结果见[源码与测试边界记录](../work-items/native-planning-completion.md#pg-native-query-split-open)，当前制品结论只来自该次 runner 报告。

明确不依赖TPC-DS的case按显式清单省略原Schema测试表的创建、数据写入和绑定；需要原SQL的关联专项、完整入口及未知手动case继续保留完整夹具。每次输出`fixture-manifest.json`说明实际表清单与公共检查归属；`LEMO_RESIDENT_TIMING=1`另存分阶段计时。它们用于检查夹具范围和计时，不构成跨制品提速承诺。

以下分组保留在 PG 夹具源码中，未注册为 `pg_resident` 的可选用例。解读既有观测时，需区分采集完成、能力拒绝和 SQL 结果通过。

`physical-cte-inputs` 验证完整分组 Union 输入中的共享/依赖 CTE、scalar AVG、NULL/空输入、CASE 守卫和标量多行错误；域外标量读取的预期能力拒绝单列记录，不算 SQL 执行通过。合同覆盖范围及固定源码依据见[物理计划设计](../design/physical-plan.md)。

`physical-chain-audit` 是四条主干组合与消费需求的观测入口，分别记录 oracle、原生 EXPLAIN、产品结果/错误和提交基线。`observation_complete` 只说明采集完成，必须读取 `product_pass` 及逐项 `matched` / `execution_error` / `mismatch` / `explicit_capability` / `type_blocker`；oracle 场景前提不成立会在采集结束后失败。晚错误场景沿固定 DuckDB 2.0.0 上游测试的 1000 万/500 万行边界，不能通过删错误、缩规模或改超时获得通过。

`physical-evaluation-demand` 复用上述记录格式，追加多前缀/Offset、过滤、普通 Project、完整 producer 内有限输入、完整读者顺序及零需求；每条 oracle 在独立进程中限时采集，`oracle_blocked` 单列基线失败；最终强制有效 oracle 且逐项 matched，不能把观测完成当作产品通过。物理合同另见 `native_physical_contract`。`physical-shared-prefix-rows` 独立验证确定性的多有限读者排序/Offset 行袋与有限 Cross Join 的公开输出槽，不替代晚错误探针；基线实际结果不满足探针前提时也保留 oracle_blocked 与实际产品结果，不算通过。

原生 RDD、批次执行和恢复场景按[夹具职责](README.md#已拆分场景的断言所有权)选择。旧分布式规划器已退役，旧管线的优化器输入审计和 AQE 快照计时参数不再对应可执行入口。

`--tests native_optimizer_scan_description` 复用原 native_optimizer_read_test 的固定来源 fixture，只选 scan 描述与实际准入边界，在两个 ANSI 配置验证实际固定 scan 身份、普通 scan 接纳、非空 reported key/order 和 schema 不匹配拒绝，split provider 保持零调用；不执行源文件读取或整个默认 optimizer profile。沿用60秒与 resource_1，原默认入口仍包含同一合同。

`native_physical_contract_test` 按模块合同拆为三个 UT：`--tests native_physical_contract` 选择基础类型/统计/闭合区域/公开结果，`native_physical_layout_contract` 选择 Union/Narrow/列映射，`native_physical_distribution_contract` 选择 Hash/Exchange/排序属性与已选复用的准备校验。原十四个具名检查各有唯一归属，main 内原闭合区域构造与断言整体迁入 helper，函数体、回调、拒绝和数据不改；三组均保留 30 秒、resource_1、plan 标签与默认集合成员。它们不执行 SQL、启动 Worker 或决定优化策略，`physical_optimizer` 的策略合同保留独立。单项基础合同通过不再涵盖迁出两组。本批三组及相邻优化器合同均通过，具体制品与验证范围归[夹具职责](README.md#已拆分场景的断言所有权)。

`master_control_test` 的默认入口 `--tests master_control` 现只拥有 scheduling；异步派发/回调选 `master_control_callbacks`，状态通知/查询选 `master_control_status`，DAG/成员/轮次恢复选 `master_control_recovery`。默认集合包含四项，原函数体、故障/模式循环、gate、等待上限及断言不改，四组各有独立进程/PID 目录，沿用 30 秒和 resource_1。旧 `--task-status-only` 仍只执行原 pushed-status 场景，成功后由公共清理路径移除自己的临时目录；不把该别名再注册到默认集合。新 `--group` 分派拒绝未知组，单项 master_control 通过不再代表迁出组通过。各组跨真实 master 模块和受控远端 client，为进程内 IT，不能外推为真实 Worker 网络故障或物理多机恢复；责任及首轮调度 3 秒波动、单项复核通过的证据归[夹具表](README.md#已拆分场景的断言所有权)，不把复核通过写成首轮全绿。

Worker 与物理管线的具名拆分、断言所有权和组合选择见[夹具职责](README.md#已拆分场景的断言所有权)。`worker_execution_test` 默认只执行计算组，输入、输出和 Shuffle 通过已注册入口选择；旧 `--buffered-writer-only` 与 `--multi-file-input-only` 仍保留原专项语义。

## 广播键行过滤对照

`python3 scripts/run_tests.py --tests pg_scan_runtime_filter` 显式选择本机 PG、旧 Catalog、Iceberg 和双 Worker 串行实验，可加 `--case small_sparse_on`。固定右侧广播、四分区，关闭 AQE 和小文件合并。左侧 65,536 行分四文件，每份均含 8,192 个不同的非空键和 NULL，先按键 DISTINCT 再做内等值 Join。右侧单文件，金额大于零的记录在 `small_sparse`、`large_sparse`、`large_dense` 下分别有 32、8,192、8,192 个不同键，其中分别有 32、32、8,192 个键与左侧匹配。后缀 `on`、`off` 设置 O12。

每项独立启动，预热一次，关闭跟踪计时四次至取完结果，再单独 EXPLAIN 并运行一次带跟踪的查询。每次与 Python 计算的完整结果多重集比对，结合 Worker 就绪事件核对分组后的 Shuffle 行数。允许未就绪时继续原扫描，核对有效性时另查实际接收情况。用例 `artifacts` 下的 `filter-plan.txt` 保存计划，`scan-filter.json` 保存文件摘要、资源、策略、计时、阶段输出和 Worker 准备事件。耗时不作通过条件，详见[实验记录](../reference/adaptive-decisions.md#scan-runtime-filter)。

## 独立动态分区裁剪对照

`python3 scripts/run_tests.py --tests pg_iceberg_dpp_cost` 显式选择本地 PG、受管 Iceberg 和双 Worker 串行实验 `independent_pruning_cost`。同一对快照下，12 个分区各 2,048 行，过滤侧 12 行。分别命中一个和全部分区。固定查询分区数 2，开启 AQE、静态及 Join 分区裁剪，关闭初始自动广播和 Exchange 复用。依次将 S08 设为开、关、关、开，每次重启 Master 和两个 Worker，后两次反转查询顺序。关闭 S08 才允许独立作业。

每组一次预热、四次关闭跟踪的客户端计时、一次打开跟踪的文件核对。计时止于客户端取完结果，随后等待读取事务释放，逐次与 Python 生成的完整结果多重集对照，检查键发布、主查询两侧输出行数、结果行数和重试。诊断查询另检查策略和目标表文件集合。用例 `artifacts` 下的 `dpp-cost.json` 保存快照、文件大小、各轮请求、阶段事件和发布记录。该发布事件没有查询 ID，按独占 Master 上串行请求的日志范围归属。时间仅供[实验比较](../reference/adaptive-decisions.md#dpp-cost)。

## 分组聚合阶段对照

`python3 scripts/run_tests.py --tests pg_aggregate_stages` 显式选择本机 PG、旧 Catalog、Iceberg 和双 Worker 串行实验。用 `--case striped_wide_off` 可选单项。固定四个等行数文件、四分区，关闭 AQE 和小文件合并。每项共 65,536 行。`low` 有 64 组，`striped` 和 `clustered` 有相同的 16,384 组和相同的输入行多重集，每键四行分散在四文件或集中在一个文件。`narrow` 仅 SUM，`wide` 另加 COUNT(*)、COUNT(amount)、MIN 和 MAX。后缀 `on`、`off` 控制 Master 的 P07。

每项独立启动并预热一次，连续四次计时到取完所有结果，单独执行 EXPLAIN 和一次开启 trace 的诊断查询。每次都按键对照 Python 计算的完整结果，包括全 NULL 组。用例 `artifacts` 中的 `aggregate-plan.txt` 和 `aggregate-stages.json` 保存计划、文件及输入摘要、资源、开关、各轮耗时和阶段事件。跨用例对比先核对输入与资源。耗时不作通过条件，详见[实验判定](../reference/adaptive-decisions.md#aggregate-stages)。

### 受管行组的 Shuffle 编码对照

`python3 scripts/run_tests.py --build-type Release --tests native_distributed_ndv` 中的 `ManagedSliceShuffleEncoding` 在同一个受管文件上运行三列 GROUP BY、COUNT(*)。每个写入选项各测一次开启和关闭局部聚合，所有请求均开启 trace，比较实际物化字节，不用这组诊断计时判断性能。普通构建包含 baseline、no-bloom 和 no-dictionary。独立 Worker 子进程分别接收 `LEMO_WORKER_SHUFFLE_PARQUET_EXPERIMENT`，不改父进程环境。

若需 no-statistics，使用 `python3 scripts/run_tests.py --build-type Release --duckdb-parquet-diagnostics --build-dir build/test-runner-d06-encoding --metadata-build-dir build/test-runner-d06-parquet-metadata --tests native_distributed_ndv`。使用单独构建目录，诊断库通过补丁和制品校验后，该用例在同一构建内运行四档。保持普通构建及部署的写入默认值。远端选定 SQL 诊断沿用[既有流程](benchmarking.md)。

从本次构建目录 `Testing/Temporary/LastTest.log` 的该用例提取 d06_encoding、d06_event、d06_stage、d06_writer 和 d06_fragment 行。按执行 query_id 核对选中代际、生产阶段和四个 Map。按 remote_task_key 关联任务写入路径，核对选项与各任务写入字节合计。场景和判定见 [D06](../reference/adaptive-decisions.md#aggregate-stages)。

### Shuffle 消费端 Bloom 对照

用 `python3 scripts/run_tests.py --build-type Release --duckdb-parquet-diagnostics --build-dir build/test-runner-d06-encoding --tests native_shuffle_bloom` 复核 [D06 编码选择](../reference/adaptive-decisions.md#d06-encoding-choice)。沿用已有 Worker 网络夹具。生产端分别用 baseline 和 no-bloom 写出同一组 BIGINT 偶数键，接收端逐项读取独立的远端 Shuffle 输入。检查文件统计、字典、Bloom 存在性和范围内缺失值探测，再将四种读取的结果与独立生成的期望结果做双向 EXCEPT ALL。

仅对照子进程设置 `LEMO_QUERY_TRACE_ENABLED=1`。诊断构建从接收端日志提取 `parquet_reader_timing`，仅统计 `lemo-shuffle://` 输入，避免把源表、结果文件或独立验证读取算进来。普通构建去掉诊断选项并使用独立构建目录，仍检查文件和结果，不要求内部计数。对照不用于计时排名。

### Shuffle Bloom 成本对照

`python3 scripts/run_tests.py --build-type Release --tests native_shuffle_bloom_cost` 使用普通 DuckDB 和独立的 [Worker 计时夹具](../../modules/cluster/worker/tests/shuffle_bloom_cost.inc)。两个目标共用执行器写入器。只有计时目标在链接时提供专用的 trace 校验，要求关闭 trace 且只允许 baseline、no-bloom 两档。生产程序及原诊断测试的 trace 限制不变。不要将带探针的运行与普通 Release 合并。

每个布局、状态宽度、谓词和顺序使用独立的一对 Worker 比较两档（每档重启）。先预热一次检查写入元数据，再连续取回四轮。固定任务，轮询间隔 250 微秒，单次任务只执行一次。每轮结果与直接聚合做双向 EXCEPT ALL，随后关闭查询。进程启动、编译固定片段、预热、参考校验及清理不在计时区间。GoogleTest 按整个对照报告一个 case。

在下一次构建目录测试覆盖日志前，从 `Testing/Temporary/LastTest.log` 提取 `BLOOM_COST`（场景、轮次、块字节、生产段、消费段、总纳秒）、`BLOOM_METADATA`（全块及 k 列 Bloom 数）、`BLOOM_USAGE`（进程角色、用户与系统 CPU 合计微秒、wait4 原始峰值 RSS，macOS 为字节，Linux 为 KiB）。场景名按布局、宽度、过滤、顺序、模式排列，顺序 0 为默认先跑，1 为关闭先跑。丢弃第 0 轮计时，按相同轮次比较胜数，分别对两档原始总耗时取中位。判定见 [D06](../reference/adaptive-decisions.md#d06-bloom-cost)。

## 物化后广播 Join 对照

`python3 scripts/run_tests.py --build-type Release --tests pg_adaptive_broadcast` 显式选择本地 PG、旧 Catalog、Iceberg 及双 Worker 串行左外连接实验，可加 `--case sparse_probe_on`。左表 16,384 行分四文件，每 127 行有一个 NULL 键。右表单文件、键唯一。`dense_small`、`dense_large` 的左侧非空键取行号对 12,288 的余数，右侧分别为 256 和 8,192 行。`sparse_probe` 的左侧非空键都为 0，右侧 256 行。前三档固定 16 桶，`two_buckets` 沿用 `dense_large` 的数据并设为 2 桶。

同一行的 `on`、`off` 只对照 AQE 物化后广播 A03。阶段和任务数按实际执行记录，不能由桶数推断。

| 用例前缀 | 控制条件 | 形状 |
|---|---|---|
| 无 | 开启 AQE，关闭初始自动广播、读分区合并和小文件装箱 | 四种 |
| `merged_` | 与无前缀相同，只移除 `coalesce=off`，继承默认 A02 | 四种 |
| `default_` | 不指定分区数、初始策略、AQE 或装箱参数。仅 off 传 `broadcast=off` | `two_buckets` |

每项独立启动，关闭 trace 预热一次，计时四次至取完结果。随后单独开启 trace 做 EXPLAIN 和一次诊断查询。逐次与 Python 计算的完整行多重集对照，检查两侧输入行数、最终行数、阶段和重试。诊断核对初始双 Hash Exchange、实际任务、左侧 Map 与非空桶覆盖、右侧连续读取范围及每个广播消费者的完整覆盖。

用例目录的 `adaptive-join-plan.txt`、`adaptive-join.json` 保存计划、文件摘要、资源和证据。`decisions` 和 `stages` 按预热、四轮计时、诊断排列，`request_ns` 仅含四轮。使用相同查询 ID 核实广播是否追加及最终任务数。`links` 和 `timing` 只对应最后一次诊断。稀疏场景可能逐轮改变策略。反序复测时用 `--case` 分别指定两档并交换执行顺序，不与首轮合并计时。耗时不作通过条件，详见 [D10-01](../reference/adaptive-decisions.md#d10-release)。

## 初始广播 Join 对照

`python3 scripts/run_tests.py --tests pg_initial_broadcast` 显式选择本机 PG、旧 Catalog 和 Iceberg 左外等值 Join 实验，串行运行。可用 `--case larger_two_forced` 选择单项。`tiny`、`larger` 分别使用 256 和 32,768 行右表，`one`、`two` 表示 Worker 数。`auto` 使用默认配置，`disabled` 只将初始阈值设为 -1，`forced` 只指定 broadcast-right。固定四分区，关闭 AQE 和小文件合并。左表 65,536 行分四个文件，含重复键、空键和未匹配键。右表单文件、键唯一。

每项独立启动，预热一次、连续计时四次，再单独做 EXPLAIN 和一次带 trace 的诊断。耗时仅含客户端发送查询到取完结果。每次核对总行数、匹配行数和两侧金额之和，耗时不作通过条件。用例 `artifacts` 下的 `initial-broadcast.json` 保存文件内容摘要、资源、计时、阶段输出及诊断接收端，`join-plan.txt` 保存计划。诊断期间用现有采样器约每 100 ms 记录一次进程信息到 `diagnostic-rss.jsonl`。只汇总所有目标 Worker 都有样本的时点，可能漏掉瞬时峰值。无样本记缺测。副本量与内存口径见[实验记录](../reference/adaptive-decisions.md#initial-broadcast)。

## 小文件合并对照

`python3 scripts/run_tests.py --tests pg_small_file_packing` 显式选择本机 PG、Iceberg 与双 Worker 串行实验。可用 `--case mixed_default` 选择单项。每个用例独立生成相同的 81,920 行，`few` 为 16 个等行数文件，`many` 为 80 个等行数文件，`mixed` 为 80 个交替写入 128 和 1,920 行的文件。后缀 `low`、`default`、`high` 分别显式设置打开成本 1、4、16 MiB，`few_off` 单独关闭合并。行组切分和 AQE 关闭，扫描目标 128 MiB，查询分区数 2。

计时和全表核对沿用[行组切分实验](#扫描行组切分对照)。`artifacts` 下的 `file-packing.json` 保存文件大小、内容 SHA-256、打开成本（关闭合并时记为 null）、资源、计时样本、生产阶段事件和诊断结果。同布局比较按文件内容摘要的多重集核对输入，文件名由 Iceberg 生成。诊断查询检查每个输入文件对应一次 `managed_parquet_footer`，仅反映读取器准备时检查文件模式的次数，不能据此计算系统调用次数或存储延迟。详见[实验判定与边界](../reference/adaptive-decisions.md#packing)。

## 扫描行组切分对照

`python3 scripts/run_tests.py --tests pg_row_group_targets` 显式选择本机 PG、Iceberg 与双 Worker 串行实验。可用 `--case even_medium` 选择单项。前缀 `single`、`even`、`uneven` 分别代表单行组、均匀和大小不均的八行组文件，后缀 `default`、`medium`、`minimum` 分别显式设置 128 MiB、192 KiB、1 字节。各项重建服务和文件，固定查询分区数 2，关闭 AQE 和小文件合并。

每项按键计数求和，先预热一次、计时四次，再单独检查计划和 trace，最后对全表行做含重复次数的无序比较。计时仅含客户端发送聚合请求到取完结果。用例 `artifacts` 下的 `row-groups.json` 保存各组压缩字节、资源回执、请求时间、诊断 Task 时间和六次生产阶段事件，`scan-plan.txt` 保存初始计划。耗时不作为通过条件。见[判定与限制](../reference/adaptive-decisions.md#row-groups)。

## Shuffle 读分区合并对照

`python3 scripts/run_tests.py --tests pg_shuffle_coalescing` 显式选择本地 PG、旧 Catalog、Iceberg 和双 Worker 串行实验，可加 `--case expanded_on`。四个文件各 65,536 行，每个文件包含所有分组键。按键计算 COUNT(*)、SUM、MIN 和 MAX。`compact`、`medium` 和 `expanded` 分别为 256、16,384 和 65,536 组。固定 16 个初始桶，关闭小文件合并，保持 AQE 开启，后缀 `on`、`off` 只控制 Master 的 `--query-aqe-rule coalesce=on|off`。

每项独立启动，预热一次、关闭跟踪计时四次至客户端取完结果，再单独执行 EXPLAIN 和一次开启跟踪的诊断。逐次对照 Python 分组结果，核对生产与消费阶段任务数、行数和重试。诊断还检查每个 Map 与桶组合恰好出现一次、同一桶归同一个读任务、各任务覆盖连续区间。用例 `artifacts` 下的 `coalescing-plan.txt` 和 `coalescing.json` 保存初始计划、文件摘要、资源、请求耗时、阶段事件及诊断读任务的桶、耗时和输入句柄读取字节。耗时不作通过条件，详见[实验判定](../reference/adaptive-decisions.md#shuffle-coalescing)。

## 初始 Shuffle 分区数对照

`python3 scripts/run_tests.py --tests pg_initial_shuffle_partitions` 仅显式选择，串行运行本机 PG、Iceberg 和双 Worker 工作流。用 `--case uniform_off` 等单独选择，前缀为 `uniform`、`skew`、`sparse`、`small_files`、`noisy`、`count_only`、`single_key`、`low_cardinality`、`high_cardinality`，后缀为 AQE 的 `off` 或 `on`。每个用例独立创建数据及服务，关闭小文件装箱，在同一 PG 会话交替设置 `lemo.query_partitions`。每档一轮预热、四轮计时、一次独立 trace 对照。每次都检查分组结果，耗时不作为 CI 断言。

前七种输入各 65,536 行。`noisy` 只改变金额分布，`count_only` 保留均匀输入并移除 SUM，`single_key` 每个文件只含同一个键。`sparse` 将均匀键乘以 10,000，保持组数不变，验证 [Partial 行数上界](../reference/optimizer-statistics.md#partial-group-rows)可以远高于实测。各场景检查 EXPLAIN 和诊断执行的 `partial_group_rows`，并在结果中记录 `partial_upper_rows`。按 trace 和 Shuffle ID 逐一核对[任务明细](../reference/optimizer-statistics.md#partial-task-estimate)，`partial_task_check` 保存每文件组数、行数上界及对应的状态列 PLAIN 字节换算。后两种各 1,048,576 行，4 个文件，金额相同，固定 `HAVING count(*) = 4` 使两组都返回 257 行。低基数每个文件局部聚合后剩 514 行，高基数每个文件剩 262,144 行。通过 `--build-type Release --build-dir build/test-runner-d01-release` 分开准备优化构建。仅在这两种输入的诊断轮按档记录读取任务耗时和 `workers-<桶数>.jsonl`。每轮采样间隔约 100 ms，分别取同次两个 Worker 的 RSS 之和与 DuckDB 临时文件逻辑大小之和的最大值。RSS 可能重复计入共享页，采样可能漏掉瞬时峰值和短暂溢写。无完整采样记为 null，错误见 `sampled_worker_peaks.errors`。

诊断轮按 trace 对照 [Partial 写出规模](../reference/optimizer-statistics.md#partial-shuffle-bytes)，`write_scenario` 保存行数上界下的 PLAIN 值字节和非空块上界。原有 COUNT 与 SUM 组合还记录按历史系数推算的 `modeled_bytes_at_caps`，与 `shuffle_bytes` 分开。COUNT 单状态没有标定系数，只核对宽度和块数。误差不作为 CI 断言。

每个用例的 `diagnostics[].comparison` 只接受成功执行的同一 trace、query_id、生产阶段与 Shuffle ID，核对原始桶数和 map 域，保存[选中输出的 Exchange、端口和代际](../reference/runtime-observability.md#selected-hash-exchange)。只有这组无重试、无补算的夹具额外要求与本轮输出统计相同。规划或物化记录缺失、重复、错配时拒绝配对，不能按出现次序或最大代际挑选。用例要求四次诊断执行都匹配，排除 EXPLAIN、预热与计时轮。

`estimate_summary` 按请求统计匹配数、行数证据类型、模型覆盖数、回退原因、误差与估算耗时。误差方向为预测减实测，相对误差以实测为分母，实测零时保留绝对差，排除相对误差。行数上界只记录余量。模型误差单列，不能视为点估计精度。用 `python3 scripts/run_tests.py --suite tooling --tests shuffle_estimate_comparison` 检查错误配对及分母处理。

用例输出的 `artifacts` 目录内，`initial-shuffle.json` 保存资源回执、计时样本和诊断，`plan-*.txt` 保存初始计划。按 query_id 关联 Master 与 Worker 日志。计时仅覆盖客户端发送查询至消费结果，排除 SET、EXPLAIN、结果比较、启动与诊断。诊断中的 `shuffle_bytes` 是生产阶段输出字节，`read_bytes_by_task` 是经块路径关联的读取字节，包含重复读，不能当作网络流量。见[实验判定及限制](../reference/adaptive-decisions.md#first)。

## 本地 TPC-DS 功能观测

### DuckDB Frontend

`python3 scripts/run_tests.py --tests duckdb_frontend_tpcds_local` 仅显式选择时运行。在本机用独立 Catalog、Master、两个 Worker 和一个 DuckDB Frontend 对照固定的 99 条 SQL。使用 SF 0.01、AQE 开启、16 个查询分区和模拟 WebHDFS。可用 `LEMO_TPCDS_DATASET` 只读复用符合清单的数据集，或在生成数据时用 `LEMO_TPCDS_QUERIES` 指定原文目录。沿用下述 24 张表和 99 条 SQL 的摘要校验。参考端使用 DuckDB 2.0.0 默认 NULL 排序。

先通过前端读取 date_dim 并核对行数，再经 DuckDBFrontend.Execute 原样提交每条 SQL 一次。按查询编号等待、读取完整结果并释放。默认通过表示控制查询正确、99 条均已观测且参考查询成功。设置 `LEMO_TPCDS_REQUIRE_MATCH=1` 才要求全部结果匹配。查看 `runs/tpcds-duckdb-*/report.json` 的 `stage_counts` 和 `queries` 了解实际覆盖率。只有错误能明确定位时才归为解析、绑定或前端拒绝，其他明确拒绝保留在 submit。提交状态未知时不重放，观测失败。首个拒绝可能掩盖后续问题，`syntax_inventory` 仅说明原文含有哪些语法。运行目录保留报告和服务日志，临时仓库及参考结果在退出时清理。

### PG 兼容入口

`python3 scripts/run_tests.py --tests pg_resident_tpcds_local` 仅显式选择时运行，不随 all/e2e 自动执行。它使用当前构建、固定 DuckDB 2.0.0 数据生成器与 oracle，运行仓库固定的 99 条原始 TPC-DS SQL（默认 SF 0.01、单机双 Worker、AQE 默认开启，输入、仓库和结果使用本次运行独占的模拟 WebHDFS）。对照时可设置 `LEMO_TPCDS_AQE=off`。`LEMO_TPCDS_QUERY_IDS=96,19,12` 可选择子集，`LEMO_TPCDS_TELEMETRY=1` 开启 RPC trace；子集观测不代表 99 条全部通过。`LEMO_TPCDS_QUERIES` 可指定只读的原版 SQL 目录，全部 99 条摘要须匹配仓库固定清单；未指定时使用扩展提供的 SQL。显式子集逐条核对所选原文摘要，完整运行核对全部 99 条；两者均校验完整源表类型和数据文件摘要。需本机已有可加载的签名 `tpcds` 扩展；此入口不会向其他安装目录下载或写入扩展。数据与逐查询错误、结果比较保留在本 checkout 的 `runs/tpcds-local-*/`。

本地 `LEMO_TPCDS_SCALE` 接受 `0.01`（默认）或 `10`。SF10 默认沿用大规模查询的 300 秒语句、任务执行及接纳预算和 360 秒前端 RPC 预算，记录为扩展超时诊断，不作为 60 秒基线。规模记录在观测报告和数据清单中。若 DuckDB 扩展的原版 SQL 摘要与仓库固定清单不一致，生成数据时通过 `LEMO_TPCDS_QUERIES` 指向已验证的全套 99 条原文。在同一规模下复用首轮数据目录以比较开关。本机每张源表使用一个输入 Parquet 文件，导入受管表时指定 16 个分区。单机双 Worker 的观测不代表远端 HDFS nightly。

本地 99 SQL 对照可用 `LEMO_TPCDS_CBO` 和 `LEMO_TPCDS_CBO_JOIN_REORDER` 指定 [Master 的两个成本优化开关](../guides/deployment/cluster.md#cbo-controls)，均接受 `on`、`off`。未指定的开关沿用 Master 默认值（基础估算和成本重排都开）。观测报告的 `cbo` 和 `cbo_join_reorder` 分别记录显式值或 `master_default`，实际生效值可查 `cbo_policy`。三组对照分别使用 `off/off`、`on/off`、`on/on`，保持数据、AQE 与跟踪配置一致。开启跟踪时将执行请求与另行生成的 EXPLAIN 分开统计。小规模观测不代表 SF10 性能。

比较列统计预热时，设置 `LEMO_TPCDS_NDV_WARMUP=control` 或 `collect`。默认 `off` 保持原流程。两组在导入后分别对每张表发起一次仅投影 BIGINT 列的单行读取，检查首次统计查询均未命中。`collect` 使用真实后台任务，按表 ID 和字段 ID 等待整表 NDV 全部发布，未完成则失败。准备期关闭文件整理，两个单槽 Worker 预留 50% 维护额度，使用 1 秒计费窗口和 100 毫秒重试间隔，行数和文件数上限不变。两组保留 Metadata 和 PG，重新启动关闭采集的 Master 与双 Worker。测量前通过 `cluster-members` 核实两个新 Worker 的端点均匹配、状态为 `alive`、各有一个槽位且无预留或占用。就绪等待记在 `measurement_ready`，不计入 SQL 请求。若未在 60 秒内就绪，夹具报错并停止测量。

在同一份数据、同一构建上固定 AQE、CBO 和连接重排为 `on`，设置 `LEMO_TPCDS_REQUIRE_MATCH=1`。准备证据在 `observation/report.json` 的 `ndv_warmup` 与 `coordinator-warmup.log`。追踪轮用 `request_id` 关联实际执行的 `cbo_join_reorder`，单独核对 EXPLAIN。另用关闭追踪的平衡顺序比较 `request_seconds`。它从 PG 客户端发出 SQL 计至读完响应，不含投影预热、参考查询、单独编译、EXPLAIN 和结果比对。该对照包含统计读取及计划复用策略变化，不隔离系统页缓存。

默认模式仅检查观测是否完成。做正确性回归时设置 `LEMO_TPCDS_REQUIRE_MATCH=1`，全部所选 SQL 完成观测后逐条要求编译、执行和 DuckDB 参考查询成功，先核对返回列数（包括空结果）及每行宽度。结果按下述共用规则比较。任一失败、缺失或不一致均使测试失败，仍保留逐条报告。例如用 `LEMO_TPCDS_QUERY_IDS=24,70` 分别配合 `LEMO_TPCDS_AQE=on` 和 `off` 检查 Range 采样后的 Stage 复用及广播边界下的嵌套 Join。

<a id="tpcds-result-comparison"></a>
**TPC-DS 结果比较**

本地和 nightly 的 `strict_comparison_ok` 记录按原规则比较归一化值的结果。有顶层 `ORDER BY` 时逐行比较，其余按整行及其出现次数比较。`comparison_ok` 还考虑以下两种情况。Lemo 与 DuckDB 参考结果对照时仍校验列数和 DOUBLE 类型。DuckDB Frontend 采用与结果描述核对过的绑定类型，PG 使用 OID 701。空结果也必须提供类型证据。

- 只有所有排序键都能唯一定位到输出列时，才允许键值完全相同的行互换位置。每组内整行必须一一匹配，不能遗漏或增加重复行。仅因并列换序通过时记录 `tie_order_equivalent`。排序键无法定位时保持严格逐行比较。
- 仅声明为 `DOUBLE` 的列允许同号、非零、有限的值相差至多 4 个双精度表示间隔（ULP）。用到容差时记录 `double_tolerance_used`。容差不能合并或拆分并列组，也不能颠倒不同排序键的先后。其他类型和 NULL 沿用原比较规则。

本地 oracle 读取本次同一份 Parquet，以独立内存连接执行并消费结果；`oracle_query_seconds` 包含 SQL 解析、绑定、优化、执行和 Python 结果转换，不含连接、视图准备及子进程启动。原始 oracle JSON 记录线程数与来源。

`LEMO_TPCDS_DATASET` 可只读复用已有、摘要与所选规模均匹配的数据目录；`LEMO_TPCDS_QUERY_IDS=4,5,18` 可限定开发轮次，报告只声明所选查询。

`LEMO_TPCDS_TELEMETRY=1` 启用 RPC 边界日志与 Worker 传输计数快照，并在逐查询执行前保存 EXPLAIN 与前端 owned 计划。EXPLAIN 成功只证明计划生成；失败或取消时核对 master 的 `events.log`、`materializations.log` 与 RPC 终态，不再读取内部计时文件。此选项不调整超时、AQE 或查询文本。

本地 SF 0.01 的单条 SQL、Task 和 admission 预算默认均为 60 秒。需要延长等待诊断时，可指定 `LEMO_TPCDS_DIAGNOSTIC_TIMEOUT_SECONDS=120`（61..3600 秒），同时覆盖这三项预算。该参数不改变前端 RPC 预算（SF 0.01 为 500 毫秒，SF10 为 360 秒），runner 外层期限沿用原配置。报告记录实际 `statement_timeout_seconds` 和 `coordinator_timeout_ms`，并用 `run_purpose=extended_timeout_diagnostic` 区分延长预算的诊断结果与默认基线。

PG 脚本内部的 `tpcds-cardinality-audit` 未注册为 runner 用例。该分支只读核算固定数据中 Q64/Q72 热点 LP 的中间基数及等值绑定后再检查不等条件的关系前缀基数；大关系以频数乘积求和代替写出展开行，记录所用 SQL 和精确计数。它不改变生产查询，也不证明分布式查询完整执行正确。

未启用 `LEMO_TPCDS_REQUIRE_MATCH=1` 时，入口通过仅表示所选观测完成，查询拒绝、执行错误和结果差异须读取 `observation/report.json`，不能据 runner 的通过状态声称 SQL 全部通过。小规模空结果、未指定排序并列顺序和首个错误遮蔽后续缺口均须单独分析；这不是性能验收。

原生规划优化专项夹具显式启用 `LEMO_QUERY_TRACE_ENABLED`，将诊断根配置为本次夹具目录，结束后恢复原环境；读取 AQE 诊断前检查文件存在，不把缺少诊断当作规则未触发。计算键专项检查安全表达式物化为隐藏 Join 键及公开输出不扩列，并保留 NULL、重复行和完整结果袋对照，不再要求已退役的完整 Single Join 形状。

## 并发与资源

本地默认并发在启动时按有效 CPU 容量与当前可用内存计算一次：CPU 取在线数量、进程 affinity 与可读取的容器 quota 中的较小值，预留至少 1 核或约 25%；macOS 用 `vm_stat` 的 free + inactive 页保守估算可用内存，Linux 用 `MemAvailable` 并受可读取的容器剩余内存限制，不把 swap 算作容量。可用内存预留至少 2 GiB 或约 25%，剩余预算按测试槽位每项 2 GiB、编译任务每项 3 GiB 计算；两者最低为 1，并分别保持 8／12 的上限。内存探测失败按 2 GiB 可用内存保守回退为 1 并发；显式 `--jobs` / `--build-jobs` 仍覆盖默认值。这是给系统和其他应用留余量的启动时启发式预算，不是动态限流或整机资源保证。远端 nightly 独立使用站点持久配置的 **16 CPU、48 GiB、16 并发**，不采用本地保守默认。

资源槽位由 `cmake/TestResources.cmake` 的 `resource_1/2/4` 分类维护，与 UT/IT/E2E 分层独立；各入口保留迁移前的槽位需求，实际占用按本次 `--jobs` 上限截断。`external_catalog` 保留 `lemo_hudi_oracle` 资源锁，其他显式 RUN_SERIAL 继续由 CTest 遵守。层级迁移不修改超时、故障等待、数据规模或已有互斥关系。不同 checkout 的默认值互不构成整机统一配额；同机同时跑重任务时应明确调低参数。

`pg_iceberg_sql_ddl` 的本地受审共享 case 统一由通用 E2E 宿主管理，准入与隔离边界见[共享夹具合同](README.md#共享环境与-case-隔离)。原 CREATE 专用进程池不再承接本地路径；下述 HDFS 分组沿用原宿主。

`pg_hdfs_iceberg_sql_ddl` 的 93 个共享场景按 ADD（29）、DROP（9）、CREATE（55）分别连续注册。默认完整执行且各项成功时，每组只启动一次宿主，组内共用服务及基础表。DROP 组最后执行 `drop_suspended_portal_lock`，随宿主关闭回收命名语句 `drop_stmt`，避免后续 case 继承。允许集合由 `iceberg_ddl_admission_cases.py` 维护。每项继续执行原有 SQLSTATE、结果/命令标签、metadata 与 PG 元数据断言；CREATE 清理临时表/角色并核对空命名空间、用户和 search_path，DROP 清理权限角色并核对原表身份、head 和 Prepared Statement。单选仍可独立运行。共享宿主通过测试私有 socket 接收用例，单 case 预算包含首次启动；断言失败、超时或宿主退出后销毁环境，后续 case 重新准备。离开组或切组时确认正常清理；其余 18 个场景继续独立启动，不回流通用池中另行接入的 HDFS 白名单；本地/真实 HDFS 的通用共享路径保持原归属，不修改串行限制。

脚本驱动的多 case E2E 将入口原有的 `TIMEOUT` 用作每个 case 的执行预算。整入口运行的 CTest 外层期限覆盖所有已声明 case 与收尾时间，单独使用 `--case` 时只分配所选用例的预算与收尾时间。用例超时由 pytest 记录为失败，清理后继续执行同入口的其他用例。资源槽位和串行约束仍以入口为单位。

`DISTINCT ON`、排名窗口帧以及 `JOIN USING` / `NATURAL JOIN` 可通过 `pg_distinct_on*`、`pg_rank_frames*` 和 `pg_join_using_*` 各专项入口选择。

`pg_resident_decimal` 和 `pg_resident_decimal_mapping` 提供 Decimal 计算及外表映射的单 case 入口。`pg_resident_pinned_queries` 分别提供固定 Q96 和 Q19 的选择入口。通用 `pg_resident` 保留 Q96、Q19 与双 Worker 统计及 Worker drain 的联合检查。

## 环境与隔离

仅选择 `module_boundaries` / `console_diagnostics` 这些 CTest 脚本检查且未追加运行制品时，runner 用 `LEMO_SCRIPT_TESTS_ONLY` 注册同一脚本命令，默认构建目录为 `build/test-runner-scripts`，不进入 frontend/引擎依赖准备。该依赖选择与层级独立，Console 诊断归 UT；选入需要引擎的测试或追加 `--prepare-target` 时沿完整构建准备并注册。源码分类、实际注册和资源检查仍执行，构建回执区分这两种配置。

仅选择 `catalyst_trees`、`planning_heap`、`planning_collector`（可组合上述脚本检查）时，runner 自动选择 `build/test-runner-foundations` 与 `LEMO_FOUNDATION_TESTS_ONLY`，只准备已验证的 standalone cppgc；不准备 DuckDB、PG、gRPC 或 Boost。基础目标源码和链接关系由 `cmake/Foundations.cmake` 同时供完整构建和基础配置消费，测试注册、超时和资源标签沿原定义。该配置检查基础库链接闭包，不允许引入引擎或角色实现。混入其它主工程测试或指定任一 `--prepare-target` 时，恢复完整主工程配置；显式 `--build-dir` 保持有效，配置回执记录模式以拒绝跨模式陈旧制品。`--list` 预览实际依赖，基础模式不改变日常 `prepare_dev.py` 的 C++/PG 准备范围。


新建安装、构建和报告使用本 checkout 的 `.deps/test-runner/`、`build/test-runner/` 和 `runs/test-runner/`（固定 Iceberg bootstrap 的不可变下载/源码仍在本 checkout `.deps/`）；校验通过的现有原生安装可以只读复用。拒绝将写入路径通过 symlink 指向其他 checkout。同一 checkout 的 runner 用非阻塞锁排他，重复启动立即报错。中断只终止自己创建的子进程组，不使用全局 kill 或清理其他终端的进程。

这里的隔离指安装、源码、构建和报告目录；测试仍使用各自拥有的系统临时目录。Python 安装使用仓库固定 wheels；不修改其他虚拟环境、已安装依赖或构建制品。Maven 专项仍沿其已有配置，本次分区/HDFS 材料不包含额外 JVM 专项依赖。

DuckDB C++ 的归档、实际库/头文件与运行版本均核对；PG 核对 17.4、归档来源摘要和当前 Portal 补丁摘要。gRPC 1.76.0 及其固定 gitlink 依赖按 `scripts/grpc-sources.json` 的官方归档 SHA-256 和实际源码回执校验；BoringSSL当前使用官方GitHub镜像同一提交的固定归档SHA，未启用可选的`tree_sha256`替代校验；获取来源和等价树核验见[gRPC来源说明](../work-items/grpc-transport.md#固定提交的归档校验)。两种工具链内分别构建。Python 固定 DuckDB 2.0.0 / PyIceberg 0.10.0 / PyArrow 26.0.0 / Moto 5.2.4 / grpcio 1.76.0 / Protobuf 6.33.0，扩展核对固定压缩归档与解压内容，并实际加载。Hudi 与 metadata oracle 使用源码摘要命名的独立安装，记录源码和构建输出摘要，旧 oracle 缺少匹配证据时重新准备到独立目录。元信息构建也与 `.deps/metadata-build` 分离。

入口本身可由 Python 3.9+ 执行；仓库固定 DuckDB/PyArrow wheels 要求用于新建 venv 的解释器为 CPython 3.12，缺少兼容解释器时在安装前报错。`--cache-from` 可只读复制固定 gRPC 源码归档，也可复用旧 metadata 构建缓存中的 CRoaring/Nanoarrow/utf8proc/nlohmann-json 下载包，经 bootstrap 固定摘要校验后使用本地 URL，不复用原构建和对象文件。

环境准备调用现有 bootstrap，不覆盖旧安装。测试子进程移除 HTTP 代理和旧私有 PG debug 标志；依赖下载仍使用调用者的下载环境。选中完整 all 时逐项对照 CMake 源码声明与配置后注册，不能靠固定测试总数判断完整性。真实远程 S3/HDFS 的专用凭据/服务验收不由本机模拟测试自动覆盖。

成功测试现场的保留与已接入夹具范围见[测试产物的保留边界](README.md#测试产物的保留边界)；`--tests fixture_cleanup` 仅验证私有数据库/模块清理边界，无引擎依赖。runner 本身不全局扫描或删除历史现场。

## 报告与退出码

每次准备/执行创建新目录，打印 `report.json` 路径。`suite` 是选择参数，完整范围由 `selection`、`case` 与逐项结果共同确定；`suite: all` 搭配 `--tests` 仍是过滤集合，不能报告为完整回归。报告的 `layers` 记录每个选中入口的边界层。报告记录源码摘要、checkout、测试选择/具名场景、构建与测试并发、依赖需求、实际注册、逐步命令日志及逐项结果；CTest 另有 JUnit XML。预检或准备失败为 `environment-failure`，实际测试失败为 `test-failure`，缺失/跳过项不视为通过。只准备成功为 `prepared`，不声明测试通过。

退出码：0 成功（须区分 list/check/prepare/run 模式），1 测试失败，2 环境/选择/准备失败，130 中断。失败复验不会追改首次日志。是否需要完整回归仍按[测试选择规则](README.md)确定；不得因为入口统一而每次默认全量，局部修改优先具名选择。

## 显式远程组群验收

`membership_remote` 是必须按名称显式选择的外部环境检查，不随 `--suite all` 或 `--suite it/e2e` 自动连接远端。通过 `LEMO_MEMBERSHIP_REMOTE_CONFIG` 指定操作端独立JSON文件；没有配置时明确失败，不用跳过伪装成通过。配置只保存主机、独立目录、已存在的镜像ID、只读依赖位置和SSH control socket目录，不保存口令或私钥。

```sh
python3 scripts/run_tests.py --tests membership_remote --list
LEMO_MEMBERSHIP_REMOTE_CONFIG=/ops/membership.json \
  python3 scripts/run_tests.py --tests membership_remote --jobs 1 --build-jobs 1 --prepare-timeout 3600
```

该检查在新建的远端目录内准备当前源码，通过远端同一runner核验固定依赖并单任务构建测试服务；不会复用其他活动checkout的build或安装软件。测试服务使用生产ClusterQueryService/Registry/transport，拒绝SQL；轻量Worker夹具通过真实TCP提供inventory并发送注册与上报心跳，不实例化大量DuckDB。当前场景为1000/5000/12000成员逐级接入、短暂停报、连接重建以及部分成员超过默认租约后的重新加入。停报只影响自有发送协程，不修改宿主防火墙或qdisc。

构建容器限1核/2GiB，master限1核/1GiB，发生器限0.75核/768MiB；不调整宿主文件描述符或网络参数。既有镜像、依赖、服务和数据只读保留；finally仅停止/移除本轮记录的容器，目录、日志及制品继续保留。报告同时保存源码清单、原生准备记录、分阶段成员与延迟、容器资源和清理结果。通过只证明该受限环境中的真实协议控制面场景，不代表万台物理机器、完整Worker客户端或SQL执行容量。

## 真实进程专项的远端存储

`scheduler_remote`、`membership_process_remote`、`scheduler_process_remote` 从运行 runner 的环境读取一套专用测试 Catalog 和 WebHDFS 配置。先启动相同版本的空测试 Catalog，所有参与主机应能访问它和同一 HDFS 命名空间。不同测试使用独立的 Catalog 和目录，避免复用端点读到旧回执。以下为示例。

~~~sh
export LEMO_TEST_CATALOG=catalog.test:7050
export LEMO_METADATA_WAREHOUSE_URI=hdfs://testns/bench/tables
export LEMO_STORAGE_HDFS_WEB_ENDPOINT=http://namenode.test:9870
export LEMO_STORAGE_HDFS_USER=bench
~~~

[配置入口](../../scripts/remote_fixture_storage.py)从仓库 URI 推导命名空间和同级的 `-query-results` 结果前缀，允许显式指定同命名空间、不重叠的 `LEMO_STORAGE_RESULT_ROOT_URI`。仅传入列出的非密钥参数和固定后端。调度专项保留归档 180 秒，计时结束后等待 Master 回收再停止 Worker。中断后须核对本轮专用 Catalog 及远端前缀；容器清理不删除外部存储。模拟成员 RPC 的 `membership_remote` 不启动真实 Worker。

## 显式跨机 TaskSet 验证

先配置[真实进程专项的远端存储](#真实进程专项的远端存储)。

`scheduler_remote` 必须按名称选择，不随 `all` 或 `it` 自动访问远端。它使用 runner 的固定 Python；新建远端构建前，须经本地 runner 准备固定 gRPC 归档缓存 `.deps/grpc-downloads`，入口校验摘要后传入远端独立 checkout，在断网构建容器内沿同一 bootstrap 准备源码，不复用其他 checkout 的对象文件。先由操作端建立 SSH control sockets，再用 `LEMO_SCHEDULER_REMOTE_CONFIG` 指向独立 JSON；配置只保存主机、socket 目录、已有镜像的完整 ID、只读依赖根、独立远端目录和本 checkout 的输出目录，不保存凭据。

```sh
python3 scripts/run_tests.py --tests scheduler_remote --list
LEMO_SCHEDULER_REMOTE_CONFIG=/ops/taskset-remote.json \
  python3 scripts/run_tests.py --tests scheduler_remote --prepare-timeout 3600 --jobs 1 --build-jobs 1
```

配置字段由 `scripts/test_scheduler_remote.py` 校验：`master`、`build`、两个 `workers` 合计三台主机；`images` 按主机指定已有镜像；`dependencies` 在构建主机提供含 `duckdb/`、`pg/` 的只读目录；`root` 必须为新的 `/tmp/lemo-taskset-*`，`name` 为独立同前缀容器名，`output` 必须位于本 checkout 的 `runs/`。

原生构建和 Linux 聚焦测试经远端同一 runner 执行，构建容器限 1 核/2 GiB、单构建与测试任务、低 CPU 和 I/O 优先级。额外运行制品通过 `--prepare-target lemo --prepare-target cluster_service_fixture` 登记，不复用其他 checkout 的 build。master 限 0.5 核/512 MiB；两个 Worker 分别限 0.25/0.5 核及各 512 MiB，每个 Worker 一个槽位、一个计算线程、64 MB DuckDB 预算。运行进程使用新目录和动态端口，不改变宿主防火墙、资源设置或现有服务。

测试编译器只接受固定 fixture，不走 PG SQL 绑定；一行 Parquet 来源在独立目录生成，经真实 Worker 计算及 master 结果交接。场景包括预热、单查询 128/512/2048 Task、四查询各 128 Task、运行中取消及取消后的再次查询。成功结果按行数和值校验，派发日志检查 FIFO，注册表检查容量和预留回收；进程 CPU/RSS/HWM、容器限制及原始日志随报告保存。fixture 的准入等待保持 15 秒，不为大批次放宽；查询失败会记录原状态并继续其余场景，整项测试仍返回失败。CLI 客户端在 master 容器内执行，分享其 CPU 配额；master 进程 CPU 不包含 CLI 子进程 CPU，因此这些样本不能当作独立 master 的极限吞吐。该入口是两台真实 Worker 的物理跨机证据，不代表大规模 Worker 数、SQL 优化器性能或其他服务不受任何系统噪声影响。

结束或失败时仅停止并移除本轮带专属标签的容器，保留目录、源码清单、失败构建与查询证据。已有容器、镜像、依赖安装和数据保持原状；跨机库包记录确切构建制品和依赖摘要。

同一制品补齐剩余场景时可在独立配置中给出 `cases` 子集，以及 `reuse` 的原远端 `root`、本地 `source_manifest`、`release_manifest`、`native_log`。入口核对运行/fixture/构建源码和三台主机上的全部制品摘要，并确认原 Linux 检查通过后，只读挂载原 release；新运行仍使用新的 root、name 和 output。不得通过复用跳过已变化制品的验证，也不覆盖先前失败报告。
成员 gRPC 工具：`membership_wire` 是本机双 Worker 协议检查。显式选择 `membership_remote` 前须通过 runner 准备本地 native 制品，生成 `build/.../generated/transport_pb2.py` 并保留 `.deps/grpc-downloads` 固定归档；远端 load image 需预装 grpcio 1.76.0 / protobuf 6.33.0。runner 使用固定 Python，传送生成消息及校验过的归档，远端保持原有资源与故障约束，不自动触发远端测试。

### 显式远程 TPC-DS 观测

`tpcds_remote` 只按名称运行，不随 `all/e2e` 自动连接环境。操作端先建立 SSH 认证，再以 `LEMO_TPCDS_REMOTE_CONFIG` 指定不含凭据的 JSON：`output` 是本 checkout 的 `runs/` 子目录，`driver` 是该目录内的观测脚本，`main_commit` 固定被测提交，`queries`、`rounds` 是必须完整记录的查询与轮次；可选 `engines` 为 `lemo`、`spark` 的非空子集，省略时要求两者。单引擎诊断不启动或填充另一引擎。脚本负责独立环境的部署、原始结果、错误、HTML 和 `comparison.json` 收集；构建与环境准备仍调用统一 runner。

显式远程观测可用正整数 `scale_factor` 指定数据规模，省略时为 10；报告使用对应的 `groups.tpcds_sf<scale_factor>`，不得将其他规模标记为 SF10。该字段只用于显式驱动的记录核对，不改变内置 nightly 固定 SF10、99 SQL 和轮次合同；数据身份、实际拓扑及重复结果由本次驱动核验并记录。

先执行 `python3 scripts/run_tests.py --tests tpcds_remote --list`，然后通过同入口执行，默认按观测总时长设置 `--prepare-timeout`；显式远程配置可用非负整数 `observation_timeout_seconds` 单独设置观测进程期限，0 表示不设该期限。该字段仅作用于 `tpcds_remote` 观测子进程，不改变准备/构建、其他测试、SQL、网络或运行时故障期限。此项通过仅表示观测及报告完整，不表示 SQL 全部成功、结果一致或性能通过；具体结论必须读取报告中每条查询的状态和比较结果。

## 编译缓存与固定依赖复用

默认 `--compiler-cache auto` 为主工程及独立 C++23 metadata 使用 PATH 中已有的 ccache 作为 C/C++ launcher；未安装时正常直编，`--compiler-cache ccache` 要求安装，`--compiler-cache off` 显式关闭。保留 ccache 默认的编译器、头文件、参数与工作目录校验，不设置 sloppiness、不忽略编译参数、不改用户全局缓存大小或清理规则。ccache 使用其原有缓存位置与容量配置；本入口不安装软件。

runner 显式打印编译缓存启用、主动关闭或 PATH 中缺少 ccache，并将原因记录到 `build_cache.compiler_cache_status`；依赖包命中不代表编译缓存命中。首次制包在依赖下载/编译前统一检查平台重定位工具（Linux 的 patchelf；macOS 的 otool、install_name_tool、codesign）；需要构建 PG 时同时检查 make、patch、bison、flex，一次列出缺项。已有包命中和归档导入不要求制包工具。版本和编译器兼容性仍由既有工具链身份及上游 configure 校验，前置工具清单不证明网络、磁盘或整套构建一定成功。

独立 gRPC 构建配方与 `cmake/GrpcSource.cmake` 的参数必须一致：当前按固定 JSON 配方传递 `LEMO_GRPC_SOURCE`、`LEMO_GRPC_INSTALL`，内部项目名为 `lemo_grpc`。迁移参数时必须同时调整声明、调用方和合同测试；单独改入口会使配置可能通过却没有安装产物，安装回执必须拒绝缺少必需产物的结果。

默认 `--grpc-build cached` 将固定 gRPC 及其子依赖独立安装到当前工作区 `.deps/test-runner/grpc-builds/<identity>/install`。身份包含固定来源清单、`cmake/GrpcSource.cmake`、实际执行的 `scripts/grpc-build-recipe.json`，以及编译器路径/内容/版本、CMake、系统/架构、SDK、构建类型及相关环境参数；下载目录、下载/校验/缓存 helper 的整个脚本不再作为 gRPC 编译输入。构建入口直接消费该 JSON 中的项目模板和 configure/build 参数，改实际配方必然改变身份。主工程使用同一编译器，并以导入目标链接已验证安装；切换测试集合或当前工作区的 `--build-dir` 不再重复编译这套依赖。每次复用核对安装回执及文件实际 SHA-256；损坏安装拒绝复用，不以存在目录当作成功。旧 gRPC 回执仅对 `build_cache.py` 中登记且核对过的固定脚本摘要组合进行只读等价判断：当前 JSON 必须仍为初始等价配方，源码清单、CMake 配置、工具链和其他身份字段全部相同，并继续校验每个产物摘要；不改写旧回执，未知旧配方或新配方变化不兼容。兼容依据是 `b115a500` 的原始 CMake 项目模板和调用参数，与固定 gRPC 1.76.0（`f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`）的 CMake install 配置；未更改上游源码、安装开关或编译标准。该兼容仅用于 gRPC 单库回执，不放宽整个 native/metadata 组合包或 DuckDB 的独立身份校验。首次准备仍需完成一次依赖构建。成功安装并校验后删除这份依赖的专用构建暂存目录，只保留可复用安装和 ccache，避免同时长期保存对象文件和安装副本；失败准备不清理其诊断现场。

默认 `--dependency-reuse auto` 分别取得 DuckDB、PostgreSQL、gRPC，以及所选 Boost 头文件、libhdfspp、原生 HDFS writer 的不可变组件包，保存在既有 `--dependency-cache`（默认 `~/.cache/lemo/native-v1`）下的 `components-v1/<component>/<identity>/`。各组件只跟踪自己的源码、补丁、实际配方、工具链和包布局版本；DuckDB 的额外原生头文件导出也进入其身份。gRPC 配方改变不使 DuckDB/PG 失效，PG 补丁改变不使另两项失效。共用缓存协调代码不作为三个组件的统一编译输入；修改组件导出或重定位语义时必须更新该组件的 layout 版本。发布与命中均检查消费方必需的产物，包括 DuckDB 导出头文件、PG 服务端头文件和工具、gRPC 代码生成工具与 CMake 配置，以及 metadata 的 Iceberg、Arrow 和 Parquet 头文件与库。Linux 上的 C++ 依赖还按所选编译器和编译标准读取标准库版本及 ABI 宏，缺少这些信息的旧身份首次需要重新准备。命中逐文件核对实际 SHA-256、完整文件集合及权限，不解压、重定位或重新复制安装。显式 `--duckdb-root`、`--pg-deps`、`--grpc-prefix` 只覆盖对应组件，其余未指定组件继续使用同一自动缓存；显式安装仍只读核验。损坏组件拒绝复用并保留现场，不原地修复；其它组件保留原身份。

首次缺包按组件身份加锁，在当前 checkout 构建并校验来源，再复制到私有暂存目录、重定位、封存只读权限并原子发布；构建目录不共享。只在新副本中临时恢复重定位所需写权限，旧安装和旧包保持只读。每项发布前再次核对构建输入；并发只发布一次，失败不发布半成品。同一个新 worktree 可直接消费各组件的不同缓存路径。Boost/libhdfspp/HDFS writer 沿用同一个组件发布器、锁及密封校验：Boost 身份包含固定头文件配方；SDK 还核对平台、实际工具链，libhdfspp 另绑定 gRPC 安装回执及显式 C++23 编译器。metadata 的 libhdfspp 走同一配方但使用独立身份，不混用 ABI。SDK 发布和命中均校验来源与输出回执，包含打包需要的许可证。HDFS writer 使用布局 2，把上游许可证、Cargo.lock 和锁定依赖的许可材料随安装放入 `share/hdfs-writer`，打包直接读取该目录。SDK 包只携带安装、必要 Boost 文件、许可材料及来源回执，不携带源码、对象树、Cargo 缓存或 Rust 工具链；缺乏完整工具链身份的旧 SDK 不直接追认为新包。Boost 的完整旧来源/输出回执可供只读迁入。cppgc 继续使用原独立缓存；nightly 注入固定缓存路径并使用相同组件实现，显式依赖覆盖仍保持严格校验。

旧 native 组合包仍支持归档导入/导出：显式 `--dependency-archive` 或 runner 的 `--native-package-only` 沿用原整包合同。普通组件缺包时可从缓存中旧组合包逐项迁入：核对该组件已记录的工具链/源码与实际文件，另一组件改变或损坏不使合格组件失效。旧 gRPC 仍受原配方等价白名单约束；DuckDB 必须有自身工具链回执。旧 PG 若只有版本和 Portal 补丁回执、没有 PG 自身的完整构建身份，不借用组合包内 gRPC 的编译器身份；首次在新身份目录构建并记录，之后独立复用。未知来源不补写成“已验证”。组件包不自动复制为整包或生成压缩归档，也不自动清理历史缓存。

gRPC 保留上游 CMake 导入目标的相对前缀，pkg-config 元数据改为相对前缀；PG 保留 `pg_config`/运行时路径重定位，制包时将动态库引用改为 loader-relative。macOS 用 `install_name_tool` 并重签修改后的文件；Linux 制包需要已安装的 `patchelf`，消费已有包无需再次修正二进制。系统库、OS/架构和工具链兼容性仍需满足，不是跨平台通用包。独立 metadata 的 C++23 依赖仍按原工具链独立构建，不复用主工程的 gRPC 二进制。

可复制归档与 SHA-256 到另一环境，再执行 `python3 scripts/prepare_dev.py --dependencies-only --dependency-archive /artifacts/IDENTITY.tar.gz`。配方/工具链不匹配会拒绝导入。显式 `--pg-deps`、`--duckdb-root` 或 `--grpc-prefix` 是特殊部署/诊断路径，会关闭默认组件包选择；调用者仍须保留这些显式路径，不能将其当作独立包保证。

准备耗时分三类：包命中只做身份/文件校验和库加载；首次制包或归档导入涉及复制、重定位、压缩/解压；项目源码变化后按 Ninja 的依赖图编译/链接。只保证命中路径不重复下载/编译依赖，不承诺任意新 worktree、源码改动、磁盘或整机负载下均在固定秒数完成。CMake 配置缓存记录源码文件集合及配置脚本/数据的内容：普通 C++/头文件内容变化交 Ninja 处理，源码增删、构建声明和配置模板变化仍重新配置；不以配置命中代替目标构建。ccache 不缓存链接，跨 worktree 的路径/调试信息也可能降低编译命中率；默认不放宽其正确性检查。报告中的 `native_components` 按组件记录 key、路径、hit/imported/built 状态及耗时；准备失败也保留已完成组件的记录。显式整包流程仍记录 `native_package`，各 `commands[].seconds` 记录实际命令耗时。

`--grpc-build embedded` 可显式使用原嵌入构建方式；切换模式会改变主工程依赖身份，须重新准备。已有主构建目录不自动删除。编译器切换若使 CMake 重置并丢失命令行选项，runner 在构建前至多重放一次完整配置并核对 launcher/依赖前缀，避免静默回退为嵌入构建。`--cache-from` 仍仅按原规则只读复用归档。

源码依据为固定 gRPC 1.76.0（`f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`）的 `BUILDING.md`、CMake 包导出和 `test/distrib/cpp/run_distrib_test_cmake_module_install.sh`；PG 17.4 的 `src/bin/pg_config/pg_config.c`、`src/port/path.c::make_relative_path`、`src/Makefile.shlib` 及安装 PGXS 的 `Makefile.global`。采用安装后消费和 PG 原有路径重定位，新增包锁、回执、归档及平台动态库修正；未改变运行时协议。未运行上游发行测试，也未检查出上游覆盖本项目整包生命周期的测试；包迁移/损坏/并发/恢复由本项目 `build_cache` 契约检查，真实运行边界按实际所选测试报告。

当前大测试单元的后续拆分应按行为所有者拆成独立 `.cpp`，仅共享声明与小型夹具，保留原测试名、场景、故障和超时。Worker 执行测试现已按 native/input/output/shuffle 分成独立 `.cpp`；master 派发管线也已从文本包含的头文件移为独立 `dispatch_pipeline_contracts.cpp`，共享夹具仅放声明、通用断言和小型异步 Backend；仍需优先评估 `control_test.cpp` 的 callbacks/status/recovery，不能仅把实现搬进被同一 `.cpp` 包含的头文件。

## standalone 同进程宿主准备

`deployment_standalone` 为具名专项，不进入默认 `--suite all`；执行时须同时传入 `--tests deployment_standalone --standalone-host`，未启用该模式时在选择阶段拒绝。使用 prepare_dev.py --standalone-host 或对具名测试使用 run_tests.py --standalone-host。入口选择与元信息服务相同的 C++ 编译器，原生依赖仍经过正常来源、工具链和文件校验；默认使用独立 build/standalone-host，不借用 common 构建对象。--metadata-compiler 可显式指定。编译标准保持计算库 C++17、元信息适配 C++23；runtime.cmake 复用当前图的基础目标，只编译一套实现。不会将独立服务构建的 metadata_foundations 加入宿主。

具名用例 `deployment_standalone` 使用独立模拟 WebHDFS，检查单机默认 DuckDB 查询、PG 绑定前的受管表读取与 Web 查询、无 PG 的 Web 启动、前端和 Web 端口冲突后的回收、单实例拒绝、PG 查询与目录布局。正常停机后，独立 Catalog 读取同一份数据。清空临时目录再次启动时检查 Catalog 缺失拒绝、完整数据恢复、表身份、快照、DuckDB 查询和 PG 绑定。旧 PG 目录仍可启动。另在默认不启用 PG 和 Web 的实例中中断 Worker，检查 DuckDB Frontend 与控制端一同退出。该入口不覆盖多机或 HA。默认 SQL 测试和安装仍采用 common。

## Nightly 测试与显式归档

### 总入口

`python3 scripts/run_nightly.py` 默认串行执行打包、安装、完整 nightly 测试和清理。可以传入已有基础包跳过打包，此时不要同时指定编译类型、优化等级、构建并发或编译缓存策略。完整 nightly 的结果默认不归档。

```sh
# 完整 nightly
python3 scripts/run_nightly.py --build-jobs 16 --worker-count 2

# 或者复用已有基础包，只跑一次 Lemo Q64 和 DuckDB 校验
python3 scripts/run_nightly.py --nightly-prepared /absolute/PACKAGE --tpcds-trace 64
```

### 分步调用

用下面的独立入口可以把准备、测试和资源释放分开。各阶段自行校验输入，失败时在该阶段停止。入口拒绝独立的 `--check-only`。`--list` 只在本地预览选择。使用下列命令时，保持 `LEMO_TPCDS_REMOTE_CONFIG` 未设置。该变量会把 `--nightly` 转交外部驱动，内置安装、单轮和 trace 入口均拒绝该配置。

| 阶段 / 脚本 | 输入与参数 | 成功交付 |
|---|---|---|
| 编译打包：`python3 scripts/build_package.py` | 当前源码；`--build-type Debug\|Release\|RelWithDebInfo`、`--optimization O0\|O1\|O2\|O3\|Og\|Os`、`--build-jobs`、`--compiler-cache auto\|off\|ccache`、`--dependency-reuse auto\|off`、`--dependency-cache`、`--cppgc-dependency-cache`、`--metadata-dependency-cache`、`--build-keep-going`、`--prepare-timeout` | 基础包和来源/文件回执；输出 `Package:` 目录并登记 `runs/nightly/prepared.json`。不部署，不运行 SQL，也不校验 SF10 数据环境 |
| 安装部署：`python3 scripts/install_deploy.py` | `--nightly-prepared <基础包目录>`；`--worker-count`、测试模式与基线参数；需要性能独占时 `--nightly-exclusive` | 校验安装包和固定数据、申请运行资源、安装配置并启动 Master、Workers、SQL 前端及相应 Spark 服务；等待服务就绪，输出 `Deployment:` 目录。测试客户端等待触发，不执行测试 SQL |
| 提交测试 `python3 scripts/submit_tests.py` | `--nightly-deployment <部署目录>`，测试模式与安装一致 | 只执行已有部署的测试、比较和报告。成功后保留部署登记，输出 `Report:` 路径 |
| 清理环境 `python3 scripts/cleanup_deployment.py` | `--nightly-deployment <部署目录>` | 释放该部署的容器和资源登记。可取消未提交的部署，不执行 SQL |

nightly 基础包包含独立 metastore 制品及运行库，编译准备沿 `prepare_dev.py --with-metadata`。安装阶段的 control 容器仍使用原 CPU/内存预算，由正式 `start_role.py common` 监督两个独立的 metastore/Master 进程；一个退出即停止另一个，正常停止先退出 Master 再退出 metastore。这是 common 的进程部署，不是 standalone 同进程模式。安装客户端在宣布 `lemo.ready` 前挂载[只读 Iceberg 目录](../guides/tables/external-catalog.md)，用 PG 映射 `external_tpcds`、创建 `business` 内表，逐表执行 `INSERT INTO business."表名" SELECT * FROM external_tpcds."表名"`，检查写入行数与提交后行数。失败或未知结果终止该次部署。测试阶段不再初始化，数据量、SQL、轮次和 Worker 预算保持。

完整 nightly 和 Lemo 单轮在导入后关闭 PG，启动独立 DuckDB Frontend，用 business 下的 date_dim 行数核对读取路径，成功后才宣布就绪。每轮的原始 SQL 经产品 CLI 送到该服务，计时包含 CLI 启动、提交、收完结果、退出和客户端解码，排除服务启动、空闲等待、对照及写报告。每次保存查询编号和绑定列类型，提交状态未知时不重放。独立 DuckDB oracle 沿用 DuckDB 默认的 NULLS_LAST。报告系列带有 -duckdb-frontend 标记。历史 PG 报告和 trace 专项仍按 PG 口径处理。

默认站点沿用现有 HA 名称 `cspark-hdfs3` 和 Spark 安装目录，PG 17.4 源包从站点共享材料目录的 `postgresql/` 读取。站点使用 `hdfs_dataset.prefix` 下的 `iceberg/` 作为一次性发布的固定仓库。安装阶段先检查站点已有的固定数据，在服务启动前准备该目录。首次缺少目录时，控制端通过已有 Remote 传输固定 Parquet 副本，复用 runner 的 CPython 3.12 与离线 PyIceberg/PyArrow 环境运行 `scripts/nightly/publish_iceberg.py`。每批校验原始输入摘要和写回值，每表提交一个快照，核对文件集合和总行数，在独立临时目录上传并核对归档 SHA-256 后以 HDFS rename 发布。首次准备需要控制端容纳源副本、输出和归档，站点需有创建固定目录的权限。发布后目录由站点长期保留，部署清理不删除它。后续直接验证 publication.json 的来源、仓库位置和所列文件 SHA-256，缺失或冲突即失败。版本变动需发布到新的数据集前缀。Spark 和 oracle 继续使用原 Parquet，Lemo 用新系列标记记录初始化方式。

当控制端与站点之间带宽有限时，可在站点的 `hdfs_dataset` 设 `publish_on_host: true`。仅首次缺少仓库时，安装入口使用已分配的 control CPU 和内存，在无网络的站点构建镜像中用同一发布工具转换，避免原始数据和归档往返控制端。容器只读挂载数据、已核验的基础包源码和固定下载目录，使用 runner 的 CPython 3.12 离线依赖。站点须容纳容器内的转换结果、临时归档及解包目录。归档摘要、HDFS 发布和后续验证规则不变。失败时停止部署，不自动换用其他环境。

打包时用站点 JDK 的 `javac` 和已核验的 Spark JAR 中的 Hadoop API 编译 `scripts/nightly/HdfsVerify.java`，随 `full-runner.jar` 发布。安装阶段先核验包内文件和 JAR 摘要。HDFS 站点通过 `bin/hadoop jar` 启动一个 JVM，复用指向当前 active NameNode 的文件系统客户端，最多同时读取 4 个文件。原始 Parquet 和 Iceberg 发布清单中的每个文件均独立读到 EOF 并核对 SHA-256，保留 HDFS 自身校验。清单条数不符、读取或摘要失败、缺少完整回执、超过原有 600 秒时限均终止安装。安装日志记录批量核验的文件数和用时，计时包含客户端启动，不含仓库发布和后续导入。此步骤不启动 Spark 作业。

自备站点可提前用同一发布工具准备。参数依次为固定 Parquet 根目录、尚不存在的本地输出目录和最终可见的仓库 URI。表和结果都使用远端存储，发布 URI 须对应最终可访问的仓库位置。对象存储 trace 使用 `object_source.prefix` 下的 `iceberg/`，S3 使用固定索引，须由站点预发布。该专项无默认 HDFS 的发布文件逐一摘要检查。

`--nightly-site <站点文件>` 在编译和部署时选择环境，未指定时读取 `LEMO_NIGHTLY_SITE` 或默认站点。第三阶段使用部署记录中的站点配置。内置远端构建默认使用 Release、站点登记的并发及 14,400 秒准备超时。省略 `--optimization` 时使用工具链对应构建类型的默认优化。该选项只改变主工程编译选项，固定依赖仍用各自配方。切换优化等级会按正常缓存键重编译，保留既有缓存。

打包和安装分别在当前 checkout 的 `runs/nightly/` 下创建独立目录。安装时建议显式指定 `Package:` 输出的目录。省略 `--nightly-prepared` 时，入口读取 `runs/nightly/prepared.json` 指向的包，仍会核对准备状态、构建输入、主机及远端包文件。执行时传入 `Deployment:` 输出的目录。

```sh
python3 scripts/build_package.py --build-type Release --build-jobs 16 --compiler-cache ccache
# 将 PACKAGE 替换为上一步输出的绝对目录
python3 scripts/install_deploy.py --nightly-prepared /absolute/PACKAGE --worker-count 2
# 将 DEPLOYMENT 替换为上一步输出的绝对目录
python3 scripts/submit_tests.py --nightly-deployment /absolute/DEPLOYMENT
python3 scripts/cleanup_deployment.py --nightly-deployment /absolute/DEPLOYMENT
```

普通部署只接受一次提交。完成后状态为 `submitted`，计算服务已为 Oracle 停止，需显式清理。兼容命令 `run_tests.py --nightly --nightly-deployment <目录>` 将普通部署的提交与清理合并。总入口也沿用这一行为。执行阶段发生异常时仍尝试清理，逐 SQL 结果单独查看报告。

### 反复调试选定 SQL

仅在 trace 安装时加 `--reuse-deployment`。下例使用同一组 Master、Worker、PG 和已导入的表，每次提交用独立连接，结果和 trace 各自写入新的 `runs/nightly/<提交编号>/`。后续提交和清理始终传原来的部署目录。

```sh
python3 scripts/install_deploy.py --nightly-prepared /absolute/PACKAGE --tpcds-trace 64 --reuse-deployment
# 将下行的路径换成上一步的 Deployment 输出
DEPLOYMENT=/absolute/DEPLOYMENT
python3 scripts/submit_tests.py --nightly-deployment "$DEPLOYMENT" --tpcds-trace 64
# 仅当代码变动时，用 build_package.py 生成新包，再在同一部署上换包
python3 scripts/install_deploy.py --nightly-prepared /absolute/NEW_PACKAGE --update-deployment "$DEPLOYMENT"
python3 scripts/submit_tests.py --nightly-deployment "$DEPLOYMENT" --tpcds-trace 39
# 完成本轮调试后执行一次
python3 scripts/cleanup_deployment.py --nightly-deployment "$DEPLOYMENT"
```

重复提交允许更换 SQL 编号。每次提交完成后状态仍为 `installed`，测试之间服务继续占用原来的资源。启用 Oracle 时，安装阶段额外预留 48 GiB，校验在 SQL 计时结束后执行，每次只回收本次 Oracle 容器。已有服务不会自动加载工作区改动。

`--update-deployment` 只接受空闲、状态为 `installed` 的可复用 trace。它沿用原部署目录、资源预约、实例配置、PG 凭据、metastore 和 warehouse。脚本先核验新包、运行配置、数据与 SQL 清单，再停止旧服务，用新包启动计算服务并更新 PG 配置中的模块摘要。等 Master 与 Worker 就绪后，PG 重建临时数据目录、复制校验过的模块并从 Catalog 恢复投影。业务表和数据沿用原仓库。就绪后逐表比较包含表 ID、元数据位置、版本和快照的描述摘要，在原目录写入 `package-update.json`。每次提交仍保留当时的源码清单。换包需要短暂停机，进程内缓存会丢失。

校验不兼容时不会自动新建部署。新服务未通过验证时尝试恢复原服务，恢复失败或清理中断时保留 `updating` 和资源记录，禁止提交，核对失败报告后可显式清理。需要重置数据或更换数据、资源、构建类型时，使用普通安装流程新建部署。

普通部署安装时固定模式、Worker 数、SQL 选择和基线。需要独占运行资源时，在安装命令上加 `--nightly-exclusive`。打包阶段的独占申请只覆盖打包，执行时无法把共享部署改为独占。执行命令必须选择相同模式，trace 还须按原顺序给出同一组 SQL。更换配置前先释放旧部署，再用匹配的包重新安装。

完整 Nightly 固定 SF10、99 SQL 和双引擎。R0 预热，R1–R3 正式计时。默认偶数轮 Lemo 先执行，奇数轮 Spark 先执行。全部计时轮结束后再运行同文件 DuckDB oracle。单轮和 trace 的边界见下文。不得通过降低数据规模、放宽超时或改变比较规则换取通过。

完整双引擎可以在安装时给 `install_deploy.py` 加 `--nightly-sequential-engines`，执行仍使用 `run_tests.py --nightly --nightly-deployment <部署目录>`。安装阶段启动 Lemo，并创建尚未启动的 Spark 容器。Lemo 依次完成 R0–R3 后，执行端等待客户端退出，停止并核对所有 Lemo 服务，再在同一租约内启动已安装的 Spark 容器，等待两个 Executor 就绪，依次执行 Spark R0–R3。交接失败即终止并按原规则清理。分批模式保留各自的资源上限，内存按 Lemo、Spark、oracle 三者最大值申请。报告系列增加 `-sequential-lemo-spark`，不与默认交替模式混合比较。

nightly 的结果判定沿用[本地 TPC-DS 结果比较规则](#tpcds-result-comparison)。复用历史 Spark 时，单轮预览的每条查询及受管分区单轮报告的 `historical_spark` 对象均在 `spark_comparisons` 中按 R1–R3 保留 Lemo 对 Spark、Spark 对 DuckDB 的比较明细。未比较的项记为 `null`。

完整 nightly 对比[成本连接重排](../guides/deployment/cluster.md#cbo-controls)时，用同一基础包分别安装两次。第一轮在上述 `install_deploy.py` 命令上追加 `--nightly-cbo-join-reorder off`，执行并结束该部署后，第二轮安装时改用 `--nightly-cbo-join-reorder on`。每轮照常用 `run_tests.py --nightly --nightly-deployment` 消费对应部署。两组均显式开启 Master 的 CBO 和 AQE，重排选择记录在 `nightly-config.json` 的 `cbo_join_reorder`、报告流程和独立系列中。未指定此参数时沿用生产默认值和原报告系列。跨版本比较时须核对各自的 Master 默认值。该参数仅用于完整 nightly 的安装阶段。

安装成功后，`deployment.json` 的 `status` 为 `installed`，实例仍占用 CPU、内存和端口。执行入口对部署目录加锁，核对 checkout、运行 ID 和安装配置，领取原资源登记后写入 `testing`。同一部署拒绝并发消费。若决定取消尚未执行的部署或清理独立提交留下的环境，也可使用以下兼容命令。

```sh
python3 scripts/run_tests.py --nightly --nightly-deployment /absolute/DEPLOYMENT --cleanup-deployment
```

取消只释放本次部署，不执行 SQL，也不删除共享依赖和基础包。自动清理模式下，领取资源后的正常执行、执行异常和显式取消分别记录 `complete`、`failed` 和 `released`。这些部署不能再次执行。`complete` 只说明执行流程结束，仍须核对逐 SQL 结果和最终报告。

容器清理失败时，状态改为 `cleanup-failed`，入口报错并保留资源登记。核对 `cleanup.json` 后，用上面的命令和原部署目录重试清理。打包阶段未释放的构建容器另见[失败构建的定向清理](#失败构建的定向清理)。

内置驱动继续复用当前 checkout 独立的增量 workspace、来源校验、依赖与 ccache、正式角色启动脚本、资源登记及容器所有权管理。站点可用正整数 `upload_timeout_seconds` 调整源码及准备文件上传的最低超时（默认 300 秒）；大文件仍取该值与按体积计算预算的较大者，超时仍作为准备失败返回，不跳过来源校验。默认站点为 .194 单机双 Worker / 双 Executor；不自动占用其他主机。SF10 来自站点固定 HDFS 文件，oracle 使用同字节的本地副本；安装阶段核验固定数据、SQL、运行镜像、Java/Spark 和 oracle，按活动 NameNode 和 hdfs-site.xml 固定同一节点的 RPC 与 WebHDFS 端点。原生读取走 RPC，导入托管表的写入使用 WebHDFS，简单用户为 bench。测试阶段直接使用已安装配置和运行服务。

HDFS 站点可用 `hdfs_writer_root` 指向远端完整的只读写入器安装目录，打包入口透传 `--hdfs-writer-root` 并沿用来源校验。默认使用 WebHDFS 导入受管表。可选的 `hdfs_dataset.table_write_backend` 仅接受 `native`，启用原生 HDFS 表写入，保留既有 WebHDFS 端点校验和原生读取配置。

安装阶段等待 `lemo.ready` 包含 PG 外表注册、受管表建表与 SQL 写入及行数核对。站点的 `lemo_ready_timeout_seconds` 默认为 180 秒，设为 0 时仅取消这段等待的总时限。客户端报错、容器退出或 OOM 仍会终止安装，Spark 就绪和各条 SQL 执行的超时不变。

完整 nightly 的单条 SQL 等待由站点 `nightly_query_timeout_seconds` 在安装时固定，默认 300 秒，支持 1–3540 秒。该值统一用于导入时的 PG 语句、DuckDB 前端 CLI、Task 执行与准入、Spark 作业组取消和 DuckDB oracle 中断。CLI 到期后请求取消，另留 60 秒完成清理。PG 客户端与 RPC 额外保留 60 秒，整轮等待按 SQL 数量和单条预算留出余量。预算超过 300 秒时，计时外的 Worker 空闲等待也使用该预算，否则仍为 60 秒。非默认值单列报告系列。单轮和 trace 不使用该覆盖。

构建机不能稳定访问 Python 包源时，站点可选 `"stage_pytest_wheels": true`，默认关闭。打包入口用本机 Python 的 pip 按 `scripts/e2e-pytest-requirements.txt` 下载固定的通用 wheel，核对 SHA-256 后上传到本次构建目录。远端再次核对摘要，按需创建 pytest 环境时仅使用这些文件和原有哈希锁。校验失败即终止打包。成功传输的文件摘要记录在 `pytest-wheels.json`，不更改共享依赖目录。

远端原生注册测试是独立的开发验证入口，不运行 TPC-DS 或生成发布包：`run_tests.py --nightly --nightly-check-tests TEST... --prepare-only` 准备所选测试，`--execute-only` 执行现成程序。其来源及文件检查在相应操作内部完成，不需要另跑 `--check-only`。

独立 DuckDB SDK 继续使用固定 core builtin 头文件导出清单，并将清单纳入包身份；仅补导出声明时复用合格的已编译库，不修改旧只读包或更换引擎二进制配方。

Nightly 是手动触发的测试，不代替默认功能回归。外部驱动 `LEMO_TPCDS_REMOTE_CONFIG` 仍须满足 SF10、99 SQL、双引擎、R0–R3 的完整观测合同。外部驱动配置的 `nightly` 元信息仍包含带时区的 `time`、可比系列 `series`、`environment`、`resources`、`dataset`、`procedure` 和固定的 65/91/99 `cohorts`；配置不含凭据。退出码只能说明流程是否完成。逐 SQL 成功数、结果一致性与性能资格分别按[报告口径](#nightly-报告固定格式与计数口径)核查。

### lemo 单轮专项

单轮安装时可加 `--skip-oracle`，跳过本轮 DuckDB oracle；执行阶段沿用安装时固定的选择（也可重复传入同一参数）。该参数仅允许 `--tpcds-lemo-once`，不改变 trace 的 `--trace-skip-oracle`。报告保留执行状态、耗时与历史 Spark 原始证据，但 oracle 和双引擎结果比较均标为未验证，不据此声称结果正确或等价性能。

Lemo 固定使用 C++ Spark 规划，报告配置 `nightly.planning_engine` 记录实际规划器。对照测试中的 Spark 引擎由基线配置控制。

只有用户明确允许本次历史参考的构建镜像差异时，站点才可设置 `spark_baseline_allow_build_image_difference: true`。默认仍要求全部镜像一致；例外只允许双方 `build` 镜像不同，运行镜像集合、主机、数据、SQL 和资源仍按原规则校验。报告正文及 `spark_reuse.environment_differences` 保留双方构建镜像及本次例外说明，不改写基线，也不形成同期性能结论。

CPU 编号因动态分配变化时，只有用户明确允许本次历史参考，才可另设 `spark_baseline_allow_cpu_affinity_difference: true`。比较时仅统一 CPU 编号，保留核数、角色分组、共享关系、独占模式及全部其他资源字段；差异写入同一来源记录和报告正文。该选项不改变实际资源分配，也不解除运行镜像、数据或 SQL 校验。

用户明确要求只跑一轮 Lemo 并复用历史 Spark 时，安装必须指定 `--spark-baseline`，即使选择 `--skip-oracle` 也要提供。传入原完整 Nightly 的运行目录，保留其中的 `nightly-config.json`、`source-manifest.json` 和 `spark-results/`。安装时记录基线路径，生成报告时才读取并校验原始样本。历史归档目录缺少这些原始样本，不能直接用作基线。

```sh
python3 scripts/build_package.py
python3 scripts/install_deploy.py --tpcds-lemo-once --nightly-prepared /absolute/PACKAGE --spark-baseline /absolute/previous-nightly-directory
python3 scripts/run_tests.py --tpcds-lemo-once --nightly-deployment /absolute/DEPLOYMENT
```

安装按指定规模启动 Lemo 服务，沿用 SF10 数据和资源管理规则，不启动 Spark，也不占用 Spark 服务端口。99 条 SQL 各运行一次，记为 R0，无独立预热。默认随后运行同文件 DuckDB oracle。HDFS 站点需匹配同一数据集的 Spark 基线，本地文件基线需配合对应的本地文件站点。

`lemo-single-round.json` 保存本轮结果。生成报告时核对数据、固定集合、资源、主机、镜像和 SQL 清单，读取 Spark R1–R3 的计时以及成功轮的结果和 schema。复用证据写入 `spark-reuse/`，`manifest.json` 记录来源和逐文件摘要。使用本轮 oracle 时重新计算比较，旧报告的汇总值不参与判定。

`lemo-single-round-report.json` 保存汇总和比较明细。`nightly.html` 与 `lemo-single-round.html` 共用报告模板。Lemo 单轮与历史 Spark 三轮均值的比值仅供参考，不能并入完整 Nightly 归档或趋势。只需用已有结果重新生成报告时，运行 `python3 scripts/run_tests.py --render-lemo-once runs/nightly/<单轮目录> --spark-baseline /absolute/previous-nightly-directory`，不执行 SQL。

### 选定 SQL 的 RPC trace 诊断

trace 的同文件 DuckDB oracle 为每条 SQL 保留 `oracle/qN-profile.json` 原生 JSON profile，并在 `oracle/qN.json` 记录本进程 `/proc/self/io` 差值。profile 仅覆盖该 SQL，在后续 AST 检查前关闭；采样耗时包含 profile 开销。扫描行数、逻辑读取字节与内核 `read_bytes` 物理读取分开解释，不以缓存命中推断存储性能。


选定 SQL trace 在执行期间以 0.5 秒间隔只读采集执行主机与 HDFS `dfsadmin -report` 发现的 DataNode 主机 `/proc` CPU、磁盘、网卡及 lemo/DataNode 进程计数，保留 `resources-<host>.jsonl` 和 `resource-sampling.json`。仅使用站点已有 SSH 授权；无权限或采样失败单独记录，不冒充资源证据。主机指标包含其他负载，累计读取时间与物理磁盘吞吐分开解释。采样不启动或管理工作负载。

用 `python3 scripts/run_tests.py --tpcds-trace 72 67 64 --list` 可预览选择。查询 ID 限 1–99 且不重复。复用匹配的基础包时，下面两条命令在一次部署中依次运行 Q72、Q67、Q64，共三轮。

```sh
python3 scripts/install_deploy.py --tpcds-trace 72 67 64 --trace-rounds 3 --nightly-prepared /absolute/PACKAGE
python3 scripts/run_tests.py --tpcds-trace 72 67 64 --nightly-deployment /absolute/DEPLOYMENT
```

`--trace-rounds` 默认为 1，安装时可指定正整数。执行时省略该参数会继承部署轮次，显式传入时必须一致。各轮共用同一组服务和客户端会话，每轮按给定顺序各执行一次，分别保留计时、结果与 trace。R0 也计入观察，无独立预热。启用 CPU 采样时，控制器等待预算为每轮 900 秒，分析时按各轮时间窗口拆分。

trace 只运行 Lemo 查询引擎，默认随后执行同文件 DuckDB oracle。诊断时可在安装阶段加 `--trace-skip-oracle` 跳过整个观察的 oracle，结果比较标为未验证。trace 不使用历史 Spark 基线，不进入完整 Nightly 归档。

已有 trace 证据可用 `python3 scripts/run_tests.py --render-lemo-once /absolute/REPORT_DIR` 重新生成报告。传入本次 `Report:` 所指 HTML 的父目录。普通 trace 对应部署目录，复用部署时对应本次提交目录。目录必须在当前 checkout 的 `runs/` 下且模式为 `lemo-trace`。此时省略 `--spark-baseline`，不构建、部署或执行 SQL。若存在 `evidence.tar.gz`，入口先解出证据，再汇总各轮结果并渲染。归档仅解出常规文件/目录；内部硬链接校验为同归档常规文件后物化为独立副本，拒绝符号链接、越界路径、缺失及循环目标，保留原始归档。

选定 SQL 的基础 CBO 对照只在安装时传 `--trace-cbo on` 或 `--trace-cbo off`。两组用同一基础包分别部署，执行时沿用安装配置。该选项只传给 Master 的 `--query-cbo-enabled`，不改变 AQE 或成本 Join 重排。省略时沿用 Master 默认值。显式选择写入配置、trace 摘要和 HTML。完整 nightly 的 `--nightly-cbo-join-reorder` 只用于开启基础 CBO 后对照 Join 重排。

保持 nightly 的固定数据、资源、锁、所有权和清理边界，由 PG 客户端在 session 中执行 `SET trace = on`；Master 和各 Worker 从请求 metadata 接纳采样决定，不要求进程级开关或重启。每条保留实际 Query ID、计时、结果、PG Describe 与另行执行的 EXPLAIN；EXPLAIN 不在 SQL 计时内，表示解释时的计划，不证明执行期间的 AQE 最终选择。`trace-summary.json` 和 `nightly.html` 在收集容器日志后生成。普通 trace 取 Docker 轮转上限内的完整日志，复用部署时用 `--since` 取本次提交以来的日志，无需等待环境清理。报告逐条展示派发 Attempt 与成功通知的关联覆盖。记录 RPC span、通知关联及同 master 进程时钟下的 Task 提交到完成通知区间。报告不使用标准 nightly 的固定集合汇总；区间包含排队、计算与通知，跨 Task/Stage 可重叠，不能相加当作墙钟或 Worker 纯计算时间。无关联或日志缺失显式保留，不把 trace 存在当作完整覆盖；采样有开销，单次诊断不能证明稳定性能收益。边界解释见[性能计量](benchmarking.md#rpc-边界追踪)。

单条 trace 安装时可加 `--trace-cpu-profile`，以固定 99Hz 的 `cpu-clock:u` 和 DWARF 用户栈采样本次 Master 进程。安装阶段核对宿主机 perf，执行时按容器所有权附着；仅停止采样器，不向 Master 发停止信号。原始 `results/cpu-profile/perf.data`、符号解析文本和元信息随本次证据保留。采集范围覆盖执行窗口，客户端另记 `profile_begin_ns` / `profile_end_ns`（CLOCK_MONOTONIC）；生成火焰图时按这些边界排除部署、附带 EXPLAIN 和 oracle。解析前须核对 perf 采样时钟与客户端 CLOCK_MONOTONIC 的关系并记录对齐方式；核验符号、架构解栈后端和未知帧比例，命令零退出不代表栈解析完整，不补造缺失父帧。火焰图表示已采 CPU 栈的分布，不等同墙钟、等待占比或已证明的优化收益；采样轮与普通耗时样本分开。

### Nightly 报告固定格式与计数口径

完整 Nightly 和 Lemo 单轮的 `nightly.html` 在页首显示编译方式、优化等级、测试模式、资源模式、Worker 数量与每个 Worker 的内存配置，以及本次 SQL 测试的开始、结束和耗时。编译信息取自本次基础包，未覆盖优化等级时显示“默认”。缺少记录的字段显示“未记录”。详细配置、测试过程和逐条功能明细默认折叠。

起止时间按北京时间（UTC+8）显示。测试耗时为最早一条 SQL 开始到最后一条 SQL 结束的时间跨度，包含失败尝试和轮次间隔，不含部署、后续 oracle 校验与清理。完整测试计入双引擎 R0–R3，单轮只计本次 Lemo R0。时间戳不完整时，环境记录时间仅供参考，不用于推算测试时间。

结论摘要列出两引擎各自的成功、失败数及 Lemo 与 oracle 相同数，再按 65/91/99 三组 SQL 汇总。内置清单见 [cohorts.json](../../scripts/nightly/cohorts.json)，三组相互包含，不能相加。

**执行与耗时**

`comparison.json` 保留 R0–R3，`nightly.json` 汇总时排除 R0。任一正式轮执行失败，该 SQL 就计为对应引擎失败一次。HTML 的失败列按 Lemo / Spark 的顺序分别计数。JSON 的 `totals[].failed_queries` 则统计任一引擎失败的 SQL 数，同一条在两边失败只计一次。耗时逐 SQL 取 R1–R3 算术均值，再按集合求和，包含失败尝试。比值和比较资格见[性能计量](benchmarking.md#nightly-性能对比)。

**结果核对**

在 `comparison.json` 的 `groups.tpcds_sf10` 中按 `query` 找到 SQL，分别查看三组逐轮记录。两引擎各自与同一 oracle 比较，不能从双引擎一致推断正确。

| 记录 | 比较对象 |
|---|---|
| `checks` | Lemo 与 Spark，汇总为 `equal_queries` |
| `oracle_checks` | Lemo 与 DuckDB，另核对 PG Describe 列数及 DOUBLE 列的类型 OID 701 |
| `spark_oracle_checks` | Spark 与 DuckDB，旧记录整组缺少此项时汇总表显示“—” |

每组的 R1、R2、R3 必须各有一条记录。缺轮或重复时汇总为 `null`，明细显示“未验证”。记录齐全且三轮 `comparison_ok` 都为 `true` 时显示“一致”，其余显示“差异”。**看到“差异”时先查逐轮 `status`**。`not_compared` 表示未比较，`comparison_error` 表示比较报错，两者也会写入 `comparison_ok: false`。只有 `compared` 才表示完成了比较。若该轮未通过，再核对结果样本和适用的类型检查。

**显式归档**

用户看过报告并明确要求保留后，传入当前 checkout 的 `runs/` 下包含本次完整预览的目录。内置三阶段流程使用本次部署目录。

```sh
python3 scripts/run_tests.py --retain-nightly /absolute/DEPLOYMENT
```

归档读取状态为 `preview` 的 `nightly.json`，用 `nightly-config.json` 和 `comparison.json` 重新生成预览，不运行 SQL。若与原预览不同，入口停止归档。此时应重新审阅已更新的 `nightly.html`。完整观测可保留执行失败的 SQL，但必须有按 Q1–Q99 排列的记录和每个引擎全部四轮的有效耗时。中断、缺轮、单轮专项和 trace 均不能当作完整 Nightly 归档。

同一预览按内容摘要只登记一次。`docs/testing/nightly-history/<摘要>/` 保存归档版 `nightly.json`、原始 `comparison.json`、`nightly-config.json` 和可重新渲染的 `index.html`。不复制完整日志、大数据或 `spark-results/`。若仍需[复用历史 Spark](#lemo-单轮专项)，按[产物保留边界](README.md#测试产物的保留边界)另行保留原始证据。归档不包含 Git 提交或推送。

[总览](nightly-history/index.html)、[索引](nightly-history/README.md)和 `history.json` 包含已保留的首条历史基线及后续明确保留的完整观测。基线保留原采样说明、来源和详情链接。列表按测试时间倒序，归档序号稳定。总览按 UTC+08:00 展示时间。趋势按系列分组，横轴从旧到新，单次观测也显示真实数据点。仅同一记录类型且环境、资源、数据、流程和 SQL 集合匹配的相邻有效点连线。缺失值保留断点，不补零。不同采样之间不计算性能提升百分比。

验收总览时，用历史基线、完整 Nightly、同配置后续记录及未验证数据覆盖“测试与结果”和“趋势汇总”。核对实际归档数、最新记录、两引擎执行和 oracle 计数、双引擎一致数、趋势连线、缺失断点与详情链接。实际检查页面切换和窄屏显示，确认重新生成展示未改写原始证据。界面工具不可用时列明未验收项。

### 默认远程环境与认证

编译打包只处理构建输入和发布包；安装部署负责完整数据、SQL、Java/Spark、oracle、运行镜像和服务就绪。两阶段各自保存来源及文件证据，成功后第三阶段直接执行测试。无需再通过外部命令监察环境；运行中的文件丢失、服务退出或读取失败由执行入口据实报错，不自动修复、换制品或重建。

PG 按当前补丁独立安装，既有 DuckDB/归档只读挂载；固定 gRPC 的可选上游测试协议下载关闭，自有 proto 与传输库照常构建。双引擎每轮交替先后，完成后运行同文件 oracle、生成报告、清理本次带所有权标签的容器。固定端口冲突、数据漂移、容量不足直接失败，不降低规模/轮次或改用旧成绩。

Java 外部时区文件按固定摘要校验，在构建和 Spark 容器统一只读挂载；Scala 驱动先于 C++ 构建编译，环境故障尽早失败。

认证配置位于站点 `auth_file` 指定的本机路径，权限必须为 0600；通过 `sshpass -e` 向 SSH 提供口令，不把口令放入命令参数、站点配置、源码快照或报告。主机密钥必须已经在本机 known_hosts 中确认。`LEMO_NIGHTLY_SITE` 可选择独立站点文件；其 `identity_file` 可替代 `auth_file` 使用 SSH 密钥认证。默认站点为当前环境提供固定依赖位置；依赖迁移需要更新站点并通过所属阶段的内部校验，不能自动使用未核验路径。

**待办：认证迁移。** 按用户要求暂用本机独立口令配置；后续改用专用 SSH 密钥，更新站点 `identity_file`，删除 `auth_file` 配置与本机口令文件，并验证正式安装部署无需口令。凭据不进入 Git。

### 持续跟进与一分钟状态

用户要求跑 nightly 时，授权包含必要的编译打包、安装部署和测试。已有匹配基础包或就绪部署时按对应阶段复用；否则使用总入口或按顺序调用各阶段，不增加独立预检命令。阶段失败先定位具体原因，不因配置、认证、数据或容量失败盲目重编译。用户指定只修改、不验证，或只执行某阶段时遵守该边界。已有活动运行不接管或停止。

基础包目录和部署目录是不同产物：前者供第二阶段安装，后者供第三阶段测试或显式清理。不能把基础包目录传成已部署环境，也不能把历史结果当作当前 SQL 成绩。

进入各阶段的进度跟踪后，入口每 60 秒刷新 `state.json` 和终端状态，等待时显示对应的引擎轮次或 oracle 阶段。`nightly.html` 最初是状态页，普通部署的安装与执行共用这个路径，重复 trace 提交使用各自的报告目录。生成 SQL 报告后，后续进度更新保留报告。即使清理失败，页面也可能仍显示 SQL 结果。核对退出码、`deployment.json` 和清理记录后，再从最终报告读取实际成功数。

终端输出不会自动发到聊天。代理须持续等待进程结束，约每分钟同步阶段、进度与异常。到终态后展示本次报告链接、功能和性能结论及清理异常。全程不自动归档。

选定 SQL trace 的附带 EXPLAIN 与计时 SQL 分别记录状态。EXPLAIN 返回 SQL 错误时，保存完整错误并在 trace 报告标明诊断缺口，继续原 SQL 的同文件 oracle 比较；不能将 EXPLAIN 失败写成成功。客户端连接、超时或文件保存异常仍使测试流程失败，不因此吞掉基础设施错误。

trace 介质实验可在安装阶段指定 `--trace-shuffle-memory-bytes N` 和 `--trace-shuffle-disk-bytes N`，取值为 0 到 INT64_MAX。预算写入 `nightly-config.json` 并传给各 Worker。内存为 0 时使用文件基线，磁盘预算仅用于受管 store。两组对照应固定制品、资源和数据，分别部署并交替采样，记录预热安排和所有轮次。每轮各执行一次所选 SQL，单次差异不能证明稳定收益。

`shuffle_format_experiment`是本地隔离的格式对照：同一128MiB输出内存store、磁盘预算0、同一RPC及接收文件、固定DuckDB2.0.0，比较Parquet与原生DataChunk序列化后直接扫描。两类120,000行数据，各一对预热及四对交替样本；记录生产编码、传输、SQL消费和总时间，另用完整EXCEPT ALL双向验证行袋。它不注册生产格式协议、不执行TPC-DS，也不证明任意类型/聚合状态或生产容量。运行 `python3 scripts/run_tests.py --tests shuffle_format_experiment` 执行实验，加 `--list` 仅预览选择。原始`FORMAT_SAMPLE`保留在CTest日志内。



### 精确远端文件的选定查询观察

专项站点可为选定 SQL 的 `--tpcds-trace` 配置 `object_source`：`prefix` 为精确 S3/HDFS URI 前缀，`environment` 仅接受已有 S3 endpoint/style/SSL/region 或 HDFS endpoint/authority/user 配置，不能保存密钥。站点的 `extensions` 指向独立固定扩展目录；预检逐项核对 Linux amd64 归档摘要及解压内容。此观察入口目前只表达匿名 S3 与 simple HDFS，不宣称凭据认证验收。

trace 优先使用专项站点的 `object_source`，其次使用站点的 `hdfs_dataset`，两者均省略时使用站点本地文件。使用远端数据时，Worker 不挂载本地数据。后端和固定数据须事先准备。

站点可用 `ssh_namespace` 隔离 SSH 复用连接，`grpc_install` 将独立 gRPC 安装只读挂载给准备进程并传给现有 `--grpc-prefix` 核验。两者均不改变默认站点；安装仍须匹配构建类型、工具链、来源及全部文件摘要。


### HDFS SELECT 结果写出性能对比

`hdfs_results_performance` 是显式选用的独立实例专项，默认集合不会启动它。先运行 `python3 scripts/run_tests.py --tests hdfs_results_performance --list`，再以 `LEMO_HDFS_RESULTS_PERFORMANCE_CONFIG` 指定本轮配置执行同一选择；配置包含 `private_instance`、当前 `source_sha256`、位于当前 `runs/` 下的 `output` 和其中的 `driver`。驱动复用现有 ResourceLease/Deployment，申请性能独占、精确核验长期服务例外和只读制品，创建新 HDFS/计算实例，只回收本轮实例与私有数据。它不接受把故障验收报告当作性能结果。

当前用例比较同一制品的 `LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND=webhdfs/native`，固定同一输入和 SQL、100/10万/100万行三档结果；各档各模式 R0 预热，正式 R1–R5 交替配对，保留全部36次结果及独立摘要校验。正式计时、预热输出探测与资源边界见[性能计量](benchmarking.md#hdfs-select-结果写出对比)。源码或相关制品不匹配时先走已有准备入口，不能借用其他 checkout 的 build 或以不同引擎制品混比。

Java Hudi/metadata oracle 仍按 checkout 内来源与输出回执复用；其启动器、classpath 及 Maven 输出包含绝对路径，未直接作为可搬移只读包发布。nightly 的 Scala runner 仍随基础包编译。它们与已密封的 native/SDK 安装分开报告，不声称所有辅助制品已跨 worktree 复用。

### 可选原生 HDFS 客户端

`python3 scripts/prepare_dev.py --with-hdfspp` 默认取得固定 Hadoop 3.4.2 C++ SDK 组件包，缺包时才在当前 checkout 构建并密封发布；非 HDFS 开发构建可不带该 SDK；使用默认 HDFS 读取的制品必须包含它，缺失时不会自动回退 WebHDFS。只读覆盖使用 `--hdfspp-root`，下载归档复用使用 `--hdfspp-archive-cache`，两者均校验来源。配置和传输边界见 [HDFS 指南](../guides/storage/hdfs.md#libhdfspp-默认读取后端)。

原生 HDFS SDK 验证使用 `python3 scripts/run_tests.py --tests hdfspp_contract --with-hdfspp`。当前受管存储合同可选择 `storage_hdfs_contract storage_native_hdfs_contract storage_hdfs_writer_contract storage_s3_contract storage_s3_engine_contract storage_s3_metadata_contract`。这些入口各自覆盖所命名的合同，不能合并推断真实服务验收。旧 `hdfs_native` TCP/Worker 夹具已随 C++ 驱动退役，其跨块读取、Worker RPC 取消与槽位围栏尚未逐项确认迁移。真实服务验证见环境指南。

nightly / 单轮 / trace / 准备均由 `nightly_resources.py` 动态申请远端资源，默认共享；`--nightly-exclusive` 等待已有登记任务及其他 `lemo-` 容器退出，持有期间不接纳新的共享任务。旧 runner 的整机独占锁仍兼容：新共享任务持同名共享锁，性能任务持排他锁；只有登记和容器创建短暂持有资源登记锁。默认等待 600 秒，受站点 `resource_wait_seconds` 控制；等待期间显示进度，不降低数据规模、轮次或超时换取通过，也不提供 FIFO 公平性保证。

申请量从现有配置计算：准备使用独立的 `build_cpus`、`build_memory` 和 `build_jobs`；默认远端环境固定为 **16 个逻辑 CPU、48 GiB、16 并发**，持久配置位于 `scripts/nightly/site.json`。资源登记和构建容器使用同一独立 CPU 配额与动态分配的 CPU 编号，不借用或改写查询阶段的 control/worker 配置。未显式传 `--build-jobs` 时，内置 nightly 的预览和执行均读取站点 `build_jobs`；显式参数只覆盖编译并发，不扩大 CPU/内存配额。日常本地准备继续使用原自动预算。旧自定义站点未指定 `build_cpus` 时兼容原 control CPU 数，未指定 `build_jobs` 时使用 4 并发；该兼容回退不改变本环境的固定默认值。完整运行覆盖 lemo 与 Spark 同时驻留的容器上限及随后 oracle 的最大值；单轮和普通 trace 覆盖 lemo 与 oracle 的最大值。[复用部署的 trace](#反复调试选定-sql) 在校验期间保留计算服务，因此额外为启用的 Oracle 预留 48 GiB 内存。CPU 数保持原配置，具体编号动态分配（包含超线程，不保证不同物理核或 NUMA 隔离）。站点 `host_memory_reserve` 默认 16 GiB、`minimum_run_disk` 默认每次 32 GiB；同时检查总量预留、当时可用内存和磁盘。预留不等于给磁盘设置硬配额；其他未登记任务仍可能消耗共享资源。非独占运行不以整机负载拒绝其他合法测试。

打包和部署分别申请资源。默认站点双 Worker 的 Lemo 单轮和双引擎分批模式各申请 56 GiB，交替模式申请 112 GiB。另保留 16 GiB 主机内存，等待信息显示资源不足的项目和实际容量。安装阶段在分配后核对服务端口。`resource-allocation.json` 记录 CPU、端口、预算及领取时的并发任务。执行阶段沿用安装时的资源分配。共享环境耗时仅供参考，动态配置使用单独报告系列。独占模式约束参与资源协议的测试，并检查已有的其他 Lemo 容器，无法阻止宿主服务或协议外任务影响测量。

租约通过远端会话保持，容器创建在登记锁内校验租约活性；取消或异常先清理自有容器再关闭会话。连接断开但仍有任何带本次标签的容器时保留资源预留；之后的申请仅在原持有进程已退出且所属容器全部消失时回收。不按 PID 单独判断（核对启动时间与 boot ID），不因超时删除别人的容器；Docker/登记状态无法确认时拒绝分配。遗留容器需按原 run 的所有权清理流程处理。

资源锁语义依据：util-linux v2.23.2 `sys-utils/flock.c` 的 `LOCK_SH` / `LOCK_EX` / `LOCK_NB` 与 Python `fcntl.flock` 接口；本项目增加容量登记、创建围栏与容器归属检查，不引入服务依赖。离线夹具验证本项目分配/取消边界，不代表已运行上游锁测试或完成远端双 nightly 验收。

### 跨 Stage 多跳过滤对照

**实验限制**　检查 [O12 行过滤开关](../reference/query-parameters.md#logical)时，先核对 `broadcast_scan_preparation` 的 `row_candidates` 和 `row_bindings`，再确认 Worker 收到键域。仅传参或绑定不能证明实际命中。动态分区裁剪日志也不能证明行过滤命中。

选定 SQL trace 可使用 `--trace-runtime-filter on|off`，仅允许 `--tpcds-trace`。两组固定AQE off、保留生产Parquet和原有资源预算，配置写入本次 `nightly-config.json`，不污染标准nightly默认值。沿用[选定 SQL 的 RPC trace 诊断](#选定-sql-的-rpc-trace-诊断)的三阶段流程。用 `build_package.py` 生成基础包，或复用匹配的基础包。用 `install_deploy.py` 从同一基础包分别安装两组部署，在原有 trace 参数上分别加 `--trace-runtime-filter on` 和 `--trace-runtime-filter off`。用 `run_tests.py --tpcds-trace <查询 ID> --nightly-deployment <部署目录>` 分别执行两组。执行时可省略过滤开关，显式传入时必须与安装配置一致。比较同一制品的输出行数/字节、传播选择与实际扫描准备日志、SQL耗时及同文件oracle；未及时就绪的可选过滤不当作成功。该模式不是完整nightly，不自动归档。语义与等待边界见[多跳过滤](../design/execution/shuffle.md#8-shuffle)。

选定 SQL 的 Parquet 内部诊断沿用三阶段 trace 流程。用 `build_package.py --duckdb-parquet-diagnostics` 构建诊断包，在 `install_deploy.py` 中为选定 trace 指定该包及 `--duckdb-parquet-diagnostics`，安装阶段会拒绝普通包。执行时由 `run_tests.py --tpcds-trace <查询 ID> --nightly-deployment <部署目录>` 消费安装配置。原生 HDFS 数据集可在诊断安装时附加 `--trace-hdfs-scan-ranges 1|2|4`，固定每个扫描会话的在途 Range 上限，省略时为 1。诊断包的选定 SQL trace 仅向 Worker 注入进程级追踪开关，启用 DuckDB 内部计时。执行阶段继承安装值，显式重复指定上限时须携带诊断开关且与安装值一致。Shuffle Parquet 对照组通过安装阶段的 `--trace-shuffle-parquet` 固定；执行阶段若显式重复指定组别，必须与安装一致，并同时传入诊断开关。制品差异和计时定义见[性能计量](benchmarking.md#选配-parquet-内部计时制品)。

同一原生 HDFS 数据集的诊断安装可加 `--trace-native-hdfs-results`，将 SELECT 结果从默认远端前缀切换到本次运行专用的 `hdfs://<authority>/lemo/nightly/<run_id>/results`。显式要求原生写入，缺少写入器时拒绝启动。读取仍用 libhdfspp，清理仍需 WebHDFS 端点。该专项将归档保留期设为 5 秒，查询完成后在计时外等待 Worker 回收已过期的结果和候选文件。停机前核对本部署 Catalog 下 Master 和各 Worker 的结果日志，记录清空后生成 `result-cleanup.json`，60 秒内未清空则报错。测试异常时先等待客户端退出再检查，超时或不可达保留原异常，在同一文件记录待回收或未知状态、结果前缀和恢复目录。容器清理状态独立记录。配置只在安装时确定，不影响普通部署或独立的大结果对比。

源码快照排除顶层 `.deps/`、`build/`、`runs/` 和 `.git/`，包括其中已提交的文件；增量同步保留缓存及运行证据目录，继续拒绝这些路径进入源码清单。

默认站点已配置固定运行镜像提供资源 helper 的 Python，无需宿主机安装 Python 3 或临时站点配置。其他宿主机没有 Python 3 时，站点可显式设置 `resource_helper_image` 为已有固定镜像的 SHA256。资源 helper 只借用其解释器，保留 host PID/network、原 remote_parent registry/flock 及宿主 Docker 接口，端口观察读取同一网络命名空间的 `/proc/net/tcp`/`tcp6`。这不改变分配策略、所有权或失败保留规则；运行仍通过统一入口，不手工接管其他运行。

内置远端准备的站点可选 `grpc_prefix` 指向已有独立 gRPC 安装；准备容器只读挂载并交给 `prepare_dev.py --grpc-prefix` 做配方、工具链和实际文件校验，不匹配则拒绝，不能复用另一 checkout 的 build 目录。

HDFS 选定 SQL trace 的 `object_source.environment` 未指定或留空 `LEMO_STORAGE_HDFS_READ_BACKEND` 时默认使用 libhdfspp，需提供 `LEMO_STORAGE_HDFS_RPC_ENDPOINT`；显式 `webhdfs` 保留兼容读取。远端准备对默认/显式原生 HDFS 来源或 HDFS 结果读取沿现有 `prepare_dev.py --with-hdfspp` 构建 SDK，普通本地/S3 来源不隐式增加该依赖。站点可选 `duckdb_root` / `hdfspp_root` 只读挂载，并交给既有来源回执核验；不复用其他 checkout 的 build。远端测试须配置共享仓库，可通过 `LEMO_STORAGE_RESULT_ROOT_URI` 指定独立结果前缀。

远端编译打包内部调用 `prepare_dev.py → run_tests.py`，复用组件缓存和构建实现，不单独调用 `--preflight-only`。依赖检查属于正式构建内部，`build-dependencies.json` 保存该次统一构建的依赖结果；安装部署及执行测试不重复编译。失败保留对应 runner 报告和日志。

站点的 `dependency_cache` 与 `cppgc_dependency_cache` 注入固定远端缓存根目录（默认分别为 `remote_parent/lemo-native-packages-v1` 和 `remote_parent/lemo-cppgc-packages-v1`，容器内 `/native-cache`、`/cppgc-cache`），传入 `--dependency-reuse auto --dependency-cache /native-cache --cppgc-dependency-cache /cppgc-cache`。编译打包、远端原生测试及 membership/scheduler 专项共用 `build_cache_options` 生成组件、cppgc、metadata 和可选 ccache 的挂载及参数；专项保留原有镜像、显式输入、资源预算、隔离目录和运行方式。各依赖是否复用、缺包构建、来源/工具链/摘要核验均归统一入口；仅修改 `src/`、`include/` 中的 lemo 代码不改变依赖组件身份。主工程继续保留当前 workspace 的 Ninja 状态，按实际输入增量编译；独立安装可跨 worktree 复用，不共享可写对象目录。

已有 `remote_parent/lemo-duckdb-packages-v1` 作为只读 `--cache-from /duckdb-cache` 传入；统一组件生产者可核验并导入其中匹配的 DuckDB 安装，损坏包仍拒绝使用。显式 `duckdb_root`、`grpc_prefix` / `grpc_install`、`hdfspp_root` 以及 `hdfspp_archive_cache` 只转换为统一入口对应参数，保持其严格只读校验语义。HDFS SDK 的匹配 gRPC 与固定归档校验也由统一预检负责；缺料或显式安装不合格时在编译前报错。默认构建镜像及固定来源不因缓存未命中而自动更换。

默认站点启用 `compiler_cache: true`，构建镜像包含固定 ccache 4.10.2；自定义站点未指定或设为 `false` 时保留原行为。ccache 基础层配方为 `scripts/nightly/Dockerfile.ccache`：基于原固定工具链镜像，仅添加[官方二进制归档](https://github.com/ccache/ccache/releases/tag/v4.10.2)，安装脚本逐项核对归档及可执行文件 SHA-256，该基础层不升级编译器或系统包。当前默认使用站点固定的 `sha256:f648b7bcdbac0e64e37f803c5fd29fd0397477172c036b536bffc04b8716c3e2` 预制工具镜像；它在基础层之上增加 clang 18、LLVM/lld、patchelf、pkg-config 与 GLib 开发工具，远端镜像 history 保留安装层记录，不能仅凭 `Dockerfile.ccache` 重建同一完整镜像。制作缓存基础层镜像属于显式工具链准备：将官方 `ccache-4.10.2-linux-x86_64.tar.xz`、配方及同目录 `install_ccache.py` 放入独立 Docker build context，以 `docker build --network none -f <context>/Dockerfile.ccache <context>` 制作，核验编译器实际内容不变后在站点登记不可变 image ID；普通 nightly 不制作镜像或安装软件。

启用时，准备容器挂载 `remote_parent/lemo-ccache-v1/<build-image-id>` 到 `/compiler-cache` 并设置 `CCACHE_DIR`，与 worktree 无关。各 worktree 的源码及构建在容器内仍统一为 `/work/source`，保持默认路径、编译器、参数和头文件校验，不设置 sloppiness、base_dir 或关闭 hash_dir，不改全局容量、不清缓存。`prepare_dev.py --compiler-cache ccache` 要求工具存在，主工程通过既有 launcher 使用；固定 DuckDB 上游 CMake 自动发现 PATH 中的 ccache。不同构建镜像使用独立缓存，首次准备仍可能冷编译；ccache 不缓存链接，也不保证任意改动均能命中。

每次准备设置独立的 `/work/ccache-stats.log`；正常或构建失败后尽力收集原始日志及 `compiler-cache.json`，后者使用 ccache `--print-log-stats --format=json`，只统计本次准备，不重置或相减共享全局计数。统计采集失败单独记录，不覆盖原编译错误。路径校验与统计语义核对 ccache 4.10.2 的 `src/ccache/ccache.cpp`（工作目录哈希、`log_result_to_stats_log`）、`test/suites/basedir.bash` 与 `stats_log.bash`，沿用上游缓存键与并发存储，不实现第二套对象缓存；未运行上游全套测试。`python3 scripts/run_tests.py --tests compiler_cache_remote --list` 后以相同选择执行，使用资源登记、独立临时容器和微小编译夹具验证跨 worktree/容器命中、对象一致及头文件/编译参数变化失效，不运行引擎或 SQL，不证明 nightly 总耗时收益。此检查只显式选择时访问远端。


性能独占站点若依赖长期存储服务，可用 `service_containers` 将精确容器名映射为 `{"id": "完整64位DockerID", "role": "hdfs"}`；另仅允许 `idle-tool` 角色，其容器命令及进程列表必须都是单个 `sleep infinity`。存储角色只接受 NameNode/DataNode/JournalNode 命令。已有停止容器可逐 ID 声明 `inactive`，仅当状态为 exited、非 Running 且 PID 为 0 时成立；若重新启动则拒绝，保留原容器和现场，不删除他人的历史实例。资源申请与每次容器创建前重新核验 ID/运行状态/角色，身份变化、工具中出现工作进程或 Docker 无法确认时拒绝例外，不按名称前缀豁免、不停止容器、不忽略已有资源租约。例外记录进入资源报告；CPU/内存仍需为常驻服务留余量。此配置不能阻止不遵循资源协议的进程在最后一次核验后启动；共享 HDFS 的其他存储负载也仍可能影响测量。


### 显式远端真实 Worker 组群观测

先配置[真实进程专项的远端存储](#真实进程专项的远端存储)。

`membership_process_remote` 使用 `scripts/nightly/site.json` 的远端、认证、固定构建镜像和只读依赖入口，在新的 `/mnt/disk1/lemo-membership-process-*` 目录准备当前源码。它不运行 nightly、不读取测试数据，不随默认集合访问远端：

```sh
python3 scripts/run_tests.py --tests membership_process_remote --list
LEMO_MEMBERSHIP_PROCESS_REMOTE=1 python3 scripts/run_tests.py --tests membership_process_remote --jobs 1 --build-jobs 2 --prepare-timeout 7200
```

同一容器内运行生产 ClusterQueryService 测试宿主和 1/10/100/1000 个独立生产 C++ Worker 进程，使用真实回环 TCP。整个容器限 4 CPU、16 GiB、60000 个进程/线程；Worker 为单槽、单计算线程、16 MB DuckDB 预算，保留默认 10 秒心跳和 60 秒租约。小阶段观察 30 秒，1000 成员观察 180 秒；记录增量启动到全部 alive 的耗时、成员状态、每进程 CPU 累计时间、RSS、线程和 FD。`members_cli_ms` 包含 CLI 启动、建连、RPC、完整成员文本输出和接收，不能当成纯心跳延迟。该观测不执行 SQL，不证明物理千机网络或长期稳定性。

准备通过远端同一 runner 完成，默认 Debug，构建阶段限 8 CPU、8 个构建任务，观测前恢复 4 CPU；不借用其他 checkout 的 build。仅续建或复用本轮自有独立源码目录时，可通过 `LEMO_MEMBERSHIP_PROCESS_RESUME` 显式指定该目录；保留原准备记录，更新源码快照并由 runner 重验，不能用它接管其他任务目录。复用时通过 `LEMO_MEMBERSHIP_STATE_SUFFIX` 选择新的状态子目录，已有观测结果不得覆盖；`LEMO_MEMBERSHIP_PIDS_LIMIT` 可显式选择容器进程/线程配额，须随报告说明。达到资源限制、进程退出或成员未收敛时保留失败结果，不降低目标节点数取得通过。结束后停止并移除本轮容器，保留目录与证据。操作端 `runs/lemo-membership-process-*` 保存源码清单、准备日志、进程采样及容器配置；远端准备报告属于该次独立源码目录。外层 runner 的结果需结合内部 `controller.json`、`result.json` 区分环境准备失败和组群失败。

### 显式远端 100/1000 Worker 派发对比

先配置[真实进程专项的远端存储](#真实进程专项的远端存储)。

`scheduler_process_remote` 仅显式选择时访问远端，沿用站点配置、认证和独立源码准备；不运行 nightly：

```sh
python3 scripts/run_tests.py --tests scheduler_process_remote --list
LEMO_SCHEDULER_PROCESS_REMOTE=1 python3 scripts/run_tests.py --tests scheduler_process_remote --jobs 1 --build-jobs 8 --prepare-timeout 7200
```

测试宿主复用生产 ClusterQueryService/Registry/TaskScheduler，独立 Master 容器限 2 CPU、4 GiB；Worker 组默认限 16 CPU、32 GiB、120000 个进程/线程；可用 `LEMO_SCHEDULER_MEMORY=64g` 选择更大内存上限，对比两种规模时保持一致，另列资源受压系列。100 与 1000 均为真实独立 C++ Worker，每 Worker 单槽、单计算线程、64 MB DuckDB 预算。Worker 使用默认心跳；测试服务通过 `LEMO_SCALE_MEMBERSHIP` 选择 60 秒成员租约和生产默认 NetworkOptions，原有 service fixture 场景不受影响。

两种规模每轮均为 1024 个独立 Task，默认短/长各三轮并交替顺序，另各有 16 Task 预热。显式设置 `LEMO_SCHEDULER_ROUNDS=1` 可只做每规模每负载一轮功能/性能抽查，报告记录轮数，单轮不作为稳定性能收益证明；上限3，不改变任务数、失败断言或单轮期限。测试构建/Worker容器移除DAC_OVERRIDE与DAC_READ_SEARCH能力，使root用户下的权限拒绝夹具仍能形成真实删除失败，不改变宿主权限或源目录归属。Worker单槽/单线程/64MB环境仅注入规模驱动及其子Worker，原生检查使用默认资源配置。准备后通过远端runner执行选定的调度、结果依赖、Busy、共享offer、传输与成员聚焦检查，远端验证目录随本次tag唯一化，原始报告复制为 `native-validation.json`，再启动规模抽查；续建不覆盖旧检查结果。短任务扫描固定单行，长任务扫描固定 1000 万行 Parquet，以取模过滤返回同样一行；通过原生绑定、片段和生产 Worker 执行，不含跨 Task 全局算子。结果检查每轮行数及值，失败轮次保留原状态，不计等价成功吞吐。全部 Worker 位于同一远端宿主，CPU 总配额相同，因此总耗时包含计算竞争，不能直接解释成纯调度成本或物理千机成绩。

现有 `dispatch` 日志表示资源预留/派发选择，不表示网络发送完成。报告的派发速度为首末 dispatch 跨度中的记录速度；就绪等待来自 `wait_ns`；`reserve_to_master_ack_ms` 从 dispatch 到 Master 的 `running` 状态，表示 Master 观察到提交接纳，不能当作 Worker 实际开始计算的精确延迟。Master CPU 为请求提交前至观察终态的进程 CPU 时间差，RSS 每 0.5 秒采样，包含同期间心跳及日志工作；进程 HWM 单列为累计值。准备、组群、预热、结果下载/校验和清理不混入单轮测量。

仅复用本轮自有源码目录时可指定 `LEMO_SCHEDULER_PROCESS_RESUME`，使用新的 `LEMO_SCHEDULER_STATE_SUFFIX`，不得覆盖既有结果或借用其他 checkout 的 build；来源和制品继续通过 runner 校验。`LEMO_SCHEDULER_PIDS_LIMIT` 可显式选择 Worker 组的进程/线程配额，须随报告说明。新源码、制品、逐轮结果、Master 采样及清理状态保存在 `runs/lemo-scheduler-process-*` 和远端独立状态目录；finally 仅停止并移除本轮自有容器，不改宿主资源参数或其他服务。

`worker_shuffle_busy` 和 `worker_shuffle_io_retry` 各自在单条读取通道上重叠两组请求的退避时间。第一组验证文件、内存读取各自重试一次，健康来源在等待期间可读。第二组分别验证重试耗尽后报错和切换备用来源。每组按请求核对主来源调用次数，按共享预算核对 Busy 重试总数和读取通道释放。取消、单次读取租约、永久错误和无进展超时仍分开验证。保留生产重试间隔和次数上限。

Worker Shuffle 事件等待的聚焦覆盖使用 `worker_input_budget`、`worker_shuffle_contract` 和 `transport_rpc`：检查通知早于等待、订阅撤销/回调排空、满额度静默等待与取消、既有 owner/批次公平性、共享广播单需求/末需求取消，以及真实 Download 空闲/部分接收取消和同 channel 隔离。测试中的异步取消必须使用 CancellationSource 发出通知，不以反复调用检查函数的次数模拟运行时取消。既有请求数、额度、故障强度和超时保持不变；外围生命周期/网络恢复按受影响行为另选，后台维护专项不由此扩大。

SQL完成到结果消费的事件验证选择pg_gateway（Query ID先通知、长Fetch续租、背压、下一批需求/EOF及在途RPC取消）、pg_gateway_status_retry（原退避/未知状态）、result_cursor（通知取消/关闭/重放），实际PG的中断/Portal边界另用pg_native_lifecycle。CLI终态等待复用WaitQuery，相关服务合同由plan_service覆盖；共享transport helper影响另核对transport_rpc。不将这些功能检查解释为端到端性能测量。

结果保留的直接合同由 `scheduler_lifecycle_contract` 覆盖，`master_task_handoff` 使用受控 gRPC 服务验证窗口 1/4、单 Worker 单在途、取消、失败和 RPC 超时排空、准备期和最终逐 key 续租。旧 S3/WebHDFS 夹具曾在生产 Coordinator 上使用窗口 1/4 核对顺序、NULL 与释放、上传取消及未知写入责任，驱动现已退役，当前等价覆盖待逐项核对。客户端 RPC 排空不等于服务端上传完成；不放宽原故障、规模或超时。这些测试不提供端到端加速百分比。

`shuffle_batch` 聚焦真实 gRPC 批量获取：逐块完成、部分失败/损坏的备用位置、取消及真实无进展超时排空、原输入失败索引、内存/文件载荷、旧方法拒绝及独立关闭路径；`worker_input_budget` 保留原 A/B/C 轮转与额度断言（恢复默认批量模式后执行）。其多块执行上下文夹具及既有局部计量明确关闭批量，保留每块独立阻塞回调的原断言；批量回调在调用线程顺序通知，不要求每块独立线程，开启路径的回调抛错/不重复/排空及全部许可归还另由 `shuffle_batch` 覆盖，`worker_shuffle_contract` 保留原摘要和主备合同。DAG 交接选 `network_concurrent_recovery` / `network_managed_recovery`。这些是行为验证，不等于已证明多机或端到端加速。


原生 HDFS 写入准备支持 `--hdfs-writer-git-bundle PATH` 作为只读 Git 对象缓存。仅导入私有 Cargo 缓存并校验固定 `8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72`，后续仍走锁定依赖、原始源码/补丁校验及实际重编译；不是依赖版本覆盖。远端站点可配置同名下划线键 `hdfs_writer_git_bundle`，准备容器只读挂载该文件。此缓存不替代 SDK 收据，也不授权修改其他工作区的依赖。

Task 成功元信息的聚焦入口为 `task_result_metadata`（真实注册/通知链路开启时逐 Task 一次合并读取、关闭时原两步 RPC；真实 Worker 与旧检查一致、身份/摘要拒绝、取消/超时、文件存在性及退役；独立大信封边界和受控旧路径标记）、`master_result_progress`（新读取两份额度/FIFO、一次读取、旧路径回退、取消排空和坏回复拒绝）。`master_control_status` / `master_control_recovery` 与两项 network recovery 保留状态及 DAG 交接；`membership_wire` / `cluster_registry` 核对能力的注册代与兼容；`worker_publication_cleanup` 保留读者保护回收合同。源码/夹具断言与实际执行结果分别报告，不将受控大响应模型称为真实万分区生产验收。

调度与任务交接使用 `master_task_handoff`。受控 gRPC 服务检查提交丢回复后的请求一致性、归档 Busy 重试与未知结果退出。计算定义和 Broadcast 元信息夹具核对重放字节、输入顺序及计费持有期。共享 Exchange 场景用受控 Worker 检查丢失输出重算、迟到失败和取消。该入口没有覆盖真实 Worker 重启或整个旧 `task_definition` 入口的场景。

`native_batch_execution` 检查 Range 批次路由、采样边界及权重、共享区域多端口结果和失败清理。两项集成测试均可用 `python3 scripts/run_tests.py --tests master_task_handoff native_batch_execution` 运行。

### 模块构建输入

主工程库声明位于 `modules/`，由根工程按现有选择加载；正式准备和测试入口不变。普通构建回执的源码指纹、远端原生测试的源码身份以及 nightly 已准备制品校验均包含该目录。修改、新增或删除模块声明会使不匹配的准备记录失效；执行阶段仍不隐式编译。测试注册暂保原位置，模块目录不另建测试发现入口。构建归属及独立 metadata 工具链边界见[模块参考](../reference/modules.md#模块构建声明的组织)。

### 失败构建的定向清理

若打包失败后构建容器因 SSH 失联未清理，可使用同一正式入口：
`python3 scripts/run_tests.py --nightly --nightly-deployment <失败构建目录> --cleanup-deployment`。
入口仅接受当前 checkout 的 package 阶段资源回执和精确构建容器名，确认原资源 owner 已退出，并经原标签检查确认容器已停止或仅运行 idle sleep 后，调用原清理逻辑；活动 owner、编译进程及无法确认的 Docker/SSH 状态均拒绝清理。资源登记仍由原 admission/prune 协调，不手工删除记录；此操作不执行 SQL、不删除构建缓存或基础包。

### PostgreSQL 前端覆盖率

本地 Clang 测试使用 `--pg-coverage --build-dir build/pg-coverage`，与 `--core-coverage` 互斥。沿正式 runner 准备、构建和执行，例如选择 `--tests pg_adapter pg_adapter_null_query pg_adapter_source_count pg_adapter_missing_block pg_session_partitions pg_session_principal pg_gateway_contract pg_adapter_contract pg_gateway_runtime pg_session pg_backend_contract pg_frontend_contracts`。独立目录及执行回执保留插桩模式，不能与普通构建混用。

采集清单为 `cmake/pg_coverage_sources.txt`，包含 PG adapter、gateway、五个 PG 扩展 C 实现，以及直接 UT 调用的三个私有策略/模板头。模板和 inline 策略的三个直接 UT 翻译单元同样插桩，导出仍限定为生产清单，不将测试代码计入分母。`report.json` 的 `pg_coverage` 保存逐文件函数、行、分支摘要、源码哈希和 LLVM 导出；`unlinked_sources` 明确列出所选可执行文件未链接的实现。这些文件不计为已覆盖，也不从 PG 范围中消失。当前直接 UT 不加载 PG backend，五个扩展实现仍需正式 PG 场景提供独立 IT/E2E 证据；该入口不宣称已经支持跨 backend 的扩展 profile 采集。Python 启动/目录绑定脚本及 PG 上游补丁不属于此 C/C++ 插桩分母。UT 与真实 RPC/PG 场景分别执行和报告，不能用联合覆盖率代替 UT 基线。

### 核心控制面覆盖率

本地 Clang 测试可加 `--core-coverage --build-dir build/core-coverage`，必须使用独立构建目录。正式 runner 对 TaskRuntime、ClusterRegistry、OutputTracker、TaskSetManager 四个实现文件插桩；只统计本次精确选择的测试实际到达的代码，不代表全仓覆盖率。LLVM 工具从 PATH 或当前 Xcode 的 xcrun 查找。每次运行的 coverage 目录保留 raw profile、合并 profile 和 coverage.json，report.json 的 core_coverage 保存逐文件行/分支摘要、源码哈希及导出路径；未链接的源文件不会出现，不能当作覆盖完成。准备与 execute-only 回执区分是否插桩。
