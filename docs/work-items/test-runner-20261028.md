# 统一测试入口与隔离准备（2026-10-28）

## 范围与制品

用户要求完善测试脚本，统一环境准备、UT/IT 选择和并发参数，后续每次使用入口，同时不影响当前主终端。基于 main `f1fa8f4` 在独立 checkout `/Users/dekker/.codex/worktrees/test-runner/cspark`、分支 `codex/test-runner` 实现。未合并、未推送；主目录与正在运行的另一测试 checkout 不做修改。AGENTS 强制入口规则随本分支交付，合入后才对 main 生效。

实现与参数见[统一测试入口](../testing/runner.md)。入口复用现有 bootstrap，提供源码选择预览、准备、只读预检、执行、失败重跑、具名 PG case 和逐项报告。默认按 CPU/物理内存估算，最多 8 个测试资源槽，构建并发独立；保留 RUN_SERIAL。该默认值是保守启发式，没有声明整机统一配额或性能标定结果。UT 映射现有 core，不能视为纯单元测试分类重构。

安装、构建和报告使用本 checkout 的独立目录；外部显式依赖只读校验，不替换或修补。pip/Maven 可以使用通常的共享下载缓存。锁只约束本 checkout，超时/中断只终止入口自己的进程组。主目录验证后仍只有原有两个未跟踪 .DS_Store 文件。

## 环境问题与修复依据

首次独立元信息准备因 Iceberg 源归档包含 CLAUDE.md 指向 AGENTS.md 的内部链接失败。解包改为校验目标并物化内部普通文件，拒绝越界或特殊目标，覆盖正常链接与路径穿越检查。系统 Python 3.10 不满足固定 DuckDB/PyArrow 包要求，入口现在选择兼容的 3.11+ 解释器创建独立 venv；本机实际使用 3.12。

两次元信息准备在 CRoaring、JSON 远程下载阶段主动中断，报告保留为 interrupted。修复为固定摘要的下载缓存复用和每步准备超时，没有缩短 CTest 测试超时。源码证据为实际解包的 Iceberg commit `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `cmake_modules/IcebergThirdpartyToolchain.cmake`：使用其已有 ICEBERG_*_URL 环境覆盖机制，无上游源码补丁。Nanoarrow/utf8proc 摘要与该固定上游文件一致；CRoaring 4.7.1 / nlohmann-json 3.11.3 摘要固定自项目留存下载归档，上游 URL/版本已核对，未独立验证官方发布摘要。具体 URL/SHA 在 bootstrap_iceberg.py 中。未运行上游测试，也未迁移引擎运行机制。

Hudi/metadata oracle 增加独立目标目录、源码和输出摘要证据，Maven 默认目录保持兼容。console_diagnostics 从可选元信息依赖条件中移出，确保无需完整元信息准备即可注册和执行原检查。

## 验证

所有执行均通过入口，原始报告位于本 checkout `runs/test-runner/<编号>/report.json`，保留逐步日志与 CTest JUnit。

| 报告编号 | 实际结果 |
|---|---|
| 20261028T145907Z-397d08da | pg_adapter、transport_rpc 通过 |
| 20261028T151023Z-0c3bfb38 | 独立 Hudi/oracle 准备成功，不计为测试通过 |
| 20261028T151223Z-a0ff21fb | 初次安全解包环境失败，后续修复 |
| 20261028T151622Z-7ee398e5、20261028T152734Z-60054a77 | 远程下载等待时仅中断本入口，后续缓存修复 |
| 20261028T153816Z-7760debe | 独立元信息、oracle 与 external_catalog 目标准备成功，未执行 external_catalog |
| 20261028T154300Z-b3398d3f | 27 项入口契约检查通过、无跳过 |
| 20261028T154302Z-7608e3c9 | 新建独立 Python 环境，3 项 resident_binding 通过 |
| 20261028T154545Z-4c418123 | pg_network_frontend、pg_sql_udf 并发通过，jobs=4；两项 Start 先于首项 Passed，总耗时 6.29 秒 |
| 20261028T154555Z-5713f67b | 仅 pg_resident 的 network-frontend-boundaries case 通过 |
| 20261028T154601Z-2d2410bb | iceberg_store、metadata_runtime 通过 |
| 20261028T154607Z-6a97488b | module_boundaries、console_diagnostics 通过，随后只读 check-only 通过 |
| 20261028T154943Z-9f0367a9 | 实际 hudi_cow 通过，54.696 秒，使用独立 Hudi/oracle/Python |

入口契约覆盖真实合成 CMake/CTest 的并发与 RUN_SERIAL、失败报告与失败重跑、空选择/未知名/漏注册、源与二进制漂移、只读预检、外部目录保护、超时只终止自有进程组、具名 case、归档链接、Python 选择、缓存与依赖漂移、跳过/坏报告拒绝。重复启动本 checkout 入口实际返回锁占用错误。最初入口自身断言/夹具错误已修复，早期报告保留，最终 27 项无跳过。

本次变更集中于测试基础设施，采用入口契约加受影响的原生、PG、元信息、Hudi 路径代表样例验证；未运行全引擎 all，不替代主线程的全量产品回归或其故障修复。未执行真实远程 S3/HDFS 验收，不据本机结果宣称整体提速。文档后续编辑仅作静态链接、语法和 diff 检查。

## 与全量测试修复的整合审查

主终端在 `codex/full-regression-fixes-20261028` 检查源提交 `7c180b5`，按用户交接要求与现有全量测试修复整合为一个本地提交；没有合入 main、推送或清理源分支/worktree。原始 27 项检查与本节新增结果分别保留。

审查修复：单独选择 metadata 测试时，原 `--check-only` 未核对独立测试二进制摘要；现将 metadata 选中命令制品摘要记录到准备回执，在只读预检时比对。制品路径先解析为规范路径，避免 macOS `/var` 与 `/private/var` 别名使归属过滤漏掉文件。增加真实独立 CMake/CTest fixture：正常只读检查通过，替换 metadata 二进制后立即拒绝。最初新增检查发现路径别名漏校验，修正后入口契约 28/28、无跳过。

组合制品的所有测试均通过统一入口，原始报告：

- `runs/test-runner/20261028T155623Z-391efccb/report.json`：28 项入口契约通过。
- `runs/test-runner/20261028T155638Z-c173dbaa/report.json`：pg_adapter、transport_rpc、plan_service、module_boundaries、console_diagnostics 5 项通过，jobs=4。
- `runs/test-runner/20261028T155723Z-0c16f044/report.json`：pg_network_frontend、pg_sql_udf 两项并发通过，jobs=4。

上述报告位于主终端 `/Users/dekker/.codex/worktrees/b8f4/cspark`；组合索引为 `runs/runner-integration-20261028/integration-results.json`。依赖通过显式只读参数复用，不修改已有安装，主构建独立位于 `build/test-runner`。修改文档本地链接、Python/XML 语法及 diff 检查通过。

未因整合重复完整回归。此前主终端全量与补验记录见[全量修复](full-regression-fixes-20261028.md)，其 main 100 项、独立 metadata 2 项与辅助 17 项的证据不等于新入口一次 all 全通过。引擎源码变化仍只有规划阶段的错误分类；测试路径参数化、并发控制与准备隔离用原脚本分支代表场景及本节组合检查补证据，不宣称所有新并发组合均已校准。
