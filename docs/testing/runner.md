# 统一测试入口

仓库测试准备、预检与执行必须通过 `python3 scripts/run_tests.py`。调用已有 bootstrap、CMake、CTest 和 Python 辅助检查的逻辑只在该入口内部维护；新增依赖或测试类别先扩展入口，不能由调用者临时拼装环境。部署用途仍可按部署指南操作。

## 选择范围与模式

```sh
# 只读列出源码声明的选择；不准备环境，不执行测试，不代表实际注册通过
python3 scripts/run_tests.py --suite ut --tests pg_adapter transport_rpc --list
# 准备依赖、构建所选目标并核对实际注册；不执行测试
python3 scripts/run_tests.py --suite ut --tests pg_adapter transport_rpc --prepare-only
# 只读校验已准备的依赖、源码/配置摘要及注册快照；过期立即失败
python3 scripts/run_tests.py --suite ut --tests pg_adapter transport_rpc --check-only
# 实际执行：自动增量准备和构建，不需要先手动 bootstrap 或 pip
python3 scripts/run_tests.py --suite ut --tests pg_adapter transport_rpc
# 单个 SQL 场景，沿用原 pg_resident 的超时；报告只声明该 case
python3 scripts/run_tests.py --tests pg_resident --case optimizer
# 全仓，包括独立元信息构建和 Python 辅助检查
python3 scripts/run_tests.py --suite all
# 只验证测试入口及文档检查；不下载/构建引擎依赖
python3 scripts/run_tests.py --suite tooling
# 仅检查文档及检查器反例，不要求构建工具或引擎依赖
python3 scripts/run_tests.py --suite tooling --tests documentation
```

| 参数 | 含义 |
|---|---|
| `--suite ut` | 当前 CTest `core` 标签与对应辅助检查。现有 core 包含组件/子进程测试，不能据此宣称全部是纯单元测试 |
| `--suite it` | 当前 `integration` 标签与 resident binding 辅助检查 |
| `--suite system` | 当前 `system` 标签 |
| `--suite tooling` | 统一入口自身与文档检查；可用 `--tests documentation` 单独选择无引擎依赖的文档检查 |
| `--suite all` | 源码声明的全部主测试、独立 metadata 两项及全部辅助检查；不允许可选依赖缺失而漏注册 |
| `--tests NAME ...` | 所选范围内的精确名称；拼错、层级不匹配或空集合失败。独立服务可显式选择 iceberg_store / metadata_runtime |
| `--case NAME` | 当前支持 `--tests pg_resident` 的具名 case，不把它报告成整个入口通过 |
| `--jobs N` / `--build-jobs N` | 分别控制测试资源槽位和构建并发；PG bootstrap 的 make 也遵循 build-jobs |
| `--rerun-failed REPORT_JSON` | 只重跑该报告的失败/跳过/未运行项；核对所属 checkout，保留原报告，产生新报告。具名 case 会保留 |
| `--build-dir PATH` | 默认为本 checkout 的 build/test-runner；拒绝外部路径和已有未受管构建 |
| `--prepare-target TARGET` | 仅 `--prepare-only`（或 `--list`）可用，追加运行制品（cspark、cspark_pg或cluster_membership_server_fixture）并将摘要记入构建回执；保留原测试选择，不追加其 Python 测试依赖 |
| `--build-type TYPE` | Debug（默认）、Release 或 RelWithDebInfo |
| `--prepare-timeout SECONDS` | 单条准备/构建命令的等待上限，默认 900 秒；不修改 CTest 既有超时 |
| `--report-dir PATH` | 本 checkout 内的新目录；不覆盖旧报告 |
| `--cache-from DEPS` | 从另一安装只读复制下载归档，仍交给已有 bootstrap 检查固定摘要；不复制构建或查询数据 |
| `--pg-deps / --duckdb-root / --extensions-dir / --test-python` | 显式只读复用安装。版本/摘要不匹配则拒绝，绝不向该路径执行安装或修复 |
| `--venv-python PATH` | 用于新建隔离测试环境的 Python ≥3.11；与只读 --test-python 互斥。默认探测当前解释器与 PATH 中可用的 3.12/3.11/3.13 |
| `--java-home / --metadata-compiler` | 指定 JDK 17、独立元信息 C++23 编译器 |

`--check-only` 要求已有匹配的 runner 构建快照；首次使用或改变源码、依赖路径、构建类型、测试槽位后，执行正常运行或 `--prepare-only` 更新。`--list` 的源码名单与预检后的实际注册名单分别记录，不能用前者冒充运行证据。独立服务与未注册辅助项仅在所选范围需要时执行。

## resident 专项的夹具与公共检查

`pg_resident`（不指定case）拥有公共DECIMAL往返/错误及固定Q96/Q19检查；这些断言在完整入口保留，各专项不再重复执行它们。专项仍独立启动自己的PG/master/Worker，保留其全部场景、分区数和故障检查。单独运行专项不代表公共检查也已通过。

明确不依赖TPC-DS的case按显式清单省略原Schema测试表的创建、数据写入和绑定；需要原SQL的关联专项、完整入口及未知手动case继续保留完整夹具。每次输出`fixture-manifest.json`说明实际表清单与公共检查归属；`CSPARK_RESIDENT_TIMING=1`另存分阶段计时。提速依据与验证见[夹具优化记录](../work-items/resident-fixture-speedup-20261029.md)。

## 并发与资源

默认测试槽位 `min(8, CPU 数, max(1, 物理内存 GiB / 2))`；默认构建并发使用同样的内存约束、上限 12。内存探测失败时按 4 GiB 保守处理，可通过参数覆盖。此值是防止默认串行或无上限并发的启发式起点，不是已有性能校准结果，也不保证系统此刻的空闲内存。

CTest core 通常占 1 槽，integration 和较重的 typed_execution 占 2 槽，system 占 4 槽；占用按本次 `--jobs` 上限截断，避免小机器无法调度。JVM较重的 `external_catalog`、`hudi_cow`、`hudi_distributed` 共享 `cspark_hudi_oracle` 资源锁，彼此互斥但允许无关测试使用剩余槽位。已核对私有目录、动态端口和自有进程的 `internal_tables`、`metadata_loop`、`pg_internal`、`pg_domain_adoption` 沿槽位正常并发，不再全局串行。策略由 `cmake/TestResources.cmake` 维护；其他显式 `RUN_SERIAL` 仍由 CTest 遵守。增加并发不会减少断言、故障等待或数据规模，审计和验证见[资源隔离记录](../work-items/test-resource-isolation-20261029.md)。不同 checkout 的默认值互不构成整机统一配额；同机同时跑重任务时应明确调低参数。

## 环境与隔离

入口的安装、构建和报告使用本 checkout 的 `.deps/test-runner/`、`build/test-runner/` 和 `runs/test-runner/`（固定 Iceberg bootstrap 的不可变下载/源码仍在本 checkout `.deps/`）。拒绝将写入路径通过 symlink 指向其他 checkout。同一 checkout 的 runner 用非阻塞锁排他，重复启动立即报错。中断只终止自己创建的子进程组，不使用全局 kill 或清理其他终端的进程。

这里的隔离指安装、源码、构建和报告目录；测试仍使用各自拥有的系统临时目录。pip/Maven 可以按原配置使用下载缓存，不修改其他虚拟环境、已安装依赖或构建制品。

DuckDB C++ 的归档、实际库/头文件与运行版本均核对；PG 核对 17.4、归档来源摘要和当前 Portal 补丁摘要。gRPC 1.76.0 及其固定 gitlink 依赖按 `scripts/grpc-sources.json` 的固定归档摘要（Gitiles项为内容摘要）和实际源码回执校验，在两种工具链内分别构建。Python 固定 DuckDB 2.0.0 / PyIceberg 0.10.0 / PyArrow 26.0.0 / Moto 5.2.4 / grpcio 1.76.0 / Protobuf 6.33.0，扩展核对固定压缩归档与解压内容，并实际加载。Hudi 与 metadata oracle 使用源码摘要命名的独立安装，记录源码和构建输出摘要，旧 oracle 缺少匹配证据时重新准备到独立目录。元信息构建也与 `.deps/metadata-build` 分离。

入口本身可由 Python 3.9+ 执行；固定 DuckDB/PyArrow 测试包要求用于 venv 的解释器 ≥3.11，缺少兼容解释器时在安装前报错。`--cache-from` 可只读复制固定 gRPC 源码归档，也可复用旧 metadata 构建缓存中的 CRoaring/Nanoarrow/utf8proc/nlohmann-json 下载包，经 bootstrap 固定摘要校验后使用本地 URL，不复用原构建和对象文件。

环境准备调用现有 bootstrap，不覆盖旧安装。测试子进程移除 HTTP 代理和旧私有 PG debug 标志；依赖下载仍使用调用者的下载环境。选中完整 all 时逐项对照 CMake 源码声明与配置后注册，不能靠固定测试总数判断完整性。真实远程 S3/HDFS 的专用凭据/服务验收不由本机模拟测试自动覆盖。

## 报告与退出码

每次准备/执行创建新目录，打印 `report.json` 路径。报告记录源码摘要、checkout、测试选择/具名场景、构建与测试并发、依赖需求、实际注册、逐步命令日志及逐项结果；CTest 另有 JUnit XML。预检或准备失败为 `environment-failure`，实际测试失败为 `test-failure`，缺失/跳过项不视为通过。只准备成功为 `prepared`，不声明测试通过。

退出码：0 成功（须区分 list/check/prepare/run 模式），1 测试失败，2 环境/选择/准备失败，130 中断。失败复验不会追改首次日志。是否需要完整回归仍按[测试选择规则](README.md)确定；不得因为入口统一而每次默认全量，局部修改优先具名选择。

## 显式远程组群验收

`membership_remote` 是必须按名称显式选择的外部环境检查，不随 `--suite all` 或 `--suite system` 自动连接远端。通过 `CSPARK_MEMBERSHIP_REMOTE_CONFIG` 指定操作端独立JSON文件；没有配置时明确失败，不用跳过伪装成通过。配置只保存主机、独立目录、已存在的镜像ID、只读依赖位置和SSH control socket目录，不保存口令或私钥。

```sh
python3 scripts/run_tests.py --tests membership_remote --list
CSPARK_MEMBERSHIP_REMOTE_CONFIG=/ops/membership.json \
  python3 scripts/run_tests.py --tests membership_remote --jobs 1 --build-jobs 1 --prepare-timeout 3600
```

该检查在新建的远端目录内准备当前源码，通过远端同一runner核验固定依赖并单任务构建测试服务；不会复用其他活动checkout的build或安装软件。测试服务使用生产ClusterQueryService/Registry/transport，拒绝SQL；轻量Worker夹具通过真实TCP提供inventory并发送注册与上报心跳，不实例化大量DuckDB。当前场景为1000/5000/12000成员逐级接入、短暂停报、连接重建以及部分成员超过默认租约后的重新加入。停报只影响自有发送协程，不修改宿主防火墙或qdisc。

构建容器限1核/2GiB，master限1核/1GiB，发生器限0.75核/768MiB；不调整宿主文件描述符或网络参数。既有镜像、依赖、服务和数据只读保留；finally仅停止/移除本轮记录的容器，目录、日志及制品继续保留。报告同时保存源码清单、原生准备记录、分阶段成员与延迟、容器资源和清理结果。通过只证明该受限环境中的真实协议控制面场景，不代表万台物理机器、完整Worker客户端或SQL执行容量。

成员 gRPC 工具：`membership_wire` 是本机双 Worker 协议检查。显式选择 `membership_remote` 前须通过 runner 准备本地 native 制品，生成 `build/.../generated/transport_pb2.py` 并保留 `.deps/grpc-downloads` 固定归档；远端 load image 需预装 grpcio 1.76.0 / protobuf 6.33.0。runner 使用固定 Python，传送生成消息及校验过的归档，远端保持原有资源与故障约束，不自动触发远端测试。


### Gitiles 来源归档

固定来源的Gitiles归档可能因mtime产生不同压缩字节。gRPC准备对锁文件中明确标注
`tar_content_sha256`的BoringSSL归档校验路径、类型、mode、链接和内容，其他项仍校验整包SHA-256。
`--cache-from`复用的归档也走相同校验，不能用手工更改checksum绕过失败；
算法和固定提交依据见[gRPC来源验证](../work-items/grpc-transport.md#固定上游与实际检查)。
