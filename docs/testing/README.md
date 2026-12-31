# 测试选择与完整覆盖

本文维护测试架构、开发与集成的验证规则；实际注册和标签以 `CMakeLists.txt`、`cmake/TestLabels.cmake` 及统一入口为准。测试架构按 2026-11-02 本地源码（main `18e1004b` 及测试重整改动）核对，具体制品和运行范围以 runner 报告为准，不据分类声明整仓已通过。改变测试组织不改变产品架构、故障强度或支持范围。

远端打包测试按[三阶段入口](runner.md#nightly-测试与显式归档)依次编译打包、安装部署和执行测试，不增加独立预检；本地测试及工程检查通过 `python3 scripts/run_tests.py`。下文 CTest 命令解释内部选择语义，不作为调用者绕过统一预检的第二入口；并发和只读复用安装也必须通过脚本参数控制。

## 测试架构

### 产品承诺决定测试内容

测试保护[总体架构](../design/README.md)定义的批处理 OLAP SQL 产品及[实际支持范围](../development/capabilities.md)。先确定用户可观察的行为和内部正确性边界，再选择测试层次；不按源码文件数、历史缺陷数或 SQL 条数设覆盖目标。

| 产品承诺 | 必须观察的结果与边界 | 主要责任 |
|---|---|---|
| 查询语义正确 | 完整结果、重复次数、NULL、要求的顺序、公开类型及错误；跨分区计算与单机语义一致 | adapter、规划、Worker；语义基准见第 5 节 |
| 分布式计划合法并可执行 | 固定来源、完整输入域、分布要求、Exchange 和端口匹配；统计未知及可选优化关闭仍有合法保守计划 | 物理规划、Stage/Task、Worker 绑定 |
| 故障不破坏计算与输出选择 | 运行中重试、Worker/输出失效、迟到事件与未知回复遵守身份和 Attempt 选择；拒绝不支持的重启接管 | 调度、Registry、Shuffle、查询服务 |
| 表读取与写入符合各自契约 | 一次执行固定读取上下文；完整选中输出才提交，结果未知按原 operation 核对；回收不删除有效引用 | Catalog、transaction、外部表适配与存储 |
| 正式接口与生命周期可用 | PG 参数、权限、Describe/Portal、批次消费、取消及错误反馈一致；执行完成、消费完成和资源释放分别验证 | frontend、查询/结果服务、Worker |
| 服务运行与诊断可信 | 注册续租、容量接纳、关闭与资源释放符合所属预算；Console/诊断能表达真实状态 | Registry、Worker、结果服务、入口组合与 Console |

未实现目标不作为应当成功的测试要求。master 重启后查询接续、跨表一致快照、端到端统一资源预留和进程 RSS 硬隔离等边界以设计及能力文档为准；已有明确拒绝行为应检查错误和无副作用。表提交恢复与活查询恢复分别验证，不能互相替代。

### 按边界分层

遵循业界通行的单元测试、集成测试和端到端测试定义，结合 Lemo 的模块责任、正式入口和依赖环境明确适用边界；不因既有测试的组织方式改变层级定义。以下是规范要求，不代表现有测试已全部符合；现有测试的符合性核查另行开展。

| 层次 | 要回答的问题 | 夹具边界 | 断言与变体归属 |
|---|---|---|---|
| UT：模块契约 | 一个明确责任单元是否满足其输入、输出、不变量和状态转换？ | 直接调用生产实现，外部依赖用受控输入或窄替身；不隐式启动完整集群。模块自身依赖 DuckDB 时可用固定真实内核 | 合法/非法值、NULL/空输入、身份冲突、状态转换和局部错误的主要变体 |
| IT：真实交接 | 模块通过真实接口组合后是否保持契约？ | 使用生产调用方、被调用方及必要真实 transport/存储；只搭该交接所需组件。进程内组合须说明未覆盖跨进程问题 | 编解码后的语义、端口/布局、真实派发、输出选择、消费、提交及交接失败 |
| E2E：产品行为 | 用户能否经正式入口完成业务并得到正确反馈？ | 正式 PG、CLI 或公开服务入口、业务所需的生产规划与调度、注册 Worker、实际结果或提交读取；不以手工计划绕过被验收的链路 | 有代表性的查询、写入、权限、取消和结果生命周期；验证公开结果及必要的执行路径证据 |

故障、性能/容量、物理多机和外部系统互操作是专项维度，不是第四层。故障状态转换可在 UT 验证，运行中输出补算在 IT 验证，客户端观察失败与后续可用性在 E2E 验证。规模测试说明真实或模拟成员、实际计算负载和资源约束；本机多 Worker 不证明物理多机，模拟对象存储不证明真实服务互操作。

UT/IT/E2E 的划分取决于实际测试边界，不取决于目录、语言、进程数或耗时。测试框架、部署脚本等工具的行为测试同样按其自身边界归 UT/IT/E2E，并保留 tooling 责任域，不计作 SQL 产品行为覆盖。静态依赖、编译/链接 API 合同、来源一致性与文档检查归 `check`；它是工程检查类别，不是第四种行为测试层级。混合入口以其主要承诺分类，保留原有附带断言，不据 API 冒烟检查宣称完整运行能力。层次之外分别描述所属行为、专项、依赖环境及资源成本。

单元可以是函数、类或内聚组件。UT 隔离不属于被测单元的协作者；真实 DuckDB、SQLite 或本地文件作为单元实现依赖时，不单凭其存在判为 IT。IT 被验收交接的双方使用生产实现，交接范围之外的依赖可以受控替代。多个生产组件在同一进程组合可以是 IT；启动多个 Worker 但手工提交内部计划仍属于 IT，不能替代正式入口的 E2E。

<a id="case-design-requirements"></a>
### 用例设计与隔离要求

以下要求适用于 UT、IT 和 E2E。各层夹具规模可以不同；每个 case 根据所保护的合同选择适用的正常、错误及生命周期边界，不要求每个 case 覆盖全部故障维度。

| 要求 | 规范 |
|---|---|
| 明确目标 | 每个 case 有稳定名称、触发条件、执行行为和可判定的预期。可以用多个断言共同证明一个完整行为，例如取消后的任务终止、输出不可见及资源释放 |
| 独立运行 | 每个 case 能单独选择、准备、执行和收尾，不依赖其他 case 的执行顺序或遗留数据。环境可由框架统一准备；依赖同一会话、事务或故障状态的步骤保留为一个完整 case |
| 独立判错 | expected 来自明确合同、可核对的固定样例或独立参考，不由被测逻辑生成。成功检查结果及必要状态/副作用；拒绝检查错误性质及受保护状态；重试、取消、恢复和清理检查相关状态转换与最终责任。仅未崩溃、非空或异常类型，只有在其构成完整合同要求时才足够 |
| 夹具隔离 | 可共享编译产物、固定只读数据和昂贵服务。查询、会话、事务、文件、命名空间及故障开关等可变状态明确创建、恢复和删除责任；结束后恢复到已知可用状态，无法可靠恢复时重建相应夹具。并发使用独立身份或命名空间；需要独占时显式声明资源或串行要求 |
| 失败收尾 | 断言失败、异常、超时和取消均触发清理，只处理本 case 或夹具拥有的资源。清理失败单独报告且保留原始失败原因；日志、报告及必要现场按[产物保留边界](#测试产物的保留边界)保存，不以保留证据为由无限保留运行资源 |
| 异步同步 | 用事件、屏障、状态通知或带期限的条件等待推进；固定休眠不能是操作完成的唯一依据。等待有上限，超时输出等待条件和相关状态；真实时间行为使用的时间窗口说明依据 |
| 真实结果 | 必要断言未完成不得报告通过。缺少已声明的可选环境可跳过并记录原因；产品行为错误报告失败。诊断重跑保留首次失败及重跑结果，不用一次成功覆盖不稳定性；结论限定于实际执行的行为和环境 |
| 行为粒度 | 可独立判定的输入变体可参数化，保留可识别的 case ID；无关行为分开组织，依赖共同状态的过程保持完整。不按断言数量机械拆分，也不将可独立验收的行为长期隐藏在仅有总退出码的大用例中 |

<a id="test-layer-standards"></a>
### UT、IT、E2E 验收标准

本节与[分层原则](#按边界分层)、[通用用例要求](#case-design-requirements)共同构成三层测试的规范正文。新增、修改和核查测试均先确定被保护的行为，再使用对应层级的标准；测试框架及注册执行[测试新增与验收流程](#test-contribution)。标准成立、现有用例符合标准、运行验证通过分别记录；审计进度和某轮通过数不写入本节。

<a id="ut-acceptance-standard"></a>
#### UT：责任单元的契约

| 验收项 | 要求 |
|---|---|
| 被测范围 | 明确函数、类或内聚组件的责任、输入输出、不变量与状态转换，直接调用生产实现；范围外协作者使用受控输入或窄替身，不复制业务算法 |
| 行为与反例 | 根据合同选择正常、空/NULL/重复、精确边界、非法输入及状态转换；会影响适用条件的反例应能区分合法与非法行为，不按函数数或断言数机械补测试 |
| 判错依据 | 使用合同、手写固定结果或独立参考；拒绝场景检查错误性质及受保护状态，并建立合法前提或成功对照，避免因准备错误而误通过 |
| 隔离与生命周期 | 遵循通用隔离、异步等待和失败收尾要求；恢复配置、线程状态及本用例拥有的资源，失败不污染其他用例 |
| 证据边界 | 模块自身依赖的真实 DuckDB、SQLite 或文件可用于直接 UT；跨组件真实交接归 IT，正式入口行为归 E2E，直接 UT 不代替这些证据 |

按模块系统补强 UT 时，再使用[模块 UT 完善标准](#module-ut-standard)盘点职责、安排工作及交付，不能以现有 UT 全绿代替职责覆盖。

<a id="it-acceptance-standard"></a>
#### IT：生产组件的真实交接

| 验收项 | 要求 |
|---|---|
| 交接范围 | 明确生产调用方、被调用方、接口、输入输出与交接合同；夹具只准备该交接所需组件，说明被覆盖与未覆盖的链路 |
| 真实组合 | 被验收交接的双方使用生产实现，经过真实生产接口；验网络或持久化交接时使用对应真实 transport 或存储路径。交接之外的依赖可受控替代，替身不能承担被验收一侧的行为 |
| 结果与副作用 | 用独立 expected 核对消费者实际收到的语义及必要身份、类型、端口、布局、输出选择或提交状态；语义场景检查完整结果及适用的 NULL、重复与顺序，不以发送成功、行数或总退出码代替 |
| 失败与责任 | 按交接风险选择拒绝、取消、超时、重试、回复丢失或恢复场景；证明故障到达目标边界，检查错误传播、状态转换、无非法副作用和最终清理责任，不要求每个 case 穷举全部故障 |
| 独立与复用 | 每个具名 case 可单独准备、执行和收尾。允许共享昂贵服务与固定只读输入；可变查询、会话、输出及故障状态按所有权隔离。清理失败或状态未知时停止复用，不能把污染传给后续 case |
| 证据边界 | 声明真实/模拟依赖与拓扑；进程内组合不证明跨进程，本机多 Worker 不证明物理多机，模拟外部服务不证明真实互操作。框架、超时与报告按[IT 框架与报告](#it-框架与报告)执行 |

例如生产 Shuffle Writer 到 Reader 的数据与释放交接属于 IT；编码器的局部边界值属于 UT，经正式 PG 入口完成跨分区查询属于 E2E。手工提交内部计划可以验收相应 IT 交接，不据此声明正式 SQL 链路已覆盖。

<a id="e2e-acceptance-standard"></a>
#### E2E：正式入口的产品行为

| 验收项 | 要求 |
|---|---|
| 用户目标与入口 | 明确用户操作、前提与公开承诺，通过正式 PG、CLI 或公开服务入口执行；使用该业务需要的生产规划、调度、Worker、存储与结果/提交读取路径，不以手工计划绕过被验收链路 |
| 公开结果 | 使用独立预期验证完整业务结果、公开类型、错误或持久化效果；按合同检查 NULL、重复、顺序、权限、参数及事务边界，不把服务探活当作业务验收 |
| 路径证据 | 当正确结果不足以区分目标路径时，增加必要的真实执行证据，例如实际跨分区执行、取消已到达任务或提交后的读取；不固定无关 Stage 数量或某种合法优化策略 |
| 代表性与失败 | 选择有代表性的完整业务和相关拒绝、取消、失败后可用性或消费生命周期；底层主要输入组合留在 UT，交接变体留在 IT，E2E 保留自身独有的产品证据 |
| 隔离与报告 | 用例可独立运行，依赖共同会话、事务或故障状态的完整流程保持一个 case；环境复用遵循通用隔离要求，准备、执行与清理失败如实报告。框架与结果粒度见[E2E 框架与报告](#e2e-框架与报告) |
| 证据边界 | 声明实际制品、配置、拓扑和运行场景；局部或模拟环境不外推物理多机、真实外部系统互操作或整个产品已通过 |

三层共同的完成条件是：约定范围内的行为有可判错断言、相关隔离和收尾、具名注册及必要审查证据；运行验收另需所选场景在最终制品上的实际报告。仅文档、静态核查或禁止运行时，明确写出已完成部分与未执行验证，不把标准持久化或代码接入写成运行通过。

<a id="module-ut-standard"></a>
### 模块 UT 完善标准

本标准在[UT 验收标准](#ut-acceptance-standard)基础上规定按模块补强直接 UT 的工作流程；模块归属以[模块参考](../reference/modules.md)为准，任务当前事实和状态在[统一事项总览](../development/spark-tracker/index.html)的 `EPIC-MODULE-UT` 维护。测试入口数、场景数、覆盖率用于定位线索，不作为完成指标；不以“全部现有测试通过”代替职责盘点。

| 阶段 | 必须交付的内容 |
|---|---|
| 固定范围和基线 | 模块、子职责、相关消费者、源码提交与未提交差异、既有注册和报告；区分已验证、确认缺口、尚未核查，不把未核查写成缺陷 |
| 盘点职责与断言 | 为每项生产职责记录合同/源码依据、已有直接断言、新补断言或不适用理由、必要验证和剩余问题；以行为分组，不要求每个函数机械新增测试 |
| 补充行为 | 按实际合同选择正常、空/NULL/重复、精确边界、非法输入/身份、合法与非法状态转换；适用时检查错误无副作用、幂等/重试预算、取消、未知结果、清理和失败后的复用；不适用项说明理由 |
| 独立判错 | expected 来自有效合同、独立固定样例或固定版本参考，不用 actual 生成 expected。失败用例保留成功对照，并核对受保护状态；不只判断未崩溃或异常类型 |
| 代码与隔离 | 直接调用生产逻辑，外部协作者使用窄替身。只做必要的私有可测试性提取，保持 Native 路径和语义；不另写一套只供测试使用的业务逻辑，不将真实跨模块交接改标签为 UT |
| 审查与验证 | 代码集中完成、自检和独立静态审查后，通过正式入口统一编译并运行所选 UT；失败后按变化聚焦复验，最后补齐最终制品的证据。保留原资源、超时、数据及故障强度 |
| 收尾 | 职责清单逐项有结论，附最终制品、实际报告、审查结论、未解决项、未验证范围及提交/发布状态；工程检查与产品 UT 分开计数 |

模块 UT 任务默认只负责指定模块，不查看、运行或修复 IT/E2E。单模块自有 SQLite、DuckDB、本地文件或子进程按实际边界判断；不能仅因使用它们判为 IT，也不能仅因进程内运行判为 UT。发现真实交接所需证据时登记后续项，不自动扩大任务。

发现生产缺陷、机制问题或需要修改公共协议、核心职责/恢复语义时，按 [AGENTS.md](../../AGENTS.md) 的范围规则先报告证据、影响和最小范围，再取得扩展授权；继续不依赖该决定的 UT 工作。不得削弱断言、换替身或修改 expected 后宣称原生缺陷已修复。范围外未闭合项可以独立转交，但必须保留原始失败及其对本次验收的限制。

完成标准是：约定职责都有可判错的直接 UT 或明确适用边界，所需运行和独立审查证据已齐；阻塞范围内职责的缺口不得随总任务关闭。限定范围完成不代表整个产品、全部分支或真实交接已经验证。生产代码变化可能影响其他验证层时记录证据缺口并讨论下一步，不能把本轮只做 UT 解读为其他层自动通过。

<a id="module-ut-tasks"></a>
### 模块 UT 待办与新窗口入口

新窗口先读本页的[统一标准](#module-ut-standard)，再到[统一事项总览](../development/spark-tracker/index.html)选择 `EPIC-MODULE-UT`，搜索下列任务编号；机器可读正文是[配套 JSON](../development/spark-tracker/spark-work-tracker.json)的 `issue_model.issues`。每项卡片维护当前基线、已完成范围、待核实项、下一步和验收证据；本表只作导航，不复制活动状态。

| 任务编号 | 模块 | 责任范围 |
|---|---|---|
| UT-FOUNDATION | `modules/foundation` | common、configuration、planning_memory、transport |
| UT-STORAGE | `modules/storage` | files、formats |
| UT-CATALOG | `modules/catalog` | model、metastore、transaction、service、adapters；复用已完成的限定证据 |
| UT-FRONTEND | `modules/frontend` | postgres、spark_sql；保留 PG 已完成范围，盘点其余职责 |
| UT-ENGINE | `modules/engine` | duckdb、executor |
| UT-QUERY | `modules/query` | 分析/规划、RDD/Task、调度、Shuffle、AQE、结果和集成适配；按实际职责分批 |
| UT-CLUSTER | `modules/cluster` | 成员/容量、协议/客户端、Worker 承载 |
| UT-APPLICATION | `modules/application` | 命令、Console、部署及角色组装/生命周期 |

派单时可直接使用：

> 请接手 `UT-<模块>`，先阅读 `docs/testing/README.md#module-ut-standard` 和统一事项总览中同编号任务的当前基线。按标准完善该模块直接 UT，并持续更新原任务卡的职责盘点、证据和剩余问题；只负责该模块，不查看、运行或修复 IT/E2E。允许必要的最小可测试性提取，生产缺陷扩展修复先讨论。先集中写代码和独立静态审查，最后通过正式入口统一编译测试。请完成到可验收交付或给出有证据的具体阻塞。提交/推送授权由派单者另行填写。

登记任务不等于已经派单。不同窗口使用独立 worktree；接手前核对是否已有执行者，协调共享注册、文档及构建资源；公共文件冲突按最终行为合并，不覆盖别人的改动。只提交/推送实际获授权的范围，局部通过不拼成全仓通过。

<a id="test-contribution"></a>
### 测试新增与验收流程

本流程适用于新增测试和框架迁移。用例设计遵循[用例设计与隔离要求](#case-design-requirements)；提交评审时，按下表提供对应证据。

| 步骤 | 作者与评审核对项 |
|---|---|
| 选层级 | 说明要保护的契约和调用边界，按[分层原则](#按边界分层)选择 UT、IT 或 E2E；静态、编译/链接和来源检查归 check。工具行为同样按边界分层，责任域独立声明 |
| 定入口与 case | 一个入口组织一类相关行为。每个可独立判定的变体拥有稳定 ID，自己建立所需状态并负责清理。依赖同一会话、事务或故障状态的完整流程保留为一个 case。评审检查只运行该 case 时的准备、断言和收尾是否完整 |
| 写断言 | 从契约、固定预期或独立参考取得 expected，同时核对适用的错误、无副作用和清理边界。C++ UT/IT 接入 GoogleTest，Python 行为测试、E2E 和 check 接入 pytest。其他语言工作流由统一框架启动，保留原生断言 |
| 注册 | 在所属模块登记入口、层级或 check 类别、责任域和资源类别。GoogleTest 登记逐 case XML；pytest 登记具名节点或完整工作流 case。C++ UT/IT 不保留历史框架例外；包装场景必须如实说明报告粒度 |
| 自检与交付 | 先用正式 runner 的 `--suite all --list` 检查源码注册，再按授权选择受影响的入口和代表性 case。核对 HTML 顶部入口数和 case 数、逐 case 结果及原始证据。若仅获准修改，注明未执行的验证 |

仓库的 `Validate test registration` 检查在 PR 和推送到 `main` 时运行源码注册检查。正式 runner 也检查选中入口的实际 CTest 注册及逐 case 结果。CMake 配置检查层级、责任域和资源声明。GitHub 是否阻止未通过检查的 PR 合入取决于目标分支的保护配置。评审负责判断分层、case 独立性和断言有效性。

### 非 C++ UT 与辅助入口

`console_diagnostics` 由 pytest 收集原有 unittest case；`hudi_adapter_unit` 由 pytest 启动原 Java UT 工作流。所有辅助入口均经 pytest 执行，保留其依赖准备和外层超时；`membership_remote`、`scheduler_remote`、`resident_binding`、`repository_downloads_python` 需要保持原 SDK Python 或验证解释器自身，因此由 pytest 启动原 managed-Python unittest 工作流，各按一个工作流 case 报告。`run_e2e_pytest.py` 是共用的 pytest 执行和报告适配器，文件名不决定层级或 check 类别。C++ UT 的既有场景断言保留在进程内函数，由具名 GoogleTest case 直接调用；CTest 用过滤器保持原入口粒度。

纯编译/链接合同的 fixture 继续独立构建，保留原 `static_assert` 和依赖闭包检查，由 pytest 启动原二进制并记录退出结果，不为报告接入向其链接 GoogleTest。真实 CLI 行为由 pytest 启动原工作流。`--suite check` 选择工程检查；`--suite tooling` 保留历史工程范围，可包含多个行为层级和 check，不作为层级标签。历史 engineering 报告仍可展示。源码接入不代表编译、收集或运行验收。

普通测试执行按 UT → IT → E2E 分阶段串行，check 独立放在最后；同层跨 main、metadata 和辅助入口完成后再推进，层内保留资源约束和并发。具体执行及失败处理见[统一入口](runner.md#选择范围与模式)。工程工具的 UT/IT 仍不计作 SQL 产品行为覆盖。

### IT 框架与报告

`worker_writer_routing`、`worker_result_release`、`native_fragment_cancel_before_launch` 为可单独选择的具名 IT 场景，分别验收真实批次到 Parquet 分桶/读取、ResultStore 到 transport 读租约的释放、NetworkClient 到独立 Worker 的提前取消交接。前两项使用进程内生产组合，最后一项经过真实 RPC 和 Worker 子进程；结果源与游标工厂替身不代表真实结果解码已验收。场景沿用既有 GoogleTest 工作流包装器，各报告一个结果；原聚合工作流及其断言保留，选择聚合与单场景会重复执行相应覆盖，不相加宣称新增独有行为。单场景自行准备、使用独有临时目录并收尾，失败保留诊断；结果释放同时检查文件删除、transport 不可重新获取及 reader 拒绝。三项保留所属资源类别，外层超时沿用 IT 的 300 秒统一规则。源码注册与静态审查不代表编译或运行通过。

GoogleTest 是新增和迁移 C++ IT 的标准框架；Python IT 使用 pytest。按可独立判定的交接行为注册具名 case，并由 runner 汇总每个 case 的结果。CTest 继续管理测试入口、资源及进程隔离，IT 外层超时统一为 300 秒。依赖既有脚本或独立进程的 IT 可由 GoogleTest 启动整个具名场景，保留原参数、故障注入、网络及外部服务夹具。此类报告按场景计数，场景内的多条断言共用一个结果。经正式 Spark SQL CLI 执行并校验公开行为的场景归 E2E。

IT 共享夹具只复用基础输入、oracle 和 Worker，不共享场景的 planning heap、查询或输出目录。场景之间必须确认计算/排队/退休任务已退出、固定输入未变、查询清理没有未确认交接；失败或清理状态未知时停止复用。原 GoogleTest 具名结果、CTest 资源预算和超时继续保留。当前准入及开关见[runner 的 IT 共享夹具](runner.md#aqe-it-shared-fixture)。

IT 夹具复用的逐项决策由[全量台账](it-fixture-reuse.json)维护，包含普通注册、显式专项和辅助工具 IT。每项保留入口、源文件摘要、核查状态、共享/独立/已有复用/无重复准备的决策及理由。`python3 scripts/it_fixture_inventory.py --refresh` 只读取源码注册并刷新库存，不准备环境或运行测试；未变项目保留结论，源码或已登记共享依赖变化标为需复核，入口消失必须显式处理。无参数只显示台账统计。核查、代码完成、独立静态审查与运行验证分开记录。

2026-12-13 的夹具复用记录（`fd214ad4e1`）注明当时未编译或执行测试。核对运行情况时应查对应制品的测试报告。

<a id="it-correctness-review"></a>
### IT 逐项符合性核对

输出与原生网络夹具按实际分支记范围：`partitioned_output_types` 只跑 Buffered Writer，不能外推后续 Immediate 窗口和故障流程。Writer/BlockStore 的非法输入、磁盘预算和不可变内容拒绝核对具体原因；原生网络场景保留真实多 Worker 进程、独立完整行袋、要求的行序、下载次数及失败/回执生命周期证据。进程数和行数不能代替这些断言，也不代表物理多机。

结果存储 IT 使用真实 ResultStore、transport 和本地 durable metadata 验交接；远端 Storage/CursorFactory 替身不代表实际 S3/HDFS 互操作或完整结果解码。拒绝/取消断言核对对应异常及原因；阻塞上传夹具在异常退出时先恢复 gate，再等待 future，未派发的取消同时检查零远端删除。

`worker_input_binding` 的范围/整文件混合读取使用固定完整行袋比较值、NULL 和重复次数；多文件 Schema/序号冲突核对 native Prepare 阶段及具体拒绝原因，缺失文件核对 I/O 类型、目标路径和零部分交付。`worker_shuffle_contract` 的异步关闭场景核对 query-closed 对应的 RPC 状态与原因，并确认 Worker 仍可服务，不能用任意异常替代围栏证据。源码断言与实际运行结果分别记录。共享加载夹具在启动异步任务前建立退出守卫，异常收尾先归还阻塞加载者的 read permit，再等待 future，且被捕获状态活到任务退出；正常路径仍保留阻塞 permit 验证取消/退役与输入身份映射。缺失 Exchange 摘要、缺少完整 Broadcast 描述和旧 incarnation 分别核对其拒绝性质及有效 Worker/回执状态。

全量入口与已看场景沿用[现有 IT 台账](it-fixture-reuse.json)，不另建审计 backlog。`review_state` 等原字段只表示夹具复用决策；`correctness_review` 单独记录按[IT 验收标准](#it-acceptance-standard)进行的源码符合性核对：`pending` 未看、`partial` 只看部分内部场景、`static_reviewed` 约定入口静态核对完成、`needs_recheck` 源码变化后待复核。发现问题、修复完成、独立审查和运行验证分别记录；已看不代表无问题，静态完成不代表运行通过。

每批先用源码注册核对全量库存，再比较记录中的命令、源码摘要及相关依赖；新增入口登记待核对，变化使原结论失效时标记待复核，退役入口保留明确处置依据。每个已看场景记录稳定 ID、函数/位置、基线、有效断言、确认缺口或待核实项，以及剩余范围；一个大入口只看了部分函数必须保持 `partial`。统计同时报告入口状态与去重后的场景覆盖，已有 UT 审查、夹具复用结论或相同 helper 不自动转为 IT 符合性完成。下一批从台账的剩余范围接续，不依赖聊天记忆。

### E2E 框架与报告

E2E 使用 pytest 注册和执行具名用例。可独立执行的输入用稳定 ID 参数化，共享状态的完整业务流程按一个用例记录。现有入口由 pytest 启动其原工作流，因此一个入口可先提供一个工作流级用例结果。CTest 保留原入口、资源约束和外层超时，runner 汇总 GoogleTest 和 pytest 的用例结果到同一个 HTML。

pytest 随本次报告保存 JUnit XML。执行期间保留选集与结果检查点。进程提前结束时，已完成用例保留结果，进行中的用例标记为中断失败，尚未开始的用例计为未执行。准备、断言或清理失败应保留对应阶段和原始日志。


#### 共享环境与 case 隔离

本地 `pg_iceberg_sql_ddl` 的共享与独立清单由 [iceberg_ddl_admission_cases.py](../../scripts/iceberg_ddl_admission_cases.py) 维护。共享 case 连续注册并共用本轮 pytest session 创建的 PG、Master、双 Worker 和 Metadata；按原行数与 Schema 按需准备种子，每个 case 使用独立 PG 会话和证据目录。可变表、角色、函数、operator 与临时对象通过正常产品接口回收，不直接修改 Catalog 内部记录。固定 PG 对象、权限、表头和种子文件字节保持不变；Catalog 只允许本 case 明确目标的新 operation 及其终态历史增长，已有历史不得被改写。回执须确认、DROP GC 须完成、读租约与查询须排空、服务存活且故障开关复位，随后才允许下一项复用。状态或清理检查失败则停止复用。单独选择任一共享 case 也自行准备所需种子，不依赖别项执行。完整入口保留全部具名 case、原超时、数据规模和串行限制；服务重启、崩溃及综合恢复流程在共享宿主关闭后独立执行。

本地入口也用模拟 WebHDFS 保存仓库对象。共享调度和宿主启动均按入口参数区分拓扑，只有单独指定 `--sql-ddl-only` 的受审用例可以进入本地统一宿主。显式指定模拟 HDFS 或真实 HDFS 的 DDL 用例继续使用原有分组与独立流程，[iceberg_shared_cases.py](../../scripts/iceberg_shared_cases.py) 维护其显式白名单。检查查询排空时，只扣除 Master 已确认归档成功、消费端已分离且无需清理的保留结果。所有拓扑、扩展路径及启动参数分别隔离，事务拒绝显式回滚。

Iceberg 分区静态/类型裁剪、多字段分区布局/拒绝/裁剪、分区键操作，以及 COW 准入、绑定、显式事务拒绝和零行写入的受审 case 也使用同一共享宿主。逐项清单与准备分组见 `SHARED_ICEBERG_READ_GROUPS`；本地/模拟 HDFS/真实 HDFS、扩展路径与完整启动参数仍分别隔离。本地类型裁剪的 62 项与分区键操作的 76 项各自连续选全且启动参数一致时，每组共用一个环境，分别调用原有的完整数据准备逻辑。两组不互用种子，只有分区键操作组派生 BIGINT 表并向 day_instants 追加一行。单选、部分选择及 HDFS 仍按原固定种子分组。建表、种子写入和原准备断言只执行一次，执行路径调用原 case 断言；每项新 PG 连接，分别检查 Master 查询、Worker 容量/身份及活动读取租约排空。日志断言仍从真实服务日志的本次偏移读取，逐 case 证据另存独立目录。 本地 `pg_iceberg_master_scan_typed_partitions` 将相同种子的多字段布局与裁剪 case 连续注册，避免在 `day_region` 与 `three_text` 之间往返启动；仍保留全部具名 case 及单项独立执行能力。

本地 Iceberg Join pruning 的 13 项只读 case 共享 PG、Metadata 及固定 `prune.events`/`prune.keys` 种子。宿主接收本次 pytest 连续选中的具名 case 清单，先逐项执行开启配置，再只重启一次 Master/双 Worker，逐项执行关闭配置；单独选择只执行该项，不附带未选中的用例。每项两种模式使用新 PG 会话，保留原结果、选中文件及真实 Worker 文件访问断言，每次执行前后均检查原完整 PG/Catalog/对象摘要基线并排空；两种模式证据分别保存在 case 下的 on/off 目录，最终具名 case 只有两者通过后才报告成功。每个具名 case 的开启/关闭阶段累计仍受原单项超时限制，宿主首次准备与一次配置切换计入首项，写出逐项预算记录；批量等待使用选中项预算总和，后续请求恢复单项等待预算，不放宽任何单项执行期限。开启阶段失败保留具体 case 的失败记录并使准备失败，不继续复用；切换配置时核对固定元信息头及新 Worker 身份、健康和排空。已正常停止并 wait 的旧进程留作最终清理记录，不再作为当前服务检查；异常退出不豁免。独立 DPP 及 HDFS 路径保持独立，不扩大复用范围。

普通 Iceberg 读取的共享路径与独立路径调用相同断言。EXPLAIN 准入使用空表。越界裁剪、命中读取、事务内写入拒绝、读取执行失败、Begin 回复丢失和 End 回复丢失六项使用一次真实追加后的固定种子。本地和模拟 HDFS 入口分别连续注册这六项，真实 HDFS 保留原注册顺序。宿主按注册顺序执行，遇到独立场景或配置变化就关闭。每项使用新连接，事务拒绝显式回滚，越界裁剪检查实际扫描文件数，读取故障核对原错误、事务状态及故障消费。每项结束后检查完整状态及租约排空，故障未消费、历史未终结或清理未知时退出宿主。普通真实 HDFS 允许 Metadata 的合法 I/O，禁止 Metadata WebHDFS 访问的断言仅适用于对应的 Master 原生读取配置。

[Range 自连接](../design/managed-tables.md)的正常准备、收尾回复丢失、取消和版本不匹配四项使用单独的 Join 策略和共享环境。关闭日志重启、实际写入、GC 和持有读取并推进快照的场景独立执行。旧版 Master 文件列表兼容检查使用独立的三次追加种子，核对实际三文件及兼容分支触发。各存储拓扑分别隔离，启动策略见[运行指南](runner.md#iceberg-read-fixtures)。

Iceberg 另有 16 个局部 DDL case（含三种拓扑共 48 执行项）复用固定种子：DROP 拒绝/锁、ADD COLUMN 读者/Portal、CREATE 权限及继承拒绝分别分组。原断言不变，只有种子准备执行一次；继承拒绝保留真实父表。每项关闭连接并排空后检查完整 PG 目录，角色授权按本夹具精确名称 DROP OWNED/DROP ROLE；事件触发器、FDW/server、约束/触发器、角色成员关系也纳入已有 PG 快照，不通过清空 Catalog 记录复位。准备、断言、清理或基线失败均退出宿主；组内单项不宣称减少启动次数。

[Iceberg 读取夹具](../../scripts/iceberg_read_environment.py)核对 PG 对象/映射、Catalog 全表逻辑记录和已登记对象内容摘要。 Catalog 快照对 SQLite TEXT 使用 UTF-8 surrogateescape 可逆解码，保留序列化请求中的非 UTF-8 字节；普通文本仍按原字符串合同参与检查，BLOB 保持 bytes。非读取状态仍逐字段比较，非法 UTF-8 字节的改变也必须拒绝复用，不使用替换字符、丢弃字节或跳过字段。 固定共享基线前等待种子写入产生的 `ice_rewrite_probes` 排空、`ice_schema_clients` 的 DDL 确认及 `ice_aborted_gc` 淘汰对象回收完成（共用最多 10 秒预算，仍受原入口期限约束），同时核对服务健康；未收敛就准备失败。准备结束依据为 Metadata 的 `finish_rewrite_probe` 消费、`acknowledge_schema_client` 确认及 `record_aborted_object_cleanup` 回执机制，进入 case 后仍保留完整状态不变检查。已释放 pin 可以被正常回收；已有终态读取事务及固定表身份对应的读取历史必须保持原记录，新增读取也须终结并指向固定元信息；零行写入仅允许新增相互匹配、已 committed、保持原表头的 unchanged-write/result 回执，DELETE 行数必须为零，已有回执不能被改写。零行执行若登记了空 Attempt，只允许与本次 unchanged-write 对应、文件数为零且未确认物理文件的 namespace/Attempt/inventory 记录；上传记录等其他表不豁免。对象摘要只读取已确认内容的文件及表头，不把负 bytes 的预留 namespace 当成文件；有同 catalog/path 且 done=1 的 `ice_aborted_gc` 完成回执时排除已回收的淘汰对象，所有记录仍保留在完整状态比较中，当前表头始终强制读取。缺少完成回执、跨 catalog 回执或普通文件缺失仍明确失败。其余持久状态变化、未释放读取、服务异常和故障开关未复位均停止共享；不通过删除 Catalog 历史来伪造复位。零行回执依据现有 `record_unchanged_write` / `finish_write` 合同，未改变产品提交机制。文件摘要检查属于 fixture 成本，不能当作查询纯执行耗时或直接宣称整体提速。

Resident 的核心查询、类型、参数、标量、Join、作用域、排序、集合操作、窗口、RANGE、COUNT、聚合、Grouping Sets、窗口值、ordered EXISTS 及只读 Portal helper 场景通过 [resident_shared_cases.py](../../scripts/resident_shared_cases.py) 准入，共享只读数据及服务，每个 case 使用新 PG 会话、新 DuckDB oracle cursor 与独立证据目录；会话参数、PREPARE 和计数断言不跨 case 继承。case 前后等待 Master 活动查询以及所有共享 Worker 的 running/queued 排空，服务异常或排空超时则退出共享组。CLI 重放的计划和结果按 case 分目录保存。完成断言和运行计划观察后，按查询 ID 释放 CLI 查询，等待基础与策略 Master/Worker 排空。原生排序中连续执行且策略相同的已审核用例可按[重放服务复用规则](runner.md#resident-policy-pool)保留策略服务，切换策略前先关闭旧服务。其余用例在结束时关闭自有策略服务。权限检查仅在[运行指南](runner.md)明确列出且有状态恢复检查时共享，取消检查、来源映射修改和未审核的分组别名仍独立运行。其他 resident 家族继续独立，不能仅凭 SQL 为 SELECT 就推定可复用；权限、来源目录改变、故障注入、取消和冷启动断言均须另查状态边界。Spark CLI 的既有 session 只读夹具保持原样。

Resident 的条件表达式/DECIMAL 聚合、ANY/ALL 量化子查询、GROUPS/EXCLUDE 窗口帧也复用同一共享会话宿主，原断言集中在 [只读场景 helper](../../scripts/pg_resident_read_cases.py)，独立路径调用同一 helper。三个家族保留原两 Worker 准备与注册等待，每项新会话重设 `search_path=business,pg_catalog,public` 和 `lemo.query_partitions=3`；未套用其他 native helper 的五分区配置。数据和 DuckDB 数据库准备一次，逐 case 新建 oracle cursor，前后排空并保留独立证据目录。

Resident 共享生命周期：初始 PG 客户端在进入 case 循环前关闭成功后，从总清理列表移除，避免总收尾再次关闭同一连接；case 连接仍各自关闭，其他清理错误仍使入口失败。历史窗口帧运行 `runs/test-runner/20261214T025310Z-fdc221e6` 的 64 项计算检查通过，但因这一重复关闭错误使最终入口失败；该失败记录不能作为完整验收成功。修复后的运行结果以对应专项报告为准。

原生序列生成器、LAG/LEAD、延迟 offset/default 求值、FIRST/LAST/NTH_VALUE、PERCENT_RANK/CUME_DIST 与表达式关联子查询的普通 case 也调用上述 helper 和共享宿主，权限变更 case 及其分组别名明确排除。生成器保留原单 Worker、五分区设置；其余这些家族保留两 Worker、三分区及原 search_path。表达式关联子查询复用未加载 lemo 扩展的 PostgreSQL oracle 服务，每项新建 oracle 连接并执行同一临时 `items` 表准备，独立保存 evidence；成功或失败都关闭该连接并恢复闭包引用，PREPARE、会话设置与临时对象不跨 case 继承。嵌套 DISTINCT slice、派生表/CTE slice demand、slice 组合审计、常量/参数 slice 和全局聚合 slice 的准入 case 复用同样的新 oracle 会话准备；审计场景保留原记录语义，不改成全部 SQL 必须成功。参数 slice 的 `cached_column_revoke` 创建角色并修改授权，明确保留独立。

额外的 Resident 普通查询、Describe、参数、Join USING、DISTINCT ON、排名、decimal、来源固定的前端边界、扩展描述符与 PG oracle 子查询也按逐 case 准入表共享。新增 ID 集中在 `SHARED_RESIDENT_READ_CASES`，未列出的别名和未来 case 不自动进入；断言集中在 [额外只读 helper](../../scripts/pg_resident_additional_read_cases.py)，独立路径调用同一段原断言。PG oracle 沿用新参考连接及临时表隔离；原三/五分区设置留在原归属位置，不统一覆盖。读取宿主不会复用修改授权、来源映射、公共对象定义或杀进程的场景。普通 window/relation/value 入口保留环境结束时的 peer Worker drain；case 连接关闭负责会话设置复位。独立完整工作流继续保留 Q96 参考结果及 extension/UDF 的闭包交接；backend 重连显式更新调用方连接引用。

Resident 专项读取也沿同一宿主接入：分布式生成/Limit/Order/TopN/聚合/子查询/集合/全局与分区窗口、优化器和统计选项、AQE Portal、惰性聚合需求、窗口初始化及日历参数场景，保留原开关组合、输入规模和运行计划断言。CLI 查询逐例观察并释放。仅[明确准入的策略服务](runner.md#resident-policy-pool)可在同一宿主内跨 case 复用，其余策略服务仍按 case 创建和清理。服务日志目录与 case 证据目录明确区分，避免拿到别项的日志或错查空目录。aggregate-demand 的环境停止动作由独立路径回调或共享环境总收尾负责，不在共享 case 内关闭 PG。生成器的已见 Stage 集合按 case 初始化，不依赖别的分支先赋值。

BYTEA、TIMESTAMP、UUID 映射准入的三个恢复检查也接入各自既有类型宿主，避免切断同组只读用例。保留原错误映射拒绝及恢复后读取断言，并逐项核对完整 PG 目录；TIMESTAMP 使用变更前 `format_type` 恢复，精确比较 OID、`atttypmod` 与类型声明，保护默认精度。BYTEA/UUID 恢复各自原映射类型；失败不继续复用，二进制协议/恢复专项仍按原独立清单执行。

`pg_resident_decimal_mapping` 的三项精度、标度及无约束 NUMERIC 映射检查复用既有 DECIMAL 宿主，保留原临时错误类型拒绝和恢复 `numeric(18,2)` 后与固定来源行袋比较的断言。DECIMAL 共享路径逐项新建会话并核对完整 PG 目录，类型 OID 与 `atttypmod` 同时保护精度/标度恢复；任何残留、断言或清理失败均停止复用，不改变产品映射合同。

`pg_native_subqueries_permissions` 的三项嵌套查询权限检查复用原子查询宿主，保持列授权下的 EXISTS 成功、未授权标量子查询拒绝、预备语句列权限撤销后返回 42501 的断言。每项新会话；原 finally 恢复角色、释放预备语句并删除夹具角色，随后子查询共享路径核对完整 PG 目录（含列 ACL 和角色），残留或失败会停止复用，其他未核查权限 case 不自动接入。

`pg_resident_temporal_admission` 的 TIME/TIMESTAMPTZ 两项精度准入检查也接入原时间类型共享组，避免切断其余五项。沿用精度 3 映射拒绝和恢复后读取原数据的断言；恢复时使用变更前 PG `format_type` 的原始声明，并精确核对 OID、`atttypmod` 和类型文本，区分默认精度与显式精度 6 的目录表示；时间类型共享路径逐项检查完整 PG 目录，现有 `atttypmod` 比较保护精度恢复。会话时区、DateStyle 仍随新连接和 oracle cursor 隔离，其他未核查映射场景保持原准入边界。

`pg_resident_integer_types_admission` 的六项整数映射准入检查复用现有整数类型宿主，保留临时错误映射的拒绝、恢复后的读取和 UBIGINT 最大值断言；每项以新连接执行，并前后核对完整 PG 目录基线。沿用列快照中的类型 OID 与 `atttypmod`，同时检查同一 NUMERIC OID 下精度/标度恢复；任何映射残留、断言或清理失败均停止复用。只改夹具准入及隔离观测，不改变产品映射规则。

`pg_extension_assessment_permissions` 的八项缓存 Generator 函数 ACL 检查复用现有 Resident 宿主，保持原新会话、PREPARE、角色切换和撤销后 EXECUTE 返回 42501 的断言。原 finally 恢复 PUBLIC 对两种 `generate_series` 签名的 EXECUTE、释放预备语句并删除临时角色；每项结束继续核对完整 PG 目录基线，函数快照同时保护 `pg_catalog.generate_series` 全部重载的定义与 ACL，未恢复的授权使复用失败。其他未经核查的权限 case 不因此自动接入。

Resident protocol 的六项 Schema owner 检查使用同一共享宿主，沿用原不存在角色错误、显式 owner、CURRENT_USER/CURRENT_ROLE/SESSION_USER 及 OID 保持断言。每项关闭会话后仅撤销 `lemo_reader` 在 `business` 上的夹具 USAGE 授权并删除该临时角色，再检查完整 PG 目录基线；不使用 DROP OWNED 或 CASCADE 隐藏残留。认证配置修改及其余权限撤销用例保持独立。

GUC 五项复用原单 Worker 的早期会话夹具，不为了接入宿主继续执行后面的来源绑定。事务链的两个 oracle case 使用独立配置身份，只给这两个 case 准备同一 PG oracle 服务，逐项新参考连接并重做原参考断言；其他生命周期场景不附带该服务。普通局部 view/schema/procedure、扩展 handler 与来源 DDL 复位场景使用原清理断言，前后核对 [PG 目录基线](../../scripts/resident_fixture_state.py)；ACL 通过 PostgreSQL 默认权限及 JSON 元素排序比较语义，角色、对象身份、定义及映射不能跨 case 改变。SQL UDF 每项仍准备并检验原定义，关闭 case 连接后仅删除明确列出的夹具函数/sequence，再核对基线；不重写公共对象、绕过依赖或用 CASCADE 隐藏污染。失败或清理/基线未知时停止共享，未准入的 ACL、取消、进程故障、冷启动及动态 probe 编译场景继续独立。

Resident Catalog 的 13 项具名准入按初始、推进快照、改名、非法文本、超宽行五种种子隔离，新增 9 项调用与独立路径相同的 [RPC/映射/结果断言](../../scripts/pg_catalog_extra_cases.py)。每项新 PG 连接，保留原批次配置和错误、重放、取消断言；关闭后核对 PG 目录、代理故障消费、双 Catalog 逻辑记录、源文件摘要、服务及查询/Worker 排空。映射改名和 source 选项由原 finally 恢复；快照/schema 推进及删除重绑本身继续独立。

基础整数、时间、时间戳、BLOB 与 UUID 的普通类型 case 使用相同只读 helper；来源映射修改和单独注册的协议专项继续独立。Resident 会话组准入原 77 项 `check_session_behavior` 检查，以及逐项列出的 270 项协议、事务、参数、Explain 和 cursor 检查；每项新连接，DuckDB 固定视图只准备一次，逐项新建 cursor。生命周期 helper 区分服务真实目录与 case 证据目录，Explain 无派发检查仍读取真实 Master 日志；对象/授权修改、动态 probe 编译、取消和进程故障继续独立。

Console 9 项观察/编译/拒绝检查复用服务，外部 PG 执行关闭连接后沿用 Iceberg 终态读取历史校验，固定对象和非读取 Catalog 状态不变；每项开始记录当前已确认读取历史，原八项仍要求自身不新增读取事务。等待读取事务终结、pin 释放及 Master/Worker 排空后检查 manifest 与对象摘要。Web 查询历史、结果保留/下载租约等其余专项继续独立。

Spark INSERT 的 23 项准入拒绝及 8 项成功写入通过 [共享 writer 适配器](../../scripts/spark_sql_shared_writer.py) 使用原 pytest 资源生成器。拒绝与成功为不同环境配置，切换先关闭；只准备本次选中的成功 case。成功项各有独立命名空间、四张目标表及同输入的来源别名，每次 CLI 用正式 `USE` 切换后执行未改写的原 SQL/断言。该 case 的授权来源/写目标只包含本命名空间；重复选择同一成功 case 时重建环境，不沿用已写数据。

成功写入前后排空 Master、双 Worker 和 Iceberg 读取持有，并核对成员身份；[持久状态检查](../../scripts/spark_sql_write_state.py)保持既有提交历史和 warehouse 字节不变，只允许当前四张表推进，以及归属它们且已 committed 的新 operation 增加回执和文件。`ice_rewrite_probes` 与 `ice_data_rewrite_checks` 按 `SqliteStore::record` 的提交合同同步指向本表新 head，其他 case 的记录保持不变。终态读取回执允许自然累积，归一化前必须确认没有 active transaction 或 live pin。跨 case 表头、未决写入、未知表变动及不属于当前表目录的新文件均停止共享；固定源文件另核对摘要。记录不删除，其他成功 case 的状态不能被清空复位。schema/所有权依据 `modules/catalog/metastore/src/iceberg/sqlite_store.cpp`，夹具使用受管 Iceberg，不再创建旧自有内表。共享过程保留原 timeout、两 Worker、故障强度与单项报告；call 失败后关闭当前环境，清理未知阻止替代启动。运行结果以实际 runner 报告为准，不声明性能收益。

当前继续独立的边界包括：

| 场景 | 隔离依据 |
|---|---|
| Resident 权限变更、取消、未准入生命周期、故障恢复及冷启动检查 | 会改变角色/ACL、服务或查询生命周期，不能只用新连接恢复基线 |
| 其他尚无受审逐 case 复位入口的 Resident 专项 | 维护跨语句状态；目前不进入共享准入，不把尚未适配等同于永久不能共享 |
| Iceberg 正向 DDL/DML、未准入继承/权限/锁、并发、快照与故障恢复 | 会改变 PG 对象、Catalog/operation、文件或服务状态；当前共享基线要求这些状态不变 |
| Internal 写入、resident catalog 的其余场景、external catalog 与未准入 console 专项 | 含提交/快照推进、目录或持久回执、响应丢失、Web 会话/保留策略等状态；没有覆盖这些状态的共享复位合同，继续原独立入口 |

上述新增路径仅完成静态核查，未编译、运行或证明性能收益。这些是当前准入边界，不是“三层之外”的新测试类别，也不改变 UT/IT/E2E 分类。未准入路径保留原准备和断言；后续扩大须核对实际 case，而非仅按入口名称归类。

环境按完整启动命令区分，只在本轮夹具中复用，不接管其他任务或历史运行的服务。根据实际收集的下一项判断最后一次使用，在该 case 的预算内关闭环境；进入独立场景或不同配置前也确认旧环境已关闭，避免额外占用未计账的服务资源。case 失败后退出该环境；只有原夹具确认清理完成才能重新创建，清理未知时阻止后续复用或替代启动，并保留现场。pytest session 结束负责兜底关闭；关闭失败仍作为失败报告。每项保留原 case ID、断言及单一超时预算，启动和执行不能各获得一份完整超时。

`LEMO_E2E_SHARED_ENVIRONMENTS=0` 可显式选择原独立环境路径，用于同制品、同参数的对照。共享路径的启动和关闭记录于 pytest 证据目录内的 `e2e-shared-*/environment.json`，工作进程输出保存为同目录 `worker.log`。Iceberg、共享 resident 和 Catalog 场景目录的 `timing.json` 记录准备、服务启动、PG 初始化与 bootstrap、来源绑定、执行及清理区间；共享 case 的准备、断言和清理分项另存 Iceberg 的 `shared-cases/<case>.json` 或 resident 的 `shared-cases/<case>/timing.json`。报告通过 case properties 链接这些记录。首次 case 的 pytest 墙钟包含环境获取成本，共享组启动时间和逐 case 时间存在包含关系，不直接相加。子脚本阶段计时不含 Python 启动和夹具创建前的模块导入。夹具内的按需导入计入对应阶段，见 [Iceberg 夹具计时](runner.md#iceberg-read-fixtures)。源码接入不等于实际收益已经验证。

### 断言所有权与夹具原则

同一契约的主要变体放在能够充分观察它的最低层，跨层测试保留独有的交接证据。UT 不替代真实交接，IT 不替代正式入口，E2E 也不要求重复底层全部组合。例如聚合的分布证明和非法输入归 UT，跨分区状态传递与最终行袋归 IT，PG 类型/参数到分布式结果的代表场景归 E2E。

每个具名场景应能说明保护哪项承诺、经过哪些生产接口、主要断言及失败边界。语义测试不能只用非空、行数或进程退出码代替完整结果；探活检查可以只验可达性，但不据此声明语义正确。结构断言只保护必要合同，不固定无关 Stage 数量或某个合法优化策略。

#### UT 评审指引

C++ UT 的基本框架是 GoogleTest。新增和迁移的入口为可独立判定的行为注册具名用例。单项用例用 `TEST` 或 `TEST_F`，参数矩阵用 `TEST_P`，已有具名场景表可用 `RegisterTest`。按现有模块注册 CTest 入口，并用 `lemo_use_googletest` 启用逐用例结果。迁移时保留断言、夹具隔离、进程边界和资源预算。依赖进程初始状态的用例继续使用独立入口。同一可执行文件由多个入口调用时，每个入口单独记录 XML。现有非 C++ 测试沿用其语言框架。报告统计及入口见 [runner 指南](runner.md)。

`sql_conf_scope_unhosted` 独立运行 `SqlConfScope.TaskContracts`，保护进程尚未安装 SQLConf runtime 时的拒绝行为；`sql_conf_scope` 默认运行其余具名 case。可执行夹具在安装任何 runtime 前固定模块的未知测试默认值；需要 runtime 的 case 自行建立前提。两个入口均沿用 30 秒超时和原资源类别，不能将初始无 host 场景与会安装 host 的场景合并到同一次进程执行。

评审新增或修改的 UT 时，先定位生产调用方依赖的模块契约，再检查用例能否发现该契约被破坏。一个注册入口可以包含同一模块的多个具名场景。固定会影响判定的输入、时钟或事件顺序，确保失败信息能定位到场景和违反的预期。预期值由契约、手写结果或独立参考给出，避免用被测实现生成自己的预期。

| 契约 | 评审要点 | 现有示例 |
|---|---|---|
| 状态与错误 | 选择能改变状态转换的输入。重复、过期身份或非法转换涉及副作用时，同时检查返回结果和受保护状态。 | `dataset` 核对选中身份，并检查重复注册时 epoch 保持不变。见 [dataset_test.cpp](../../modules/query/runtime/master/tests/dataset_test.cpp)。 |
| 协议与数据 | 检查生产消费者依赖的字段语义和边界。兼容性属于契约时，按承诺范围检查缺省字段、拒绝行为或稳定表示。 | `result_batch` 检查 NULL/空值/二进制字节、维度、消息预算及 descriptor 身份。见 [result_batch_test.cpp](../../modules/cluster/protocol/tests/result_batch_test.cpp)。 |
| 优化器改写 | 同时覆盖合法改写和能区分适用条件的反例。结构断言固定规则承诺的改写及下游依赖的属性。涉及 NULL、短路或求值错误等语义风险时，用小输入验证可观察行为。 | `catalyst_eliminate_limits` 区分全局与分区行数上界；`catalyst_constant_propagation` 用含 NULL 的输入检查过滤语义。见 [eliminate_limits_test.cpp](../../modules/query/catalyst/tests/eliminate_limits_test.cpp) 和 [constant_propagation_test.cpp](../../modules/query/catalyst/tests/constant_propagation_test.cpp)。 |

模块直接依赖 DuckDB 时，可用真实内核检查模块语义。验证优化、Task 编译与执行之间的生产交接时，按 IT 归类。选择断言和反例时以本次变化影响的契约为准，沿用现有测试框架和断言方式。

#### 夹具与测试取舍

夹具只准备场景需要的数据和服务，拥有独立目录、端口、进程及清理责任。故障钩子只能控制被验收的故障边界，不另写执行算法或输出选择权威。兼容场景可共享不可变输入或批量摊薄启动，但需保留状态隔离、具名结果、单场景执行及异常清理；权限、连接、快照和恢复场景不因共享夹具失去前提。当前准入范围及独立场景边界见[共享环境与 case 隔离](#共享环境与-case-隔离)。

删除测试的依据是产品行为已退役，或有效断言已由相同前提、边界和判错能力的场景承接。相似 SQL、共用 helper、耗时较长或另一层已通过都不是充分依据；不为保留无生产消费者的测试维持第二套实现。性能与资源治理保留真实故障条件和断言，先消除重复准备与计算。

### 现有入口如何承接

现有入口已按实际跨越的生产边界归类；完整名单由 `cmake/TestLabels.cmake` 维护。混合入口按其真实交接归 IT，或按正式产品链路归 E2E，不因其中含值断言而归 UT。混合入口内部按行为逐步拆开；已经拆分的入口与断言归属见下表和夹具职责节，聚合语义、GROUPING、多参数计数兼容、分布式聚合执行，以及窗口/RANGE、标量计算/参数绑定/公开类型、外连接/计算键/多关系 Join、INTERSECT/EXCEPT、排序/截取、查询 Portal/取消、窗口值函数已各有独立 PG 入口；resident 语义入口的逐项归属见[入口说明](runner.md#resident-专项的夹具与公共检查)。

| 目标责任 | 当前入口示例 | 使用与迁移边界 |
|---|---|---|
| 模块契约 | `native_physical_contract`、`native_query_contract`、`dataset`、`stage_statistics`、`catalog`、`catalog_gc`、`executor`、`native_plan`、`console_diagnostics` / `console_ui`、`worker_task_runtime`、`worker_resource_configuration`、`scheduler_offers` | 识别实际模块边界；codec 往返不证明跨进程兼容，状态机不证明真实故障恢复 |
| 规划与局部/分布式执行交接 | `native_rdd_execution`、`native_aqe_rdd_execution`、`native_batch_execution`、`master_task_handoff`、`typed_execution`、`worker_execution`、`worker_input_binding`、`worker_output_contract`、`worker_shuffle_contract`、`partitioned_output_types` | 直接计划夹具验对应交接；不声称覆盖 PG 解析绑定。Immediate/Buffered Writer 各有责任，不因 helper 相同删除 |
| 网络、调度与生命周期交接 | `native_fragment_network`、`network_cluster`、`network_concurrent_recovery`、`scheduler_retry`、`cluster_service`、`master_control`、`cluster_registry`、`task_protocol` | 故障须达到实际运行边界；手工计划不算 SQL E2E，回复丢失不等于 master 重启恢复 |
| 正式入口产品行为 | `pg_resident`、`pg_resident_windows`、`pg_resident_relations`、`pg_resident_values`、`pg_resident_aqe`、`pg_resident_protocol`、`pg_native_query` / `pg_native_query_*`、`pg_native_lifecycle`、`pg_iceberg`、`pg_resident_catalog`、`console_resident` | 依据实际场景确认贯通路径；专项执行不等于 resident 全部通过，Console 测试不替代查询语义 |
| 存储/表格式互操作 | `pg_external_iceberg_s3`、`pg_external_iceberg_hdfs`、`pg_hdfs_iceberg`、`external_catalog`、独立 `iceberg_store` / `metadata_runtime` | 标明真实服务、模拟服务或本机 oracle 及使用的生产链路；原生提交确认与普通文件读写分别验收 |
| 环境专项 | `membership_remote`、`scheduler_remote`、`tpcds_remote`、`s3_cancel_remote`，以及 [`pg_resident_tpcds_local`](runner.md#本地-tpc-ds-功能观测) | 显式选择并报告拓扑、规模、配置和逐项产品结果；观测完成不等于业务全部通过 |

`task_protocol` 是混合 IT 入口：除本地 codec/协议合同外，现有场景会启动真实 gRPC peer，经 `NetworkClient` / `NetworkSchedulerBackend` 提交，并调用 Worker `execute_task` 验证结果。保留原具名场景与资源类别；外层超时按 IT 统一规则设为 300 秒，覆盖原注册中的 30 秒局部声明。该入口内的直接协议 case 尚未单独登记为 UT；本次仅修正分层，不代表已经完成 IT 语义核对。

`catalyst_replace_cte_repartition` 是混合 IT 入口：除直接逻辑重写合同外，还经真实 Optimizer、BasicOperators Planner、native preparation 和 exchange reuse 验证 CTE 定义到物理生产者共享、身份冲突拒绝及后续调用隔离。它覆盖进程内规划交接，不证明 Task 数据执行或跨进程派发。原具名 case 与资源类别保留；外层按 IT 统一规则设为 300 秒，覆盖原注册中的 60 秒声明。直接逻辑合同尚未单独登记为 UT，内部 IT 语义核对留待后续。

`native_limit_rdd`、`native_zero_column_rdd`、`native_sort_rdd`、`native_collect_tail_rdd`、`spark_native_scan`、`native_window_rdd` 和 `spark_native_rdd` 按实际交接归 IT：场景从实际 RDD/Scan 编译并封存 Task，由 `restore_native_task` / `restore_native_task_plan` 恢复，再通过 DuckDB Query、`NativeQueryStream` 或真实 RDD iterator 执行并检查结果。这是进程内编译与执行交接，不证明跨进程派发。原具名用例、数据、故障与资源类别保留；外层超时按 IT 统一规则设为 300 秒，覆盖各入口的局部声明。分层调整不表示已完成其 IT 内部语义核对。

`native_read_session` 和 `spark_query_execution_native` 按真实规划到 Task 执行的交接归 IT：实际 Session / QueryExecution 经过分析、优化、物理准备与 RDD 导出，由 TaskContext 中的 iterator 消费 Parquet 数据并检查完整行袋、NULL 与重复。`spark_data_source_v2_scan` 是混合 IT：包含 V2 scan lowering 到实际 strategy、native preparation 的规划交接，connector 本身使用受控替身；它不证明真实数据读取。三者均不证明跨进程派发。原用例与资源类别保留，外层按 IT 统一规则设为 300 秒；直接组件合同尚未另拆 UT，IT 内部完整语义核对留待后续。

`native_analyzer_read`、`native_analyzer_intersect` 和 `native_analyzer_settings` 是混合 IT 入口：它们将实际 native analyzer settings、类型兼容及读资格回调接入原始 Analyzer 和 CheckAnalysis，核对前后资格检查、分析标记、生成器绑定或集合操作的接收。catalog 与 view lookup 使用窄替身，Task 数据执行和跨进程派发不在这些场景范围内。原具名用例和资源类别保留，外层按 IT 统一规则设为 300 秒；其中直接 validator / factory / 生命周期合同尚未另拆 UT，IT 内部完整语义核对留待后续。

`native_optimizer_read`、`native_cte_read` 和 `native_optimizer_subquery_boundary` 按实际规划交接归混合 IT：默认入口包含真实 SparkOptimizer 到七策略 SparkPlanner 的 ShuffleExchange 规划；CTE 与子查询入口将 native settings 的验证回调和 fixed source 接入实际优化器，检查 CTE lowering、递归优化及临时边界消费。它们不证明 Task 执行或跨进程派发。原具名用例和资源类别保留，外层按 IT 统一规则设为 300 秒；IT 内部完整语义核对留待后续。`native_optimizer_semi_anti_settings`、`native_optimizer_diagnostics` 和 `native_optimizer_scan_description` 仍直接验证配置装配、资格诊断和扫描描述合同，保留 UT 归属。

`native_fixed_scan_contract` 和 `native_fixed_scan_runtime_pruning` 是混合 IT 入口：前者验证 `RewriteUpdateTable` 和 `GroupBasedRowLevelOperationScanPlanning` 产生固定扫描且未构造 connector 写入。另用替身直接验证 `new_write_builder` 在扫描配置前拒绝请求、配置后收到同一扫描对象。后者将完成的 IN 键经 `BatchScanExec` 翻译为 connector predicate，调用实际 fixed scan 的复制、过滤及分区重规划，并核对所选文件与 sibling 隔离。它们不证明 Task 数据执行或写入提交。原具名用例和资源类别保留，外层按 IT 统一规则设为 300 秒；直接模块合同尚未另拆 UT，分层调整不表示已完成 IT 内部语义核对。

`command_result`、`spark_command_exec` 和 `spark_sql_execution` 是混合 IT 入口：前两者使用真实 native backend 将完成的命令结果交给 RDD / Task iterator 消费；后者通过实际 QueryExecution、BasicOperators、ExecutedCommandExec 与 CommandResultExec 检查 eager command、缓存及失败后的执行作用域。它们覆盖进程内交接，不证明跨进程派发。原用例与资源类别保留，外层按 IT 统一规则设为 300 秒；混合入口内的直接模块合同尚未拆为独立 UT，分层调整不表示已完成其 IT 内部语义核对。

`native_boundary_input` 是混合 IT 入口：除直接输入映射校验外，还将真实局部聚合状态经 `NativeBoundaryEncoder` / `NativeBoundaryDecoder` 交给新连接中的输入服务，恢复 Task 并执行 combine/finalize，与直接 SQL 结果比较。它覆盖进程内生产与消费交接，不证明跨进程传输；原用例、数据与资源类别保留，外层按 IT 统一规则设为 300 秒。分层调整不表示已完成 IT 内部语义核对。

`native_range_rdd` 按真实 RDD 到 Task 执行交接归 IT：场景在规划 owner 上编译并封存 Range 计算，经导出的 RDD iterator 在 TaskContext 中恢复和执行，检查固定值、顺序及重试结果。输入由原生 Range 生成，不需要外部文件或集群。原具名用例、数据与资源类别保留，外层按 IT 统一规则设为 300 秒；本次仅核实分层边界，内部 IT 场景尚未逐项核对。

`native_local_table_rdd` 同样归 IT：它编译并封存 LocalRelation 数据，经真实 LocalRDD iterator 在 TaskContext 中恢复和执行，消费结果检查 NULL、重复行和分区切片；另有源连接结束后在新 DuckDB 实例恢复并执行的场景。内联数据不需要外部文件服务，但仍覆盖规划到执行交接。原用例、数据与资源类别保留，外层按 IT 统一规则设为 300 秒；内部 IT 语义核对留待后续。

`native_shuffled_rdd` 继续归 UT：它检查 Gather/Hash 的依赖、分区、身份、输出布局及生命周期，且显式断言缺少 Shuffle I/O 时拒绝直接计算；生成元数据夹具的本机文件和真实 DuckDB 不将其变为数据执行交接测试。

### 运行集合与证据边界

运行集合是受影响行为的组合，不是必须逐层爬升的套餐：

| 场合 | 选择原则 | 可声明的证据 |
|---|---|---|
| 局部开发 | 受影响契约的 UT，加实际改变的 IT/E2E；已有等价证据按第 1 节复用 | 精确入口/场景及其行为范围 |
| 跨模块或正式入口验收 | 改变的交接、代表产品路径及相关失败边界的并集 | 已观察到的交接和用户行为，不外推无关专项 |
| 影响无法限定的完整回归 | 无名称过滤的默认 `all`，核对主工程、独立 metadata、辅助项的完整注册 | 默认环境集合，不含需按名选择的本地、远程专项及手动 case |
| 多机、容量、性能与外部环境验收 | 显式选择专项并满足其环境、负载与结果门槛 | 所测配置与规模；不替代默认功能回归 |

按行为层选择 `--suite ut`、`--suite it` 或 `--suite e2e`，工程检查用 `--suite check`。`--suite tooling` 是保留的跨层工程工具选择范围。旧 core、integration、system 标签及 system suite 已撤销。

`--tests` 按精确名称过滤，任一名称超出所选范围即失败。省略 `--suite` 时默认使用 `all`，可以同时选择不同层的入口。判断覆盖范围时，结合 `selection`、`case`、实际结果和环境核对，单凭 `suite: all` 或退出码无法判定全仓或全部 SQL 通过。命令与报告字段见[统一入口说明](runner.md)。

层级、工程保障与资源分类已接入注册和统一入口；覆盖补齐、耗时优化及混合入口内部拆分后续逐步处理。测试清理和新增须取得与改动对应的运行证据，分类完成不构成所有产品承诺已有完整覆盖的声明。

## 当前回归证据与待恢复入口

历史记录中的产品名称、引擎字段和路径标签已统一为 Lemo；提交、计时、状态与原始摘要保持原证据含义。归一后的路径标签不表示原部署目录已改名；需要原始拼写和字节时查相应历史 Git 版本。名称整理不构成新制品的运行验证。

### UT 覆盖盘点


#### 项目主要类核查范围

本次按八模块的生产职责核对主要类。承担独立状态、资源、规划决策、协议适配或提交责任的类进入逐类清单；同一家族的表达式、计划值和纯字段载体通过其行为所有者核对。下表为初始范围，核对生产调用链后继续补充。候选测试只用于定位，尚不能证明该类的全部契约已有 UT。此前局部测试增量不作为项目级完成证据。

| 模块 | 初始主要类或生产责任 | 入选依据 | 候选测试或证据位置 | 本次状态 |
|---|---|---|---|---|
| foundation | CancellationSource、CancellationContext、CancellationEvent | 取消传播、订阅生命周期和等待唤醒 | worker 的 input_budget_test.cpp | 已补五个直接 UT，已通过本次选定验证 |
| foundation | PlanningOwnerExecutor | 规划线程所有权、串行执行、异常与关闭 | planning_owner_executor_test.cpp | 已核对并补 nested_failure，已通过本次选定验证 |
| foundation | RpcClient、NetworkServer | 通信、请求取消及传输资源生命周期 | transport/tests/rpc_test.cpp 及服务测试 | 已区分并补七个直接 UT，已通过本次选定验证 |
| storage | LocalFileIO、DuckDBFileIO、S3FileIO、HdfsFileIO | 元数据和对象读写、路径及错误边界 | file_io_contract_fixture.cpp 与存储专项 | 选定契约已核对，补测和沿用入口见下文；已通过本次选定验证 |
| catalog | CatalogStore | 写入意图、提交、引用和持久状态 | catalog_test.cpp、catalog_gc_test.cpp | 选定契约已核对，直接 UT 与真实交接证据见下文 |
| frontend | PG adapter 的 owned query 适配责任 | 字段身份、类型、作用域和错误边界 | pg_adapter_test.cpp | 已核对 ABI 断言并补三个边界 UT，已通过本次选定验证 |
| frontend | PG gateway Session 与 Portal 生命周期责任 | 会话、请求取消和结果消费 | pg_gateway.cpp、PG 生命周期夹具 | 已补两个 Session 准入 UT；Portal 消费/取消沿用正式链路证据 |
| engine | DuckDBExecutor、ParquetResultStream | 局部执行、错误传播、取消及有界结果读取 | executor_test.cpp、result_stream_test.cpp | 已核对选定契约并补三个生命周期 case，已通过本次选定验证 |
| query | Analyzer、Optimizer、SparkOptimizer、AQEOptimizer、RuleExecutor | 分析、规则驱动、配置作用域与规划收敛 | analyzer_lifecycle、optimizer_framework、spark_optimizer、aqe_optimizer 测试 | 选定契约已核对，补测和沿用入口见下文；已通过本次选定验证 |
| query | NetworkCoordinator、SqlExecutionDomain | 查询所有权、执行域和关闭 | master 测试及 coordinator.hpp | 已核对选定契约，直接 UT 与真实交接证据见下文 |
| query | DAGScheduler、TaskSchedulerImpl、TaskSchedulerQuery、TaskSetManager | 依赖、派发、Attempt、结果与重试推进 | scheduler_test.cpp、scheduler_event_contracts.cpp 及聚焦 probe | 选定契约已核对，补测和沿用入口见下文；已通过本次选定验证 |
| query | OutputTracker、ShuffleManager、ShuffleBlockResolver | 选中输出、Exchange 布局和合法块解析 | dataset_test.cpp | 已核对选中身份、失效和布局；已通过本次选定验证 |
| cluster | ClusterRegistry | 注册、租约和容量唯一权威 | registry_test.cpp、registry_identity_test.cpp | 已区分真实交接并补三个直接 UT，已通过本次选定验证 |
| cluster | TaskRuntime、ResourceConfiguration、MemoryAdmission | 本地准入、配置生效和执行回执 | task_runtime、resource_configuration、memory_budget 测试 | 三类分别补五/四/三个直接 UT；已通过本次选定验证 |
| cluster | ArtifactLifecycle、ResultStore、DiskCachePartitions、ShuffleBlockStore | 普通产物、结果租约、缓存和额度释放 | artifact_lifecycle、result_store、disk_cache、memory_budget 测试 | 选定契约已核对，直接 UT 与真实交接证据见下文 |
| application | ParameterSpellings 及角色启动关闭的组装责任 | 参数冲突与生命周期依赖接线 | cluster.cpp、test_lemo_identity.py | 已核对 CLI 证据，私有头文件提取已授权并补四例，已通过本次选定验证 |

新增基础取消专项位于 [cancellation_test.cpp](../../modules/foundation/common/tests/cancellation_test.cpp)，直接调用生产 common 接口，外部依赖仅为标准库。五个具名入口分别为 `cancellation_callback_failure`、`cancellation_copied_context`、`cancellation_revoke_all`、`cancellation_check_exception`、`cancellation_expired_wait`，保护回调异常隔离、源对象退出后的上下文状态、多源订阅撤销、同步检查异常身份和到期等待恢复锁。已完成源码与注册修改，已纳入本次统一验证；现有 input_budget 中的取消/预算交接继续保留。本次新增一个测试文件、五个具名 case，涉及 CancellationSource、CancellationContext、CancellationEvent 三个生产类。

LocalFileIO 的路径合同已对照生产 `local_path/canonical_uri/scan_location`。新增 [local_file_io_test.cpp](../../modules/storage/files/tests/local_file_io_test.cpp) 直接使用生产实现，五个具名 UT 为 `local_file_io_empty`、`local_file_io_embedded_nul`、`local_file_io_remote`、`local_file_io_non_normalized` 和 `local_file_io_identity`。分别检查空 URI、内嵌 NUL、远程 scheme、非规范路径以及含空格/引号的 file URI 身份；拒绝用例核对具体错误和两个公开消费者。原 file_io_contracts 保留元数据内容及 8 MiB 阈值。新增文件和注册已纳入本次统一验证。


S3FileIO 已核对 `canonical_uri/scan_location/read_metadata` 的 URI 准入调用链。新增 [s3_file_io_test.cpp](../../modules/storage/files/tests/s3_file_io_test.cpp)，具名入口为 `s3_file_io_identity`、`s3_file_io_missing_object`、`s3_file_io_unsafe_selector` 和 `s3_file_io_invalid_bucket`。合法 URI 检查身份与扫描位置原样保持；非法 URI 分别经过三个公开接口并核对具体拒绝，确保元数据读取在创建执行环境和访问存储前失败。正常网络读取、认证及返回对象大小仍需对应服务交接证据。本次新增一个文件、四个具名 UT，已纳入本次统一验证。

DuckDBFileIO 是要求派生 provider 实现 `configure` 的抽象能力接口；适配分派位于 `file_io_binding.cpp`。HdfsFileIO 构造会创建已配置 backend，已读 namespace 和 stop 围栏实现，直接 UT 见后文 HdfsFileIO 三例；真实服务交接由专项承接。

CatalogStore 的写入意图直接 UT 新增 [write_intent_test.cpp](../../modules/catalog/metastore/tests/write_intent_test.cpp)，仅链接生产 Catalog 与 SQLite。三个入口为 `catalog_write_abort_restart`、`catalog_write_reservation_rollback` 和 `catalog_write_payload_conflict`。分别验证 abort-before-begin 经对象重建仍禁止提交、批量预留在后项冲突时回滚已插入前项且允许另一所有者随后预留、begin/abort 的载荷冲突经重建后保持原 Prepared 意图。状态预期来自 CatalogStore 接口合同和 SQLite 事务所有权；批量反例使用排序后先成功再冲突的两个键，避免仅命中第一项拒绝。三个 case 已注册，已纳入本次统一验证。原 catalog/catalog_gc 中的引用、收据迁移和并发提交断言继续保留。

ParquetResultStream 新增 [result_stream_lifecycle_test.cpp](../../modules/engine/executor/tests/result_stream_lifecycle_test.cpp)，三个具名 UT 为 `result_stream_empty_eof`、`result_stream_stop_after_eof` 和 `result_stream_schema_name`。使用模块直接依赖的真实 DuckDB 创建空 Parquet，检查即时/延迟启动的重复 EOF、EOF 后永久取消及共享实例连接隔离、空结果仍校验列名且失败不损坏独立读者。已纳入本次统一验证。DuckDBExecutor 已核对现有 executor_test.cpp 的非法资源、OOM 后可用、Prepare/Fetch 错误分类、消费者取消、计算取消、回调错误后可用和永久停止断言；其 HTTP/共享实例专项的验证范围继续按原入口记录。

TaskRuntime 的准入前置围栏新增 [task_admission_test.cpp](../../modules/cluster/worker/tests/task_admission_test.cpp)。五个具名 UT 分别是 `task_admission_stopping`、`task_admission_registration_pending`、`task_admission_reconciling`、`task_admission_stale_registration` 和 `task_admission_context_failure`。直接调用生产 TaskRuntime，检查拒绝类型及原因、上下文调用次数、空回执/队列/容量账本和零执行数，随后恢复合法输入重试，确认拒绝未占用容量或污染同一身份。测试内无线程、网络、文件删除或执行算法替身。已纳入本次统一验证。

MemoryAdmission 新增 [memory_admission_test.cpp](../../modules/cluster/worker/tests/memory_admission_test.cpp)，三个具名 UT 为 `memory_admission_unknown_rss_recovery`、`memory_admission_headroom_overflow`、`memory_admission_tiny_limit`。直接使用生产准入类，无真实 RSS 或进程环境依赖。检查未知 RSS 后在低水位上方一字节仍暂停、超大 prospective bytes 拒绝后合法申请仍可进入、resident 极值拒绝及恢复、一字节限额下阈值取整不导致永久暂停。现有 memory_budget 继续承接 cgroup 解析、实际 RSS 和执行/输出内存交接。本次源码和注册完成，已纳入本次统一验证。

ResourceConfiguration 的现有白盒夹具已核对 drain、Master 确认、配置回滚、恢复失败拒绝准入、持久化失败和 pending 状态重建。新增 [resource_rejection_test.cpp](../../modules/cluster/worker/tests/resource_rejection_test.cpp) 四个具名 UT，入口前缀为 `resource_rejection_`，后缀为 `invalid_id`、`oversized_id`、`stale_revision` 和 `invalid_budget`。以真实临时配置文件对照更新前后字节，检查配置、目标、版本、请求身份和 state 保持一致，配置应用钩子未调用且无新请求收据。仅调用前置拒绝路径；成功更新和异步 drain 继续由已接入的 worker_resource_configuration 承接。源码与注册已修改，已纳入本次统一验证。

DAGScheduler 已定位 control_test.cpp 的输出安装异常围栏、scheduler_event_contracts.cpp 的事件推进及 fetch_failure_recovery_contracts.cpp 的失效恢复交接。新增 [dag_installation_test.cpp](../../modules/query/runtime/master/tests/dag_installation_test.cpp) 的 `dag_installation_duplicate_stage` 与 `dag_installation_abort_fence`，直接调用生产 DAG 和输出所有者，不启动调度线程或 Worker。验证重复 Stage 不执行输出安装且后续合法安装可用；重复 abort 后拒绝新安装。固定原生片段仅提供合法计划，不执行源文件。源码与注册完成，已纳入本次统一验证。

ClusterRegistry 新增 [registry_identity_test.cpp](../../modules/cluster/membership/tests/registry_identity_test.cpp) 三个具名 UT：`registry_identity_retry`、`registry_identity_endpoint_conflict`、`registry_identity_identity_conflict`。InventoryReader 提供受控生产 inventory；不启动 Worker 或远端服务。核对同身份 ACK 重试保留注册 token 且不重复核验、同 endpoint 的异主和同主的异 endpoint 在核验前拒绝，并保持原成员数量、位置及占用账本。Registry 自有维护线程按生产析构排空。原 registry_test.cpp 仍承接真实 RPC 关闭、迟到活动快照、维护容量和资源更新交接。新增测试已纳入本次统一验证。

PlanningOwnerExecutor 已逐项核对现有 owner_serialization_and_reentry、close_racing_admission、owner_close_and_last_release、closed_owner_transaction_drains、captures_released_before_completion、lifecycle_startup_handshake_and_failure 和 lifecycle_capture_and_last_facade_order。直接断言覆盖并发序列化、owner 内联重入、关闭后拒绝外部请求、原异常身份、owner 上释放捕获、启动握手及部分启动失败的 stop/destruction 顺序。新增 `planning_owner_nested_failure`，验证已准入事务内 close 后嵌套异常仍保留原身份，捕获异常后仍可继续内联调用，事务结束后外部请求继续被拒绝。沿用原文件与生产 owner，不新增夹具；已纳入本次统一验证。

RuleExecutor 已逐项核对 rules_test.cpp 中 strategy_contracts、validation_contracts、ordered_failure_and_success_contracts、once_recheck_accounting、rule_id_errors_and_laziness 和 tracking_and_logging_contracts。现有直接断言覆盖 Once/FixedPoint、迭代超限、禁用校验、空结果拒绝、错误后的 tracker 恢复和规则计量。新增 `catalyst_rules_failure_retry`：同一 executor 的规则首次抛出原始异常，检查身份与 tracker 无成功记录，再恢复规则行为并使用同一 tracker 重试，检查结果及一次成功计量。沿用受控规则输入和真实 RuleExecutor。源码及注册完成，已纳入本次统一验证。

PG Adapter 已核对 pg_adapter_test.cpp 的稳定字段 ID、零列输出、函数 NULL 策略、层间 ProjectSet 依赖、类型签名及错误 SQLSTATE。新增 [pg_adapter_boundary_test.cpp](../../modules/frontend/postgres/tests/pg_adapter_boundary_test.cpp) 的 `pg_adapter_null_query`、`pg_adapter_source_count` 和 `pg_adapter_missing_block`，直接调用生产 ABI，检查拒绝句柄、0A000 与具体原因，并在同一进程随后适配合法零列 Query。Adapter 为 pg_adapter.cpp 私有生产类，按其 ABI 消费者测试。gateway Session 另拥有真实 master RPC、重试和取消，现有 PG 生命周期入口属于正式链路证据；其准入直接 UT 见后文 Session 两例。新增三例已纳入本次统一验证。

规划主类的本轮逐类断言核对如下。这里只列实际读取的用例，不据此外推全部规则家族。

| 生产类 | 已核对的直接断言 | 当前补测判断 | 最终验证 |
|---|---|---|---|
| Analyzer | analyzer_lifecycle_test.cpp 的 inherited_configuration_scope/analyzer_entry：同实例跟随内外 SQLConf、异常后恢复身份；ExprId 类型冲突在规则前拒绝；两次执行读取更新的迭代上限；失败恢复 AnalysisContext/tracker 且不标记 analyzed | 这些选定契约已有直接反例，复用原 UT；完整 Analyzer 规则家族未逐项展开 | catalyst_analyzer_lifecycle 已通过 |
| Optimizer | optimizer_framework_test.cpp 的 iterations_and_once、配置作用域、规则过滤和验证：真实规则执行受上限控制；已装配 batch 保持原快照，新装配读取更新；未解析输出拒绝；规则排除保留必要规则 | 核对到的配置及驱动合同复用原 UT；依赖 RuleExecutor 的错误恢复由新增 failure_retry 补充 | catalyst_optimizer_framework 已通过 |
| SparkOptimizer | spark_optimizer_test.cpp 的 experimental 和 original_pushdown_and_guards：同一实例反复启停真实规则；实验序列 clone 相互独立；原 batch 保持快照；缺少 native evaluator 时组装拒绝 | 选定契约复用原 UT，未新增平行夹具 | 本 checkout 静态归档不完整，重新归档后入口已通过 |
| AQEOptimizer | aqe_optimizer_test.cpp：固定默认 batch 策略、动态排除后部分/整组裁剪与恢复；真实 EliminateLimits 执行；原 SQLConf 恢复；缺少 evaluator 拒绝 | 选定合同复用原 UT；动态 Join 的运行时交接仍归专项 | 本 checkout 静态归档不完整，重新归档后入口已通过 |

application 的 ParameterSpellings 已核对 cluster.cpp 的角色内别名映射、不可重复参数共享 seen 集合、允许重复参数白名单和原名透传。test_lemo_identity.py 的 test_scoped_cli_spellings_and_duplicate_rejection 使用生产 CLI 验证新旧名称分别可识别、混用时拒绝重复、frontend 参数重复错误；这是入口检查。私有 ParameterSpellings 的直接 UT 已通过下文授权提取接缝补齐；CLI 入口证据单列。

查询调度主要类的直接断言核对如下；测试宿主和资源池均保持原预算。

| 生产类 | 实际读取的用例与断言 | 本轮判断 | 统一验证入口 |
|---|---|---|---|
| TaskSchedulerImpl | scheduler_event_contracts.cpp 的线程身份与异常退出、idle push、重复终态、零容量唤醒、lineage_retry_identity；新 sequence 的旧 Attempt 不得完成新 Stage round | 核对的调度线程、唤醒和身份契约已有直接白盒/受控 backend 证据，沿用原入口 | master_scheduler_events |
| TaskSchedulerQuery | result_progress_probe.cpp 的 limits、serial_and_timer、cleanup_boundaries、shared_pool_full、cross_taskset_retirement；future 已完成但未消费时仍占额度；退休/取消/detach 清空依赖迭代器；读/确认失败不选中；旧 Attempt/round 不被唤醒；满队列不制造通知风暴 | 选定额度与结果依赖合同复用原 probe；共享池使用真实四线程/256 队列，未启动 Worker | master_result_progress |
| TaskSetManager | batch_finalization_probe.cpp 的正常出队及提前失败收尾、发送 credit 释放、两 TaskSet 共用预算；result_progress_probe 的畸形 combined receipt 确认前拒绝、未发送定义等待期限回收 | 已读断言同时检查任务状态、work 计费、wake_at 和结果是否选中，沿用现有 UT 夹具；完整网络失败恢复仍由专项承接 | master_batch_finalization、master_result_progress |

这些结论限于表列契约。NetworkCoordinator/SqlExecutionDomain 的构造和共享域关闭直接合同见后文；消费完成的真实资源交接仍归原专项，也未把真实 Worker 恢复用例计为上述直接 UT 已覆盖。三个选定入口已完成本次统一构建和选定验证。

NetworkCoordinator 新增 [coordinator_admission_test.cpp](../../modules/query/runtime/master/tests/coordinator_admission_test.cpp)，两个具名 UT 为 `coordinator_admission_missing_owner` 和 `coordinator_admission_missing_hooks`。直接调用构造入口，核对缺失唯一 scheduler owner 或必要 hooks 在创建 job 父目录前拒绝。缺 hooks 用例使用真实空 TaskSchedulerImpl，不启动 Worker。SqlExecutionDomain 已定位 coordinator.cpp 的 active/closed 围栏和 shared scheduler/output 生命周期，以及 native_range_rdd_execution_test.cpp 的 PreparedJobs 与 native_gather_rdd_execution_test.cpp 的共享域交接；共享域直接关闭 UT 见后文 coordinator_shared_domain。新增两例已纳入本次统一验证。

结果、普通产物与缓存类的逐项证据如下。已有文件系统错误场景保持原强度，最终选择依据实际夹具边界。

| 生产类 | 已读取的具体反例 | 本轮补测判断 | 最终验证入口 |
|---|---|---|---|
| DiskCachePartitions | disk_cache_partitions_contracts.cpp：跨 generation ticket、错误 digest、同长错误 buffer 拒绝且零额度；失效保留活跃读者文件；旧读失败不撤销 replacement；末读者释放旧额度；retire 拒绝新读/发布且不删除 Task 源文件 | 选中身份、读租约与额度合同已有成对状态断言，沿用原测试 | worker_disk_cache_partitions |
| ResultStore | result_store_contracts.cpp：fingerprint 与已退休 source 拒绝后 pin 为零；原源被删除后重复 hold 仍成功；游标身份/描述冲突；传输读者延迟删除；非空目录注入删除失败后保留退休责任，修复后 reap 完成；重复 archive 不撤销活跃读者 | 核对的局部租约行为已有直接断言；当前宿主还组合真实 transport，按原 IT 层报告，不宣称全部是纯 UT | worker_result_store |
| ArtifactLifecycle | artifact_lifecycle_contracts.cpp：多 metadata/cache 读者分别释放；新读撤销和现有读排空；文件删除失败不释放暂存 quota；错误未变不重复诊断，错误变化可观察；修复后释放 quota 并允许 receipt 清理 | 真实文件与 transport 清理交接沿用原夹具；TaskRuntime 的直接准入/回执行为另外补测 | worker_input_budget |
| ShuffleBlockStore | memory_budget_test.cpp 的 independent_output_budget：编码页不占 DuckDB 配额；并发读期间 spill 保持内容；大对象转磁盘；最后引用退出释放 disk quota；页存活不保留 DuckDBInstance | 现有内存/磁盘/内容断言覆盖读取迁移生命周期，沿用原入口；主机压力和实际 OOM 仍归该入口其余场景 | worker_memory_budget |

HdfsFileIO 新增 [hdfs_file_io_test.cpp](../../modules/storage/files/tests/hdfs_file_io_test.cpp) 的 `hdfs_file_io_identity`、`hdfs_file_io_namespace`、`hdfs_file_io_stopped_location`。测试通过正式环境参数显式选择既有 WebHDFS backend；构造只校验 endpoint，不访问服务。分别检查 durable identity、错 namespace 拒绝后原 namespace 仍有效、重复 stop 后 scan_location 在网络访问前抛 Cancelled 且 canonical identity 保持。该 UT 不证明真实 HDFS 读写和 libhdfspp 互操作；这些继续归原专项。新增三例已纳入本次统一验证。

RpcClient 新增 [client_admission_test.cpp](../../modules/foundation/transport/tests/client_admission_test.cpp)，五个具名 UT 为 `rpc_admission_timeout`、`rpc_admission_cancelled`、`rpc_admission_count`、`rpc_admission_size` 和 `rpc_admission_key`。直接验证构造 timeout、预取消、批量数量、累计字节及 key 校验在网络访问前拒绝，consume/completed 回调均未发生。原 rpc_test.cpp 的空闲超时、流中取消、其他流隔离、暂存清理、分派满队列及异步 RPC 额度为真实传输证据；channel_cache_test.cpp 直接验证跨域 channel 所有权和末所有者释放。NetworkServer 发布和读租约直接 UT 见后文 artifact_registry 两例。新增五例已纳入本次统一验证。

NetworkServer 的 `artifact_registry_batch_conflict` 位于 [artifact_registry_batch_test.cpp](../../modules/foundation/transport/tests/artifact_registry_batch_test.cpp)，使用原生 GoogleTest；`artifact_registry_revoke_drain` 位于 [artifact_registry_test.cpp](../../modules/foundation/transport/tests/artifact_registry_test.cpp)，同样由原生 GoogleTest case 直接执行。直接调用生产发布/本地读租约接口，server 不 start，不创建网络监听。检查批次与既有 key 冲突时新 key 不可见、旧 key 保持且新 key 随后可正常发布；撤销后拒绝新读、已有读租约阻止完成、排空后幂等删除注册且源文件保持 caller 所有权。网络发送者及跨进程回收继续复用 transport_rpc 专项。新增两例已纳入本次统一验证。


SqlExecutionDomain 新增 `coordinator_shared_domain`，沿用 coordinator_admission_test.cpp。使用真实 scheduler 与空成员 hooks 创建第一个 coordinator，核对 active 域拒绝第二个 Job；两次 finish_shared_execution 后继续拒绝新 Job，拒绝均发生在目标 job 目录创建前。测试不执行计划或派发 Worker，域生命周期经其生产 owner NetworkCoordinator 验证。新增一例已纳入本次统一验证。

补充调度主链的行为所有者 SchedulingOfferBatch 与 StageOutputTracker。前者 scheduling_offers_test.cpp 的 ordering_contract 使用独立 normalized-load/cyclic-distance oracle，对照 available、ready、eligible、balance、轮转与 reserve 拒绝；后者 stage_statistics_test.cpp 的 indexed_task_contract/sql_job_materialization_contract 验证稀疏 Task ID、旧 snapshot 保持、跨 Job 复用材料重新绑定 plan digest、新 generation 以及旧 Attempt 失效不能撤销替换。二者分别补入主要类核查范围，选定合同沿用 scheduler_offers 与 stage_statistics，已通过本次选定验证。源码中的度量循环只提供孤立算法成本，本目标不据其声明性能收益。




gateway 私有 Session 的构造准入已通过公开 ABI 补直接 UT：`pg_session_partitions`、`pg_session_principal`。沿用 pg_adapter_boundary_test.cpp 创建合法 scoped Query，再传零分区或空 principal，检查 Session 在启动线程/RPC 前拒绝；没有复制 Session 算法。取消、消费与生命周期的真实交接仍归 PG 正式入口，未由这两个前置 UT 外推。新增两例已纳入本次统一验证。

DuckDBFileIO 能力边界新增 [file_io_capability_test.cpp](../../modules/storage/files/tests/file_io_capability_test.cpp) 三个具名 UT：`file_io_capability_metadata_only`、`file_io_capability_native`、`file_io_capability_failure`。真实生产 configure_file_io_engine 接受两个窄 provider 替身及真实模块依赖 DuckDBExecutor，分别观察 metadata-only 拒绝、显式 native 配置仅调用一次且使用原 executor、配置异常保留原 exception_ptr 且不重试；三个场景最后均检查 LocalFileIO 分派与 executor 可用。原 file_io_binding_api 保留头文件依赖隔离。新增三例已纳入本次统一验证。




ParameterSpellings 私有头文件提取已获用户确认。类定义原样移至 application/src/parameter_spellings.hpp，原生产消费者引用同一实现。新增 parameter_spellings_test.cpp 的四个具名 UT：`parameter_spellings_alias_conflict`、`parameter_spellings_repeatable`、`parameter_spellings_role_isolation`、`parameter_spellings_unknown`。分别检查新旧别名双向重复拒绝、允许重复的规则参数、角色与实例隔离、未知参数透传。当前待统一构建和执行。

完成逐类核对时，为每项填写生产入口、关键契约、现有直接断言、确认缺口、新增具名场景、注册入口及最终报告。源码存在、测试注册和运行通过分别记录。最终统计分别给出核查生产类数、补测生产类数、新增测试文件或测试类数和新增具名场景数；复用已有场景及新接入的旧测试另列。


本轮按风险抽查选中输出身份、Task 回执、Worker 资源准入、结果流和优化器改写。先记录能定位到生产合同和现有断言的缺口，汇总评审后再确定用例改动。本轮的收尾条件是每类关键合同都有代表性源码核对以及明确的已覆盖和待补边界。注册入口数不作为完成条件。全量入口及每种输入组合未逐项核查。


本次统一验证构建通过，87 个入口全部通过，分层为 81 UT、5 IT、1 工程检查；本目标新增 67 个具名 case，另接入两个旧白盒入口，新增 18 个测试文件。测试实现采用普通 C++ 函数及窄 provider 夹具，新增测试文件数与生产类数分开统计。报告见 本地报告目录 runs/test-runner/20261212T163552Z-7ea9f835/report.json。文档检查已通过；独立源码快照抽查未发现已确认产品回归，覆盖限于部分新增测试、注册及夹具，未运行全仓或远端专项。

最终证据分别记录：87 个主工程入口全部通过；同一报告顶层因首次文档检查失败保留 test-failure，不能改写为整轮通过。修复文档源码登记及本地生成报告链接后，独立 documentation 入口通过。正式 prepare_dev.py --phase build 已准备 lemo 与 lemo_pg。原始报告目录分别为 runs/test-runner/20261212T163552Z-7ea9f835、runs/test-runner/20261212T163936Z-2c732c80 与 runs/dev-prepare/6fdaf7e3681a-build-only。独立审查为选定源码抽查，没有重跑测试或证明所有主要类的全部方法覆盖；本次列出的契约、直接 UT 与原 IT 证据共同构成限定交付范围。

#### 核心状态矩阵与覆盖率基线

2026-12-13 的核心状态矩阵记录（`ff4097af65`）覆盖测试和 runner 改动，业务实现未变。当时先完成代码，再统一构建、运行和修复。新增 1 个 C++ 测试文件，扩展 2 个已有文件，增加 6 个具名 CTest 用例和 2 个可选覆盖率入口的 Python 合同用例。当时采用函数式入口，新增 C++ 测试类和生产类均为 0。

| 主要类/边界 | 本轮补充或复用的矩阵 | 具名入口 |
|---|---|---|
| TaskRuntime | Execution/Fetch/Infrastructure × cancel→failure、failure→cancel；终态不提前释放执行槽，退出后保留清理责任与 receipt，重复提交不再执行 | 新增 task_transition_execution、task_transition_fetch、task_transition_infrastructure |
| OutputTracker / MaterializationState | snapshot 跨原 Attempt 失效、替换、新 generation、tracker release 保持内容和 identity；最后引用释放后 weak_ptr 失效 | 新增 dataset_snapshot_lifetime，复用 dataset |
| ClusterRegistry | 过期 incarnation / registration 上报拒绝且不修改 revision、live registration、资源账本，不反向验证；重试与身份冲突复用既有入口 | 新增 registry_identity_stale_incarnation、registry_identity_stale_registration |
| TaskSetManager / QueryState | 迟到确认、旧 Attempt/round、读取许可持有、失败与取消清理已有实际断言，本轮复验 | master_result_progress、master_scheduler_events |
| 规划组合 | 原生 NULL 谓词语义与错误保留、空关系、关闭可选规则仍保留合法计划；失败后同一 executor 重试 | catalyst_replace_null_predicate、catalyst_propagate_empty、catalyst_optimizer_framework、catalyst_rules、catalyst_rules_failure_retry |

覆盖率通过正式 runner 的可选插桩采集，仅针对上述四个控制面实现文件与本次选择的测试，不是全仓覆盖率，也不证明完整事件矩阵。首轮主 UT 全通过并成功导出 LLVM profile，但 runner 合同检查失败：覆盖率清单被静态检查当作重复源码归属；两个旧夹具未同步当前报告 layers 与可选测试选择行为。清单改为独立元数据，夹具同步当前合同，复验的 93 个 runner 合同 case、三个规划语义入口和模块边界检查均通过，证据目录为 runs/test-runner/20261212T171519Z-b9d47606。初始证据目录为 runs/test-runner/20261212T170047Z-dc386bcf。最终统一选择 20 个主测试入口加文档检查，报告位于 runs/test-runner/20261212T171728Z-a8181dec，最终状态及逐文件行/分支覆盖率以该报告为准。

有界变异在独立完整源码副本中，分别关闭 TaskRuntime 的 cancel-first fence 与 Registry 的 registration 拒绝条件，正式 runner 的两个目标 case 均在预期断言失败；证据保存在上述目录的 mutation-evidence，原始报告同时保留。它只证明这两个断言能捕获对应突变，不是总体 mutation score。变异副本及构建已清理，回收 1,205,305,245 字节；主工作区源码未参与变异。独立 agent 静态审查已核对新增断言、注册、标签与覆盖率入口，未发现可操作问题；LLVM 运行结果、全部现有 UT 与完整 Worker/RPC 生命周期不在该静态审查结论内。

<a id="pg-frontend-ut-completion"></a>
#### PostgreSQL 前端 UT 完善

当前限定直接 UT 证据：2026-12-13 接手时核对历史报告与源码差异，按既有空写合同补充 `pg_session` 的 7 种写模式 × 12 种回执矩阵；包括普通 INSERT、两类分区覆盖、DELETE/UPDATE、整表及固定分区文件重写，并核对空回执身份、刷新后快照和拒绝后清理。当前受管制品的 11 个 C++ 入口共 146 个具名 GoogleTest、9 个 Python UT 全部通过，无跳过；模块边界和文档两项 check 通过。报告：`runs/test-runner/20261213T123158Z-10c07ccf/report.html`。本次不修改生产机制，不运行真实 PG 交接、IT/E2E 或 Spark SQL；下述前次报告保留其历史制品范围。

目标状态：已完成（本轮直接 UT 范围）。用户最新明确本轮只完善直接 UT、必要的最小可测试性提取及目标 UT/覆盖率采集，E2E 放在后续修复；已有 E2E 失败保留记录，本轮不再追查、补测或修复，不将其作为继续扩展范围的理由。目标是完善 `modules/frontend/postgres` 的 UT，以行为契约与断言充分性判断完成；前一批 ABI/Python 补测仅是已有基础，不构成模块完成。覆盖率只用于定位待核查路径，不设覆盖率百分比完成门槛。范围包括两个 C++ ABI 实现、四个 PG backend C 实现，以及 `runtime/pg_frontend.py`、`runtime/catalog_binding.py` 的本地策略。固定 PG 内核与补丁不纳入 Lemo 自有代码插桩分母。采集方式见 [PG 覆盖率入口](runner.md#postgresql-前端覆盖率)。

完成标准：

- 每项生产职责明确输入、输出、不变量和调用方依赖的行为，具名用例直接调用生产实现，预期有独立依据。
- 正常路径、边界与拒绝后无副作用有断言；Session/RPC 的查询和游标身份、状态通知、取消、重试、错误传播、流控及资源退出按实际行为补齐，不以空句柄和构造准入替代生命周期验证。
- PG backend 的类型/参数、权限、Portal、目录事务及错误出口逐项核对可单测部分；确需真实 PG/RPC 的路径说明源码原因、具体测试及已有证据，不因依赖重就整体划出目标。
- 审查断言能否发现对应行为被破坏；反例只违反目标条件，检查合法对照、失败后恢复以及必要的事件顺序。
- 未覆盖、证据不足和机制未明确分别记录。本轮直接 UT 的必要行为或验证未完成时目标保持进行中；部分通过、静态审查和覆盖率提升均不构成模块完成。依赖真实 PG 的 E2E 缺口按用户最新范围明确留待后续，不声称直接 UT 已证明它们。
- 集中完成代码、注册和文档及静态审查后，最后通过正式入口统一构建/测试，实际结果与模块完成判断分别报告。本目标不授权改变 PG Portal、RPC 或提交机制，普通兼容的私有可测试性整理不改变现有行为和状态所有者。

| 生产职责 | 直接 UT（已通过的选定用例） | 真实交接与验收证据 |
|---|---|---|
| owned 查询、字段/作用域、类型和签名 | `pg_adapter` 保留既有语义组合；`pg_adapter_contract` 验来源/表/字段身份、analysis 计数与公开类型、wire 边界及失败恢复、DELETE/UPDATE/INSERT 模式和签名隔离；原三个 ABI 准入入口保留 | `pg_native_analyzer`、`pg_native_set_scope` 经 PG Query/ParamListInfo 进入 adapter，保护 DTO UT 无法证明的绑定交接 |
| ABI 输入、读取上下文及 DDL 本地投影 | `pg_gateway_contract` 验非法准入、错误后恢复、来源 binding、DDL base/result 身份；两个 Session 构造准入保留 | `pg_gateway_transport` 新接入真实 gRPC 夹具；本地投影不证明远端提交 |
| future/pipe、信号及异常 ABI | `pg_gateway_runtime` 验通知先于等待、重复通知与排空、非阻塞/CLOEXEC、销毁释放、helper 屏蔽信号与调用线程恢复、pending→success/failure、重复 poll、metadata 检查、销毁先等 helper、SQLSTATE/异常及错误缓冲区边界 | 生产 `RpcHandle` 已有请求回调为窄输入，不另造异步算法；真实 transport 完成和取消由 `pg_gateway_transport` 验证 |
| Session 固定读取、身份、需求和退出 | `pg_session` 使用生产 `BasicSession<Client>` 和窄传输替身，验固定版本/表/Schema、读取重试、未知提交不重放、不伪造清理身份、状态错误、取批重试序号/游标、退避取消、错误 descriptor/batch、需求流控、空/NULL/NUL cell、排空/释放重试/独立 Session 取消、写确认矩阵与未知结果 operation | 别名仍固定 `ClusterClient`；`pg_gateway_transport` 验状态重试及长 fetch 续租；`pg_native_lifecycle` 验 PG 客户端取消和 Portal 生命周期 |
| backend 类型与 GUC 准入 | `pg_backend_contract` 直接用 `field_contract.h`：全部 owned carrier、DECIMAL/UBigInt typmod 区别、unset/合法/非法 operation | `plan_adapter.c`、`resident.c` 保留 PG ERROR；真实类型定型/Describe 与 PG 缓存由 analyzer/Portal 场景验证 |
| Portal 事务准入与标量可表示性 | 同一 backend UT 验只读事务/自动提交/隔离级别的拒绝顺序，写入必须可写自动提交，以及按字节范围检测 NUL | `runtime.c` 仍拥有 Portal/Slot、MemoryContext、DestReceiver、权限检查和 PG_TRY 清理；`pg_native_lifecycle` 的事务拒绝、部分 FETCH、取消后再用及客户端退出不可由纯策略 UT 替代 |
| DDL 回包与目录恢复 | backend UT 分别破坏 operation/mapping/source/table 坐标，验证同名而不同身份不能匹配 | `ddl.c` 的目录锁/SPI、映射事务、持久 receipt 和确认需真实 PG/TM；`pg_iceberg_sql_ddl` 覆盖失败/回复丢失与映射恢复；helper 不代表已验证提交协议 |
| PG Python 本地策略 | `pg_frontend_contracts` 验 quoting、CIDR、密码/环境、部署 ABI、init 无创建副作用；binding 字段域/唯一性、配置/名称拒绝先于 resolver、internal/external 组合保留身份 | 仅替换外部 resolver；真实启动、目录解析和存储读取分别归正式入口及其责任模块 |

backend 边界已经逐项沿源码核对：`plan_adapter.c` 的 Query/Node/ParseState、缓存计划与参数缺失/错误类型须由真实 backend 消费；`pg_portal_probe.c` 在正式 PG 夹具中检查 copyObject/nodeToString 的身份保持、Executor 围栏及参数错误。`runtime.c` 的 PG_TRY/MemoryContext/Slot、DestReceiver 和 ACL 依赖 PG 的所有权与 longjmp，不通过仿造 PG runtime 测试。`pg_resident_lifecycle.py` 已有 Bind/Describe 不提交、关闭未执行 Portal 清理和类型描述一致的具体断言；旧格式 PG 专项已退出，其显式写事务、PREPARE 后撤权及列级 ACL 断言不再作为当前覆盖证据；受管入口的对应断言需单独核对。`test_pg_iceberg.py --sql-ddl-only` 的 SchemaControl 代理在真实 TM/PG 交接处注入回复丢失与确认围栏。上述边界区分源码断言与实际运行结果，运行状态见下文；依赖真实 PG 的后续修复按用户最新范围留待 E2E 专项，不纳入本轮直接 UT 验收。

`status_retry_contracts.hpp`、`result_event_contracts.hpp` 原先只有定义而无调用入口，不能作为已有 IT 证据；现已接入 `pg_gateway_transport`，两个真实 RPC case 已通过。其 HTTP/gRPC、信号和真实 backend 边界不与 UT 重复统计。

私有提取保留同一生产实现：`pg_gateway_runtime.hpp` 保存原异步帮助和异常边界；`pg_session.hpp` 只将现有具体客户端参数化，生产仍使用 ClusterClient，poll/next/cell 由 C ABI 委派同一方法；`field_contract.h` 只承载原有纯准入与描述规则，PG 错误出口、目录提交及状态权威不变。固定 PostgreSQL 17.4 的 [xact.c](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/access/transam/xact.c) 已核对 IsTransactionBlock/IsInTransactionBlock 的只读状态观察；[numeric.c](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/utils/adt/numeric.c) 已核对 make_numeric_typmod 的 precision/scale 与 VARHDRSZ 编码。Lemo 仍只传既有非负且不超过 38 的 scale，不宣称迁移 PG 全部 NUMERIC 域或事务机制。

验证状态：生产 C++/PG 构建、11 个 C++ UT 入口（58 个具名 GoogleTest case 与五个原边界入口）、真实 RPC IT 的两个 case、9 个 Python UT、模块/文档与 runner 合同已通过。真实 PG 的 analyzer/lifecycle/network/internal 四项通过；SQL DDL 与 set-scope 两项在候选和 HEAD 控制制品上均失败，分别归 [Task83 空写入交接](../reference/protocols/task.md#task83-empty-table-output-handoff)及 [generic producer occurrence](../reference/rdd-core.md#generic-set-scope-producer-occurrence)，不在本目标自动实施机制修复。

为取得被首个失败阻断的独立证据，当时新增了 `pg_iceberg_schema_recovery`，当前入口分工见 [Iceberg Schema 恢复专项](runner.md#iceberg-schema-recovery)。`pg_native_set_scope` 改为记录所有 generic/custom、query/value 的独立结果后统一断言失败，原成功条件未放宽。组织补强已运行：set-scope 记录了完整 32 个组合（20 通过、12 失败），所有失败仍使入口非零退出。Schema 恢复组推进到列状态检查时，被 information_schema.columns 的辅助函数触发现有 local guard；夹具改用 pg_catalog 查询同一普通 BIGINT 列的名称/可空性/类型/默认值，期望保持不变。依据固定 PG 17.4 的 [columns view 定义](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/catalog/information_schema.sql)，该窄检查使用同一 pg_attribute/pg_attrdef 字段与 format_type/pg_get_expr，不声明支持任意 information_schema 查询。修订后恢复组已越过 Schema 变更阶段，随后 DROP 组的普通本地 CREATE 被当前受管 CREATE 门禁拒绝。控制对象改为另一 FDW 的非受管 foreign table，以目录查询验证列类型、关系种类和 FDW 归属不变，保留混合 DROP 的两种顺序及受管表身份/版本不变断言；修复同一循环的结果变量覆盖 rows() helper。产品门禁未变。DROP 夹具修订通过独立审查，运行已越过 DROP 组。CREATE 夹具另有同名结果变量覆盖目录 helper 的问题，已将 helper 一致改为 catalog_rows 并通过独立审查。随后真实 INSERT 断言失败，归 [新建类型表的 target projection](../reference/frontend.md#insert-target-projection-followup)。该错误及完整 set-scope 的 12 个失败均在 HEAD 五文件控制制品复现，后者失败坐标/SQLSTATE/消息一致，不推断为同一根因。候选已逐文件恢复，正式 prepare_dev.py 构建通过。恢复组失败之后的 CREATE 故障场景尚未执行。新增独立 `pg_iceberg_create_recovery --create-recovery-only` 沿同一正式环境执行 CREATE 准入拒绝、竞争提交、提交前/后退出、namespace/name 冲突、PG/metadata 重启和同名重建围栏，保留原完整入口及所有类型/写入断言。该入口明确不执行前置类型写入和动态数据生命周期，在结果中将相应能力标记为 false，不将其统计为通过；新入口已通过独立审查，正式运行也通过（报告 runs/test-runner/20261213T044705Z-34ca8b4d），但不代表前置类型/写入路径通过。用户随后收回到 UT 范围：尚未验证的 INSERT 产品修复已撤回，E2E 后续工作不再纳入本轮。直接 UT 新补读取上下文重试耗尽、同表来源/目标单次刷新并固定相同版本、取消消息传播、release 三次失败上限、写入 Submit 响应丢失保留原 operation/08007/不重放且不伪造 Query 清理身份，以及提交 principal/partitions 透传，已通过独立静态审查与首次统一 UT/覆盖率验证（runs/test-runner/20261213T050848Z-f98601d7）。九个生产路径中，三个私有策略/模板头已实际采集；四个 PG runtime C 文件明确未链接。依据遗漏线索再补 PendingFetch/等待消费背压期间同 Query 续租且无需求不取新批次，以及状态观测持续失败后 10 秒预算退出、不重放及诊断截断的直接 UT，保留生产等待预算。前次独立复审未发现可操作问题，当时正式统一直接 UT/覆盖率通过：11 个 C++ 入口包含 65 个具名 GoogleTest case 及五个原 ABI 边界入口，另有 9 个 Python case 全通过、无跳过；报告为 runs/test-runner/20261213T051311Z-22267278，Session 运行约 13 秒。覆盖率不作百分比验收：剩余非命中包括 OS 信号/pipe/fcntl 故障出口及依赖真实服务的 ABI 消费者，四个 PG C 文件仍明确未链接；不把这些写成直接 UT 已验证，也不因其存在继续本轮 E2E 修复。最终 runner 合同（95 case）、文档（12 case）和模块边界检查通过，报告为 runs/test-runner/20261213T051514Z-4e2cc4d7；文档零错误，既有过程措辞提示不作为产品验证。该完成结论严格按用户最新的直接 UT 范围，E2E 缺陷仍在各自 owner 保留，不宣称整个 PG runtime 或所有分支已经验证。

#### Catalog 模块 UT 完善目标

2026-12-13 的 Catalog 验收记录（`315e5d7061`）仅覆盖下表所列的直接 UT 范围。独立静态复审候选 `e56c18113a5192113e9afb58853c7b83dff78d9bf7e9ea6177ef985186c4a3d0` 未发现新增可操作问题；正式入口统一编译测试报告 `runs/test-runner/20261213T080820Z-411ccf38` 的 33 个入口全部通过（27 个 UT、6 个工程检查）：276 个产品 C++ GoogleTest、6 个既有 standalone UT、9 个 Java 场景，共 291 个直接测试场景；文档检查另有 12 个场景。日常 native/PG 构建报告 `runs/dev-prepare/b685b111233e-build-only/report.json` 通过。范围按 `modules/catalog` 的生产归属，覆盖下表可隔离的值、适配、持久状态和策略边界；当时未审阅、运行或修复 IT/E2E，验收未设置覆盖率百分比门槛。此前四部分的直接断言保留，当时新增的 186 个具名 C++ UT 和 9 个 Java 适配场景均在上述报告通过。

| 责任 | 直接 UT 入口与本轮断言 |
|---|---|
| metadata/catalog 值模型 | `metadata_model_contract` 及模型隔离夹具，见下节 |
| CatalogStore、catalog wire | `catalog`、`catalog_gc`、`catalog_store_contract`、三个 write intent UT、`catalog_wire_unit`，见各节 |
| CatalogClient | `catalog_client_unit`：21 个方法的请求/响应、endpoint/timeout、必填或可选 presence、不同冲突与不重放；共用私有 Operations 模板，传输用替身 |
| metadata wire / MetadataClient | `metadata_wire_unit` / `metadata_client_unit`：完整字段、可选零值、NULL/空/binary 分区键、旧服务围栏、54 个客户端方法家族、错误/取消/读取/写入/维护/视图、分页和计数批次；传输用替身 |
| Catalog RPC 适配 | `catalog_rpc_unit`：具名处理器路由、8 MiB 精确请求边界、错误映射及注册/停止/等待顺序；共用私有 Service 模板，Store/Server 均为替身，不启动服务 |
| CatalogManager | 独立 C++23 `catalog_management_unit`：身份/名称/配置版本、管理回执幂等、namespace 属性、保留证据围栏，以及后项语句失败的完整回滚/重试 |
| 原生 SQLite store | 独立 C++23 `iceberg_store_unit`：初始化与只读连接、事务返回失败/异常回滚、写入状态与 head CAS、历史 receipt/读 pin、对象及 Attempt 所有权、上传清单/绑定、DROP/GC 代次和 Schema client 记录；只调用 Store，SQLite 夹具无服务/metadata 文件 |
| provider / 外部目录 | `catalog_provider_unit`：已捕获描述的纯读取/Schema 转换使用内存 FileIO；router 使用 fakeInternal，检查挂载回执、目录/符号链接、独立 v2 JSON、Hadoop hint/后继版本、版本身份/取消和缺失 Hudi bridge。真实 provider↔Store/manager 交接不作为 UT |
| 引用解析 | `iceberg_references_unit`：受控 DuckDB FileIO、独立 Avro OCF 样例，保守保留已删除项、递归 metadata/statistics、去重与限制；使用该模块既有 native Avro 依赖，不打开数据文件 |
| 文件发布 | `file_publication_unit`：fake Catalog/S3 验先决条件、PUT 前/后取消、未知确认、durable receipt/intent、恢复与精确回收；无 S3 网络 |
| 原生事务可隔离算法 | `metadata_algorithms_unit`：类型/错误转换、取消与参数边界、seal 摘要/行数溢出、分区与覆盖范围、独立 Parquet 字段/统计/NULL 校验；不构造 Service，不贯通创建/提交/读取交接 |
| warehouse / validation cache | `warehouse_validation_unit`：本地 Warehouse 的范围、不可变发布和 reader 行为；ValidatedFiles 使用 fakeWarehouse/fakeManifestCodec 验缺失/禁用回退、操作/选择/对象身份、私有 artifact 损坏、清理命名及符号链接保护。原生 Avro 编解码、HDFS 协议及 lease 进程交接不纳入 |
| 视图元信息与发布 | `view_metadata_unit` / `view_publication_unit`：独立 v1 JSON、Schema/版本/属性/历史预算、流失败关闭与错误优先级；发布使用 fakeStore/fakeWarehouse 验前置条件、顺序及未知 CAS 核对 |
| Hudi 生产适配 | `hudi_adapter_unit`：隔离 Java UT 复用 runner 验证的 native adapter 类，检查标量/nullable union、Schema 文本、SHA、durable properties 和历史写入 fence；不创建 HudiTable 或执行 Spark/oracle |

两个独立未闭合项见[元信息服务记录](../reference/metadata-service.md#catalog-ut-发现的未闭合项)：Store 默认空参数漏查未修，显式空字符串测试不覆盖该默认调用；原生 Avro writer 超时未修，缓存替身测试不覆盖原生 codec。原始失败报告 `runs/test-runner/20261213T080012Z-a7a51e81` 与超时报告 `runs/test-runner/20261213T080554Z-908943c0` 保留，不以最终绿测替代。

验收按本表的直接责任、独立断言及实际报告，不等于所有实现分支或组件交接均已验证。原生 Service 完整创建/追加/提交/读取、provider/Store 交接、真实 HDFS/S3/Hudi、事务中途崩溃/断电、后台完整维护与多组件恢复属于未执行的交接/环境证据，不为补 UT 改标签或缩小原有 IT/E2E。

本轮生产改动仅为私有可测试性提取：客户端/旧 RPC、内部事务/清理扫描、S3 发布、固定 provider 描述、ValidatedFiles、view publication 与原生纯算法共用原逻辑，Native 调用沿原路径；公开接口、协议、重试预算及状态权威不变。生产声明的完整语义仍归[模块职责](../reference/modules.md)、[元信息服务](../reference/metadata-service.md)及[旧 Catalog 合同](../reference/compatibility/catalog.md)。Avro 夹具按[1.12 OCF 规范](https://avro.apache.org/docs/1.12.0/specification/#object-container-files)独立构造，仅用于验证原解析入口，不向生产引入 codec。

#### Catalog model 直接 UT

状态：本轮直接 UT 补强已完成。新增 30 个具名 UT、两个原有模型隔离夹具，以及文档/模块边界检查均通过，报告为 runs/test-runner/20261213T055800Z-3e91e5d3；独立静态复审未发现可操作问题。既有模型夹具的写入输入补齐非空合法 Schema，保留原标记/字段断言，生产实现未改。范围仅 `modules/catalog/model` 的值模型、现有文本编解码与本地规范化，不扩展 Catalog 服务、metastore、事务或 IT/E2E。保留 `metadata_model` 和 `catalog_contracts` 的依赖隔离夹具；新增 `metadata_model_contract`，直接链接生产 `lemo_metadata_model`，禁止 RPC、存储执行器、CatalogStore 和 SQLite 依赖。

| 生产职责 | 直接断言与独立依据 |
|---|---|
| 名称、属性、公开 Schema | 默认命名空间、大小写与非法标识；引号/反斜线保真、重复/保留属性拒绝；固定 v1 字符串、稳定字段 ID/类型/可空性及宽度边界 |
| 写入描述 | append/PG receipt/COW/rewrite/row_delta 的独立 marker 与固定基准；命令专属属性及错误分类；typed/legacy partition 互斥与规范化，不推断服务端已接通这些写能力 |
| 分区与选中文件 | NULL、空 bytes、含 NUL/高位 bytes 分开；整数/二进制排序、重复及累计字节限制；生产者输入不被编码器规范化修改；matched_rows 与 position delete 角色隔离、独立 v1 文件编码及 Seal 整体预算 |
| 固定读取与 rewrite preview | table ID、metadata、snapshot 与 catalog revision 各自保留；preview v1/v2、无 pin 基准、候选个数/路径/字节/行数限制 |
| 来源描述 | 历史 spec、default spec、源字段/分区字段坐标及名称唯一性；能力数量/唯一性；未知 transform 作为元信息保真，不等于具备执行资格 |

断言依据为[元信息模型职责](../reference/modules.md#跨模块接口与实现隔离)、[元信息服务合同](../reference/metadata-service.md)、生产公开类型与版本化文本格式；固定编码样例独立于编码器输出，避免仅用对称 round-trip 证明兼容。编码器、解码器和规范化函数按各自已有合同断言，不将模型 codec 当作服务端完整校验。边界负例分别破坏目标条件，成功对照及后续新输入恢复共同检查。没有修改生产实现，不宣称远端提交、存储验证或恢复能力通过。


#### CatalogStore 直接 UT

状态：本轮直接 UT 补强已完成。新增 15 个具名 UT、原有 6 个 UT 场景，以及文档/模块边界检查全部通过，报告为 runs/test-runner/20261213T064120Z-0e4cbb36；独立静态复审未发现剩余可操作问题。范围限 `lemo_catalog` 的 SQLite 持久化后端；不扩展 RPC、client、事务或 Iceberg provider，不查看或运行 IT/E2E。保留既有 `catalog`、`catalog_gc` 和写入意图直接 UT；新增 `catalog_store_contract`，仅链接生产 Store、SQLite 及测试框架，禁止服务、传输与引擎依赖。每个 case 使用独立临时数据库，成功清理，失败保留路径。

| 职责与缺口 | 本轮直接断言 |
|---|---|
| 请求恢复读取 | 未知与历史无 intent 的回执分别处理；引号/反斜线身份、Schema 顺序和完整类型保真；Prepared/Committed/Aborted 与重建后的请求；损坏及非规范载荷拒绝且状态不变 |
| rebase 状态转换 | 身份/Schema/修订号/metadata 变更约束、未来版本和历史 Schema 不匹配；失败保留旧载荷与 seal；成功仅清 seal、保留所有权/发布证据；缺失 intent 的恢复、终态精确重放及 aborted 围栏 |
| 持久事务原子性 | 仅在测试数据库注入 SQLite trigger：提交回执失败回滚新快照、列、head、receipt 和 intent 状态；引用组成员后项失败回滚描述和前项，移除故障后允许新输入恢复 |
| 预留、历史与引用组 | 输入拒绝不留意图/所有权；累计 URI 字节上限回滚整批；backfill 后项冲突不留部分索引；组发布摘要/表身份、禁止嵌套、seal 描述不匹配、重复组与层次重放规则 |

依据为[Catalog 持久化合同](../reference/compatibility/catalog.md)、生产公开接口及现有 durable write/rebase/reference 约束；断言直接读取持久公开状态，不以覆盖率百分比验收。SQLite trigger 故障只证明相应语句失败时的事务回滚，不证明断电、进程中途崩溃或磁盘故障恢复。未修改生产实现。

#### Catalog wire 直接 UT

状态：本轮直接 UT 补强已完成。新增 15 个具名 UT、文档及模块边界检查全部通过，报告为 runs/test-runner/20261213T064942Z-0f876c63；独立静态复审未发现可操作问题。范围为独立构建目标 `lemo_catalog_wire`，只调用生产转换函数，不启动服务、不打开数据库、不涉及 IT/E2E。`catalog_wire_unit` 链接模型、生产 wire 转换与既有 transport 值转换依赖，禁止 Store、client、RPC 宿主、执行器、完整存储和 SQLite 依赖。

独立构造原生输入与 protobuf 输入，分别断言 Commit/Snapshot 完整身份、64 位修订号、19 种公开标量类型的具名枚举对应、Schema 顺序/字段 ID/类型/precision/scale/nullable，以及 PublishedFile 的完整及缺失摘要表示（仅编解码保真，不代表 Catalog 接口接纳缺失摘要）、ReferenceIndex 的顺序与重复项。显式 Prepared 与缺失状态分开，三个合法状态按具名 protobuf 枚举断言；未知传入状态和非法嵌套字段类型拒绝后仍能处理后续合法输入。此处“嵌套字段类型”指 Commit/Snapshot 内携带的 Schema 字段，不声明测试内部 Struct 树。

依据为[模块转换职责](../reference/modules.md#跨模块接口与实现隔离)、Catalog protobuf 字段定义及公开值模型。空值、负修订号、重复项等按转换层保真处理，不将其视为通过 Store 业务准入，也不在此新增校验策略；默认消息、含 NUL 字符串和有符号边界用于检查转换损失。生产实现与协议未改；不以对称往返或覆盖率百分比代替独立字段断言。

#### Dataset 输出选择

状态：已补用例。原盘点基线为 `51205fde1`，范围限于 `dataset` 入口中的登记、完成、失效和替换。盘点覆盖状态根据源码断言判定。行为定义见 [Master 输出管理合同](../design/master.md)和 [OutputTracker 登记与失效实现](../../modules/query/runtime/master/src/query/output_tracker.cpp)。

| 契约 | `dataset` 的源码证据 | 本轮补充的断言 |
|---|---|---|
| 选齐生产者后才完成 Stage | 部分选中时拒绝完成和读取；选齐后生成物化，重复完成保持 generation。 | — |
| 有效选择在失效前不可替换 | 相同 Attempt 的重复登记不推进 epoch；修改其输出元数据时拒绝，保持已有 generation。 | 用回执及位置均合法的 Attempt 1 尝试替换仍有效的 Attempt 0，断言拒绝，且选中身份、epoch 和 generation 保持不变。 |
| Attempt 不可倒退 | 已失效 Attempt 不能重新登记。 | 先登记并失效 Attempt 1，再提交从未登记或失效过的 Attempt 0，以单独检查最新 Attempt 围栏。断言拒绝，任务仍未选中、Stage 未就绪且 epoch 保持不变。 |
| 精确失效及替换 | 外部或重复失效不推进 epoch；精确失效保留其他生产者及旧快照。替换后生成下一代，旧身份不能撤销新选择。 | — |

断言见 [Dataset 测试](../../modules/query/runtime/master/tests/dataset_test.cpp)。两个反例均补在原 `dataset` 入口。真实取数失败、调度补算和消费者重新取得结果由 IT 验证。

#### Task 结果回执

状态：已补用例。原盘点基线为 `51205fde1`，范围限于 `task_protocol` 对 `validate_result_receipt` 的直接断言。依据为 [Task 协议](../reference/protocols/task.md)、[回执校验实现](../../modules/cluster/protocol/src/task.cpp)和 [Task 协议测试](../../modules/cluster/protocol/tests/task_test.cpp)。

| 契约 | `task_protocol` 的源码证据 | 本轮补充的断言 |
|---|---|---|
| 回执绑定到已准入的身份和输出意图 | 合法回执通过，错误 Attempt、错误表写入意图、空输出被拒绝。测试区分回执校验和任务定义准入。 | — |
| 每个预期输出坐标恰好出现一次，每个输出文件路径唯一 | 追加重复输出会拒绝，但也使总数超出预期，无法单独证明坐标或路径校验。 | 从至少两条合法输出开始，分别制造等长的重复坐标和重复路径。重复坐标时保留各自路径；重复路径时保留各自坐标。 |
| 指标回执的状态文件字段必须自洽 | 原始定义和缓存计算基座均校验无文件的零状态、缺失、重复及错误指标定义。 | 保持指标身份正确，补合法的有文件非零状态，再分别验证零状态带文件、非零状态摘要非法时拒绝。这里检查回执描述，真实文件读取和摘要核验按对应交接测试。 |

两个反例均补在原 `task_protocol` 入口，指标字段校验沿用原始定义与缓存基座的对照。

#### Worker Shuffle 暂存准入

状态：已补用例。原盘点基线为 `51205fde1`。`worker_input_budget` 已检查完整暂存、忙时回退、磁盘刚好容纳窗口、并发准入和取消后复用。抽查范围限于 [reserve_task_staging 实现](../../modules/cluster/worker/src/shuffle_io.cpp)及[预算测试](../../modules/cluster/worker/tests/input_budget_test.cpp)。

原有磁盘场景的可用空间恰好容纳窗口。已补反例沿用总量 96 MiB、最大块 32 MiB、窗口 64 MiB，分别给出 64 MiB 和 64 MiB 减一字节的磁盘余量。后者检查拒绝，并确认全部预算仍可申请。继续使用字节账本夹具，实际磁盘故障及储存清理由原交接测试承担。

#### Parquet 结果流

状态：已补用例。原盘点基线为 `51205fde1`。`result_stream` 已检查读完和 EOF、类型转换、Schema 类型不符、打开前取消以及单个超大 VARCHAR/BLOB 单元。依据为[结果流实现](../../modules/engine/executor/src/result_stream.cpp)及[结果流测试](../../modules/engine/executor/tests/result_stream_test.cpp)。

单元格大小与整行累计大小是两个独立上限。原有大值用例只有一列，会先命中单元格校验。已补反例使用两个均合法的 VARCHAR 单元，分别组成 512 KiB 和 512 KiB 加一字节的行，两者均可完整返回。大行的分片与重组边界见[结果游标](../reference/protocols/frontend-master.md#分区结果与结果游标)。另一个已补反例是在已经读出首行、结果仍有缓冲行时取消，断言下一次读取抛出 `Cancelled`，且独立流仍可读。该场景不要求并发协调 Fetch，也不声明覆盖远端取消。

#### 优化器规则抽查

源码核对基线为 `51205fde1`。`catalyst_eliminate_limits` 已对照全局与分区行数上界、未知上界、零行输出属性和整数宽度；`catalyst_constant_propagation` 已对照普通等号与 NULL-safe 等号，并保留能观察到三值逻辑差异的反例。本次在这些已选契约中未确认需要新增的 UT。其他规则、规则组合及执行交接未逐项核查。见 [LIMIT 消除测试](../../modules/query/catalyst/tests/eliminate_limits_test.cpp)及[常量传播测试](../../modules/query/catalyst/tests/constant_propagation_test.cpp)。

<a id="module-decoupling-20261127"></a>
### 八模块接口解耦与构建（2026-11-27）

2026-11-27 的历史制品以 `ac9a1eae5` 为基线，包含接口解耦及编译修复。主程序、PG 前端、独立 C++23 metadata 服务，以及仅链接 Master 的组群测试夹具均有构建通过记录。该制品的限定运行验证有两项失败：

| 注册入口 | 历史结果 | 后续源码及待核验范围 |
|---|---|---|
| `native_full_outer_broadcast_nested_loop_join_rdd_execution` | Stage0 产出后 Stage1 未发布候选，两次 Attempt 到达各自 deadline，整体 180 秒超时。历史现场缺少线程栈。 | `d425a58bb` 将 NumberBuild 的 ROW_NUMBER 绑定移到恢复事务外，避免在同一 DuckDB 连接上重复获取非递归锁。需以当前制品核验完整结果袋和重复恢复。 |
| `native_expand_rdd_execution` | 在 Worker 启动前，`compile_expand` 的消费者 Region 结构断言失败。原证据未定位到三个子条件之一。 | 同一提交给 NULL 替换列分配新的 ExprId，并保留 Region 节点数、Format82 body 数、末节点分区作用域及结果袋断言。需以当前制品核验这些断言和网络结果。 |

复验选择这两个注册入口，沿用原规模、断言和 180 秒超时。旧报告路径和构建过程可从本节 Git 历史追溯。缺少同代码基线运行对照及后续同范围通过证据，历史失败归因和当前制品的运行状态仍待核实。

### 规划职责与旧 EP 读取清理（2026-11-19）

实现检查点为 `d8a7aa4e`。本轮验证沿 LP/PP、必要准备、RDD/EP 和受限 AQE 的实际交接选择，未执行全仓或多机验收。测试夹具修复只补齐心跳中的 Worker 重启身份字段，不改变生产注册、调度或恢复合同，也未放宽超时、数据量或断言。

- 历史验证范围包括必要准备、EP 合同与模块边界，以及补充读取、映射、非等值 AQE、计划服务、共享 Shuffle、统计及任务定义。各次验证分别属于其实际制品，不能合并计作最终全仓通过。
- 补充报告中的 `native_physical_reuse` 超时已在同强度复核中通过（34.6 秒）；超时波动原因仍未确定。`native_physical_skew` 的容量等待在清理前基线也复现，修正测试夹具身份字段丢失后，原场景及新增字段往返断言所在的 `transport_rpc` 均通过。
- `native_join_choice_audit` 的前序 Join Hash 布局复用断言仍失败；`native_analysis` 仍触发普通 Join 单任务闭合的能力拒绝。两项均已在各自变更前基线复现，未在本轮修复，不能据此宣称整体回归通过。下一步分别核对实际布局证明与测试预期、闭合求值域与单任务准入；不通过放宽断言或恢复旧规划路径消除失败。

与远端 `main` 的 `e3246a68` 集成后，EP、Join、排序、聚合、边界、基础 AQE 及模块边界共 7 项通过；全局窗口及有序状态窗口 2 项通过。`native_physical_skew` 此时在规划阶段因 `complete global aggregate would gather input rows into one task` 被拒绝；远端 `e3246a68` 的独立源码快照原样运行也复现同一拒绝。主线新增的聚合完整域校验保持，不把较早制品的 skew 通过外推到合并结果；该入口仍待核对聚合阶段与测试形态，未通过削弱准入消除失败。

### 较早制品的回归记录（2026-11-04 起）

- **`native_physical_reuse`**：2026-11-09 的 macOS Debug / DuckDB 2.0.0 验证中，候选和主线对照 `7a9d5304` 均在共享 Exchange 恢复的 `replay stale failures` 路径达到 200 次推进上限。上节较晚的同强度复核属于另一制品。现由 `master_task_handoff` 在固定 Shuffle 计划上检查故障重放和恢复收敛，不能替代原规划器生成共享 Exchange 的证据；计划指纹一致只覆盖计划形态。
- **`transport_rpc`**：2026-11-06 的本地 Debug channel 修复制品和 `10fb4b67` 对照均触发 60 秒整体超时，超时阶段不同。上节较晚的通过记录覆盖当时的身份字段往返。核验当前制品时选择完整 `transport_rpc`，保留 60000 次串行请求和 60 秒总时限；单项 channel 或 endpoint 检查只覆盖各自断言。

以上两条的原始报告与过程路径可从该节的 Git 历史追溯。当前制品的通过状态和旧失败根因仍待核实。

`shuffle_materialization` 的 `worker_policy_contract` 分别验证显式文件输出和默认受管输出，并拒绝已退役的缓冲设置。两种内部写入参数只在 `sample` 中对照。文件模式保留物理 Parquet 文件及 row-group 断言；受管模式以小负载不落盘、发布对象下载、摘要及下载后的 row-group 验证替代磁盘路径假设。两者均核对 Worker 构造后的进程设置变更不影响既有实例，以及查询关闭后结果租约的读取和释放；夹具退出恢复调用方环境。该覆盖不代表大负载 spill、跨主机容量或受管块的故障注入已验证。

`native_physical_joins` 的 Full Join 恢复夹具通过删除已选编号 build 的实际 Parquet 输出注入丢失。包含该场景时，两个真实 Worker 在构造期间显式采用 direct 文件输出并关闭受管输出内存，随后恢复调用方环境设置；否则默认受管块不保证存在该磁盘路径，故障可能尚未注入就失败。测试仍要求实际删除文件、重试生产者并与原 SQL oracle 对照。该场景验证文件输出的恢复，不代表默认受管块存储的失效注入已覆盖；后者需要独立的介质无关故障入口，不能以放宽删除断言或移除场景替代。

`native_physical_boundaries` 在 2026-11-09 的 macOS Debug / DuckDB 2.0.0 取消适配 SDK 验证中，在 `integer_series_nonnull_contracts()` 的 `ordinality` 公开 NOT NULL 证明处拒绝。节点复制候选与最新 main `a6c021cb` 的原始 C++ 实现、原始测试均在同一位置失败；原因尚未定位，不能认定本次复制优化引入回归，也不能将该入口及失败后的 CTE/边界场景记作通过。候选报告为 `runs/test-runner/20261109T081551Z-a5d3ad9b/report.json`，完整原始源码/测试对照为 `runs/test-runner/20261109T082526Z-1a8ce860/report.json`。本轮其余九项 C++/模块检查通过；未放宽非空断言、跳过场景或修复此独立问题。

`cluster_service_cli` 的 `service-join` 在 macOS Debug 下覆盖 Join 后 COUNT 的 ExplainPlan 与完整查询执行，核对两 Worker 的结果与 DuckDB 参考值。公开 `n` 列的非空证明及此前在 Apple Silicon 上的动态库 RTTI 缺口见 [COUNT 状态最终化](../reference/aggregation.md#count-状态最终化的非空证明)。

`pg_native_query_counts` 已在 `34630fa3` 上复核通过（5 分区、2 个 Worker），报告为 `runs/test-runner/20261104T041935Z-b47ac85b/report.json`。旧浮点 STRUCT 复合键记录不再列作当前已复现的失败；此结果只覆盖现有 counts 场景，不外推任意内部 STRUCT 的传输或分发资格。

在当时的制品上，`hdfs_scan` 沿原生 HDFS 文件系统会话验证扫描、FileIO 与 Task 取消；`hdfs_transport` 保留 WebHDFS 传输、元信息校验及结果兼容路径，`hdfs_native` 显式验证默认 libhdfspp 后端（含未设置、空值及显式选择）。这三个入口均已退役，当前入口与尚未确认迁移的覆盖见[退役测试入口与待核对场景](#退役测试入口与待核对场景)。旧本机 HTTP bridge 专属监听/连接取消合同已随公开接口退役，不再将其历史修复作为当前 Task 路径的验证依据；当前范围见 [HDFS 指南](../guides/storage/hdfs.md#http-转接接口退役)。

此前 `partitioned_output_types`、`worker_output_contract`、`native_physical_aggregate_states` 首轮失败、复核通过，原因未定位。当前修改只影响容量测试夹具，复用其他入口已取得的相应制品证据；没有再次完整回归，也不能拼接不同版本结果宣称最终全仓通过。未放宽超时、规模、故障强度或语义断言，未新增跳过。

## 1. 选择规则

### 基本原则

默认运行“本次行为变化需要的新证据”，而非默认运行某个模块、某一整层或全仓库。按行为、调用链和跨模块契约分析，文件路径与标签只用于找候选，不能独自决定范围。慢测试若覆盖真实受影响边界仍须选入；未受影响的测试不因提交、交付或合并动作而追加。

一次选择应能回答：改变了什么行为、由哪个测试观察到、哪里可能受到连带影响，以及哪些已有证据仍然有效。没有实际变更或未解决的相关问题，不重复同一制品的同一测试。验证说明可在交付回复中完成，不要求为每次内部实验新增长期文档。

### 开发、交付与合并

| 时机 | 默认执行 | 何时追加 | 不自动执行 |
|---|---|---|---|
| 开发前预检 | 查看改动/依赖；构建受影响目标；确认所选入口及命令已注册 | CMake/依赖/注册变化时先重新配置；include/归属变化时做模块边界检查 | 引擎全量、整个模块所有标签 |
| 开发迭代 | 对应缺陷/新行为的具名场景，及本次改变契约所需的组件检查 | 同一行为的错误、NULL/空输入、重复值、跨分区等受影响边界 | 所有 UT、所有 SQL 专项、所有恢复测试 |
| 分支交付 | 核对最终改动与已有有效证据，补齐所选验收集合中的缺口 | 跨模块真实交接、相关 IT/E2E 专项；无法限定影响时完整回归 | 把开发阶段同制品已完成的验收再跑一次；独立的 quick/delivery 套餐 |
| 合并到 main | 分析最终合并结果相对已验收制品的新变化，复用有效证据 | 未验增量、冲突改变的行为、两侧变化的交互与相关恢复/兼容场景 | 因 merge commit、分支数或包含多个功能而直接全量 |
| 仅文档收尾 | 内容、本地链接与差异检查 | 命令/选择表修改做静态一致性核对 | 引擎、重新构建、为测试规则文字修改跑完整 CTest |

“具名场景”可为完整 CTest 入口，也可为已有脚本支持的 `--case`。直接运行子场景时保留完整命令、制品和结果，不把它报告为整个 CTest 入口通过。优先采用已注册专项；不为局部开发先运行包含该专项的 resident 大包。若现有大入口的其余行为也受影响，仍须追加，不凭名称相似认定覆盖。

### 影响范围与升级条件

| 变化 | 所选验收范围 |
|---|---|
| 单模块局部行为 | 直接观察该行为的 UT/专项，以及受影响的真实交接；不要求该模块所有 UT + IT |
| 跨模块交接 | 双方改变的契约及对应真实交接，按行为追加错误、取消、兼容和恢复；不要求双方所有测试 |
| 公共协议/类型、通用执行或依赖变化 | 先列消费者与失效证据，再选相应契约及真实路径；影响无法可靠限定才全量，不能只因改公共头文件直接全量 |
| 测试文档、标签或注册清单 | 文档/注册/标签/覆盖对应的静态检查；新增或命令变化的入口做必要聚焦运行；纯分类不全量 |
| 共享测试 helper、wrapper、fixture 或 runner | 按改变的行为列出调用场景类别，覆盖每个受影响类别及其错误检测/隔离路径；同一 helper 被多项调用不等于每项必跑。无法证明类别等价或影响范围时扩大到全部受影响调用者 |
| 范围受控的 CMake/构建变化 | 配置、目标依赖/编译/链接、注册检查及受影响入口；改变全局编译语义或依赖组合且影响不清楚时全量 |

新增测试或改变测试命令/断言时，新增/改变的实际入口必须取得运行证据；仅改文案、标签或注册引用不视作改变测试正文。测试计时等默认关闭的观测改动，应覆盖启用、默认关闭及受影响的正常/提前返回/异常清理类别，不必为未改变的每条 SQL 重跑所有消费者。

完整回归的触发条件是最终制品的行为影响无法可靠限定，例如基础执行语义/全局依赖广泛变化，或组合/冲突改变了多个机制而缺少可审查的影响边界。先记录分析与触发原因，不能把“更保险”“习惯上每次跑”作为唯一理由。完整回归指已核对注册的完整集合，不能用可选依赖漏注册来缩小范围；独立构建按第 4 节另选。

### 合并与证据复用

先确定分支已经验收的准确提交/制品，再检查合并结果相对它增加了哪些运行源码、构建、依赖和测试变化。分别处理：

1. 运行源码/构建/依赖及测试命令与已验收制品等价，额外仅文档：复用已有范围证据，只做文档/差异检查，不重跑引擎。
2. main 或分支有未被已有证据覆盖的增量：测试该增量及它与已合入行为的交互，取集合并去重。源码无冲突不代表无交互，存在冲突也不自动意味着全量；按冲突解决实际改变的行为选择。
3. 组合影响无法可靠限定：对最终整合制品完整回归一次。多个已授权切片可集中一个集成批次，不因此延迟用户明确要求的独立交付。

证据按测试逐项复用，不要求来源分支先做过无关的全仓回归。复用必须具备可核对的提交/制品、命令/场景、实际结果、相关依赖/配置和测试实现；这些因素的变化会使受影响证据失效，不能据整个 commit hash 不同就废弃所有证据。记录运行源码差异与交互分析，不能拼接不同版本的成功结果宣称最终制品全仓通过。

### 去重、停止与记录

- 最终所选集合 = 新增/改变行为的直接检查 + 受影响交接/边界 − 同制品或已证明等价制品上的有效覆盖。每个被排除的相关入口说明复用依据或不受影响原因；不必逐项列举全仓所有无关测试。
- 已完成的同名入口无需因进入“交付/合并”阶段再跑；不同名测试之间只有存在明确场景/断言覆盖映射时才可去重，不能假定 IT 自动覆盖所有 UT，也不能假定 resident 大包包含全部专项。
- 所选证据齐备后停止；提交、推送、PR 文案或文档收尾不触发重复 quick/acceptance/delivery。追加运行仅因制品/配置/测试实现变化、未解决的相关失败或新的具体风险。
- 环境/bootstrap 故障先修环境，再补缺失验证；保留首次结果。未通过/未运行不能作为成功证据。失败处理不属于测试选择规则的隐式扩展授权。

运行前在任务记录/交付说明中列出：基线与改动行为、精确选中入口或 `--case`、条件追加与排除原因、复用证据及注册核对。运行后补实际结果和未验证范围。实际报告由统一入口生成；交付说明只报告所选范围、结果与限制，不为开发小步新增长期文档。

### 测试产物的保留边界

已保留结果见 [Nightly 总览与历史趋势](nightly-history/index.html)及[归档索引](nightly-history/README.md)。基线为统一历史的第一条，后续明确保留的结果依次追加；采样可比性单独判断，不影响历史保留。

Nightly 完整观测默认只预览；明确要求保留后才进入测试文档和历史趋势，见 [Nightly 流程](runner.md#nightly-测试与显式归档)。此归档是显式选择的测试证据，不改变其他临时现场的清理规则。

验证证据通常指实际命令、源码/制品与依赖摘要、配置、结果报告及定位问题所需的日志；不等于每次运行的完整目录。成功测试的临时数据库、复制的模块、Worker 中间输出及可重新生成的输入不作长期证据保留。失败或中断时，仅为尚未解决的问题暂留必要现场；问题关闭后可以回收，不因曾经失败而永久保存。

共享依赖缓存也属于空间盘点范围，不只检查 checkout 内的 `runs/`、`build/`、`.deps/`。当前使用的包、传递依赖及实际回退窗口需要的材料继续保留；历史包和压缩包不因位于共享缓存而永久保留，也不按时间或数量直接淘汰。删除压缩包前核验替代安装及恢复用途，删除安装前核验所有关联工作区和包间引用。没有明确用途的历史副本应核查退出，不另作全量备份。具体操作见 [lemo-cleanup](../../skills/lemo-cleanup/SKILL.md)。

本机集中清理统一从仓库根目录执行 `python3 scripts/cleanup_local.py`。无参数只读预览，`--apply` 依次执行下表中的规则。只清编译缓存用 `--apply --ccache-only`。执行写入 `runs/cleanup-local-*/report.json`，`items` 记录各项执行结果，`follow_up` 汇总无法判定的对象及原因，`review` 是扫描时的目录占用清单。某项被跳过或失败时继续独立项，退出码非零提示检查记录。仅存在待判断项不视为执行错误。已授权的明确对象由[清理技能](../../skills/lemo-cleanup/SKILL.md)直接处理，只有补查后仍需取舍或扩大授权才询问。

| 默认范围 | 自动处理条件与保留边界 |
|---|---|
| 编译缓存 | `~/.cache/lemo/ccache` 默认保留最近 3 天使用的条目，`--days N` 只调整这项。核实实际配置、目录结构和占用后调用原生 `--evict-older-than`，预览按 mtime 估算。未命中会重新编译。普通构建和测试不触发集中清理 |
| 闲置构建 | 注册工作区的 `build/test-runner` 中，回收早于 CMake 生成的 Ninja 图且图中已无引用的 Mach-O 编译对象。测试程序须同时匹配 CTest 注册、Ninja 链接目标及通过报告的制品摘要，保留当前准备回执列出的程序和存在失败记录的制品。下次需要时由正式入口重新链接。仅处理 runner 锁下被 Git 忽略且未跟踪的生成物 |
| 私有测试现场 | 仅处理可从本工作区 `runs/test-runner/*/report.json` 或 `runs/*/report.json` 的 runner 用例 关联到的 PG resident、catalog、Iceberg 和 console resident 私有目录。报告、入口及关联 case 均通过，终态和文件身份无冲突时回收私有 frontend 数据库及复制模块、aggregate oracle 数据库、可确认 Worker 会话的临时输出。保留配置、报告和日志。旧失败可关联后续同名通过作为复核线索 |
| 重复依赖与归档 | 默认共享缓存中 native、metadata 的带校验文件的归档，须与同 key 完整安装逐文件匹配，通过所属 verifier 并核查外部输入。checkout 内 gRPC 生产副本须有经核验的同身份共享组件，文件一致或仅有已知 pkg-config 重定位。检查引用、锁和占用，保留共享安装。其他旧包、显式路径及回退需求由下方规则处理 |
| 工作区与分支 | 自动核对 Git 状态、忽略目录和未检出本地分支。全量执行时查询实时远端，预览不联网。程序不能确认聊天归档和任务归属，全量模式不移除工作区或分支 |

定点模式只处理指定对象，不附带其他规则。调用方先核查聊天、任务及应保留材料。用 `--idle-build CHECKOUT` 仅查无引用编译对象，`--unused-branch NAME=TIP` 仅查未检出本地分支，`--retired-worktree CHECKOUT=TIP` 仅查已清空未提交和忽略数据的非主、非当前工作区。CHECKOUT 为绝对路径，TIP 为完整提交哈希。分支与工作区定点核验会访问远端，均须有实时可恢复证据。加 `--apply` 才执行，工作区移除不强制、不附带删除分支。

人工或代理集中清理时，先按以下边界保护 worktree 和分支。满足保留条件时保留 checkout、提交和未提交工作；已授权清理生成产物时，仍须逐项核查其内部产物，不因 worktree 保留而全部跳过：

- worktree 关联任一未归档聊天即保留该 worktree；聊天 idle、notLoaded、执行完成或没有进程都不代表已归档。关联或归档状态无法核实时保留。
- 有未提交内容的 worktree 默认保留，包括 staged、unstaged、未跟踪文件及仍有实际用途的 ignored 数据；未确认用途的数据保留。Git LFS 展开文件经大小及 SHA-256 与已提交指针一致核验后，视为已提交材料。用户明确授权核查并舍弃草稿时，仅对已核清用途和差异的指定内容解除保护，记录舍弃依据。不用 stash、临时提交或搬走文件来规避保护。
- 分支/HEAD 存在尚未推送、无法从当前远端引用恢复的提交时，分支和关联 worktree 保留；detached HEAD 同样核对。清理要求提交已发布，不要求合入 main、develop-spark 或其他集成分支：只要完整 tip 可从至少一个已实时核验、可取得历史的远端 Git 引用（如分支或标签）到达，就通过提交保护检查。记录实际远端地址、引用和提交身份；本地分支、归档引用、过期的 remote-tracking ref 或“以前 push 过”不能单独证明远端仍可恢复。若所有候选远端均不可核验或没有引用包含完整 tip，则保留；一个远端不可达不否定另一个远端的有效证明。
- 发布状态与功能集成状态分别判断。cherry-pick/squash 后内容等价，可以说明功能已集成，不能证明原始提交已发布；原 tip 无远端可恢复证明时默认保留。用户明确授权“核查必要改动后清理旧分支／worktree”时，可在逐项核对独有补丁、测试覆盖和合并提交的冲突解决后，删除已被集成或替代的旧历史。记录原 tip、实际比较对象、集成提交、适配差异及舍弃依据；仍有未知或需保留的差异则继续核查或保留该项。这一授权解除上述原 tip 发布要求，其他聊天、未提交内容和占用保护仍分别核对。单凭提交标题、整体统计或需求有用不能证明差异已处理。普通清理授权不包含提交、push 或合并；用户已授权必要改动集成时，沿交付流程完成该范围后继续清理。
- 其余对象可在用户授权范围内清理，仍须排除进程占用、共享依赖的直接/传递引用、明确归档、指定保留材料及未解决问题。共享缓存位于 worktree 外也须保护这些 worktree 引用的依赖；移除 worktree 与删除分支分别记录，远端分支删除需要明确授权。
- worktree 与本地 branch 独立退出。在本地分支删除授权内，worktree 移除后继续核验分支的远端可恢复性、关联聊天/任务、占用和 checkout 约束；满足条件的分支及时清理，不单为“便于追溯”留下本地分支或再建归档引用。恢复依据写入清理记录；尚未发布且不满足上述已授权旧历史退出条件的提交，以及具名保留材料继续保护。只授权移除 worktree 时，不附带删除本地分支。

保留 worktree 内的生成产物按用途和实际引用独立判断。清理授权覆盖存量产物时，逐项核查大目录、数据库、复制模块、构建暂存和中间输出；报告、必要日志、配置、无法重建的输入以及仍被消费者引用的材料继续保留。未归档聊天、未提交源码或未发布 HEAD 本身不阻止回收已证明无用途的生成产物，也不授权改动这些受保护工作。未知用途继续核查，无法查清时仅保留该项并说明缺口。

成功测试按夹具合同清理；旧失败现场需确认同一触发条件及行为已由后续验证覆盖，记录原失败、后续结果及源码／制品差异的影响，不能仅凭同名测试后来通过就判定问题解决。问题已解决后可回收可重建数据库、复制模块和中间输出，原始失败报告及必要诊断原位保留。删除数据库前保留配置并确认生命周期结束。当前运行现场、进程打开文件、在用依赖及未解决问题所需输入继续保护；按已有 runner／包锁执行，锁竞争时跳过该项，不停止其他任务。

清理完成后汇总删除、跳过、失败、重建影响、分配占用及同一文件系统可用空间前后值和净变化，说明并行写入、克隆或硬链接的影响，附可点击记录。涉及分支或工作区处置时，保留完整清单、tip、恢复依据、保留位置、使用者或证据缺口及退出条件，可放在随附记录中。聊天优先报告变化和需要取舍的项目，纯缓存或文件清理不重复列出无关分支。没有删除也报告当前空间及原因。以下夹具在自己成功退出时的正常清理责任仍沿用原合同，不受集中清理的聊天归档门槛影响。

任务收尾时处理本任务产生的中间产物，按以下规则控制副本数量：

- 同一 worktree、同一用途的大体积临时副本默认只保留最新仍需使用的一份。按实际制品身份、用途和验证状态选择，目录修改时间只作定位线索。成功测试沿用下述夹具清理规则，临时数据库和复制模块可以全部退出。
- 已修复问题的旧复现输入、查询输出、spill、临时数据库、诊断可执行文件、重复源码包和临时审查副本，在核对使用情况后回收。保留结论所需的报告、命令、配置、制品摘要、补丁及必要日志，原始失败和后续复验分别保留可追溯证据。
- 未解决问题、仍需对照的基线、活动实验或用户明确要求保留的输入，按其实际用途保留，并说明原因和退出条件。性能结论依赖的原始样本和已明确归档的 nightly 继续遵守各自保留合同。
- 删除前核对关联聊天和任务状态、运行锁、进程、打开文件、引用及未提交工作。共享目录清理时持有对应的已有互斥锁。保留副本替代被删副本时核对内容和身份，并在清理记录中指出保留位置。记录删除范围、回收量及保留原因。

清理提交已发布且满足上述保护检查的 worktree 时，先核对未提交改动、活跃进程、在用安装与尚未解决的问题，再按需要保留上述轻量证据。保留方式按实际需要选择；将整个 `runs/`、`build/` 或 `.deps/` 搬回主工作区或压缩归档，不是默认交付步骤。worktree 退役需要另存证据时，选择报告、必要日志、配置和制品身份及无法重建的必要输入，记录原路径与新位置并核验副本；可重建的成功夹具和构建不随证据打包。未解决问题仍依赖整个工作区或无法确认最小现场时，保留该工作区并说明缺口。仍在使用的部署、共享依赖、用户数据和明确要求保留的复现输入不属于临时测试现场。

清理由创建现场的夹具负责，而不是 runner 扫描或备份整个目录。`pg_resident`（含共用该脚本的具名专项）、`pg_resident_catalog` 和 `console_resident` 在测试成功且进程清理完成后，通过 `test_fixture_cleanup.cleanup_frontend` 删除本次私有 frontend 的 `data/`、`modules/`，并在 `retained-config/` 保存 PG 配置、在 `fixture-cleanup.json` 标记实际移除项。存在 `postmaster.pid`、路径越界或目录为符号链接时拒绝删除；清理异常使入口失败，不能报告完整成功。正文失败、中断以及控制台 `--preview` 不删除现场。此行为不适用于普通部署或尚未接入的其他夹具，也不清理用户输入、Catalog/Worker 数据或安装目录；失败现场按实际诊断需要后续回收。聚焦边界检查入口为 `fixture_cleanup`。

### 常见选择示例

| 情况 | 选择方式 |
|---|---|
| 只改 PG adapter 的一种转换，wire、Worker、调度均未变 | `pg_adapter` + 对应 SQL 专项；没有额外交互证据时不追加 Hudi、全部窗口或全部恢复 |
| 分支已验收，main 之后只有文档变化 | 核对差异与依赖等价，复用分支所选证据，不因合并再跑同一集合 |
| 分支改规划，main 同期改 Worker 输入绑定 | 识别两侧交接契约，验证组合后的相应计划/Worker/真实网络场景；不能只复用各自分支结果，也不直接扩大到无关表格式 |
| 仅补充测试选择规则文字 | 文档、链接、命令/入口名静态核对，不运行测试体；不因规则文字变化运行测试体 |

## 2. 标签与命令

### 行为到测试的选择入口

下表用于开发聚焦与最终范围验收的选择，不是独立的 quick/acceptance/delivery 分级。局部改动不要求运行整层；表中入口按实际受影响行为取并集，未改变的路径可说明理由后复用原证据。表中斜线列出候选，按改变的契约选择；不因出现一个模块名就将整行或该模块全选。公共影响不能可靠限定时按第 1 节完整回归。专项选择按下方行为分类与统一入口的源码名单核对，不沿用历史批次的固定范围。

| 改动行为 | 直接检查入口 | 条件追加 |
|---|---|---|
| PG 解析后的语义转换、权限、参数 | `pg_adapter`、对应 `pg_*` 专项 | 按网关改动选择 `pg_gateway_contract`、`pg_gateway_runtime` 或 `pg_gateway_transport`。Portal 交接加 `pg_custom_scan` 及相关 resident 生命周期；计划/Worker 改变覆盖下两行 |
| NativeQuery、Dataset/RDD、物理规划 | `native_query_contract`、`native_fragment_codec`、`native_rdd_execution`、`native_batch_execution`，按契约加 `native_rdd_layout_reuse` / `native_aqe_rdd_execution` / `native_physical_contract` / `typed_execution` | 对应 native 网络、PG SQL 专项；改变 Stage/Exchange 或 AQE 激活再选网络与恢复 |
| Worker 原生绑定、表达式、执行与输出 | 按输入/计算/输出/Shuffle 分别选 `worker_input_binding` / `worker_execution` / `worker_output_contract`（结果保留可独立选 `worker_result_store`） / `worker_shuffle_contract`，输入预算选`worker_input_budget`，受管输出页/spill/FD选择`worker_output_contract` / `block_store_descriptors`，按实现加 `native_plan` / `executor` / `worker_task_runtime` | 对应 SQL 专项、跨分区/跨 chunk 与错误路径；输出契约变化加真实网络交接、恢复或表写入 |
| 调度、资源预留、选中输出、Shuffle 失效 | 对应 `master_control` / `cluster_registry` / `scheduler_retry` / `worker_resources` | 共享调度或输出选择应覆盖`network_concurrent_recovery`的运行中失效/补算场景，受管输出再选`network_managed_recovery`的选中spill丢失/重算/目录回收；`network_cluster` 覆盖内存状态与提交回复丢失 |
| 内存查询状态、取消及结果生命周期 | 对应 `master_control` / `master_task_handoff` / `result_cursor` / `result_stream` | `network_cluster`、`cluster_service` 及受影响的 resident 生命周期；不选择旧查询重启恢复入口 |
| LIMIT / OFFSET 与分布式 Top-N | `pg_distributed_limit_offset` 检查重复行、隐藏列、分组和连接等场景，按排序行为选择 `pg_distributed_topn` 及对应的[边界和消费专项](runner.md#resident-专项的夹具与公共检查) | 旧 `topn_offset_cost` 已不在注册名单中。功能结果无法证明深 OFFSET 的候选规模或性能收益 |
| 多输入Shuffle调用线程参与 | `worker_input_budget`：文件/内存、并发通道、输入身份、取消/回调错误及额度归还；`worker_multi_fetch_cost`：回环小块成本样本 | 按 Shuffle 和网络交接选择 `worker_shuffle_contract`、`native_fragment_network`；不等于SQL性能或整体活性证明 |
| 多查询候选身份对齐 | `master_offer_alignment`：真实宿主、合成成员、顺序/注册/可用性/占用断言及无阈值原始时间样本 | `master_control` / `master_control_recovery` 承接共享容量、成员与失败交接；元素宽度仅说明临时表示，不能推导RSS；不等于物理万机或SQL性能验证 |
| 远端结果发布前租约等待 | `master_result_prepublication`：真实控制链路、合成Worker元信息，固定声明总量、文件数/owner/受控延迟与原始样本 | 不执行payload/SQL或完整ResultStore生命周期，不设性能通过门槛；真实消费交接由 `cluster_service` 等承接 |
| Catalog、内部表、提交与回收 | 对应 `catalog` / `catalog_service` / `catalog_gc` / `iceberg_store` | `metadata_runtime`、`pg_resident_catalog`、`pg_iceberg` 及受影响的表原生提交场景，按交接选择 |
| 表格式、存储、外部原生提交 | 对应 `immutable_file` / `storage_s3_contract` / `storage_hdfs_contract`，按[存储合同与迁移边界](#退役测试入口与待核对场景)选专项 | 相关 scan/write/外部目录 IT/E2E；外部原生目录与发布交接选择 `external_catalog` |
| Console/API 展示与服务组合 | `console_diagnostics`、`console_ui` 及对应 `console_resident` 场景 | 元信息/PG/查询生命周期变化追加其拥有模块的测试 |
| 公共协议、类型、通用 transport、依赖或全局构建 | 相应 codec、组件及真实消费者，由 runner 按选择准备并核验注册 | 消费者及兼容、拒绝、恢复边界无法可靠限定时，按第 1 节做完整回归，覆盖主工程、独立 metadata 和默认辅助入口 |

执行前记录制品、行为、选中入口及增减范围的理由。可用 `--list` 预览源码选择。runner 按实际选择核对构建后的注册信息，交付时将其与运行结果一起核对。源码预览或旧构建的注册快照都不能证明本次制品已通过。

### 退役入口的断言归属

旧 `native_fragment` 与 `worker_local_plan` 入口及文件已退役，不恢复已删除的直接 Stage 或文本 RPC 夹具。有效断言按下表接入当前入口，过去报告中的旧名称仅表示当时制品的证据，不自动等价于新入口通过。

| 原检查范围 | 当前入口与处理 |
|---|---|
| 片段跨实例编解码、绑定/重复值、分批输入、聚合状态、损坏/身份拒绝、分布证明、原生规则开关 | `native_fragment_codec`，保留独立内核合同；Inner 左右广播均合法，非法端口组合仍拒绝 |
| 旧 `lower_native_query/aggregate/order` 直接 Stage 数量和旧开关断言 | 删除旧路径断言；生产结构、冻结计算及真实执行由 `native_rdd_execution`、`native_physical_contract` 负责，不把旧 Stage 数量迁成新链要求 |
| 旧文件中的 owned Range、类型/标量、窗口、GroupingSets、集合及子查询组合场景 | 宽整数和 STRUCT 的值、缓冲区与拒绝合同归 `native_fragment_input_contract`。Parquet 损坏页、元数据与过滤投影归 `native_batch_execution`。其余由 `native_batch_execution`、`native_range_rdd_execution`、`native_window_rdd_execution`、分组/CTE/求值合同头及对应 `pg_*` 专项维护；不再保留第二套已退役编译组合 |
| Worker 本地输入/类型/NULL/表达式、读写、Shuffle 摘要、缓存和读取预算、取消/资源及原子发布 | 按下方 Worker 场景所有权分配；计时回复使用当前 typed Worker RPC，不保留文本协议夹具 |
| 原 native 网络文件的 Worker/RPC 合同 | `native_fragment_network` 由 `modules/cluster/worker/tests/native_fragment_network_test.cpp` 拥有，保留两个独立进程、跨 chunk/重复/NULL、摘要与传输计量、同 Attempt 幂等/冲突、能力/忙碌拒绝、坏载荷/Schema 拒绝、重试、连接隔离、取消后复用与关闭，以及即时/缓冲 Writer 摘要 |
| 物理 UDF 的跨进程恢复 | [native_udf_retry](../../modules/cluster/worker/tests/native_udf_retry_test.cpp) 与 `native_fragment_network` 复用进程夹具，每例独立启动两个 Worker。测试驱动重发已编译的 Task，核对结果类型、值、错误与失败后无可下载产物。自动重派策略另由调度测试覆盖 |
| 服务消费/固定来源分区 | 生产查询通过 Spark 规划应用固定来源并编译。旧 `plan_service` 和依赖旧全查询规划器的分区、消费测试已删除，历史报告只证明对应基线；当前行为以仍注册的 Spark、调度及结果消费测试和最终制品报告为准。 |
| Buffered Writer 类型专项 | `partitioned_output_types` 名称和命令参数不变，改由 `worker_execution_test` 提供 |

2026-10-31 进一步撤销旧文件的 extended/subquery/table-output/adaptive/skew/join/range/scan/generator 九个网络别名，它们调用已删除的直接 Stage 构造或已退出的策略注入，不能作为当前链路验收入口。算子结构和行袋按 `native_rdd_execution` / `native_physical_contract`、`native_fragment_codec`、`task_protocol` 和对应 PG 专项选择；故障后端及注册 Worker 夹具统一经共享 TaskSchedulerImpl 创建查询；无状态推送传输的 membership-only 夹具显式使用已支持的状态轮询，resident service 夹具覆盖带确认的状态通知。现行 AQE coalesce 值合同归 `dataset`；未接入正常入口的旧 Join AQE inspector、变换器及 `native_adaptive` 专属测试已删除。移除旧激活测试不代表新 PP 已恢复完整 AQE 网络激活或全部旧故障矩阵；运行中重试与 FetchFailed 继续由 `scheduler_retry` / `network_concurrent_recovery` 的实际覆盖场景验证。

`typed_execution` 使用固定 ExecutionPlan，核对端口/桶域、读组、共享生产者、表输出和结果、广播与文件读取、空分支及 AQE；生产结构与分区映射由 `native_physical_contract` / `native_rdd_execution` 维护。`dataset` 核对物化代际、输出追踪及 AQE 合同。

### 层级、模块、专项与资源标签

每个主工程及独立 metadata 注册必须有且只有一个边界层标签、至少一个所属模块标签，以及一个资源分类；缺失或重复由 CMake 拒绝，runner 同时核对所选注册层级与源码名单一致。Python 辅助检查的层级由 runner 维护，可选依赖缺失不能隐去应注册的入口。

| 标签维度 | 值与含义 | 选择入口 |
|---|---|---|
| 行为层与工程检查 | `ut` 模块契约、`it` 真实交接、`e2e` 正式产品行为、`check` 工程检查 | 用对应的 `--suite` 值选择，四类互斥 |
| 所属模块 | `master`、`worker`、`frontend`、`table`、`storage`、`plan`、`protocol`、`console`、`tooling` | 可重叠。按调用链选择精确 `--tests`。`--suite tooling` 沿用跨层选择名单，runner 暂无通用模块过滤参数 |
| 专项 | `recovery` 恢复、`capacity` 规模、`interop` 外部互操作 | 可跨层；按具名入口选择，未标记不表示没有任何相关断言 |
| 资源 | `resource_1`、`resource_2`、`resource_4` 表示既有资源槽位需求 | 由 `cmake/TestResources.cmake` 独立维护；实际占用按 `--jobs` 上限截断 |

分类不按快慢决定。含真实 RPC 或跨模块生产交接的入口归 IT；单模块使用 SQLite、DuckDB、本地文件或子进程不自动归 IT。`catalog` / `catalog_gc` 验 CatalogStore 的持久状态和引用规则，`executor` / `native_plan` 验 DuckDB 执行适配，均归 UT；resident PG 正式链路归 E2E；`pg_custom_scan` 只搭 PG 钩子夹具，归 IT。`console_diagnostics` 使用受控 PG/RPC 替身验证 Console 诊断与生命周期契约，归 UT；`console_resident` 使用真实服务验完整产品流程，归 E2E。工程工具也按行为分类。例如 `documentation` 属于 check，`deployment` 与 `resident_binding` 属于 UT，`runner` 属于 IT。这些结果只证明相应工具行为。资源槽位、锁和已有 RUN_SERIAL 不随层级迁移改变。

数量按入口计，不等于内部断言或 SQL 条数。历史耗时不作为超时阈值或当前制品承诺；将配置/构建、准备、计算/校验和故障等待分开。注册与计时以当前源码及所选运行配置为准；模块标签只是候选定位，不能替代影响分析。

```sh
# 可选的只读预览与精确运行示例
python3 scripts/run_tests.py --suite ut --tests native_physical_contract result_batch --list
python3 scripts/run_tests.py --suite ut --tests native_physical_contract result_batch
python3 scripts/run_tests.py --suite it --tests master_control cluster_registry task_protocol --list
python3 scripts/run_tests.py --suite e2e --tests pg_native_query --list
# 按当前已注册的运行状态/重试行为选择，不调用已退役的查询重启命令
python3 scripts/run_tests.py --tests network_cluster scheduler_retry
# 无名称过滤的默认回归，包含独立 metadata 与默认辅助入口
# 只需准备时，在同一选择后加 --prepare-only
python3 scripts/run_tests.py --suite all
```

层级不是“quick 通过即可交付”的快捷规则。例：改变共享调度/输出选择，应按行为覆盖 network_cluster、scheduler_retry 与相应契约测试；改变外部原生目录或发布交接应选择 external_catalog。是否选入这些入口由受影响的行为及已有证据决定。

测试提速优先删除重复准备或重复计算，并保留断言、异常检测与故障条件；不要用无依据的缩短等待、降低数据量或跳过相关慢场景换取通过。并发由统一入口的资源槽位和 `--jobs / --build-jobs` 控制，保留原 RUN_SERIAL、故障等待与数据规模；依赖复用必须通过版本/源码摘要预检。层级耗时仅用于选择与诊断，不承诺 1～2 分钟完成。

## 3. 当前查询生命周期与测试边界

master 退出后未完成查询失败，不支持通过旧目录、持久任务回执或 AQE 修订链接管。旧 `network_resume_*`、`network_dag_recovery`、`typed_recovery` 和 `coordinator_checkpoint` 不在当前源码选择清单中，不作为必须运行的入口。旧重启恢复夹具和依赖已撤下命令的历史网络测试分支已删除；有效 AQE 候选及完整输入域校验通过 `dataset` 的内存状态入口验证，当前网络测试按注册场景运行。

`network_concurrent_recovery` 运行现有并发补算场景：固定四 Stage 图、2 亿行取模求和慢任务，删除生产者输出后验证补算在独立兄弟任务仍运行时完成，Attempt 数保持 2/2/1/1。计算载荷由生产绑定器和原生 codec 生成，不改故障钩子或依赖拓扑。Union 聚合使用完整输入合同，兄弟分支到汇合点的原单桶边显式标为 Gather，仍为单文件且不增加 Stage/Task；故障生产者到中间 Stage 的 Hash 边保持。该入口不提供 master 重启恢复。

运行期间的任务重试、Worker 失效、上游输出补算、取消与结果消费继续按对应行为验证；表格式原生提交恢复独立于查询生命周期。网络测试使用 owned 计划 fixture，SQL 解析/绑定由正式 resident PG 专项覆盖；`--native-query` 场景不代表 SQL 前端验证。

旧 `native_join_policy` 和 `native_auto_join_network` 随 fixed-source selector 删除。当前按实际 Join 类型选择 `native_shuffled_join_rdd_execution`、`native_broadcast_join_rdd_execution`、`native_computed_broadcast_join_rdd_execution` 和对应 PG 专项。单个 Join 执行用例不能证明所有自动广播的阈值与拒绝规则。

## 4. 环境预检与最终验证

本地可用 `--list` 核对源码选择。该模式不准备环境，也不证明实际 CTest 注册成功。正常执行由 runner 统一准备和构建。只需准备时使用 `--prepare-only`，只需校验已有依赖、配置及注册快照时使用 `--check-only`。不直接调用 CMake、CTest、bootstrap 或 pip 绕过入口。

PG 安装的 Portal 补丁摘要必须匹配当前源码，不匹配时按[部署隔离](../guides/deployment/frontend.md#升级与部署隔离)准备新依赖目录。主工程与独立元信息服务按实际修改分别选择；默认完整 all 包含主测试、独立 metadata 和默认辅助检查；按名选择的本地和远程专项及手动 case 不自动加入。不能利用可选依赖漏注册缩小该默认集合。参数、隔离、资源槽位和报告含义由[统一入口说明](runner.md)维护。

最终制品只补齐所选集合缺少的证据；影响无法可靠限定才完整回归。环境准备失败与真实测试失败分开，修复后按变化和未解决问题重验。纯文档修改执行 `python3 scripts/run_tests.py --suite tooling --tests documentation` 并核对内容、本地链接和 Git diff。`--list` 可选，仅用于预览选择。自动提示由人工复核，产品行为以对应源码和运行证据核对。

### 测试报告格式

普通测试的目标交付物是每轮同目录的 `report.html` 和原始 `report.json`。普通 runner 为选中 UT、IT 或 E2E 的运行生成 HTML，展示已有逐用例证据。部分夹具仍只提供注册项结果，完整 case 明细是后续夹具接入的验收要求。Nightly 沿用[专项报告](runner.md#nightly-测试与显式归档)。

1. **运行概览**。展示终态、实际选择、源码与制品、环境和工具链、测试耗时。准备和构建耗时单列。以实际 `selection` 为准，定向运行注明具体测试或 case。准备失败或中断时显示停止阶段和已有结果，并链接关联日志。
2. **分层汇总**。只显示本轮选中的层级。仅运行 UT 时仅显示 UT，IT 和 E2E 同理；所选层级即使没有开始执行也保留。工程检查在选中时单独展示。每层按成功、失败、跳过、未执行四行分别展示测试入口数与测试用例数；入口状态与其 case 状态分别统计。「测试用例」只统计已有明细，汇总表不单列缺少明细的入口；未执行不并入跳过。表中展示入口累计执行耗时，按各入口实记耗时相加，包含入口内准备与清理；并行时不等于整轮墙钟耗时。缺失耗时显示 `—`，部分入口有记录时注明覆盖数。
3. **场景与用例**。按「层级 → 测试组 → 场景（适用时）→ 具体 case」展示。测试组可对应 runner 注册项。每个场景直接列出计划、实跑、通过、失败、跳过和未执行的 case 数。各层和测试组使用同一口径；无场景分组的用例直接列在测试组下。
4. **默认展开状态**。场景计数始终可见。全部通过的场景默认折叠；含失败、跳过或未执行的场景默认展开异常 case，通过 case 仍折叠。提供「展开全部用例」和「恢复默认视图」。
5. **原始证据**。提供本轮 JSON、已有 JUnit XML、夹具结果和日志链接。分层汇总下方优先展示失败用例表格，列出层级、入口、case、执行耗时、错误信息及证据链接；错误信息默认展示最多 160 字符的摘要，完整文本默认折叠，可展开查看；表格下方以文字列出缺少用例明细的入口及其状态，入口失败但无失败 case 明细时同样说明；缺明细不能视为零用例，也不伪造 case。最后展示所有入口及用例明细。入口和用例明细同时展示各自已有耗时。失败用例按实际记录显示失败阶段、断言或错误信息。复用证据时注明原运行和适用范围。

| 层级或场景 | 计划 case | 实跑 case | 通过 | 失败 | 跳过 | 未执行 |
|---|---:|---:|---:|---:|---:|---:|
| 示例场景 | 4 | 3 | 2 | 1 | 0 | 1 |

每个计划 case 都有明细行，包含稳定 ID、可读名称和状态，有证据时显示耗时及对应日志。计划数等于通过、失败、跳过和未执行数之和，实跑数等于通过数加失败数。场景、测试组、层级和整轮数字从同一份 case 清单汇总。跳过依据夹具或框架明确记录；未执行表示已选中但未启动。

有独立标识和判定的参数化实例或 SQL 各计一次。场景分组、内部断言、准备和清理 SQL 不增加 case 数，重试归入原 case。只有注册项整体结果的夹具需要补充计划清单及逐 case 结果，才能交付完整报告。过渡期间的交付仍应链接实际报告并说明证据粒度；缺失的明细不能推算成通过、失败或零用例。

## 5. 结果比较与故障场景

普通关系计算以固定 DuckDB 2.0.0 为独立基线，逐条保留 SQL、完整结果（含重复行和顺序）、公开类型及错误原因校验。PG oracle 用于协议、权限和明确保留的前端兼容语义；不能要求原生计算复现旧 PG 的惰性求值或 RANGE 边界。参考 SQL 只适配显式前端映射（如 PG NUMERIC 字面量、参数类型、COUNT 多参数/REGR_COUNT 的非 NULL 元组计数），不得从实际结果生成期望。当前明确不支持的前端输入继续校验具名错误，不据 DuckDB 单机支持推断已接通。

双向 EXCEPT ALL 检查额外行、缺失行、NULL 和重复次数；有 ORDER BY 要求时另按序列比较。expected 与 actual 可通过 MATERIALIZED CTE 各计算一次，避免 oracle 在同一比较中重复执行，不缓存跨场景结果。空结果不能单独证明非空数据的语义。

故障场景必须实际到达目标边界：运行中故障、终态交付失败、查询重新提交和表提交未知分别表达。暂停 Portal 不证明计算仍在运行；不得删除终态记录伪造可接管状态。既有强度、数据和等待不因提速或获得通过而减少。

<a id="native-advanced-oracle-fidelity"></a>
### Native advanced 的类型与行袋比较合同

[`pg_native_query_checks.py`](../../scripts/pg_native_query_checks.py) 的 `native_advanced_check` 从同一次固定DuckDB参考查询保留列类型和原生值，再比较实际PG文本结果。整数与DECIMAL精确比较，布尔/NULL按类型比较；只有参考类型为FLOAT/REAL/DOUBLE的列使用 `rel_tol=1e-9, abs_tol=1e-10`。此helper只接纳具名数值/布尔类型；不从actual文本推断列类型，不把整数或DECIMAL统一转成float，也不改变独立nightly及其他oracle的规则。

比较保持完整行袋和重复次数，NaN规范化后只与NaN匹配，NULL只与NULL匹配，无穷及有符号零保持浮点语义。先按精确列及浮点NULL/NaN位置分组；浮点容差不具传递性，因此不能依赖NaN排序、逐行排序配对、贪心匹配或先抵消相同行。只有完整袋精确相等时直接通过，否则在各组用增广路径检查一一匹配；实现为迭代搜索，避免递归深度限制。该比较器用于小规模参考fixture，不承诺大结果性能，也不提供ORDER BY顺序证明；有序结果仍由各自有序比较入口负责。

`native_query_oracle` 工程检查覆盖大整数单位变异、高精度DECIMAL末位差异、不同精确值被替换为重复行、NaN行袋换序、NULL/无穷、混合精确/浮点列、行宽/数量及非贪心匹配反例。真实 `pg_native_query_grouping_sets` 保留显式 `LEMO_AUDIT_ORACLE_MUTATIONS=1` 探针，以固定DuckDB SQL产生参考并只注入actual；此模式验证比较器拒绝错误及接纳等价行袋，不将注入错误归因于引擎。共享helper的GroupingSets、窗口值、RANGE、聚合和COUNT消费者分别由具名PG专项验证，不能凭单一绿测外推全部SQL。

<a id="legacy-recovery-storage-premise"></a>
### 恢复故障注入的存储前提

`network_concurrent_recovery` 的注册命令显式设置 `LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES=0`，删除选中生产者的旧文件输出；`network_managed_recovery` 显式设置1，按选中摘要删除唯一spill。两者都在子进程启动前固定后端，不依赖未设置时的产品默认值或调用环境。夹具仅接受这两个明确配置，在创建Worker前拒绝其他/缺省配置，避免在错误介质上执行看似有效的故障注入。

两场景保留真实Worker的生产者重算、下游重试期间无关sibling仍运行、原Attempt预算和最终完整结果断言。预算1只使本场景输出确定驻留磁盘，不代表默认512MiB受管输出的驻留/迁移故障已被穷尽；产品默认值保持。此修复是测试故障前提与注册同步，不改变Shuffle恢复或输出权威。

## 6. 按行为选择 SQL 专项

以下是候选入口，不是每次都要运行的整组；实际名称以统一入口 `--list` 为准。协议、规划或 Worker 同时变化时，按第 2 节追加相关契约与真实交接。

| 受影响行为 | 直接相关专项 |
|---|---|
| 标量基数、相关绑定与消费者 | `pg_native_subqueries_scalar`、`pg_native_subqueries_correlation`、`pg_native_subqueries_values`、`pg_domain_adoption`、`pg_native_set_scope` |
| EXISTS、ANY/ALL 与纯表达式相关键 | `pg_native_subqueries_quantified`、`pg_quantified_subquery_any`、`pg_quantified_subquery_all`、`pg_quantified_subquery_routing`、`pg_boolean_exists`、`pg_comparison_exists`、`pg_compound_exists`、`pg_expression_exists` |
| 聚合/FILTER/HAVING 的错误需求 | `pg_aggregate_demand`、`pg_conditional_decimal_avg` |
| VALUES、公共类型与 CAST | `pg_native_values_types`、`pg_native_values_composition`、`pg_native_values_ordering`、相关 `pg_resident_*` 类型专项 |
| 排名、偏移/取值函数及有限前缀 | `pg_fractional_ranking`、`pg_lag_lead`、`pg_lazy_offset`、`pg_window_values`、`pg_window_prefix` |
| 帧、日历表达式及初始化 | `pg_window_frames`、`pg_window_frames_rows_range`、`pg_window_frames_prepared`、`pg_calendar_expression`、`pg_window_initialization` |
| 序列与生成器 | `pg_native_generators_from`、`pg_native_generators_project_set`、`pg_native_generators_composition`、`pg_native_generators_lateral`、`pg_native_generators_prepared`、`pg_native_generators_errors` |
| SQL 内联、ACL 与缓存生命周期 | `pg_native_sql_udf*`、`pg_extension_assessment`、`pg_native_lifecycle`；PG/Portal 变化按需追加 `pg_adapter` 与交接场景 |

C++ 专项入口与主入口使用互斥的 GoogleTest 筛选。Catalyst ingress 的类型、分组、窗口控制和序号生成器场景分别由四个专项执行，主入口覆盖其余场景；旧的二进制模式参数改用标准 `--gtest_filter`。Dataset 的快照、输入绑定、Job 重绑定和位置拒绝保留独立入口，主入口排除这四项；计划校验与 generation 检查分别具名，共享夹具只负责构造输入。SparkPlan 的树执行与并发生命周期统一由 `spark_plan` 执行，旧 `spark_broadcast_cache` 选择器已移除。

生成器与分组扩展的组合由 `pg_grouping_series` 统一维护，覆盖 ROLLUP、CUBE、空输入、重复 grouping sets 和 HAVING，并保留 ROLLUP 的显式编译检查。这五个子用例从 `pg_expression_exists_series_grouping` 迁移到该入口，子用例名保持不变；原表达式入口继续覆盖其余九个聚合与 DISTINCT 场景。

旧的 `pg_sql_udf*` 选择器已移除。使用 `--tests` 时将前缀改为 `pg_native_sql_udf`，后缀和子用例名保持不变。例如用 `--tests pg_native_sql_udf --case strict_input` 选择严格函数的输入场景。`native-sql-udf` 是注册命令传给夹具的内部分组名。扩展协议的 Describe 检查由 `pg_native_sql_udf_protocol` 单独覆盖。

专项覆盖的组合由测试源码与实际断言确定，不把名称相似当成覆盖，也不从历史通过数推导当前能力。未实现的扩展与明确拒绝边界仍需有零交付/无副作用反例。

### 基础 SQL 功能覆盖

本表记录当前源码中的断言入口。新增断言的运行状态为待验证，除非有覆盖对应源码和制品的报告。

| 功能项 | 最小用例位置 | 断言 |
|---|---|---|
| COUNT(*)、COUNT(expr)、COUNT(DISTINCT expr)、FILTER | [`check_basic_aggregates`](../../scripts/pg_resident_values.py) | 单个聚合的结果与公开类型 |
| 核心聚合的 ALL、DISTINCT 与 FILTER | [`check_basic_aggregate_modifiers`](../../scripts/pg_resident_values.py) | COUNT、SUM、AVG、MIN、MAX 分别检查显式 ALL、DISTINCT、FILTER 和 DISTINCT 与 FILTER 同用，断言重复值、NULL 与过滤后的结果 |
| COUNT 的星号、常量与类型化 NULL | [基础聚合用例](../../scripts/pg_resident_values.py) | 四行输入检查星号及常量在默认、ALL 和 DISTINCT 写法下的计数；类型化 NULL 的三种写法始终计零，所有写法在零行输入时也计零 |
| BOOL_AND、BOOL_OR、EVERY 的显式 ALL 与 DISTINCT | [基础聚合用例](../../scripts/pg_resident_values.py) | 每个函数分别检查两种修饰词，在真值混合、只有真、只有假和全 NULL 四组上逐行断言结果，输入含重复真值 |
| 聚合 FILTER 保留无匹配行的分组 | [值语义专项](../../scripts/pg_resident_values.py) | 逐组区分存在普通匹配值、没有匹配行、只有匹配的 NULL 值，核对 COUNT(*)、COUNT(expr) 和 SUM 的结果 |
| 分组 COUNT DISTINCT、AVG、MIN、MAX 的 FILTER | [值语义专项](../../scripts/pg_resident_values.py) | 对每个聚合区分通过筛选的重复值、没有通过筛选的行，以及只有 NULL 参数通过筛选；核对三组均输出及计数或 NULL 结果 |
| 分组 BOOL_AND、BOOL_OR、EVERY 的 FILTER | [值语义专项](../../scripts/pg_resident_values.py) | 分别核对真假混合、没有行通过筛选、只有 NULL 参数通过筛选及筛掉 FALSE 后的结果，四组均输出 |
| 分组标准差和方差的 FILTER 样本数 | [值语义专项](../../scripts/pg_resident_values.py) | 样本和总体版本及 STDDEV、VARIANCE 别名分别核对零、一和两个有效样本；过滤不移除分组，单样本总体统计为零而样本统计为 NULL |
| 分组双参数统计聚合的 FILTER 配对数 | [值语义专项](../../scripts/pg_resident_values.py) | 两种协方差、CORR、REGR_AVGX、REGR_AVGY 和 REGR_COUNT 分别核对零、一和两对有效输入，筛除假或未知谓词的行，且任一参数为 NULL 的输入不参与计算 |
| 聚合 FILTER 的三值谓词 | [`check_basic_aggregate_modifiers`](../../scripts/pg_resident_values.py) | 真、假和 NULL 行分别带不同数值，检查 FILTER 只接受真条件、COUNT(*) 与 COUNT(expr) 的差别，以及恒 NULL 谓词的结果 |
| DISTINCT 聚合先按 FILTER 筛选输入 | [值语义专项](../../scripts/pg_resident_values.py) | 同值行的过滤标志不同，分别筛选真和假后，对 COUNT、SUM、AVG、MIN、MAX 检查各自去重结果，包含 NULL 标志和 NULL 参数 |
| 统计聚合与布尔聚合的 DISTINCT / FILTER | [`check_statistical_aggregate_modifiers`](../../scripts/pg_resident_values.py) | 每个修饰符单独对照固定 DuckDB；输入含重复元组及两侧分别为 NULL 的参数 |
| 十种统计聚合签名的显式 ALL | [基础聚合用例](../../scripts/pg_resident_values.py) | 标准差、方差、协方差、相关和回归逐项对照固定 DuckDB 中的默认写法，输入含重复值及单侧为 NULL 的参数对 |
| 双参数回归聚合按整对去重 | [基础聚合用例](../../scripts/pg_resident_values.py) | 两个坐标分别重复且有一对完全重复，COUNT 和两个均值分别断言 ALL 与 DISTINCT 的固定结果；任意一侧为 NULL 的输入不参与计算 |
| STDDEV、VARIANCE 别名的聚合修饰词 | [`check_statistical_aggregate_modifiers`](../../scripts/pg_resident_values.py) | 两个别名分别检查 ALL、DISTINCT、FILTER 和 DISTINCT 与 FILTER 同用，结果对照固定 DuckDB 的 STDDEV_SAMP 与 VAR_SAMP |
| BOOL_AND、BOOL_OR、EVERY 的 ALL、DISTINCT 与 FILTER | [值语义专项](../../scripts/pg_resident_values.py) | 三种写法独立检查混合真假值、重复值和 NULL；FILTER 排除假值后均返回 true，过滤全部行时返回 NULL |
| COUNT 与 COUNT DISTINCT 的 2–100 参数签名 | [多参数 COUNT 专项](../../scripts/pg_native_query_counts.py) | 现有 2、3、100 参数断言与 4–99 参数逐个计数；中间 DISTINCT 签名同时检验重复元组去重和 NULL 排除，101 参数校验拒绝 |
| COUNT 窗口的 2–100 参数签名 | [`check_count_arities`](../../scripts/pg_native_query_counts.py) | 每个参数个数各有结果列，逐行检查非 NULL 参数计数；101 参数校验拒绝 |
| 100 参数 COUNT 的首尾 NULL | [多参数 COUNT 专项](../../scripts/pg_native_query_counts.py) | 普通聚合、DISTINCT 聚合与窗口分别核对首个或最后一个参数为 NULL 时不计数，完整元组计为 1 |
| 多参数 COUNT 的各个 NULL 位置 | [`check_count_arities`](../../scripts/pg_native_query_counts.py) | 四参数的普通聚合、DISTINCT 聚合和窗口分别核对完整元组计为 1，每个位置单独为 NULL 时计为 0 |
| 双参数 COUNT 的完整元组去重 | [多参数 COUNT 专项](../../scripts/pg_native_query_counts.py) | 两列各自有重复值且存在完全重复的元组，两种参数顺序下默认和 ALL 均计四行，DISTINCT 均计三个元组，单侧 NULL 均排除 |
| 三参数 COUNT 的第三列与空输入 | [多参数 COUNT 专项](../../scripts/pg_native_query_counts.py) | 前两列相同而第三列不同时保留两个不同元组；默认和 ALL 计三行，DISTINCT 计两行，任一列为 NULL 的行排除，三种写法在零行输入时均计零 |
| SUM、AVG、MIN、MAX | [`check_basic_aggregates`](../../scripts/pg_resident_values.py) | 每个函数单独对照固定 DuckDB |
| 窗口 COUNT(expr) 的 14 种公开标量输入 | [值语义专项](../../scripts/pg_resident_values.py) | 累计帧交替加入 NULL 与非空值，逐行核对 COUNT(*) 为 1、2、3、4，COUNT(expr) 为 0、1、1、2，并断言两列均返回 PostgreSQL BIGINT OID |
| COUNT(expr) 与 COUNT(DISTINCT expr) 的 14 种公开标量输入 | [值语义专项](../../scripts/pg_resident_values.py) | 逐类型比较 COUNT(*)、COUNT(expr) 和 COUNT(DISTINCT expr)，覆盖重复非空值与 NULL 混合、全 NULL 和零行；两个不同非空值与重复值、NULL 混合时分别断言总行数 5、非空行数 3、去重计数 2 |
| COUNT、COUNT DISTINCT、SUM、AVG、MIN、MAX 的六种基础数值输入 | [`check_basic_typed_aggregates`](../../scripts/pg_resident_values.py) | 每种类型共用两行非 NULL 和一行 NULL，按位置核对六个聚合的精确值及 PG 返回 OID |
| 六种数值签名的全 NULL 与零行聚合 | [`check_basic_typed_aggregates`](../../scripts/pg_resident_values.py) | 两种输入均产出一行，COUNT(*) 区分行数，按值计数为零，其余聚合为 NULL；返回 OID 保持各自签名 |
| 六种数值签名的聚合 FILTER | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型分别核对带 FILTER 的 COUNT(*)、COUNT、COUNT DISTINCT、SUM、AVG、MIN、MAX，检查保留一个普通值和一个 NULL 或过滤全部行时的结果及列 OID |
| 窗口 MIN / MAX 的五种非数值输入 | [值语义专项](../../scripts/pg_resident_values.py) | TEXT、DATE、TIME、TIMESTAMP 和 TIMESTAMPTZ 逐行检查空帧、全 NULL 帧、单个非空值及两个不同值的最小值与最大值；增加 FILTER 排除较大值，逐行核对窗口仍输出所有输入行 |
| 五种非数值 MIN / MAX 签名的空值与结果类型 | [值语义专项](../../scripts/pg_resident_values.py) | TEXT、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 分别检查混合输入、全 NULL 和零行；FILTER 单独保留另一端点或滤除全部行，逐项核对结果值、PostgreSQL OID 和 SELECT 1 完成标签 |
| TEXT、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 的 MIN / MAX；BOOLEAN、BYTEA、UUID 的 COUNT / COUNT DISTINCT | [`check_basic_non_numeric_aggregates`](../../scripts/pg_resident_values.py) | 单函数固定输入，检查 NULL 排除、微秒精度、时区瞬间及重复值去重 |
| BOOLEAN、BYTEA、UUID 的 MIN / MAX 绑定边界 | [值语义专项](../../scripts/pg_resident_values.py) | 六个调用分别断言 PostgreSQL 17.4 无对应聚合签名并返回 42883，随后同一连接仍可对相同类型执行 COUNT |
| BOOLEAN、BYTEA、UUID 的 COUNT 输入边界 | [值语义专项](../../scripts/pg_resident_values.py) | COUNT 与 COUNT DISTINCT 分别检查混合输入、仅 NULL 和零行；后两种均计零，所有结果的 PostgreSQL 类型均为 BIGINT |
| BYTEA 的等值计数与去重 | [值语义专项](../../scripts/pg_resident_values.py) | 空字节串、单个零字节、两个零字节和共享前缀的其他值分别计数；重复值合并，NULL 不参与计数 |
| UUID 的等值计数与去重 | [值语义专项](../../scripts/pg_resident_values.py) | 标准写法、大写带花括号和无连字符写法合并为同一 UUID，末位不同的值单独计数，NULL 不参与计数 |
| TEXT、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 的 COUNT 输入边界 | [值语义专项](../../scripts/pg_resident_values.py) | COUNT 与 COUNT DISTINCT 分别检查混合输入、仅 NULL 和零行；后两种均计零，所有结果的 PostgreSQL 类型均为 BIGINT |
| 八种非数值类型的 COUNT 窗口 | [值语义专项](../../scripts/pg_resident_values.py) | BOOLEAN、BYTEA、UUID、TEXT、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 分别检查空帧、全 NULL 帧及一条或两条有效输入，另用 FILTER 排除第一个非空值，逐行检查计数为 0、0、0、1；结果类型均为 BIGINT |
| 八种非数值类型的 COUNT 与 COUNT DISTINCT 过滤 | [值语义专项](../../scripts/pg_resident_values.py) | BOOLEAN、BYTEA、UUID、TEXT、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 均检查 FILTER 保留重复值与 NULL 时计数分别为 2 和 1，滤除全部行时计零，核对 BIGINT OID 及 SELECT 1 |
| 窗口聚合的 DISTINCT 绑定边界 | [值语义专项](../../scripts/pg_resident_values.py) | COUNT、SUM 和 BOOL_AND 的单参数 DISTINCT 窗口分别返回 0A000，无行、列描述和完成标签；随后普通 COUNT 窗口仍可查询 |
| 窗口聚合的参数内 ORDER BY | [值语义专项](../../scripts/pg_resident_values.py) | COUNT、SUM、AVG、MIN、MAX 的参数内排序返回 0A000，无行、列描述或完成标签；OVER 内排序的 SUM 正常返回累计结果 |
| 非聚合窗口函数的 FILTER 绑定边界 | [值语义专项](../../scripts/pg_resident_values.py) | ROW_NUMBER、LAG、FIRST_VALUE 分别返回 0A000，无行、列描述或完成标签；聚合窗口 COUNT 使用 FILTER 可得到预期累计计数 |
| 窗口函数在 WHERE、GROUP BY、HAVING 与 JOIN ON 中的绑定边界 | [值语义专项](../../scripts/pg_resident_values.py) | 四个子句内各自调用 ROW_NUMBER 并断言 42P20，随后 SELECT 投影中调用同一函数得到顺序编号 |
| 仅用于 ORDER BY 的窗口函数 | [值语义专项](../../scripts/pg_resident_values.py) | ROW_NUMBER、RANK、DENSE_RANK、NTILE、累计 SUM、LAG 与 LEAD 各自用于降序排序，核对完整行序，且结果描述只包含 SELECT 指定的 INTEGER 列 |
| 命名窗口的未定义引用与重复声明 | [值语义专项](../../scripts/pg_resident_values.py) | 引用未定义名称返回 42704，同名重复声明返回 42P20，随后正确定义 WINDOW 后得到顺序编号 |
| 命名窗口的继承限制 | [值语义专项](../../scripts/pg_resident_values.py) | 重复指定 PARTITION BY、覆盖 ORDER BY 或复制已有帧的窗口均返回 42P20；用 OVER w 直接引用有帧窗口可返回累计结果 |
| 命名窗口继承后补充排序或窗口帧 | [值语义专项](../../scripts/pg_resident_values.py) | 派生命名窗口继承分区并添加排序，核对分区内编号；OVER 内联继承排序并添加 ROWS 帧，核对滑动求和 |
| 普通聚合的参数内 ORDER BY | [值语义专项](../../scripts/pg_resident_values.py) | COUNT、SUM、AVG、MIN、MAX 的参数内排序分别返回 0A000，无行、列描述或完成标签；随后同一连接可正常读取普通 SUM |
| 窗口聚合的显式 ALL | [值语义专项](../../scripts/pg_resident_values.py) | COUNT、SUM、MIN、MAX、BOOL_AND、BOOL_OR 和 EVERY 逐条核对重复输入与 NULL，四行分别返回固定窗口结果 |
| AVG、标准差和方差窗口的显式 ALL | [值语义专项](../../scripts/pg_resident_values.py) | AVG、样本及总体统计函数、STDDEV 和 VARIANCE 别名分别核对重复值按行参与计算、NULL 排除和四行固定结果 |
| 双参数统计窗口的显式 ALL | [值语义专项](../../scripts/pg_resident_values.py) | 样本和总体协方差、相关系数、两个回归均值和配对计数分别检查保留重复配对、排除任一参数为 NULL 的配对，以及五行固定结果 |
| TEXT 空串与空格的计数和去重 | [值语义专项](../../scripts/pg_resident_values.py) | 空串、单个空格、多字节文本和带尾随空格的同一文本分别计数，重复文本合并，NULL 不计数 |
| SUBSTRING 的模式签名边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 普通调用与 FROM 的正则形式、SIMILAR … ESCAPE 形式分别返回 0A000；同一连接仍可使用整数起点和长度截取文本 |
| BYTEA 的 SUBSTRING 标准语法边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 带整数起点的 FROM 和带整数起点及长度的 FROM … FOR 两种 BYTEA 签名分别返回 0A000；同一连接仍可截取 TEXT |
| POSITION … IN 的文本与 BYTEA 签名边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 两种输入各自返回 0A000，随后同一连接使用 STRPOS 查询文本中的第二个字符位置 |
| 本地 SELECT 的 POSITION 文本与 BYTEA 签名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 同一 UTF-8 内容的文本位置按字符计为 3，BYTEA 按字节计为 8；另查零字节、空搜索、未匹配及 NULL，逐条核对 INTEGER OID |
| NUMERIC 的精确计数与去重 | [值语义专项](../../scripts/pg_resident_values.py) | 2⁵³ 与 2⁵³+1 保持为两个不同值；同值不同标度合并，NULL 不计数 |
| REAL 与 DOUBLE PRECISION 的特殊值计数 | [值语义专项](../../scripts/pg_resident_values.py) | 两个浮点类型分别核对正负零去重、重复 NaN 去重、正负无穷分别计数以及 NULL 排除 |
| TIMESTAMPTZ 的等值计数与去重 | [值语义专项](../../scripts/pg_resident_values.py) | 表示同一瞬间的不同时区偏移只计为一个不同值，相差一微秒仍为不同值，NULL 不参与计数 |
| TIME 和 TIMESTAMP 的 MIN / MAX；BYTEA 和 UUID 的 COUNT / COUNT DISTINCT | [`temporal`、`timestamp`、`blob`、`uuid` 专项](../../scripts/test_pg_resident.py) | 现有公开类型的聚合结果对照固定 DuckDB |
| STDDEV_SAMP、STDDEV_POP、VAR_SAMP、VAR_POP | [`check_basic_aggregates`](../../scripts/pg_resident_values.py) | 每个函数单独对照固定 DuckDB |
| COVAR_SAMP、COVAR_POP、CORR、REGR_AVGX、REGR_AVGY、REGR_COUNT | [`check_basic_aggregates`](../../scripts/pg_resident_values.py) | 双参数结果与公开类型，输入含 NULL |
| 双参数统计聚合的参数顺序 | [值语义专项](../../scripts/pg_resident_values.py) | 在含单侧 NULL 的输入上分别交换六个聚合的两个参数；回归横纵分量均值随之交换，协方差、相关系数和配对计数保持一致 |
| 负相关输入的协方差与相关系数 | [值语义专项](../../scripts/pg_resident_values.py) | 对两组反向变化的数值逐项断言样本协方差为 -4、总体协方差为 -2、相关系数为 -1 |
| 零相关输入的协方差与相关系数 | [值语义专项](../../scripts/pg_resident_values.py) | 两个输入列都有方差，逐项断言样本协方差、总体协方差和相关系数均为零 |
| 单侧零方差的协方差与相关系数 | [值语义专项](../../scripts/pg_resident_values.py) | 两组有效配对中仅一列为常量，样本和总体协方差均为零，CORR 两种参数顺序均返回 NaN |
| 零行输入的统计聚合 | [值语义专项](../../scripts/pg_resident_values.py) | 十二种统计聚合逐条检查，COUNT(*) 确认为零行，REGR_COUNT 返回 0，其余返回 NULL，同时逐条核对两个计数列为 BIGINT、其他统计结果列为 DOUBLE PRECISION |
| 六种数值输入的标准差和方差 | [值语义专项](../../scripts/pg_resident_values.py) | 样本与总体版本及 STDDEV、VARIANCE 别名对 SMALLINT、INTEGER、BIGINT、NUMERIC、REAL、DOUBLE PRECISION 分别检查 1、2、3 和 NULL 的聚合结果与 DOUBLE PRECISION OID |
| 单参数统计窗口的 ALL 与 FILTER | [值语义专项](../../scripts/pg_resident_values.py) | AVG、方差和标准差六种写法分别比较完整窗口与过滤后仅含两个相等值的窗口，逐行核对数值及 DOUBLE PRECISION OID |
| 双参数统计窗口的 FILTER 与有效数对 | [值语义专项](../../scripts/pg_resident_values.py) | COVAR_SAMP、COVAR_POP、CORR、REGR_AVGX、REGR_AVGY、REGR_COUNT 逐项检查只剩一对完整输入或无有效输入时的结果及 OID，单边 NULL 不参与计算 |
| REAL 与 INTEGER 输入的双参数统计聚合 | [值语义专项](../../scripts/pg_resident_values.py) | 六种聚合分别核对隐式类型转换、单侧 NULL 排除、结果值及 PostgreSQL 返回类型；REGR_COUNT 为 BIGINT，其余为 DOUBLE PRECISION |
| NUMERIC 与 BIGINT 输入的双参数统计聚合 | [值语义专项](../../scripts/pg_resident_values.py) | 六种聚合分别核对含小数输入的隐式类型转换、单侧 NULL 排除、结果值及 PostgreSQL 返回类型；REGR_COUNT 为 BIGINT，其余为 DOUBLE PRECISION |
| PostgreSQL 入口未开放的回归聚合与窗口 | [值语义专项](../../scripts/pg_resident_values.py) | REGR_SLOPE、REGR_INTERCEPT、REGR_R2、REGR_SXX、REGR_SYY、REGR_SXY 的普通聚合与 OVER () 窗口写法分别返回 0A000，无行、列描述和完成标签；同一连接仍可查询 |
| 无 FROM 的单参数和双参数统计聚合 | [基础查询用例](../../scripts/pg_resident_values.py) | 十二种签名各检查隐含单样本与零样本，区分样本统计的 NULL、总体统计的零、单样本 CORR 的 NaN，以及回归输出与计数，并核对返回 OID 和 SELECT 1 |
| 统计聚合的有效样本数 | [`check_basic_statistical_sample_sizes`](../../scripts/pg_resident_values.py) | 双参数统计分别检查零、一和两对有效样本，排除任意一列为 NULL 的值对；单样本区分样本聚合的 NULL、总体聚合的零与 CORR 的 NaN |
| 单参数统计聚合的全 NULL 输入 | [基础聚合用例](../../scripts/pg_resident_values.py) | 两行输入均为 NULL，采样与总体标准差和方差及其别名均返回 NULL，同时断言 COUNT(*) 为 2 |
| BOOL_AND、BOOL_OR、EVERY | [`check_basic_non_numeric_aggregates`](../../scripts/pg_resident_values.py) | 每个签名单独检查真值加 NULL、假值加 NULL、真假混合、全 NULL 和零行输入；所有场景均核对单行结果、BOOLEAN OID 和 SELECT 1 完成标签 |
| 无 FROM 的 BOOL_AND、BOOL_OR、EVERY | [基础查询用例](../../scripts/pg_resident_values.py) | 三个签名分别核对隐含单行的 TRUE、FALSE、NULL，以及 WHERE FALSE 产生零行后聚合返回 NULL，同时核对 BOOLEAN OID 和 SELECT 1 |
| 无 FROM 的 AVG、MIN、MAX 与 COUNT FILTER | [基础查询用例](../../scripts/pg_resident_values.py) | AVG、MIN、MAX 分别检查隐含单行与 WHERE FALSE 后返回 NULL；COUNT FILTER 对真、假与 NULL 分别断言 1、0、0 |
| 全局聚合的空输入与全 NULL 参数 | [`check_basic_aggregates`](../../scripts/pg_resident_values.py) | 对每个已登记的聚合断言单行输出，区分 COUNT(*)、按值计数和返回 NULL 的聚合 |
| LOWER 与 UPPER 的大小写转换 | [`check_basic_text_functions`](../../scripts/pg_resident_values.py) | 对包含汉字与 ASCII 字母的文本逐项核对转换结果；输入为 NULL 时两个函数均返回 NULL |
| LOWER 与 UPPER 的重音拉丁字母 | [基础文本用例](../../scripts/pg_resident_values.py) | 同一业务文本同时拼接 É 和 é，分别断言两个方向的转换及汉字保留 |
| LOWER、UPPER、REVERSE 的空串输入 | [基础文本用例](../../scripts/pg_resident_values.py) | 对业务列截取得到的空串逐项断言，三个函数均返回空串 |
| LOWER 与 UPPER 的限定名和返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用均核对 ASCII 大小写转换、汉字及四字节字符保留、空串与 NULL；每条返回 TEXT OID |
| 文本长度函数的 INTEGER OID | [公开类型专项](../../scripts/pg_native_query_types.py) | LENGTH、CHAR_LENGTH、OCTET_LENGTH 和 BIT_LENGTH 分别核对两个汉字、加四字节字符的文本、空串及 NULL 输入，逐条检查结果 OID 为 INTEGER |
| LENGTH、CHAR_LENGTH、OCTET_LENGTH、BIT_LENGTH | [基础文本用例](../../scripts/pg_resident_values.py) | 四种长度函数均检查空串为零，含组合重音及四字节字符的文本分别断言 5 个码点、13 字节和 104 位；两个汉字加前后共三个空格时分别断言 5 个码点、9 字节和 72 位 |
| CHARACTER_LENGTH 的业务查询边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 普通和 pg_catalog 限定的 CHARACTER_LENGTH 在业务列上均返回 0A000，无行、列描述或完成标签；业务列使用 CHAR_LENGTH、本地常量使用 CHARACTER_LENGTH 均核对字符数 |
| LENGTH、OCTET_LENGTH 与 BIT_LENGTH 的 BYTEA 签名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 三个函数分别检查含零字节的数据、空字节串和 NULL，区分字节数和位数，并逐项核对 INTEGER 返回 OID |
| 存储列上的 BYTEA 长度 | [BYTEA 专项](../../scripts/test_pg_resident.py) | LENGTH 与 OCTET_LENGTH 读取映射表中的空字节串、五字节二进制值、NULL 和三字节文本载荷，检查结果及 INTEGER OID |
| ASCII、CHR 与四字节 Unicode 字符 | [`check_basic_text_functions`](../../scripts/pg_resident_values.py) | 用汉字和补充平面字符核对码点与字符，另查空串、NULL 及字符数、字节数和位数 |
| ASCII 与 CHR 的 UTF-8 长度边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 分别核对一到四字节编码的交界和 U+10FFFF 的字符值，并检查 ASCII 读回原码点 |
| ASCII 与 CHR 的限定名和返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用均核对四字节字符与码点、NULL 输入及 ASCII 空串返回零；ASCII 返回 INTEGER OID，CHR 返回 TEXT OID |
| CHR 的非法 Unicode 码点 | [基础文本用例](../../scripts/pg_resident_values.py) | 负数、代理区间两端和超出 Unicode 上界的码点分别报 Invalid UTF8 Codepoint，无返回行和完成标签；随后同连接可读取有效字符 |
| 文本函数的 NULL 输入、SUBSTRING 拼写及 STRPOS 边界 | [`check_basic_text_functions`](../../scripts/pg_resident_values.py) | 对严格文本函数逐列检查 NULL，分别校验逗号和 FROM/FOR 截取语法，以及未找到和空搜索串的位置 |
| POSITION 特殊语法与限定名 STRPOS | [基础文本用例](../../scripts/pg_resident_values.py) | 对同一个文本列，POSITION(needle IN text) 返回 0A000，普通与 pg_catalog 限定的 STRPOS 调用均返回第二个字符的位置。语法来源为 [PostgreSQL REL_17_4 gram.y](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/parser/gram.y#L14844) |
| STRPOS 与 REPLACE 的 Unicode 查找和替换 | [基础文本用例](../../scripts/pg_resident_values.py) | STRPOS 按字符返回首次匹配位置，检查跨四字节字符的搜索；REPLACE 检查多次匹配全部替换、删除四字节字符、空搜索串和参数 NULL 传播 |
| STRPOS 与 REPLACE 的返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用均核对结果值和字段 OID，STRPOS 覆盖字符索引、未匹配与 NULL 并断言 INT4，REPLACE 覆盖替换、删除与 NULL 并断言 TEXT |
| LEFT、RIGHT、REVERSE、STRPOS、REPLACE 的 NULL 源列 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用直接读取为 NULL 的业务文本列，断言结果为 NULL，STRPOS 保持 INT4 OID，其余保持 TEXT OID |
| STRPOS 与 REPLACE 区分预组字符与组合序列 | [基础文本用例](../../scripts/pg_resident_values.py) | 同一输入含预组 é 与 e 加组合重音，分别断言查找位置和替换结果，另一种形式仍保留 |
| STRPOS 与 REPLACE 区分 Unicode 大小写 | [基础文本用例](../../scripts/pg_resident_values.py) | 在同一文本中区分 é 与 É，核对精确位置、找不到时的零、重复替换，以及只有不同大小写时原文保持原值 |
| REPLACE 的空源串和重叠匹配 | [基础文本用例](../../scripts/pg_resident_values.py) | 空源串在空和非空搜索串下都返回空串；重叠匹配从左至右只替换非重叠部分，替换产生的文本不再参与匹配 |
| LEFT 与 RIGHT 的长度边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 两个方向均检查零长度与空源串返回空串，正长度超限返回完整文本，负长度的绝对值达到或超过字符数时返回空串 |
| LEFT 与 RIGHT 的 INTEGER 长度上下界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用均核对单字符、负长度、零、最小和最大 INTEGER、NULL 长度；负长度分别核对去掉一端的一个字符和长度耗尽，最小值返回空串，最大值保留完整 UTF-8 文本，所有结果核对 TEXT OID |
| LPAD 与 RPAD 的空源串和等长输入 | [基础文本用例](../../scripts/pg_resident_values.py) | 两个方向均检查空源串用默认空格或多字节填充串生成目标长度，默认及显式填充在等长时保留源串，缩短含四字节字符的文本时保留完整的前两个字符，零和负长度返回空串 |
| LPAD 与 RPAD 的限定名和返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两个方向分别核对普通调用和 pg_catalog 限定调用的默认空格、四字节与重音字符循环填充、默认截短与 NULL 填充，逐项检查 TEXT OID |
| 本地 SELECT 的 LPAD 与 RPAD 空填充串 | [公开类型专项](../../scripts/pg_native_query_types.py) | 填充串显式为空时，扩长和等长返回原串，截短保留指定字符，零长度和空源串返回空串；两种函数逐条核对 TEXT OID |
| REPEAT 的空源串与补充平面字符 | [基础文本用例](../../scripts/pg_resident_values.py) | 含四字节字符的源串重复一次原样返回、重复两次按原顺序拼接；空源串重复两次返回空串，次数为 NULL 时返回 NULL |
| REPEAT 的逐行次数与返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用均从业务行计算正数、零、负数及 NULL 次数，逐行核对多字节重复、空串或 NULL 及 TEXT OID |
| SUBSTRING 的空源串与 NULL 起点 | [基础文本用例](../../scripts/pg_resident_values.py) | 双参数的逗号与 FROM 写法均检查 NULL 起点；空源串的双参数和三参数调用返回空串，但起点为 NULL 时返回 NULL |
| STRPOS 的空源串 | [基础文本用例](../../scripts/pg_resident_values.py) | 对业务列截取得到的空串，分别断言查找非空串返回 0、查找空串返回 1、查找 NULL 返回 NULL |
| BTRIM、LTRIM、RTRIM 的 Unicode 字符集合 | [基础文本用例](../../scripts/pg_resident_values.py) | 三个双参数签名分别检查多字节字符按集合修剪、空集合保持原值、全匹配返回空串，以及只修剪指定端、保留中间同集合字符 |
| BTRIM、LTRIM、RTRIM 的默认修剪字符 | [基础文本用例](../../scripts/pg_resident_values.py) | 三个单参数签名均断言空串和全空格返回空串，单个制表符原样返回 |
| BTRIM、LTRIM、RTRIM 的限定名和返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 每种函数的普通与 pg_catalog 限定调用分别核对默认空格、显式多字节字符集合和 NULL 集合，检查两端修剪差异及 TEXT OID |
| SQL 特殊语法 TRIM 的准入边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 业务列上的默认、定向和显式字符共九种 TRIM 写法返回 0A000；随后 BTRIM、LTRIM、RTRIM 函数调用仍核对文本结果 |
| 本地 SELECT 的 TRIM 语法 | [公开类型专项](../../scripts/pg_native_query_types.py) | 默认、FROM、BOTH、LEADING 和 TRAILING 等九种写法逐条核对空格或四字节字符的修剪结果；NULL 源串与修剪字符均返回 NULL，所有场景核对 TEXT OID |
| REPLACE 的删除和无匹配结果 | [基础文本用例](../../scripts/pg_resident_values.py) | 检查空替换串与找不到目标时的结果 |
| LEFT、RIGHT 与 REVERSE 的四字节字符 | [基础文本用例](../../scripts/pg_resident_values.py) | 核对完整字符反转、正负截取长度及 NULL 长度传播 |
| REVERSE 按 Unicode 码点反转 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用分别处理预组字符与组合重音序列，核对四字节字符完整保留、组合重音按码点移动，并检查 TEXT OID |
| LEFT 与 RIGHT 的四字节字符负长度耗尽 | [基础文本用例](../../scripts/pg_resident_values.py) | 在三个字符的源串上，两种截取方向均检查负长度的绝对值等于三和大于三时返回空串 |
| LEFT 与 RIGHT 的组合字符边界 | [基础文本用例](../../scripts/pg_resident_values.py) | 输入包含 e 与独立组合重音；正长度可在两者之间截取，负长度去掉两个汉字后完整保留组合序列 |
| SUBSTRING(text FOR count) | [基础文本用例](../../scripts/pg_resident_values.py) | 省略 FROM 时从首字符开始，分别核对一个字符、零长度、超出文本长度和 NULL 长度。语法参考 [PostgreSQL REL_17_4 gram.y](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/parser/gram.y#L15724) |
| 本地 SELECT 的 SUBSTRING 负长度 | [基础文本用例](../../scripts/pg_resident_values.py) | 逗号、FROM/FOR 和仅 FOR 三种文本写法均返回 22011，无行、列描述或完成标签；同一连接之后可使用非负长度读取完整字符 |
| SUBSTRING 的 Unicode 起点与长度 | [基础文本用例](../../scripts/pg_resident_values.py) | 对包含四字节字符的文本核对正负起点、零长度和超出剩余字符的长度，逗号与 FROM/FOR 写法均有结果断言；起点正好是最后一个四字节字符或越过末尾一位时，分别检查有无显式长度 |
| SUBSTRING 的 INTEGER 起点与长度边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 本地 SELECT 的逗号与 FROM/FOR 两种写法均核对最小起点、最大起点、最大长度及最小起点搭配最大长度，逐条核对多字节文本截取结果和 TEXT OID |
| 业务列的 SUBSTRING 负长度 | [值语义专项](../../scripts/pg_resident_values.py) | 逗号、FROM/FOR 和仅 FOR 写法的结果逐项与 DuckDB 2.0.0 比较；本地 SELECT 的负长度错误由独立用例覆盖 |
| 修剪、填充和重复函数的可空控制参数 | [基础文本用例](../../scripts/pg_resident_values.py) | 非空文本分别搭配 NULL 修剪字符、NULL 长度、NULL 填充串与 NULL 重复次数，断言相应签名返回 NULL |
| 修剪与填充函数的 NULL 文本输入 | [基础文本用例](../../scripts/pg_resident_values.py) | BTRIM、LTRIM、RTRIM 的单参数和双参数，以及 LPAD、RPAD 的默认和显式填充字符签名，在文本为 NULL 时均返回 NULL |
| LPAD、RPAD、REPEAT 的长度边界 | [`check_basic_text_functions`](../../scripts/pg_resident_values.py) | 用多字节字符核对负数、零、短于或超过原串的长度，检查多字符填充串循环和 SUBSTRING 起点边界 |
| CONCAT 与 CONCAT_WS 的超限和 VARIADIC 形式 | [值语义专项](../../scripts/pg_resident_values.py) | 两个函数的 101 个实参均返回 54023，显式 VARIADIC 数组均返回 0A000，随后普通调用仍可执行 |
| CONCAT 与 CONCAT_WS 的 1–100 参数文本形态 | [`check_basic_concat_arities`](../../scripts/pg_resident_values.py) | 每个参数个数都有独立结果列，检查跳过 NULL、保留空串、插入分隔符及全 NULL 内容 |
| CONCAT_WS 的空分隔符与首尾空串 | [基础文本用例](../../scripts/pg_resident_values.py) | 空分隔符直接拼接，四字节分隔符保留由首尾空串产生的分隔位置；所有内容均为 NULL 时返回空串 |
| CONCAT_WS 的业务列分隔符 | [基础文本用例](../../scripts/pg_resident_values.py) | 使用多字节业务列作为分隔符，核对中间空串增加一个分隔符、连续 NULL 不增加分隔符，以及两个空串只产生一个分隔符 |
| CONCAT 与 CONCAT_WS 的限定名和返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通及 pg_catalog 限定调用核对业务列作分隔符、NULL 分隔符、没有待拼接参数和全 NULL 内容，分别断言空串、NULL 或拼接结果及 TEXT OID |
| CONCAT 与 CONCAT_WS 的非文本标量参数 | [`check_basic_concat_scalar_types`](../../scripts/pg_resident_values.py) | 两个函数分别对照固定 DuckDB，覆盖六种数值类型、真和假、日期、时间、时间戳、带时区时间戳、UUID 及 NULL 跳过 |
| LIKE / NOT LIKE 的 ESCAPE、文本和 BYTEA 的拼接运算符 | [文本用例](../../scripts/pg_resident_values.py)与 [`blob` 专项](../../scripts/test_pg_resident.py) | 默认反斜线、自定义与禁用转义、空值传播、NULL 跳过规则、字节拼接结果及 BYTEA OID |
| LIKE 的连续百分号通配 | [文本用例](../../scripts/pg_resident_values.py) | 检查连续通配位于两端、在中间匹配零字符、字符顺序不匹配及空文本 |
| LIKE / NOT LIKE 的列值 ESCAPE | [基础关系用例](../../scripts/pg_resident_relations.py) | 输入、模式和转义符均来自列，逐行核对字面下划线的命中、未命中、空转义符关闭转义及 NULL 传播 |
| LIKE 通配符、空模式与运算符别名 | [`check_basic_text_functions`](../../scripts/pg_resident_values.py) | 下划线按字符匹配并覆盖补充平面字符；百分号覆盖前缀、后缀和包含匹配，另查大小写、转义百分号、空模式、~~、!~~ 和 NULL 模式 |
| LIKE 下划线匹配组合字符 | [基础文本用例](../../scripts/pg_resident_values.py) | 对比预组 é 与 e 加组合重音，分别用一个和两个下划线核对码点数量，另检查 NOT LIKE 的取反结果 |
| ILIKE、SIMILAR TO 与正则运算符的准入边界 | [前端边界专项](../../scripts/test_pg_resident.py) | ILIKE 的正反写法及 ESCAPE、SIMILAR TO 的正反写法和四种正则运算符均返回 0A000，无结果行、列描述或完成标签；普通 LIKE 随后仍可执行 |
| WHERE 中 LIKE 与 NOT LIKE 的空模式 | [基础关系用例](../../scripts/pg_resident_relations.py) | 空模式只匹配空串，百分号匹配所有非空值和空串；两种模式及其否定均检查 NULL 行被排除 |
| LENGTH(bytea, name) 的编码参数边界 | [BYTEA 专项](../../scripts/test_pg_resident.py) | 对有效 UTF8 字节调用 PostgreSQL 的双参数签名，断言返回 0A000 且无结果、列描述和完成标签；随后单参数版本仍可读取原列 |
| BYTEA 的 LENGTH、OCTET_LENGTH 与 BIT_LENGTH | [BYTEA 专项](../../scripts/test_pg_resident.py) | 逐行核对空字节串、包含零字节的值、256 字节输入及 NULL；前两者返回字节数，BIT_LENGTH 返回位数，三种结果均检查 INTEGER OID |
| BYTEA 拼接的方向与空值 | [`blob` 专项](../../scripts/test_pg_resident.py) | 分别核对前置和后置字节顺序、左侧与右侧的空字节串和 NULL，并逐条检查 BYTEA OID |
| BYTEA 文本输出的 hex 与 escape | [`blob` 专项](../../scripts/test_pg_resident.py) | 同一连接切换 bytea_output 并查询相同数据，分别核对空字节串、任意字节、NULL 和可打印字节，切回 hex 后恢复原输出 |
| 数值绝对值、舍入、取整、符号、余数、极值、NULLIF、根、指数、对数、幂 | [`check_basic_numeric_functions`](../../scripts/pg_resident_values.py) | 每个调用单独比较固定 DuckDB 的结果与公开类型 |
| SQRT 与 CBRT 的分数输入 | [基础数值用例](../../scripts/pg_resident_values.py) | REAL 和 DOUBLE PRECISION 均核对 0.25 的平方根以及 ±0.125 的立方根，并检查 NULL 传播 |
| SQRT、CBRT、EXP 在各数值输入签名上的返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用分别对 NUMERIC、REAL、DOUBLE PRECISION 输入核对单位平方根、负单位立方根、零的指数及 NULL，字段类型均为 FLOAT8 |
| EXP 的负值、零与正值 | [基础数值用例](../../scripts/pg_resident_values.py) | REAL 和 DOUBLE PRECISION 分别核对 −1、0、1 对应的倒数、单位值和正指数值，并检查 NULL 传播 |
| LN、LOG、LOG10 的单位输入 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC、REAL 和 DOUBLE PRECISION 的单参数签名均核对输入为 1 时结果为 0，输入为 NULL 时返回 NULL |
| 单参数 LN、LOG、LOG10 的返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用对 NUMERIC、REAL、DOUBLE PRECISION 输入分别检查对数值 0 和 NULL，并核对 FLOAT8 OID |
| 双参数 LOG 的 NUMERIC 输入和返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用检查底数与真数顺序、小于一的底数、单位真数和任一参数为 NULL，字段类型均为 FLOAT8 |
| ABS 和 SIGN 的基础输入重载、定点取整及截断、MOD 与百分号、双参数 LOG | [`check_basic_numeric_overloads`](../../scripts/pg_resident_values.py) | 单个表达式对照固定数值，接受等值的小数文本表示 |
| ABS 的数值输入与返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用分别检查三个整数类型、REAL、DOUBLE PRECISION 和定点 NUMERIC 的绝对值、NULL 传播及对应字段 OID |
| ABS 与 SIGN 的浮点正零和负零 | [基础数值用例](../../scripts/pg_resident_values.py) | REAL 和 DOUBLE PRECISION 各自检查正零、负零的数值结果均等于零，NULL 继续传播 |
| SIGN 显式转换为 SMALLINT 的结果与字段类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | NUMERIC、REAL、DOUBLE PRECISION 输入均检查普通和 pg_catalog 限定调用，断言负、零、正及 NULL 四种结果和 INT2 OID |
| 12 种一元数值函数的六种输入类型 | [`check_basic_unary_numeric_types`](../../scripts/pg_resident_values.py) | 每个函数分别检查输入 1 和 NULL；覆盖 PG 定型时的必要隐式拓宽 |
| SQRT、CBRT、EXP、对数及符号函数的固定结果 | [`check_basic_unary_numeric_types`](../../scripts/pg_resident_values.py) | 检查零值、负数的立方根、绝对值和符号，以及小于 1 的对数真数；同时检查 NULL 传播 |
| 单参数 LN、LOG、LOG10 的底数 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC 和 DOUBLE PRECISION 分别覆盖三种函数；LN 对 2 和 0.5 返回互为相反数的自然对数；LOG 与 LOG10 对 100 和 0.01 核对十进对数，同时检查业务列为 NULL 时的结果 |
| REAL 输入的根、指数和对数 | [基础数值用例](../../scripts/pg_resident_values.py) | SQRT、CBRT、EXP、LN、LOG、LOG10 各用一条查询核对固定结果与 NULL 传播 |
| SQRT、LN、LOG、LOG10 的默认 IEEE 边界 | [`check_ieee_math_domains`](../../scripts/pg_resident_values.py) | 依据[数学函数绑定合同](../reference/planning-kernel.md#bound-sqrt)，核对负数平方根和对数的 NaN、零对数的负无穷与 NULL 传播 |
| 根、指数和对数函数的浮点特殊值 | [基础数值用例](../../scripts/pg_resident_values.py) | SQRT、CBRT、EXP、LN、LOG、LOG10 分别核对正无穷、负无穷、NaN 与 NULL 的逐行结果 |
| MOD、POWER / POW、双参数 LOG、带精度的 ROUND / TRUNC | [`check_basic_binary_numeric_types`](../../scripts/pg_resident_values.py) | 对照 [PG 17.4 函数表](https://github.com/postgres/postgres/blob/REL_17_4/src/include/catalog/pg_proc.dat)，检查整数和定点取模、定点和浮点幂、定点对数及负精度和 NULL 精度 |
| 双参数 LOG 的小数底数与真数 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC 签名分别检查小数底数对小于或等于 1 的真数，以及大于 1 的底数对小数真数，结果覆盖正整数、零、正负分数和 NULL 传播 |
| 双参数 LOG 的 NULL 传播 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC 底数单独为 NULL、真数单独为 NULL、两者均为 NULL 时分别返回 NULL |
| POWER 与 POW 的零底数及单位指数 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC 和 DOUBLE PRECISION 各自断言零的零次幂为 1、正整数和正分数次幂为 0，以及非空底数的一次幂保留原值；NULL 底数仍返回 NULL |
| MOD 与 % 的负数运算 | [`check_basic_binary_numeric_types`](../../scripts/pg_resident_values.py) | 三种整数类型与 NUMERIC 逐项检查负被除数、负除数、两者皆负及 NULL 传播，余数符号跟随被除数 |
| MOD 与 % 的整除及 NULL 除数 | [基础数值用例](../../scripts/pg_resident_values.py) | SMALLINT、INTEGER、BIGINT、NUMERIC 的两种写法分别断言可整除时余数为零、非空值对 NULL 取余时返回 NULL |
| MOD 与 % 的返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | MOD、pg_catalog.MOD 和 % 分别核对负余数、NULL 除数以及 SMALLINT、INTEGER、BIGINT、NUMERIC 四种结果 OID |
| MOD 与 % 的零被除数及较大除数 | [基础数值用例](../../scripts/pg_resident_values.py) | SMALLINT、INTEGER、BIGINT、NUMERIC 的两种写法均断言零对非零值取余为零，除数绝对值大于被除数时余数保留原被除数及符号 |
| 双参数 LOG 的底数与真数 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC 签名逐项核对底数在 0 和 1 之间时的负结果、分数结果、真数为 1 时的零和两侧 NULL 传播 |
| POWER / POW 的底数与指数边界 | [`check_basic_binary_numeric_types`](../../scripts/pg_resident_values.py) | NUMERIC 和 DOUBLE PRECISION 两种签名分别检查零、负数及小数指数，负底数的奇偶次幂和两侧 NULL 传播 |
| POWER 与 POW 的正负分数指数 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC 和 DOUBLE PRECISION 对 4 与 0.25 分别取 0.5 和 −0.5 次幂，核对平方根及其倒数，并检查 NULL 传播 |
| POWER 与 POW 的返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | NUMERIC 和 DOUBLE PRECISION 签名的普通及 pg_catalog 限定调用均核对平方根、负底数的奇数次幂、任一参数为 NULL 和 FLOAT8 OID |
| ROUND、TRUNC、FLOOR、CEIL / CEILING 的定点与浮点签名 | [`check_basic_rounding`](../../scripts/pg_resident_values.py) | 正负半值区分 NUMERIC 定点舍入、REAL 与 DOUBLE PRECISION 的 ties-to-even（±2.5 舍入到 ±2，±3.5 舍入到 ±4）、向零截断、向下及向上取整；检查单参数形式、别名，以及零、负数、NULL 和超过输入小数位的精度参数；ROUND 另核对正负 1.49 与 1.51 在三个类型上的舍入方向 |
| 单参数 ROUND 与 TRUNC 的 DOUBLE PRECISION 返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用分别核对 ±3.5 舍入为 ±4、向零截断为 ±3、NULL 传播和 FLOAT8 OID |
| 定点 ROUND 与 TRUNC 的精度参数和公开结果 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通与 pg_catalog 限定调用均区分正负小数的舍入和截断，分别核对数值或精度为 NULL，并检查显式 NUMERIC(8,2) 投影的字段 OID |
| TRUNC、FLOOR、CEIL、CEILING 在零两侧的结果 | [基础数值用例](../../scripts/pg_resident_values.py) | NUMERIC、REAL、DOUBLE PRECISION 均用 ±0.25 区分向零、向下和向上取整，并检查 NULL 传播 |
| FLOOR、CEIL、CEILING 的 DOUBLE PRECISION 返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通和 pg_catalog 限定调用分别核对正负小数的取整方向、NULL 传播和 FLOAT8 OID |
| ROUND、TRUNC、FLOOR、CEIL、CEILING 的整数值输入 | [基础数值用例](../../scripts/pg_resident_values.py) | 对 NUMERIC、REAL、DOUBLE PRECISION 分别断言正负整数值保持原值，并核对 NULL 传播 |
| EXTRACT 固定字段、DATE 的 date_part 别名 | [`check_basic_temporal_extract`](../../scripts/pg_resident_values.py)与[日期提取专项](../../scripts/test_pg_resident.py) | DATE 与 TIMESTAMP 日历字段、TIME 与 TIMESTAMP 时钟字段逐项比较，三种输入均检查 NULL；DATE 别名的普通与 pg_catalog 限定调用对每个固定字段均核对结果列名、DOUBLE PRECISION OID 与 SELECT 行数，动态字段另有拒绝断言 |
| DATE_PART 的 TIME 与 TIMESTAMP 输入边界 | [基础日期时间用例](../../scripts/pg_resident_values.py) | 两种输入的 pg_catalog.date_part 调用分别返回 0A000，随后使用 EXTRACT 从相同输入提取小时均返回 12 |
| EXTRACT 的整数年份与小数 epoch 返回类型 | [基础日期时间用例](../../scripts/pg_resident_values.py) | EXTRACT … FROM 与 pg_catalog.extract 均使用同一组输入；DATE 年份断言 INTEGER OID，TIME 和 TIMESTAMP 的 0.125 秒 epoch 均断言 DOUBLE PRECISION OID；另核对 TIME 午夜前一微秒和 TIMESTAMP 纪元前一微秒的值及 DOUBLE PRECISION OID；三种输入均核对 NULL 输入的结果和 SELECT 2 完成标签 |
| pg_catalog.extract 显式函数调用 | [基础时间提取用例](../../scripts/pg_resident_values.py) | 对 DATE、TIME 和 TIMESTAMP 分别显式调用函数，断言年份和含小数的秒数；三个签名均检查字段参数为 NULL 时返回 NULL，字段来自行表达式时返回 0A000 |
| TIME、TIMESTAMP 列的 EXTRACT SECOND | [时间类型专项](../../scripts/test_pg_resident.py) | 直接读取映射表的时间列，与固定 DuckDB 逐行比较微秒精度和 NULL 传播 |
| EXTRACT 的 TIMESTAMPTZ 输入边界 | [时间类型专项](../../scripts/test_pg_resident.py) | 对带时区时间戳列提取 EPOCH 返回 0A000，同一会话随后仍可读取原时间戳 |
| EXTRACT 的 INTERVAL 与 TIME WITH TIME ZONE 输入边界 | [基础日期时间用例](../../scripts/pg_resident_values.py) | 两种输入分别通过 SQL EXTRACT 和 pg_catalog.extract 提取小时，四种调用均返回 0A000；同一会话仍可从 TIME 与 TIMESTAMP 提取字段 |
| pg_catalog.extract 的字段名大小写 | [基础日期时间用例](../../scripts/pg_resident_values.py) | DATE 的 year 以及 TIME、TIMESTAMP 的 second 各自使用小写、大写和首字母大写字段名，核对相同固定结果 |
| EXTRACT 的 DECADE、CENTURY、MILLENNIUM | [基础时间提取用例](../../scripts/pg_resident_values.py) | DATE 和 TIMESTAMP 分别检查 1999 年末、2000 年初与 2001 年初，断言十年、世纪和千年各自在对应年份切换 |
| EXTRACT(QUARTER FROM …) 的四个季度交界 | [基础日期时间用例](../../scripts/pg_resident_values.py) | DATE 和 TIMESTAMP 均核对每个季度最后一天与下一季度第一天，含年末从第四季度切换到第一季度 |
| EXTRACT 的世纪平年与闰年二月边界 | [基础日期时间用例](../../scripts/pg_resident_values.py) | DATE 和 TIMESTAMP 分别用 1900 与 2000 年二月底和三月一日核对 MONTH、DAY、DOY |
| EXTRACT 的 ISO 跨年与小数秒边界 | [`check_basic_temporal_extract`](../../scripts/pg_resident_values.py) | DATE 和 TIMESTAMP 分别核对年末提前进入下一 ISO 周年、年初仍属上一 ISO 周年及第 53 周到第 1 周的切换、纪元前一微秒的 EPOCH、TIME 与 TIMESTAMP 在午夜前的 SECOND、毫秒与微秒字段，以及午夜的秒字段归零 |
| EXTRACT 的整点进位 | [基础日期时间用例](../../scripts/pg_resident_values.py) | TIME 和 TIMESTAMP 均对照 12:59:59.999999 与 13:00:00，逐项核对小时进位和分钟、秒归零 |
| EXTRACT(JULIAN FROM …) | [基础日期时间用例](../../scripts/pg_resident_values.py) | DATE 核对两个整数儒略日，TIMESTAMP 核对跨日和日内时间的 0.75、0.5 小数部分 |
| DATE 的 EXTRACT EPOCH | [基础日期用例](../../scripts/pg_resident_values.py) | 纪元前一天、纪元当天和纪元后一天分别断言 −86400、0 和 86400 秒 |
| DATE、TIME、TIMESTAMP 的 EXTRACT EPOCH 空值传播 | [基础日期用例](../../scripts/pg_resident_values.py) | 三种输入分别由业务行生成类型化 NULL，并断言各自返回一行 NULL |
| EXTRACT 的星期编号、闰年与午夜 | [`check_basic_temporal_extract`](../../scripts/pg_resident_values.py) | DATE 和 TIMESTAMP 逐日核对一周的 DOW 和 ISODOW，星期日分别为 0 和 7；对照 1900 年和 2000 年 3 月 1 日的 DOY，检查午夜 TIME 的 EPOCH 为 0 |
| EXTRACT(DOY FROM …) 的年末与年初 | [基础日期时间用例](../../scripts/pg_resident_values.py) | DATE 和 TIMESTAMP 均核对平年末为 365、闰年末为 366，次年首日归一 |
| ROW_NUMBER、RANK、DENSE_RANK、PERCENT_RANK、CUME_DIST、NTILE | [`check_basic_window_ranking`](../../scripts/pg_resident_windows.py)及[原生窗口专项](../../scripts/pg_native_query_windows.py) | 四行数据独立检查并列名次、累计分布、分区重编号和不均匀分桶；核对返回类型 BIGINT、DOUBLE PRECISION 或 INTEGER 及 SELECT 4 完成标签 |
| 排名窗口的 NULL 并列行 | [基础窗口用例](../../scripts/pg_resident_windows.py) | NULLS FIRST 时两个 NULL 同属首组，逐行核对 RANK、DENSE_RANK、PERCENT_RANK 和 CUME_DIST，包括随后的单行组和并列组 |
| 窗口的 NULL 分区键 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 两个不相邻的 NULL 键归入同一分区，分别逐行核对 ROW_NUMBER、RANK 的分区内重置和 COUNT 的分区大小 |
| 无 FROM 的六种排名窗口 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 六种函数分别断言隐含单行的排名、分布或桶号；WHERE FALSE 去除隐含行后不产出窗口结果 |
| 无排序的排名、单行分区与 NTILE 桶数边界 | [`check_basic_window_ranking`](../../scripts/pg_resident_windows.py) | 无排序时两种排名均为 1；单行分区的 PERCENT_RANK 与 CUME_DIST 分别为 0 和 1；桶数为 1 或超过行数时核对实际桶号 |
| 无 ORDER BY 的排名与累计分布 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 全局及按键分区分别核对 RANK 和 DENSE_RANK 为 1、PERCENT_RANK 为 0、CUME_DIST 为 1，检查每行结果、类型 OID 和 SELECT 4 |
| 排名窗口的单行和零行结果描述 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 六种排名与分桶函数在无 FROM 的隐含单行及 WHERE FALSE 下均核对结果列名、类型，并分别断言 SELECT 1 和 SELECT 0 |
| 取值窗口的零行结果描述 | [基础窗口用例](../../scripts/pg_resident_windows.py) | LAG、LEAD、FIRST_VALUE、LAST_VALUE、NTH_VALUE 对十四种输入类型均断言零行时九列的类型保留，完成标签为 SELECT 0；NUMERIC(12,2) 的有行与零行结果均检查九列保留精度和小数位 |
| NTILE 的零桶、负桶与空输入 | [分布式窗口专项与分区前缀专项](../../scripts/test_pg_resident.py) | 固定负桶交由固定 DuckDB 对照检查；空输入上的零桶核对零行；实际求值到动态零桶时，原生入口断言 XX000，PostgreSQL 对照断言 22014；在原连接将零桶改为合法值后，立即执行并对照结果 |
| NTILE 的分区与 NULL 参数、NTH_VALUE 的 NULL 位置 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 检查每组从第 1 桶开始，桶数或位置为 NULL 时每行返回 NULL；另检查降序 LEAD 区分行内 NULL 和越界默认值 |
| NTILE 与 NTH_VALUE 的 NULL 参数返回类型 | [基础窗口用例](../../scripts/pg_resident_windows.py) | NULL 桶数与 NULL 位置均返回四行 NULL，核对 INTEGER 字段 OID 和 SELECT 4；NTH_VALUE 的值参数为 INTEGER |
| NTILE 等量分桶与排序方向 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 逐行核对四行分成两个等量桶时的升序和降序桶号、四桶各一行及分区内等分，检查 INTEGER OID 和 SELECT 4 |
| 无 FROM 的窗口取值 | [基础窗口用例](../../scripts/pg_resident_windows.py) | LAG 和 LEAD 分别检查一至三参数写法、零偏移和越界默认值；FIRST、LAST、NTH 检查单行、NULL 和越界位置；隐含单行与过滤后的零行均核对 INTEGER 列描述及 SELECT 1 或 SELECT 0 完成标签 |
| LAG、LEAD、FIRST_VALUE、LAST_VALUE、NTH_VALUE | [`check_basic_window_values`](../../scripts/pg_resident_windows.py) | 三行定序输入，包含默认偏移、显式偏移、缺失值默认值、帧内 NULL 与越界位置 |
| LAG / LEAD 与只含当前行的帧 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 两个方向均能读取帧外、分区内的相邻行；已存在相邻行的 NULL 保持原值，只有越过分区边界才返回默认值 |
| LAG / LEAD 的零、负数及 NULL 偏移 | [`check_basic_window_values`](../../scripts/pg_resident_windows.py) | 检查当前行、反向取值及 NULL 偏移；目标行存在但值为 NULL 时保留 NULL，越界才使用默认值 |
| LAG / LEAD 的偏移量达到分区长度 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 三行分区分别使用正负三个位置的偏移，并检查普通值和显式 NULL 两类默认值；所有行均越界并返回给定默认值 |
| LAG / LEAD 的分区首尾和单行分区 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 对交错输入的三个分区分别核对前一行和后一行，跨分区时取默认值，分区内目标值为 NULL 时保留 NULL，单行分区在两个方向都取默认值 |
| FIRST_VALUE、LAST_VALUE、NTH_VALUE 的全分区帧 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 三个分区交错输入，逐行核对各分区的首值、尾值和第二个值；尾行值为 NULL 时保留 NULL，单行分区没有第二个值 |
| 窗口取值函数的 NULLS FIRST 与 NULLS LAST | [基础窗口用例](../../scripts/pg_resident_windows.py) | 对一个 NULL 和两个非空值分别指定空值在前或在后，逐行核对全帧 FIRST_VALUE、LAST_VALUE 及 NTH_VALUE 的第二个值 |
| NTH_VALUE 的帧首、帧尾与越界位置 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 三行全帧检查位置 1 到 4，覆盖帧内 NULL、普通值、末行及越界；累计帧的第三个值只在帧达到三行时出现 |
| FIRST_VALUE、LAST_VALUE、NTH_VALUE 与 EXCLUDE CURRENT ROW | [基础窗口用例](../../scripts/pg_resident_windows.py) | 对前缀帧逐行断言排除当前行后的首值、尾值和第二个值，覆盖空帧、帧内 NULL 和位置越界 |
| FIRST_VALUE、LAST_VALUE、NTH_VALUE 的移动帧 | [`check_basic_window_values`](../../scripts/pg_resident_windows.py) | 检查逐行变化的首值、尾值和第 N 个值，区分帧内 NULL 和尾部空帧；LAST_VALUE 另核对有序默认帧 |
| 五种窗口取值函数的 14 种 PG 可直接声明的输入类型 | [`check_basic_window_result_types`](../../scripts/pg_resident_windows.py) | 用直接投影确定显示值，逐行比较取值位置、NULL 和返回 OID；LAG / LEAD 各检查一至三参数 |
| 窄整数和无符号整数来源的窗口取值 | [`integer-types`](../../scripts/test_pg_resident.py) | 五种来源的 LAG / LEAD 一至三参数、FIRST / LAST / NTH_VALUE，检查边界值、NULL 及 PG OID |
| 命名窗口的引用与复制边界 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 带帧的命名窗口可直接引用；括号内复制、继承时重写分区或排序返回 42P20，未知名称返回 42704。依据 [PostgreSQL 17.4 窗口子句解析](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/parser/parse_clause.c#L2619-L2726) |
| WINDOW 命名窗口与继承窗口 | [`check_basic_window_values`](../../scripts/pg_resident_windows.py) | 检查命名窗口的排序和滑动帧，从基础窗口继承排序或分区；WINDOW 定义和 OVER 子句分别覆盖继承后添加排序 |
| ROWS、RANGE、GROUPS、四种 EXCLUDE 选项 | [`check_basic_window_frames`](../../scripts/pg_resident_windows.py) | 对固定的并列键逐行检查帧内计数，覆盖前置、后置和空帧 |
| ROWS、RANGE、GROUPS 的 PRECEDING 单边帧 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 逐行断言只写帧起点时默认止于 CURRENT ROW，覆盖三个模式的有界偏移及 GROUPS 的无界起点 |
| ROWS、RANGE、GROUPS 的双无界帧 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 有排序时三种模式逐行核对全分区计数；无排序时另外检查 ROWS 和 RANGE 两种显式帧 |
| 无排序键的 RANGE CURRENT ROW 与 EXCLUDE | [基础窗口用例](../../scripts/pg_resident_windows.py) | 四行同为并列行，默认帧与 NO OTHERS 各计四行；CURRENT ROW、GROUP、TIES 分别计三行、零行和一行 |
| 无排序键的完整 ROWS 帧与 EXCLUDE | [基础窗口用例](../../scripts/pg_resident_windows.py) | 对 SUM 分别核对保留全帧、排除当前行、排除全部并列行得到 NULL，以及只保留当前行；完整帧使结果不依赖输入顺序 |
| ROWS CURRENT ROW 的四种 EXCLUDE | [基础窗口用例](../../scripts/pg_resident_windows.py) | 输入含并列排序键；NO OTHERS 与 TIES 保留当前行，CURRENT ROW 与 GROUP 使帧为空，逐行检查 COUNT 和 SUM |
| RANGE 与 GROUPS CURRENT ROW 的四种 EXCLUDE | [基础窗口用例](../../scripts/pg_resident_windows.py) | 两种模式以当前并列组作为帧，分别用二行并列组和单行组核对各排除选项下的 COUNT 和 SUM，包括空帧 |
| 默认窗口帧、单边界 ROWS / RANGE / GROUPS | [`check_basic_window_frames`](../../scripts/pg_resident_windows.py) | 检查无排序时的全分区、升降序的并列键累计及三种单边界写法的逐行计数 |
| RANGE 与 GROUPS 前缀帧的四种 EXCLUDE | [基础窗口用例](../../scripts/pg_resident_windows.py) | 两种帧逐行核对不排除、排除当前行、排除整个并列组、仅排除其他并列行；首个并列组可产生空帧 |
| 窗口帧的排序键和边界顺序要求 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 无排序键的 GROUPS、零个或多个排序键的偏移 RANGE，以及 FOLLOWING 到 PRECEDING 的 ROWS 均返回 42P20；同一会话随后仍能执行合法帧 |
| 双排序键的 RANGE CURRENT ROW 与 GROUPS | [基础窗口用例](../../scripts/pg_resident_windows.py) | 第二排序键区分第一键相同的行，RANGE CURRENT ROW 每行计 1，GROUPS 向前一组的计数为 1、2、2、2 |
| ROWS、RANGE、GROUPS 的同向等偏移帧 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 上下界相等且位于当前行之前时，分别检查单个位置、精确键值和前一个并列组；RANGE 另查精确的后续键值与缺失键产生的空帧 |
| 窗口帧的 CURRENT ROW 与零偏移 | [`check_basic_window_frames`](../../scripts/pg_resident_windows.py) | 三种帧单位分别检查单边界 CURRENT ROW、前后同时为零，以及仅一侧用零偏移而另一侧用 CURRENT ROW；有并列键时 ROWS 只计当前行，RANGE 和 GROUPS 计整个同键组 |
| 同方向窗口边界产生的空帧 | [基础窗口用例](../../scripts/pg_resident_windows.py) | ROWS、RANGE、GROUPS 分别检查 1 PRECEDING 到 2 PRECEDING 和 2 FOLLOWING 到 1 FOLLOWING，语句合法，逐行 COUNT(*) 为零 |
| ROWS、RANGE、GROUPS 的后置窗口帧 | [`check_basic_window_frames`](../../scripts/pg_resident_windows.py) | 用非等距且有并列的键核对有界和无界 FOLLOWING、升降序 RANGE 以及最后一组之后的空帧 |
| ROWS / GROUPS 帧参数、日历 RANGE | [`check_basic_bound_window_frames`](../../scripts/pg_resident_windows.py)与[范围窗口专项](../../scripts/pg_native_query_range.py) | 同一预备语句重绑 0、1，区分按行与按同键组的范围；日期 RANGE 检查闰日和日期间隔 |
| RANGE 的 NUMERIC 与 INTERVAL 参数重绑 | [`check_basic_bound_window_frames`](../../scripts/pg_resident_windows.py) | 每种参数在同一预备语句中从零偏移重绑为正偏移，逐行核对并入数值边界或跨午夜的结果 |
| 窗口帧参数从完整前缀重绑到零 | [基础窗口用例](../../scripts/pg_resident_windows.py) | ROWS、GROUPS 及数值和时间间隔 RANGE 各绑定覆盖全部先前输入的偏移，再重绑零，逐行核对帧扩大和收缩 |
| ROWS 与 GROUPS 的双端帧参数 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 同一预备语句把 PRECEDING 与 FOLLOWING 分别绑定到零或一，检查只扩大左端、只扩大右端和同时扩大时的逐行计数 |
| RANGE 的双端数值与时间间隔参数 | [基础窗口用例](../../scripts/pg_resident_windows.py) | NUMERIC 与 INTERVAL 分别在同一预备语句上重绑两端，逐行核对零偏移、单边和双边扩张，覆盖恰好命中数值边界与跨午夜的时间边界 |
| GROUPS 帧的 NULL 偏移参数 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 同一预备语句绑定 NULL 时按当前并列组计数，随后重绑零并核对相同结果 |
| GROUPS 帧拒绝负偏移后重绑 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 绑定负数时核对非负约束的错误消息、无结果行、列描述或完成标签；同一预备语句重绑零后返回当前并列组计数 |
| BIGINT、REAL、NUMERIC 的 RANGE 偏移 | [`check_basic_window_frames`](../../scripts/pg_resident_windows.py) | 核对 NULL 并列组、恰好命中偏移边界及超出偏移的逐行计数，REAL 和 NUMERIC 使用小数偏移 |
| TIME、TIMESTAMP、TIMESTAMPTZ 的 RANGE 时间间隔 | [`check_basic_bound_window_frames`](../../scripts/pg_resident_windows.py) | 一小时回看范围包含恰好一小时之前的行；覆盖跨日及两个时区偏移表示同一时刻的并列键 |
| 时间间隔 RANGE 的向后看与降序边界 | [基础窗口用例](../../scripts/pg_resident_windows.py) | TIME、TIMESTAMP、TIMESTAMPTZ 分别以升序 FOLLOWING 和降序 PRECEDING 检查同一小时范围，核对边界命中、并列键及间隔超过一小时的结果 |
| 时间类型 RANGE 的微秒边界 | [基础窗口用例](../../scripts/pg_resident_windows.py) | TIME、TIMESTAMP、TIMESTAMPTZ 各用前置与后置一微秒帧，逐行检查距离一微秒的边界行进入帧、距离两微秒的行排除，时间戳覆盖跨日与偏移量 |
| DATE 的日历月 RANGE 边界 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 用闰年一月至三月的月末与月初日期，逐行检查前置和后置一个月的帧计数，覆盖从 31 日偏移到闰年 2 月 29 日 |
| 窗口 SUM、AVG、MIN、MAX 的六种数值输入 | [值语义专项](../../scripts/pg_resident_values.py) | 对 SMALLINT、INTEGER、BIGINT、NUMERIC、REAL、DOUBLE PRECISION 分别累计纳入 NULL、1、2，逐行核对四种聚合的值，并检查 SUM、AVG 的结果类型及 MIN、MAX 保留输入类型的 PostgreSQL OID |
| 数值窗口 COUNT(*) 与 COUNT(列) | [值语义专项](../../scripts/pg_resident_values.py) | 六种数值类型分别累计纳入 NULL、1、2，逐行核对两个计数的差异和 BIGINT 返回 OID |
| 六种数值输入的窗口聚合 FILTER | [值语义专项](../../scripts/pg_resident_values.py) | COUNT(*)、COUNT、SUM、AVG、MIN、MAX 在累计帧中依次遇到 NULL、被过滤的 1 与有效值 2，逐行核对结果及列 OID |
| COUNT、SUM、AVG、MIN、MAX、BOOL_AND、BOOL_OR、EVERY 的聚合窗口及 FILTER | [`check_basic_window_aggregates`](../../scripts/pg_resident_windows.py) | 单函数、无分区键窗口，逐行断言含 NULL 输入上的结果 |
| 无 FROM 的普通、布尔和统计聚合窗口 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 隐含单行逐项核对数值、布尔、样本统计和 FILTER；WHERE FALSE 去除隐含行后，全部聚合窗口均返回零行；单行和零行均核对投影列名、字段 OID 和完成标签 |
| 聚合窗口的空帧 | [`check_basic_window_aggregates`](../../scripts/pg_resident_windows.py) | 排除单行帧的当前行后仍输出每个原始行，计数类返回零，其余数值、布尔和统计聚合返回 NULL |
| 聚合窗口 FILTER 的三值谓词 | [`check_basic_window_aggregates`](../../scripts/pg_resident_windows.py) | 累计帧依次加入谓词为 NULL、假、真的行，逐行核对两个 COUNT、SUM、AVG、MIN、MAX 与三个布尔聚合 |
| BOOL_AND、BOOL_OR、EVERY 的窗口 FILTER 结果类型 | [值语义专项](../../scripts/pg_resident_values.py) | 累计帧先读 NULL，再排除第一个 FALSE，随后纳入 TRUE 和另一个 FALSE，逐行核对结果、BOOLEAN OID 及 SELECT 4 |
| 统计聚合窗口、STDDEV / VARIANCE / EVERY 别名 | [窗口聚合](../../scripts/pg_resident_windows.py)与[普通聚合](../../scripts/pg_resident_values.py) | 标准差、方差、协方差、相关和回归的基础窗口结果；普通聚合别名对照原生函数并校验空输入 |
| 累计统计窗口的 NULL 输入 | [基础窗口用例](../../scripts/pg_resident_windows.py) | 总体与样本方差、标准差逐行核对零个、一个和两个有效值；协方差、回归计数和两个回归均值逐行检查任一参数为 NULL 时排除整对输入 |
| BIGINT、INTEGER、SMALLINT、BOOLEAN、VARCHAR 来源 | [公开类型专项](../../scripts/pg_native_query_types.py) | 单列结果值、列数和 PG 类型 OID；VARCHAR 来源走 PG TEXT 表示，检查实际文本和 NULL |
| TINYINT、UTINYINT、USMALLINT、UINTEGER、UBIGINT 来源 | [`integer-types`](../../scripts/test_pg_resident.py) | 固定边界值与 PG 映射；对最大值检查六种普通比较和两种 NULL 安全比较，UBIGINT 最大值另校验 NUMERIC(20,0) |
| DECIMAL、REAL、DOUBLE、BLOB、UUID、DATE、TIME、TIMESTAMP、TIMESTAMPTZ | [公开类型专项](../../scripts/pg_native_query_types.py) | 文本和二进制参数、结果值、Describe OID；时区时间按同一瞬间比较 |
| TIMESTAMPTZ 的 TimeZone、DateStyle 与 SET LOCAL TIME ZONE | [`temporal` 专项](../../scripts/test_pg_resident.py) | 同一瞬间在 UTC、纽约和上海按会话格式输出；事务内局部切换后，提交恢复 UTC 配置和原结果文本 |
| DATE、TIMESTAMP 的 SET LOCAL DateStyle | [`timestamp` 专项](../../scripts/test_pg_resident.py) | 同一日期和带微秒的时间戳分别断言 ISO/YMD 与 SQL/DMY 文本，回滚恢复配置与两种类型的原输出 |
| 字符串字面量的转义与定界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 逐项断言单引号加倍、E 转义换行、带标签的美元定界保留反斜杠、Unicode 默认及自定义转义符，均返回 TEXT OID |
| 数值字面量的进制、数字分隔与指数 | [公开类型专项](../../scripts/pg_native_query_types.py) | 在业务表单行查询中核对二、八、十六进制，十进制分隔符与超出 INTEGER 的整数，以及指数和省略前导零的小数，逐项检查文本和 OID。语法参考 [PostgreSQL REL_17_4 numerology.sql](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/numerology.sql) |
| 14 种公开标量类型的类型化字面量 | [公开类型专项](../../scripts/pg_native_query_types.py) | 单行查询逐项断言字面量的 SQL 文本结果和协议 OID，包含微秒、跨日时区偏移、非 ASCII 文本与二进制零字节 |
| CAST 和 :: 的 pg_catalog 限定类型名 | [公开类型专项](../../scripts/pg_native_query_types.py) | int2、int4、float4、float8 和 text 分别用两种转换写法核对普通值、NULL 传播及 PostgreSQL OID |
| 六种 PG 数值类型之间的显式 CAST、DATE 与 TIMESTAMP 双向 CAST | [公开类型专项](../../scripts/pg_native_query_types.py) | 六种数值类型两两配对，36 个转换逐一核对非空值、NULL 传播及 OID，包含六个同类型 CAST；另查两个日期转换和定点 typmod |
| 非数值公开类型的同类型 CAST | [公开类型专项](../../scripts/pg_native_query_types.py) | BOOLEAN、TEXT、BYTEA、UUID、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 逐一检查非空值、NULL 和投影类型 OID，带时区时间戳比较同一瞬间 |
| 整数 CAST 的扩宽边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | SMALLINT 转 INTEGER 或 BIGINT、INTEGER 转 BIGINT 各检查源类型最小值、最大值、NULL 和目标类型 OID |
| 整数 CAST 的缩窄边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | INTEGER 转 SMALLINT、BIGINT 转 SMALLINT 或 INTEGER 各核对上下越界拒绝，再重绑最小值、最大值和 NULL，检查结果及目标类型 OID |
| 小数 CAST 转整数的舍入 | [公开类型专项](../../scripts/pg_native_query_types.py) | NUMERIC、REAL、DOUBLE PRECISION 分别转 SMALLINT、INTEGER、BIGINT，逐一核对正负半整数两侧的舍入、NULL 和目标列 OID |
| NUMERIC 参数转换到指定精度和小数位 | [公开类型专项](../../scripts/pg_native_query_types.py) | 正负两侧的舍入进位溢出均报错且无结果行；同一语句随后检查合法边界、正负半值、零、NULL 及 NUMERIC OID 和 typmod |
| PREPARE 的非法 FLOAT 精度 | [公开类型专项](../../scripts/pg_native_query_types.py) | 精度 0 和 54 均返回 22023，且无结果行、列描述或完成标签；同一连接随后仍可用原名称定义并执行合法预备语句 |
| PREPARE 的 FLOAT 和 FLOAT(p) | [公开类型专项](../../scripts/pg_native_query_types.py) | 无精度声明与精度 25、53 返回 DOUBLE PRECISION OID，精度 1、24 返回 REAL OID；各自绑定普通值和 NULL。依据 [PostgreSQL 17 浮点类型](https://www.postgresql.org/docs/17/datatype-numeric.html#DATATYPE-FLOAT) |
| PREPARE 的整数、浮点和定点类型别名 | [公开类型专项](../../scripts/pg_native_query_types.py) | INT2、INT4、INT、INT8、FLOAT4、FLOAT8、DECIMAL 与 DEC 分别绑定普通值和 NULL，核对结果 OID、精确的大整数和 DECIMAL 投影的精度、标度 |
| PREPARE 的 BOOL 别名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 分别绑定 TRUE 和 NULL，核对布尔结果及 BOOLEAN OID |
| PREPARE 的显式时间类型声明 | [公开类型专项](../../scripts/pg_native_query_types.py) | TIME WITHOUT TIME ZONE、TIMESTAMP WITHOUT TIME ZONE 与 TIMESTAMP WITH TIME ZONE 分别绑定带微秒的值和 NULL，核对返回 OID 与带时区值的实际时刻 |
| 日期时间字面量的直接投影 | [公开类型专项](../../scripts/pg_native_query_types.py) | DATE 闰日及三个显式时区声明拼写逐项核对非空值、NULL 和字段 OID，包含午夜前微秒与偏移量换算跨日 |
| DATE 与 TIMESTAMP 转换的午夜边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 双向检查 Unix 纪元和闰月末午夜，也覆盖显式 TIMESTAMP WITHOUT TIME ZONE 拼写；逐项核对微秒截取、NULL 传播与输出 OID |
| 时间类型 CAST 的未开放签名 | [公开类型专项](../../scripts/pg_native_query_types.py) | DATE 转 TIMESTAMPTZ、TIMESTAMP 转 TIME 或 TIMESTAMPTZ，以及 TIMESTAMPTZ 转 DATE、TIME 或 TIMESTAMP，六个调用分别返回 0A000 |
| TEXT 与时间、UUID、BYTEA 的转换边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | TEXT 与 TIME、TIMESTAMP、TIMESTAMPTZ、UUID、BYTEA 的双向转换及 DATE 转 TEXT 分别断言 0A000，无结果行、列描述或完成标签 |
| BIGINT、NUMERIC 与 TEXT 的精确 CAST | [公开类型专项](../../scripts/pg_native_query_types.py) | 核对大于 2⁵³ 的整数和 BIGINT 边界、保留六位定点小数、NULL 传播及返回 OID 与 typmod |
| NUMERIC 缩减精度和小数位 | [公开类型专项](../../scripts/pg_native_query_types.py) | 检查正负半值舍入、最大可表示值、舍入进位导致的溢出、NULL 传播与返回 typmod |
| TEXT 转 DATE、SMALLINT、INTEGER、BIGINT，BIGINT 转 TEXT | [公开类型专项](../../scripts/pg_native_query_types.py) | 逐项检查解析结果、NULL 传播及 PG 返回 OID；错误文本与越界值须拒绝，随后同一会话可读取 NULL 输入 |
| TEXT 与数值类型的转换边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | TEXT 转 NUMERIC、REAL、DOUBLE PRECISION，以及 SMALLINT、INTEGER、NUMERIC、REAL、DOUBLE PRECISION 转 TEXT 分别返回 0A000 |
| TEXT 参数转整数时的符号、前导零和空白 | [公开类型专项](../../scripts/pg_native_query_types.py) | SMALLINT、INTEGER、BIGINT 分别使用预备语句绑定带空白的有符号文本，核对 +00012、-00012、-0 的整数结果及各自类型 OID |
| TEXT 参数转整数的拒绝边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | SMALLINT、INTEGER、BIGINT 对非数字、空串、纯空白、最小值减一和最大值加一均返回错误，且无数据行和完成标签；之后同一预备语句仍可绑定有效值 |
| BIGINT 转 TEXT 的符号与极值 | [公开类型专项](../../scripts/pg_native_query_types.py) | CAST AS 与 :: 分别检查 BIGINT 最小值、最大值、-1、0 和 NULL 的精确文本及 TEXT OID |
| TEXT 转 DATE 的闰年与非法日历日期 | [公开类型专项](../../scripts/pg_native_query_types.py) | 核对 2000 年闰日和纪元前日期，拒绝 1900 年的 2 月 29 日、4 月 31 日和第 13 月；每次拒绝后仍可读取 NULL |
| TEXT 参数转 DATE | [公开类型专项](../../scripts/pg_native_query_types.py) | 同一预备语句绑定合法闰日、NULL 和非法闰日；检查 DATE OID、拒绝时无结果行及报错后有效参数仍可执行 |
| TEXT 参数转 SMALLINT、INTEGER、BIGINT | [公开类型专项](../../scripts/pg_native_query_types.py) | 每种目标类型独立检查最小值、最大值、NULL 和结果 OID；非法文本及超出最大值时报错且无结果行，随后可重新绑定 |
| TEXT 转整数的上下界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 三种整数目标分别检查最小值、最大值、两端各越界一个单位，以及返回 OID 和同一会话的 NULL 输入 |
| 受管 CREATE TABLE、INSERT SELECT、ALTER TABLE ADD COLUMN、DROP TABLE RESTRICT | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 建表后为空，写入后独立读取；逐个添加可空列并检查旧行，删除后查询得到 42P01 |
| 默认 DROP TABLE、显式 RESTRICT 与缺表 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 默认和显式 RESTRICT 返回 DROP TABLE；默认删除后核对 PG 和 Iceberg 都移除表，重复删除返回 42P01，缺表时 IF EXISTS 成功 |
| 受管 DROP TABLE 的 CASCADE、IF EXISTS 与多目标声明 | [删表专项](../../scripts/metadata_drop_sql_cases.py) | 现有受管表上三种声明返回 0A000，多目标声明交换受管表与本地表的顺序分别检查；每次失败均无完成标签，两个表继续可读，Iceberg 表标识与元数据指针保持原值 |
| 受管 CREATE TABLE 与 DROP TABLE 的完成状态 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 建表、删表和缺表时的 DROP IF EXISTS 成功并返回对应标签；拒绝 CREATE IF NOT EXISTS 或直接删除不存在的表时没有完成标签 |
| 缺表时受管 CREATE TABLE IF NOT EXISTS 的拒绝状态 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 普通名称与带引号的混合大小写名称均返回 0A000，无行、列描述或完成标签，并核对 PostgreSQL 和 Iceberg 两侧均未创建表 |
| 受管 DROP TABLE 的名称大小写 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 未加引号的大写限定名成功删除表；之后用原名、大写名称与带引号的精确名称重复删除均返回 42P01，无行、列描述或完成标签 |
| DDL 的 IF EXISTS 与 IF NOT EXISTS | [建表](../../scripts/metadata_create_sql_cases.py)、[加列](../../scripts/metadata_schema_cases.py)与[删表](../../scripts/metadata_drop_sql_cases.py) | ALTER TABLE IF EXISTS 对现有表加列，缺表时两次执行均返回 ALTER TABLE，无结果行或列描述，PostgreSQL 与 Iceberg 目录均不建表；CREATE TABLE IF NOT EXISTS、ADD COLUMN IF NOT EXISTS 和现有受管表的 DROP TABLE IF EXISTS 返回 0A000，且无结果行、列描述或完成标签；目标表缺失时可重复执行 DROP TABLE IF EXISTS，返回 DROP TABLE 标签且两侧目录均无目标表 |
| 已有同名受管表时的 CREATE TABLE | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 普通 CREATE 以原名、未加引号的大写名称或带引号的精确名称建表均返回 42P07，IF NOT EXISTS 返回 0A000；逐项核对没有完成标签，原表的 PostgreSQL OID、Iceberg 表记录和已有行不变 |
| 不同 schema 下的同名受管表 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 两个映射到不同 Iceberg namespace 的 schema 可创建和写入同名表，各自保留不同 PostgreSQL OID、Iceberg 表 ID 和行；删除其中一张不影响另一张的元数据与数据。交换 search_path 后分别以未限定名称写入，核对另一张表的元数据不变；未限定 DROP 也只删除路径中的第一张表。 保持原 search_path 后，未限定读表解析到剩余同名表，并核对 OID 和结果。 |
| CREATE TABLE 的目标 schema | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 现有但未配置映射的 schema 返回 0A000，不存在的 schema 返回 3F000；无完成标签，PostgreSQL 和 Iceberg 中均无新建对象 |
| CREATE TABLE 的六种公开列类型、显式 NULL 与 NOT NULL | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 独立读取 Iceberg Schema 并核对字段类型和 required，PG 空表查询另核对列名、OID 与 NUMERIC typmod |
| 受管 CREATE TABLE 的列默认值、生成与排序规则 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | DEFAULT、存储生成列、标识列及显式 COLLATE 分别返回 0A000；逐项检查 PostgreSQL 和 Iceberg 均无建表记录 |
| 受管 CREATE TABLE 的列名折叠与准入 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 未加引号的 ID 在 PostgreSQL 和 Iceberg 中均为 id；带引号的混合大小写、空格、Unicode 列名及保留名 file_row_number 返回 0A000，两侧均无建表记录 |
| CREATE TABLE 的约束与重复列名 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 命名 NOT NULL，以及列级和表级 PRIMARY KEY、UNIQUE、CHECK、外键均返回 0A000；相同列名、大小写折叠后同名以及精确引用与未加引号的同名列均返回 42701；逐项检查 PG 与 Iceberg 均无建表记录 |
| 受管 CREATE TABLE 的表级修饰词 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | UNLOGGED、显式 USING heap 和 INHERITS 分别返回 0A000，无完成标签，PostgreSQL 与 Iceberg 均无新表 |
| DDL 操作 ID、状态查询与管理权限 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | CREATE 后用 SHOW 读取会话操作 ID，核对状态记录的表 ID 和 applied 结果；独立新连接的 ID 为空，业务读取保留原连接的 ID；普通角色调用状态、恢复或初始化函数返回 42501 |
| CREATE TABLE 的 SMALLINT、REAL、DOUBLE PRECISION、BYTEA、TIME、TIMESTAMP、TIMESTAMPTZ、UUID | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 对照 PG DDL 和 Iceberg 类型映射，核对新表字段和 PG 返回 OID；SMALLINT 映射为 Iceberg integer 和 PG INTEGER |
| CREATE TABLE 的 NUMERIC 精度边界 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 分别建表声明 NUMERIC(1,0) 和 NUMERIC(38,38)，核对 Iceberg 字段精度、标度与可空性，以及 PG 空表查询的列名、类型 OID 和 typmod |
| CREATE TABLE 的 DECIMAL 与 DEC 类型别名 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 两种写法分别声明精度 12、标度 2，核对 Iceberg 字段类型及 PG 空表查询返回的 NUMERIC OID 和 typmod |
| CREATE TABLE 拒绝的 NUMERIC 声明 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 未指定精度、精度超过 38、标度超过精度及负标度分别返回 0A000；无结果或完成标签，PG 与 Iceberg 均无建表记录 |
| ALTER TABLE ADD COLUMN 的 14 种类型及 NUMERIC 精度边界 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 每次添加一列后核对 Iceberg 字段类型与可空性、旧行的 NULL 值和 PG 类型 OID；NUMERIC(1,0)、NUMERIC(12,2) 和 NUMERIC(38,38) 分别核对精度与标度 |
| ALTER TABLE ADD COLUMN 的 DECIMAL 与 DEC 类型别名 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 两种写法分别声明精度 12、标度 2，核对 Iceberg 可空字段、旧行的 NULL，以及 PG 查询返回的 NUMERIC OID 和 typmod |
| 受管 DDL 的 NUMERIC 默认标度 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | CREATE TABLE 和 ALTER TABLE ADD COLUMN 分别声明 NUMERIC(12)，核对 Iceberg 字段与 PG 类型修饰符都保留精度 12、标度 0 |
| ALTER TABLE ADD COLUMN 后写入五种非空值 | [表结构专项](../../scripts/metadata_schema_cases.py) | 新增 BOOLEAN、DATE、NUMERIC、INTEGER、TEXT 后写入三行，核对完成计数，由 PostgreSQL 查询和独立 Iceberg 读者分别逐列断言新值及六条旧行的 NULL；PG 返回描述另查列名、类型 OID 和 NUMERIC(38,6) 的精度与小数位 |
| ALTER TABLE ADD COLUMN 的带引号小写列名 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 用双引号添加和查询 note，核对 Iceberg 字段名、PG 列名与 OID、旧行中的 NULL；同一列也可用未加引号的名字读取 |
| ALTER TABLE ADD COLUMN 的未加引号大写列名 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 以 EXTRA_INTEGER 加列后用小写名读取，核对 Iceberg 字段名和 PG 列描述均为 extra_integer，旧行均为 NULL |
| 受管 ALTER TABLE ADD COLUMN 的完成状态 | [表结构专项](../../scripts/metadata_schema_cases.py) | 实际加列和缺表时的 ALTER TABLE IF EXISTS 均返回 ALTER TABLE，且无结果行或列描述；缺表时省略 IF EXISTS 返回 42P01，重复列和不支持的列声明也返回各自 SQLSTATE；拒绝时无结果行、列描述或完成标签；ADD COLUMN IF NOT EXISTS 还检查已有列的未加引号大写和带引号精确拼写 |
| 受管 ALTER TABLE 混合加列与其他操作 | [表结构专项](../../scripts/metadata_schema_cases.py) | ADD COLUMN 与 DROP COLUMN 或 SET DEFAULT 合在一条语句时，两种顺序均返回 0A000，无行、列描述或完成标签；Iceberg 元数据位置和 PostgreSQL 列定义及默认值保持原样 |
| 加列后的预备语句结果类型 | [表结构专项](../../scripts/metadata_schema_cases.py) | 显式投影继续执行，旧星号投影返回 0A000 且无结果或完成标签；同名重新准备后读取六行，新列为 NULL，列描述与直接查询一致 |
| 受管加列的约束与生成规则 | [表结构专项](../../scripts/metadata_schema_cases.py) | NOT NULL、DEFAULT、存储生成列、标识列、UNIQUE 和 CHECK 分别返回 0A000，无结果、列描述或完成标签；Iceberg 元数据未变，PG 目录无新增列 |
| ALTER TABLE ADD COLUMN 的显式 NULL 与重复列名 | [表结构专项](../../scripts/metadata_schema_cases.py) | 显式 NULL 加列后旧行均为空；用原列名、未加引号的大写列名或带引号的精确列名重复加列均返回 42701；主键、外键、VARCHAR(10)、TIMESTAMP(3)、无精度 NUMERIC 、精度超限的 NUMERIC(39,2)、标度超过精度的 NUMERIC(2,3) 和负标度的 NUMERIC(4,-1) 等不支持的声明返回 0A000；核对每次失败后的 Iceberg 元数据和 PG 列定义 |
| INSERT SELECT 的目标表别名 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | INSERT INTO 表名 AS target 返回 INSERT 0 1，通过后续 SQL 和独立 Iceberg 读者核对写入行；AS TARGET 和 AS "Target" 搭配完整目标列列表和空来源时均返回 INSERT 0 0，表及元数据保持原值，三种写法均核对无结果行或列描述 |
| 受管 INSERT 的 RETURNING 与 ON CONFLICT | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | RETURNING 的星号、单列及表达式，和 ON CONFLICT 的无目标跳过、指定目标跳过及更新均返回 0A000，无结果、列描述或完成标签，表版本和独立读取的数据保持原值 |
| 受管 INSERT 的 OVERRIDING 子句 | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | OVERRIDING SYSTEM VALUE 和 OVERRIDING USER VALUE 分别返回 0A000，表版本和独立读取的数据均保持原值 |
| INSERT SELECT 显式目标列列表 | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | 完整且按表顺序的显式列表成功；部分列与重排返回 0A000，重复列和不存在的列分别返回 42701、42703；每次拒绝均无完成标签，表内容与元数据位置保持原值；隐式列表由内表专项检查 |
| INSERT SELECT 目标列名的引号与大小写 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 未加引号的大写列名与正确大小写的带引号列名均完成零行写入；带引号的大写列名返回 42703 且不改表，正确的带引号列名随后完成三行写入 |
| INSERT SELECT 的投影列数与显式目标列数 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | SELECT 投影比目标列少一列或多一列均返回 42601，无结果行、列描述或完成标签；目标仍为空且元数据位置保持原值。同一矩阵另用 WHERE FALSE 核对零行来源不能绕过部分列、重排、重复列、缺失列及列数校验。 |
| INSERT SELECT 的来源类型与目标列匹配 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | INTEGER 来源直接写 BIGINT 目标返回 0A000，目标仍为空；在 SELECT 中显式转换为 BIGINT 后写入成功；交换两个来源列的别名，断言仍按投影位置写入并逐行对照来源结果 |
| INSERT 的本地输入边界 | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | 单行或多行 VALUES、DEFAULT VALUES 和无业务来源的常量 SELECT 返回 0A000；逐项核对目标表内容及元数据 |
| INSERT SELECT 写入受管表的六种公开列类型 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 写入普通值与可空列的类型化 NULL；通过 SQL 和独立 Iceberg 读者核对两行及已发布的元数据 |
| INSERT SELECT 写入受管表的 SMALLINT 映射列、浮点、二进制、时间与 UUID | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 普通值和类型化 NULL 各写入一行；通过 SQL 和独立 Iceberg 读者核对字节、微秒、时区瞬间与 UUID |
| INSERT SELECT 的零行输入与 NOT NULL 约束 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 空表和已有数据的表分别检查零行输入返回 INSERT 0 0，表内容与元数据位置保持原值；另查后续正常写入的行数，以及向非空键写 NULL 时的拒绝 |
| 受管 UPDATE、DELETE | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 更新或删除指定键并断言命令影响行数，通过独立读者核对数据；零匹配时快照位置保持原值 |
| 空受管表的 UPDATE 与 DELETE | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 新建且尚未写入的表上分别执行等值谓词 UPDATE 和 DELETE，返回 UPDATE 0、DELETE 0，无行或列描述，表仍为空且元数据位置保持原值 |
| 删除受管表最后一行后重新写入 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 单行写入、删除、重新写入分别核对 INSERT 0 1、DELETE 1 和 INSERT 0 1；删除与重写发布不同元数据位置且表 ID 保持原值，SQL 和 Iceberg 读取均核对行数 |
| 受管 DELETE 面向命中行的三种整数类型 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | BIGINT、SMALLINT 和 INTEGER 字面量分别命中实际行，检查 DELETE 完成计数并用独立读者核对只删除目标键 |
| 受管 UPDATE 的相同值与显式 NULL 赋值 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 显式 INTEGER 谓词命中后写入非空值，BIGINT 谓词字面量命中相同值时仍计入影响行数；SMALLINT 谓词字面量命中后写入 NULL，由 SQL 和独立读者核对 |
| 受管 UPDATE 与 DELETE 被拒绝时的客户端返回 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 不支持的 SQL 形态返回 0A000，无结果行、列描述或完成标签；事务中拒绝写入时返回 25006，亦无完成标签，数据与快照均保持原值 |
| 受管 UPDATE 的拒绝条件 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 省略 WHERE、带 RETURNING、修改谓词列、使用依赖行的表达式或同时赋值两列均返回 0A000；逐条检查快照位置和数据 |
| 受管 UPDATE FROM、DELETE USING 与写入前的 WITH | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 附加来源的两种写法与带简单 WITH 的 UPDATE、DELETE 各自返回 0A000，无行、列描述或完成标签，逐项核对快照和数据保持原值 |
| 受管 UPDATE 与 DELETE 的 RETURNING 和标量子查询 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | RETURNING 的单列、星号、带别名表达式及等值谓词右侧的标量子查询逐条返回 0A000，无行、列描述或完成标签，快照和数据保持原值 |
| 零行写入的 RETURNING 边界 | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | INSERT SELECT 的空来源及 UPDATE、DELETE 的无匹配谓词仍拒绝 RETURNING *，返回 0A000，无结果行、列描述或完成标签，表版本与数据保持原样 |
| 受管 UPDATE 与 DELETE 的缺失列 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | UPDATE 的缺失赋值列、UPDATE 和 DELETE 的缺失谓词列均返回 42703，无行、列描述或完成标签，且快照与独立读取的数据保持原值 |
| 受管 UPDATE 与 DELETE 的列名大小写 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 未加引号的大写和带引号的精确列名都完成零匹配写入；带引号的大写赋值列或谓词列返回 42703，所有场景均检查快照和数据保持原值 |
| 受管 UPDATE 与 DELETE 的目标表别名 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 两条写入分别用 AS target 限定等值谓词，核对 UPDATE / DELETE 完成标签和独立 Iceberg 读者返回的数据；指定目标别名后继续用原表名限定谓词，均返回 42P01，无完成标签且快照与数据保持原值 |
| 受管 UPDATE 与 DELETE 的别名大小写 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 不带引号的 TARGET 折叠为小写，带引号的 Target 须精确引用；合法零匹配返回 UPDATE 0 或 DELETE 0，错用未加引号名称返回 42P01；核对无行、列描述及无数据或快照变化 |
| 受管表 TRUNCATE 的准入边界 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 默认、显式 TABLE ONLY，以及单独指定 CONTINUE IDENTITY、RESTART IDENTITY、RESTRICT、CASCADE 的写法均返回 0A000，没有结果、列描述或完成标签；快照位置与独立读取的行袋均保持原值 |
| 受管表 TRUNCATE 的继承标记与多目标 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 显式继承星号及交换两个目标顺序的多目标声明均返回 0A000，无行、列描述或完成标签，受管表快照和数据保持原值 |
| 受管表 MERGE 的准入边界 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 检查匹配后更新或删除、未匹配时插入及显式 BY TARGET、BY SOURCE 的更新和删除，以及三种匹配状态下的 DO NOTHING；均返回 0A000，无行、列描述或完成标签，快照和数据保持原值 |
| 受管 DELETE 的显式整数谓词与拒绝条件 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | BIGINT 字面量删除命中行；用 SMALLINT 字面量重删同一键返回 DELETE 0；省略 WHERE 或带 RETURNING 返回 0A000，快照与数据保持原值 |
| 受管 INSERT、UPDATE、DELETE 的非零完成计数 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | INSERT 核对完成标签中的三行及写后行袋，UPDATE 和 DELETE 从变更前的独立读取计算命中行数，再检查完成标签和变更后的完整行袋 |
| 受管 UPDATE 与 DELETE 的零匹配及谓词写法 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | SMALLINT、INTEGER 和 BIGINT 三种合法等值谓词没有命中时分别返回 UPDATE 0 或 DELETE 0，无行或列描述，快照和数据保持原值；IS NULL、等于类型化 NULL、常量 FALSE / NULL、字面量在左的等值谓词、范围比较及 AND / OR 复合谓词返回 0A000；每次拒绝核对无完成标签且快照和数据保持原值 |
| 预备 INSERT SELECT 的零行执行 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 同一预备语句先写入一行，再绑定无匹配参数，核对 INSERT 0 0、无结果行或列描述，以及快照和独立读取结果仍保持原值 |
| 受管写入命中行时的完成状态 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 预备 INSERT SELECT、等值 UPDATE 和 DELETE 命中行时均核对受影响行数标签，无结果行或列描述，并通过独立读者核对写入结果 |
| 受管 UPDATE 与 DELETE 的 IN、BETWEEN 与空值安全比较 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 两种写入分别检查 IN、BETWEEN、IS NOT DISTINCT FROM 均返回 0A000，无行、列描述或完成标签，快照和数据保持原值 |
| 受管 UPDATE 和 DELETE 的权限 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 分别切换更新列、读取谓词列和 DELETE 权限，检验 42501 与获授权的零匹配写入 |
| 显式事务中的受管 UPDATE 与 DELETE | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 普通与只读事务中对同一个已存在的键执行两种写入，均返回 25006；回滚后核对快照、数据与会话读取 |
| INSERT 权限拒绝的完成状态 | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | 缺少目标表或目标列 INSERT 权限、撤销来源 SELECT 权限、预备写入后撤销权限，均返回 42501 且无命令完成标签 |
| INSERT SELECT 的目标列与来源读取权限 | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | 只授予一个目标列时拒绝，授予两个目标列后允许零行写入，撤销来源 SELECT 后再次返回 42501；核对数据和表版本 |
| 单列 identity 分区建表与追加 | [分区 SQL 专项](../../scripts/metadata_partition_sql_cases.py) | 按键类型定位 `exercise_interleaved_append`、`exercise_date`、`exercise_integer`、`exercise_text`、`exercise_boolean_decimal`、`exercise_temporal_binary_float`、`exercise_time_uuid_smallint`；核对 Iceberg 分区字段、文件中的键和行数，INTEGER 另查单项 `lemo_partition_spec` |
| DATE 的单字段 identity 规格 | [`exercise_date`](../../scripts/metadata_partition_sql_cases.py) | 单列选项和显式 identity 规格分别建表，均核对纪元前后、重复日期及 NULL 的 SQL 行袋和文件分区值 |
| BOOLEAN 与 NUMERIC 的单字段 identity 规格 | [`exercise_boolean_decimal`](../../scripts/metadata_partition_sql_cases.py) | 布尔键和精度 9、18、38 的定点键分别使用两种建表声明，核对精确分区值、重复键、NULL 和完整 SQL 行袋 |
| 时间戳、BYTEA 与浮点的单字段 identity 规格 | [`exercise_temporal_binary_float`](../../scripts/metadata_partition_sql_cases.py) | TIMESTAMP、TIMESTAMPTZ、BYTEA、REAL、DOUBLE PRECISION 各使用两种建表声明，分别核对微秒与时区、空字节串、正负零、NaN、无穷大及 NULL 的分区与查询结果 |
| TIME、UUID 与 SMALLINT 的单字段 identity 规格 | [`exercise_time_uuid_smallint`](../../scripts/metadata_partition_sql_cases.py) | 两种建表声明均核对微秒时间、UUID、SMALLINT 边界和 NULL 对应的文件分区值及查询结果，并确认 SMALLINT 映射为 INTEGER |
| TEXT 与 BIGINT 的单字段 identity 规格 | [分区 SQL 专项](../../scripts/metadata_partition_sql_cases.py) | TEXT 核对长公共前缀、重复键、空串与 NULL；BIGINT 核对有符号上下限及 NULL，均检查 SQL 行袋和文件分区值 |
| 单列分区建表的非法选项 | [受管表生命周期场景](../../scripts/metadata_create_sql_cases.py) | 未知分区列、列名大小写不匹配、缺少分区列的 day、显式 identity 与 month、重复列或 day 选项、单列选项与分区规格混用均返回 0A000，PG 与 Iceberg 均无建表记录 |
| 复合分区规格的语法边界 | [分区 SQL 专项](../../scripts/metadata_partition_sql_cases.py) | 空规格、重复或未知列、尾逗号、不支持的变换、缺右括号、空参数、多个参数及缺分隔逗号均返回 0A000，无结果行或列描述，PG 目录中无该表 |
| 复合分区规格中的列名与空白 | [分区 SQL 专项](../../scripts/metadata_partition_sql_cases.py) | 核对不带引号的大写列名、带引号的精确列名及列名和逗号周围空白；Iceberg 规格和文件分区值保持预期，带引号的大小写不匹配返回 0A000 |
| TIMESTAMP 与 TIMESTAMPTZ 的 day 分区 | [`exercise_day`](../../scripts/metadata_partition_sql_cases.py) | 两种时间戳类型分别使用单列选项和仅含 day 字段的 lemo_partition_spec；检查变换与源字段 ID，按纪元前后及 NULL 核对文件分区键和行数 |
| day 分区的精确时间与范围过滤 | [`exercise_day`](../../scripts/metadata_partition_sql_cases.py) | 两种时间戳类型和两种分区声明分别核对同日不同时间的等值匹配、纪元午夜两侧的范围及 NULL 谓词，断言完整结果和重复次数 |
| 空分区表的查询与文件清单 | [分区 SQL 专项](../../scripts/metadata_partition_sql_cases.py) | DATE identity 与两种时间戳 day 在两种建表声明下均检查初始 COUNT 为零、NULL 谓词返回零行、Iceberg 无数据文件，随后继续核对写入结果 |
| DATE identity 分区表的空追加 | [`exercise_date`](../../scripts/metadata_partition_sql_cases.py) | 两种建表声明各在空表及已有数据时追加零行，检查 Iceberg 元数据位置、行数及原分区文件内容保持原值 |
| DATE identity 分区的等值、范围与 NULL 过滤 | [`exercise_date`](../../scripts/metadata_partition_sql_cases.py) | 两种分区声明分别核对存在及缺失日期的等值过滤、纪元边界两侧的范围过滤及 IS NULL、IS NOT NULL，保留重复行计数 |
| day 分区对源列类型的限制 | [分区 SQL 专项](../../scripts/metadata_partition_sql_cases.py) | DATE、BIGINT 和 TEXT 分别用于单列 day 选项和复合规格的 day 字段，均检查类型错误消息及 PG 目录无建表记录 |
| 两列及三列 `lemo_partition_spec` | [`exercise_multi_partition`](../../scripts/metadata_partition_sql_cases.py) | 核对定义顺序、转换规则和每个分区的行数；空声明、重复字段、未知字段和尾随逗号返回 0A000 |
| 显式分区覆盖 | [`exercise_types` 与 `exercise_day_overwrite`](../../scripts/metadata_partition_overwrite_cases.py) | 覆盖指定分区后核对保留行、新行及提交回执；另查空输入清除、重复清除和超出范围的拒绝 |
| 分区覆盖的 CTE 声明边界 | [`exercise_types`](../../scripts/metadata_partition_overwrite_cases.py) | 错误名称、列别名、显式物化或内联、多列 VALUES 与 SELECT 声明分别返回 0A000；逐项核对分区数据和元数据位置 |
| 仅指定 NULL 分区的覆盖 | [`exercise_types` 的 BIGINT 用例](../../scripts/metadata_partition_overwrite_cases.py) | 替换 NULL 分区后核对非空分区保留；零行输入清空 NULL 分区，重复清空保持元数据位置 |
| SMALLINT 声明的分区覆盖 | [`exercise_types` 的 SMALLINT 用例](../../scripts/metadata_partition_overwrite_cases.py) | 在映射为 INTEGER 的分区列上使用 SMALLINT 字面量指定范围，只替换负边界分区，保留正边界和 NULL 分区 |
| Catalog 表绑定后的 SQL 读取、ALTER FOREIGN TABLE RENAME COLUMN | [目录专项](../../scripts/test_pg_resident_catalog.py) | 检查 Unicode 投影、NULL 行、空匹配、排序及结果列名与 BIGINT、INTEGER、TEXT 的 OID；本地映射改名后按新列名查询 |
| Catalog 表投影的带引号列别名 | [目录专项](../../scripts/test_pg_resident_catalog.py) | 核对 Unicode 和大小写保留的别名、重排后的列顺序、TEXT 与 INTEGER OID 及完整有序结果 |
| ALTER FOREIGN TABLE RENAME TO 与 SET SCHEMA | [目录专项](../../scripts/test_pg_resident_catalog.py) | 改表名或迁移 schema 后旧名称消失，关系 OID 保持原值，新名称仍读取同一 Iceberg 来源；恢复后再次核对结果 |
| DROP FOREIGN TABLE 与重新绑定 | [目录专项](../../scripts/test_pg_resident_catalog.py) | RESTRICT 删除现有映射及缺失映射上的 IF EXISTS 均返回 DROP FOREIGN TABLE，目录查不到映射；此时查询和普通 DROP 均返回 42P01 且无完成标签，重新绑定后仍可读取原 Iceberg 数据 |
| CREATE FOREIGN TABLE 的同名映射与 IF NOT EXISTS | [目录专项](../../scripts/test_pg_resident_catalog.py) | IF NOT EXISTS 首次创建与重复执行均返回 CREATE FOREIGN TABLE，无行或列描述；普通重复创建返回 42P07 且无完成标签，两种重复声明均保留原映射 OID 和 Iceberg 数据 |
| 外部表 CREATE 与 ALTER 的映射选项校验 | [目录专项](../../scripts/test_pg_resident_catalog.py) | 空或超过 256 字节的 source、未知选项及过长 mapping_id 返回 0A000；建表失败后无 PG 关系，修改失败后仍可读取；删除 source 后读取报错，重新添加后恢复 |
| lemo_source_ddl(text,text,text) | [resident PG 集成用例](../../scripts/test_pg_resident.py) | 三个参数分别检查 NULL 传播与空串返回 0A000，普通角色返回 42501；执行生成的带引号表名 DDL 后读取原来源 |
| Catalog 表的星号展开、重排投影与已删除列 | [目录专项](../../scripts/test_pg_resident_catalog.py) | 对比星号展开与显式列顺序的行袋；限定星号核对表别名声明的列名、OID 与有序结果；查询已删除的 Iceberg 字段返回 42703 |
| Catalog 表的行计数与非空值计数 | [目录专项](../../scripts/test_pg_resident_catalog.py) | 分别查询 COUNT(*) 与 COUNT(key)，断言三行中有两个非空键 |
| PREPARE、EXECUTE、DEALLOCATE 与 DEALLOCATE PREPARE | [`check_basic_prepared_statement`](../../scripts/pg_resident_values.py) | 同一语句重绑参数，区分结果为 NULL 和零行；释放后目录中无对应条目，再执行或释放返回 26000 |
| EXECUTE 的表达式实参与零参数语句 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 算术表达式和 SMALLINT 实参分别绑定到 BIGINT 参数并返回对应业务行；给零参数语句传值返回 42601，随后仍可正常执行原语句 |
| pg_prepared_statements 中的 SQL 预备语句生命周期 | [基础预备语句用例](../../scripts/pg_resident_values.py) | PREPARE 后核对名称、BIGINT 参数和 SQL 来源标志，重复执行后保留记录，DEALLOCATE 后从目录移除 |
| pg_prepared_statements 的语句与准备时间 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 核对 statement 保留原 PREPARE 文本、prepare_time 有值，重复 EXECUTE 后两列保持原值 |
| DEALLOCATE 后复用同名预备语句 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 释放 BIGINT 参数语句后用同名重建为 TEXT 参数语句，核对目录签名、文本与 NULL 执行结果，并检查再次释放后目录为空 |
| 预备语句名称的引号和大小写 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 双引号保留混合大小写，无引号折叠为小写；两个名称可共存并返回不同结果，释放小写名称后混合大小写名称仍可执行 |
| PREPARE 的多参数类型推导与编号 | [值语义专项](../../scripts/pg_resident_values.py) | 先出现的占位符为 $2，目录仍按编号列出 TEXT、INTEGER；依次复绑匹配值、不匹配值和两个位置的 NULL，再次复绑原值可读到原行 |
| PREPARE 的显式与推导参数混合声明 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 同一双参数语句分别使用完整类型列表及在两个位置各使用一次 unknown，检查目录均记录 TEXT、INTEGER，并复用相同的 EXECUTE 断言 |
| PREPARE 中重复使用同一参数编号 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 单个 BIGINT 实参同时用于投影与等值谓词，核对重绑、NULL 返回零行，以及多传实参返回 42601 后仍可执行 |
| PREPARE 的参数推导与 EXECUTE 参数校验 | [`check_basic_prepared_statement`](../../scripts/pg_resident_values.py) | 从 BIGINT 谓词推导参数；参数不足及过多返回 42601，非法 BIGINT 文本返回 22P02、布尔实参返回 42804、越界文本返回 22003，随后同一语句可用合法数字文本、整数和 NULL 执行 |
| PREPARE 显式声明但未使用的参数 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 只引用第二个参数时目录仍按顺序列出 TEXT 和 BIGINT，执行仍要求两个实参；首参为文本或 NULL 均只输出第二个实参，缺参返回 42601 |
| PREPARE 跳过未声明的参数编号 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 只引用并显式转换第二个参数时，第一个未声明的参数无法推导，返回 42P18 且不登记语句；声明两个参数后可用相同名称成功准备 |
| LIMIT 与 OFFSET 参数重绑 | [值语义专项](../../scripts/pg_resident_values.py) | 同一预备语句重绑正常值、零、NULL 与到达末尾的偏移；负 OFFSET 返回 2201X，随后可继续使用原语句 |
| FETCH NEXT 与 OFFSET 参数重绑 | [值语义专项](../../scripts/pg_resident_values.py) | 分别预备 ONLY 和 WITH TIES，重绑正常值、零、NULL 与末尾偏移，核对并列行处理；负行数与负偏移分别返回 2201W 和 2201X，之后原语句仍可执行 |
| FETCH 的表达式和 NULL 行数、OFFSET 表达式 | [基础关系用例](../../scripts/pg_resident_relations.py) | 用固定的三行有序结果逐项检查计算出的 FETCH 行数、NULL 行数保留全部行、计算出的 OFFSET 跳过前两行 |
| FETCH NEXT 的 NULL 行数与 OFFSET | [公开类型专项](../../scripts/pg_native_query_types.py) | ONLY 与 WITH TIES 均检查 NULL 不限制剩余行数，跳过首行后保留两个重复值和末行，偏移到末尾时返回零行 |
| LIMIT、OFFSET、FETCH FIRST / NEXT ONLY | [基础关系用例](../../scripts/pg_resident_relations.py) | 检查 LIMIT 的零、NULL、ALL 和超出行数，OFFSET 的零、NULL、等于与超过行数，以及 FETCH 的默认一行、零行和显式多行 |
| FETCH FIRST / NEXT ROWS 的省略行数 | [公开类型专项](../../scripts/pg_native_query_types.py) | FIRST 和 NEXT 均使用复数 ROWS 且省略行数，OFFSET 后 ONLY 返回一行，WITH TIES 返回两条同键行 |
| OFFSET 的单数 ROW 与 FETCH NEXT 的子句顺序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 单独 OFFSET 1 ROW 跳过首行；FETCH 写在 OFFSET 前仍先跳过再截取；FETCH 行数超过可用行数时返回全部可用行 |
| 重名 PREPARE、DEALLOCATE ALL | [`check_basic_prepared_statement`](../../scripts/pg_resident_values.py) | 重名定义返回 42P05，原语句仍可执行；批量释放后两个语句均返回 26000，空会话重复释放成功 |
| DEALLOCATE ALL 的目录清理 | [基础预备语句用例](../../scripts/pg_resident_values.py) | 批量释放前目录显示两个零参数语句及空参数列表，释放后两条记录均消失，重复释放仍无结果行 |
| PREPARE、EXECUTE 与 DEALLOCATE 的命令完成状态 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | PREPARE 与 DEALLOCATE 返回各自命令标签，EXECUTE 对有结果和空结果分别返回 SELECT 1 与 SELECT 0 |
| DEALLOCATE PREPARE 的可选关键字 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 带 PREPARE 的释放写法返回 DEALLOCATE，随后 EXECUTE 与重复释放均返回 26000 |
| 带引号的预备语句名 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 不带引号的同形名称执行与释放均返回 26000；按原大小写引用仍可执行，带引号释放后不再可执行 |
| 事务内 PREPARE 与事务结束后的 EXECUTE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 提交和回滚各自检查事务内创建的预备语句仍能重绑参数读取业务表，释放后返回 26000 |
| 事务内 DEALLOCATE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 事务内释放已执行的预备语句，分别在提交和回滚后检查目录中仍无该语句，EXECUTE 返回 26000 |
| 保存点回滚后的 PREPARE 与 DEALLOCATE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 回滚到定义前的保存点，语句仍能由目录找到并执行；回滚到释放前的保存点，语句仍已释放且 EXECUTE 返回 26000 |
| SQL 预备语句的连接隔离 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两连接可各自定义同名语句并返回不同结果，pg_prepared_statements 仅显示本连接的记录，一侧 DEALLOCATE 后仅该侧记录移除且 EXECUTE 返回 26000 |
| DISCARD TEMP、TEMPORARY 与 SEQUENCES | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | TEMP 与 TEMPORARY 均返回 DISCARD TEMP，SEQUENCES 返回 DISCARD SEQUENCES；均无结果行和列描述，原预备语句仍可执行，原会话分区数仍可读取 |
| DISCARD SEQUENCES 的当前序列值 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 临时序列先取得 5，清理后 CURRVAL 返回 55000；NEXTVAL 继续返回 6，并重新建立当前值 |
| DISCARD TEMP 和 TEMPORARY 清除临时对象 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种写法分别移除当前连接中的临时序列，并核对已有业务表仍可读 |
| 显式事务内的 DISCARD ALL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 事务内返回 25001，无结果或完成标签；回滚后原预备语句和会话设置仍可用，随后再核对事务外 DISCARD ALL 的清理效果 |
| 显式事务内的 DISCARD PLANS | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 在只读事务内返回 DISCARD PLANS 完成标签，无结果列或结果行；预备语句仍可执行，会话分区数保持原值 |
| DISCARD PLANS 与 DISCARD ALL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | DISCARD PLANS 后原预备语句仍可执行且保留会话分区数；DISCARD ALL 核对完成标签，清除预备语句并恢复分区数、批次行数和字节数，连接仍可直接查询业务表 |
| current_setting 与 set_config | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 未知设置返回 NULL 或 42704；逐项核对事务中和结束后的当前值，局部设置在提交或回滚后恢复，会话设置随提交保留、随回滚撤销 |
| set_config 的未知设置与无效赋值 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 局部与会话模式分别检查未知设置返回 42704、分区数越界返回 22023，随后 SHOW 仍返回原会话值 |
| set_config 的 NULL 值恢复默认设置 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 局部模式返回默认值，提交与回滚后均重新显现会话值；会话模式返回默认值，后续 SHOW 仍返回默认值 |
| set_config 的 NULL is_local | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 第三个参数为 NULL 时按会话模式赋值，事务内立即可见，提交保留、回滚恢复原值；同时核对 SHOW 和 current_setting |
| set_config 的 NULL 设置名 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 设置名为 NULL 时，is_local 分别传入 TRUE、FALSE 与 NULL 均返回 22004；每次错误后 SHOW 仍返回原会话值 |
| current_setting 的单参数与双参数签名 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 已知设置在省略 missing_ok、传 true 和传 false 时返回相同值；未知设置仅在传 true 时返回 NULL，其余两种调用返回 42704 |
| current_setting 的 NULL 参数 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 已知和未知设置的 missing_ok 为 NULL 时均返回 NULL；设置名为 NULL 时，单参数与带 TRUE 或 FALSE 的双参数调用也返回 NULL |
| SHOW、SET、RESET 的未知设置名 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 对同一个未知的非限定设置名逐项断言 42704，无数据行、列描述或完成标签，随后仍能读取已知设置 |
| SHOW ALL 的公开设置 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 分区数和结果批次行数各出现一次，并返回名称、当前值和描述；RESET ALL 后重新核对初始值与描述 |
| 查询分区与结果批次的整数设置 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 分区数、批次行数与批次字节数分别检查最小值和最大值；越界值、非数字与小数返回 22023，无数据行、列描述或完成标签，保留当前值；随后合法赋值成功，RESET 恢复初始值 |
| RESET ALL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 同时恢复分区数和结果批次行数，原预备语句仍可执行并返回预期结果 |
| SMALLINT、INTEGER、BIGINT、BOOLEAN、TEXT、NUMERIC、REAL、DOUBLE PRECISION、BYTEA、UUID、DATE、TIME、TIMESTAMP、TIMESTAMPTZ 参数 | [`check_basic_bound_types`](../../scripts/pg_native_query_types.py) | 每种类型独立使用 SQL PREPARE / EXECUTE，检查普通值、NULL、结果 OID；定点投影另查 typmod，带时区的结果比较同一瞬间 |
| SQL EXECUTE 的结果列别名与文本格式 | [公开类型专项](../../scripts/pg_native_query_types.py) | 所有基础绑定类型及别名分别以普通值和 NULL 执行，核对结果描述保留投影别名 v 且格式码为 0 |
| SQL EXECUTE 返回零行的结果描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | 同一预备查询绑定匹配值和 NULL，分别核对 SELECT 1 与 SELECT 0，结果描述保持一致 |
| 排序、分页、集合运算、五种基础 JOIN 与 USING | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 每种形态逐条断言顺序、重复次数、匹配行或未匹配行；分页包含零、NULL、ALL 和越过末尾 |
| ORDER BY 的输出别名、列序号、隐藏键及表达式 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 比较完整有序结果；输出名与来源列同名时验证排序绑定到输出表达式 |
| 多列 ORDER BY 的混合方向与次键 NULL 位置 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 主键相同的行按次键重排，分别核对 ASC/DESC 和 DESC/ASC 以及次键 NULLS LAST/FIRST 的完整行序 |
| OPERATOR(pg_catalog.…) | [基础关系用例](../../scripts/pg_resident_relations.py) | 在业务表上分别核对二元加法、一元负号与等值筛选 |
| 六种整数比较运算符的普通与限定写法 | [公开类型专项](../../scripts/pg_native_query_types.py) | 等于、不等于和四种有序比较分别核对相等、大于、小于及右侧 NULL 时的结果，逐条检查 BOOLEAN OID |
| ORDER BY USING < 与 USING > | [基础关系用例](../../scripts/pg_resident_relations.py) | 用含 NULL 的三行分别核对内置排序运算符的方向与显式 NULL 位置 |
| ORDER BY USING 的限定运算符与默认 NULL 位置 | [基础关系用例](../../scripts/pg_resident_relations.py) | 通过 OPERATOR(pg_catalog.<) 和 OPERATOR(pg_catalog.>) 分别断言升序、降序及各自默认的 NULL 位置 |
| ORDER BY 主键为 NULL 时的次级排序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 分别检查 NULLS FIRST 和 NULLS LAST，断言主键同为 NULL 的两行仍按第二列降序排列 |
| ORDER BY 的双列输出序号 | [基础关系用例](../../scripts/pg_resident_relations.py) | 先按输出第 2 列排序，再用第 1 列打破并列，两种方向组合分别核对列位置和 NULL 位置 |
| 普通 SELECT 的 ORDER BY 序号边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两列输出用负一、零或三排序时返回 42P10，且无行、列描述或完成标签；序号一和二按不同列产生不同的完整行序 |
| 普通 SELECT 的 ORDER BY 重名输出 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两个同名输出使用同一表达式时可按名称排序，使用不同表达式时返回 42702 且无行、列描述或完成标签；改用序号可排序 |
| SELECT DISTINCT 按已投影表达式排序 | [公开类型专项](../../scripts/pg_native_query_types.py) | 分别按原表达式、输出别名和输出序号降序排序，核对非空结果去重及 NULL 合并为一行并排在末尾 |
| BOOLEAN 与 BYTEA 的基础排序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 升降序分别核对 FALSE、TRUE 和 NULL 的顺序，以及空字节串、二进制前缀与较长值的顺序 |
| DATE、TIME、TIMESTAMP、TIMESTAMPTZ 与 UUID 的基础排序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 升降序分别核对默认 NULL 位置及非空顺序，包含闰日、微秒差异、跨纪元时间戳和按实际瞬间排序的不同偏移量 |
| 六种公开数值类型的基础排序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 各类型检查升降序与默认 NULL 位置，涵盖整数边界值、超过双精度整数精确范围的相邻 BIGINT，以及正负小数 |
| TEXT 的基础升降序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 逐行断言空串、大小写 ASCII 字母、Unicode 文本及其扩展前缀的顺序，并核对默认 NULL 位置 |
| ORDER BY 的 14 种公开标量键 | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型用两个不同非空值和两个 NULL，逐行核对 ASC 与 DESC 方向及默认 NULL 位置 |
| ORDER BY 的默认及显式 NULL 位置 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 两个非空值加一个 NULL，分别核对升降序默认位置与 ASC/DESC 搭配 NULLS FIRST/LAST 的完整行序 |
| 业务列显式 COLLATE 的准入边界 | [前端边界专项](../../scripts/test_pg_resident.py) | 投影表达式和 ORDER BY 键上的显式 COLLATE "C" 分别返回 0A000，随后同一连接可按默认 C 排序规则查询原列 |
| C 排序规则下的文本顺序 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 默认 C locale 夹具中检查 ASCII 大小写和 Unicode 文本的排序 |
| 客户端结果列名 | [原生查询专项](../../scripts/pg_native_query_core.py) | 逐列解析 PG RowDescription；核对大小写、内嵌引号、Unicode 和重复列名的位置及各自的值 |
| 无表来源的九种集合运算写法 | [基础查询用例](../../scripts/pg_resident_values.py) | UNION、INTERSECT、EXCEPT 的默认、显式 DISTINCT 和 ALL 形式分别对照两侧常量相等和不等时的有序结果，检查去重、保留重复和零行 |
| 集合运算的 14 种公开标量输入 | [值语义专项](../../scripts/pg_resident_values.py) | 左侧的同值和 NULL 各两行，右侧各一行；逐类型核对 UNION、INTERSECT、EXCEPT 的默认、显式 DISTINCT 和 ALL 形式的行袋 |
| 集合运算的 NULL 与重复行 | [`check_basic_set_nulls`](../../scripts/pg_resident_relations.py) | UNION、INTERSECT、EXCEPT 分别检查省略修饰词、显式 DISTINCT 和 ALL，共用固定输入核对 NULL 匹配及输出重复次数；NULL 匹配场景参考 [Spark 4.0.1 except.sql](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/resources/sql-tests/inputs/except.sql) |
| 集合运算的空分支 | [`check_basic_set_nulls`](../../scripts/pg_resident_relations.py) | UNION、INTERSECT、EXCEPT 及各自显式的 DISTINCT 和 ALL 形态独立检查左空、右空、两侧都空；断言 NULL 和重复次数 |
| 多列集合运算 | [`check_basic_set_nulls`](../../scripts/pg_resident_relations.py) | UNION、INTERSECT、EXCEPT 及各自显式的 DISTINCT 和 ALL 形式检查整行匹配、含 NULL 的行及重复次数；同一行在左右侧分别出现三次和两次 |
| UNION ALL 的分支 LIMIT 与结果 LIMIT | [基础关系用例](../../scripts/pg_resident_relations.py) | 括号内排序和 LIMIT 只裁剪左分支，右分支仍输出；末尾 ORDER BY 和 LIMIT 则作用于合并后的结果 |
| 集合运算优先级和显式括号 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | INTERSECT 优先于 UNION，UNION 和 EXCEPT 同级从左结合；加括号后核对不同的有序结果 |
| 九种集合运算写法的公共类型和输出名 | [`check_basic_set_result_types`](../../scripts/pg_native_query_types.py) | 九种写法分别用 SMALLINT 与 BIGINT、REAL 与 DOUBLE PRECISION 检查两种分支顺序的结果行、首分支列名、目标 OID 和 SELECT 完成计数，包含空结果；UNION ALL 另查空分支和 NULL 行 |
| 集合运算空分支的公共类型与列名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 九种写法使用 SMALLINT 和 BIGINT 分别检查左空、右空与双空；结果始终使用左分支列名和 BIGINT OID，并核对行与 SELECT 完成计数 |
| 集合运算的未定型 NULL | [公开类型专项](../../scripts/pg_native_query_types.py) | 九种写法检查两侧未定型时的 TEXT OID，以及显式 BIGINT 分别置于左右分支时的 BIGINT OID；核对 NULL 的并集重复数、交集和空差集、左列名及完成计数 |
| 集合运算的未定型字符串 | [公开类型专项](../../scripts/pg_native_query_types.py) | 九种写法中字符串字面量置于任一分支时，合法数字转换为 BIGINT 并核对结果及列描述，非法数字返回 22P02 且无行、列描述或完成标签 |
| 多列集合运算的公共类型与输出名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 九种写法逐列核对整数和浮点扩宽、首分支列名及列顺序，并核对结果行和完成计数，包含空差集 |
| 集合运算的整数与定点公共类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | UNION、INTERSECT、EXCEPT 的默认、DISTINCT 和 ALL 写法均双向混合 BIGINT 和 NUMERIC(20,2)，核对大于 2⁵³ 的整数及相差 0.5 的小数在并集、空交集、差集中的结果和 NUMERIC OID |
| 集合运算保留相同的 NUMERIC 精度和小数位 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两侧均为 NUMERIC(8,2)，九种写法核对数值、NUMERIC OID 和 typmod，包含返回零行的差集 |
| 集合运算的混合 NUMERIC 精度和小数位 | [公开类型专项](../../scripts/pg_native_query_types.py) | NUMERIC(8,2) 和 NUMERIC(8,3) 按两种分支顺序执行九种写法，逐项核对数值和 NUMERIC(9,3) 的结果描述，含零行差集；精度合并依据 [DuckDB v1.4.3](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/types.cpp#L1110-L1126) |
| 集合运算区分混合小数位的相邻值 | [公开类型专项](../../scripts/pg_native_query_types.py) | 1.25 与 1.251 交换分支后分别执行九种写法，断言并集保留两值、交集为空、差集保留左值，结果列描述仍为 NUMERIC(9,3) |
| 集合运算的 DATE 与 TIMESTAMP 公共类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 日期与同日午夜时间戳交换两侧后分别执行九种写法，核对日期扩宽到午夜、结果 OID 为 TIMESTAMP，以及包含零行的完成计数 |
| TIMESTAMPTZ 集合运算按时刻比较 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两个不同日期和偏移量的输入表示同一微秒，九种写法核对并集去重、交集匹配、差集为空，以及 TIMESTAMPTZ OID 和完成行数 |
| 集合运算的浮点 NaN 与正负零 | [公开类型专项](../../scripts/pg_native_query_types.py) | REAL 与 DOUBLE PRECISION 各检查两侧 NaN 以及负零对正零，九种写法逐项核对行数、值、结果 OID 和完成计数 |
| 集合运算按结果列序号排序 | [基础关系用例](../../scripts/pg_resident_relations.py) | UNION、INTERSECT、EXCEPT 的默认、显式 DISTINCT 和 ALL 形式均检查 ORDER BY 1 DESC NULLS LAST，核对重复值和 NULL 的完整顺序 |
| 集合运算按两个结果列序号排序 | [基础关系用例](../../scripts/pg_resident_relations.py) | 九种写法用 ORDER BY 1 DESC,2 DESC NULLS FIRST 逐项断言完整行序，覆盖首列并列、第二列含 NULL 及重复行 |
| 集合运算结果的 LIMIT 与 OFFSET | [基础关系用例](../../scripts/pg_resident_relations.py) | 九种写法均对合并后的结果排序，再跳过一行并最多返回两行，覆盖完整页、不足一页及偏移后无行 |
| 集合运算结果的 FETCH WITH TIES | [基础关系用例](../../scripts/pg_resident_relations.py) | 九种写法分别在偏移零行和一行后取一行并扩展并列组，核对结果首组的 NULL 与重复次数 |
| 集合运算分支内的 ORDER BY 与 LIMIT | [基础关系用例](../../scripts/pg_resident_relations.py) | 两个带括号的分支按各自方向排序并各取两行，再执行九种集合运算；断言完整输出、重复次数与空差集 |
| 九种集合运算写法的 ORDER BY 绑定边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 末尾排序引用第二分支别名、越界序号、新表达式、分支表限定名或重名输出列，分别返回 42703、42P10、0A000、42P01、42702，无结果行、列描述或完成标签 |
| 九种集合运算写法的命令完成计数 | [公开类型专项](../../scripts/pg_native_query_types.py) | 核对 PostgreSQL 返回的 SELECT 行数与结果一致，包含零行；列数或类型绑定出错时不发送命令完成标签 |
| 集合运算的列数和类型绑定错误 | [`check_basic_set_result_types`](../../scripts/pg_native_query_types.py) | 九种写法分别检查较宽分支在左或在右均返回 42601，首列或第二列的 BIGINT 与 BOOLEAN 不兼容均返回 42804；核对无行、无列描述及同一连接恢复读取 |
| NATURAL JOIN、FULL JOIN USING、USING 别名、NULL 安全连接键 | [`check_basic_relations`](../../scripts/pg_resident_relations.py)与[连接专项](../../scripts/test_pg_resident.py) | 检查合并列顺序、保留侧键、空匹配补 NULL 及 NULL 键匹配 |
| JOIN USING 两侧键均为 NULL | [基础关系用例](../../scripts/pg_resident_relations.py) | 四种连接逐行核对合并键与负载列；NULL 键不匹配，左、右和全外连接按保留侧独立补 NULL |
| JOIN USING 两侧重复键 | [基础关系用例](../../scripts/pg_resident_relations.py) | 四种连接均断言同一个键在两侧各出现两次时返回四种匹配组合；外连接另核对不匹配行与合并键 |
| JOIN USING 的空输入 | [基础关系用例](../../scripts/pg_resident_relations.py) | INNER、LEFT、RIGHT 和 FULL 各查左侧为空、右侧为空和两侧都空；有保留行时核对合并键来自非空侧及缺失列补 NULL |
| JOIN USING 的合并键列描述与完成行数 | [基础关系用例](../../scripts/pg_resident_relations.py) | INNER、LEFT、RIGHT、FULL 的空输入、重复键和 NULL 键用例均检查 x、l、r 三列的名称和 INTEGER OID，零行也保留相同列描述 |
| NATURAL LEFT、RIGHT、FULL OUTER JOIN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 三种外连接独立检查各自保留的行、未匹配侧的 NULL 和星号展开后的合并键位置；单键 NATURAL JOIN 和三种外连接均核对 x、left_value、right_value 的名称、INTEGER OID 与完成行数 |
| 没有同名列的 NATURAL LEFT、RIGHT、FULL JOIN | [基础关系用例](../../scripts/pg_resident_relations.py) | 两侧有行时检查笛卡尔结果，单侧为空时检查保留侧与补 NULL，两侧为空时均返回零行 |
| 有同名键的 NATURAL JOIN 空输入 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查左空、右空和双空；有保留行时合并键取非空侧的值，缺失侧的非键列补 NULL |
| 没有同名列的 NATURAL JOIN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 两侧各两行，断言星号展开后保留两个输入列，并返回完整笛卡尔积；显式 INNER 另检查左侧为空、右侧为空和两侧都为空时均返回零行；四种连接在有行与零行时均核对 x、y 两列的 INTEGER OID 和完成行数 |
| 有两列同名键的 NATURAL INNER、LEFT、RIGHT、FULL JOIN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 右输入交换键的列顺序，断言按列名匹配两键，单键相等及含 NULL 的键不匹配，各外连接分别按保留侧补 NULL，并核对星号展开顺序，逐列核对 k、tag、l、r 的名称和 INTEGER OID，并核对完成行数 |
| 外连接的 ON 与 WHERE 谓词位置 | [基础关系用例](../../scripts/pg_resident_relations.py) | LEFT、RIGHT、FULL 各自比较同一右侧谓词放在 ON 或 WHERE 时的完整结果，检查未匹配行的保留与过滤 |
| CROSS JOIN 与逗号连接的空输入 | [基础关系用例](../../scripts/pg_resident_relations.py) | 两侧非空时返回完整笛卡尔积；分别清空左侧、右侧或两侧时均返回零行 |
| 等值与 NULL 安全 JOIN 的 14 种公开标量键 | [值语义专项](../../scripts/pg_resident_values.py) | 两侧各有两个不同非空键与一个 NULL；等号匹配两个非空值，IS NOT DISTINCT FROM 另匹配两个 NULL 键 |
| JOIN ON TRUE、FALSE、NULL | [`check_basic_non_equi_joins`](../../scripts/pg_resident_relations.py) | 四种连接分别断言 TRUE 返回完整笛卡尔积；FALSE 和 NULL 均无匹配，外连接按保留侧补 NULL |
| JOIN ON 的布尔类型要求 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 连接分别使用整数列作 ON 条件，均返回 42804；改用布尔等值条件后均返回匹配行 |
| WHERE、HAVING、FILTER 和 CASE WHEN 的布尔类型要求 | [公开类型专项](../../scripts/pg_native_query_types.py) | 四种位置各自使用整数列作条件，均返回 42804，无结果行、列描述或完成标签 |
| FROM 逗号连接与 CROSS JOIN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 两种写法分别核对完整笛卡尔积，逗号连接另查 WHERE 等值筛选后的匹配行 |
| 逗号连接和显式 JOIN 的绑定顺序 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查 ON 可引用本次连接的输入，引用逗号前的输入返回 42P01；将逗号改成 CROSS JOIN 后该输入在 ON 中可见 |
| CROSS JOIN 与逗号连接的同名列绑定 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两种写法的 SELECT 与 ORDER BY 各查未限定同名列返回 42702、无结果行或完成标签；改用表限定名后可以同时读取两侧同名列 |
| 等值连接的重复匹配 | [`check_null_join_keys`](../../scripts/pg_resident_relations.py) | INNER、LEFT、RIGHT、FULL 分别断言同一键在两侧各出现两次时产生四条匹配，并核对各侧未匹配行 |
| JOIN USING 别名的星号与作用域 | [基础关系用例](../../scripts/pg_resident_relations.py)与[前端边界专项](../../scripts/test_pg_resident.py) | 别名星号按 USING 列表顺序展开合并键，仍可通过两侧表别名读取非键列；经 USING 别名读取非键列返回 42703 |
| JOIN USING 别名的引号与大小写 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查带双引号的混合大小写别名可访问合并键，省略引号后返回 42P01，且无行、列描述或完成标签 |
| 整个 JOIN 结果的完全和部分列别名 | [基础关系用例](../../scripts/pg_resident_relations.py) | FULL JOIN USING 后为整个连接指定别名，完整列别名检查星号展开，部分列别名检查保留其余列名；两种写法均检查缺失侧补 NULL |
| JOIN 结果别名的绑定与列描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | 查询隐藏的两侧表名返回 42P01，旧列名返回 42703，过多列别名返回 42P10；有效别名的星号展开核对列名、顺序及 INTEGER OID |
| JOIN USING 的合并键与两侧限定键 | [基础关系用例](../../scripts/pg_resident_relations.py) | INNER、LEFT、RIGHT、FULL 各自同时投影 USING 别名的合并键及两侧限定键；外连接的缺失侧为 NULL，合并键保留对应行的键值 |
| FULL JOIN USING 合并键的整数扩宽 | [公开类型专项](../../scripts/pg_native_query_types.py) | SMALLINT、INTEGER 和 BIGINT 在左右两侧的九种组合逐项断言合并键采用公共类型、限定键保留原类型，缺失侧补 NULL |
| USING 与 NATURAL JOIN 的不兼容键类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | INTEGER 与 BOOLEAN 分别置于左右两侧，两种连接写法均因缺少等值运算符返回 42883，且无结果行、列描述或完成标签 |
| CROSS JOIN 与 NATURAL JOIN 的额外连接条件 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两种连接分别附加 ON 与 USING，四条查询均返回 42601；随后合法 CROSS JOIN 仍可返回两侧列 |
| 多列 USING 与同名列合并 | [基础关系用例](../../scripts/pg_resident_relations.py)与 [`join-using`](../../scripts/test_pg_resident.py) | 两键都相等才匹配，星号按 USING 列表顺序展开；专项覆盖四种连接及 RowDescription，并检查缺失、重复和歧义键名的 SQLSTATE |
| JOIN USING 键名的引号与大小写 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查双引号匹配混合大小写键并输出一个合并键，省略引号后返回 42703，且无行、列描述或完成标签 |
| 四种 JOIN USING 的缺失键、重复键名与输入歧义 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查左侧或右侧缺键返回 42703、列表重名返回 42701、任一侧键有歧义返回 42702；均无结果或完成标签，之后合法同名键可连接 |
| NATURAL JOIN 自动选键的输入歧义 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查左侧或右侧有多个同名键时返回 42702，且无行、列描述或完成标签 |
| NATURAL JOIN 保留单侧重复的非键列 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查重复列分别只在左侧或右侧出现时，仅合并共同键，星号仍按输入顺序返回两个重复列 |
| NATURAL JOIN 键名的引号与大小写 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 各检查两侧带引号的混合大小写列名会合并，另一侧省略引号时两个键列均保留 |
| INNER、LEFT、RIGHT、FULL JOIN 的 NULL 键 | [`check_null_join_keys`](../../scripts/pg_resident_relations.py) | 普通等号只匹配非空键，外连接按保留侧补 NULL；IS NOT DISTINCT FROM 还匹配两个 NULL 键，核对完整行袋 |
| 非等值 INNER / LEFT / RIGHT / FULL JOIN、相关 EXISTS / NOT EXISTS | [`check_basic_non_equi_joins`](../../scripts/pg_resident_relations.py) | 单个小于谓词，断言唯一匹配及各保留侧的补 NULL 结果 |
| INNER、CROSS、LEFT、RIGHT、FULL JOIN 的空输入 | [`check_empty_joins`](../../scripts/pg_resident_relations.py) | 分别检查左空、右空和双空；外连接在保留侧有行时返回一行，并在另一侧补 NULL |
| DISTINCT 和 DISTINCT ON 的排序绑定错误 | [前端边界专项](../../scripts/test_pg_resident.py) | DISTINCT 的排序列或表达式不在结果中，以及 DISTINCT ON 的首个排序键不匹配去重键，均返回 42P10 |
| SELECT *、DISTINCT ON、FETCH WITH TIES | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 展开列顺序、按排序选取去重代表行、NULL 并列组全部返回及 OFFSET 消耗的行数 |
| TABLE 查询简写 | [公开类型专项](../../scripts/pg_native_query_types.py) | 对受管映射关系和带列别名的 VALUES 型 CTE比较 TABLE 与 SELECT * 的有序结果和完整列描述；分别检查两行与零行，并断言 SELECT 完成计数 |
| FROM ONLY 与显式继承星号 | [基础关系用例](../../scripts/pg_resident_relations.py) | 对没有子表的映射关系分别检查 ONLY 表名、ONLY (表名) 和表名后的星号，三种形式均返回相同的两行 |
| FETCH WITH TIES 的双列排序键 | [基础关系用例](../../scripts/pg_resident_relations.py) | 只有两个排序键都相等才扩展并列结果；OFFSET 分别跳过零行、一条并列行和整个并列组，逐项断言保留行 |
| 多列 DISTINCT ON | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 两个键共同确定分组，覆盖仅一列键相同及含 NULL 的重复键，按降序选取每组代表行 |
| 多列 DISTINCT ON 的排序前缀 | [公开类型专项](../../scripts/pg_native_query_types.py) | 列名和输出序号两种写法均核对顺序交换后合法的去重键前缀；非去重键插到两个去重键之间时返回 42P10，且无行、列描述或完成标签 |
| DISTINCT ON 的代表行排序与 NULL 位置 | [基础关系用例](../../scripts/pg_resident_relations.py) | 同一去重键下改变次级排序方向会选择不同代表行，改变 NULLS FIRST / LAST 会改变空键组位置 |
| DISTINCT ON 的输出序号与有序空输入 | [基础关系用例](../../scripts/pg_resident_relations.py) | DISTINCT ON (1) 和 ORDER BY 1 引用同一输出项并按次键选择代表行；有排序的空输入返回零行 |
| 无 FROM 的 SELECT ALL、DISTINCT 与 DISTINCT ON | [基础查询用例](../../scripts/pg_resident_values.py) | 分别检查隐含单行与 WHERE FALSE 的零行结果；两种去重写法另查单个 NULL 不会被丢弃 |
| SELECT ALL 与 SELECT DISTINCT | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 同一输入包含重复整数和重复 NULL，逐项核对保留和去重后的有序结果 |
| FETCH WITH TIES 要求 ORDER BY | [前端边界专项](../../scripts/test_pg_resident.py) | 没有排序时，直接 FETCH FIRST WITH TIES 和搭配 OFFSET 的 FETCH NEXT WITH TIES 均返回 42601 |
| FETCH WITH TIES 的分页边界 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 对固定的四行输入检查零行、无并列、边界命中并列组、取数超过总行数、偏移到末尾、NULL 行数不限行，以及 NULL 偏移仍按第零行取数并扩展并列组 |
| FETCH WITH TIES 的降序与 NULL 并列组 | [基础关系用例](../../scripts/pg_resident_relations.py) | 分别核对 NULLS FIRST 的首组、NULLS LAST 时第二个降序值的并列扩展，以及 OFFSET 到达或跳过部分末尾 NULL 组的结果 |
| FETCH WITH TIES 的参数重绑 | [`native-with-ties`](../../scripts/test_pg_resident.py) | 通用与自定义计划均检查单侧或双侧 NULL、OFFSET 跳过部分或整个并列组、末尾 NULL 键、越过末尾及负参数报错后重绑 |
| 无 ORDER BY 的 DISTINCT ON、LIMIT、OFFSET | [`check_unordered_relations`](../../scripts/pg_resident_relations.py) | 断言每组只返回一个合法代表，分页断言行数与合法行袋，允许任意合法输入行被选中；DISTINCT ON 另检查重复 NULL 键为一组，以及零行输入返回零行 |
| LIMIT ALL 与 OFFSET NULL | [基础关系用例](../../scripts/pg_resident_relations.py) | 分别断言不限制行数、从第零行开始，两种写法均按顺序返回全部输入行 |
| LIMIT、FETCH 与 OFFSET 的负数字面量 | [resident PG 值专项](../../scripts/pg_resident_values.py) | LIMIT 和 FETCH 返回 2201W，OFFSET 返回 2201X；均无行、列描述和完成标签，随后同连接可继续查询 |
| LIMIT、OFFSET 和 FETCH 的行数类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | LIMIT、OFFSET、FETCH FIRST 和 FETCH NEXT 分别拒绝布尔表达式并返回 42804，无行、列描述或完成标签；BIGINT 参数返回预期行 |
| 分页行数和偏移量的 BIGINT 上界 | [公开类型专项](../../scripts/pg_native_query_types.py) | LIMIT 和 FETCH 接受 BIGINT 最大值并返回全部可用行，等大的 OFFSET 返回零行；OFFSET 1 搭配最大行数时保留全部剩余行 |
| 分页表达式不能引用当前查询的列 | [公开类型专项](../../scripts/pg_native_query_types.py) | LIMIT、OFFSET、FETCH FIRST ONLY 和 FETCH NEXT WITH TIES 分别引用当前查询的限定列名，均返回 42P10，且无行、列描述或完成标签 |
| 多行 VALUES 的公共列类型 | [`native-values`](../../scripts/test_pg_resident.py) | 逐项检查整数扩宽、整数与定点数、REAL 与 DOUBLE，以及布尔和文本的 NULL 行、实际结果与 PG OID |
| VALUES 首行未声明类型的 NULL | [`native-values`](../../scripts/test_pg_resident.py) | 后续行确定整数扩宽、定点数、REAL / DOUBLE、BOOLEAN、TEXT、DATE、TIME、TIMESTAMP、TIMESTAMPTZ、UUID、BYTEA 的结果类型；全列未声明类型时，顶层和派生表均返回 TEXT OID |
| 14 种显式类型的全 NULL VALUES | [`native-values`](../../scripts/test_pg_resident.py) | 每种类型独立返回两行 NULL，核对 PostgreSQL 返回 OID，对应派生表返回零行时也核对列名、OID 和 SELECT 0 |
| VALUES CTE 的全 NULL 列类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 同一 CTE 中未定型的全 NULL 列解析为 TEXT，显式 BIGINT 的全 NULL 列保留 BIGINT；两行和零行结果均核对列名、OID 及 SELECT 完成标签 |
| 顶层 VALUES 的默认列名与分页 | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 按 column1 排序后分页，分别核对一行和零行结果，检查 column1、column2 的名称、顺序及 INTEGER 和 TEXT OID |
| 顶层 VALUES 按列名与序号排序 | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 对第二列分别使用 column2 和序号 2，检查升序 NULLS LAST 与降序 NULLS FIRST 下的完整行顺序 |
| 顶层 VALUES 的无效排序引用 | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 两列结果使用序号 0 或 3 返回 42P10，使用不存在的 column3 返回 42703，均无数据行或列描述；随后同一连接可执行合法 VALUES |
| 顶层 VALUES 的分页参数边界 | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 核对 LIMIT ALL、LIMIT NULL、OFFSET NULL 与偏移到末尾后的 FETCH；负 LIMIT 和 OFFSET 分别返回 2201W、2201X，随后可执行合法 VALUES |
| 顶层 VALUES 的 FETCH WITH TIES | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 列序号排序下检查普通并列组、首位 NULL 并列组、OFFSET 后的并列扩展和 FETCH 0，逐项核对返回行及重复次数 |
| 多列 VALUES 独立定型 | [`native-values`](../../scripts/test_pg_resident.py) | 顶层 VALUES 和带列别名的派生表分别检查混合类型，核对逐列 OID、空值位置和大整数的精确结果 |
| 多列 VALUES 的定点精度与小数位 | [基础类型用例](../../scripts/test_pg_resident.py) | 两列分别声明 NUMERIC(8,2) 和 NUMERIC(12,3)，顶层 VALUES、派生表和零行派生表均检查两列各自的 OID 与 typmod |
| VALUES 单列混合定点精度与小数位 | [基础类型用例](../../scripts/test_pg_resident.py) | NUMERIC(18,2) 与 NUMERIC(19,3) 双向排列，断言大于 2⁵³ 且相差 0.001 的值均精确保留，列类型为 NUMERIC，NULL 仍为空 |
| VALUES 型 CTE 的定点列描述 | [基础类型用例](../../scripts/test_pg_resident.py) | 默认、MATERIALIZED、NOT MATERIALIZED 三种形式均检查含普通值和 NULL 或零行时保留 NUMERIC(8,2) 与 NUMERIC(12,3) 的独立精度和小数位 |
| FROM 中 VALUES 的默认列名与部分列别名 | [基础关系用例](../../scripts/pg_resident_relations.py) | 无列别名时通过限定名读取 column1 和 column2；只重命名首列时通过新名和默认第二列名读取，逐行核对排序与 NULL |
| VALUES 派生表与 CTE 的带引号别名 | [基础关系用例](../../scripts/pg_resident_relations.py) | 派生表显式命名两列，CTE 只命名首列；两者均使用带引号的关系名及含空格的列名，核对限定投影、排序与 NULL，CTE 第二列保留 column2 |
| VALUES 派生表星号的列描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | SELECT * 与 v.* 分别核对默认和部分改名时的列名、顺序、INTEGER 和 TEXT OID，以及包含 NULL 的结果行 |
| VALUES 的行列数错误与不兼容列类型 | [`native-values`](../../scripts/test_pg_resident.py) | 顶层和派生表形式均核对 42601 或 42804、零结果及无 RowDescription；每次报错后同一连接可执行合法 VALUES |
| VALUES 作为 CTE 定义时的行列数与类型错误 | [公开类型专项](../../scripts/pg_native_query_types.py) | 分别检查较宽行在前或在后均返回 42601，同列混用 INTEGER 和 BOOLEAN 返回 42804；均无行、列描述或完成标签，随后合法 CTE 可查询 |
| VALUES 的过长列别名列表 | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 派生表、CTE 定义和 CTE 引用分别给两列指定三个别名，均返回 42P10，无结果行或列描述，随后可执行合法 VALUES |
| VALUES 的重复列别名 | [原生 VALUES 专项](../../scripts/test_pg_resident.py) | 派生表与 CTE 各将两列命名为 x；限定星号按顺序返回两列，限定引用 x 返回 42702，无结果行或列描述，随后可执行合法查询 |
| 查询 EXPLAIN 文本及 JSON、写入 EXPLAIN | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | 检查原生分布式计划，写入预览另断言未发布写入及 ANALYZE 拒绝 |
| 查询 EXPLAIN 的 YAML 与 XML 格式 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 解析结构，检查原生规划字段与分布式计划，确认未启动 Portal |
| 文本 EXPLAIN ANALYZE 的实际行数 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 分别核对聚合的一行、明细的两行和空结果的零行，每条语句启动一次 Portal |
| EXPLAIN EXECUTE 与 EXPLAIN ANALYZE EXECUTE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 含参数的同一预备查询分别预览与实际执行，核对原生计划、Portal 启动次数、实际行数及随后重绑结果 |
| SELECT 的 EXPLAIN ANALYZE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | JSON 的 ANALYZE FALSE 不启动 Portal；启用 ANALYZE 时 JSON、YAML、XML 均启动一次并报告实际行数，JSON 另查零行结果 |
| EXPLAIN 的 ANALYZE 选项约束 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 关闭 ANALYZE 时启用 TIMING、WAL 或 SERIALIZE，以及同时启用 ANALYZE 和 GENERIC_PLAN，均返回 22023，且不启动 Portal |
| EXPLAIN 的无效选项与格式 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 无效 FORMAT 和 SERIALIZE 值返回 22023，未知选项返回 42601；三种请求均无完成标签且不启动 Portal |
| EXPLAIN ANALYZE 的 TIMING OFF 与 SUMMARY OFF | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 单独及同时关闭计时、汇总，各自断言原生计划、实际两行、恰好启动一次 Portal 并清理活动查询 |
| COPY 的 SQL 入口边界 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 表导出、查询结果导出、STDIN 导入以及带显式列清单和 CSV 头选项的导入、导出分别返回 0A000，均不启动业务 Portal，随后仍可读取原数据 |
| COPY 的二进制格式与本地常量查询 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | FORMAT BINARY 的导入及导出、COPY 本地 SELECT 常量查询均返回 0A000，不启动业务 Portal，随后仍能读取业务表 |
| COPY 的服务器文件路径 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 表导入、表导出、查询导出分别使用测试目录中的路径，均返回 0A000、未启动业务 Portal，文件仍不存在 |
| UPDATE、DELETE 的 EXPLAIN 与 ANALYZE 拒绝 | [Iceberg SQL 专项](../../scripts/test_pg_iceberg.py) | 普通 JSON 返回原生计划；ANALYZE 返回 0A000，前后核对快照位置与独立读取的行袋 |
| SQL 解析和绑定错误 | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 逐条断言 SQLSTATE 和无结果行；每次报错后从同一会话重新查询业务表 |
| current_schemas(boolean) | [前端边界专项](../../scripts/test_pg_resident.py) | 空路径、显式 pg_catalog 和 business 路径分别比较仅显式与含隐式 schema 的有序结果，恢复后核对原路径结果 |
| 空 search_path | [前端边界专项](../../scripts/test_pg_resident.py) | CURRENT_SCHEMA 返回 NULL，未限定业务表名返回 42P01，限定名仍可读取；隐式 pg_catalog 仍可解析 current_database() |
| CURRENT_SCHEMA 与 CURRENT_CATALOG | [前端边界专项](../../scripts/test_pg_resident.py) | 搜索路径切到 pg_catalog 和 business 时当前 schema 分别改变，恢复路径后返回初始值；当前数据库始终与 current_database() 一致 |
| search_path、SET SCHEMA 与限定表名 | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 移除业务 schema 后只有限定名可读，设置业务 schema 后两种引用均读到同一数据 |
| SET SCHEMA 指向不存在的 schema | [前端边界专项](../../scripts/test_pg_resident.py) | 设置成功且 SHOW 保留指定名称，有效搜索路径仅含隐式 pg_catalog；未限定表名返回 42P01，限定名仍可读取 |
| search_path 中的同名表 | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 两个 schema 的同名映射指向不同数据源，交换路径顺序后未限定名切换来源，两个限定名各自保留原结果 |
| search_path 变更后的 PREPARE / EXECUTE | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 已执行过的未限定名预备语句随路径顺序切换来源，再切回时恢复；限定名预备语句始终读取原表。路径清空时未限定名执行返回 42P01 且无结果或完成标签，恢复路径后原语句可再次执行。 |
| SET LOCAL search_path | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 事务内切换路径后，普通查询和未限定名预备语句读取新来源，限定名不受影响；提交与回滚后均恢复路径及原绑定结果 |
| AND、OR、NOT、布尔等号、布尔 NULL 安全等号 | [`check_basic_boolean_logic`](../../scripts/pg_resident_values.py) | 参考 [PostgreSQL 17.4 boolean.sql](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/boolean.sql) 的三值逻辑场景，逐项检查真、假、NULL 的所有输入组合 |
| NOT、AND、OR 的优先级与括号 | [`check_basic_boolean_logic`](../../scripts/pg_resident_values.py) | 逐行检查 NOT 优先于 AND、AND 优先于 OR，以及括号变化对真、假和 NULL 结果的影响 |
| IS [NOT] TRUE、IS [NOT] FALSE、IS [NOT] UNKNOWN | [`check_basic_boolean_logic`](../../scripts/pg_resident_values.py)与 [`boolean-tests` 专项](../../scripts/test_pg_resident.py) | 六种谓词各自在 TRUE、FALSE、NULL 输入上的结果均为确定的布尔值；专项另查类型与绑定参数 |
| 六种数值类型、BOOLEAN、文本、DATE、TIME、TIMESTAMP、TIMESTAMPTZ、UUID、BYTEA 的比较 | [`check_basic_typed_comparisons`](../../scripts/pg_resident_values.py) | 36 种有序数值类型对检查小于、等于、大于与 NULL；其他类型包含不同时区偏移表示同一瞬间、微秒及二进制前缀排序 |
| 不等号 <> 与 != | [值语义专项](../../scripts/pg_resident_values.py) | 在公开标量和混合数值类型对的对照中同时核对两种写法；相等时为假、不等时为真，普通比较传播 NULL |
| DATE 在闰日前后的八种比较 | [基础值用例](../../scripts/pg_resident_values.py) | 对 2 月 29 日分别比较 NULL、前一天、当天和后一天，断言六种普通比较与两种 NULL 安全比较的结果 |
| TEXT 的空串与前缀比较 | [基础值用例](../../scripts/pg_resident_values.py) | 八种比较逐行核对 NULL、空串、相同 Unicode 文本和带后缀的文本 |
| BOOLEAN 的双向比较 | [基础值用例](../../scripts/pg_resident_values.py) | TRUE 和 FALSE 分别置于业务列左右，八种比较逐行检查真假排序、真值相等及 NULL 传播 |
| TIME、TIMESTAMP、TIMESTAMPTZ、UUID、BYTEA 的八种比较 | [基础值用例](../../scripts/pg_resident_values.py) | 每种类型逐行检查 NULL、小于、等于和大于；包括不同时区偏移表示同一瞬间、微秒差异及空字节串 |
| REAL 与 DOUBLE PRECISION 的特殊值比较 | [`check_float_special_values`](../../scripts/pg_resident_values.py) | 按固定顺序核对正负无穷、正负零、NaN 与 NULL，并逐行检查 NaN 自等、NaN 大于正无穷和正负零相等 |
| BIGINT 与 NUMERIC(38,6) 的精确比较 | [`check_exact_numeric_comparisons`](../../scripts/pg_resident_values.py) | 相邻大整数及仅小数末位不同的两个定点值分别检查小于、等号、NULL 安全不等和 DISTINCT 排序 |
| !=、ISNULL 与 NOTNULL | [基础查询用例](../../scripts/pg_resident_values.py) | != 对相等、不等和 NULL 分别断言假、真和 NULL；ISNULL 与 NOTNULL 对可空表列检查互补的布尔结果。语义依据 [PostgreSQL 17 比较运算符](https://www.postgresql.org/docs/17/functions-comparison.html) |
| 14 种公开标量的双空和单空比较 | [`check_typed_null_expressions`](../../scripts/pg_resident_values.py) | 同一类型逐行检查双空、左空、右空和两个相等非空值；核对等号、IS DISTINCT FROM 和 IS NOT DISTINCT FROM 的结果 |
| 14 种公开标量的不等值比较 | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型交换两个不相等的非空操作数，逐行核对等号为假、IS DISTINCT FROM 为真、IS NOT DISTINCT FROM 为假，并检查三列为 BOOLEAN |
| COALESCE 与 NULLIF 的 14 种公开标量参数顺序 | [值语义专项](../../scripts/pg_resident_values.py) | 两个不同非空值交换顺序时，两者均返回第一个值；单侧 NULL 时 COALESCE 返回非空值，NULLIF 保留左值；两侧 NULL 均返回 NULL |
| SELECT DISTINCT 的 14 种公开标量输入 | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型输入两个相同的非空值和两个 NULL，以行袋核对去重结果各保留一行；包含第二个不同非空值时，断言按升序保留两个非空值和一个 NULL |
| SELECT ALL 的 14 种公开标量输入 | [值语义专项](../../scripts/pg_resident_values.py) | 对同一输入逐类型断言显式 ALL 保留两个相同非空值、另一个非空值和两个 NULL 的完整有序结果 |
| 14 种公开标量的 COALESCE 和 NULLIF | [`check_typed_null_expressions`](../../scripts/pg_resident_values.py) | 复用四组输入，分别核对首个非空值、相等时返回 NULL 以及空值处理；非空结果与直接投影比较；结果为 NULL 的行也保留对应标量的 PostgreSQL OID |
| COALESCE 的公共类型与 NULLIF 的结果类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 核对整数与浮点扩宽、大于 2⁵³ 的精确回退值、全 NULL 的 DATE 列及 NULLIF 相等和不相等结果的 SMALLINT OID |
| COALESCE 的混合数值公共类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 七种整数、定点和浮点配对各交换参数顺序，核对首个非空值、单侧和全 NULL 输入，并检查返回 OID 使用公共类型 |
| NULLIF 混合整数宽度时的返回类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | SMALLINT、INTEGER、BIGINT 两两组合并交换参数顺序，断言相等返回 NULL，其他情况保留首参数的值和类型 OID |
| 条件表达式中的 INTEGER 与 BOOLEAN 不兼容 | [公开类型专项](../../scripts/pg_native_query_types.py) | 搜索式 CASE 的结果分支、COALESCE、GREATEST、LEAST 返回 42804；简单 CASE 的匹配和 NULLIF 的等值绑定返回 42883 |
| BOOLEAN 与 TEXT 的显式转换边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两个转换方向各用 CAST AS 和 ::，四条查询均返回 0A000，连接仍可执行文本比较 |
| 六种数值类型的同型及混合四则运算、DATE 加减整数天数 | [`check_basic_typed_arithmetic`](../../scripts/pg_resident_values.py) | 36 种有序操作数类型对分别检查四个结果列与 NULL 传播，包括整数除法的小数结果；日期检查前后一天 |
| 六种数值类型的一元 + 和 - | [`check_basic_typed_arithmetic`](../../scripts/pg_resident_values.py) | 直接投影一元正号及负号的结果，逐项检查 NULL 传播及两个结果列各自保留输入类型 OID |
| 算术优先级、左结合及括号 | [`check_basic_typed_arithmetic`](../../scripts/pg_resident_values.py) | 核对乘法优先于加法、连续减法和先除后乘的左结合；另核对取余优先于加法、与乘法同级左结合，以及加括号后的不同结果与 NULL 传播 |
| 六种数值签名的负数除法 | [`check_basic_typed_arithmetic`](../../scripts/pg_resident_values.py) | 分别核对负被除数、负除数和两者皆负时的小数符号，并检查各形式的 NULL 传播 |
| PG 数值除法和除零错误 | [`check_basic_typed_arithmetic`](../../scripts/pg_resident_values.py) | REAL 除以常量零时报错，非零除数检查结果和 OID 700。BIGINT、NUMERIC 和 DOUBLE PRECISION 分别检查有限正数、负数和零除以运行时零时报错，以及同一连接上的 NULL 传播 |
| DATE - DATE 的业务查询边界 | [前端边界专项](../../scripts/test_pg_resident.py) | PostgreSQL 本地日期相减返回天数；带业务数据的 DATE - DATE 返回 0A000，同一连接仍可执行 DATE - INTEGER |
| DATE 加减 INTEGER 与 SMALLINT 列 | [值语义专项](../../scripts/pg_resident_values.py) | 对同一日期分别加减 INTEGER 列和转为 SMALLINT 的列值，加法检查两种操作数顺序；六条查询均核对日期结果及 DATE OID |
| DATE 加减整数的日历边界 | [`check_basic_typed_arithmetic`](../../scripts/pg_resident_values.py) | 核对两个方向的跨年、世纪闰年规则、跨月、跨 1970 年纪元、负数、零偏移及 NULL 传播；加法的两种操作数顺序使用同一组断言 |
| DATE 与 DATE 相减 | [原生标量入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)、[日期算术解析](../../modules/query/catalyst/src/analysis/binary_arithmetic_with_datetime_resolver.cpp) | 源码中的 DATE 减法要求右操作数为整数天数，日期解析也明确拒绝两个 DATE 相减；该签名未纳入受支持功能覆盖，SQLSTATE 未执行验证 |
| BIGINT 加减乘溢出及 MOD 零除数 | [`check_basic_arithmetic_errors`](../../scripts/pg_resident_values.py) | 逐条检查原生错误及零交付，同一会话随后执行对应的 NULL 输入 |
| CASE 两种形态、COALESCE、NULLIF、BETWEEN、列表 IN/NOT IN、GREATEST/LEAST | [`check_basic_conditionals`](../../scripts/pg_resident_values.py) | 相同输入上的表达式按列投影，逐列逐行检查命中、边界及 NULL 的结果 |
| COALESCE 的单参数和多参数、NULLIF 的参数顺序 | [`check_basic_conditionals`](../../scripts/pg_resident_values.py) | 单参数保留原值；多参数检查跳过 NULL、最后一个参数回退及全 NULL；NULLIF 在两个参数不等或右值为 NULL 时返回左值 |
| CASE 的分支顺序与 NULL | [`check_basic_conditionals`](../../scripts/pg_resident_values.py) | 简单和搜索式 CASE 分别检查首次命中、NULL 比较或条件、命中后返回 NULL 及省略 ELSE |
| BIGINT 转 VARCHAR 与 CHARACTER VARYING 的准入边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两种声明均返回 0A000，且无结果行、列描述或完成标签；同一连接随后能把原列转换为 TEXT |
| CAST AS 与 :: 的表列转换 | [公开类型专项](../../scripts/pg_native_query_types.py) | 同一 BIGINT 列分别转换为 SMALLINT、INTEGER、REAL、DOUBLE PRECISION 与 TEXT，两种写法均核对普通值、NULL 和返回 OID |
| CAST AS 与 :: 的 NUMERIC 默认标度 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两种写法转换到 NUMERIC(12)，核对正负半值舍入、NULL 传播、NUMERIC OID 及精度 12、标度 0 |
| CAST AS NUMERIC(38,38) | [公开类型专项](../../scripts/pg_native_query_types.py) | 从三位小数转换正负值并保留全部 38 位小数及末尾零，检查 NULL 传播、NUMERIC OID 和 typmod |
| CAST AS 与 :: 的 DECIMAL 与 DEC 别名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两种写法分别转换到 DECIMAL(12,0) 和 DEC(12,0)，核对正负半值舍入、NULL 传播、NUMERIC OID 及精度 12、标度 0 |
| 简单 CASE 的 14 种公开标量比较输入 | [值语义专项](../../scripts/pg_resident_values.py) | CASE a WHEN b 仅匹配两个相等非空值；两侧均为 NULL 或任一侧为 NULL 时进入 ELSE，显式 WHEN NULL 也不匹配 |
| CASE 返回 14 种公开标量类型 | [值语义专项](../../scripts/pg_resident_values.py) | 简单和搜索式 CASE 分别检查命中时返回各类型的值，以及省略 ELSE 或显式 ELSE NULL 时未命中返回 NULL；另核对输出列名与相应标量的 PostgreSQL OID |
| CASE 的公共结果类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 未选中的分支仍参与整数、浮点和定点数定型；缺省 ELSE 返回 NULL 时保留 DATE OID |
| BETWEEN 与 NOT BETWEEN 的 14 种公开标量输入 | [值语义专项](../../scripts/pg_resident_values.py) | 逐类型检查两个端点均包含，颠倒边界时 ASYMMETRIC 为假、SYMMETRIC 仍匹配，逐项核对 NOT 形式的真值翻转及两种形式的 NULL 传播 |
| BETWEEN SYMMETRIC 的单侧 NULL 边界 | [值语义专项](../../scripts/pg_resident_values.py) | 分别将第一或第二个边界设为 NULL，检查 SYMMETRIC 及其 NOT 形式在相等、不同和 NULL 输入上均返回 NULL |
| BETWEEN 的 ASYMMETRIC、SYMMETRIC 与 NULL 边界 | [`check_basic_conditionals`](../../scripts/pg_resident_values.py) | 检查相等边界、反向边界、任一边界为空及双空边界，包含 NOT BETWEEN 的三值结果 |
| WHERE 中 BETWEEN 的显式 ASYMMETRIC 与 SYMMETRIC | [基础关系用例](../../scripts/pg_resident_relations.py) | 两种修饰词及各自的 NOT 形式均检查正向和反向边界，核对保留的行及 NULL 行的排除 |
| 单参数 GREATEST 与 LEAST | [值语义专项](../../scripts/pg_resident_values.py) | 对 14 种可直接声明的公开标量类型比较结果与原列，逐行断言非空值和 NULL 均保持原值；包括微秒时间、带时区时间戳、UUID 和含零字节的 BYTEA |
| 多参数 GREATEST 与 LEAST 的 14 种公开标量类型 | [`check_typed_extrema`](../../scripts/pg_resident_values.py) | 每种类型检查两个不同值、仅一个非空值和全部为空；在参数中间插入 NULL 验证跳过行为；分别核对单参数、多参数结果的 PostgreSQL OID 与输入列一致 |
| GREATEST 与 LEAST 的整数公共类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | SMALLINT、INTEGER、BIGINT 两两配对，各用两种参数顺序核对极值与全 NULL 结果，均采用较宽整数的 PostgreSQL OID |
| GREATEST 与 LEAST 的定点和浮点公共类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | BIGINT 与 NUMERIC、NUMERIC 与两种浮点类型、REAL 与 DOUBLE PRECISION 各检查两种参数顺序、全 NULL 及返回 OID，定点组合另核对大于 2⁵³ 的精确值 |
| 单值和重复值 IN 列表、常量数组的 = ANY / <> ALL、参数化 IN | [值语义专项](../../scripts/pg_resident_values.py) | 单独检查空数组、NULL 元素与 NULL 左值；预备语句含参数列表另校验重绑 |
| 一维数组字面量与 = SOME | [值语义专项](../../scripts/pg_resident_values.py) | 分别检查 SOME 别名、字面量中的 NULL 和重复元素、非默认下标起点与空数组，逐行核对普通值及 NULL 左值 |
| 全 NULL 数组元素及数组谓词准入边界 | [值语义专项](../../scripts/pg_resident_values.py) | 全 NULL 的一维数组返回未知结果；NULL 数组、多维数组、> ANY 与 = ALL 返回 0A000，报错后合法一维查询可执行 |
| 14 种公开标量及混合数值的 IN / NOT IN 列表 | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型分别核对命中、未命中与 NULL 左值，比较列表含 NULL 或重复非空值的三值结果；另查整数拓宽、整数与定点匹配和不同时区偏移表示同一瞬间 |
| 14 种公开标量及混合数值的 IN / NOT IN 子查询 | [值语义专项](../../scripts/pg_resident_values.py) | 对同一类型输入，将右侧换成独立两行子查询，分别包含 NULL 或重复非空值，逐行核对命中、未命中和 NULL 左值 |
| 14 种公开标量及混合数值的 ANY、SOME、ALL | [值语义专项](../../scripts/pg_resident_values.py) | 对含 NULL 或重复非空值的两行子查询逐项核对 = ANY、= SOME、<> ALL 在命中、未命中和 NULL 左值时的结果 |
| 14 种公开标量及混合数值与空子查询比较 | [值语义专项](../../scripts/pg_resident_values.py) | 右侧始终为空，左侧依次为 NULL 与两个不同非空值；IN、= ANY、= SOME 均为假，NOT IN、<> ALL 均为真 |
| 派生表、CTE 默认与显式物化形态、标量子查询、EXISTS、NOT EXISTS、IN、NOT IN、ANY、ALL、SOME | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 固定结果，包括标量空输入、相关键引用、量化空集及含 NULL 的结果 |
| 量化子查询右侧混合普通值与 NULL | [基础查询用例](../../scripts/pg_resident_values.py) | 同一两行输入分别检查命中和未命中；IN、ANY、SOME 命中返回真，NOT IN 命中返回假，ALL 遇到明确的不等返回假，其余情况返回 NULL |
| 量化子查询的 NULL 左值 | [基础查询用例](../../scripts/pg_resident_values.py) | 右侧有普通单行或 NULL 单行时，IN、NOT IN、ANY、SOME、ALL 均返回 NULL；空集时 IN、ANY、SOME 为假，NOT IN、ALL 为真 |
| 无表来源的非等号量化比较 | [基础查询用例](../../scripts/pg_resident_values.py) | <>、<、<=、>、>= 分别搭配 ANY、SOME、ALL，对照小于、等于和大于左值的右侧单行，核对各运算符的方向及是否包含等号 |
| 无表来源的 IN、NOT IN、ANY、SOME 与 ALL | [基础查询用例](../../scripts/pg_resident_values.py) | 五种写法分别核对命中、未命中、单个 NULL 以及空子查询；空集上的 ANY 为假，ALL 为真 |
| 无表来源的标量子查询、EXISTS 与 NOT EXISTS | [基础查询用例](../../scripts/pg_resident_values.py) | 标量子查询分别核对非空单行、NULL 单行和零行；EXISTS 按是否产出行判断，NULL 行仍算存在，NOT EXISTS 对单行和零行分别取反 |
| WHERE 中 EXISTS 与 NOT EXISTS 的 NULL 行 | [基础关系用例](../../scripts/pg_resident_relations.py) | 子查询有一行 NULL 或零行时分别断言两种谓词是否保留外层业务行 |
| WHERE 中 ANY、SOME、ALL 的空集和 NULL 行 | [基础关系用例](../../scripts/pg_resident_relations.py) | 外层值分别为 NULL 和非空；空集只让 ALL 保留外层行，子查询返回单行 NULL 时三个谓词均不保留行，返回单行非空值时仅保留相等的外层行 |
| WHERE 中 IN 与 NOT IN 的子查询空集和 NULL 行 | [基础关系用例](../../scripts/pg_resident_relations.py) | 外层输入包含 NULL、匹配值和不匹配值；子查询分别返回空集、单行 NULL 和单行非空值，核对两种谓词保留的行 |
| 常量派生表的三种别名写法 | [基础查询用例](../../scripts/pg_resident_values.py) | 省略别名、只声明表别名、同时声明表和列别名三种写法分别检查普通单行、NULL 单行和零行 |
| 派生表部分列别名与星号列描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | SELECT * 与 v.* 分别检查零行和单行结果，核对第一列改名、第二列原名、列顺序及 INTEGER 和 TEXT OID |
| 星号与显式投影混排 | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通星号和限定星号均置于两个显式表达式之间，在零行和单行输入上核对列位置、名称及 BOOLEAN、INTEGER、TEXT、BIGINT 的 OID |
| 重复星号投影 | [公开类型专项](../../scripts/pg_native_query_types.py) | `SELECT *, *` 和 `SELECT v.*, v.*` 均核对两个完整列组，包括重复列名、各列 OID、NULL 值和零行时的列描述 |
| JOIN USING 的普通与两侧限定星号 | [公开类型专项](../../scripts/pg_native_query_types.py) | INNER、LEFT、RIGHT、FULL 分别检查普通星号合并键及两侧别名正反顺序展开时的原始键，逐列核对名称、OID、缺失侧 NULL 和完成行数 |
| 限定星号的关系别名作用域 | [公开类型专项](../../scripts/pg_native_query_types.py) | 未声明的别名及被整个 JOIN 别名隐藏的左右别名均返回 42P01，无行、列描述或完成标签；可见别名按顺序展开列 |
| 星号的 FROM 要求与带引号别名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 无 FROM 的星号单独出现或与常量同列均返回 42601；带引号的混合大小写别名可展开，省略引号返回 42P01 |
| 空派生表的输出列描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | 零行结果仍返回显式列别名和 INTEGER OID |
| 常量 CTE 的默认、MATERIALIZED 与 NOT MATERIALIZED | [基础查询用例](../../scripts/pg_resident_values.py) | 三种写法通过显式 CTE 列别名读取，分别核对常量单行、类型化 NULL 单行和过滤后的零行 |
| 空 CTE 的输出列描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | 默认、MATERIALIZED 和 NOT MATERIALIZED 均返回零行，并保留列别名和 INTEGER OID |
| 表和派生表别名的绑定错误 | [前端边界专项](../../scripts/test_pg_resident.py) | 旧派生列名返回 42703，重复列别名导致引用歧义并返回 42702，使用被表别名隐藏的原表名返回 42P01，同一 FROM 作用域的重名表别名返回 42712 |
| 映射表查询的行锁子句 | [前端边界专项](../../scripts/test_pg_resident.py) | FOR UPDATE、FOR NO KEY UPDATE、FOR SHARE、FOR KEY SHARE 及带 OF 的 NOWAIT、SKIP LOCKED 写法均返回 0A000，无结果行、列描述或完成标签，普通查询仍可执行 |
| SELECT INTO 与 CREATE TABLE AS 的准入边界 | [前端边界专项](../../scripts/test_pg_resident.py) | 持久与临时目标、CREATE TABLE AS 的 WITH NO DATA 分别返回 0A000，无结果行、列描述或完成标签，逐项核对目录没有创建目标表 |
| DO 与 CALL 的入口边界 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 读取业务表的 DO、本地 DO 和对已注册过程的 CALL 均返回 0A000，无行、列描述或完成标签，不启动业务 Portal；本地正文若执行会抛出不同错误 |
| CREATE 与 REFRESH MATERIALIZED VIEW 的入口边界 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通创建、WITH NO DATA、IF NOT EXISTS，以及普通刷新、WITH NO DATA 和 CONCURRENTLY 刷新均返回 0A000；无行、列描述或完成标签，未启动业务 Portal，目录无目标视图 |
| 派生表省略别名或 AS | [基础关系用例](../../scripts/pg_resident_relations.py) | 不指定别名时可读取内层输出名；省略 AS 并只重命名第一列时，核对带引号的新列名和保留的第二列名 |
| CTE 的两处引用 | [基础关系用例](../../scripts/pg_resident_relations.py) | 默认、MATERIALIZED 和 NOT MATERIALIZED 分别检查两处引用的完整结果和重复次数 |
| CTE 中的 VALUES 与顶层 WITH … VALUES | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 核对 VALUES 型 CTE 的列别名、显式物化和显式内联；顶层 VALUES 通过标量引用读取 CTE |
| VALUES 型 CTE 的默认列名与部分列别名 | [基础关系用例](../../scripts/pg_resident_relations.py) | 分别用限定名读取两个默认列，以及仅首列改名后的新列名与保留的 column2；断言行顺序和 NULL |
| 子查询投影列数 | [前端边界专项](../../scripts/test_pg_resident.py)与[基础查询用例](../../scripts/pg_resident_values.py) | 标量子查询及标量 IN、NOT IN、ANY、SOME、ALL 拒绝两列出参并返回 42601；两列 EXISTS 可执行，并按结果有行或零行分别返回真或假 |
| 双列行值 IN 与 NOT IN 子查询 | [基础关系用例](../../scripts/pg_resident_relations.py) | 逐行断言完整两列命中、同首列但右侧次列为 NULL、首列不匹配及左侧首列为 NULL 时的三值结果；空子查询上，普通行、单列 NULL 和双列 NULL 的 IN 均为假，NOT IN 均为真 |
| 双列行值与单行子查询的有序比较边界 | [前端边界专项](../../scripts/test_pg_resident.py) | ROW 值用 < 或 >= 直接比较双列子查询时，分别以单行和空结果核对 0A000，随后业务表仍可查询 |
| 标量子查询的零行、一行与两行 | [基础关系用例](../../scripts/pg_resident_relations.py)与 [`physical-runtime-boundaries`](../../scripts/test_pg_resident.py) | 零行和一行 NULL 均产生一个 NULL；一行普通值原样返回；两行即使均为 NULL 也报基数错误，返回 XX000、零结果行，随后同一连接恢复读取 |
| WHERE 比较标量子查询 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 普通等号匹配单行值，子查询无结果时过滤所有行；IS NOT DISTINCT FROM 匹配子查询返回的单行 NULL |
| WHERE 中标量子查询的 IS NULL 与 IS NOT NULL | [基础关系用例](../../scripts/pg_resident_relations.py) | 零行、单行 NULL 和单行普通值分别检查两种空值谓词，固定断言外层业务行是否保留 |
| 相关标量子查询的未匹配外层行 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 同一查询核对匹配普通值、匹配 NULL 与无匹配三种结果，断言三条外层行均保留 |
| 相关标量子查询中的 SUM | [基础关系用例](../../scripts/pg_resident_relations.py) | 逐行核对普通值、全 NULL 和无匹配输入，无匹配时保留外层行并返回 NULL |
| 相关标量子查询中的 AVG | [基础关系用例](../../scripts/pg_resident_relations.py) | DOUBLE PRECISION 输入分别检查单个普通值、全 NULL 和无匹配时的平均值，同时核对外层行 |
| 相关标量子查询中的 MIN 与 MAX | [基础关系用例](../../scripts/pg_resident_relations.py) | 两种函数分别检查普通值、全 NULL 与无匹配输入，断言各外层行依然保留 |
| 相关标量子查询中的 COUNT DISTINCT | [基础关系用例](../../scripts/pg_resident_relations.py) | 每个关联键独立统计非 NULL 去重值，全 NULL 与无匹配均返回零 |
| 相关标量子查询中的 COUNT | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | COUNT(*) 与 COUNT(expr) 分别检查普通值、NULL 和无匹配输入；无匹配时均返回零并保留外层行 |
| 标量子查询的结果类型 | [公开类型专项](../../scripts/pg_native_query_types.py) | 14 种公开 PG 标量类型分别核对单行值、单行 NULL 和零行产生的 NULL，逐条检查返回 OID；TIMESTAMPTZ 固定按 UTC 检查微秒与跨日转换 |
| 标量子查询的重复值与重复 NULL | [公开类型专项](../../scripts/pg_native_query_types.py) | BIGINT 和 TEXT 返回两个相同非空值或两个 NULL 时都报告多行错误 XX000，无完成标签；限制为单行或使用 DISTINCT 将两行去重后均返回对应值 |
| 标量子查询结果显式转换为 NUMERIC(p,s) | [公开类型专项](../../scripts/pg_native_query_types.py) | 普通值和零行结果分别核对定点文本或 NULL，并检查 NUMERIC OID 与声明精度、小数位 |
| 含普通值和 NULL 的量化与成员子查询 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | ANY、SOME、ALL 各自逐项检查六种比较运算符的三值结果，另查 IN、NOT IN 和单行 NULL 上的 EXISTS |
| EXISTS 与 NOT EXISTS 的行存在性 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 两种谓词分别检查零行、一行普通值和一行 NULL，按子查询是否返回行断言布尔值 |
| 相关 EXISTS 与 NOT EXISTS 的重复行 | [`check_basic_non_equi_joins`](../../scripts/pg_resident_relations.py) | 等值相关子查询检查外侧重复行保留、内侧重复匹配不增加输出行数，以及普通等号下 NULL 键无匹配 |
| 相关 IN 与 NOT IN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 分别检查关联分组内匹配、未匹配且含 NULL、未匹配且无 NULL，以及 NULL 左值面对空分组时保留的行 |
| 空集上的量化与成员子查询 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 六种比较分别检查 ANY、SOME 返回 false，ALL 返回 true；IN 返回 false，NOT IN 返回 true；左值分别为 NULL 和普通值 |
| 查询块的名称作用域 | [`check_basic_relations`](../../scripts/pg_resident_relations.py)与[作用域专项](../../scripts/pg_native_query_scopes.py) | 嵌套同名 CTE 与同名表别名分别绑定最近的定义；显式外层投影按每个外层行取值 |
| CTE 与基表同名 | [基础关系用例](../../scripts/pg_resident_relations.py) | 默认、MATERIALIZED 和 NOT MATERIALIZED 均核对不带模式名的 orders 绑定 CTE，而 business.orders 仍读取基表 |
| CTE 名称的大小写 | [基础关系用例](../../scripts/pg_resident_relations.py)与[前端边界专项](../../scripts/test_pg_resident.py) | 带引号的混合大小写名称与未加引号的同形名称可在同一 WITH 中共存；两个未加引号的名称折叠后相同则返回 42712 |
| 派生表别名与来源表别名 | [基础关系用例](../../scripts/pg_resident_relations.py)与 [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 检查无表别名、全部或部分列改名后的投影；继续使用旧列名或被别名遮蔽的原表名分别返回 42703、42P01 |
| 未引用的非空 CTE | [基础关系用例](../../scripts/pg_resident_relations.py) | 默认、MATERIALIZED、NOT MATERIALIZED 三种声明均使用本可返回三行的定义，逐项断言主查询仍只返回自己的单行 |
| CTE 的显式列名和定义引用 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 核对全部或部分列改名、后续定义引用前一项，以及未引用的空 CTE 对主查询的结果 |
| WITH RECURSIVE 的无环定义 | [基础关系用例](../../scripts/pg_resident_relations.py)与[作用域专项](../../scripts/pg_native_query_scopes.py) | 检查无自引用的普通与前向引用查询结果，专项另核对导出描述；存在自引用的描述及执行限制参见[能力矩阵](../development/capabilities.md) |
| WITH RECURSIVE 中无自引用的 VALUES | [基础关系用例](../../scripts/pg_resident_relations.py) | 对同一 VALUES 定义分别检查默认、MATERIALIZED 和 NOT MATERIALIZED，逐行断言列别名、排序和 NULL |
| WITH RECURSIVE 的非自递归前向引用 | [基础关系用例](../../scripts/pg_resident_relations.py) | 前一 CTE 读取后一 CTE 的 VALUES，默认、MATERIALIZED 与 NOT MATERIALIZED 三种声明分别核对列绑定、顺序和 NULL |
| 递归 CTE 的空锚点与首轮终止 | [基础关系用例](../../scripts/pg_resident_relations.py) | UNION 和 UNION ALL 各检查空锚点返回零行，以及递归项首轮不产出时只保留锚点行 |
| 递归 CTE 的递减与跨零 | [基础关系用例](../../scripts/pg_resident_relations.py) | UNION、UNION DISTINCT、UNION ALL 分别从 BIGINT 2 递减穿过零，到 −2 停止，核对完整五行及排序 |
| 递归 CTE 的双列输出 | [基础关系用例](../../scripts/pg_resident_relations.py) | UNION、UNION DISTINCT、UNION ALL 逐行核对步数与变化的可空载荷，并检查外层投影交换两列后的顺序 |
| 递归 CTE 的重复锚点与 NULL | [基础关系用例](../../scripts/pg_resident_relations.py) | UNION 合并重复的锚点和 NULL，UNION ALL 保留重复锚点及其下一轮生成的重复行；逐行断言顺序和次数 |
| 递归 CTE 的跨轮去重 | [基础关系用例](../../scripts/pg_resident_relations.py) | 从两个不同锚点递减，递归项重新生成已见值；UNION 和 UNION DISTINCT 各值只输出一次，UNION ALL 保留来自不同轮次的重复值 |
| 递归 CTE 的显式 UNION DISTINCT | [基础关系用例](../../scripts/pg_resident_relations.py) | 显式写法分别核对重复及 NULL 锚点去重、空锚点返回零行，以及递归项首轮无输出时保留锚点行 |
| 递归 CTE 的输出列描述 | [公开类型专项](../../scripts/pg_native_query_types.py) | UNION DISTINCT 和 UNION ALL 各检查零行及三行结果，均保留显式列别名 step_number 和 BIGINT OID |
| CTE 的名称与列名绑定错误 | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 重名定义返回 42712，非递归前向引用返回 42P01，列别名超出列数返回 42P10，引用已被替换的旧列名返回 42703 |
| GROUPING 参数必须匹配分组表达式 | [前端边界专项](../../scripts/test_pg_resident.py) | 参数引用未分组列，或对分组列使用与分组键不同的表达式，均返回 42803；同一连接随后仍可读取业务表 |
| GROUPING 的参数顺序与位权 | [基础关系用例](../../scripts/pg_resident_relations.py) | 对双键 CUBE 同时查询正序和反序位图；明细与总计分别为 0 和 3，两条单键小计交换 1 与 2 |
| 双键 ROLLUP 的小计层级 | [基础关系用例](../../scripts/pg_resident_relations.py) | 对照显式 GROUPING SETS，逐行检查两键明细、仅保留首键的小计及总计，核对 GROUPING 位图和计数 |
| 单键 ROLLUP、CUBE 与 GROUPING SETS | [基础关系用例](../../scripts/pg_resident_relations.py) | 三种写法对同一输入逐行核对明细和总计，GROUPING 位图区分真实 NULL 与总计的合成 NULL；零行输入仅保留计数为零的总计 |
| 无 FROM 的空分组集 | [基础查询用例](../../scripts/pg_resident_values.py) | GROUP BY () 检查隐含单行与零行输入的 COUNT 和 SUM；重复空分组集分别检查 ALL 保留两行、DISTINCT 只保留一行，各查询核对字段 OID 和对应 SELECT 行数 |
| GROUP BY、HAVING、GROUPING SETS、ROLLUP、CUBE、GROUPING | [基础关系用例](../../scripts/pg_resident_relations.py)与[分组扩展专项](../../scripts/pg_native_query_grouping_sets.py) | 分组结果、HAVING 过滤、重复分组集、空输入总计、分组位图及合成 NULL |
| 无 GROUP BY 的全局 HAVING | [基础关系用例](../../scripts/pg_resident_relations.py) | 空输入时 COUNT 为零、SUM 为 NULL，HAVING 分别核对条件为真、假、未知时保留或过滤聚合行；非空输入核对 SUM 的匹配与过滤 |
| HAVING 绑定与输出别名同名的分组列 | [基础关系用例](../../scripts/pg_resident_relations.py) | 聚合输出别名与输入 amount 同名时，HAVING 的普通比较和 IS NULL 仍读取分组列；不投影聚合时也可按分组列做 HAVING 过滤 |
| GROUP BY ALL 与 GROUP BY DISTINCT | [`check_basic_grouping_sets`](../../scripts/pg_resident_relations.py) | 对同一输入分别断言显式 ALL 保留重复分组集，DISTINCT 合并重复分组集；GROUPING 位图仍区分原始 NULL 和总计行；零行输入时，重复空分组集按默认、ALL 和 DISTINCT 分别返回两条、两条和一条总计，COUNT 为零且 SUM 为 NULL |
| 普通单键 GROUP BY ALL 与 GROUP BY DISTINCT | [基础关系用例](../../scripts/pg_resident_relations.py) | 默认、ALL 与 DISTINCT 三种写法都保留组内重复行，重复的普通键和 NULL 键分别计为两行 |
| GROUP BY 重复列与序号 | [公开类型专项](../../scripts/pg_native_query_types.py) | 默认、ALL、DISTINCT 的重复列，重复序号及列与序号混用均核对普通组和 NULL 组的 COUNT(*) 与 COUNT(x) |
| GROUP BY 和 HAVING 的聚合绑定错误 | [前端边界专项](../../scripts/test_pg_resident.py) | 直接嵌套聚合、用聚合作分组键、HAVING 引用未分组列均返回 42803；GROUP BY 列序号越界返回 42P10；同一连接随后可查询业务表 |
| GROUP BY 的输出别名、列序号、表达式与同名来源列 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 对照分组和计数；同名时 GROUP BY 绑定来源列，ORDER BY 绑定输出表达式 |
| GROUP BY 引用重名输出别名 | [公开类型专项](../../scripts/pg_native_query_types.py) | 两个同名输出引用同一表达式时按该表达式分组并核对计数；表达式不同时返回 42702，且无行、列描述或完成标签 |
| GROUP BY 的带引号输出别名与限定来源列 | [基础关系用例](../../scripts/pg_resident_relations.py) | 含空格的输出别名用于分组并保留 NULL 组；表别名限定的同名来源列独立分组，核对每组计数 |
| GROUP BY 的双列输出序号 | [基础关系用例](../../scripts/pg_resident_relations.py) | 首个输出列是计数，按第 3、2 列分组并核对重复键、只在一列相同的键和 NULL 键 |
| GROUP BY 输出序号的边界 | [公开类型专项](../../scripts/pg_native_query_types.py) | 负一、零和超出列数的正序号返回 42P10，指向聚合输出列返回 42803；错误无行、列描述或完成标签，有效序号返回各组计数 |
| HAVING 中布尔聚合的六种真值测试 | [基础关系用例](../../scripts/pg_resident_relations.py) | 用 BOOL_OR 生成真、假和 NULL 三组，逐项断言 IS TRUE、IS FALSE、IS UNKNOWN 及各自的否定形式保留哪些分组 |
| 只分组与只用 HAVING 过滤全局聚合 | [基础关系用例](../../scripts/pg_resident_relations.py) | 无聚合表达式时重复值和重复 NULL 各保留一组；业务表未写 GROUP BY 时，HAVING 分别保留或过滤唯一的全局计数组 |
| 窗口 RANK 的 14 种公开标量排序键 | [值语义专项](../../scripts/pg_resident_values.py) | 两个不同非空键与两个 NULL 分别升降序排名，逐行核对 NULL 的默认排序位置、并列名次及其后的跳号 |
| 窗口 PARTITION BY 的 14 种公开标量键 | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型交替输入两个 NULL 和两个同值非空键，按行断言 ROW_NUMBER 在两个分区分别从 1 编到 2 |
| GROUP BY 的 14 种公开标量键 | [值语义专项](../../scripts/pg_resident_values.py) | 重复非空键和两个 NULL 分别组成一组；逐组检查 COUNT(*) 均为 2，COUNT(key) 对非空组为 2、NULL 组为 0 |
| 14 种公开标量的不同非空分组键 | [值语义专项](../../scripts/pg_resident_values.py) | 分别检查重复非空值、另一个非空值和 NULL 形成三组，并按组断言 COUNT(*) 与 COUNT(列) |
| 多列 GROUP BY | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 核对两个键共同确定分组，覆盖普通重复键、单列为 NULL 和两列均为 NULL，逐组断言行数 |
| HAVING 的三值条件 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 比较聚合结果时分别构造真、假与 NULL；对条件及其 NOT 形式断言保留的分组，NULL 组均被过滤 |
| HAVING 的布尔分组键与常量条件 | [公开类型专项](../../scripts/pg_native_query_types.py) | 直接引用布尔键、取反和 IS NULL 各保留对应分组；常量 TRUE 保留全部三组，FALSE 与 NULL 保留零组，并核对组内计数 |
| 无 FROM 的 COUNT(expr) 与 COUNT(DISTINCT expr) | [基础值用例](../../scripts/pg_resident_values.py) | 两种形式分别验证普通常量计为 1，显式类型的 NULL 计为 0 |
| 无 FROM 的 HAVING | [基础值用例](../../scripts/pg_resident_values.py) | 隐含分组上的条件为真时返回一行，为假或 NULL 时返回零行，核对单列 OID 和 SELECT 1 或 SELECT 0 完成标签 |
| 无 FROM 的 SELECT 聚合 | [基础值用例](../../scripts/pg_resident_values.py) | COUNT、SUM、AVG、MIN、MAX 核对隐含单行与 WHERE FALSE 产生的空输入及结果 OID；空输入仍返回一条聚合结果和 SELECT 1，COUNT 返回 0，其余返回 NULL |
| 无 FROM 的 SELECT 分页 | [基础值用例](../../scripts/pg_resident_values.py) | LIMIT 0、OFFSET 0、OFFSET 1 和 FETCH FIRST ROW ONLY 分别检查常量投影的一行或零行结果 |
| 无 FROM 的 SELECT WHERE | [基础值用例](../../scripts/pg_resident_values.py) | 同一个常量投影分别使用 TRUE、FALSE、NULL 筛选，断言一行或零行，并写入基础查询记录 |
| 14 种公开标量的 IS NULL 与 IS NOT NULL | [值语义专项](../../scripts/pg_resident_values.py) | 每种类型构造交替的 NULL 和非空值，逐行断言两个谓词均返回非空布尔，且结果互补 |
| WHERE 的布尔列、真值测试与空值测试 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 在 TRUE、FALSE、NULL 三行输入上，逐项核对 IS [NOT] TRUE、FALSE、UNKNOWN、NULL 及直接使用布尔列或 NOT 时保留的行 |
| WHERE 的 IS DISTINCT FROM 与 IS NOT DISTINCT FROM | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 分别覆盖普通值相等与不等、左或右单侧 NULL、双侧 NULL，核对两个谓词保留的完整行集 |
| WHERE 的 AND、OR 及其否定 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 两个布尔输入覆盖 TRUE、FALSE、NULL 的九种有序取值组合；分别核对条件及其否定保留的行，使 FALSE 与 UNKNOWN 可区分 |
| WHERE 的 BETWEEN 与 NOT BETWEEN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 核对两端点均包含、范围外结果、反向 ASYMMETRIC 与 SYMMETRIC，以及 NULL 输入被过滤 |
| WHERE 的六种普通比较 | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 各自核对小于、等于、大于比较值的行；所有普通比较均过滤 NULL 左值 |
| WHERE 的列表 IN 与 NOT IN | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 分别检查普通列表、含重复值和 NULL 的列表及只有 NULL 的列表，核对每种谓词保留的行 |
| WHERE 的 LIKE 与 NOT LIKE | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 对多字节文本分别检查单字符通配、ESCAPE 后的字面百分号及 NULL 行过滤 |
| WHERE 的常量数组 = ANY、= SOME 与 <> ALL | [`check_basic_relations`](../../scripts/pg_resident_relations.py) | 分别断言普通数组、含 NULL 数组及空数组的筛选结果；空数组的 <> ALL 保留 NULL 左值 |
| WHERE 中 IN 与 NOT IN 的单值和重复值列表 | [基础关系用例](../../scripts/pg_resident_relations.py) | 单值与重复值分别断言正向和否定谓词保留的行，输入中的 NULL 行均排除 |
| WHERE / HAVING 的别名作用域与分组排序绑定错误 | [`network-frontend-boundaries`](../../scripts/test_pg_resident.py) | 同名时 WHERE 和 HAVING 使用来源列；仅输出别名返回 42703，排序别名歧义返回 42702，越界分组序号返回 42P10 |
| GROUP BY () 与空输入上的 HAVING | [`check_basic_grouping_sets`](../../scripts/pg_resident_relations.py) | 检查普通输入的总计、空输入的零计数和 NULL 求和、普通键分组的零行，以及 HAVING 保留或过滤空输入总计 |
| 未带序号的多函数 ROWS FROM 与多目标生成器 | [生成器专项](../../scripts/test_pg_resident.py) | 两种多函数形式分别返回 0A000，均无结果、列描述或完成标签；同一连接随后仍可执行单函数 ROWS FROM |
| 无外层引用的 LATERAL generate_series | [生成器专项](../../scripts/test_pg_resident.py) | 分别用表函数和派生表写法，将两条业务行与固定三值序列连接，逐行核对完整六行结果 |
| 左连接空的非相关 generate_series | [生成器专项](../../scripts/test_pg_resident.py) | 普通 LEFT JOIN 与显式 LEFT JOIN LATERAL 分别连接反向空序列，两条业务行都保留，生成值与 WITH ORDINALITY 序号均补 NULL |
| 单函数 ROWS FROM | [生成器专项](../../scripts/test_pg_resident.py) | INTEGER 和 BIGINT 均对照升降序、反向范围与 NULL 起点的空结果，分别核对带及不带 WITH ORDINALITY 时的结果、列名与 OID；省略别名的单行和空结果仍核对 generate_series、ordinality 两列 |
| INTEGER/BIGINT generate_series、WITH ORDINALITY、SELECT 列表生成器 | [`native-generators`](../../scripts/test_pg_resident.py) | 分别校验步长、端点、NULL 输入、空结果和返回 OID；序号从 1 开始 |
| SELECT 列表中的 generate_series 单行与零行结果 | [生成器专项](../../scripts/test_pg_resident.py) | INTEGER 和 BIGINT 分别检查等端点、反向范围和 NULL 起点，核对单行或零行结果、列名、OID 与 SELECT 完成计数 |
| INTEGER 与 BIGINT 的两参数及三参数 generate_series | [`native-generators`](../../scripts/test_pg_resident.py) | 每个签名检查固定结果与返回 OID；覆盖默认步长、正负步长及每个参数位置独立为 NULL 的空结果 |
| 限定名 generate_series、默认序号列、生成器准入边界 | [`native-generators`](../../scripts/test_pg_resident.py) | 检查 `pg_catalog.generate_series` 的单行值及两个默认列名与 OID；NUMERIC 签名及 UNNEST 返回 0A000 |
| generate_series 的非整数签名 | [生成器专项](../../scripts/test_pg_resident.py) | 两种 NUMERIC 签名、TIMESTAMP 加 INTERVAL 签名和两种 TIMESTAMPTZ 签名分别返回 0A000，且无行、列描述或完成标签 |
| 三参数 generate_series 的等端点与反向步长 | [生成器专项](../../scripts/test_pg_resident.py) | INTEGER 和 BIGINT 分别断言正负步长在起止相等时返回一行，步长方向无法到达终点时返回零行；同时核对返回 OID |
| INTEGER 与 BIGINT generate_series 的上下界 | [生成器专项](../../scripts/test_pg_resident.py) | 正负步长分别触及 INTEGER 最大值与最小值，核对两行精确值、从 1 开始的序号，以及数值列与序号列各自的 OID |
| BIGINT 降序序列的上下界与行号 | [生成器专项](../../scripts/test_pg_resident.py) | 负步长分别从 BIGINT 最大值开始、到 BIGINT 最小值结束，断言两条精确值及序号 1、2 |
| 降序 generate_series 的行号与输出顺序 | [生成器专项](../../scripts/test_pg_resident.py) | INTEGER 与 BIGINT 负步长跨零时按生成顺序从 1 编号；过滤零并按值升序输出后，剩余行仍保留原编号 |
| WITH ORDINALITY 的零行结果描述 | [生成器专项](../../scripts/test_pg_resident.py) | INTEGER、BIGINT 反向空区间和 BIGINT NULL 参数均返回零行，仍保留默认值列和 ordinality 两列及各自 OID |
| generate_series 的混合整数参数与部分列别名 | [`native-generators`](../../scripts/test_pg_resident.py) | 两参数和三参数调用分别混用 INTEGER 与 BIGINT，核对数值和序号都返回 BIGINT，仅重命名数值列时序号仍名为 ordinality |
| generate_series 的预备语句重绑 | [`native-generators`](../../scripts/test_pg_resident.py) | INTEGER 与 BIGINT 的两参数和三参数签名均覆盖通用与自定义计划，核对数值与序号 OID、各参数位置的 NULL、等端点及反向空集；三参数另查负步长和零步长报错后的重绑，BIGINT 用超过 2⁵³ 的输入验证精度 |
| SHOW、SET SESSION、SET LOCAL、RESET、SAVEPOINT、ROLLBACK TO、ROLLBACK、COMMIT | [resident PG 公共夹具](../../scripts/test_pg_resident.py) | 保存点和回滚恢复旧值；提交后恢复会话值，RESET 恢复初始值 |
| SET TO DEFAULT、RELEASE SAVEPOINT | [resident PG 公共夹具](../../scripts/test_pg_resident.py) | SET TO DEFAULT 恢复初始配置；释放保存点后事务内仍保留局部值，回滚事务后恢复初始值 |
| 同名 SAVEPOINT 的回滚与释放 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 首次回滚恢复最近同名保存点的局部配置，释放它后同名回滚恢复较早保存点的配置；业务表仍可读取，事务结束后恢复会话值。行为依据 [PostgreSQL 17 SAVEPOINT](https://www.postgresql.org/docs/17/sql-savepoint.html) |
| 释放后重新使用保存点名称 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 释放同名的最后一个保存点后重新声明，ROLLBACK TO 恢复新保存点记录的局部配置 |
| 带引号的保存点名称 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 混合大小写的带引号名称和不带引号的同形名称各自恢复不同配置；释放前者后回滚该名称返回 3B001，仍可回滚到后者并继续读取业务表 |
| 已释放的保存点与 ROLLBACK TO 简写 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | RELEASE 简写释放内层保存点后，再次释放或回滚到该点均返回 3B001；事务失败期间查询、声明新保存点及释放仍存在的外层保存点均返回 25P02 且无结果或完成标签；回滚到外层保存点后可继续读取业务表 |
| SAVEPOINT、RELEASE 与 ROLLBACK TO 的完成标签 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 建立保存点、用简写释放及回滚分别返回 SAVEPOINT、RELEASE、ROLLBACK，均无结果行或列描述 |
| 显式事务外的保存点操作 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | SAVEPOINT、RELEASE SAVEPOINT、ROLLBACK TO SAVEPOINT 均返回 25P01，无结果行、列描述或完成标签；每次失败后同一连接仍可读取业务表 |
| RELEASE SAVEPOINT 外层保存点 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 释放外层后保留事务内设置和读取能力，外层及其内层均不可回滚，返回 3B001；更早的保存点仍可用于恢复 |
| ROLLBACK TO 外层保存点 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | WORK 和 TRANSACTION 写法均可回滚到外层，恢复分区数并保留目标保存点，返回 ROLLBACK 标签且无结果行或列描述；之后创建的内层保存点返回 3B001 |
| 事务内 SET SESSION 与 SET LOCAL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种设置顺序分别核对每次赋值立即可见；COMMIT 保留事务内的会话值，ROLLBACK 恢复事务前的会话值，重置后仍能查询业务表 |
| 保存点回滚与释放对 SET SESSION 的影响 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 保存点前后分别设置会话值，ROLLBACK TO 后提交保留早期值，直接 RELEASE 后提交保留较晚值；两种路径均核对提交前后配置 |
| SET LOCAL TO DEFAULT 与 SET SESSION TO DEFAULT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 事务内临时恢复分区数默认值并读取业务表，提交和回滚均重新显现会话值；会话级 TO DEFAULT 恢复连接初始值 |
| 省略 SESSION 的 SET 等号与 TO 写法 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种写法各检查会话级赋值可由 SHOW 读回，再用 DEFAULT 恢复初始分区数 |
| 事务外的 SET LOCAL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通值和 DEFAULT 均返回 SET 完成标签，无数据行或列描述，后续 SHOW 仍返回原会话值 |
| 事务内的 RESET 与 SET SESSION TO DEFAULT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种语句分别核对 RESET、SET 完成标签且无结果，事务内立即看到默认值；提交保留默认值，回滚恢复原会话值，随后可读取业务表 |
| 事务内的 RESET ALL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 同时恢复分区数与结果批次行数；提交保留默认值，回滚恢复事务前的两个设置，预备语句均可继续执行 |
| SET NAMES 与 SET NAMES DEFAULT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 从 UTF8 切换到 LATIN1 后核对会话编码并读取数字业务列，恢复默认后再读取 UTF8 文本 |
| SET NAMES 的无效编码名 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 当前编码为 UTF8 或 LATIN1 时均返回 22023，并核对连接仍使用原编码 |
| 事务内 SET LOCAL NAMES | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 切到 LATIN1 后仍能读取数字业务列，COMMIT 和 ROLLBACK 分别恢复 UTF8 并再次核对中文文本 |
| SET SESSION 与 RESET 的连接隔离 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两个连接使用不同的 lemo.query_partitions 值，检查一侧 SET 或 RESET 后另一侧仍保留自己的设置 |
| trace 与会话最近查询 ID | [脚本内部的 `trace-contract`](../../scripts/test_pg_resident.py)，未在 `pg_resident` 注册为可选 case | 检查 trace 默认关闭、SET 的连接隔离、SET LOCAL 随事务结束恢复及 RESET；最近查询 ID 在新连接为空，业务查询后各连接取得自己的 ID，本地 SELECT 保留原值 |
| 写入操作 ID 的 SET 与 RESET | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 接受 32 位小写十六进制值；空串、长度错误、大写和非十六进制字符返回 22023 并保留旧值，RESET 恢复初始状态 |
| SHOW lemo.session_last_write_operation | 旧格式专项已退出；受管 Iceberg 对应断言需单独核对 | 初始为空，EXPLAIN 与只绑定和描述写入 Portal 后仍为空；写入后记录操作 ID，读取保留该值，下一次写入产生新 ID |
| 会话最近操作 ID 的只读属性 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 最近查询、写入和 DDL 的操作 ID 均可 SHOW，分别断言 SET 赋值、SET TO DEFAULT 和 RESET 返回 55P02 并保留原值 |
| 写入回执查询 | [Iceberg PG 集成用例](../../scripts/test_pg_iceberg.py) | NULL 返回 NULL，格式错误返回 22023，未登记 ID 返回 unknown；已有断言检查 ready、committed 和不同角色的查询结果 |
| `lemo_compile(text)` 与 `lemo_execution_stats()` | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 单条业务 SELECT 返回原生计划，NULL 返回 NULL；空输入、非业务 SELECT、多语句和非 SELECT 返回 0A000，语法错误及未知列保留各自的 SQLSTATE；统计函数返回当前连接的 backend_pid |
| 显式 ON TABLE 的重新授予与撤销 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 同一低权限连接在 GRANT SELECT ON TABLE 后恢复业务读取，执行 REVOKE SELECT ON TABLE 后再次返回 42501 |
| 表 SELECT 权限、GRANT、REVOKE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 同一低权限连接在授予前和撤销后得到 42501，获授权时查询并检查结果 |
| GRANT 与 REVOKE USAGE ON SCHEMA | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 核对 GRANT、REVOKE 完成标签且无数据行或列描述，通过 has_schema_privilege 确认授权变化；保留表 SELECT 时撤销 USAGE 返回 42501，重新授予后同一连接恢复读取 |
| 表级 GRANT 与 REVOKE SELECT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 授权与撤销返回 GRANT、REVOKE 且无数据行或列描述；has_table_privilege 依次显示无权限、有权限、无权限，对照读取成功及撤销后的 42501 |
| 未获授权的 SET ROLE 与 SET SESSION AUTHORIZATION | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 低权限连接分别用两种命令尝试切换到夹具管理角色，均返回 42501，且无完成标签；同一连接随后仍能查询，当前角色和会话角色均保持原值 |
| USER、CURRENT_ROLE、CURRENT_USER、SESSION_USER | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 逐列核对身份表达式，前三项随 SET ROLE 切换并随恢复语句还原，SESSION_USER 始终保持连接身份 |
| SET 与 RESET SESSION AUTHORIZATION | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 设置后 USER、CURRENT_ROLE、CURRENT_USER 和 SESSION_USER 均为目标角色，目标角色可读业务表；RESET 恢复四项初始身份 |
| 事务内的 SET SESSION AUTHORIZATION | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 只读事务切换授权后核对四种身份表达式及业务读取；提交后保留新身份，回滚后恢复旧身份，RESET 最终恢复认证身份 |
| SET ROLE NONE 与 RESET ROLE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | SET ROLE 改变 current_user 且授权角色可读业务表；两种恢复语句分别核对 current_user 恢复，session_user 始终保持原值 |
| SET LOCAL ROLE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 授权时局部角色可读业务表，撤权后返回 42501；提交与回滚分别检查当前角色恢复，原角色仍可读表 |
| 事务内的会话级 SET ROLE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 核对 SET 标签；COMMIT 保留切换后的当前角色，ROLLBACK 恢复事务前角色，SESSION_USER 保持连接身份，RESET ROLE 后恢复原身份 |
| 表级与列级 SELECT 权限的完成状态 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | libpq 检查获准的查询返回 SELECT 1，撤销表级权限或读取未获准的列时返回 42501 且完成标签为空 |
| 仅授予单列 SELECT 时的星号投影 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 核对目标列获授权、其余列与整表未获授权；普通和限定星号均因包含未授权列返回 42501，无完成标签；撤销后两列均未获授权 |
| 仅授予单列 SELECT 时的 COUNT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | COUNT(*)、COUNT(1) 和 COUNT(已授权列) 均完成且核对计数，COUNT(未授权列) 返回 42501，无完成标签 |
| 排序、分组和 HAVING 的列级权限 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 输出只读取已授权列或 COUNT(*) 时，ORDER BY、GROUP BY 或 HAVING 使用未获授权的 amount 仍返回 42501，无完成标签 |
| 撤销列级 SELECT 后重新执行预备语句 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 低权限连接先准备并成功执行单列读取，另一连接撤销列授权后，直接读取与 EXECUTE 均返回 42501 且无完成标签；仅恢复原列授权后直接重试原预备语句可读取，随后仍可释放 |
| 列 SELECT 权限 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 单列授权后可查询该列，未授权列无论用于投影还是 WHERE 都返回 42501，撤销后原查询也拒绝 |
| BEGIN READ ONLY、DECLARE、FETCH、CLOSE、COMMIT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 游标分段与剩余结果计数，拒绝负向读取，提交后确认无活动查询 |
| SET TRANSACTION 与业务读取的隔离级别 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | READ COMMITTED、READ ONLY 可读取业务表，SHOW 核对实际配置；READ UNCOMMITTED、REPEATABLE READ、SERIALIZABLE 返回 0A000 |
| 首次查询后的 SET TRANSACTION | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | READ COMMITTED 只读事务读取业务表后，设置 READ WRITE、REPEATABLE READ、DEFERRABLE 或 NOT DEFERRABLE 均返回 25001 且无结果或完成标签；同一事务的后续查询返回 25P02，回滚后可读 |
| 保存点内的 SET TRANSACTION | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 首次读取前已创建保存点时，改为读写、REPEATABLE READ、DEFERRABLE 或 NOT DEFERRABLE 均返回 25001；回滚到保存点后可读取，且仍处于 READ COMMITTED 只读事务 |
| 事务外的 SET TRANSACTION | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 在显式事务外请求与默认值相反的访问模式或 DEFERRABLE 属性，均返回 SET 且无结果，随后普通 BEGIN 仍继承原默认值 |
| SET TRANSACTION DEFERRABLE、NOT DEFERRABLE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | READ COMMITTED 只读事务分别检查 SHOW 返回 on、off，业务表仍可读取，回滚恢复原属性 |
| SET SESSION CHARACTERISTICS 的默认 DEFERRABLE 属性 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种会话默认值分别检查事务继承和显式覆盖，均可读取业务表；回滚后保留会话默认值，RESET 恢复连接初始值 |
| SET TRANSACTION 的四种隔离级别 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 事务内逐项设置并用 SHOW 核对隔离级别；READ COMMITTED 可读业务表，其余三种读取返回 0A000，每次回滚后均能继续读取 |
| START TRANSACTION、END 与 ABORT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | READ ONLY 事务能读业务表，END 和 ABORT 的裸写法及显式 WORK、TRANSACTION 写法分别返回 COMMIT 和 ROLLBACK 标签并恢复会话配置；READ WRITE 事务读取返回 25006，退出后可继续读取 |
| 失败事务中的 COMMIT 与 END | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 裸写法及 WORK、TRANSACTION 后缀共六种均返回 ROLLBACK 标签，撤销事务内会话设置并恢复业务读取 |
| 失败事务中的 COMMIT AND CHAIN 与 END AND CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种写法均返回 ROLLBACK 并撤销会话设置；接续事务属性与未加载扩展的同版本 PostgreSQL 比较。若接续事务为读写，业务读须返回 25006；转入只读事务后验证保存点和业务读取 |
| BEGIN、COMMIT、ROLLBACK 的 WORK 与 TRANSACTION 写法 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种 BEGIN 写法均能开启只读事务并读取业务表；四种提交和回滚写法均结束事务、恢复会话配置并返回标准 COMMIT 或 ROLLBACK 标签，事务外 SAVEPOINT 返回 25P01，业务表随后仍可读取 |
| SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通 BEGIN 继承只读默认值并允许业务读取；显式 READ WRITE 覆盖单次事务且读取报 25006，下一次 BEGIN 仍为只读，RESET 恢复初始默认值 |
| SET SESSION CHARACTERISTICS 的默认隔离级别 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 设置会话默认 REPEATABLE READ，普通事务继承并拒绝业务读取；显式 READ COMMITTED 仅覆盖当前事务并允许读取；RESET 恢复初始默认级别 |
| COMMIT AND CHAIN、ROLLBACK AND CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种链式结束均保留新事务的只读属性和隔离级别，新事务恢复会话分区数并继续读取业务表，最终回滚后无活动查询；分别断言 COMMIT、ROLLBACK 完成标签且不返回结果行或列描述 |
| 失败事务中的 COMMIT | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 保存点错误后执行 COMMIT，完成标签为 ROLLBACK，事务内的会话设置撤销，同一连接随后可读取业务表 |
| COMMIT AND NO CHAIN、ROLLBACK AND NO CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种写法均恢复会话配置；SAVEPOINT 返回 25P01，随后同一连接仍可读取业务表且无活动查询；分别断言 COMMIT、ROLLBACK 完成标签且不返回结果行或列描述 |
| END 与 ABORT 的 AND CHAIN 和 AND NO CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两种命令各检查续接和结束事务时的完成标签、事务属性及局部设置；在事务外执行 AND CHAIN 返回 25P01 |
| 事务内带 WORK 或 TRANSACTION 的 AND CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | COMMIT、END、ROLLBACK、ABORT 的两种显式写法均检查结束标签、接续事务继承只读属性及隔离级别，并核对上一事务的 SET LOCAL 已撤销 |
| 事务内带 WORK 或 TRANSACTION 的 AND NO CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | COMMIT、END、ROLLBACK、ABORT 的两种显式写法均核对完成标签、事务结束后只读设置恢复、SAVEPOINT 返回 25P01，以及连接仍可查询业务表 |
| 事务外的 AND NO CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | COMMIT、END、ROLLBACK、ABORT 分别返回对应的完成标签且无结果行或列描述；随后 SAVEPOINT 返回 25P01，业务表仍可读取 |
| 事务外的 COMMIT AND CHAIN 与 ROLLBACK AND CHAIN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 无活动事务时两条命令分别返回 25P01，无行、列描述或完成标签；同一连接仍能查询业务表 |
| PREPARE TRANSACTION、COMMIT PREPARED、ROLLBACK PREPARED | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 三种两阶段事务语句在事务外及显式只读事务中均返回 0A000，无完成标签或预备事务记录，随后同一连接可读取业务表 |
| FETCH FORWARD 0、FETCH NEXT、FETCH ALL、CLOSE ALL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 首次读取前 FETCH FORWARD 0 返回 FETCH 0、零行和 BIGINT 列描述，随后仍从首行开始，读完剩余行后返回空结果，空输入游标也返回零行；批量关闭后，已读完、未开始读取及已读一行的三个游标均返回 34000 |
| CLOSE ALL 的目录与完成状态 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 关闭前核对目录中同时存在已读尽、未开始读取及读取了一行的游标；首次及重复关闭均返回 CLOSE CURSOR ALL，无行或列描述，目录为空 |
| CLOSE ALL 的完成标签与空游标集合 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 有游标和无游标时分别执行 CLOSE ALL，均返回 CLOSE CURSOR ALL 且无结果行或列描述，每次执行后 pg_cursors 均为空 |
| FETCH NEXT IN 与 FETCH FORWARD ALL IN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 关闭并复用同名游标后，分别读取首行和剩余行，断言两次 FETCH 1，读尽后返回 FETCH 0 |
| FETCH 有行与游标读尽时的列描述 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 从同一游标读取一行、再读剩余一行和读尽后再次 FETCH，分别核对 FETCH 1 或 FETCH 0，并确认三次均返回 user_id 的 BIGINT 列描述 |
| pg_cursors 中的游标生命周期 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 声明后核对名称及 holdable、binary、scrollable 属性；读取耗尽后记录仍可见，CLOSE 后移除；尚未读完的普通游标在 CLOSE、COMMIT 或 ROLLBACK 后也从目录移除 |
| pg_cursors 的语句与创建时间 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 声明后检查 statement 含游标查询文本、creation_time 有值；读取耗尽后两列保持声明时的值 |
| 保存点回滚前后的游标可见性 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 回滚到保存点关闭之后声明并已读取的游标，保留之前声明的游标及读取位置；整个事务回滚后两者均从 pg_cursors 移除 |
| 释放保存点后的游标可见性 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 保存点内声明并读取首行的游标在 RELEASE 后保留目录记录和读取位置，父事务提交后关闭 |
| 显式事务外的 DECLARE CURSOR | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 无保持游标在事务外声明返回 25P01，无完成标签；随后的 FETCH 返回 34000，在只读事务内用同名重新声明后可读取 |
| DECLARE CURSOR 的完成状态 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通游标和显式 NO SCROLL 游标的成功声明均返回 DECLARE CURSOR，无结果行或列描述，随后正常 FETCH |
| 同一事务内重复声明游标 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 首次读取前和已读取一行后尝试重名声明，均返回 42P03 且无结果、列描述或完成标签；回滚到保存点后，原游标按原查询从当前位置继续读取 |
| 单个游标的 CLOSE 与名称复用 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 成功关闭返回 CLOSE CURSOR 且无结果行或列描述，目录移除该游标；再次关闭返回 34000 且无结果或完成标签。回滚到保存点后可以用同名声明新游标并读取新查询 |
| 带引号的游标名称 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 带引号的混合大小写名称与不带引号的同形名称可在同一事务内共存；关闭前者后，后者仍返回自己的行，前者返回 34000 |
| pg_cursors 的连接隔离与关闭 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 同一连接列出大小写不同的两个游标，另一连接查不到这两个名称；关闭一个游标后目录只保留另一个。第二个连接声明同名游标后只看到自己的记录；第一个连接关闭同名游标，第二个仍可从原位置继续读取。 |
| FETCH FORWARD 超过剩余行数 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 对三行游标请求十行，返回实际三行和 FETCH 3；再次请求返回零行和 FETCH 0 |
| FETCH 的省略行数、IN 与 FROM | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 显式声明 WITHOUT HOLD 的游标，分别用默认行数、FORWARD 省略行数和显式一行读取，断言依次返回三行，读完后返回空结果；四次读取均核对 FETCH 完成计数和 user_id 的 BIGINT 列描述 |
| FETCH 与 MOVE 的命令完成计数 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | FETCH 核对取到一行和读尽后的计数，MOVE 核对移动零行、一行和全部三行的计数及无数据返回 |
| 空结果游标的 MOVE 与 FETCH 完成标签 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | MOVE FORWARD ALL 返回 MOVE 0 且无数据行或列描述，FETCH ALL 和 FETCH NEXT 均返回 FETCH 0 且无数据行。两种 FETCH 仍返回按投影顺序排列的 BIGINT 和 TEXT 列描述。 |
| MOVE FORWARD 超过剩余行数 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 先读取首行，再请求移动十行，完成标签按剩余行数返回 MOVE 2；再次移动返回 MOVE 0，后续 FETCH 返回零行 |
| 游标前向行数等于剩余量及 BIGINT 上界 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | FETCH 和 MOVE 分别请求恰好剩余的行数及 BIGINT 最大值，完成标签按实际行数计数，后续请求返回零行或零计数 |
| MOVE FORWARD 与 MOVE FORWARD ALL | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 移动零行后仍能读取首行，移动一行后下一次读取返回第三行，移动全部行后再读返回空结果；MOVE 均不返回数据行 |
| MOVE 的默认方向、NEXT、FORWARD 与数字简写 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 四种写法各从新游标跳过首行，返回 MOVE 1 且无结果描述或数据行；再 FETCH ALL 只返回后续两行 |
| 游标提交关闭、SCROLL、WITH HOLD、FETCH BACKWARD | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通游标提交后返回 34000；显式滚动、跨提交保留和向后读取均返回 0A000，回滚后确认无活动查询 |
| 游标的非前向读取与定位 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | FETCH 和 MOVE 分别检查 BACKWARD、PRIOR、FIRST、LAST、ABSOLUTE、RELATIVE 均返回 0A000，每次回滚后确认无活动查询 |
| 游标的负数前向行数 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | FETCH FORWARD -1 与 MOVE FORWARD -1 均返回 0A000，无行、列描述或完成标签；回滚到保存点后仍可读取原先剩余的全部行 |
| 部分读取后的 CLOSE、COMMIT、ROLLBACK | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 十行结果只取首行，分别关闭游标、提交或回滚，确认无活动查询、游标返回 34000 且同一会话可继续读表 |
| CREATE / REPLACE / DROP FUNCTION、可内联 SQL 标量函数 | [`native-sql-udf`](../../scripts/test_pg_resident.py) | 普通位置、默认和命名参数，STRICT 与 NULL 输入；替换定义后重用预备语句，删除后得到 42883 |
| DROP VIEW 的默认行为、RESTRICT 和 CASCADE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 存在依赖视图时默认写法与显式 RESTRICT 均返回 2BP01，源视图与依赖视图仍能读取业务行；CASCADE 后两个视图均返回 42P01 |
| 同一 DROP VIEW RESTRICT 中的源视图与依赖视图 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 按源视图在前、依赖视图在前两种顺序同批删除，均返回 DROP VIEW 并清理两项目录记录，底层业务表 OID 和数据行数保持原值 |
| DROP VIEW IF EXISTS 与缺失视图 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 删除缺失视图返回 42P01，带 IF EXISTS 成功，视图仍不可查询，原业务表仍能读取 |
| DROP VIEW 的对象类型检查 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通 DROP VIEW 和带 IF EXISTS 的写法指向已存在的业务表时均返回 42809，无行、列描述或完成标签，表 OID 与查询行数保持原值 |
| DROP VIEW 的完成标签与目录清理 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | CASCADE 删除已有视图和缺失视图上的 IF EXISTS 均返回 DROP VIEW，无数据行或列描述；级联删除后源视图与依赖视图的目录记录均消失 |
| 多目标 DROP VIEW 的缺失对象 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两个现有视图之间列出一个缺失视图，普通 DROP 返回 42P01 且两个视图仍可读；加 IF EXISTS 后返回 DROP VIEW，三个名称均不再出现在目录中 |
| 多目标 DROP VIEW 混入业务表 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 普通写法及 IF EXISTS 均在两个现有视图之间列入业务表，返回 42809 且无结果或完成标签，两个视图及业务表 OID 保留，视图仍可读取 |
| ALTER VIEW IF EXISTS 与缺失视图 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 改名、改列名和迁移模式分别检查缺失视图返回 42P01；带 IF EXISTS 时返回 ALTER VIEW、无结果行或列描述，目录仍查不到原视图 |
| 带引号的视图名、列名与表别名 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 精确大小写的限定名读取业务行；分别省略列名、视图名、表别名的引号，断言 42703、42P01、42P01 |
| CREATE SCHEMA、ALTER SCHEMA RENAME TO 与 DROP SCHEMA | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 重复创建返回 42P06，IF NOT EXISTS 保留原 OID；改名保留 OID 并移除旧名称；删除后目录为空，重复删除返回 3F000，IF EXISTS 成功且目录仍为空；CREATE IF NOT EXISTS 可从缺失状态创建，重复执行保留新 OID |
| ALTER SCHEMA RENAME TO 保留已有视图 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 改名前在模式内创建视图；改名后旧限定名查询返回 42P01，新限定名保留视图 OID 和业务查询结果 |
| 模式 DDL 的成功完成标签 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 首次创建、已有模式的条件创建、改名、CASCADE 删除、缺失模式的条件删除和多目标删除均检查对应完成标签，无数据行或列描述 |
| CREATE SCHEMA AUTHORIZATION CURRENT_USER | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 显式指定模式名称及当前角色，核对 CREATE SCHEMA 完成标签和目录中的所有者 |
| CREATE SCHEMA AUTHORIZATION 与 ALTER SCHEMA OWNER TO | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 建立由指定角色拥有的模式，分别转给 CURRENT_USER、CURRENT_ROLE 和 SESSION_USER，核对 ALTER SCHEMA 标签、所有者及原 OID；每次再用显式角色名称转回 |
| 模式所有者角色不存在 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | CREATE SCHEMA AUTHORIZATION 和 ALTER SCHEMA OWNER TO 均返回 42704；创建失败后目录中无该模式，转移失败后原所有者及 OID 保留 |
| ALTER SCHEMA RENAME TO 的名称冲突 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 以原名、未加引号的大写名称或带引号的精确名称指定同名目标均返回 42P06，无行、列描述或完成标签，源与目标 OID 均保留；删除冲突目标后同一改名成功，保留源 OID；再次从旧名称改名返回 3F000，旧名称仍缺失且新名称保留 OID |
| DROP SCHEMA 的默认行为、RESTRICT 和 CASCADE | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 非空 schema 的 RESTRICT 返回 2BP01 并保留 schema 和视图；CASCADE 删除两者，视图引用返回 42P01，视图所引用的业务表仍可读取 |
| DROP SCHEMA CASCADE 的跨模式视图依赖 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 在 public 中创建依赖视图后删除源 schema，依赖视图的目录记录也被移除，public 的 OID 和底层业务表读取结果保持原值 |
| 多目标 DROP SCHEMA | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 一条语句删除两个空模式；先指定现有模式再指定缺失模式，不带 IF EXISTS 时返回 3F000 且前者保留原 OID；IF EXISTS 同时指定缺失和存在的模式也成功，逐个核对目录记录均为空 |
| ALTER VIEW SET SCHEMA | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 迁移后旧限定名返回 42P01，新限定名读取同一业务行，视图 OID 保持原值 |
| ALTER VIEW SET SCHEMA 的名称冲突 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 目标模式已有同名视图时返回 42P07，源和目标视图的 OID 与结果都保留；移除冲突目标后同一迁移成功 |
| ALTER VIEW SET SCHEMA 的目标模式不存在 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 迁移到不存在的模式返回 3F000，无行、列描述或完成标签，原限定名仍读取同一结果且原 OID 保持原值 |
| ALTER VIEW RENAME COLUMN、ALTER VIEW RENAME TO | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 改列名后旧列返回 42703，改视图名后旧名称返回 42P01；每次通过新名称读取同一业务行并核对视图 OID，改列名后列注释仍可读取 |
| ALTER VIEW 的改列名和改视图名冲突 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 重复列名返回 42701，旧列仍可读；目标视图名已存在返回 42P07，两个视图的 OID 和查询结果均保留，移除冲突后改名成功 |
| COMMENT ON VIEW、COMMENT ON COLUMN | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 分别读取业务视图与视图列的注释；初始均为 NULL，写入后返回各自文本，分别清除列注释与视图注释，核对另一条注释保留 |
| COMMENT ON VIEW 与 COMMENT ON COLUMN 的缺失目标 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 不存在的视图返回 42P01，不存在的视图列返回 42703，现有视图及其列的注释保持原值 |
| 视图与列注释的覆盖写入和空串清除 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 分别更新已有注释并核对 COMMENT 标签及新文本，覆盖 Unicode、单引号与纯空格文本，最后用空串清除；每次操作均核对另一条注释保留 |
| CREATE VIEW、CREATE OR REPLACE VIEW 与 DROP VIEW | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 业务表视图通过显式视图列名查询；替换定义后返回新的匹配行，删除视图后查询返回 42P01 |
| CREATE VIEW 的完成标签与重名错误 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 首次创建和兼容替换均返回 CREATE VIEW，无结果行或列描述；普通重名创建返回 42P07，原视图仍可读 |
| CREATE VIEW 的列名列表长度 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 两列查询指定三个列名时返回 42601，目录仍无视图；只指定首列时保留第二列的查询别名。依据 [PostgreSQL 17.4 DefineView](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/commands/view.c#L412-L437) |
| CREATE VIEW 的重名列 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 显式列表重名、显式名称与继承名称冲突、只用查询别名导致重名，三种写法均返回 42701，目录中不生成视图，改用唯一列名后可创建 |
| CREATE VIEW 列别名的大小写冲突 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 未加引号的大写列名与小写列重名，以及带引号和未加引号的同形小写列，均返回 42701；带引号的混合大小写名称可与小写列共存，两列名称分别出现在列描述中 |
| CREATE OR REPLACE VIEW 创建缺失视图 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 对目录中不存在的目标执行后，检查目录出现 OID，并能通过新视图读取原查询结果 |
| CREATE OR REPLACE VIEW 的对象标识与列名约束 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 兼容替换更新结果并保留视图 OID 和列注释；替换时尝试改列名返回 42P16，原结果和 OID 保留 |
| CREATE OR REPLACE VIEW 的列类型与列数约束 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 修改已有列的类型或删去已有列返回 42P16，原结果和 OID 保留；在末尾追加列成功，SELECT * 按原列、新列顺序返回且 OID 保留 |
| CREATE OR REPLACE VIEW 的定点列类型修饰 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 改变 NUMERIC 精度、标度或移除类型修饰均返回 42P16，原表列类型、视图 OID 及数据保持原值；相同精度与标度的替换成功 |
| 替换视图追加列时的依赖视图 | [resident PG 生命周期专项](../../scripts/pg_resident_lifecycle.py) | 追加列前使用星号创建依赖视图，追加后源视图输出新列，依赖视图仍只输出原先的一列，且每次替换后读到新匹配行，两张视图的 OID 均保持原值 |
| SQL 标量函数的重载与命名参数写法 | [`native-sql-udf`](../../scripts/test_pg_resident.py) | INTEGER 与 BIGINT 实参分别绑定同名函数的对应签名，删除 BIGINT 重载后 INTEGER 仍可调用；命名参数覆盖 => 与 := |
| SQL 标量函数的显式 NULL 策略与 DROP FUNCTION IF EXISTS | [`native-sql-udf`](../../scripts/test_pg_resident.py) | 分别检查 CALLED ON NULL INPUT 与 RETURNS NULL ON NULL INPUT 的 NULL 和普通参数；重复删除返回 42883，带 IF EXISTS 成功 |

以[当前能力矩阵](../development/capabilities.md)及其指向的 SQL 合同确定范围。对每种已支持的语句形态、运算符、公开类型、函数签名及前端行为，登记一个通过正式 SQL 入口、带有可观察断言的最小用例。已有专项中的断言可以承接该功能项。类型和函数签名按实际前端准入登记，内部类型及未获准的重载不计入分母。复杂组合另由对应专项覆盖。

现有 `pg_resident_values` 中的[基础查询用例](../../scripts/pg_resident_values.py)使用共享输入逐项检查常量、VALUES、投影、过滤与空结果、四则运算、比较、布尔及 NULL 判断、CAST、CASE、COALESCE 和列表成员判断。该组完成后输出 `basic-select-acceptance.json`，逐条保留用例、SQL 和断言结果。覆盖统计分别记录已定位断言、当前制品已通过和待核实项。

盘点已有断言时，公开类型从[类型用例](../../scripts/pg_native_query_types.py)查起，关系运算从[关系用例](../../scripts/pg_resident_relations.py)查起，窗口函数与帧从[窗口用例](../../scripts/pg_resident_windows.py)查起。受管表和目录行为沿[受管 Iceberg 专项](../../scripts/test_pg_iceberg.py)和[目录专项](../../scripts/test_pg_resident_catalog.py)核对。登记到具体 SQL 和断言，入口名称只用于定位。

`TABLESAMPLE BERNOULLI` 的[扩展评估](../../scripts/test_pg_resident.py)检查映射关系的描述导出与拒绝路径，实际 SQL 包含零比例 SYSTEM 与限定名的满比例 BERNOULLI；采样拒绝均核对 0A000、无结果行、列描述和完成标签。[采样接线合同](../reference/planning-kernel.md#samplev27-bernoulli-来源接线lp-bound-96运行未验)所述范围不能当作 SQL 采样结果覆盖。

显式和隐式 `LATERAL generate_series` 的[扩展评估](../../scripts/test_pg_resident.py)在 `lateral_series_forms` 对照表函数与等价派生表导出的描述，覆盖 `CROSS JOIN`、`LEFT JOIN … ON` 及部分外层引用。同一专项的 `lateral_series` 直接执行 `CROSS JOIN LATERAL generate_series(1,a.id)`，断言返回 `0A000` 和零行；相关参数包含除法的描述请求也检查 `0A000`。逐行生成与左连接补 NULL 仍缺少成功执行用例。

`ROWS FROM` 的[扩展评估](../../scripts/test_pg_resident.py)在 `rows_from_ordinal_forms` 检查不同长度的序列、`WITH ORDINALITY` 和部分关联形态能导出描述，逐项断言附加生成器数。PG 预备语句和 Portal 描述另检查通用与自定义计划在绑定普通值和 NULL 后的列描述一致。同一专项的 `rows_from_combined_ordinal` 直接提交带序号的双函数查询，断言返回 0A000 和零行。[原生执行入口](../../modules/query/native_planning/src/query/query.cpp)将带序号的多函数输入限制在分析模式。逐行配对、补 NULL 和序号目前只有描述层证据，执行准入见[能力矩阵](../development/capabilities.md)。

#### 已核对范围的覆盖计数

既有用例登记按行为描述计行。下表按已核对范围中的运算符、SQL 写法及输入类型签名计数，同一签名下的正常值和 NULL 断言合计为一个项目。「有断言」表示正式 SQL 测试源码含对应输入和预期结果。各行的分母仅适用于列出的范围，全量 SQL 支持项仍待逐类核对。新增断言仍待运行验证。

| 已核对范围 | 项目数 | 有断言 | 缺断言 | 断言入口 |
|---|---:|---:|---:|---|
| 数值二元四则运算，六种数值类型的有序操作数对 | 144 | 144 | 0 | [基础类型算术](../../scripts/pg_resident_values.py) |
| 数值一元正负号，六种数值类型 | 12 | 12 | 0 | [基础类型算术](../../scripts/pg_resident_values.py) |
| INTEGER 比较，六种普通运算符及各自的 pg_catalog 限定写法 | 12 | 12 | 0 | [公开类型专项](../../scripts/pg_native_query_types.py) |
| 同型取余，三个整数类型和定点 NUMERIC 的 %、MOD 和 pg_catalog.MOD | 12 | 12 | 0 | [公开类型专项](../../scripts/pg_native_query_types.py) |
| **本表合计** | **180** | **180** | **0** | |

比较及四则运算的入口依据见 [PostgreSQL 表达式适配](../../modules/frontend/postgres/src/pg/plan_adapter.c)。表内每行按自身维度计数，其他输入类型的比较、异型取余、日期算术及其他语法形式的支持项继续按各自的源码合同核对。

#### 尚待逐项核对

| 范围 | 已明确的源码证据 | 待核对 |
|---|---|---|
| 新增用例运行状态 | 当前覆盖登记指向 SQL 与预期断言 | 对应源码和制品的运行证据待补；旧基线报告只用于其已经执行的用例 |

<a id="7-其他私有-pg-重复准备"></a>
## 7. 夹具职责与重复计算

后端、扫描与表测试通过直接 owned 计划覆盖其合同；SQL 前端专项使用真实 resident PG，二者不能互相代替。普通文件、内部表、Hudi/Iceberg 与独立 oracle 的准备分别归对应夹具，不能为了减少进程而删掉隔离、快照或故障检查。

`pg_resident` 拥有公共绑定与代表查询检查，窗口、关系组合、值/参数及 live AQE 分别归 `pg_resident_windows`、`pg_resident_relations`、`pg_resident_values`、`pg_resident_aqe`。权限、Portal 描述、取消与故障恢复分属[不同的 resident 入口](runner.md#resident-专项的夹具与公共检查)。各入口各自启动与清理 fixture，运行其中一项不代表其他项通过；其他专项保留自身场景。哪些具名 case 可省略 TPC-DS 数据、哪些必须准备公共夹具，以 `scripts/test_pg_resident.py` 的显式清单及输出 manifest 为准。Hudi oracle 的 session 复用必须保留新会话、缓存清理、deadline 和进程所有权；资源锁与并发由统一入口控制。

`physical_optimizer` 是独立链接的 PP 优化契约入口，广播选择断言从 `native_physical_contract` 迁入，保留阈值/显式策略/未知和关闭反例，并验证 Hash 选择记录及 Window 最小上界规则；后者继续拥有必要准备和物理合同，追加无证明不产生属性、过期/非法 Hash 选择记录拒绝。真实自动广播和 Exchange 复用仍由对应原生物理专项验证，不因独立 UT 通过而省略交接证据。

### 原生 RDD、AQE 和 Aggregate 集成夹具

下表各组按行为注册为 IT，沿用原资源槽位。每个 RDD 入口的 CTest 超时为 180 秒，每个 AQE 和 Aggregate 入口为 240 秒。全量测试包含下表全部入口。

| 原入口 | 当前选择 | 断言范围 |
|---|---|---|
| `native_rdd_execution` | `native_rdd_execution`、`native_rdd_sampling`、`native_rdd_sample_aggregate`、`native_rdd_sample_count_star`、`native_rdd_sample_count_value`、`native_rdd_sample_count_other`、`native_rdd_composition`、`native_rdd_metrics`、`native_rdd_generate_metrics`、`native_rdd_map_generate_metrics`、`native_rdd_inline_stack_metrics`、`native_rdd_expand` | 基本 EP、采样、采样聚合、Union/Cartesian 组合、指标完成和 Expand |
| `native_aqe_rdd_execution` | `native_aqe_rdd_execution`、`native_aqe_source_shuffle_recovery`、`native_aqe_intermediate_shuffle_recovery`、`native_aqe_nested_shuffle_recovery`、`native_aqe_source_drivers`、`native_aqe_extended_source_chains`、`native_aqe_result_actions`、`native_aqe_generation_recovery`、`native_aqe_final_result_recovery`、`native_aqe_lifecycle` | AQE 制品回放、Shuffle 恢复、Source Driver、结果 Action、代际恢复、两种结果交付的恢复、生命周期和取消 |
| `native_aggregate_rdd_execution` | `native_aggregate_rdd_basic`、`native_aggregate_rdd_grouping_sets`、`native_aggregate_rdd_distinct`、`native_aggregate_rdd_distinct_pairs`、`native_aggregate_rdd_distinct_mixed_counts`、`native_aggregate_rdd_distinct_arity`、`native_aggregate_rdd_distinct_two_group_keys`、`native_aggregate_rdd_distinct_three_group_keys`、`native_aggregate_rdd_distinct_rewrite` | 各入口只编译所属行为组的计划，执行与回放在同一入口完成。完整覆盖须选择全部九项 |

### Spark SQL CLI 值与 Range 入口

`spark_sql_values` 验证值、类型、集合操作及窗口等行为，`spark_sql_range` 独立验证 Range 表函数的行、类型及非法参数。两者各自管理本机夹具。Range 注册八个具名 pytest 用例，共享集群夹具，每个用例在独立 CLI 会话执行，也可单独选择。值、表达式和日期时间入口的无状态成功语句可分批共用 CLI 启动，按结果分隔符逐 case 检查原有行序或行袋。需要独立会话配置、词法边界或非零退出码的用例保留各自进程，专用 oracle 和比较逻辑继续由各自场景维护。

### Range RDD 集成夹具

| 入口 | 独立行为 |
|---|---|
| `native_range_rdd_execution` | 数值边界、步长、分区、基础 P/F 和非法输入拒绝 |
| `native_range_rdd_limits` | 局部、收集及非终端截取，覆盖空输入、零上限和偏移 |
| `native_range_rdd_ordered_limits` | 排序与截取组合，覆盖升降序、自然顺序和分布要求 |
| `native_range_rdd_sort_exchanges` | Range 和固定扫描输入的排序准备与 Exchange。同一数据模式复用只读 Parquet，各场景使用独立目录并执行一次 |
| `native_range_rdd_sort_replay` | 覆盖固定扫描、行组切分和重复文件输入。首轮通过后加入同 Schema 文件，确认目录可发现该文件，再用新查询身份重跑冻结计划并核对结果 |
| `native_range_rdd_replay` | 在新的 Coordinator 上重用同一编译计划，核执行身份、结果及选中 Task |
| `native_range_region_contract`、`native_range_read_lifecycle` | 脱离规划堆的 Region 合同、独立读取准备与生命周期 |

原 195 个执行场景在前三个入口各执行一次。回放入口覆盖多分区、负步长、空 Range、130 分区、局部零截取、无序收集截取和有序截取，使用原结果与 Task 校验。各入口拥有自己的夹具目录，沿用原资源槽位与超时。

### Cluster Service 集成夹具

`cluster_service` 验证调度、取消、Worker 故障重试和查询结果生命周期。
`cluster_service_cli` 使用生产 Master 验证 CLI、SQL 结果及协议拒绝。
`cluster_service_master_identity` 在同一自有工作目录依次启动两次 Master，以同一查询计划核对新执行身份及旧句柄拒绝。
`cluster_service_remote_result` 使用 WebHDFS 夹具验证取消清理、游标导出顺序、归档恢复和损坏文件拒绝。
`cluster_service_s3_download` 使用模拟 S3 和受控的慢下载验证多分区消费租约。
五个入口分别拥有输入、进程和目录，保留 180 秒超时与原资源槽位。

### 窗口聚合、真实连接与成员回收

| 默认入口 | 独立行为 |
|---|---|
| `native_aggregate_window_rdd_execution` | 聚合窗口的帧、peer、分组和单桶 Hash，含原制品回放 |
| `native_window_outer_aggregate`、`native_window_set_consumers` | 窗口结果进入外层聚合、DISTINCT、集合运算或上层 Window |
| `native_window_union_join`、`native_window_join_consumers` | Union 或派生 Window 结果进入 SHJ/SMJ，分别核对合法分布和独立结果行袋 |
| `native_window_composition` | 同块输入组合、终端截取及公共结果类型 |
| `transport_channel_reuse` | 小型真实 TCP 夹具验证复用、淘汰重连与持有期间的连接复用 |
| `cluster_membership_identity` | 租约过期后复用端点，核对旧身份拒绝和新心跳接受 |

窗口六组保留原数据、双 Worker、预期结果及回放。每组拥有独立目录和进程。完整 100／1,000 端口三轮对照通过 `--tests transport_channel_reuse_scale` 运行。生产 60 秒成员历史保留和回收后旧身份拒绝通过 `--tests cluster_membership_gc` 验证。两项显式测试沿用原负载和时限。

### 已拆分场景的断言所有权

| 入口 | 层次与唯一责任 | 夹具与原入口关系 |
|---|---|---|
| `worker_input_budget` | IT：输入预算、按 owner 接纳、取消等待、清理失败保留配额及真实 Shuffle 读取交接 | `LocalBorrowReusesVerifiedLogicalBytesWithinBudget` 覆盖连续段、离散段、校验失败、取消、额度与读者释放。`LocalSpillReusesOneVerifiedPagePerBorrow` 对照重叠读取的 `pread` 字节数，检查跨页、并发、损坏及回退。`RemoteAdmissionReclaimsLocalSnapshotsBeforeStaging` 检查远端块超过磁盘暂存上限时回收本地快照，路径被等长文件替换后仍从已打开的原文件跨段读取。默认入口包含生产 ShuffleReader、NetworkServer 与文件/内存交接；`worker_multi_fetch_cost`、`worker_shuffle_busy`、`worker_shuffle_io_retry` 同属 IT。直接状态机与资源配置 UT 由 `worker_task_runtime`、`worker_resource_configuration` 单独负责 |
| `worker_input_binding` | IT：多文件输入、空/重复/NULL 行袋、坏 Schema 与范围输入绑定 | 生产片段绑定和 DuckDB，不启动集群 |
| `worker_execution` | IT：原生片段到 DuckDB 的表达式、窗口、子查询和融合计算 | 默认执行计算组，不再隐式包含输入、Writer、Shuffle 全组 |
| `worker_output_contract` / `partitioned_output_types` | IT：Immediate 完整输出合同与 Buffered 类型输出分别归属 | 共享构造 helper，原值比较、数据规模和发布/取消反例保留 |
| `worker_publication_cleanup` | IT，GoogleTest 逐例报告。共享远端块用例核对全内存、混合介质、关闭内存时的暂存额度和结果，以及错误摘要和非法零长度的失败归属。双槽用例固定一个任务占满内存，核对普通或共享输入任务完整暂存及结果行袋，并检查成功、取消和摘要失败后的额度归还。测试宿主编译真实 Worker 源码，固定发布、执行退出和删除的交错顺序，通过 RPC 核对槽位、回执、通知、文件和暂存租约。 | 故障仅在测试翻译单元注入。覆盖端口完成失败、改名后取消、批量发布冲突、慢删除、删除重试和后续任务推进。`RetiresBroadcastDuringRegistration` 在广播读取任务发布前切换注册，核对旧任务退出、磁盘缓存清理及缺失源的重试。真实读者和文件系统错误由 `worker_shuffle_contract` 补充。 |
| `worker_shuffle_contract` | IT：真实下载、镜像、摘要、缓存、读租约、取消清理和 typed 计时 RPC | 包含普通 Shuffle 摘要反例一次；删除原大包对同一函数的重复调用 |
| `native_physical_contract` | UT：原生类型/宽度与统计估计、闭合求值/完整输入、seed、公开结果合同 | 默认 core，仅使用 plan/准备/lowering 模块及受控 fragment 回调，不启动 Worker |
| `union_partition_traversal` | IT：生产ProjectSet生成器的NativeQuery→PP→RDD汇合形态及搜索访问界限 | 测试宿主计数；独立最短路径参考、128/129深度、长短路径顺序与Exchange截断，不代表SQL性能提升 |
| `native_physical_layout_contract` | UT：Union 各分支/重复输入、Narrow 隔离、输入/输出列映射 | `--group layout`，原非法端口/列身份/Schema/布局拒绝保留 |
| `native_physical_distribution_contract` | UT：Hash 属性保留、已选 Hash 复用的准备边界、Exchange writer 与有序局部属性 | `--group distribution`，只验证已选规格；优化决策仍由独立 `physical_optimizer` 负责 |
| `master_busy_admission` | IT：明确Busy后重选、同一未接纳身份与原期限、未知回复围栏及准备额度交接 | 独立准备管线、单/多目标、持续Busy、旧状态与取消；双Worker RPC夹具不执行计算 |
| `master_control` | IT：调度周期、offers/容量、就绪/分离、跨查询推进、FIFO 和关闭 | 默认仅 scheduling 组；原 global_progress 各模式保留 |
| `master_control_callbacks` | IT：异步派发、取消围栏、并行准备及结果读取/确认 | 独立准备管线的 gate、并发计数、错误和资源释放断言；不再提供旧有状态串行准备场景 |
| `master_control_status` | IT：推送/稀疏状态、重复/过期围栏、通知/接纳 deadline、索引状态查询 | `--group status`；旧 `--task-status-only` 仍仅跑原推送场景，不另在默认集合重复注册 |
| `master_control_recovery` | IT：DAG 各恢复模式、延迟验证/读取、成员失效/回收、选中 Worker 丢失和旧轮次退役 | `--group recovery`，保留原八种 DAG 情形与故障强度；受控远端 client，不冒充物理多机 |
| `native_batch_execution` | IT：Range 路由、采样、共享区域多端口及失败退出 | 直接使用原生列批、片段恢复、Task 和 Worker 执行；不检查旧规划器的 Stage 形状 |
| `master_task_handoff` | IT：提交、归档、重放、共享 Exchange 恢复及结果保留 | 使用受控 gRPC 服务和 SchedulerBackend 故障夹具，分别检查重试、迟到事件、取消和排空 |
| `native_rdd_execution` / `native_aqe_rdd_execution` | IT：原生 RDD 执行及自适应交接 | 依据读路径和实际物理算子选择组合；旧 `native_physical_pipeline_test` 及其分组已退役，结果不能逐组等同 |
| `native_aggregate_rdd_basic` / `native_aggregate_rdd_grouping_sets` / `native_aggregate_rdd_distinct` | IT：聚合执行、分组集合与去重 | 公开 SQL 的空输入、全 NULL、统计函数和 DISTINCT 组合另见 `pg_distributed_aggregates` |
| `pg_resident_windows` / `pg_resident_relations` / `pg_resident_values` / `pg_resident_aqe` | E2E：分别拥有窗口、关系组合、值/参数及 live AQE | 从默认大包迁出，独立模块显式接收夹具；原断言、SQL、双 Worker/三分区和超时保留，逐项边界见[入口说明](runner.md#resident-专项的夹具与公共检查) |
| `pg_native_query` / `pg_native_query_*` | E2E：基础查询/Explain、标量参数、Join、作用域/集合、窗口、聚合各自拥有原生交接断言 | 各自独立的 fixture 会话，原双 Worker/五分区与 180 秒超时保留；缓存撤权随 Prepared Statement 归属迁移，公共 oracle/Explain helper 不执行其他场景；见[入口说明](runner.md#resident-专项的夹具与公共检查) |
| `pg_resident_protocol`、`pg_resident_protocol_cancellation`、`pg_resident_protocol_recovery` | E2E，分别验证认证与权限、取消与超时、故障恢复 | `pg_resident_lifecycle.py` 拥有断言，调用方继续拥有进程/会话清理；连接替换同步到 query/failed helper |

`pg_native_query*` 的 E2E 只固定公开原生入口、编译/Explain/执行交接、精确结果与错误、Describe/缓存/权限/取消行为。移除固定 Stage 数/ID、片段 scope/protocol 编号和过时策略文案，也不把无 Gather 或共享 producer 数量当成所有合法优化配置的硬要求；这些内部合同由 `native_physical_contract`、`native_rdd_execution`、`native_rdd_layout_reuse`、`native_batch_execution`、`native_fragment_codec`、`task_protocol` 及 Worker 合同按各自实际范围负责。取消场景通过实际请求的 Observe 计划取得 result-stage/task 身份，并等待同一 request_id 的真实派发；Explain 仍核对公开规划入口。

PG 优化场景不再断言已无生产输出者的旧 `auto MapJoin build=... stored_bytes=...` 或优化器描述文字；正式入口保留原 SQL 行袋、当前 native 计划及显式开关验证，分布证明、统计和合法广播侧由物理管线的合同与自适应组维护。生命周期组显式准备原来由 SQL 大包提供的 oracle orders 视图，不依赖另一测试先运行。

拆解不新增产品能力。具名入口的旧报告只证明当时范围；今后不能用单独的 `worker_execution`、`native_rdd_execution` 或 `pg_resident` 通过替代迁出场景。CMake 保留原超时和已有资源约束，新入口沿其来源的资源需求注册；验证选择按实际改变的行为取并集，不为拆文件重跑未改变的全仓测试。

## 8. resident 专项分段计时

显式计时不改变注册、断言或隔离，默认关闭：

```sh
LEMO_RESIDENT_TIMING=1 python3 scripts/run_tests.py --tests pg_native_sql_udf pg_window_initialization --list
LEMO_RESIDENT_TIMING=1 python3 scripts/run_tests.py --tests pg_native_sql_udf pg_window_initialization
```

每个入口在自身输出目录写 `timing.json`；正常返回及可捕获异常在清理后记录，SIGKILL/强制超时不保证生成。data_preparation、服务启动、frontend 初始化/启动、source_binding、oracle_start、scenario_execution 与 cleanup 分开计时；同阶段多次进入累计，正文包含准备、SQL 和校验，不是纯引擎时间。

计时不含 Python 启动/import 和计时文件写出，不能把与整项墙钟的差值全部归为解释器开销。`body_ok`、`cleanup_ok` 与实际测试结果分别判断，失败或未完成场景不能作为成功样本。

<a id="9-resident-来源绑定的进程开销"></a>
## 9. 来源绑定的辅助检查

resident fixture 的来源绑定复用只改变准备组织，仍保持原始 DDL、连接/事务、Schema、权限与错误检查。辅助入口为统一脚本中的 `resident_binding`，先 `--list` 再按实际影响执行；它不是未注册的手动脚本，也不代表整个 SQL 专项通过。来源绑定时间与测试/查询总耗时分开，不把减少子进程数直接视作引擎性能收益。

## 原生查询与故障夹具

PG adapter、原生算子/分析及来源布局测试使用 NativeQuery/SourceBinding。原生格式往返和拒绝合同归 `native_query_contract`；Parquet footer 统计归扫描测试；消费和固定快照场景调用生产原生编译器。计划说明与策略验证使用 master ExplainPlan、cluster-sql 和注册 Worker。SQL 解析由 PG 测试覆盖。

Worker 测试链接生产 `lemo_worker`。worker_server_fixture 提供资源与故障宿主，执行同一生产 Worker；资源脚本通过 `protocol_wire_fixture resource-task` 取得固定 constant/long/oom 场景。协议拒绝用例核对无效载荷，CloseQuery/Ack 核对队列、期限与取消，AttemptTimings 核对计时。

cluster_service 与跨主机调度场景提交有效 NativeQuery，通过测试 principal 选择故障形状；query_status/cluster-status 使用生产协议续租。活查询输出失效修复与 master 退出后查询失败分别验证。控制台预置数据由 metadata_seed_fixture 准备；传输/provider 单元测试不替代真实 HDFS/S3 服务验收。

[本地 TPC-DS 观测](runner.md#本地-tpc-ds-功能观测)使用 `--tests pg_resident_tpcds_local`，AQE 默认开启。默认只要求完成观测。做正确性回归时设置 `LEMO_TPCDS_REQUIRE_MATCH=1`，按 `observation/report.json` 核对所选查询的编译、执行、参考结果与比较状态。

## 固定测试基线

首轮 SF10 单轮 lemo 与历史 Spark 的混合来源基线见[项目 README](../../README.md#第一轮测试基线)。它单独保留，不作为标准 nightly 完整轮次记录；原始被测版本及每个引擎的来源不得随最新 main 更新而改写。

本批与远端 GoogleTest 迁移集成后，TaskTransition、RegistryIdentity 与 Dataset SnapshotLifetime 使用具名 TEST 和 --gtest_filter，沿 lemo_use_googletest 注册标签与 XML 报告。集成前的函数式统计是原受测制品记录；当前不再将新增入口按自定义 main 分支交付。集成验证报告为 runs/test-runner/20261213T021408Z-3fb5c3df，10 个主入口与文档检查通过；runner 兼容验证见 runs/test-runner/20261213T021122Z-f5653425。

#### OutputTracker 分支补充

新增 dataset_location_rejections、dataset_input_snapshot、dataset_job_rebinding 三个具名入口，扩展既有 dataset_test.cpp，新增测试文件/class 均为 0。分别检查身份/摘要/位置拒绝后的 epoch 和选择不变；输入快照跨失效、替换、release 的不可变所有权；begin_job 非法域拒绝后的状态保留与合法同域重绑的 generation 推进。业务源码不修改。正式 runner 最终 23 个主入口和文档检查通过，证据为 runs/test-runner/20261213T015000Z-47f7897e；独立隔离快照静态复审未发现可操作问题。基线为 runs/test-runner/20261212T171728Z-a8181dec 的 OutputTracker 行 48.1%、分支 35.1%，本次相同测试集合加新增入口后，行覆盖率为 203/320（63.4%），分支为 116/228（50.9%）。规划替换边界已有 native_job_test.cpp 对已选输出拒绝重写及 source graph 安装/失败边界的断言，本轮未执行该完整 native Job 专项；未将该部分写为本轮验证通过。未覆盖的准备/压缩空桶和重规划分支仍需后续专项，不将本轮增量写为整个类完成。

上述三个后续入口现已适配为 Dataset 的具名 GoogleTest TEST；旧覆盖率报告属于迁移前制品，迁移后 dataset 全套、四个独立入口和文档检查均通过，证据为 runs/test-runner/20261213T021750Z-aede71c5；独立复审核对 TEST/filter/注册及旧用例保留，未发现可操作问题。


### 退役测试入口与待核对场景

旧 DuckDB 分布式规划入口退役时，`hdfs_transport`、`hdfs_scan`、`hdfs_result_contract`、`hdfs_native`、`iceberg_scan`、`s3_scan`、`s3_write` 的驱动及注册已删除。残留启动脚本和未引用的 `catalog_fault_proxy.py` 随后清理。历史章节中的这些名称只标识当时制品，当前选择必须核对正式 runner 注册。

当前存储合同入口包括 `storage_hdfs_contract`、`storage_native_hdfs_contract`、`storage_hdfs_writer_contract`、`storage_s3_contract`、`storage_s3_engine_contract` 和 `storage_s3_metadata_contract`。它们不能直接替代旧测试的全部覆盖声明。旧 HDFS TCP 跨块读取、Worker RPC 取消/槽位围栏及 S3 完整扫描故障场景的迁移尚未逐项核对。

`native_exchange_preparation` 的 `ExchangePreparationNeverRequestsResultStorage` 区分 Exchange、表写与 SELECT 的结果端口。`cluster_hdfs_candidates` 的 `OnlySelectedLiveCandidateAllowsDirectRead` 和 `RecoveredArchiveRequiresDigestEvenWhenPinnedAndPromoted` 区分当前保留的原生候选与恢复的归档。`storage_native_hdfs_contract` 的 `DirectReadReusesOnlyFetchedFooterAndChecksIdentity` 核对长度、短读、身份变化、取消及跨句柄重复读取。`DirectSmallParquetReadsOnceWithoutDigestPass` 关闭 DuckDB 外部文件缓存，检查小文件一次读取及逐行结果。大文件用下述同一份 Parquet 对照直读和兼容路径的实际读取字节。

`storage_native_hdfs_contract` 的 `ConcurrentReadersFallBackAndReclaimVerifiedBytes` 用独立的 libhdfspp 夹具会话和真实 DuckDB Parquet 游标核对兼容路径的共享 8 MiB 校验缓存。大结果占满额度时，两个小结果各自校验后回源读取；停止持有会话后再验证一次读取即可交付。报告记录各小结果从开始校验到首行及读完的耗时和读取字节，排除预先注册文件和逐行比对的时间。夹具不代表远端网络耗时。

未注册的 `sql_group_capture_cases.py` 与 `sql_join_predicate_cases.py` 已清理。前者的单/多计算分组键捕获、ROLLUP/重复 GROUPING SETS、PG 字段类型断言，后者的 Join 匹配后标量多行错误与未匹配行求值需求，尚未确认现行入口具有等价覆盖。恢复这些场景应扩展现有常驻 PG 测试并独立注册，不能将旧辅助文件存在视为已运行覆盖。
