# Catalyst 目录身份与命名空间

本文拥有固定Spark4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）目录定位的移植合同与剩余范围。本页描述规划框架的目录身份、命名空间解析和插件接口。生产元信息服务的 RPC、目录配置及对象访问见[元信息服务](metadata-service.md)，业务查询如何取得固定表来源见[扫描规划](scan-planning.md)。架构与PG/DuckDB分工归[标准设计](../design/planning/spark-framework.md)，库归属见[modules](modules.md)。

## 固定源码、长期接口与适配

| 实际核读固定源码 | 当前C++接口/归属 | 合同与差异 |
|---|---|---|
| sql/api/.../connector/catalog/Identifier.java、IdentifierImpl.java全文，QuotingUtils.quoteIfNeeded/needQuote | [Identifier](../../modules/query/catalyst/include/lemo/catalyst/catalog/identifier.hpp) / lemo_catalyst_analysis | 有序namespace与name、工厂、具体实现结构相等、quoteIfNeeded和hash；namespace是C++关键字，getter适配为name_space。拥有不可变副本，不暴露源Java数组可变别名；hash保持相等合同，不承诺JVM数值或跨进程稳定编码 |
| sql/catalyst/.../connector/catalog/CatalogPlugin.java、SupportsNamespaces.java全文 | [CatalogPlugin](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalog_plugin.hpp)、[SupportsNamespaces](../../modules/query/catalyst/include/lemo/catalyst/catalog/supports_namespaces.hpp) | initialize/name/defaultNamespace及完整namespace接口；namespace_exists默认只捕获NoSuchNamespaceException，不吞其他错误。DDL方法仍为抽象接口，NamespaceChange仅typed前置声明，不代表已实现DDL |
| Catalogs.scala全文、QueryExecutionErrors.catalogNotFoundError，CatalogNotFoundException.scala及noSuchItemsExceptions.scala对应构造 | [Catalogs/配置适配](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalogs.hpp)、[错误类型](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalog_errors.hpp) | 每次load创建并initialize，不缓存；先检查配置存在，再拒绝已配置的带点目录名（SPARK-39079）。JVM class loader改为typed C++工厂与已剥除配置前缀的只读options；构造/初始化失败原样传播。CatalogNotFoundException保留runtime错误域，非AnalysisException；整图失败record仅接受该精确已核leaf的原native异常。NoSuchTable/Function/Database/Namespace沿唯一AnalysisException继承链以精确typed adapter重放，保父catch与原字段/原因身份，未知derived仍拒绝；此迁移未构建运行；错误身份CATALOG_NOT_FOUND/42P08、SCHEMA_NOT_FOUND/42704按固定error-conditions.json核对 |
| CatalogManager.scala全文 | [CatalogManager](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalog_manager.hpp)及[实现](../../modules/query/catalyst/src/catalog/catalog_manager.cpp) | lazy插件cache、currentCatalog/currentNamespace、切换/重置及V1 session namespace交接；规划owner串行访问表达源可重入synchronized，真实字段以Member/closed Stored追踪。V2非builtin session实现、listCatalogs pattern路径明确拒绝；已拥有下节会话变量manager，qualify已按下节接入system/session定位，未声明完整CatalogManager功能覆盖 |
| LookupCatalog.scala全文，CatalogV2Util.isSessionCatalog对应判定 | [LookupCatalog](../../modules/query/catalyst/include/lemo/catalyst/catalog/lookup_catalog.hpp)及[实现](../../modules/query/catalyst/src/catalog/lookup_catalog.cpp) | catalog/object/namespace优先级、global temp保留名、session/non-session分类；仅CatalogNotFoundException允许尝试当前目录。AsTableIdentifier保留typed长期入口但明确拒绝；TableIdentifier值定义已存在，legacy定位转换仍未实现 |
| SessionCatalog.scala的setCurrentDatabase/getCurrentDatabase/setCurrentDatabaseWithNameCheck | [SessionCatalog接缝](../../modules/query/catalyst/include/lemo/catalyst/catalog/session_catalog.hpp) | namespace三方法仍为抽象接缝，scalar builtin/temp metadata新增真实[函数元信息合同](#function-metadata)；namespace部分由native/PG适配实现格式检查、保留名检查、存在性及发布顺序；不是完整SessionCatalog源码移植，也没有独立存储一个current database替代实现 |

CatalogRegistration/CatalogManagerSettings是JVM反射/SQLConf的C++适配：目录名称到工厂和options的配置，不是关系LP缓存或任意metadata callback。CatalogManager只在插件完整初始化后缓存；失败不发布部分对象，后续调用重新load。Settings是独立managed实例，manager以Member保同一配置身份，保留源“未显式选择时读取当前DEFAULT_CATALOG”的行为；配置变更与查找都由同一规划owner串行提供。注册项仅持真实typed PlanningClosure Stored与内部拥有的options值；插件cache、变量manager及current状态都在实际tuple字段内，不保存外来shared控制块或未追踪工厂。默认省略settings时在prepare阶段创建，显式空依赖继续拒绝。此整图隔离源码尚未构建或运行，历史组件结果不认证该迁移。

## 状态与查找合同

- 未显式选择catalog时，current_catalog随DEFAULT_CATALOG配置变化；一旦实际切换设置，后续默认变化不覆盖显式选择。set_current_catalog在当前插件name等于请求时直接返回，因此把已有默认目录再设置一次不会额外制造显式状态。
- 只有实际切换目录才清空当前namespace，并将V1 session database重置为配置default_database。session目录默认namespace来自唯一V1 get_current_database；其他目录来自插件default_namespace，不擅自验证默认namespace一定存在。显式namespace仅在检查成功后发布；session的一段namespace经set_current_database_with_name_check交接，不另造第二份V1 database权威。
- is_catalog_registered会尝试load；只有CatalogNotFoundException变成false。插件工厂/initialize错误、非法配置、未支持路径不能被当成“未注册”。list_catalogs仅列已加载cache加session，排序去重，不枚举全部配置；pattern目前拒绝。
- CatalogAndIdentifier：单部名称永远先作对象名，使用当前catalog/namespace；多部名称的已注册首部优先作catalog，否则把完整多部名留在当前catalog中拆namespace/name。global_temp首部大小写不敏感地优先指向v2 session catalog，即使存在同名外部插件；保留该首部作为namespace的一部分。CatalogAndNamespace不套用global_temp对象特例。
- Identifier拥有各名称分量，不重新解析其中的点或反引号。目录/session保留名比较当前只支持ASCII，非ASCII显式抛UnsupportedMetadataOperation；不能据Identifier可保存/显示Unicode推导完整Unicode目录查找等价。

这些状态目前只在组件中使用，**尚未接入PG会话或生产SQL入口**。PG/session适配后必须保持既有会话状态权威与配置交接，不允许CatalogManager和PG各自独立更新互相不知情的会话状态。默认/临时命名空间的Spark机制与PG目录语义的具体映射仍须在接线批次核对，不以本批测试夹具充当生产适配。

## 验证边界与现有待办

已全文核读固定CatalogManagerSuite.scala、LookupCatalogSuite.scala（包括WithDefaultSuite），覆盖动态default、显式选择、切换namespace、session database、global temp和多部标识符。新[catalyst_catalog_lookup](../../modules/query/catalyst/tests/catalog_lookup_test.cpp)验证这些状态、已加载列表/reset、初始化options、Identifier结构/转义、加载错误传播、初始化失败不缓存及稳定配置下8个并发lookup只创建一次插件。Session/Plugin为明确的元信息测试夹具，不调用引擎或业务表；没有运行上游JVM或PG SQL。该catalog lookup测试不覆盖DDL、实际目录插件、View与函数目录；metadata provider/bridge的独立范围见下节。 同一原fixture新增五类目录错误的失败record断言：CatalogNotFound保留原native异常分配与NameResolutionError父catch；四类NoSuch leaf保留精确动态类型、结构字段、Origin和cause，并经Root跨帧collection后重放、recapture核同一record；Extended注解核真实LogicalPlan与leaf cause身份。五类各自的未知derived携唯一opaque Root payload时必须原样拒绝，原native异常最后释放后再collection观察该payload析构，不借父类资格纳入record。新增断言尚未构建或运行，不沿用历史报告认证。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| 原生关系/临时View/time-travel lookup / analysis resolver与目录适配 | RelationResolution名称展开、永久batch表加载/cache及RelationId/provider已有下节合同；生产目录、临时View展开和timestamp绑定仍缺，未支持不能转成None走扩展或旧全局planner |
| PG/session/native目录适配与完整SessionCatalog / frontend适配、analysis | namespace保持抽象接缝，scalar函数metadata与view引用限制已按下节接入；尚未绑定生产会话、表/view/temp对象或完整函数解析。分别对照源职责与PG/DuckDB权威，验证配置/权限与View恢复，不能由fixture通过推导真实目录可用 |
| 非builtin V2 session catalog/CatalogExtension / catalog接口 | TableCatalog与FunctionCatalog永久接口已有组件实现；CatalogExtension及生产session目录尚未接通，非builtin模式仍拒绝；须保留initialize后setDelegateCatalog、lazy cache与异常边界，再启用；不强行装入缺少能力的插件 |
| SQL变量解析/qualify与脚本执行 / catalog、analysis及DuckDB适配 | 会话变量状态、局部变量词法context及qualify的system/session定位已按下节移植；完整变量绑定/命令、脚本规则与真实PG会话生命周期仍未闭合，变量父节点当前明确拒绝，不阻塞guard读取真实状态 |
| AsTableIdentifier、NamespaceChange及具体DDL / catalog描述 | TableIdentifier值定义已存在，长期转换方法签名已保留或typed前置声明；legacy locator/变更节点未定义，实现和对应验证归本owner，不在当前查找骨架中填临时字典或空成功 |
| listCatalogs pattern、非ASCII equalsIgnoreCase/排序与完整加载诊断 / catalog元信息 | pattern/非ASCII查找当前拒绝；已配置带点名称目前以明确UnsupportedMetadataOperation拒绝，未复刻JVM反射专属异常模板。按对应函数补齐并验证，不影响当前受支持名字域的缓存/定位合同 |

<a id="variable-manager"></a>
## SQL 变量状态与局部变量 context

[VariableManager / VariableDefinition / TempVariableManager](../../modules/query/catalyst/include/lemo/catalyst/catalog/variable_manager.hpp)及[实现](../../modules/query/catalyst/src/catalog/variable_manager.cpp)对应固定源`sql/catalyst/.../catalog/VariableManager.scala`全文。接口保留create/set/get/remove/qualify/clear/isEmpty；定义包含Identifier、defaultValueSQL及原生Literal。Literal由DuckDB类型/值承载，本层只保存和替换owned定义，不绑定、转换或计算值。

CatalogManager按源持有唯一TempVariableManager，getter始终返回同一个实例；不同CatalogManager不共享状态。catalog reset只重置原目录/namespace状态，不额外清空变量（固定源reset已核对）。PG会话销毁/重置与该实例的生产交接尚未接入，不能由组件实例隔离推导真实会话生命周期完成。

TempVariableManager每次操作在同一规划owner内完成，实际map的定义以Identifier受控副本、SQL字符串和Literal Member存储：以nameParts最后一段作case-sensitive key；调用方负责配置相关大小写归一和限定名有效性，manager不重新验证namespace。create的检查与写入原子，重复且不允许覆盖时抛VARIABLE_ALREADY_EXISTS/42723；set仅能替换已有名称，否则UNRESOLVED_VARIABLE/42883，保留完整输入名称与SYSTEM.SESSION searchPath。get返回可选定义快照，remove返回是否存在，clear删除全部变量。空nameParts从源Seq.last失败适配为invalid_argument，不能导致C++未定义行为。

[SqlScriptingLocalVariableManager](../../modules/query/catalyst/include/lemo/catalyst/sql_scripting_local_variable_manager.hpp)对应Catalyst同名singleton及`common/utils/.../LexicalThreadLocal.scala`全文：create只构造Handle，不立即安装；run_with在当前线程安装可选manager，并在正常返回或任何异常后恢复原值，嵌套null handle可临时清空，handle可复用。C++将源trait私有thread-local适配为同一规划Host的managed service槽（owner串行运行），Handle为实际managed对象并以Member保持manager；create不安装，run_with只在活帧以RAII恢复之前的真实依赖。不同Host互不共享槽，跨帧保存Handle须显式Root，不以TLS shared_ptr隐含保活图。保留嵌套null清空与异常恢复，不暴露任意set入口，不宣称已移植通用LexicalThreadLocal工具或`sql/core`的脚本执行上下文/变量查找实现。该存储迁移未构建或运行。

`qualify`按固定VariableManager.scala:139–142返回真实ResolvedIdentifier(FakeSystemCatalog, Identifier.of(["session"], name))。永久节点、无统计leaf和placeholder身份已按[目录定位合同](#resolve-catalogs)接入；不解析/规范化输入name，不检查变量存在性，不读取或修改变量值。Create/Drop变量的完整解析及脚本规则仍明确拒绝，不能由qualify可用推导变量SQL已接通。

### 验证与未覆盖范围

已核读固定源ResolverGuard.scala:269–271、ResolverGuardSuite.scala的Session variables拒绝案例，以及`sql-tests/inputs/sql-session-variables.sql`的初始创建/覆盖、set、drop与限定名案例。后者覆盖SQL绑定和执行，当前只作为状态转换依据，未声称复刻SQL全链路或运行上游JVM。固定源码中未定位到独立TempVariableManagerSuite。

[catalyst_variable_manager](../../modules/query/catalyst/tests/variable_manager_test.cpp)验证创建/重复失败无副作用/覆盖/已有set/缺失set/大小写独立、qualified-last-part、返回快照、remove/clear、结构化错误、8个并发create仅一个成功、CatalogManager实例隔离及reset不清变量、词法handle嵌套/复用/null/异常恢复与线程隔离。测试只验证元信息状态，不运行PG SQL、变量表达式求值、脚本或Hybrid/Guard；实际运行证据以runner报告为准。

r5变量管理器夹具跨owner拒绝来自原测试在一个owner帧同步进入独立host；现由native协调者分别进入两host，并以promise保持原owner词法作用域在独立host运行期间仍活跃。原Root/dispatcher、8并发create、词法隔离/恢复及37处check调用和原字符串全部保留，不增加跨owner桥或修改产品owner检查。独立执行异常也唤醒原owner再回收future，不留下测试死等。此夹具修正尚未重验，原失败报告保持。


<a id="metadata-provider"></a>
## RelationId、metadata 遍历与 bridge 复用

本层按固定源移植[RelationId](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/relation_id.hpp)、[RelationMetadataProvider](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/relation_metadata_provider.hpp)、[BridgedRelationMetadataProvider](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/bridged_relation_metadata_provider.hpp)、[MetadataResolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/metadata_resolver.hpp)、[ProhibitedResolver](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/prohibited_resolver.hpp)，对应源码全文已核读。[RelationResolution](../../modules/query/catalyst/include/lemo/catalyst/analysis/relation_resolution.hpp)已移植expandIdentifier及下节[永久batch加载/cache合同](#relation-resolution)；lookupTempView先执行view引用保护再交真实typed SessionCatalog入口。临时View展开、timestamp选项绑定、V1与streaming仍未移植，不宣称完整关系查询能力。

RelationId由RelationResolution.expand_identifier之后的LookupCatalog定位结果构造：catalog.name + namespace + name，另含原options和isStreaming。名字保留分量和大小写，不额外全局lowercase；options沿既有只读CaseInsensitiveStringMap的key等价；C++ hash遵循相等合同而非JVM数值编码。Provider的get将不存在或null元信息值视为None，和源Option(HashMap.get)相同。元信息map为每个provider独占，不是第二个可发布目录或结果缓存。

名称展开直接消费AnalysisContext：不在View上下文或命中该View记录的临时名称时返回原名；单部名称补创建View时的catalog/namespace，多部名的首部若是已注册catalog则原样保留，否则只补保存catalog。比较器是查询配置适配的快照，与Resolver的NameScope使用同一个输入；single-pass ViewResolver 的 SQLConf 局部恢复已按[原模块](#single-pass-view-resolver)写入；captured comparator/provider 资格仍未闭合，不能由手工 context 或源码接线推导完整 View 解析。

### 两类 provider 的合同

| 机制 | 当前实现与失败边界 |
|---|---|
| MetadataResolver预遍历 | 保留源显式Plan/Expression栈：先访问plan，再按原children、inner logical children、expressions顺序push；LIFO执行意味着不是擅自改为左优先。Expression先push children，再push它引用的logical plan；覆盖CTE定义和嵌套PlanExpression。非logical的inner/plan引用沿源忽略，不使用普通children遍历替代 |
| 成功去重与扩展 | 以RelationId检查成功map；未缓存才在allowInvokingTransformsInAnalyzer中调用RelationResolution。**只有返回None**才尝试metadata extensions；真实异常原样传播，失败不是not-applicable。Some写入map，无结果不做negative cache；扩展复用源歧义保护 |
| ProhibitedResolver | 传给metadata扩展的typed resolver总是抛INTERNAL_ERROR/XX000，禁止在元信息遍历期间递归做普通分析；不是普通Resolver替身或可执行回调 |
| BridgedRelationMetadataProvider | 构造时填充，且每次resolve按当前上下文重新展开bridge map中的全部原始UnresolvedRelation。源实现不清空旧canonical ID，当前同样保留旧条目并put覆盖命中项；不对冲突条目另造排序/优先级。resolve不遍历query或查原生表，只复用已有元信息；miss保持None，不委派default provider补查 |

源依据还包括Resolver.scala:95–139、402–434及MetadataResolverSuite.scala:53–151,170–196的CTE/表达式子查询遍历、bridge命中/未命中案例；RelationResolution.scala:73–245已读，永久batch加载/cache已有下节独立实现与测试，临时View/完整time travel等未支持分支仍明确拒绝。未运行JVM suite。

### Resolver 接线及未完成边界

有CatalogManager时，Resolver现在创建RelationResolution和默认MetadataResolver；lookup_metadata_and_resolve先记录事件、可将provider替换为Bridged provider，再调用provider.resolve，最后调用普通resolve。传None不会把已安装bridge换回default，这保留源递归View调用时的provider持续性。缺CatalogManager的组件fixture仍拒绝metadata入口；正式PG入口尚未切换。

resolve_relation先查可见CTE；命中走既有definition/ref解析，优先于同名bridge关系。否则查当前provider，再解析得到的metadata LP，未命中按源TABLE_OR_VIEW_NOT_FOUND/42P01附原relation位置；不回查别的provider或旧DuckDB全局规划。直接resolve是已预取元信息后的内部递归入口，不能据未预取map的miss判断真实目录是否存在。

底层RelationResolution已有永久batch表加载/cache组件，但默认SessionCatalog temp registry和生产TableCatalog尚未绑定，因此不能由组件合同推导默认provider已完成业务表查询。metadata扩展fallback仍以明确测试RelationResolution返回None来验证，生产不以fixture替代目录适配。Bridge模式可消费已有owned元信息LP并完成当前受支持算子的解析，已由Hybrid协调消费；但尚无默认Analyzer真实目录发布bridge、真实PG/目录适配或完整函数/类型解析接线；ViewResolver 已按[原模块](#single-pass-view-resolver)接续；这不是完整SQL分析完成。

[catalyst_relation_metadata](../../modules/query/catalyst/tests/relation_metadata_test.cpp)验证canonical身份/同名不同options和streaming拒绝复用、context刷新与旧ID保留、临时名例外、null值、精确遍历次序/成功去重/不缓存miss、None扩展/异常不回退/禁止重入、实际Resolver metadata入口、CTE优先以及bridge miss。可接受结果交给真实ResolutionValidator。元信息lookup实现为测试fixture；另验证真实RelationResolution在目录适配未配置时明确拒绝。未验证业务表读取、PG SQL、完整View/时间旅行、JVM、Runner/Hybrid或Task执行。

| 剩余主干 / 所属模块 | 完成条件 |
|---|---|
| RelationResolution native lookup与SessionCatalog/TableCatalog / analysis、PG/DuckDB适配 | 永久batch路径已按下节接入temp查询前置→完整identifier→relationCache/MultiInstanceRelation→表加载及权限/time-travel/options；生产目录和未支持分支继续独立补齐，保持失败与None不同 |
| ViewResolver与配置 / analysis | fixed-point ViewResolution 的 context/SQLConf/depth/eager-check 及目录返回 View 消费已按[后续包](#view-resolution)写入；single-pass ViewResolver/metadata刷新/Guard/Validator 已按[原模块](#single-pass-view-resolver)写入，生产 View/native 配置资格仍待闭合 |
| Hybrid/默认Analyzer发布bridge / analysis | [ResolverRunner](catalyst-rules.md#resolver-runner)已消费context/新validator、cleanup和extended checks；使用调用方传入的一次性Resolver，不在Runner偷偷重建。[Hybrid](catalyst-rules.md#hybrid-analyzer)已有真实consumer与fixture发布的双路交接验证；Provider持续性已有静态合同，真实递归View仍未运行，不把provider绿测当双路Analyzer完成 |
| Native函数/类型/临时变量与完整diagnostic / analysis及DuckDB适配 | 延续各owner的明确拒绝与覆盖待办；本层只做元信息身份/遍历，不引入C++计算、行codec、物化或另一个全局规划权威 |


<a id="function-metadata"></a>
## SessionCatalog 与 FunctionResolution 函数元信息

[SessionCatalog](../../modules/query/catalyst/include/lemo/catalyst/catalog/session_catalog.hpp)及[实现](../../modules/query/catalyst/src/catalog/session_catalog.cpp)对应固定Spark4.0.1 `catalog/SessionCatalog.scala:1995–1999、2044–2072`；[FunctionResolution](../../modules/query/catalyst/include/lemo/catalyst/analysis/function_resolution.hpp)及[实现](../../modules/query/catalyst/src/analysis/function_resolution.cpp)对应`FunctionResolution.scala:42–90`的目录依赖、metadata分流和lambda参数形状辅助。只闭合元信息查询，未移植resolveFunction/validateFunction、V1/V2函数绑定、完整SessionCatalog或PG函数入口。

| 合同 | 采用机制与边界 |
|---|---|
| scalar虚拟operator优先 | FunctionRegistry新增源949–975的builtinOperators说明map，仅`<>`、`!=`、`case`、`||`四项；className/db为空、source=built-in，无builder。SessionCatalog按源先查此map，命中不访问注册表、不记录temp引用，不证明Native引擎接受相应函数调用 |
| builtin分类与session lookup | SessionCatalog持有实际function_registry和只读builtin_registry引用；前者拥有当前会话已注册条目，后者只提供builtin分类。builtin命中后仍查session registry，不从builtin对象直接返回metadata或自动补注册；源调用方clone/填充职责没有被悄悄移入此方法 |
| 普通temp查询 | 在SessionCatalog可重入锁内调用真实注册表；不是builtin时，非view上下文只有metadata查询成功才向现有AnalysisContext.referred_temp_function_names加入传入raw名称。missing/异常不加入，未新增第二套引用集合 |
| view上下文 | 以现有catalog_and_namespace非空判断，不另设view布尔位。仅记录集合原样contains(name)才查temp；集合未按registry的大小写规则重写，旧view不能被后加的同名temp劫持。builtin和virtual operators不受temp集合限制；嵌套和异常恢复沿现有AnalysisContext合同 |
| internal分流 | FunctionResolution仅单段+UnresolvedFunction.isInternal时查注入的真实internal registry；未命中返回空而不回退。其他单段走session scalar；多段/空名称不走builtin/temp。元信息查询不调用builder |
| lambda辅助 | hasLambdaAndResolvedArguments要求至少一个实际LambdaFunction，其他参数全部resolved；不因lambda本身未解析就修改源形状检查，不把该辅助判断当完整绑定证明 |

注册表和元信息结构归[函数注册表owner](catalyst-rules.md#function-registry)。SessionCatalog保留namespace-only默认构造以供已有抽象接缝；未配置builtin/session注册表时，普通函数lookup明确抛UnsupportedAnalysisPath，不能将“不知道builtin集合”伪装为missing。internal同样缺失即明确拒绝，只影响internal路径；virtual operators仍可查询说明元信息。生产DuckDB builtin/internal填充由后端适配提供，当前测试注入的注册条目不是生产函数清单。名称Unicode ROOT折叠继续明确未支持，不能静默当作未知函数。

两个lookupBuiltinOrTempTableFunction接口保留源长期位置与返回元信息形状；单段当前明确拒绝TableFunctionRegistry未迁路径，多段仍按源返回空。没有用scalar registry或native callable冒充表函数。FunctionResolution保留CatalogManager、RelationResolution和原V1 SessionCatalog依赖及LookupCatalog配置入口；Simple Sanity Check已消费metadata入口；本轮[函数解析主链](catalyst-rules.md#resolve-functions)另接SessionCatalog真实builder，未把现有单次Resolver的空typed句柄当作已接入。

实际核读上游测试：SQLViewTestSuite:269–295（永久函数不能被新temp劫持）、468–482（catalog API注册camelCase temp）；HiveSQLViewSuite:38–66（builtin及混合大小写）；hive SQLQuerySuite:239–258的虚拟operator描述。它们是完整SQL组合测试，非本地执行证据。raw引用拼写及internal miss不回退来自已核读源码，未发现独立上游精确用例，不伪称已有对应JVM覆盖；未运行JVM/Hive/PG SQL。

[catalyst_function_resolution_metadata](../../modules/query/catalyst/tests/function_resolution_metadata_test.cpp)使用真实SessionCatalog方法、FunctionResolution、CatalogManager、三个实际registry和AnalysisContext，覆盖virtual优先级/全部四项、builtin/session双重角色、temp成功/missing/raw记录、view/nested/失败恢复、后加同名temp拒绝、internal分流及missing不得回退、多段跳过、缺依赖明确拒绝、lambda辅助；fixture注册表builder若被调用立即报错，未用单bool存在性回调替代注册表。namespace兼容选择既有catalog_lookup作为本批直接消费者验证。正式目录、权限、函数签名/转换、UDF加载和完整绑定执行仍未验证。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| DuckDB builtin/internal metadata填充 / 原生语义适配、analysis入口组合 | 当前必须注入已配置真实registry，未提供生产默认清单；迁移源builtin/functionSet/internal所有权，以DuckDB函数目录/授权事实填充，并证明session clone及可见性，不复制Spark计算实现 |
| FunctionCatalog与LookupFunctions / catalog、analysis | 永久接口、异常过滤及预查规则已有[下节合同](#function-catalog)；生产插件load/list/exists实现、原生函数对象与V1持久函数适配仍缺，不能把fixture目录当生产目录 |
| TableFunctionRegistry及完整FunctionResolution / analysis、原生绑定 | table单段明确拒绝；按源元信息/绑定职责补永久结构与DuckDB原生计划构造，验证named/lambda/aggregate/window资格和错误，不提前接受函数SQL |
| PG/View目录及持久view限制 / frontend adapter、catalog | 本片复用既有context对象，不补view存储/解析/权限或永久view引用temp的最终校验；真实view metadata与PG作用域交接、引用保存恢复及端到端防劫持另行验证 |


<a id="function-catalog"></a>
## FunctionCatalog 与函数描述接口

[FunctionCatalog](../../modules/query/catalyst/include/lemo/catalyst/catalog/function_catalog.hpp)及[实现](../../modules/query/catalyst/src/catalog/function_catalog.cpp)对应固定Spark4.0.1 `connector/catalog/FunctionCatalog.java`全文：保留listFunctions(namespace)、loadFunction(Identifier)和默认functionExists。默认exists调用load，**只捕获NoSuchFunctionException返回false**；namespace、权限/插件故障、unsupported、普通AnalysisException（即使condition同为ROUTINE_NOT_FOUND）全部透传。不存在负缓存。as_function_catalog按CatalogV2Implicits.scala:123–128检测真实能力，缺失抛源QueryCompilationErrors.scala:2172–2177的`_LEGACY_ERROR_TEMP_1184`，不伪装为找不到函数。

NoSuchFunctionException对应`sql/api/.../analysis/noSuchItemsExceptions.scala:152–180`，保留AnalysisException身份及db/function、Identifier构造，ROUTINE_NOT_FOUND/42883和分段routineName已核对固定错误资源。通用原错误字段/cause可通过继承的明确参数构造器传入；尚无动态错误资源到SQLSTATE的自动解析入口。它与普通同名condition或NoSuchNamespaceException不是同一异常类型。

[Function/UnboundFunction/BoundFunction](../../modules/query/catalyst/include/lemo/catalyst/catalog/functions/function.hpp)逐接口对应同目录`functions/*.java`三个源文件：名称、description、bind输入schema到bound描述、inputTypes/resultType和两个默认true属性；canonicalName默认每次产生fresh UUID，避免无意判为等价。C++以既有PlanSchema替代StructType，以DuckDB AnnotatedType承载计算类型及规划注解；bind由后端实现，接口没有C++行求值、JVM类加载或通用数据codec。Serializable不引入Java运行依赖。这里不是现有NativeScalarFunction的第二套执行器；后续Scalar/Aggregate connector适配须转交既有DuckDB原生计算定义。

本片只提供永久目录协议及预查消费者，生产目录/UDF加载和真实DuckDB bind尚未接通。真实函数“存在”与“支持这组参数绑定”仍为两个阶段，预查不调用bind。所读上游测试为LookupFunctionsSuite全文、InMemoryCatalog.scala:29–64的list/load/typed缺失，以及DataSourceV2FunctionSuite:143–167的undefined/capability错误；未运行JVM或PG目录函数SQL。[本地合同测试](../../modules/query/catalyst/tests/lookup_functions_test.cpp)使用真实FunctionCatalog默认exists和完整fixture对象验证load/list、异常过滤、native类型接口及canonical默认值；fixture bind只检查描述类型，不作为原生引擎绑定/执行证据。

待办：生产FunctionCatalog插件、V1持久函数适配及DuckDB native bind/Scalar/Aggregate connector转换由catalog、analysis与原生语义适配共同闭合；保留load/list/exists职责和类型检查、权限、失效/错误边界，不能以单bool回调替换整个协议。正式SQL与Task计算验收仍未完成。


<a id="resolve-catalogs"></a>
## ResolveCatalogs 与目录定位叶节点

[ResolveCatalogs](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolve_catalogs.hpp)及[实现](../../modules/query/catalyst/src/analysis/resolve_catalogs.cpp)依据固定Spark4.0.1 `ResolveCatalogs.scala:1–141`全文。当前移植generic identifier/namespace分支；原变量专用分支尚未迁移完整行为，因此在真实CreateVariable/DropVariable父节点遇到UnresolvedIdentifier时先明确抛UnsupportedAnalysisPath，阻止top-down递归误把变量名解析成普通catalog对象。不是删除变量case后直接放行孩子。

| 源合同 | 当前采用与边界 |
|---|---|
| resolveOperatorsDown | 父先于子，复用Origin/tags与analyzed整子树跳过；不自行标记analyzed，不进入表达式子查询代替独立子查询规则 |
| UnresolvedIdentifier | allowTemp=false直接沿已有LookupCatalog定位，不查对象存在性、不加载表或函数；true先调SessionCatalog.is_temp_view，真才用FakeSystemCatalog和原名分段Identifier，否则普通定位。生产is_temp_view尚未绑定，默认明确拒绝，不能从前缀或单段形状猜测临时view存在 |
| CurrentNamespace | 使用currentCatalog和实际currentNamespace；与空UnresolvedNamespace不同 |
| UnresolvedNamespace空/非空 | 空名称表示current catalog的root空namespace，不补currentNamespace；非空沿CatalogAndNamespace。只捕获原catalog-not-found回落，其他插件错误透传 |
| fetchMetadata | 仅catalog实现SupportsNamespaces且fetchMetadata=true才load；其他情况metadata为空，即使fetchMetadata=true但无能力也由后续命令决定是否拒绝。metadata复制为owned map；loader异常不吞 |

[永久节点及实现](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_resolution_plans.hpp)（[cpp](../../modules/query/catalyst/src/plans/logical/v2_resolution_plans.cpp)）对应源`analysis/v2ResolutionPlans.scala:42–50、136–137、149–163、253–263`：保留UnresolvedNamespace/UnresolvedIdentifier完整字段及false默认值、CurrentNamespace singleton、LeafNodeWithoutStats、ResolvedNamespace的catalog/namespace/metadata、ResolvedIdentifier的catalog/Identifier。未解析节点保持UnresolvedNode身份与false resolved；解析叶节点无行输出，stats直接DUMMY绕过cache。catalog按对象身份、Identifier按原结构语义参与比较/hash，不以catalog名字字符串替代对象；复制保留所有字段。FakeSystemCatalog仅有name=system和源空initialize，不提供table/function/namespace能力，不成为真实系统目录。

为保留变量父节点保护，同时按源v2Commands.scala:1585–1603定义CreateVariable/DropVariable，保留name/defaultExpr/replace/ifExists、完整表达式与孩子重建，以及源SupportsSubquery标记。DefaultValueExpression按ColumnDefinition.scala:197–210保留child/originalSQL、原生类型/注解委托及Unevaluable；V2 ColumnDefaultValue转换仍明确拒绝，不在C++计算默认值。这些是永久描述和保护，未开放变量执行；TempVariableManager.qualify仅补独立的无状态定位返回。

实际核读的源测试包括ShowNamespacesParserSuite:28–44、ShowTablesParserSuite:28–37（root/current的区别），ShowNamespacesSuiteBase:108–117（USE namespace不影响root列表），AnalysisHelperSuite:76–108（analyzed整树/子树跳过）。未找到直接ResolveCatalogs独立suite；metadata门控、temp placeholder身份和异常传播有源码证据，由本地聚焦合同补足，不声称有上游同名用例。未运行Spark parser/JVM/PG命令或DDL执行。

[catalyst_resolve_catalogs](../../modules/query/catalyst/tests/resolve_catalogs_test.cpp)使用真实LookupCatalog/CatalogManager、规则与永久节点，验证空/current区别、按需metadata及owned复制、能力缺失/loader错误、单段/多段/global-temp保留名与真实temp事实、placeholder身份、无统计/复制、analyzed跳过、真实命令当前输出Schema保持，以及变量父节点在generic child访问前拒绝；fixture temp集合不代表生产temp-view目录。既有variable_manager测试验证qualify不解析/不改状态，command_output_schema验证扩展同一v2_commands头后原输出合同保持。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Create/Drop变量完整分支与SQL scripting / analysis、catalog | 当前unresolved变量父节点明确拒绝；按源withinSqlScript/executeImmediate、限定名资格、replace与drop错误、local/session资格接入，不允许generic child抢先解析 |
| SessionCatalog temp-view存在性 / catalog、PG/native适配 | allowTemp=false可定位；true缺实际目录时拒绝。绑定源local/global temp查询及名称/权限规则后，再开放相关PG命令，不以字符串前缀判断存在 |
| DefaultValueExpression.to_v2 / plans、原生目录适配 | 当前明确拒绝；补ColumnDefaultValue/LiteralValue永久元信息及源非literal拒绝和Native值交接，不引入通用行codec或C++求值 |
| 完整Resolution与命令执行 / analysis、execution | 只有首条规则的真实组件，未创建省略其余规则的Resolution批次；按源后续解析/CheckAnalysis及PG命令链闭合后，才接生产入口 |


<a id="table-metadata"></a>
## Table 与 Column 元数据接口

[Table / TableCapability](../../modules/query/catalyst/include/lemo/catalyst/catalog/table.hpp)、[Column / ColumnImpl](../../modules/query/catalyst/include/lemo/catalyst/catalog/column.hpp)及[实现](../../modules/query/catalyst/src/catalog/table.cpp)按固定 Spark 4.0.1 的 `connector/catalog/Table.java`、`TableCapability.java`、`Column.java` 和 `internal/connector/ColumnImpl.scala` 移植接口。保留 name/schema/columns/partitioning/properties/capabilities 的职责和全部十个能力枚举；能力声明不代表已经绑定读写实现。Column 的普通/default/generation/identity 工厂分别保存八个源字段；native AnnotatedType 保留 DuckDB 类型和嵌套规划注解，optional string 区分 null 与空字符串。metadata JSON、注释和生成表达式仅原样保存，不解析、绑定或计算，也不在工厂增加源实现没有的冲突检查。ColumnImpl 的 Scala case-class 结构相等/hash/copy 尚未移植，不宣称值对象合同完整。

Table 默认 partitioning/properties 为空；schema 空时默认 columns 为空。**非空 schema 的默认 columns 明确抛 UnsupportedAnalysisPath**：源 `CatalogV2Util.scala:567–648` 涉及 default 分析与 DuckDB 原生常量、metadata JSON、generation/identity 分离，尚未移植，不能通过直接拷贝 StructField 静默丢失元信息。实现者可按源覆盖 columns 返回完整 Column 描述；不是绕过列绑定的生产能力。ColumnDefaultValue 已补 [AlterTableExec 所需的永久描述定义](spark-plan.md#alter-table-definition)，通过 GC 引用保存 SQL 与 connector Literal；尚无默认值绑定/转换或表写入能力。IdentityColumnSpec 仍只保留 typed 前置声明和受限只读所有权。

已实际核读上述接口及 CatalogV2Util 转换源码；上游测试依据为 CatalogV2UtilSuite:26–40 的普通 Column 使用（并非列转换专用测试），以及 DataSourceV2SQLSuite 的 default/generated/identity 案例。后者不在本地执行覆盖内；没有运行 JVM/PG/表读取 SQL。[本地合同测试](../../modules/query/catalyst/tests/table_metadata_test.cpp)覆盖简单和复杂 native 类型注解、nullable、空与缺失文本、工厂槽位、元信息所有权、Table 空默认/非空转换拒绝以及直接 columns 覆盖；非空高级对象尚未验证。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| CatalogV2Util 列转换 / catalog、原生语义适配 | 默认非空 schema 明确拒绝；按源转换优先级、元数据清理/保留、错误与 DuckDB 常量绑定实现，补齐正常及失败测试后解除拒绝 |
| IdentityColumnSpec、其余 connector 描述与默认值转换 / connector 描述 | ColumnDefaultValue 描述已补，转换仍明确拒绝；其余按固定源逐项补定义、原生 literal 交接和源对应测试，不引入 C++ 求值或新类型系统 |
| ColumnImpl 值对象语义 / catalog | accessor/工厂已移植，结构 equals/hash/copy 尚缺；按源八字段和 native 类型/literal 同等性完成后声明完整 |
| TableCatalog、DataSourceV2Relation 与 RelationResolution / catalog、analysis | TableCatalog与加载分派组件见[加载合同](#table-catalog)；DataSourceV2Relation 已有[批处理关系节点](#data-source-v2-relation)，生产表 load 与 RelationResolution 组合仍未接通，不能以接口存在宣称表解析完成；保留源 table/capability/identifier/options 分层并接真实 DuckDB 计划 |


<a id="table-catalog"></a>
## TableCatalog 与表加载分派

[TableCatalog](../../modules/query/catalyst/include/lemo/catalyst/catalog/table_catalog.hpp)及[实现](../../modules/query/catalyst/src/catalog/table_catalog.cpp)按固定 Spark 4.0.1 `connector/catalog/TableCatalog.java` 全文移植永久接口：list/load（普通、写权限、version、UTC epoch 微秒 timestamp）、invalidate/exists、schema/Column 两种 create、alter/drop/purge/rename、nullable query schema，八个属性常量和 TableCatalogCapability/TableWritePrivilege 全枚举。DDL alter 的按序、整批拒绝原子性由插件负责；接口存在不代表已有生产DDL实现。TableChange 与 Transform 仍为 typed 前置声明。

默认 capabilities 为空、use_nullable_query_schema 为 true、invalidate 无操作；带写权限 load 默认按源委托普通 load，这只描述插件默认协议，不证明权限已经校验。version/timestamp 默认抛真实 NoSuchTableException，不能回退最新表。NoSuchTableException 保留 AnalysisException 继承身份、分段名称及 `TABLE_OR_VIEW_NOT_FOUND/42P01`，源 `noSuchItemsExceptions.scala:92–136` 和错误资源已核读。table_exists 调用普通 load，null 或 typed NoSuchTableException 返回 false；namespace/database/普通同 condition 错误、unsupported、插件故障不被吞掉。

[CatalogV2Util](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalog_v2_util.hpp)及[实现](../../modules/query/catalyst/src/catalog/catalog_v2_util.cpp)移植源 `CatalogV2Util.scala:407–441` 的 getTable/loadTable：先拒绝 time travel 与任意已定义写权限选项同时出现（含空串），再按 frozen TimeTravelSpec 分派到历史读取；否则按源逗号 split、Java trim、精确枚举名、set 去重后传插件，或普通读取。Java split 的尾空项丢弃与 sole empty input 保留已对应，权限错误在调用插件之前抛出。time travel 与写同时出现从 Scala assertion 适配为始终有效的 C++ invalid_argument，不依赖 release assert。这里不解析 SQL timestamp 或获取新的 snapshot。load_table 仅将 null、typed NoSuchTableException、typed NoSuchDatabaseException 转为无表；**NoSuchNamespaceException 继承自 NoSuchDatabaseException，所以也转为无表**。get_table 不过滤异常。as_table_catalog 依真实接口能力检测，缺失以既有 `_LEGACY_ERROR_TEMP_1184` 的 ability=tables 拒绝；没有布尔探测替代插件。

上述 CatalogV2Util 的 catalog 入参与 TableCatalog 返回值已沿当前规划 owner 接口使用帧内 `PlanningBorrow`，能力转换委托既有 `as_table_catalog`；调用方须在同一有效 owner 帧内消费，不保留外部 `shared_ptr<CatalogPlugin>`。此接口迁移未改变权限解析、历史读取分派及异常过滤顺序，尚未构建或运行验证。纯原生 CatalogTable/CatalogStatistics 继续保留值描述；`CatalogStatistics::to_plan_stats` 的属性输入改为帧内 `std::vector<AttributePtr>`，现有明确拒绝保持，统计转换范围仍归[目录统计合同](catalyst-rules.md#eliminate-view)。

默认 schema create 按源抛必须 override 的 runtime 错误（C++ logic_error）；Column create 经下节 v2_columns_to_struct_type 委托 schema create；普通列及 comment/native 注解已可转换，JSON metadata/冻结 default 注释由 [LP-BOUND-82](planning-kernel.md#bound-v2-column-metadata) 保留；坏 JSON/literal 在调用目录前拒绝，目录创建、默认值求值和 DML 执行仍未验证。purge 默认明确拒绝 UnsupportedAnalysisPath，源 SparkUnsupportedOperationException 的 `UNSUPPORTED_FEATURE.PURGE_TABLE` 结构化异常身份仍待迁移；不宣称默认DDL错误接口全部一致。

实际核读上游 CatalogSuite:171–217（exists、load、typed missing、invalidate）及 DataSourceV2SQLSuite:3877–3882 的权限 override；源 fixture/SQL 测试不能代替本地生产验证。权限 trim/空项、two typed catches、默认历史拒绝边界的依据为已读源码，不声称上游有独立精确用例。[本地合同测试](../../modules/query/catalyst/tests/table_catalog_test.cpp)覆盖上述分派、属性默认、标识符保真、过滤差异、错误传播、历史不回退及 DDL 拒绝无副作用；fixture 仅返回完整 Table 描述，不读取真实存储。未运行 JVM、PG SQL、存储快照或 Task。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| DataSourceV2Relation、RelationResolution / analysis、catalog | 永久批处理关系叶节点已见下节；cache/newInstance/load 的永久batch组合已有下节合同，仍缺生产目录与其他关系分支；按源产出有原生类型完整属性的 relation，保留 options/catalog/identifier 和身份刷新后再接分析入口 |
| 生产 TableCatalog 与 PG/DuckDB 绑定 / catalog、frontend adapter、原生规划 | 组件有真实协议和分派，未提供生产load；须对接既有目录、权限及固定读取上下文，不接回旧整体规划器，不新增第二份目录权威 |
| DDL 逆转换、TableChange 与高级对象 / catalog、原生语义适配 | 普通 Column→PlanSchema 与 comment/native 注解已有下节转换，JSON metadata/冻结 default 注释见 LP-BOUND-82；DDL 逆转换、整批变更及实际执行仍待补验，不能由附件编码宣称默认值执行闭合；具体 TableChange 节点按源移植 |
| purge 结构化默认异常 / errors、catalog | 目前明确unsupported，补源 SparkUnsupportedOperationException 身份和错误资源后替换；插件override能力不由该默认拒绝推断 |


<a id="data-source-v2-relation"></a>
## DataSourceV2Relation 批处理关系描述

[DataSourceV2RelationBase / DataSourceV2Relation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/data_source_v2_relation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/data_source_v2_relation.cpp)对应固定 Spark 4.0.1 `execution/datasources/v2/DataSourceV2Relation.scala:43–129,235–252`。节点仍为 LeafNode + MultiInstanceRelation + NamedRelation，具体 batch 类组合 ExposesMetadataColumns；持有真实 Table、AttributeReference 输出、可选 catalog/identifier 及只读 options。这个 catalog 依赖节点编译归 lemo_catalyst_analysis，基础 plans 模块不反向依赖 catalog 加载实现。不是 LocalRelation，也不包含原生行、scan 构造或执行器。

隔离全图切换中，create 显式接收 Access，关系通过真实 NodeFactory/private GCArgs 构造；base prepare 保留 Origin、Leaf children、options 准备及 table/output 校验的原次序，nothrow 父链仅消费已准备值。Table、catalog 与输出属性是 Member；Identifier 只接受固定 IdentifierImpl 元数据值并由 prepare 重建内部控制块；options 为内部独占的 native 字符串 map，公开 options() 仍返回 const&。table/catalog 的实际对象身份、输出 ExprId、大小写及逐值 options 相等/hash 不变。ScanRelation 同样保留真实 relation/Scan Member 及可空的描述序列，不把 relation 改成普通 child；原无资格的非空 key-grouped/order 报告仍拒绝。

Table、Column、Scan、Batch、InputPartition 与 ScanBuilder 的实际主 GC 链为唯一非虚主基。SupportsRead/SupportsMetadataColumns 与 TableCatalog/FunctionCatalog/SupportsNamespaces 是官方 cppgc Mixin 能力角色；具体实现显式以 Table 或 CatalogPlugin 为首个主 GC 基并合并 Trace，不能用 virtual GC 主基承接分配。Column::create 也显式接收 Access；ColumnDefaultValue 通过 Member 进入图并追踪 Literal；未定义实现的 IdentityColumnSpec 非空附件仍被拒绝，空附件保留 absence，未新增默认值求值或生成列写入能力；schema 默认值注释编码后继见 [LP-BOUND-82](planning-kernel.md#bound-v2-column-metadata)。本段是隔离源码状态，生产 provider/所有消费者及原夹具仍在同一迁移队列；GC 适配尚缺匹配制品的构建与运行证据。

create 从 Table.columns 经源 CatalogV2Util.v2ColumnsToStructType 机制产生字段，再构造 fresh AttributeReference。已移植普通字段、nullable、comment metadata 及完整 DuckDB native type/嵌套注解；原生类型适配保留 DuckDB 计算语义，不复制 Spark CharVarchar 的另一套计算类型。普通列 JSON metadata 和已冻结 default literal 注释编码已按 [LP-BOUND-82](planning-kernel.md#bound-v2-column-metadata) 接入，错误 JSON/literal 仍明确拒绝；不求值 current default SQL，不据此开放 DML/default 回填执行。源 `CatalogV2Util.scala:529–559` 的逆转换不读取独立 generation/identity accessor，本实现同样不额外编码它们；不能由该转换推导生成列写入验证已完成。

name 按源选择完整 catalog.identifier（QuotingUtils.scala 的 ASCII 标识符判断/反引号转义）或 table.name；fun_catalog 仅在 catalog 真实具备 FunctionCatalog 接口时返回。skip_schema_resolution 只反映 TableCapability.ACCEPT_ANY_SCHEMA。new_instance 只刷新输出 ExprId，保留 Table/catalog/identifier/options、native 类型及全部属性注解；clone 不刷新 ExprId。表达式改写必须保持 AttributeReference，树复制、相等/hash 与诊断输出包含关系 payload，table/catalog 以同 owner 的实际对象身份适配 JVM 引用。options 按 CaseInsensitiveStringMap 的标准化 entries 比较，诊断保留原始拼写。

无 SupportsMetadataColumns 能力时 metadata_output 为空，with_metadata_columns 返回自身。[SupportsMetadataColumns](../../modules/query/catalyst/include/lemo/catalyst/catalog/supports_metadata_columns.hpp)接口按上游同名 Java 文件移植，MetadataColumn 已为不可变 owned 读描述；metadata_output 按固定 Spark 转成带逻辑名/JSON/comment 的实际 AttributeReference，按 resolver 冲突策略 rename/suppress，缓存经 Member 追踪，已暴露字段和 newInstance 保身份合同。范围、原生 JSON 适配和未运行断言见 [LP-BOUND-81](planning-kernel.md#bound-v2-metadata)；不含扫描元数据计算或新的 PG/PP 准入。统计保留源 testing 模式的下推前 internal error；下推前非 testing 模式的原 SupportsRead/Scan reporter fallback 及统一列统计转换已有后继源码，见[统计 owner](optimizer-statistics.md#catalyst-v2-source-statistics)，未运行验收。simpleString/code/JSON 为 C++ 诊断，不承诺 JVM 文本完全一致或计划反序列化。

源码依据包括上述节点、CatalogV2Util、SupportsMetadataColumns 和 QuotingUtils 实现。已实际核读 CatalogV2UtilSuite:26–40 的 relation factory 用例，以及 MetadataColumnSuite 中 metadata 自连接/去重案例；后者的字段/冲突/去重机制已接 LP-BOUND-81 读合同，但未运行 JVM 或本地测试。[本地合同测试](../../modules/query/catalyst/tests/data_source_v2_relation_test.cpp)验证真实 Table.columns 到关系属性、复杂 native 注解/comment、名称/能力/options、clone/newInstance、表达式重建及未支持路径拒绝；不读取数据，也不证明 PG SQL、权限、真实目录、扫描统计或 Task 计划闭合。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| RelationResolution load/cache/identity 组合 / analysis、catalog | 永久V2 batch load/cache/identity 已按[下节](#relation-resolution)接通，包括属性刷新、tags/Connect隔离及无负缓存；仍缺生产目录、临时View展开和完整time travel绑定 |
| 普通 Column JSON/default 注释 / catalog、DuckDB 适配 | LP-BOUND-82 已复用同一 JSON helper 并保 current/existence 区分、comment/default 覆盖及原生冻结 literal SQL，断言源码未运行；生产 provider、默认值回填/DML及完整组合执行仍未认证 |
| MetadataColumn 与冲突列 / catalog、analysis | LP-BOUND-81 已接字段标记/JSON、冲突 rename/suppress、稳定 GC lazy 输出与实例身份，新增真实 AddMetadataColumns/GC 断言源码未运行；生产扫描/metadata join/dedup 执行仍待验证 |
| Scan / SupportsRead / V2 统计 / connector、optimizer | 已实现未验证：实际Scan可通过SupportsReportStatistics报告独立optional rows/bytes；NativeFixedScan只消费固定catalog的已知且可表示行数，bytes未知走原默认值，列统计为空。下推前关系统计与完整字节估算仍未闭合 |


限定统计桥依据固定Spark 4.0.1 DataSourceV2Relation.scala:158–165/257–306、Statistics.java、SupportsReportStatistics.java、LogicalPlanStats.scala:27–48及CostBasedJoinReorder.scala:38–65。实际固定来源身份先验证table/schema/snapshot/catalog revision，读取immutable catalog，不刷新来源；缺统计/unknown/超signed范围为未知，已知零保留。未迁FileScan字节公式，不使用stored bytes冒充sizeInBytes。测试源准备真实三Scan经native equality binder进入原CBO搜索，另覆盖unknown保守路径、clone及缓存invalidate；未构建、运行或独立审查，不声明默认生产CBO完整闭合。


<a id="relation-resolution"></a>
## RelationResolution 永久 batch 表加载与缓存

[RelationResolution](../../modules/query/catalyst/include/lemo/catalyst/analysis/relation_resolution.hpp)及[实现](../../modules/query/catalyst/src/analysis/relation_resolution.cpp)按固定 Spark 4.0.1 `RelationResolution.scala:73–245` 闭合永久 V2 batch 表的加载主干。既有 expandIdentifier 保留 view 捕获的 catalog/namespace 规则；lookup_temp_view 在解析已有 view 且该名字未记录为 temp 引用时提前返回 None，否则交 SessionCatalog.get_raw_local_or_global_temp_view。后者是源 typed 接口，目前默认明确拒绝未绑定的生产 temp registry，不能从名字形状或前缀伪造不存在。SessionCatalog.is_temp_view 默认消费同一个 raw lookup 的存在性；原 namespace 与函数元信息职责不变。

永久表路径沿 LookupCatalog 定位，以 `(catalog.name + namespace + name, optional TimeTravelSpec)` 为 AnalysisContext.relation_cache 唯一 key。命中按源 transform 刷新每个 MultiInstanceRelation 的属性身份，并 copy_tags_from；原 cache LP 保持不变。miss 经 CatalogV2Util.load_table，先处理写权限再从清除内部写权限选项的 options 构造 DataSourceV2Relation，外包完整限定名 SubqueryAlias。仅成功 LP 写 cache；不存在不负缓存，加载或schema转换失败不写 cache。cache key 按源不含 options、isStreaming 或权限，复用发生在同一 analysis context；不是跨查询/业务表结果缓存。后续模块不得为便利擅自把它扩为另一个元数据权威。

UnresolvedRelation 的 PLAN_ID_TAG（含0）仅设置在返回的 clone 上，不污染 cache；命中时保留MultiInstance节点已有 tags。TableWritePrivilege 已从 UnresolvedRelation/TableCatalog 重复枚举收敛到[唯一永久接口](../../modules/query/catalyst/include/lemo/catalyst/catalog/table_write_privilege.hpp)，描述和加载共用该类型。

[TimeTravelSpec options](../../modules/query/catalyst/src/analysis/time_travel_spec.cpp)只完成 version 字符串原样冻结及双选项冲突；timestamp 选项依赖 DuckDB Cast/会话时区，当前明确拒绝。显式 spec 与 options spec 同时出现抛 `MULTIPLE_TIME_TRAVEL_SPEC/42K0E`，双选项抛 `INVALID_TIME_TRAVEL_SPEC/42K0E`，已核对固定 QueryCompilationErrors/错误资源。显式 frozen timestamp/version 可参与历史load分派；不由此推导SQL timestamp表达式绑定、真实快照或跨实例恢复完成。RelationResolutionSettings 是源SQLConf的查询配置快照，默认key为timestampAsOf/versionAsOf，timezone字段留给原生timestamp绑定，不在C++解析时间。

Streaming 在入口明确拒绝；实际存在的临时View也明确拒绝尚未移植的 getTempViewRelation 展开，不能fallback永久表。CatalogTable正式完整字段已有[View合同](catalyst-rules.md#eliminate-view)；V1Table/UnresolvedCatalogRelation尚未定义，当前节点域只开放永久V2 batch描述；后续定义V1时必须先补源173–188条件分派，不能默认当V2。已读源SessionCatalog.scala:733–738、1062–1063的raw lookup/isTempView职责；没有复制PG会话存储或新增临时registry。

[本地合同测试](../../modules/query/catalyst/tests/relation_resolution_test.cpp)使用真实RelationResolution、CatalogManager、TableCatalog加载分派、AnalysisContext cache、SubqueryAlias和DataSourceV2Relation；Session fixture提供typed raw lookup返回None、带空指针payload的Some或抛真实故障；Some仅验证存在性/拒绝回退保护，不充当真实View对象，Table fixture返回完整描述，不代替生产目录。验证加载次序、精确名称/限定符、cache hit刷新ID/tags、Connect tag隔离、权限清除、历史key/分派、无负缓存、失败不缓存、view引用保护、配置key和明确拒绝路径。既有relation_metadata/ResolveCatalogs为直接消费者。源未定位到独立RelationResolutionSuite；cache/tag的依据为已读固定实现，新测试不是上游JVM执行结果。未验证真实临时View对象、PG SQL、生产目录授权/读取、完整timestamp绑定或Task执行。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| TemporaryViewRelation/View与SessionCatalog生产raw lookup / catalog、analysis、frontend adapter | 默认registry未绑定则拒绝；迁移源永久View结构、真实local/global目录查询与getTempViewRelation、引用恢复/streaming/time-travel限制，再接前端权威，不引入虚假None回退 |
| TimeTravelSpec timestamp与expression factory / analysis、DuckDB语义适配 | timestamp option目前拒绝；以DuckDB完整Cast/会话时区和原生常量构造frozen微秒值，保留NULL/无效/不确定表达式及冲突错误 |
| V1Table及StreamingRelationV2 / catalog、analysis | 当前未定义/明确拒绝；按源独立分支和metadata/options/state定义补齐，不改造batch节点为临时通用字典 |
| 生产表目录与Analyzer解析规则组合 / frontend adapter、catalog、analysis | 永久batch组件闭合不等于真实SQL入口；仍需生产目录授权/固定读取上下文、[ResolveRelations规则](catalyst-rules.md#resolve-relations)已有组件实现，基础属性绑定已有[ResolveReferences组件](catalyst-rules.md#resolve-references)，完整默认批次和其余专用分支仍缺，沿Spark完整主干推进 |

固定点 Analyzer 的 ResolveRelations 规则及 bridge 发布已有[规则 owner](catalyst-rules.md#resolve-relations)；固定 Spark 4.0.1 single-pass 对 V2 关系的拒绝边界继续保留，不能把关系加载或 Validator 可验推导为 single-pass 已接通。


<a id="sqlconf-core-port-map"></a>
## SQLConf：固定源结构、作用域与首批永久接口

TreeNode 展示默认上限使用同一 SQLConf 注册的 `spark.sql.maxPlanStringLength`：BYTE 单位 Long entry，合法范围 0..2147483632，默认字符串 2147483632；getter 在配置校验后返回 Int，不另造环境变量或默认值权威。字段数仍由既有 maxToStringFields 控制。公开展示覆盖点与保留的 UTF-8 字节差异归[TreeNode owner](catalyst-trees.md#tree-rendering-contract-decision)，本次未编译/运行。

WholeStageCodegenExec 的定义读取同一模块注册的三个 source internal 配置：useIdInClassName Boolean=true、maxFields Int=100、broadcastCleanedSourceThreshold Int=-1，未增加源没有的范围限制；完整键名、方法/类型桥及执行 mock 范围归[节点 owner](spark-plan.md#whole-stage-codegen-definition)。

**2026-11-23：SQLConf注册表与实例读写核心已实施并有真实配置夹具；ReadOnlySQLConf、get/线程作用域与SQLConfHelper已按限定宿主合同接入；SqlApiConf/DefaultSqlApiConf/Helper与17项typed声明/getter已接入SQLConf；真实会话/调度宿主仍未接入；SQLExecutionRDD限定配置交接见物理执行owner。** 本节是query-context配置合同的正文owner，不另建进度台账。[总表](../development/roadmap.md#spark-module-progress)仍为移植中，现有各Analyzer/Optimizer Options只表示显式输入的配置快照，不表示已完成动态会话配置权威。

固定Spark 4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；实际核读下表范围、对应getter/Task测试及SQLExecutionRDD全文。SqlApiConf及其Helper全文也已核读：Helper隔离互相初始化的getter，不能令C++静态初始化重入或锁内调用外部getter。源码副本、精确路径、SHA256及与完整Git tree匹配的blob。未运行JVM suites，未将数千行typed声明全部语义审读或移植。

| 固定结构 / 已核源码 | 当前结构 | 必须保留的合同与必要适配 |
|---|---|---|
| SQLConf.scala:61–139 / companion SQL entry与static keys | ConfigEntryNode已有全局通用registry；本批SQLConf新增独立SQL注册身份与static keys | SQL registry独立分类、身份比较、写锁与copy-on-write发布；buildConf的onCreate登记、buildStaticConf先登记static再SQL entry。不复制第二套默认值，不把所有Spark配置误判为SQL可修改项；非static合并与SparkConf显式导入区分 |
| SQLConf.scala:146–241 / get、withExistingConf、fallback、getter | 本批getter/作用域已有；scheduler线程观察和真实进程属性宿主已接，完整活动Session getter仍缺 | TaskContext存在时existingConf优先，否则每次新建ReadOnlySQLConf；普通线程existingConf优先，否则动态会话getter。fallback每线程独立；existing scope异常/嵌套均恢复；scheduler event线程缺existing时testing拒绝、非testing按源getter。不能按executor进程身份判断，也不能静默使用一次捕获的session |
| SQLConf.scala:5745–5754,6610–6693 / settings、reader、set/get | ConfigProvider/ConfigReader/typed Entry与Builder已有；本批已有SQLConf实例及四类读取 | 同步可变settings及live reader；未知用户键可保存；string setter只校验SQL注册项，typed setter校验对象身份并按原stringConverter写入。四种get重载分开，详见下文 |
| SQLConf.scala:6695–6821 / 枚举、移除/弃用、复制 | 原配置模块没有SQL专属这些角色 | 显式getAllConfs为拥有快照；getAllDefinedConfs先加载StaticSQLConf/可选Hive再显示公开entry定义；removed禁止非原默认值、deprecated告警，不能静默绕过。clone独立settings、按string setter重建；static限制不能擅自下沉成所有setter统一禁写 |
| ReadOnlySQLConf.scala:31–67 / TaskContextConfigProvider | 本批ReadOnlySQLConf/TaskContextConfigProvider已消费真实TaskContext与同一LocalProperties | settings引用原Task属性身份；provider每次live lookup，不能用snapshot替代。set/unset/clear与clone/copy分别明确拒绝；C++必须保证配置/provider不悬空借用已结束的TaskContext，不能复制属性来掩盖生命周期缺口 |
| catalyst/SQLConfHelper.scala:26–61 / conf、withSQLConf | 永久SQLConfHelper已有；C++引用返回/NULL显式值仍拒绝 | conf动态get；保存的是显式键的存在和值，退出恢复/取消新增键；拒绝static。原设置循环在try之前，设置中失败不保证撤销之前已设置键，不将其描述为事务式配置修改 |
| sql/api/internal/SqlApiConf.scala、SqlApiConfHelper.scala / 共享API getter及17个属性 | 永久层次/API getter与SQLConfModule的17项源声明已接；timestamp/时区原生资格仍拒绝 | 保留API getter与SQLConf同步、独立默认角色和初始化防环；timestamp、时区/转换等最终由DuckDB/PG适配，不复制JVM类型/计算。不把API独立默认的ANSI=false误当SQLConf默认声明 |
| classic/SparkSession.scala:126–130 / 活动session getter | QueryExecutionSession已有typed sql_conf/activate协作者；尚非真实PG活动session getter | 每次查询当前活动且未停止的session，否则线程fallback；不能把default session、旧session缓存当active。宿主适配只暴露session配置/活跃性与scheduler事件线程身份，不增加第二个查询阶段权威 |
| sql/core/.../execution/SQLExecutionRDD.scala全文 / query配置捕获与执行交接 | 本批QueryExecution.to_rdd已构造正式SQLExecutionRDD；完整默认preparations仍拒绝 | 构造时捕获getAllConfs；executor conf按源惰性重建；父partitioner/partitions不变；Task无SQL execution ID时仅在父iterator取得期间withExistingConf，否则沿Task配置。作用域不扩成遍历整个iterator；不新增数据物化、Gather或Task内C++计算 |

### 永久接口与实施顺序（已实施及剩余范围以各项合同为准）

1. 沿源命名定义SQLConf companion/实例、ReadOnlySQLConf、TaskContextConfigProvider、SQLConfHelper、SqlApiConf/Helper角色；复用ConfigBuilder、ConfigEntry及ConfigReader，不用通用map callback代替SQLConf。首批须先闭合注册身份、static分类、live settings、set/get、嵌套scope与Task只读获取这些相互依赖的机制。C++ RAII替代try/finally、受锁发布拥有getter替代AtomicReference，调用外部getter前释放内部锁。
2. `get_conf(entry, explicit_default)`仅查本key显式值，否则直接返回调用方默认值；`get_conf(entry)`与optional走原entry.read_from(reader)。`get_conf_string(key)`优先显式值，否则entry.read_from；带调用方默认值的string重载先处理FallbackConfigEntry的父key，再对普通已注册项校验非NULL/非UNDEFINED默认值。这些重载不能合并成同一lookup helper。C++空字符串与缺值必须区分；泛型擦除仅补ConfigEntry原valueConverter/readFrom/stringConverter的typed分派桥，不另建类型或默认值权威。
3. 索引的query-context分组同时包含低层SQLConf与上层SessionState，分组排序不等于CMake依赖图；SQLConf核心须先于Analyzer/Optimizer装配。SQL配置角色需要访问现有configuration与后续RDD TaskContext；本批独立lemo_sql_configuration单向依赖configuration/RDD，Catalyst为SQLConfHelper声明该配置依赖；不得令标准库configuration反向依赖RDD，或让RDD依赖Catalyst。实施前核定SQL内部配置角色的独立低层归属及消费者依赖，保持无环；本批已落实无环的SQL配置归属；TaskContext分支/依赖边已实施；实际会话与scheduler宿主尚未绑定。真正PG active session、scheduler线程探测、进程testing及SQLApi/native配置同步须有真实宿主，未接路径明确拒绝，不能空getter返回fallback冒充集成。
4. typed声明、convenience getter按Analyzer→Optimizer→Planner/准备→AQE真实消费者迁移，保留每项converter/default/check/metadata；非阻塞类型/函数、Hive/JVM专属反射与展示资源留原owner，未提供能力明确拒绝，不通过错误默认值维持运行。完成SQLConf基础组合后本批SQLExecutionRDD已接QueryExecution.to_rdd，后续补真实宿主组合，完整preparations与native RDD/backend仍分别验收。

### 测试对应与未验证范围

真实专属测试为 `SQLConfGetterSuite:25–31`（活动session身份/停服fallback）、`ExecutorSideSQLConfSuite:72–80,93–101,120–130,133–191`（Task只读、static传播、DataFrame→RDD、子查询/broadcast线程连续两轮配置更新）、`SQLConfSuite:47–67,242–248,369–440,511起`（set/get、校验、fallback、removed/deprecated、not found）。没有名为ReadOnlySQLConfSuite或SQLConfHelperSuite的专属文件，不能虚构测试对应。上层SQL/Session/cluster用例须在真实组合时补，不能将它们算成当前本地单元验证。

后续聚焦夹具应验证：SQL registry与全局registry分离、同key不同对象拒绝、同步/live读取、两种fallback读取差异、空值/未知键、scope正常/异常/嵌套、设置阶段失败原语义、线程fallback隔离、Task优先/只读/不可复制、活动session停止及scheduler事件线程、getter重入与初始化边界。现有报告只证明通用配置与TaskContext已有各自限定合同，本段所列Task/作用域的限定宿主组合见本页后节；真实Session/集群传播仍无运行证据，普通实例/注册核心证据见下节。完整PG设置/绑定环境、跨Task传播与SQLExecutionRDD实例恢复仍是基础接缝待完成项；本核对不解除任何默认拒绝。


### SQLConf 注册表与实例核心：本批已实现的限定合同

[SQLConf永久接口](../../modules/query/sql_configuration/include/lemo/sql/internal/sql_conf.hpp)、[实现](../../modules/query/sql_configuration/src/internal/sql_conf.cpp)归独立`lemo_sql_configuration`，初批只依赖`lemo_configuration`；本批已按下节接RDD TaskContext，仍无配置/RDD到Catalyst或引擎的反向依赖。保留源companion静态API及实例职责，后续继续在同一类增加源机制，不建立替代配置模型。当前真实消费者为[sql_conf配置夹具](../../modules/foundation/configuration/tests/sql_conf_test.cpp)，尚非PG会话或默认Analyzer/Optimizer消费者。

- SQL registry与static-key集合分别受锁copy-on-write发布、读取持有不可变快照；比较注册对象身份，buildConf/onCreate、static先登记/再SQL登记、test-only unregister只移除SQL键。原全局ConfigEntry registry及默认值仍唯一持有原entry，不复制默认值；静态配置合并和SparkConf显式合并按源区分。
- 实例以拥有的同步settings和同一live provider/reader保存显式值；未知用户键仍可写，四类get与typed/string setter差异按上述原合同实现。`ConfigEntryNode::validate_value/read_as_string`只擦除原valueConverter/readFrom/stringConverter的泛型调用，五种typed Entry仍执行各自已有方法，不重做解析。set(all)同源持递归monitor，失败前已写入项不承诺回滚。
- 字符串getter用optional<string>保留原String可空返回：已注册optional未设置返回None，只有未知键才抛SQL_CONF_NOT_FOUND，不把两者混同。getAllConfs是拥有快照；unset/clear、clone/copy及isModifiable按当前字符串域实现，clone逐项重走string setter，copy保留有序覆盖序列与重复键。源13条deprecated与16条removed元数据已从固定SQLConf及StaticSQLConf对应键解析核对，C++静态字段保存于原实现旁的`sql_conf_metadata.inc`；弃用set/unset真实告警，removed非原默认值写入前拒绝。配置值未交给C++做业务计算。

覆盖sql_conf、ConfigReader、ConfigBuilder、SparkConf及module_boundaries共5项；日常构建准备prepared，属于测试及后续读取修订前的准备制品，不能代替最终聚焦源码指纹。测试覆盖SQL/global registry分离、同键不同对象拒绝、copy重复键顺序及失败不被后项覆盖、typed/optional/default/fallback重载差异、raw string与live substitution、failed set无修改、typed setter不额外验证、复制隔离、static普通set可用但merge过滤、deprecated/removed、并发发布/读取/拥有快照及test-only unregister。未运行JVM suite、完整默认配置或PG/Task链。

| 原owner后续项 | 影响与退出条件 |
|---|---|
| query-context / API、真实session/scheduler getter与RDD交接 | 本批Task只读/get/withExistingConf/SQLConfHelper限定合同已验证；SqlApiConf同步已实现；真实活动session/停服fallback仍缺；scheduler控制线程观察已由生产runtime消费；[SQLExecutionRDD限定交接](spark-plan.md#sql-execution-rdd)本批已接；完整生产组合仍缺。已有host fixture不是这些生产消费者，不判query-context闭合 |
| configuration / NULL与非字符串copy重载 | 当前typed setter遇stringConverter返回缺值时明确拒绝；原允许的NULL typed值、null settings、任意Any.toString copy重载未覆盖。普通空字符串支持；补齐时保持存在性与缺值区别，不把None转换成空串 |
| query-context / static枚举与redaction | getAllDefinedConfs的Static/Hive加载、公开定义显示及完整redactOptions尚未提供；需保留源加载/失败与显示defaultDefinition区别，未提供函数不冒称有效枚举/脱敏。metadata静态源字段已核，不等于所有typed SQL声明已迁入 |
| query-context / 诊断、声明与生产组合 | 当前missing-key以out_of_range保留SQL_CONF_NOT_FOUND文本，removed以invalid_argument保留键/版本/说明；原structured异常资源/SQLState、测试用RemovedConfig非法版本构造及全声明/便捷getter仍待补。先接必要真实消费者，不能用这些细节拖住其它基础模块，也不能从最终目标删除 |

SQLConf.get现已有真实获取分支，但缺非Task宿主时明确拒绝，没有返回fallback的占位宿主；未组装不完整默认链；QueryExecution.to_rdd已按[原配置包装合同](spark-plan.md#sql-execution-rdd)接入，完整preparations继续拒绝。动态会话核心与SQLExecutionRDD交接完成并有范围匹配组合验证后，才能评估query-context模块闭合。


### Task 只读配置、线程作用域与获取机制

[ReadOnlySQLConf/TaskContextConfigProvider](../../modules/query/sql_configuration/include/lemo/sql/internal/read_only_sql_conf.hpp)、[实现](../../modules/query/sql_configuration/src/internal/read_only_sql_conf.cpp)、[get/scope实现](../../modules/query/sql_configuration/src/internal/sql_conf_scope.cpp)保留固定SQLConf.scala:146–241和ReadOnlySQLConf.scala全文的分支顺序。Task路径先检查existingConf，缺失才每次构造新的只读对象；raw settings读取构造时捕获的同一LocalProperties，typed reader实际调用原TaskContext的virtual get_local_property，均不是复制配置。set/unset/clear与clone/copy均拒绝，空集合set不产生写入；现有NULL typed写入缺口仍按原owner明确拒绝。只读对象可在TLS退出后继续保留真实Context和属性，最后释放无环。 批量set保留源settings.synchronized：with_settings_lock桥接实际settings monitor，Readonly锁同一Task LocalProperties，而非未使用的base map；LocalProperties用可重入monitor支持converter在锁内读取属性，校验仍先于只读拒绝，空批量仍可返回。

必要C++生命周期适配：TaskContext增加enable_shared_from_this，复用现有Task::context的shared_ptr持有方式；TaskContextConfigProvider强持Context，对应原JVM闭包引用。只有需要构造只读对象而当前Context未被shared_ptr拥有时才拒绝，不借裸指针或复制属性冒充安全；既有栈上TaskContext本身仍可使用，已有existingConf的路径不要求额外持有Context。此限定入口不是Task.run/序列化/恢复已接通的证据。

非Task路径保留先探测scheduler事件线程、再existingConf、最后testing/会话getter的源顺序。SQLConfRuntime只观察真实宿主的事件线程身份/进程testing，不产生调度事实；未绑定时明确拒绝该非Task获取路径。线程fallback独立惰性创建；with_existing_conf通过RAII恢复嵌套/NULL/异常状态。会话getter可替换，每次获取调用最新getter，getter及其捕获对象释放均在发布锁外，避免C++析构/重入死锁。真实PG活动session、停服状态及scheduler探测尚未提供，不以手工bool fixture冒充生产接线。

[SQLConfHelper](../../modules/query/catalyst/include/lemo/catalyst/sql_conf_helper.hpp)保留可override的conf访问器；with_sql_conf自身按源直接SQLConf.get，不使用override后的conf。先收集所有显式旧值，再按原序设置，设置失败不运行finally；body正常/异常都恢复旧存在性与值，重复键也按原序恢复。恢复失败只执行一次并替换body失败，不能用抛错析构引起C++terminate。static修改保留AnalysisException条件_LEGACY_ERROR_TEMP_3050及k参数，源错误资源没有SQLState；完整ReadOnly/scheduler结构化错误资源仍待补。void与值/移动返回已支持，C++引用返回在编译期明确拒绝；NULL显式值的恢复仍明确拒绝，归原NULL配置待办。

原固定TaskContext.scala:38/307、TaskContextImpl.scala:291/306、Task.scala:105及现有Task::context持有链已核；未改变其监听器、取消或metrics权威。`lemo_sql_configuration → lemo_rdd → lemo_configuration`及`lemo_catalyst → lemo_sql_configuration`为本批有向边，SQL/RDD仍禁止反向依赖Catalyst/执行引擎，模块检查覆盖该边界。

收尾自审修正Readonly批量set错锁base settings的差异，新增有界并发写入/校验回调的实际Task属性monitor断言，thread_context仅作线程框架回归；直接属性/clone消费者另选spark_context_properties补验。测试包括真实Context/provider实时读取、跨TLS存活/最后释放、未拥有Context拒绝、只读各出口、两种线程配置、scope异常、scheduler/testing短路、fixture动态会话停止、getter重入/析构重入、helper重复键/设置中失败/返回所有权/finally错误覆盖。未运行真实Worker/SQLExecutionRDD/PG、并发生产会话/停服或JVM cluster suite。

SQLExecutionRDD/QueryExecution.to_rdd本批已按当前SQLConf原语完成[创建时捕获与父iterator scope](spark-plan.md#sql-execution-rdd)限定交接，详细合同/测试只归该owner。此项不闭合SQLConf API或真实Session；生产scheduler宿主接入见下方native host，也不证明配置经Task codec跨实例传播。


### SQL API 配置层次与 typed 声明

固定源 `SqlApiConf.scala:32–91`、`SqlApiConfHelper.scala:29–49`、`LegacyBehaviorPolicy.scala:20–22`全文，以及 `SQLConf.scala:185–187` 的桥安装、17项声明及对应getter已核读。采用原Api/Default/Helper/SQLConf层次，不由generic map或默认值副本替代SQLConf。永久头见[SqlApiConf](../../modules/query/sql_configuration/include/lemo/sql/internal/sql_api_conf.hpp)、[独立Helper](../../modules/query/sql_configuration/include/lemo/sql/internal/sql_api_conf_helper.hpp)、[typed模块](../../modules/query/sql_configuration/include/lemo/sql/internal/sql_conf_module.hpp)。SQL内部层是LegacyBehaviorPolicy唯一枚举owner，原Catalyst头只保留同一类型别名，ResolverGuard/CTESubstitution消费者身份不变。

- Helper单独拥有可替换getter。API.get先确保SQLConf companion初始化，再调用最新getter；SQLConf继承API角色，桥动态调用SQLConf.get，仍服从原Task/existing/session分支。初始化先安装桥、再按源顺序声明配置；加载失败永久传播，已登记前缀不重试。当前静态链接core，不实现API-only/classloader/Connect分支，也不将core加载失败伪装成独立Default成功。
- 发布锁只保护拥有的getter引用，调用及捕获对象释放在锁外。C++首次初始化替换旧getter时，保留旧引用直到模块初始化guard退出，再释放，允许析构回调重入API；失败亦在guard外释放并重抛同一错误。此为原初始化防环机制的C++生命周期适配，不新增配置权威。
- 17项typed声明沿原顺序保留key、doc、version、public/internal、converter/default/check；复用既有Builder/Entry/Reader。SQLConf默认ANSI取环境变量，仅精确`false`关闭，`FALSE`不关闭；maxToStringFields默认25且不增正数限制。独立Default的ANSI=false、max=50保留，不能冒充SQLConf默认。reserved keywords/double quotes沿源ANSI短路后读取子项；setops legacy布尔不反转。stack traces默认1且须正数、DataFrame context默认true，policy默认CORRECTED并按源枚举顺序映射。
- timestamp声明保留LTZ/NTZ可选字符串及ROOT大写资格，但返回类型为拥有的真实DuckDB LogicalType引用，当前native映射明确拒绝；不定义另一套计算类型。时区default/显式值资格均明确拒绝，未用猜测的UTC或JVM validator顶替DuckDB。配置描述存在不表示PG parser、Scala UDF、Java8外部类型或DuckDB ANSI计算行为已实现。

覆盖API/SQL先启动、并发首次初始化、后续getter替换、初始化失败同一异常传播、捕获释放重入、typed默认/转换/资格与ANSI短路、Task只读API获取、原SQLConf/scope、两个枚举消费者及模块边界。上游实际核对DefaultANSIValueSuite环境默认、PlanParserSuite setops、ExpressionParserSuite指数/保留字、DataTypeParserSuite两类timestamp、QueryContextSuite trace/context，以及原SQLConfGetter/ExecutorSide suites；未运行JVM suites。这些上游用例涉及真实SQL/外部类型，本批C++只验证配置合同，不能视作对应SQL行为通过。未找到API/Helper专属suite，不虚构上游初始化并发断言。

| 原owner后续项 | 影响及完成条件 |
|---|---|
| query-context / native timestamp与时区 | timestamp_type与session_local_time_zone目前明确抛UnsupportedSQLConfPath；接真实DuckDB类型、会话默认及validator，并验证LTZ/NTZ与时区转换/错误身份后退出。无SDK依赖的配置层只保留opaque真实类型引用 |
| configuration / Unicode ROOT大小写资格 | 当前只处理ASCII，非ASCII明确拒绝；后补等价ROOT规范化与对应转换测试，不静默使用locale或逐byte近似 |
| query-context / 宿主与全声明 | 真实PG活动会话/停服fallback、scheduler事件线程观察、API→原生语义同步及剩余SQL typed声明仍未接；完成真实消费者与范围匹配组合后才评估模块闭合。API-only/Connect布局不属于当前静态core支持，不冒称已移植该加载分支 |


### SessionState / Builder 装配的依赖核对

固定`SessionState.scala`（204行）、`BaseSessionStateBuilder.scala`（483行）及`SessionStateSuite.scala`（242行）全文已读。SessionState持有会话专属配置、函数/表函数注册、目录/parser、analyzer/optimizer/planner、listener、columnar/AQE/normalization规则、资源/artifact等协作者；catalog/analyzer/optimizer/resourceLoader/streaming/artifact按源惰性构造，不能用QueryExecution测试facade宣称已迁该容器。Builder配置在无父时合并shared conf→新增SparkConf非static→初始session options，有父时clone并按legacy配置决定是否覆盖；各注册表/experimental/listener/目录状态克隆分工不同，不用一个map浅拷贝替代。

必要依赖核对中的独立[SparkOptimizer/ExperimentalMethods](catalyst-rules.md#spark-optimizer)原结构、扩展消费者及限定批次已有，通用默认扫描/core批次仍明确拒绝，限定 native read 默认批次已由 [原优化器合同](catalyst-rules.md#native-read-optimizer)承接；Builder原137–138、301起optimizer、357起planner的协作者依赖保留，不将Catalyst Optimizer直接充当SparkOptimizer。当前尚无正式SessionState/Builder、SharedState及真实PG活动session宿主；QueryExecutionSession是现有typed适配面，不是它们的完成证明。后续按原结构补SharedState/注册表/扩展/资源及cache/listener生命周期协作者，再装配长期SessionState；Streaming/JVM专属职责逐项排除或适配，不能在批处理必要组合处放空对象。该核查不改变PG负责parser、DuckDB负责计算的职责，不新增替代会话或临时计划模型。


### RuleExecutor配置族

[SQLConfModule](../../modules/query/sql_configuration/include/lemo/sql/internal/sql_conf_module.hpp)在上述17项SQL API声明之外，已补5条原RuleExecutor typed声明；[配置工厂、初始化捕获、懒读取和验证边界](catalyst-rules.md#rule-executor-sql-conf)统一归规则owner。SQL内部层只提供配置和原宿主事实，不依赖Catalyst执行器；现有lemo_catalyst单向消费lemo_sql_configuration。正式PG/Session与默认Analyzer/Optimizer安装仍缺，不能把配置族已有等同query-context模块闭合。

Analyzer/Optimizer迭代配置的前置声明已按固定SQLConf.scala:243–248、339–344补入SQLConfModule：两个int项默认100，保留internal/version及源未附正数check的合同。typed注册、公开getter与Rule/Analyzer/Optimizer共享conf访问已经本批十三项集中验证通过；后继fixedPoint实现已移除maximum_iterations副本并改为当前conf读取，已由本批37项相关检查核验（36通过，1项为原PushFoldable语义失败），完整默认链仍缺。后续需与每次execute配置供给一起接入并集中验证，不以声明存在视为消费者接通。

迭代配置的接线时机已核明：固定Analyzer.scala:348–352和Optimizer.scala:71–74的fixedPoint均在组装批次时读取当前conf，Optimizer.scala:482起每次batches还读取排除配置。不能仅在Analyzer/Optimizer构造时把两个getter拷入现有maximum_iterations就宣称完成：同一会话分析器跨查询会观察后续配置变化。后续公共接缝须保留每次execute/批次构造的查询配置作用域，并同时供给RuleExecutor设置；尚未装配的默认规则组继续明确拒绝。typed getter可独立补齐，动态fixedPoint消费者及相关验证现已补入；完整默认配置/会话装配仍未完成。

Optimizer排除配置已按固定SQLConf.scala:330–337/5760增加public optional string声明与直接getter；原CSV解释仍由Optimizer拥有，每次batches读取当前作用域配置，不在SQLConf中解析或缓存。真实消费者与本批验证见[规则owner](catalyst-rules.md#optimizer-framework)，不代表正式会话安装完成。

SortExec 定义补齐所需的 internal boolean `spark.sql.sort.enableRadixSort` 已按固定 SQLConf.scala:676–683/6114 注册（2.0.0、默认 true）并提供 enable_radix_sort getter；构造期捕获与 lazy 指标的合同见 [SortExec](spark-plan.md#sort-codegen-definition)。这不表示 native 排序算法开关已接入。

SQLConfModule 已增加[原 CBO 六项 typed 声明及默认工厂消费者](catalyst-rules.md#cost-based-join-reorder)。默认 off 与原配置校验保持，数值转换沿[ConfigBuilder double 合同](rdd-core.md#config-builder)的唯一入口；查询工厂冻结统计/DP 选项并拒绝漂移，不新增 SQLConf 权威或全局动态 provider。本增量已由CBO集中记录的SQLConf/默认Optimizer检查验证，隔离独立复审无剩余可操作问题；其余声明、完整目录统计及正式会话配置范围继续保留。

### 可拥有的 SQLConf scope 与真实 native host

`SQLConf::ExistingScope`公开原同一TLS机制为不可复制/移动的RAII类型，保存/异常恢复原配置，null临时清除语义保持；构造/析构必须同线程，跨线程销毁fail-fast。没有新配置栈或Session getter。生产`install_native_planning_sql_conf_runtime`由entry组合required SystemProvider、现有SparkEnvUtils的实际testing观察及TaskSchedulerImpl唯一控制线程只读TLS观察；main在路由前显式以EnvProvider exact key提供真实进程属性。缺source/读取异常透传，不用恒false runtime。嵌入消费者也须在SQLConf首次加载前显式安装。

该前置包不创建active/default Session、namespace、identity cache或另一scheduler。`QueryExecutionSession.activate`的真实Session组合、PG会话配置来源与完整目录依赖仍待接；运行验证以[迁移路线图](../development/roadmap.md#spark-trunk-priority)具名报告为准。

### NativeReadSession 的真实角色组合

[NativeReadSession](../../modules/query/integration/include/lemo/cli/native_read_session.hpp)是入口层的限定 batch 组合，复用原 QueryExecutionSession、Analyzer、SparkOptimizer、七策略 SparkPlanner、安全准备和真实 Native RDD backend。不是完整 SessionState/Builder/SharedState 已迁完的声明。create 强制真实 native Connection、CatalogManager、HintErrorHandler、SQLConf、ExperimentalMethods、规划服务（真实Context/compile session）和 typed diagnostic owner；不安装默认 namespace、builtin registry、is_view=false、SQLConf runtime/getter 或 application Context。缺失角色拒绝，View lookup 显式不支持。

源依据为前述固定 SessionState.executePlan、BaseSessionStateBuilder 的实际协作者，SparkSession.withActive 的 try/finally 恢复及 CacheManager.scala:357 起的 transformDown/cache miss。activate 使用原 ThreadContext/DynamicVariable 活动绑定及 SQLConf::ExistingScope；强持 Session，嵌套/异常恢复，要求真正入口提前 bootstrap 当前线程，foreign thread 不自动注册。execute_plan 返回原 QueryExecution，不覆盖各阶段。

CachePolicy 必须显式选择 DisabledRegistration：此 Session 不提供注册入口，严格 read proof 排除 cache/subquery producer，因此逐片缓存查找均 miss，保留原 normalized 对象。固定源没有显式 empty-registry 快路径；这里是限定无注册/无递归 producer 域的适配，不宣称完整 CacheManager 或中间结果复用。batch checker 真正检查 streaming 标记并执行限定 read proof；尚无永久 WatermarkDeduplicate 类，不按名称模拟。normalization 可为源合法的空注册列表，非 identity rule；diagnostics 委托实际 owner 时重新激活出错查询的真实 Session 与 SQLConf，正常返回或回调抛出均恢复外层作用域，原异常不被吞掉。该作用域沿固定 SQLExecution.scala 的 withNewExecutionIdOnError→withNewExecutionId0→sparkSession.withActive；没有据此补造 execution ID 或声称完整 SQLExecution/listener 生命周期。新增真实 QueryExecution 非 Boolean Filter 分析失败、重复 assert 通知及诊断回调异常恢复断言，集中r2中native_read_session通过；不认证完整SQLExecution事件生命周期。

覆盖，执行三分片、重复文件/列及 NULL，并验证嵌套 scope、异常恢复、强 owner、foreign-thread拒绝、cache policy/domain与诊断转交。Context/catalog metadata仍有显式夹具；生产 PG 调用、application Context/request bootstrap、真实目录与诊断供给、RDD→EP/Worker、取消恢复和AQE未验证。

### 应用级固定 native read 规划入口

[NativeReadPlanningApplication](../../modules/query/integration/include/lemo/cli/native_read_planning.hpp)每应用共享实际 NativePlanningRuntime/NativeSparkContext，request与Task编译各取该同一runtime的独立Connection。内部只实现真实NativeRDDPlanningServices，不携Worker executor/lease回调。显式compile消费PG已绑定NativeQuery，构造永久LP、强制read proof，再经NativeReadSession/原QueryExecution/RDD→EP；没有旧全局planner的异常回退。编译identity沿原唯一atomic allocator的窄公开声明，非新counter。

结果存储布局的字段身份、名称与类型来自调用方；nullable 必须容纳最终 SQLExecutionRDD 的实际物理输出，不能把绑定时的非空声明当作执行证明。`compile` 在进入 RDD→EP 前按实际输出合并 nullable，非空证明仍成立时保留原值；底层 RDD 布局校验继续拒绝类型、宽度或非法非空证明。带 Parquet 字段 ID 映射的读取仍保留 `NativeQueryTable::columns` 的保守可空策略，表约束与实际 Writer 校验不变。`native_mapped_required_read` 检查普通非空来源、映射来源的 IS NULL 谓词与所请求存储布局，以及错误类型拒绝；真实 SQL 读回由 Spark INSERT 场景承接。

源码核对为固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DataSourceV2Relation.create](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Relation.scala)、V2ScanRelationPushDown/PushDownUtils、ParquetFileFormat，以及 [DataSourceV2Suite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/connector/DataSourceV2Suite.scala) 的 simple/advanced 投影过滤和 ParquetSchemaSuite 的 required/optional Schema 转换断言。采用 provider→关系属性→实际 scan 输出的来源约束；Spark 不存在本项目额外的 NativeQuery 存储布局接口，因此 nullable 合并是 Lemo 的边界适配，并非迁移新的 Spark 算法。取消、失败与清理继续沿原编译作用域，不新增执行、提交或恢复阶段；未运行上游测试。

request未绑定时仅在调用范围内bind_root，已有ThreadContext/属性/SQLConf不重建；应用只用实际传入query SQLConf。取消检查包围绑定/规划/EP，Cancelled不改写；已知能力拒绝映射0A000，AnalysisException保原sqlstate，未知引擎/内部异常不混为能力失败。原调用方仍附MetadataReadScope/ExecutionLifecycle，应用不创建/完成read pin。

BoundCatalog是明确受限角色：元信息/namespace/View/function lookup全部拒绝，默认registry仍缺失；只因strict永久bound-read域排除这些producer才可使用，不提供假database/空builtin成功。诊断真正写现日志并用QueryExecution真实ID，不伪造coordinator query ID；CallSite真正capture native stack/dladdr，有地址无symbol也保留实际来源，不承诺SQL/JVM栈格式。系统设施不可用时明确拒绝。

覆盖foreign std::thread与已有binding恢复、取消、0A000、分片仅在toRDD消费及公共/存储metadata。测试刻意给不可读取文件名而只编译，证明规划不读数据，不把它写成PG/Worker数据验收；真实Worker数据证据归[RDD→EP合同](spark-plan.md#真实-sqlexecutionrdd--ep)。cluster SELECT resolver已在后续显式spark模式接入；真实PG验证状态见下段。完整SessionState/Builder、必要其它算子/零域及AQE仍缺。

Coordinator 将读 SELECT resolver 接到上述应用。生产环境统一使用 Spark 规划，写入输入的现行合同见[受管内表](../design/managed-tables.md#与前端计算的交接)。query SQLConf由coordinator实际创建并显式配置限定七排除，partitions沿原1..4096预算；source分片复用原fixed/parquet/packing，runtime文件排除优化无consumer时不请求selector，保守读完整已固定域且保留逻辑Filter。原parquet_read_schema/read pin不清空、不新建，成功附原lifecycle、异常原finish(false)。source_layout callback尚无消费者，显式拒绝；不据路径scheme一律拒绝已准入存储。

它从真实PG wire进入新应用/原阶段/真实RDD/EP/网络Coordinator与Worker并回PG；四条分别11/3/9/0行，涵盖三源分片、重复文件、NULL、投影ordinal/quoted labels、非constant NULL组合零结果。Explain逐条证明真实SQLExecutionRDD和3 Task；跨整数宽度比较、Join/Agg均0A000，拒绝后再次读成功。当前实证是共享本地Parquet限定域，不升级Iceberg pin恢复、Shuffle、完整Session或AQE。

本场景显式使用既有 `LEMO_PG_RPC_TIMEOUT_MS=5000` runtime预算（保留用户override、suite总超时与数据强度）；产品默认500ms不变。原500ms下首次失败及同条件RPC trace保留：同Explain client约507ms/status4、server约690ms/status0，证实同步规划超过deadline；不是死锁或500ms性能已修复。5秒配置的中间检查前三条成功，第四条被现同型比较资格拒绝；最终零行场景改用受支持NULL条件，并把原跨宽度比较保为0A000负例，没有补类型/UDF策略或隐藏失败。

NativeReadSession现为真实Inner SHJ装配强持同Connection的hash资格服务：actual deterministic AttributeReference、现scalar/annotations域、真实比较绑定及原零行grouping Hash检查；未知错误不吞成false，default literal/orderable尚未安装且仅实际消费分支拒绝，不填假provider。cluster的显式Spark Context已启原声明host（push=false/NoExternalDriverRegistration/optional cleaner空），不接管Worker IO。限定SHUFFLE_HASH永久Hint、双输入RDD/EP及当前证据归[SparkPlan owner](spark-plan.md#真实-inner-shuffledhashjoin-与多输入-task)；它不改变上述PG窄读历史报告的范围，也不证明无hint PG、BHJ/SMJ、完整Session或AQE。

本次Session hash装配与Context声明host变化后的生产PG read补验通过，保原共享本地Parquet、四查询/三Task及拒绝后可继续读合同；5s RPC配置与默认500ms历史限制不变。没有用该窄读测试替代上述双Worker Hint SHJ检查，也不因此升级完整Session。


NativeReadSession的原Aggregation现在有实际强Connection的factory与按真实native grouping/hash资格运行的normalize_key：uniform普通Partial/Final构造受检HashAggregateExec，保原七策略/AggUtils/默认阶段。真正状态身份与Task/EP证明见[聚合owner](spark-plan.md#普通两阶段聚合的-rddep-交接)；缺失能力仍明确拒绝，未使用无条件identity/provider，未增加Session阶段override。这项限定C++LP/Worker证据不代表PG Aggregate adapter或完整SessionState已接。


### PG COUNT 到原两阶段聚合的交接

[永久LP适配器](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)消费 PG 已绑定的 COUNT 描述，构造真实 Aggregate/AggregateExpression/native 函数定义，再交同一 NativeReadSession 默认阶段。1-based 聚合槽按实际作用域与类型取原属性，重复调用和公开别名不按名称合并；未分组源属性不能逃逸到结果。原有运行证据覆盖单固定输入、全局或一个实际 INTEGER/BIGINT 分组属性及已支持 WHERE；下述输入组合、分组元组及 HAVING 新增源码没有复用为运行验收。

函数来源仍由[原PG Aggref适配](../../modules/frontend/postgres/src/pg/plan_adapter.c)核实际 aggfnoid、pg_catalog namespace、ordinary kind/split/level 与 ACL/cache 依赖；NativeQuery 携 canonical 指令，不携可独立复核的 OID。当前参数、DISTINCT/FILTER 及原生聚合资格见下文和 [RewriteDistinctAggregates 消费者](catalyst-rules.md#rewrite-distinct-aggregates)，不再沿用历史的 COUNT(column)-only 拒绝域。全局 COUNTSTAR-only 继续沿[零列行域](rdd-core.md#native-zero-column-row-domain)交接，未使用的聚合描述不被人为公开引用来阻止 ColumnPruning。

<a id="bound-count-input-output-scope"></a>
#### 已绑定 Aggregate 的输入与输出作用域（源码已写入，未运行）

Aggregate 的 child 沿 PG 已绑定的 source occurrence/column ID 构造的 Join/Filter 或 OneRowRelation。grouping 从 child 当前 output 取实际属性，保持 ExprId、类型和外连接 NULL 扩展；有序 tuple 及重复 grouping 不删。聚合沿原生 binder 接收已准入 builtin 的参数元组、DISTINCT 和 Boolean FILTER，所需 Cast 交给 native compiler，不新建 PG resolver。类型与 native 结果域不符仍拒绝；未承认任意 UDF、复杂参数家族或 public integer SUM 转换，完整资格/剩余域由[规则消费者 owner](catalyst-rules.md#rewrite-distinct-aggregates)维护。

HAVING 在 Aggregate 后生成 Filter，只可见 Aggregate.output；marker 定位原 occurrence，隐藏聚合引用也实际消费。公开投影沿同一作用域生成 Alias。未分组列、越界槽、类型不符、非 Boolean FILTER/HAVING 和未消费任何已声明聚合槽仍拒绝；grouping sets 的既有专用限制未放开。 仅 ORDER BY 消费聚合槽、无函数分组与可选切片沿[终端作用域包](planning-kernel.md#bound-terminal-output-scope)处理。

Analyzer/Optimizer 逐个认证实际 native 定义、参数和 FILTER 作用域；不再按普通 COUNT 或固定输出排列决定整个聚合族资格。无函数的 grouping-only/全局常量结果由原 AggUtils 和零列行域消费，不能把全局空输入的一行结果改成空关系。

实际下游为 build_catalyst_query→NativeReadPlanningApplication.compile→原 QueryExecution.analyzed/optimized_plan→SparkStrategies.Aggregation/AggUtils→原物理准备→NativeAggregatePlanningRDD/phase binding→compile_native_aggregate_phase。现有 AggUtils 对整个 grouping 序列和普通 child 产生 Partial/Final；native hash 资格逐键处理，Final 仍核完整 tuple 顺序、buffer occurrence、真实 Partial producer 和 Shuffle domain，没有新增协议、Stage 或状态权威。这里说明源码调用关系，不宣称该新组合已执行。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AggUtils/SparkStrategies、RewriteDistinctAggregates 及 Count 的核读与计算差异见上述规则 owner。相关 [入口测试](../../modules/query/native_planning/tests/catalyst_query_test.cpp)更新了 literal/FILTER/DISTINCT、多键及 Join 输入的历史准入拒绝断言；保留非法绑定与类型/槽位检查。**本轮未编译、未运行测试；真实 PG、多 Worker 及故障/恢复仍需对应运行证据，不能由静态接线认证。**

以下仍是原单输入基线的历史证据，不证明新增组合：

每条Explain证实实际2Stage、3map及global1/grouped3reducers；空global为一行两个0，空grouped无行。该基线的跨宽度比较、无hint Join及global COUNTSTAR/COUNT(1)/SUM拒绝后原窄读仍可继续。不据此升级完整Aggregate/SessionState；68d87cf8固定快照独立静态审查未发现可操作问题（未自行运行测试）。

底层真实Project(empty)未用COUNT(v)伪引用替代；原COUNT(1)/SUM、跨宽度比较及无hint Join的0A000与拒绝后恢复保持。逐查询证据及正式夹具清理保留；5s RPC配置与默认500ms已知限制不变。e56c5471固定快照独立静态审查未发现可操作问题（未自行运行测试），未将borrowedroot proof扩展为持久认证。


<a id="pg-terminal-到现有-topkcollectlimit-执行链"></a>
### PG terminal 到现有 TopK/CollectLimit 执行链

当前永久LP adapter已接单固定源正LIMIT/OFFSET及直接投影属性排序，身份映射、构造次序、固定Spark依据和拒绝域统一见[terminal owner](planning-kernel.md#native-pg-terminal-clauses)。这是现有PG NativeQuery描述进入原NativeReadPlanningApplication/Session/QueryExecution的兼容适配；不新增前端、协议、Stage、Attempt或结果权威，生产入口统一使用 Spark 规划。TopK/CollectLimit的限定RDD/EP执行证据按各自owner保留，本次PG运行只补以下正式交接，不升级这些owner的未覆盖域。

[正式spark-read夹具](../../scripts/pg_spark_read.py)增加三条有序切片及一条无序Collect切片，本次产品构建、五项C++/工程聚焦及正式PG spark-read均通过，**d2bd3990完整6文件独立固定快照审查未发现可操作问题**。新增查询覆盖多键方向/NULL顺序、输出重排与刻意交错的公开标签、同值重复公开user_id标签、NULL过滤及LIMIT/OFFSET；有序结果与独立DuckDB完整序列比较，无序只断言合法数量和输入子袋，不把oracle任意行序当合同。逐条核PG RowDescription标签/顺序、native/fallback-disabled及实际规划3map+1Final域；隐藏键/复杂键/WITH TIES实际均0A000，全部拒绝后有序读再次通过。复用原输入/双Worker/资源和RPC预算，不新增trace或把EXPLAIN等同selected Attempt证据。取消/故障/恢复、物理多机及AQE仍无本次实证。

正式PG新增terminal case1/2/3的有序结果分别4/5/2行，完整序列与独立DuckDB oracle相同；case2的公开标签按user_id/amount/user_id原序交付，源列身份没有被刻意交错的显示名或重复标签改写。case4无序结果4行，只核合法输入子袋和计数；四条EXPLAIN均为native/Spark SQLExecutionRDD/fallback-disabled、2Stage/3map+1Final。这里EXPLAIN只证明本次编译的任务域，没有新增selected Attempt trace；[TopK下层网络](rdd-core.md#native-take-ordered-rdd)的selected证明不混称为PG trace。成功PG frontend的data/modules沿原夹具自动清理；关闭进程及核runner锁/lsof后，另回收本批11个可重建Parquet输入及临时口令文件共53,248B，见清理记录，原验收/日志/配置保留；本地双Worker不代表物理多机，也不等于默认生产规划入口切换。原5s测试RPC预算和默认500ms已知限制保持。

d2bd3990相对a3cc4ab7的完整6文件由未参与本批实现的agent在独立源码worktree审查，实际核PG身份/别名、LP次序、整数边界、原策略与拒绝域、固定Spark源码和原始报告，未发现可操作问题；未自行运行测试，源码隔离不等于机器隔离。真实PG阈值fallback专项、取消/恢复、AQE及其它类型/复杂表达式仍未验证；该批文档检查仅证明其静态范围。


<a id="native-read-union"></a>
### NativeReadSession 的 ordinary Union 限定资格

当前 Analyzer read proof、Optimizer 前后 proof 与 QueryExecution native-RDD proof 已接 ordinary positional batch Union，**本批产品构建及默认Session网络聚焦通过，独立复审已完成，证据与保留差异归[RDD owner](rdd-core.md#native-union-rdd)**。LP 只接受 2+ 非零业务分支，逐支 Source/Project/Filter/SubqueryAlias 结构下沉至真实 DataSourceV2Relation/ScanRelation，P/F 必须 deterministic；by-name、missing-column、streaming、宽度/精确 native 类型（含 collation）不一致明确拒绝。Union 自身声明位置输出，不把多个分支属性合成一个普通引用域；随后独立检查每个孩子。保原首侧 ExprId/name/metadata/qualifier、nullable OR，嵌套 annotations 的合并仍由原 merge_child_outputs 拥有，不增加类型/UDF 对齐策略。LP 不按统计推测 partition 域，实际 partitioner/正分区/owner 资格交 RDD backend。

默认 CheckAnalysis 的 set_operation_types_compatible 已由原 Analyzer factory 接入：只接受完整且精确一致（含 collation）的 Union 类型，调用既有 find_native_set_operation_type 并要求返回类型不变；非 Union 不借此开放。沿固定 Spark CheckAnalysis.scala:711–743/972–981 保留检查位置，类型语义仍归 DuckDB/native binder；结构/nullability 的 Spark 规则仅适配到当前精确 native 域，不扩大为全部嵌套或类型对齐。真实 Analyzer 测试增加两 ANSI 模式下普通 Union、缺能力拒绝及独立 callback 的连接所有权；真实默认Analyzer及网络聚焦补验已通过，实际报告见RDD owner。

QueryExecution 沿 actual UnionExec 的真实 deterministic P/F→BatchScan 树独立重证身份/布局，再进入原默认 Planner/准备/SQLExecutionRDD→EP；不装新阶段 override 或旧全查询 compiler fallback。限定 actual 根 Union 与 producer 局部物理值、分支 occurrence、direct compute/columnar 差异和测试设计统一归[RDD owner](rdd-core.md#native-union-rdd)。6 场景+重放/7 执行/25 selected 已由新网络夹具实际通过；首轮CheckAnalysis缺装配失败及修订证据见RDD owner；不扩大既有 PG 验收范围。PG多block/UNION ingress、其它父族及非P/F上方消费者、零partition、非确定P/F、完整Session/取消恢复/AQE仍未开放。后继[上方确定性P/F](rdd-core.md#native-union-consumers)已接入且限定运行通过：Before保原透明SubqueryAlias，真实FinishAnalysis后及PP只核实际P/F→Union链；其新组合的source/运行/审查状态归该owner，原根Union的7执行/25selected不认证该组合。


<a id="native-read-coalesce"></a>
### NativeReadSession 的 narrow Coalesce 资格

正数 Repartition(shuffle=false) 的限定 read proof 与实际 CoalesceExec→RDD 交接已接入正式源码，**产品构建及限定默认Session网络已通过，独立复审完成**。沿原 Analyzer/Optimizer 前后 proof 和 QueryExecution 的 actual PP proof 接入根 Source/Project/Filter/SubqueryAlias 来源，P/F 必须 deterministic；真实 partition domain、无 locality、同 query/services/context 和 actual dependency/layout 资格归 RDD backend，不用 LP 统计推造实际分区数。原 BasicOperators 已选择 CoalesceExec，不装新 planner 或阶段 override，也不因此开放 shuffle=true 的其它重分区族。

实际分组、请求数与输出域分义、完整 source domain 验证后复用 slices、actual owner/native proof、direct compute 差异及待办统一归[RDD owner](rdd-core.md#native-coalesced-rdd)。根Coalesce默认Session→Worker已通过7场景+重放/8执行/15selected，实际报告见RDD owner，不扩大已有PG spark-read验收范围；上方确定性P/F沿[封闭消费者资格](rdd-core.md#native-coalesced-consumers)支持“根至Coalesce仅经过deterministic P/F”，独立重证actual物理树、输入引用和输出身份，不开放其它上方算子或父族。当前实现与验证证据统一归该RDD owner；保持上方Filter/多层Project时仅关闭具名可选优化，必要proof和preparations不关闭。PG ingress、其它父族、零partition、locality、非确定表达式、完整Session/取消恢复/AQE仍未闭合。

<a id="native-read-aqe-policy"></a>
### NativeReadSession 到首个 AQE read-policy

NativeRDD lowering沿SQLExecutionRDD捕获的真实SQLConf scope读取typed adaptive/coalesce/final-stage及size/parallelism策略，在编译期冻结为query-local纯值权限；不在SessionOptions另造配置副本，也未启用新的AdaptiveSparkPlanExec默认preparation。actual ShuffleOrigin/ExchangeId和完整read-domain资格、计划proof绑定、原Coordinator安装及当前实现/验证状态统一归[AQE owner](spark-aqe.md#native-rdd-read-coalesce)。现只针对终端普通Hash Final已资格域，未知/混合/显式分区数及未支持策略保持静态或明确拒绝，不等于完整Session/QueryStage/LP重规划已接。

<a id="native-read-window"></a>
### NativeReadSession 的 global Window 首域

[global Window实际RDD/Task合同](rdd-core.md#native-window-rdd)已接入，限定默认Session网络通过且修订复审完成：typed native-bound排名LP经过原默认Analyzer的Frame/Order解析，再由完整Optimizer/PP/actual backend重证；同一Analyzer前后read verifier不建probe或代跑规则，native provider由当前private Definition认证。入口只接受首global排名/正fixed-source P/F、必要Single Shuffle与Sort域；非绑定函数、伪provider、非canonical frame、WindowGroupLimit及其它父组合拒绝，后继typed [Hash Window](rdd-core.md#native-hash-window-rdd)兼容实现已接入且限定默认Session网络/独立复审完成；后继typed上方确定性P/F已接入且限定默认Session网络/修订复审完成，actual路径与完整common/final输出资格按[消费者owner](rdd-core.md#native-window-consumers)承接。未新增Session配置或未解析函数名registry，当前native BIGINT语义及全部运行/失败证据统一归RDD owner；不扩PG ingress验收。

后继[PG global ranking ingress](planning-kernel.md#native-pg-ranking-window)已接入且产品构建/限定真实PG运行及独立修订复审完成：沿现owned描述构造完整typed Window与最终Project，原PG权限/namespace/Portal不变；typed Session与真实PG证据分别保留在对应owner，不扩完整Window或默认切换。

后继[PG direct PARTITION BY入口](planning-kernel.md#native-pg-hash-ranking-window)兼容增量已接入且限定C++/真实PG运行及独立源码审查完成：沿现owned tuple→actual Window→同一原默认阶段及Hash RDD，不改Session配置/服务权威；typed Hash 34/172与本批真实PG 32正例/23拒绝分别认证，全部报告与剩余范围归入口owner。

固定Scan限定统计桥在d0fe6b14经集中记录验证：ScanRelation与真实fixed Scan/CBO测试通过，独立审查未发现可操作问题。此前“未验证”描述为该包交付时状态；当前bytes/列统计和默认生产CBO整体闭合限制保持。

跨 owner 夹具采用 native 调用方协调两个真实 Host 的重叠作用域，不在活跃规划 frame 内同步 invoke 另一 owner；保留 37 个原 check、上下文恢复及并发创建场景。 仅关闭对应原失败触发，未新增独立审查。

<a id="table-function-registry"></a>
## TableFunctionRegistry 与会话 builtin/temp 查找

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 FunctionRegistry.scala:1042–1066 三类注册表已翻译到 `analysis/table_function_registry.hpp`：TableFunctionRegistry 以 LogicalPlan::Ptr 为构造结果，SimpleTableFunctionRegistry 复用已有 SimpleFunctionRegistryBase 的完整注册/覆盖/警告/查元数据/构造/列举/删除/清空流程，EmptyTableFunctionRegistry 复用源拒绝合同。它不是一个返回空函数表的生产后备；Empty 的操作明确失败，clone 返回同一 owner 的实例。

Simple clone 新建独立 entry map，以 internal_register_function 复制原 key/info/builder，保相同元数据和构造器身份，后续注册/删除/清空各自独立。Builder 的返回值是永久 LP，不是行、Task 或第二套 Analyzer。注册表字段、info、builder 与 traced closure 沿原 Member/Trace/owner 合同，源 synchronized 由已有串行 planning owner 承担，不引入跨线程活动图或全局静态 GC 对象。名字归一化复用固定源共同实现，不另外建立 scalar/table 两套名字策略；现有非 ASCII ROOT 拒绝范围保留。

SessionCatalog 保现有 scalar 两个引用，并增加 session/builtin table registry 两个真实引用；prepare_base 的新增参数可选，原调用方保原行为。FunctionResolution 的单段 table-name 路由已存在，现可调用真实会话实现。Scalar/table 的 resolve 共同调用源 resolveBuiltinOrTempFunctionInternal：先以 session registry.function_exists 检查，未注册返回无结果，已注册才进入 lookupTempFuncWithViewContext 并构造。元数据 lookup 不执行 builder。builtin registry 只作 builtin 身份判定，真正的 info/LP 始终取 session registry，不擅自绕过会话覆盖去 builtin 构造。

共享视图上下文 helper 保原语义：builtin 名直接查；解析 view 时仅可查 referred_temp_function_names 中已保存的原始名字；普通上下文只在查找/构造返回实际结果后记录原始临时函数名字。Scalar/table 继续共享源 AnalysisContext 的 temp 名字集合，不建立另一份状态权威。Builder 抛错沿原异常链传播，不删除条目、不把失败变成未找到。

缺少 session 或 builtin table registry 仍明确报能力未配置；没有构造默认空 builtin、假条目或静默旧全局链。当前 native SessionCatalog 工厂未填充这两个 provider，源 TableFunctionRegistry 伴生对象中的 builtin/函数集合与 generator/named-argument 工厂亦未由本批迁移。它们保持现有注册/原生绑定待办；不以三类核心注册表存在宣称整个 FunctionRegistry.scala 或 TVF SQL 已可运行。ResolveFunctions 的 TVF/命令/Generator/多态分支及 TABLE Lateral 规则已按[整组源码包](catalyst-rules.md#resolve-functions-tvf-routing)接续；持久表函数加载核心和 UDTF Task 仍未实现。

来源实读[固定 FunctionRegistry.scala](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/FunctionRegistry.scala):184–300、1042–1163，以及固定 SessionCatalog.scala:1838–1926 的 metadata/resolve/view helper；C++ 复用现有共同基座，原两项 throw-only table 入口已由真实流程替换。测试源码实读 LookupFunctionsSuite:32–109 的未定义函数与 registry metadata/持久 exists 调用次数区分；检索 SessionCatalogSuite 未见本次 table helper 的直接案例，不把无匹配当成上游没有覆盖。没有运行上游或本项目测试。本批按用户要求未编译、测试、新增 tests 或独立 review；GC/clone 隔离、实际会话注入、视图回放、完整TVF与PG/多Worker证据均未取得。


<a id="sql-function-catalog"></a>
## SQL 函数目录元数据与 companion

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `catalog/interface.scala:123–128`、`functionResources.scala`、`UserDefinedFunction.scala`、`SQLFunction.scala` 已按完整元数据流程接续。CatalogFunction 现为含 FunctionIdentifier/className/resources 的具体不可变目录值，isUserDefinedFunction 保源 SQLFunction 精确 class 标记；不引入第二个 metastore 或 SQL 执行器。

FunctionResourceType 保 jar/file/archive 三类及大小写解析，未知类型保原错误 condition/参数。FunctionResourceLoader 为原 typed 资源装载角色，Dummy per-owner 实例明确拒绝，不发起 Jar/文件/归档 I/O。资源 URI 使用 owned UTF-16（普通 URI 以 UTF-8 边界转换）：SQL 属性 JSON 按源每 **3997 个 UTF-16 code unit** 分块，前缀为三位递增十进制 index，索引达到 1000 时保 ROUTINE_PROPERTY_TOO_LARGE；chunk 可在代理对中间断开，重组后才转换回 UTF-8，不按 UTF-8 字节截断，也不逐块解码损失字符。

SQLFunction 两个属性集合及 companion 已写入：源声明字段→sqlFunction.* 属性、声明属性之后 caller properties 覆盖；ExpressionInfo 路径在最后覆盖前另外合并 owner/createTime，source=sql_udf。CatalogFunction 路径只用原 sqlFunctionToProps+properties，不自行加入 metadata。目录重组只收 FileResource，保 index 稳定排序/连接，再解析属性；根据 scalar/table 分支解析返回类型、参数 schema、body/comment/boolean，并过滤 sqlFunction.*。任意本次解析异常包装 CORRUPTED_CATALOG_FUNCTION 并沿既有 PlanningFailure 捕获 cause。按固定源 fromCatalogFunction **不恢复 owner/createTime 字段**，使用构造默认 None/当前时间；不擅自更改该行为。空 scalar RETURN 与 TABLE 无 schema 保 None；目录返回类型缺失则进入损坏元数据错误。isSQLFunction 是 sqlFunction. 精确相等。catalog/namespace 和三类 referred temp names 保源键名及 JSON 数组结构。

getExpressionAndQuery 先分别调用既有前端能力，再仅在 scalar 下折叠两种源形状：query=Project(单个表达式,OneRowRelation)，或 expression=ScalarSubquery(同形状 Project)。table、多个输出、有 FROM、同时有 expression/query 均保原结果，不泛化成其他子查询。parseDefault 只委派前端。UserDefinedFunction 的三类类型解析 helper 后调用 native routine type/schema 校验，对应原 CharVarcharUtils 边界，不在规划层新增类型解释器。

**必要 native 适配：** ParserInterface 是调用期 PG 适配角色，返回当前 owner 的永久 expression/plan 及 DuckDB AnnotatedType/PlanSchema；类型/DDL 格式由调用期 RoutineTypeRenderer 提供。SQLFunction 不持有 parser、renderer、connection 或闭包，也不通过全局 callback 查询它们。新增显式 renderer 的 to_catalog_function/to_expression_info 重载执行完整源编码；既有无参数方法为兼容保留，并继续明确拒绝尚未安装 native renderer，不虚构 DataType.sql/字段 DDL。具体 PG parser/类型 formatter/CHAR-VARCHAR 策略仍待既有边界安装，未据声明接口放行 SQL。JSON 对象读取复用已固定 DuckDB 的 yyjson，编码使用已有字符串 escaping；键顺序按 C++ map 确定，不承诺与 JVM HashMap 的字节顺序相同。当前只接受真实 string map，不串行化规划对象或行/值。

源码实读：[固定 SQLFunction.scala](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/catalog/SQLFunction.scala)全文、UserDefinedFunction.scala 全文、functionResources.scala 全文、interface.scala 对应三字段类，以及 UserDefinedFunctionErrors.routinePropertyTooLarge/QueryCompilationErrors.resourceTypeNotSupportedError。测试源码读取固定 `execution/SQLFunctionSuite.scala:31–82` 的 scalar/body-subquery/table/default 入口，以及当前 wrappers test 的 metadata/无 adapter 拒绝断言；这些不是本包的运行证据。**没有执行编译、测试、新增测试或独立 review**。非字符串 catalog JSON 的 Jackson coercion、异常输入 Unicode/JSON 诊断等策略兼容未核完整；不把这些外围覆盖视为新权威。

剩余主干仍为 SessionCatalog 的 qualification/cache/external load/register/同步和实际目录接入、SQL 函数展开/绑定及 native Task/PG 多 Worker；本包只是其完整元数据依赖，不称持久函数装载已实现或目录往返已验证。SQL wrapper 与清理归[原 owner](catalyst-rules.md#eliminate-sql-function-node)，不增加一次执行阶段或改变 Attempt/输出恢复状态。


<a id="view-resolution"></a>
## ViewResolution 与捕获环境生命周期

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ViewResolution 完整 companion、View.effectiveSQLConf、Analyzer 配置保留方法及 ResolveRelations.resolveViews 已写入。实际调用为 UnresolvedRelation→既有 RelationResolution/metadata bridge→resolve_views(View 或 SubqueryAlias(View))→同一个 Analyzer.execute_same_context→退出视图两层环境→同一个 Analyzer.check_analysis→新 View；不新建另一个 Analyzer，也不以 resolved 标志替代 CheckAnalysis。

ViewResolution 从 CatalogTable 读取创建时 catalog/namespace、三类临时对象引用和 collation，进入原 AnalysisContext.with_analysis_context。relation_cache 与外层共享，临时函数名称 Set 独立，outer_plan 不继承；深度使用首视图读到的 maxNestedViewDepth，嵌套继续保该值，不用内层捕获配置重置上限。超过上限保 VIEW_EXCEED_MAX_NESTED_DEPTH/原 identifier/depth/origin；C++ Int 溢出在改 context 前明确失败。原 RestoreScope 与 SQLConf.ExistingScope 在返回和异常下恢复环境；CheckAnalysis **在两者恢复后立即执行**，防止 unresolved View body 回到外层后继续错误解析。具体 callback 用 PlanningClosure/Member/Trace 保原 Analyzer 身份，包含其循环引用的生命周期归现有 planning heap。

View.effectiveSQLConf 保源两路：legacy.useCurrentConfigsForView=true 且非临时 View 返回 active conf；其余创建原 native-safe SQLConf，先装 captured view.sqlConfig，再仅覆盖源七个 retained Hive/log flags 和 spark.sql.catalog.*。读取/设置均沿原 SQLConf settings 权威，无第二份 config stack。Analyzer.try_set_ansi_value 按 active assumeAnsiFalseIfNotPersisted 开关，仅在 captured 未显式存 ansi 时设置；创建版本以 4. 开头则 true，否则 false，包括未知版本。源 raw settings.put 通过窄 friend 访问保留，不改用公开 SET 校验/弃用/removed-config 路径改变错误时机。新增三个原配置注册：maxNestedViewDepth=100（正数）、useCurrentConfigsForView=false、assumeAnsiFalseIfNotPersisted=true。

CatalogTable 新增四个源读取方法：catalog/namespace 分量数量及 missing-part 错误、旧 view.default.database→spark_catalog 回退，以及 temp view/function/variable 的 JSON 数组读取/对应损坏元数据错误和 cause。特别保留源拼写 view.referredTempFunctionsNames 与 view.referredTempVariablesNames，不误用 SQLFunction 的同类键。JSON 沿原 metadata yyjson adapter，仅返回 owned 字符串向量，不保图或行/值对象。

**保留边界：** ResolveRelations 仍在遍历前拒绝预先嵌入输入树的未解析 View；本包按源消费目录解析回调新返回的 View，在其 child 进入外层 bottom-up walk 之前解析。没有将整个遍历改为 top-down，也不把普通 View child 先交外层环境。无两个 Analyzer callback 的组件规则继续明确拒绝需要 ViewResolution 的返回值。生产 SessionCatalog/temp View 构造、V1 View 目录加载、前端/native read verifier 未由该 fixed-point 包开放；single-pass Guard/Resolver/Validator 已由[后续原模块](#single-pass-view-resolver)接续。现有 query-owned ResolutionServices/名字比较与类型 provider 在 captured 配置下的匹配资格仍须补齐；**SQLConf 环境代码存在，不证明 per-view case/type 绑定已正确运行**。

实现归属：纯 View、目录 metadata getters/JSON 在 plans；View.effectiveSQLConf 虽沿源 View 静态接口，定义与 Analyzer companion helper 一起位于 analysis/view_resolution.cpp，只由 analysis 调用，不把 plans 链接到 analysis。SQLConf 本体/配置项仍归原 configuration 库；friend 只给原 Analyzer/View 配置所有者，不新增通用 raw mutation API。

来源实际读：固定 ViewResolution.scala 全文、basicLogicalOperators.scala 的 View.effectiveSQLConf；Analyzer.scala:201–225/246–294/1126–1133/1178–1180；interface.scala:483–501/553–599 及相应属性常量；SQLConf 原三个配置和 QueryCompilationErrors 深度/损坏元信息工厂。已用 Git blob SHA 对实际本地 Analyzer、catalog interface、SQLConf 缓存与固定 tree 对账；不宣称全仓源码已审。上游 SQLViewSuite:535–548 的嵌套/跨 database View，以及当前 analysis_context_test:57–80 的共享 cache/独立引用集/继承上限/恢复断言仅作源码依据，均未执行。View 节点及其 effectiveSQLConf 的最新源码核对、断言与静态审查状态见[LP owner](catalyst-logical-plan.md#view-logical-plan-definition)；节点审查不覆盖整个 ViewResolution 生命周期包，本包完整组合仍无编译/运行及独立审查闭合证据。没有 PG、多 Worker、真实目录或 per-view native 服务配置组合运行证据，父 Analyzer/SQL 模块仍移植中。


<a id="single-pass-view-resolver"></a>
## single-pass ViewResolver：递归解析与视图边界

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ViewResolver.scala 全文已翻译到 [声明](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/view_resolver.hpp)和[实现](../../modules/query/catalyst/src/analysis/resolver/view_resolver.cpp)。原 Resolver 持有唯一 ViewResolver；resolve_relation 在查 CTE/metadata、递归 resolve 外包 with_source_unresolved_relation，保嵌套来源栈和异常退出恢复。栈里的 UnresolvedRelation 是原 Member/Trace，不是 plan ID 表或目录状态权威。固定源虽然注释提到 options/descriptor 重建，实际 resolve 只复制原 desc/temp 标记并替换 child，本实现亦不发明 options 写回或更新 Catalog。

View 的解析顺序为：同 owner/heap 校验→当前环境的新 ResolverGuard→专属 ViewResolutionContext（最外读 SQLConf.maxNestedViewDepth，嵌套仅继承该上限并递增）→View.effectiveSQLConf→原 CteRegistry.with_new_scope(root=true,opaque=true)→**同一个 Resolver.lookup_metadata_and_resolve**。不新建 Resolver/NameScopeStack/ExpressionIdAssigner，不重置已经选中的 BridgedRelationMetadataProvider；provider 的 resolve 和 get 仍属于原实例。opaque/root scope 遮住外层 CTE，视图内 WITH 的定义不会 merge 到外层，退出按原 registry 恢复。Context 在校验成功后才入栈，normal/exception 下弹栈；Int 深度溢出显式拒绝。来源/深度栈是源 ViewResolver 自有状态，与 fixed-point AnalysisContext 的不同源角色分开，不串用或互相伪造。没有另造 metadata、Attempt 或恢复权威。

**保留源调用差别：** single-pass 这里调用 View.effective_sql_conf(configs,is_temp_view) 两参数版本，未像 fixed-point ViewResolution 一样传 create_version；因此 ANSI 缺省行为沿固定源，不借统一 helper 改掉两条源链差别。SQLConf scope 和 CTE/context scope 退出后才复制 View；深度错误由统一 QueryCompilationErrors.view_depth_exceeds_max_resolution_depth_error 保 identifier/最大值/原 origin，fixed-point 也改用同一原错误工厂。

Guard 新增 View child 递归与 GetViewColumnByNameAndOrdinal 源形状分支。其余尚未翻译的分派仍拒绝，Guard 返回 true 不等于 native 能执行。ViewResolver 用 ResolverGuardSettings.from_current_sql_conf 读取当前实际 SQLConf，顺序保 caseSensitive→Hive inference→inlineCTE→CTE precedence 短路，再由原 Guard 查变量及结构。对应三个原配置及 viewSchemaBindingMode 已在原 SQLConfModule 注册，值、验证和默认值沿固定源；不在 helper 保存另一份全局配置。

GetViewColumnByNameAndOrdinal 在原 ExpressionResolver 的非 NamedExpression 路径消费，沿当前 NameScope.find_attributes_by_name 取得保持顺序的候选，核对 expectedNumCandidates，再取 ordinal；使用前包的 INCOMPATIBLE_VIEW_SCHEMA_CHANGE 工厂，不套普通 UnresolvedAttribute/LCA 或重分配 ExprId。preserve_tags 与原 expression context 仍由原入口执行。ResolutionValidator 新增 validate_view：先校验 child；SchemaBinding 下比较真实 schema 与 catalog schema，**仅去掉各顶层 StructField 的 AUTO_GENERATED_ALIAS metadata**，名称、类型/嵌套注解、nullable 及其他 metadata 必须相等；检查直接 Project list 不残留视图列 marker；最后沿原 handle_operator_output 校验 AttributeReference 输出。CatalogTable.view_schema_mode 接显式 binding_enabled 边界，保 BINDING 缺省与 COMPENSATION/TYPE EVOLUTION/EVOLUTION/UNSUPPORTED 源状态；关闭开关时不读取无效持久 mode，开启时非法 mode 明确失败。plans 不反向依赖 SQLConf/analysis。

**必要 C++ 生命周期适配：** helper 沿 ProjectResolver 的显式 ownerBorrow resolve(owner,view) 入口，prepare 时只存原 CatalogManager/CteRegistry，不保存尚未发布的 Resolver 回链；调用前用真实 ViewResolver/CTE 身份拒绝 foreign owner。长期字段为 Member、owned native 标量 pair 栈和 PlanningFields，consume 构造 noexcept；两个作用域 functor 只在调用期借用，非长期 std::function 图捕获。

**尚未闭合：** 原 NameScope/名字比较和 native type 服务仍采用查询快照；captured caseSensitive=true 在 inner SQLConf 已安装、CTE/metadata 触碰前明确抛 ExplicitlyUnsupportedResolverFeature，不能以外层不敏感 comparator 静默解析。该额外 native 资格拒绝须随 captured 服务适配一起退出。生产 SessionCatalog/temp/permanent View 重建、实际目录加载、native read/PG 输入资格、Cast/函数/类型的 single-pass 专用 resolver 和真实配置组合均未由本包补齐。没有改变默认 Hybrid 开关或旧全局链退出门槛，也没有声明 View SQL/多 Worker 已可执行。

源码实际读：固定 [ViewResolver.scala](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/resolver/ViewResolver.scala) 全文；Resolver 的 helper 构造、View 分派、resolveRelation/lookupMetadataAndResolve；ResolverGuard 的 View/视图列及 checkConfValues；ExpressionResolver.resolveGetViewColumnByNameAndOrdinal；ResolutionValidator.validateView/schemaWithExplicitMetadata；interface.scala.viewSchemaMode、view.scala 的五个状态及 SQLConf 对应四项。读取固定 core ViewResolverSuite:36–125 的临时/永久、nested missing-table 与最大深度场景及其实际 Runner 组合，并读 ResolutionValidatorSuite 的 resolve/validate counterpart 约束；本地既有 Guard 短路/变量失败和 Resolver owner/opaque CTE 断言只作源码依据。Git promisor 获取 ViewResolver blob 网络失败后采用上述固定官方 raw 源码，未将网络结果当构建或产品失败。**本包没有编译、测试、修改测试或独立 review**；当前只是源码迁移及调用接入证据，全部真实运行组合仍待集中验收。

<a id="create-table-metadata-definition"></a>
### CreateTable 的 TableSpec 与属性元信息

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`v2Commands.scala:1512–1520/1568–1579` 的 TableSpecBase/TableSpec、`statements.scala:61–124` 的 SerdeInfo/FormatClasses，及 `CatalogV2Util.scala:460–514` 的 convertTableProperties/withDefaultOwnership。[受管定义](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/table_spec.hpp)保留 TableSpecBase 七个接口、TableSpec 的 properties/provider/options/location/comment/collation/serde/external 八字段及 withNewLocation；SerdeInfo 保留 storedAs/formatClasses/serde/serdeProperties 四字段与源默认值，FormatClasses 保留 input/output。optional string 区分 None 与 Some(empty)，可空受管 descriptor 引用表示 Option 的缺省；地图使用不可变只读 getter，没有挂接 Hive 执行。所有图引用由 Member/Trace 持有，值相等/hash 按原字段递归；SerdeInfo.empty 保留每 owner 一个对象。

SerdeInfo 在构造时保留 STORED AS 与 INPUTFORMAT/OUTPUTFORMAT 不可同时出现的断言；describe 沿源的分支与空格，merge 先拒绝任何重复 serde property key（值相等也拒绝），再合并相同/单侧格式和 serde，矛盾字段或合并后互斥格式拒绝。原生异常保留这些拒绝边界，未迁移其 JVM 结构化错误格式。

[CatalogV2Util](../../modules/query/catalyst/include/lemo/catalyst/catalog/catalog_v2_util.hpp)新增 convert_table_properties 与 with_default_ownership：按 properties → options 原键 → options 的 `option.` 前缀副本 → serde format/stored-as/serde 及前缀 serdeProperties → external=true → provider → comment → collation → location 的顺序右覆盖，最后以 CurrentUserContext 的当前用户覆盖 owner。external=false 不额外抹除原 properties 中的 external；None 不生成对应属性，Some(empty) 仍生成空值属性。属性键大小写不折叠，普通 path 不替代显式 location。沿现有可信用户缺省拒绝合同，不擅加 OS 用户回退。

[ColumnArray](../../modules/query/catalyst/include/lemo/catalyst/catalog/column_array.hpp)是既有 metadata array 的 Column 元素实例，固定 Int 长度、槽位更新、浅 clone 及对象身份保持源 Array 合同；不是行/值传输或 SQL array。PP 使用与剩余 catalog API 适配限制见 [CreateTableExec](spark-plan.md#create-table-definition)。这些定义不补 ColumnImpl case-class 相等、Column默认值分析、Hive catalog/provider、DDL执行或表事务。定义断言位于 [command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)，本次未编译、未运行 C++。

<a id="v1-write-definition"></a>
## V1Write 与自定义指标接口（定义）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `sql/core/src/main/java/org/apache/spark/sql/connector/write/V1Write.java` 对应 [v1_write.hpp](../../modules/query/catalyst/include/lemo/catalyst/connector/write/v1_write.hpp)。V1Write 真实继承现有 Write，仅新增公开抽象 toInsertableRelation；返回域保留为 `sql::sources::InsertableRelation` 的受管借用，仅前向声明，该 DataFrame/provider 接口未翻译，不用 Table/LP/批次替代。继承的 supportedCustomMetrics/reportDriverMetrics 默认空序列及 batch/streaming 拒绝沿现有 Write；既有 description 的 native `Write` 文本适配保留，未新增 JVM 类名反射。

同 commit 的 connector/metric [CustomMetric](../../modules/query/catalyst/include/lemo/catalyst/connector/metric/custom_metric.hpp)保留 name、description、aggregateTaskMetrics(long[]) 三个抽象方法及 initialValue=0；[CustomTaskMetric](../../modules/query/catalyst/include/lemo/catalyst/connector/metric/custom_task_metric.hpp)保留 name/value 两方法。对象由既有规划堆管理，返回字符串、signed int64 指标及长整型序列对应原接口，不存 SQL 行或通用 SQL 值。没有移植 CustomSumMetric/CustomAvgMetric、反射零参构造、任务指标采集或 UI 聚合。

首个 consumer 为 [AppendDataExecV1](spark-plan.md#append-data-v1-definition)；SQLMetrics.createV2CustomMetric 仅签名及明确 mock，尚无与 JVM 插件类型名相容的 native 适配。接口存在不证明写入或自定义指标注册/回报可执行。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)含完整签名/类型、值域和 consumer 拒绝断言，未编译/运行。

<a id="staging-table-definition"></a>
## StagingTableCatalog / StagedTable（接口及默认重载）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 两个 Java 接口全文对应 [staging_table_catalog.hpp](../../modules/query/catalyst/include/lemo/catalyst/catalog/staging_table_catalog.hpp)/[实现](../../modules/query/catalyst/src/catalog/staging_table_catalog.cpp) 和 [staged_table.hpp](../../modules/query/catalyst/include/lemo/catalyst/catalog/staged_table.hpp)。StagingTableCatalog 真实继承 TableCatalog 的受管 mixin，保留 stageCreate/stageReplace/stageCreateOrReplace 各 **StructType 与 Column[] 两重载**及 supportedCustomMetrics 默认空序列；没有用仅三项纯虚方法缩减原接口。deprecated schema 默认方法明确抛 mustOverrideOneMethod 对应 INTERNAL_ERROR 消息（native std::logic_error 适配，沿既有目录默认方法风格）；Column[] 默认方法读取 ColumnArray，调用既有 CatalogV2Util.v2_columns_to_struct_type，再虚调用 schema 重载，原 TransformArray 身份/Identifier/属性继续传递。此 converter 的 JSON/default 注释后继已由 LP-BOUND-82 保留；接口或 schema 注释存在不证明默认值求值、回填或表写入已支持。

新接口使用真正 connector.Transform 的 [TransformArray](../../modules/query/catalyst/include/lemo/catalyst/catalog/transform_array.hpp)，与 ColumnArray 同属既有 MetadataArray，保留可变槽、重复/null 及 clone 新身份，不降为零占位或另一种表目录分区描述。其原型参数为 managed array，未顺带更改 TableCatalog 旧 create_table 的 partition 参数域；该既有差异见 [CreateTable 元数据边界](#create-table-metadata-definition)，不据新 staging 定义宣称整个 TableCatalog 接口完成 1:1。

StagedTable 真实继承 Table，保留 commitStagedChanges/abortStagedChanges 两抽象方法和 reportDriverMetrics 默认空序列；没有强行加上 SupportsWrite、内部事务状态机或默认 commit/abort 假成功。方法允许 provider 返回空 staged table，源调用方后续 load 路径属于执行范围，此处不伪造对象。source provider 的并发创建/替换/掉表和原子发布责任未安装到 metadata 服务；只定义接口，不创建第二个提交权威。

首个 consumer [AtomicReplaceTableExec](spark-plan.md#atomic-replace-table-definition)的 run 仍 mock；DataSourceV2Utils 只补 commitMetrics 单方法，其非空自定义指标工厂也 mock。上游 StagingInMemoryTableCatalog 与 DataSourceV2SQLSuite 仅核读，未运行；[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)的原型/默认分派/数组与 consumer 断言未编译/运行。


<a id="physical-write-info-definition"></a>
## PhysicalWriteInfo / PhysicalWriteInfoImpl（定义完成）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 PhysicalWriteInfo.java 与 PhysicalWriteInfoImpl.scala 全文：接口仅有 `numPartitions(): Int`，实现为一个字段的 case class，没有构造校验或计数规范化。[接口](../../modules/query/catalyst/include/lemo/catalyst/connector/write/physical_write_info.hpp)与[实现](../../modules/query/catalyst/include/lemo/catalyst/connector/write/physical_write_info_impl.hpp)沿既有 LogicalWriteInfo 的受管描述对象合同，使用唯一 PlanningHeapObject 根、int32_t 字段和 Trace；不属于 SparkPlan，也不计作新增 PP。字段 equality/hash 与 copy 默认值保留；native hash 数值不承诺与 Scala MurmurHash3 数值相同，Scala Product/reflection ABI 没有作为 C++ API 引入。

负数、零及 Int 两端值均按原字段保存，不把它改为 size_t 或提前修正为一个分区。实际源调用 WriteToDataSourceV2Exec.writeWithV2 先把零分区输入换成一个空分区，再以实际 rdd.getNumPartitions 构造此描述；该规范化属于调用方，不属于本类型。核读固定 InMemoryRowLevelOperationTable.TestDeltaBatchWrite 的工厂接收签名；它不验证计数，不能作为值域测试证据。DataSourceV2Suite/DataFrameSuite 的核查没有找到此接口的直接计数断言；本次边界断言依据来自接口和 case class 全文，不声称已运行上游测试。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增完整 Int 值域、接口分派、字段值/身份区别、copy 默认与显式零替换的定义断言，未编译/未运行。仅补必要描述抽象；后续 [BatchWrite/提交消息数组定义](#batch-write-definition)已补，[DataWriterFactory 接口](#data-writer-factory-definition)已补定义，实际 DataWriter、提交协调、Task writer、commit/abort 运行仍未接。V2 公共继承适配见[单根组合合同](spark-plan.md#v2-command-composition)。


<a id="resolved-table-definition"></a>
## ResolvedTable：ShowColumns 所需的已解析表描述

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 analysis/v2ResolutionPlans.scala 中 ResolvedTable 是 LeafNodeWithoutStats：原四字段 catalog: TableCatalog、identifier: Identifier、table: Table、outputAttributes: Seq[Attribute]。本轮在[原 v2_resolution_plans.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_resolution_plans.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/v2_resolution_plans.cpp)补此定义，供[ShowColumnsExec](spark-plan.md#show-columns-definition)保存元信息；不新建独立 lookup、scan 或目录状态。

构造保留四字段，不读 catalog.name/table schema/columns；原始属性按原顺序、重复、ExprId/type/nullability/metadata/qualifier 保存并参与表达式重写。output 每次先读取实际 catalog.name，组合 catalog + namespace + identifier.name 的 raw qualifier，再逐项 withQualifier，不修改原始字段。name 沿 CatalogV2Implicits.MultipartIdentifierHelper.quoted → QuotingUtils.quoteIfNeeded：ASCII `[a-zA-Z_][a-zA-Z0-9_]*` 保持裸名，其余逐段反引号引用并双写内部反引号；空 namespace 不加多余分段，空字符串分段仍需引用。stats 沿原 LeafNodeWithoutStats 直接返回 DUMMY，绕过统计缓存，不查询 provider 或扫描数据。

四字段分别参与复制/相等/hash，catalog 和 table 沿既有 managed 服务身份、Identifier 沿现有受约束的 IdentifierImpl 值域、属性序列沿结构比较；两个同名 provider 实例不合并。native TableCatalog 为独立 mixin，prepare 校验同一对象具有 CatalogPlugin，再由它读取名字；不添加第二 catalog 或复制服务。原始表达式重写仍要求 Attribute，clone 不拿已限定 output 覆盖原始 outputAttributes。原生 graph 的 null 依赖/属性拒绝、受约束 Identifier 值域及非 JVM 字节一致的显示/JSON/hash 为既有表示边界，不宣称任意 JVM 插件自定义 equals/反射支持。

companion 的 public create(catalog, identifier, table) 由既有 analysis consumer [data_source_v2_relation.cpp](../../modules/query/catalyst/src/plans/logical/data_source_v2_relation.cpp) 实现：先验证依赖，再调用一次 table.columns，经 CatalogV2Util.v2_columns_to_struct_type 保留注释、CURRENT_DEFAULT/EXISTS_DEFAULT、任意合法元信息与嵌套类型注解，逐字段生成新 ExprId 和未限定 Attribute。默认 SQL 只保存文字，已有 literal 默认值沿现有 helper 编码，不在 LP 求值。纯描述仍归 plans，不新增反向依赖或执行阶段。

原生 VARCHAR 已是计算 String；缺少来源长度/raw-type 元信息的原生 CHAR（包括嵌套字段）明确拒绝，不能冒充完整 CharVarcharUtils 支持。Table.columns 的非空 schema 默认反向转换仍未实现；此工厂不绕过 provider columns 去读 schema。目录解析规则、生产 lookup、ShowColumns/ShowCreateTable 的执行支持没有随 LP 工厂完成。完整四字段 code/JSON 包含原始 outputAttributes 和分段 Identifier；诊断不是 JVM 反射字节格式。

本批 [logical_plan_test.cpp](../../modules/query/catalyst/tests/logical_plan_test.cpp) 覆盖真实 columns 工厂、空列、重复名、元信息/default、嵌套注解、限定名、复制/Origin/tag、错误元信息和未合格 CHAR；[logical_descriptions_test.cpp](../../modules/query/native_planning/tests/logical_descriptions_test.cpp) 验证 Analyzer/Optimizer 三处在 provider 调用前拒绝原始 ResolvedTable。既有 [command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp) 的 PP 定义断言保留，旧工厂 mock 断言改为非法依赖无副作用检查；完整 PP 命令夹具未在本批运行，不作为执行证据。本批独立审查完成；`runs/test-runner/20261201T175210Z-46ac35f5/report.json` 的实例/准入/模块/文档通过，相邻 V2 relation 夹具缺 SQLConf 宿主导致失败，补用现有真实 planner_conf_fixture 后由 `runs/test-runner/20261201T175448Z-d772277c/report.json` 通过 consumer/模块/文档。产品未因夹具修复改变；上游实读 v2ResolutionPlans.scala:168–189、CatalogV2Util.scala:529–567、CharVarcharUtils.scala:32–49 及 CatalogV2UtilSuite（实际 DataSourceV2Relation 标识保留用例），未运行上游测试。

<a id="batch-write-definition"></a>
## BatchWrite 与 WriterCommitMessage[]（定义完成，运行未接）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 BatchWrite.java、DataWriterFactory.java、WriterCommitMessage.java 全文与 WriteToDataSourceV2Exec.scala 中 V2TableWriteExec.writeWithV2。测试取证核读 DataSourceV2Suite 的 simple counter in writer with onDataWriterCommit（每分区一次回调）和 InMemoryTable.Overwrite 的 commit(messages) 实现；未执行上游测试，也未核读全部数据源失败测试。

[BatchWrite](../../modules/query/catalyst/include/lemo/catalyst/connector/write/batch_write.hpp)是独立于 Write 的抽象接口，沿现有 PhysicalWriteInfo/Write 的受管描述对象约定使用 PlanningHeapObject 根。五个方法保持 source 类型：createBatchWriterFactory(PhysicalWriteInfo): DataWriterFactory、useCommitCoordinator(): Boolean、onDataWriterCommit(WriterCommitMessage): Unit、commit(WriterCommitMessage[]): Unit、abort(WriterCommitMessage[]): Unit。native 名称采用 snake_case，方法使用 const 接口视图；provider 的运行可变状态不由本接口规范化。use_commit_coordinator 默认真实返回 true，可覆写；on_data_writer_commit 默认真实空操作，不抛 unsupported、不检查/复制消息、不委派 commit，null 参数也不被提前拒绝。其余三个方法纯虚，没有模拟成功。DataWriterFactory 在 BatchWrite 签名中仍以前置声明和 transient shared_ptr 引用；其 [createWriter 接口定义](#data-writer-factory-definition)已补。Serializable 传输及 DataWriter 实现未接。

[WriterCommitMessageArray](../../modules/query/catalyst/include/lemo/catalyst/connector/write/writer_commit_message_array.hpp)是 source 基类消息数组的运行期引用适配，普通 native 对象，既非 Spark PP 也非 planning heap 字段，不注册 NativeQualification。Ptr 可 null；create(0) 每次仍得到独立非 null 数组。长度为固定 Int，负长度拒绝，槽位初始 null，允许重复/可变消息引用与 null，signed 索引越界拒绝。别名共享槽位；clone_array 仅新建数组/复制槽位，消息引用保持浅共享。相等/hash 采用对象身份，不按消息内容比较；native 异常类别与 hash 数值不承诺 JVM 字节/ABI 一致。没有源数组协变、反射/Serializable 或任意派生消息数组运行类型检查的完整 JVM 实现；这里只提供实际 writeWithV2 创建的 WriterCommitMessage[] 域。消息仍使用既有 [WriterCommitMessage](../../modules/query/catalyst/include/lemo/catalyst/connector/write/writer_commit_message.hpp)观察接口，不增加数据编码或 generic InternalRow 桥。

createFactory 失败时源不提交 Spark job；callback 失败视为整个写 job 失败并触发 abort；commit 失败同样触发 abort，但 sink 状态不确定且 abort 未必能修复。abort 接受同一数组及缺失消息的 null 槽位，只作 best effort，失败可能需外部清理。Spark 重试失败 Task，不自动重试失败写 job。以上是源调用方/provider 的合同，本轮接口本身不执行协调、重试、commit/abort 驱动或恢复，不新增状态权威或 Task 协议；完整调用方剩余范围见[PP owner](spark-plan.md#batch-write-prerequisite)。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)以真实 PhysicalWriteInfoImpl 检查工厂参数域，并覆盖默认 true/no-op、覆写分派/异常、null/空数组区别、空数组新身份、长度/索引、缺失/重复消息、别名更新、浅 clone 以及 commit→abort 同数组可见性。fixture 三个纯虚执行入口均明确抛错，不返回假 factory，不构造写入行或假提交成功；受管 fixture 不持有 runtime 消息或数组字段。断言依据来自上述固定接口/调用方和 source 引用数组合同，C++ 未编译/运行，不能据静态审查宣称写入可用。

<a id="data-writer-factory-definition"></a>
## DataWriterFactory：V2 写 Task 的工厂接口（定义完成，运行未接）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 DataWriterFactory.java 全文只有一个方法 `createWriter(int partitionId, long taskId): DataWriter<InternalRow>`，继承 Serializable。核读 WriteToDataSourceV2Exec.scala 的 writeWithV2 与 WritingSparkTask.run：batch 创建工厂在 runJob 之前，Task 调工厂使用 partitionId 与 taskAttemptId（Long），不是分区内 attemptNumber。Task 工厂调用在该函数的 tryWithSafeFinallyAndFailureCallbacks 之前，工厂创建失败时没有已创建 writer 可供此处 abort/close；失败 Task 的重试归调度。该失败顺序和 writer 重用行要求来自源接口及调用方，不由接口自行驱动。

[接口](../../modules/query/catalyst/include/lemo/catalyst/connector/write/data_writer_factory.hpp)保留 int32_t/int64_t 参数顺序、无默认值和纯虚 create_writer，返回 transient shared_ptr<DataWriter<catalyst::InternalRow>>。它是普通 runtime 多态接口，允许 provider 改变自身运行状态，不是受管计划字段，不注册 NativeQualification、不持有规划图。DataWriter 模板与 catalyst::InternalRow 的名义前置声明集中在 [data_writer_runtime_fwd.hpp](../../modules/query/catalyst/include/lemo/catalyst/connector/write/data_writer_runtime_fwd.hpp)，并为 [WritingSparkTask 的 protected write](spark-plan.md#writing-spark-task-definition)独立声明 source java.util.Iterator 的 JavaIterator<T> 参数域；它们仍仅为名义前置声明，没有实例、行/值表示、泛型 SQL 值层或本地计算。source Serializable 在既有 native 观察接口约定下仅记录传输责任；未新增通用序列化 marker/wire/codec，也不声称 JVM Serializable/反射/ABI 已映射。工厂操作接口完成与实际跨 Task 传输分别计账。

源说明 writer 接收的行对象可被复用，provider 若缓存必须按需 defensive copy；本轮不将这些行改成 owned vector 或另造 C++ 逐行执行器。固定 SimpleWritableDataSource.scala 的 MyBatchWrite.createBatchWriterFactory、CSVDataWriterFactory.createWriter 与 CSVDataWriter 生命周期已核读，参数用于区分文件中的 job/partition/task 身份；DataSourceV2Suite 的 writer onDataWriterCommit 计数用例仅取证，未运行，未核读全套失败/重试测试。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)检查准确抽象返回类型、非规划根、两个 signed 参数完整位宽/顺序和真实虚分派的 provider 异常传播。负值/边界仅断言接口不擅自窄化或规范化原 Int/Long，不宣称它们是合法调度 id。fixture 始终在创建 writer 前明确抛错，不返回 null 充当成功 writer，也不构造行或尝试实际写入。C++ 未编译/运行；DataWriter 的方法/default、实际工厂/provider、传输、Task/retry/协调及 V2 写 PP 仍待迁移，见 [PP 前置范围](spark-plan.md#batch-write-prerequisite)。

<a id="writer-commit-message-observation"></a>
### WriterCommitMessage 的消息对象观察（适配完成，未编译/运行）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriterCommitMessage.java 是仅 extends Serializable 的 marker，消息由 provider 定义；并未规定所有消息都是结构相等或都是身份相等。源 Java 实现类继承 [Object 的 equals/hashCode](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Object.html)，默认按对象身份，provider 可成对覆写以保持相等/hash 合同。

[现有 runtime marker](../../modules/query/catalyst/include/lemo/catalyst/connector/write/writer_commit_message.hpp)增补 public virtual equals(typed nullable message pointer) 和 hash_code 观察，缺省为原对象身份，null 比较为 false；这两个是 inherited Object 合同的 native 适配，不是声称 Spark marker 定义了新的方法。已有实现类无须新增 pure override，不改变已有写回调、提交选择、对象存储或 wire 数据。typed 比较仅覆盖消息域、hash 数字沿 native size_t；未提供任意 Java Object、JVM Serializable、反射/ABI 或未知 provider 的自动字段等价。provider 选择值比较时仍应同时覆写 hash，并自行保证其相等合同；本适配不反推 FileFormat WriteTaskResult 等现有 provider 的所有 case-class 合同已经迁移。

首个消费者为 [DataWritingSparkTaskResult](spark-plan.md#data-writing-spark-task-result-definition) 的 message 字段相等/hash；数组仍采用[原身份合同](#batch-write-definition)。[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖默认身份/null、独立消息的 provider 值相等及哈希、可变别名/浅复制、异常和引用寿命；C++ 未编译/运行。无新 NativeQualification、规划根/Task 资源权威或传输层。

<a id="task-metric-runtime-decision"></a>
## 待决：DataWriter 的 CustomTaskMetric 运行期角色

**方案尚未批准、未实施。** 固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` DataWriter.java 全文明确 DataWriter<T> extends Closeable，currentMetricsValues(): CustomTaskMetric[] 默认每次返回新空数组；CustomTaskMetric.java 仅为 name/value 观察接口。WritingSparkTask.run 在 Task 中创建 writer，定期读取指标，再 commit/abort，finally close；同文件 IteratorWithMetrics.next 先按 NUM_ROWS_PER_UPDATE 边界更新指标，再 count += 1，最后 iter.next；hasNext 只委派，不增加计数。DataWriterFactory/CSVDataWriterFactory 及 CSVDataWriter 源已核读；尚未运行或穷尽上游 metrics/retry 测试。

当前 [CustomTaskMetric](../../modules/query/catalyst/include/lemo/catalyst/connector/metric/custom_task_metric.hpp)强制继承 PlanningHeapObject、构造需要 PlanningOwnerAccess；[Write](../../modules/query/catalyst/include/lemo/catalyst/connector/write/write.hpp)和 [StagedTable](../../modules/query/catalyst/include/lemo/catalyst/catalog/staged_table.hpp)的 report_driver_metrics 返回受管借用序列。现有两个方法定义服务于 driver 描述，不能据此声称 Task writer 已有可用的指标对象域。直接让 Task 持有这些规划根、给空数组永久单例、把数组改为不可变值序列或让默认方法抛 unsupported，都不能同时保留源默认值/别名合同和既有生命周期边界。

建议先独立适配同一个 CustomTaskMetric 源观察角色：name(): String、value(): Long 与 source 多态身份不变；观察接口本身不要求规划 GC 根。driver 侧保留受管持有方式，通过封闭适配组合实际规划根；Task 侧由实际 runtime provider 本地拥有，不访问规划 owner/frame。两侧只提供同一对象的观察视图，不复制实时 value、不强制转移所有权，也不引入第二个指标接口语义、指标聚合器、wire 或提交权威。具体 C++ 命名、句柄/Trace 及可转换边界需在实施增量内显式固定；不得把未知 provider 指针/闭包加入 NativeQualification。source 任意 JVM 对象的跨域互转不是当前 native 能力，必须作为适配限制记录，不能声称 C++ ABI/JVM 对象模型完全相同。

最小实施范围是公共观察角色、driver 受管组合及现有 Write/StagedTable/定义断言的必要适配，先不修改 DataWriter 执行或安装 Task provider。随后单独补 currentMetricsValues 的固定长度、mutable、nullable、身份数组域，以及 DataWriter/Closeable/Iterator 的准确接口/default；源 write(metadata, record) 默认只委派 write(record)，writeAll 按 iterator 顺序虚调用 write。行仅为已有名义 InternalRow，不因此开放 SQL 值层、逐行 engine 或 codec。不得提前把 Task 指标接口适配宣称为 writer/PP 运行支持。

替代是保留当前 driver-only 类型，继续将完整 DataWriter 与实际 V2 写执行留为未完成；[V2TableWriteExec](spark-plan.md#v2-table-write-definition) 和 [V2ExistingTableWriteExec](spark-plan.md#v2-existing-table-write-definition) 的抽象定义已独立补齐，实际写入和指标发布仍为 mock。建议方案涉及公共继承/持有合同，按 [架构变更规则](../design/README.md#architecture-change-policy)须先确认；现有 V2CommandExec 单根适配的批准仅覆盖 V2 角色，不自动当作本指标合同已批准。仍不编译；定义、默认分派/身份/生命周期拒绝断言与所有现有调用方需一同静态审查，C++ 与 Task/GC 运行验证另计。
