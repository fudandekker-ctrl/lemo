# 原生状态 I/O 按类型替换

## 目标与边界

逐步消除 Task I/O 的逐值 Vector、BinarySerializer/Deserializer 和字符串信封。遵循[单机计算边界](../design/README.md#single-engine-execution-boundary)、[聚合状态合同](../reference/aggregation.md#原生规划的状态路径)和[Task 合同](../reference/protocols/task.md)。不修改 DuckDB 内核，不在原生计算图插入 pack/unpack、SQL cast 或自定义传输函数。

用户要求本轮不编译、不跑测试；现已授权提交并推送远端 main。本文件的待验证项不是测试执行授权。

## 当前实现

- 固定标量聚合状态：保持此前底层公共列载体及向量引用。
- 顶层 HUGEINT，包括底层为该类型的聚合状态：沿 `740329b202bd42bccd864cc89b6fd8bd865f8a24` 的方案，以 UUID 固定 16 字节列承载，向量引用，无逐值信封。
- 顶层 UHUGEINT，包括底层为该类型的聚合状态：本轮改动以 UUID 固定列承载。UINT128 与 INT128 的 C++ 类型不同，使用局部引用 Flatten 后整批 memcpy，再复制 validity。平坦输入一次数据复制；非平坦输入另有展平成本，不声称零拷贝。
- 可映射 STRUCT（含聚合状态）：递归使用 DuckDB 原生嵌套列，宽整数叶子按上述方案适配；每层独立容器保留父 NULL，并在输出 I/O 规范父 NULL 下的后代有效位。空 STRUCT、不支持叶子和超限树整体回退 BLOB。

真实原生类型保存在已有 Parquet footer，每个输入文件先校验完整类型、构建和物理布局再裁剪列。HUGEINT、UHUGEINT 和业务 UUID 不能互换身份。Hash 使用实际 UUID 存储类型及完整原生比较域，只保证同值共同定位，不承诺原生整数 Hash 或排序语义。NativeValue/AggregateState 的角色限制不变。

构建标识为 `cspark-native-7`，不与 native-4/native-5/native-6 的片段或文件混用。嵌套存储要求 Task41；标量保留原协议门禁。公共 Schema 校验仍拒绝内部 STRUCT。

## 上游依据与适配差异

固定 DuckDB v2.0.0，源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。

已实际读取：

- `src/common/types/vector.cpp::Reinterpret/Flatten`：引用与展平；局部引用接收新的缓冲区。
- `src/common/vector/flat_vector.cpp::StandardVectorBuffer::Flatten/FlattenSliceInternal`：平坦输入不复制，其他输入复制选中数据和有效位。
- `src/include/duckdb/common/types/validity_mask.hpp::Copy`：独立复制有效位。
- `src/include/duckdb/common/hugeint.hpp`、`uhugeint.hpp`：lower/upper 字段及有符号差异。
- `extension/parquet/column_writer.cpp`、`writer/parquet_write_operators.hpp::ParquetUUIDOperator`、`reader/uuid_column_reader.hpp::UUIDValueConversion`、`src/common/types/uuid.cpp::BaseUUID::ToBlob/FromBlob`：UUID 全 128 位固定列写读互逆；宽整数默认 DOUBLE 不能用。
- `test/sql/copy/parquet/writer/parquet_write_uuid.test`、`test/parquet/delta_encoding/delta_byte_array_uuid.test`：NULL、重复、位边界和固定长度 UUID 读写场景；仅阅读，未执行。

UHUGEINT 与 UUID 之间的批量对象表示复制是本项目 Task I/O 适配，未找到上游直接零拷贝示例。编译期要求两端平凡可复制、标准布局、16 字节和字段偏移一致；不通过指针重解释访问另一类型，不做可能越界的数值转换。输出由既有 Parquet writer 发布，失败、取消、选中 Attempt 和恢复权威不变。

## 实现入口

- `src/native_planning/state.cpp`：存储映射、批量复制、元数据验证、encode/decode。
- `include/cspark/protocol/native_fragment.hpp`：构建围栏。
- `src/native_planning/task.cpp`：读取 footer、投影后恢复原生批次，保留 Fetch 错误拒绝为 EOF 的修复。
- `src/worker/fragment_execution.cpp`：结果消费回调写出，写文件前设置完整原生类型元数据。
- `tests/native_planning/state_codec_contracts.hpp`：本轮仅更新用例源码；覆盖无符号极值、2^127、精度边界、NULL、字典批次、常量、借用生命周期、身份拒绝以及真实 Parquet 正常/损坏读取与恢复。

## 证据缺口与后续

当前只有静态源码、差异及文档核对，没有编译、运行或性能结论。native-4 的历史性能和测试不能证明 native-5/native-6/native-7。

后续获得测试授权后，验证完整 128 位文件往返、NULL/常量/dictionary、别名状态、空批次、输入生命周期、Hash/Join/分组/窗口/集合交接、元数据及数据页损坏拒绝、旧构建拒绝。使用仓库测试入口，按最终改动选择聚焦场景。

## STRUCT 源码核对与本轮实现（未运行验证）

### 改动前障碍在存储合同

改动前 `state.cpp` 对 STRUCT 逐行 `GetValue`、单值 Vector 和 BinarySerializer，并逐行反序列化。`native_boundary_storage_type` 原来返回 BLOB。

DuckDB 原生能够写读嵌套 STRUCT，不需要 cspark 实现嵌套文件编码。实际限制是：

- `common/schema.hpp::DataType` 只有 kind/precision/scale，没有递归字段描述。
- `duckdb/types.cpp::encode_duckdb_type` 不能编码 STRUCT。
- `plan/physical_nodes.cpp::check_columns` 的 NativeValue 只准入 BLOB/UUID，AggregateState 也只准入标量。
- `native_planning/task.cpp::wire_type_matches/native_intermediate_schema` 要求 Task Schema 与真实存储类型一致。
- `protocol/task.cpp::schema`、`protocol/remote_task.cpp` 只编码标量描述；`executor/output_writer.cpp` 根据该 Schema 构造列类型并严格验证批次。

所以不能只在 state.cpp 把返回值换成 STRUCT，更不能把文件实际写成 STRUCT 却继续宣称 Schema 是 BLOB。后者会绕过当前校验、输出指纹和跨 Worker 合同。

### 已保持单个嵌套列

本轮为内部存储 Schema 增加受限的递归 STRUCT 描述，保留一个顶层值对应一个顶层 wire 字段；Parquet 自己管理叶子物理列。公共 SQL/PG 结果能力保持原来的准入边界，不能因内部载体扩展自动开放公共 STRUCT。复用 engine-free DataType，以仅内部可用的 InternalStruct、child_names 与 children 描述；TypeKind::Last 仍保持公共标量上限。不新增依赖 DuckDB 内存指针的 Schema。

在 Task I/O 递归构造存储列：普通可无损叶子引用向量；HUGEINT 叶子使用既有 UUID 引用；UHUGEINT 叶子使用既有整批固定宽度复制；STRUCT 只建立独立容器并保存该层 validity，递归接入子向量。文件读回后以相反方向恢复固定原生类型，聚合、combine/finalize 和表达式仍由 DuckDB 执行。

所有叶子都证明可无损交接后才准入整棵树；空 STRUCT、未支持叶子及任意不完整类型继续明确回退 BLOB。第一阶段不扩大现有 NativeValue 等值类型集合，FLOAT/DOUBLE/带 collation 的普通 STRUCT 键仍不因此开放。聚合状态的 FLOAT/DOUBLE 叶子与比较键的准入需分别判断。

### NULL、Hash 与借用生命周期

- 每层父 validity 单独保存；NULL STRUCT 与非 NULL、全部字段 NULL 的 STRUCT 必须读回为不同值。不能从子列推断父 NULL。
- 已读 `vector_hash.cpp::StructLoopHash`，该入口递归 Hash 子列，没有把父 validity 作为单独输入。因此 I/O 路由视图须将祖先为 NULL 的后代有效位规范为 NULL，不能读取隐藏子值决定分桶。有效位组合是批次 I/O 适配，不是 DuckDB 计算规则；不得逐行 GetValue 重造对象。
- NULL STRUCT 与全 NULL 字段 STRUCT 可以 Hash 碰撞；要求是同值同桶，不要求不同值 Hash 不同。原生比较保留父 NULL 差异。
- 在路由前完成这种规范化，保证写前、读回和再次 Exchange 的存储 Hash 一致；完整比较域仍绑定原生类型及新构建，旧 BLOB Hash 不能复用。
- 不对借用的 STRUCT Vector 直接修改子列或有效位。已读 `VectorStructBuffer::Flatten`：平坦父容器会调用共享子向量的 Flatten；简单 `Vector::Ref(parent)` 并不证明所有子容器都已独立。需新建每层容器，叶子只读引用；需要展平或有效位写入的叶子采用独立局部视图/有效位，保留字符串缓冲区所有权。
- dictionary/constant/selection 在每层采用同一选中行映射，不直接把 dictionary 父缓冲区当作 flat children。

### 本轮实际读取的上游证据

仍为上述固定 DuckDB v2.0.0 源码包：

- `src/include/duckdb/common/vector/struct_vector.hpp`、`src/common/vector/struct_vector.cpp`：容器子向量、独立父 validity、切片、展平、GetEntries 对表示的要求。
- `extension/parquet/writer/struct_column_writer.cpp::Prepare/Write/FinalizeSchema`：父级 definition levels、子 writer、一个逻辑 STRUCT 对应嵌套 Parquet schema。
- `extension/parquet/reader/struct_column_reader.cpp::Read`：按 definition levels 恢复父 validity，检查子列行数，维护批次长度。
- `src/common/vector_operations/vector_hash.cpp::StructLoopHash`：递归组合子列 Hash，空 STRUCT 的单独路径。
- `test/sql/copy/parquet/writer/write_struct.test`：普通、单字段、嵌套 STRUCT，父 NULL 与子 NULL 的往返用例。
- `test/sql/copy/parquet/writer/parquet_empty_struct.test`：空 STRUCT 在顶层及嵌套写出都明确拒绝，不能因内存中可表示就直接准入文件路径。

采用的是既有嵌套列读写、父 NULL 和向量引用机制；递归存储类型适配与路由有效位规范化是本项目所需边界工作。未修改、执行或证明 DuckDB 全部 STRUCT 实现与测试。

### 本轮范围与验证边界

用户已确认扩展内部存储 Schema。本轮已实现受限递归描述、Task41/Worker 能力门禁、文本及 Protobuf 往返、Broadcast/Exchange 身份覆盖、递归 I/O 与父 NULL 规范化。空输出的物理列保留真实私有角色，不冒充 Business。未改变模块依赖和 DuckDB 单机计算。

仅使用公开 Vector/StructVector 接口创建独立容器，默认构造时的子缓冲区会被引用替换；这一批次分配成本仍存在。父 NULL 时叶子需要独立有效位，普通叶子采用原生 Copy；不能将全部路径称为零拷贝或断言性能提升。未采用未证明导出稳定性的内部 Buffer 构造接口。

已补用例源码：嵌套存储文本/Protobuf/大小统计及 Task40 拒绝、公共 Schema 拒绝、父 NULL 下不同隐藏子值的 Hash 一致与原输入不变、空批次、宽整数嵌套值、真实 STRUCT Parquet 正常/损坏读取与恢复，以及现有 AVG 状态身份/元数据拒绝。现有字典、多批次和跨实例用例继续覆盖新路径。全部未运行，Protobuf 代码未生成、未编译。

后续获得测试授权时需覆盖：嵌套宽整数两端极值、每层 NULL、NULL 父下不同隐藏子值、全 NULL 字段的非 NULL 父、常量与多层选择、字符串生命周期、空批次、空 STRUCT 回退、SUM/AVG 状态、不同函数同存储类型身份拒绝、Parquet 损坏与恢复、Hash 分组/Join/集合操作及协议旧版本拒绝。静态分析不能代替这些运行证据。
