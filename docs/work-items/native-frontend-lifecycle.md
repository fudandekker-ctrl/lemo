# 原生前端生命周期与类型边界验收

下文的显式 native 开关属于当时的验收环境。现行 Portal、取消和权限行为见[前端设计](../design/frontend.md#4-portal结果及取消)，公开入口的验证与场景归[测试规则](../testing/README.md)。

新增独立native-lifecycle，只使用固定orders/items来源，不执行TPCDS、旧converter或旧AQE布局断言。
每个新Client、psql/libpq、断连/SIGKILL后的连接都显式打开native，不提前修改服务端默认值或旧oracle。
验证参数/Describe/双Portal、NO SCROLL FETCH、取消/超时/savepoint、真实Worker kill/replacement、
断连与SIGKILL lease、master丢失后的Portal错误和PG会话存活。沿用既有SIGSTOP、超时及lease强度。

## 实现修正与公开边界

- native writable业务事务按旧planner/runtime合同报25006，REPEATABLE READ仍报0A000。只对齐错误，未改变业务事务权威。
- NUMERIC NaN/±Infinity在有界DECIMAL绑定前拒绝，包括RANGE lexeme；FLOAT非有限值保持原准入。
- PG文本到有符号整数CoerceViaIO交接到既有DuckDB CAST，并保原IO函数ACL/依赖。采用固定DuckDB字符串转换语义，
  例如小数字符串舍入可能不同于PG整数输入函数，不宣称PG全部I/O cast兼容。
- 普通AVG(integer)原先因临时analysis门禁而走PG无typmodNUMERIC guard；现在接公共Binder观察并回填DOUBLE，
  验证普通结果、Describe OID701及空域NULL。不用显式DOUBLE输入绕过缺口。

无约束NUMERIC参数输出仍沿已登记固定typmod合同（见[前后端协议](../reference/protocols/frontend-master.md)）；
参数专项提供明确native模式，以NUMERIC(18,2)验证投影、精确Describe、文本/二进制/NULL、分数及越界。
旧legacy模式和无约束predicate反例保留。不得把该受控参数域解释为任意精度NUMERIC已支持。

固定PG17.4 parse_coerce.c/primnodes.h/numeric.c、nodeLimit.c及既有runtime事务门禁已实际审阅；
DuckDB2 string_to_integer_decimal_cast.test、avg.cpp的整数/DECIMAL→DOUBLE签名及现native_analysis观察测试是类型依据。
这些适配不新增计算执行器。普通native业务Query全部进入公共Analyzer的统一入口仍待完成，不能将SUM/AVG特征触发误称为已统一。

## 验证记录

已用runner逐项定位并修复新fixture的DSN/未建立oracle view错误，以及真实原生CAST、NUMERIC非有限值、AVG分析缺口。
WITH TIES的已通过证据见[工作项](native-with-ties.md)。`20261029T223834Z-e9fb9a2a`的pg_native_lifecycle完整通过（41.50秒），同run transport_rpc通过。
一次无故障注入参数序列曾发生3秒源下载无进展CANCELLED；未证明提前清理或缓存根因，已补传输诊断并保留失败证据，不能把重跑通过称为根因修复。最终回归仍须关注此风险。
