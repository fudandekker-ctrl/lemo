# 原生基础算术与公共标量函数

M1第二批，基线 `3088ea5`。整体目标与main合并门槛见[整体跟踪](native-planning-completion.md)。
本批接现有公共表达式/函数；不开放用户任意函数或内部`__cspark`语义占位符，不新增Analyzer。

## 接入边界

前端继续读取已绑定PG运算符/函数身份与类型；master将owned值构造成DuckDB ParsedExpression，
由Binder和Optimizer绑定、定型及优化，Worker仍执行原生图。共享公开名字与元数检查沿既有
`scalar_contract`，原生builder按函数族构造Operator/Comparison/Function表达式，不能拼SQL。

公开标量的普通计算以固定DuckDB2为基准，旧路径额外的PG算法/ASCII实现不是新路径自动要求。
既有输入域及权限/collation准入保留；实际采用的名称映射、类型差异与拒绝边界随实现核对补齐。
private guard、子查询捕获、分区哈希等内部函数仍需各自阶段的作用域合同，不能借公开标量门禁放开。

## 验证选择

选定pg_adapter、bound_plan、native_fragment、pg_native_query、module_boundaries。
覆盖前端typed arithmetic、公开scalar拒绝/元数、原生builder实际执行与PG完整交接；
本批无Stage/Task/资源/恢复改动，不重复无关网络故障或全仓测试。
最终代码冻结后统一runner准备和一次范围匹配验证；结果待收尾。

## 实际采用与差异

- `plan/native_scalar.hpp` 复用公开ScalarContract的名字/元数，拒绝所有`__cspark`私有名字；
  `round_even`作为PG已导出的公开round别名，映射固定DuckDB显式零精度调用。
- Multiply/Divide保持已绑定公开类型。整数Divide用DuckDB `//`，其他用`/`；
  算术保留DuckDB绑定后的中间类型，不按PG nominal NUMERIC(38,0)提前窄化。
  非Decimal标量返回显式CAST到owned类型以保持公开Schema；Decimal保留原生精度直到真实外层CAST。
- IN/NOT IN、Boolean NOT、IS DISTINCT FROM分别构造原生Operator/Comparison，
  NULLIF与普通函数用固定原生函数。LIKE使用现有escape参数/缺省反斜线；单参数CONCAT_WS补typed NULL值，两参数LPAD/RPAD补默认空格。
- LOWER/UPPER直接用DuckDB Unicode实现；旧ScalarContract的translate名字属于旧ASCII适配，
  不作为此链函数名。PG输入端C collation/ctype准入与权限检查仍保留。

源码：PG17.4 `int8.c::int8div` 504–538与当前owned_expr运算符/函数导出；
DuckDB2 `arithmetic.cpp::OperatorIntegerDivideFun`（整数`//`），
`extension/core_functions/scalar/math/numeric.cpp::RoundEvenFun::GetFunctions`（1236–1298仅binary签名，SetUnaryArgProperties是性质注记而非一参重载），
原生ParsedExpression的IN/Comparison构造，以及`test_in.test`、`test_substring.test`、`concat.cpp`的NULL/参数行为。
未运行上游回归；普通函数保持固定DuckDB实际行为，不增加PG Executor前置求值。

PG新增16个组合SQL、8次generic/custom参数重绑定，含NULL/NULLIF保护除数、负substring起点、
乘法溢出后的健康查询。最终聚焦报告待收尾。


## 集成验证

首个prepare报告 `runs/test-runner/20261029T154223Z-4f69b104/report.json` 在新增测试
构造含unique_ptr的输入vector时编译失败（源码问题，runner阶段名environment-failure不代表依赖故障）。
改为显式move的vector后准备报告 `runs/test-runner/20261029T154335Z-893b8b1a/report.json` 通过。
五项聚焦首轮报告 `runs/test-runner/20261029T154353Z-1c50094c/report.json`：3/5通过，
PG缺少SUBSTRING的COERCE_SQL_SYNTAX入口；native_fragment的实际Binder只注册
round_even(x,precision)，推翻了对上游模板的一参重载推断。修正入口与显式precision0后补验对应两项。


修复时再次核对PG17.4 `gram.y` 15769–15788与`pg_proc.dat` 3615–3619：
原生入口仅对OID936/937的text/int4 SUBSTRING接受SQL_SYNTAX，不扩展bytea/regex/bit重载或旧路径。
`round_even`只注册二参，追加INTEGER0；最初对上游性质注记的判断有误，非制品或归档版本不一致。
补验报告 `runs/test-runner/20261029T154554Z-7b4effd3/report.json`：native_fragment通过，
PG oracle漏做PG `octet_length(text)`到DuckDB `strlen`的名称映射，native实际请求已经成功。
同步oracle已有btrim→trim映射，仅补验PG：
`runs/test-runner/20261029T154659Z-7a0da71c/report.json`：通过，51.77秒。
五项选择均有通过证据，pg_adapter/bound_plan/module边界复用首轮，native_fragment用首次补验，
PG用最终报告。文档本地链接和diff检查通过，本批随实现本地提交，不推送。
默认原生开关未切换，整体迁移与main合并门槛尚未满足。
