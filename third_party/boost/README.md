# Boost 头文件来源

规划统计使用 Boost.Multiprecision 的任意精度整数；它不是 SQL 计算类型，也不接管 DuckDB 计算。采用 Boost 1.84.0 的 standalone 模式及必要的 Config 头文件，不链接完整 Boost SDK。

固定来源为 [multiprecision](https://github.com/boostorg/multiprecision/tree/de3aded8632e0ef0f17dcaf274f5699a25139738)、[config](https://github.com/boostorg/config/tree/cbeca533d2113efbcffa84326111ad15a6a1f57a)，许可证来自 [Boost superproject](https://github.com/boostorg/boost/blob/ad09f667e61e18f5c31590941e748ac38e5a81bf/LICENSE_1_0.txt)。三者对应 `boost-1.84.0`，183 个源对象的路径、大小和 Git blob 校验值固定在 [清单](../../scripts/boost-headers.json)。本目录保存[校验后的许可证原文](LICENSE_1_0.txt)。运行器按清单准备头文件，供规划统计模块使用。

准备、只读缓存和回执校验由[统一入口](../../docs/testing/runner.md#boost-planning-statistics)维护。未导入 Boost 的 SQL 类型或执行算法；实际使用范围见 [LogicalPlan 统计基础](../../docs/reference/catalyst-logical-plan.md#statistics-foundation)。
