# 元信息分支 main 合并

日期：2026-10-23。main 输入 `def4718`，源 `codex/metadata-object-model`（worktree metadata-discussion/cspark），原末端 `afe841a`。按用户要求先将现有 demo 脚本及两份说明作为 `5627e4a` 提交，再保留历史合并完整分支。

仅 docs/development/README.md、docs/reference/modules.md、docs/work-items/README.md 有文本冲突，协调合并双方入口、职责说明与历史记录；C++/Java、标准设计和 CMake 自动合并。为源分支 external_catalog 可选测试补全 main 已要求的 system/table 标签，防止以后配置时未分类；没有运行它或增加新的元信息验收。

统一对象接口、内部 Iceberg 提供者、旧协议/数据兼容和本地 Iceberg/Hudi 元信息挂接/发现/描述/刷新/卸载按本期收口。不接第三方 SQL 扫描，不展开 transaction、索引或分区数据读写。

按明确要求，本次合并不追加测试、构建、demo 或回归。分支原完整首轮 54/56、两项定向复验及独立服务 2/2，以及后续未测试的已运行 demo，均只保留原始记录，不作为合并制品重新验收。其他私有 PG 测试优化另作独立交付和相关验证。

源工作树保留，不 push。demo 见[复现说明](../guides/tables/external-catalog.md#最小演示)，历史失败见[原交付](external-catalog.md)。
