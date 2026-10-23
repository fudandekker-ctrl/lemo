# 当前开发目标：元信息合并与其他私有 PG 测试复用

日期：2026-10-23。元信息源分支先提交现有 demo 脚本及说明为 `5627e4a`，再完整合入 main 为 `3d0a8ff`；源 worktree 保留，未 push。合并不自动追加测试/构建/demo 或回归，历史失败及分支限制原样保留，见[合并记录](../work-items/metadata-integration.md)。

独立测试优化：仅 frontend、iceberg_scan、s3_scan 接入现有复用 fixture，不改正文/断言/数据/故障/超时。为这些入口构建所需目标，相关三项及 pg_private_session 4/4（49.77 秒）通过，不跑无关大回归；不是元信息合并验收。见[优化交付](../work-items/private-pg-expansion.md)。

不接第三方 SQL 扫描，不展开 transaction、索引或分区数据读写；元信息按当前阶段收口。
