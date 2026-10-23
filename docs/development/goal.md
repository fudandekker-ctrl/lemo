# 当前开发目标：测试选择与慢测试拆分

日期：2026-10-23。基线 `265e17d`，用户授权仅调整测试选择规则、慢测试入口及开发规范，保留完整测试覆盖。此前合并见[集成记录](../work-items/table-scheduling-integration.md)。

范围：CTest 层级/模块标签；network_cluster 的生命周期、六种 Coordinator 恢复、DAG 恢复独立注册；原其他综合场景及手动全包保留。Hudi/S3/依赖、并发和业务代码不变。

状态：完成。注册与覆盖预检通过；完整回归 62/63（HDFS 超时），该项单独复验 1/1 通过；metadata 2/2 通过。原始失败与限制保留。规则见[测试规范](../testing.md)，实际证据见[交付记录](../work-items/test-selection.md)。
