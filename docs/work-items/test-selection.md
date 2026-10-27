# 测试选择与慢网络测试拆分

日期：2026-10-23。基线 `265e17d`。仅测试组织、CTest 标签与开发规范；无业务变更、并发或依赖优化。

## 实现

`cmake/TestLabels.cmake` 为已注册测试指定唯一 core/integration/system 层级及模块标签，未分类时配置失败。可选测试仍按原条件注册。frontend-only 的 pg_adapter 也有标签。

原 network_cluster 拆为九个入口：生命周期、DAG 恢复、六种原 Coordinator 恢复及剩余综合执行。原断言、循环次数、故障计算量保持，旧手动全包入口保留；CTest 不同时注册旧全包，避免重复覆盖。详细对应与命令见[测试规范](../testing/README.md)。AGENTS、开发入口及文档索引同步采用按影响选择与集成批次全量规则。

## 验证

完成。Debug 构建通过，模块边界检查通过（169 源码/头），差异及本地 Markdown 链接通过。标签预览 master + core/integration 选出 16 项；未执行额外 quick。

注册预检通过：原 55 个测试名全部保留，network_cluster 改为剩余执行部分，新增 8 个互补入口，总计 63 项（core 27、integration 23、system 13）。Hudi、S3、PG、metadata、console 原可选测试在本环境均保留；六个恢复命令编号与原 0..5 一致，新的网络入口保留 PRIVATE_PG 环境。自动对照去掉入口路由后，原 run 正文完全相同；生命周期循环除缩进外完全相同。

一次最终完整 CTest：**62/63 通过，1132.11 秒**，唯一失败为未修改的 hdfs_bridge 超过原 30 秒超时（30.32 秒）；其他测试全部完成。随后只复验该项：**1/1 通过，20.36 秒**（CTest 总耗时 20.48 秒），未改产品代码、断言或超时。首轮失败原样保留，不表述为首轮 63/63。同期观察到其他工作树的多轮回归及构建，不能证明这是超时根因；HDFS 超时波动原因仍未定位，不扩展为本次产品修复。

独立 metadata：**2/2 通过，1.11 秒**。输入源码、CMake/标签文件和 build/cspark、build/network_test 散列在完整回归期间一致。

| 独立网络项 | 实际耗时（秒） |
|---|---:|
| network_lifecycle | 0.29 |
| network_dag_recovery | 1.78 |
| network_resume_mirror | 2.80 |
| network_resume_remote | 2.47 |
| network_resume_recompute | 2.38 |
| network_resume_repeated | 2.12 |
| network_resume_budget | 1.19 |
| network_resume_table | 2.03 |
| network_cluster（剩余综合执行） | 181.11 |

日志：`runs/test-selection/main.log`、`hdfs-recheck.log`、`metadata.log`；注册/选择/覆盖审计为 `registered.json`、`master-selection.txt`、`preflight.txt`；构建为 `build-final.log`；散列为 `manifest.json`。CTest JUnit 实际位于 `build/runs/test-selection/final.xml`（相对 --test-dir 解析）。本次仅在回归后补文档结果，不重新运行引擎。

本轮不承诺全量耗时改善或 1～2 分钟反馈；拆分会额外准备独立 fixture。平台仍限 macOS ARM64、本地/回环。
