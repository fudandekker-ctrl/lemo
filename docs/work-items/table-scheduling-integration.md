# 开源表与 Spark 调度 main 集成

日期：2026-10-23。输入 main `6c0cade`、调度 `63a9d27`、开源表 `654162f`，共同基线 `a6f6530`。两个分支完整保留历史合入 main，不推送，不启动 S03—S07。

## 合并处理

调度重构删除旧 network_scheduler.cpp；将 main 的 timing 回调迁移到 task_scheduler.hpp / task_set_manager.cpp，保留 selected、fetch_failed、failed 的计时采集。其余控制台、Worker 实测计时及观测协议保留。开源表源码自动合并；Worker LocalPlan 全量输入预扫描仍删除，Schema 绑定和输出校验保留，Hudi 物理列投影、receipt 与指纹校验保留。事件恢复仍按 Stage 轮次及必要依赖修复，与输入不再逐行预扫描独立。

总体设计合并表原生事务及可替换 TX 语义，保留调度职责与状态机；开发入口统一为本次集成，交付索引保留双方及 main 记录。历史验证仍属于各自制品。

## 验证

预检、构建和最终一次完整回归进行中。原始日志在 `runs/table-scheduling-integration/`。Hudi 在主目录重新 bootstrap JDK 17/Hudi 1.0.2 runtime 与独立 oracle，不借用源 worktree 启动器。

平台限 macOS ARM64、本地共享目录与回环多进程。不代表 Linux、物理多机、性能或完整 Spark 兼容；开源表仍无分区、单写者、无跨表事务。
