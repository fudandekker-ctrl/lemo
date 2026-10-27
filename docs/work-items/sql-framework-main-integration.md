# SQL框架优化与Q14/Q64墙钟分解 main集成

日期：2026-10-27。main基线`2197639`，来源`codex/sql-framework-overhead`截至`d970035`，共19个提交。来源包含当前main，本次无冲突快进；合入后运行源码、构建定义及测试与来源最终提交完全一致。仅增加本集成记录及状态索引，不新增优化。

## 合入范围

异步完成唤醒与同轮状态续发、私有持久Attempt请求/预留所有权、原子FIFO容量前置门禁、来源解码复用、输入描述栈RAII及失败连接诊断；另有来源RPC完成唤醒、PG/Gateway/Master/Worker分段观测、区间并集及SQL互斥墙钟分析。保留main的19种类型、LocalPlan v45、Hash/Range、四项窗口/Join能力和AQE策略。恢复记录格式、输出权威、持久化模型及fsync顺序不由本轮重新设计。

## 来源验收核对

- [SQL框架优化](framework-sql-overhead.md)：五条代表SQL、三个交错pair，30/30请求精确正确；首次42项范围41通过，LAG版本断言修为main既有v45后单项通过。最后准确制品的Master/网络/六类resume/typed recovery/immutable_file范围24/24通过（148.57秒），其余未变路径复用证据。
- [来源RPC唤醒](framework-source-rpc-latency.md)：25项最终覆盖，首次20项通过，记录为休眠影响的5项原超时复验5/5通过；保留两次结果，不改写首次运行。旧候选Q88连接失败原因未确认，最终有效样本没有重现不等于已修复该故障。
- [Q14/Q64分解](q14-q64-framework-breakdown.md)：逐条读取三轮共6个候选report，全部ordered_equal；逐样本SQL互斥分项和等于该次SQL墙钟。已校验manifest内9个冻结文件SHA-256，保留候选binary/module、原始trace及运行/汇总脚本。来源stage_statistics/master_control/pg_gateway 3/3及pg_resident 1/1通过记录已读取。

性能与归因限SF0.01、Debug、AQE off、macOS ARM64同机双单槽Worker，不证明Linux、物理多机、Release或AQE-on收益。Worker执行累计、活跃并集及互斥SQL分项不能混加，也不能把所有未归属时间叫纯CPU浪费。代表样本及全部样本均保留。

## 本次检查

用户明确“不用跑测试”。本次构建通过，模块边界219文件、三个Python脚本语法、测试注册74项及文档/差异静态检查完成；CTest仅预览，不执行测试、脚本self-test、SQL、性能回放或恢复。本次按源码一致性及来源验收复用交付，不宣称main重新通过完整回归，不消除历史未复验风险。

## 原始证据保留

来源runs约5.9GiB已完整保留：framework-sql、framework-followup、framework-status、framework-breakdown及关联fixture移入main runs原同名位置；与main重名的console另存runs/sql-framework-main-integration/source-runs/console，不覆盖原目录。来源build约1.2GiB保存在runs/sql-framework-main-integration/source-build，仅为复现制品证据，缓存中的原绝对路径不是新部署。源码由Git提交追溯，原报告/脚本中的绝对checkout路径不重写。

[来源核对摘要](../../runs/sql-framework-main-integration/source-evidence-check.json)、[迁移映射](../../runs/sql-framework-main-integration/preserved-artifacts.json)、构建日志与注册快照位于同目录。Q14/Q64代表trace仍位于runs/framework-breakdown/q14-median-sql-trace.json及q64-median-sql-trace.json；原始逐Task/PG/Gateway/Master/Worker日志、oracle/actual、参数/监测记录、失败/废弃样本和冻结制品均保留。

确认完整合入、来源工作区干净且没有使用其路径的进程后，清理已合并来源分支/worktree；其他活跃/未合入分支、worktree和stash保留。合并只在本地，不推送。
