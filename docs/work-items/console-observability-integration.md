# Web 控制台与常驻服务观测：main 集成

日期：2026-10-23。输入 main `97eb8f9` 与 `codex/console-observability` 的 `4cbb85e82c520ff2408b919c4adfb2874a326f9e`，共同基线 `a6f6530`。用户授权合并、保留 main、解决冲突并验证，不推送；按既定约定清理已合入源分支/worktree。

## 合并与范围

- main 新增的 `fada3bc` Worker 输入预扫描移除及 `97eb8f9` 验证记录完整保留。
- 源分支增加常驻服务 Web 客户端、只读查询观测/来源映射、Worker 每 Attempt 实测计时、服务 PID 和轻量表布局规则接口。
- 没有文本冲突；`tests/worker/local_plan_test.cpp` 同时包含计时/实例围栏和过滤/未使用列/输出违规场景。
- 实际浏览器发现 Task 起止时间只显示毫秒；合并时仅补齐 hour/minute/second 显示选项，保持后端计时与计算语义不变。
- 源 worktree 在检查期间被外部移除，Git 注册也消失；源提交和分支完整保留至本次合并提交，不推断外部删除原因。

## 验证计划与已完成预检

主 C++17 Debug 和独立 C++23 Release 元信息服务构建通过；主构建并发 2，测试串行。模块边界 160 个源码/头、Python 编译、JS 语法、Task 时间格式断言、文档相对链接及差异检查通过。

用整合版本显式部署独立真实 catalog/master/两个 Worker/PG frontend/Web。浏览器确认五个角色实际 PID、Catalog Schema/Location/未分区规则；通过页面提交 SUM 得到精确结果 4233708；执行详情展示三个 Stage/Attempt 与 Worker 实测分阶段耗时。修正后的 Task 起止时间完整显示 HH:mm:ss.SSS。截图及页面状态位于 `runs/console-observability-integration/`；临时浏览器和 fixture 已清理，不停止用户已有服务。

代码、文档及环境预检完成后，对固定制品执行一次主仓库完整 CTest（52 项）及独立元信息服务 CTest（2 项）。最终主仓库 52/52 通过（676.29 秒），独立元信息服务 2/2 通过（1.01 秒），没有测试失败。265 个源码、脚本及构建制品散列在回归后保持一致。源分支历史范围验证不代替合并验证。

命令：`ctest --test-dir build -j 1 --output-on-failure` 与 `ctest --test-dir .deps/metadata-build -j 1 --output-on-failure`。原始日志保存在 `runs/console-observability-integration/main.log`、`metadata.log`；结构化结果见[验证记录](console-observability-validation.json)。合并提交后删除已合入源分支；源 worktree 已不存在，其他开发工作树保持不动。未推送。

## 验证边界

macOS ARM64、本地存储与回环真实进程；未验证 Linux、物理多机或性能容量。不扩展表格式读写支持、Reader/Writer 抽象或持久观测存储。观测接口不续消费租约、不持有结果文件；历史有界且随 master 重启清空。浏览器仅验证桌面视图，不将分支文档的移动端截图当作本次重新验收。
