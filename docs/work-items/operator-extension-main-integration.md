# 算子扩展 main集成

main基线`aed2eb9`，来源`codex/operator-extension`截至`26efecb`，四个提交为`e58e99f`（USING/NATURAL JOIN）、`40a8fc8`（纯排名帧）、`564030e`（DISTINCT ON）、`26efecb`（LAG/LEAD）。保留main的19种类型、Hash/Range执行、AQE优化/开关和文档分工。

## 版本与合并

main v40–v44分别对应UUID、BLOB、TIMESTAMP、TIME/TIMESTAMPTZ、窄/无符号整数，其wire布局不改。LAG/LEAD原分支v40重编号为v45；仅v45在rows_frame后增加offset_windows字段，v1–v44继续原main布局。分支旧v40 LAG计划不能直接迁移或混用，须重新编译/生成；不自动把同编号的不同协议解释为有效计划。

同步修改PG adapter版本提升、协议校验/编解码、master新造片段最低版本及参数版本遍历、测试夹具和版本断言。严格AQE比较保留三个参数及方向。19种类型原有准入不变；来源LAG证据只覆盖基线9种类型，不外推新类型组合已验证。两边CMake与resident脚本入口合并，保留类型专项、lag-lead及其正常非private-debug环境。

USING/NATURAL沿PG已绑定Join语义恢复，纯排名帧与帧敏感聚合分别处理；DISTINCT ON沿现有ROW_NUMBER/Filter保留完整首行；LAG/LEAD只接安全参数、RESPECT NULLS及同spec原生窗口。具体语义和差异见[JOIN](join-using-natural.md)、[排名与DISTINCT](ranking-and-distinct.md)、[LAG/LEAD来源验收](lag-lead.md)。

## 验证范围与限制

用户最后明确“不用跑测试了”，覆盖原请求中的聚焦验证。本次不执行CTest、专项查询、恢复或性能测试；仅构建、Python语法、模块边界、注册预览和文档/差异静态检查。来源实际失败及补验记录保留，不改写为本次v45联合验收：LAG主注册首次68/69，收紧前端帧准入及嵌套去重后pg_lag_lead/pg_adapter 2/2补验，90条SQL对照属于原分支制品；metadata 2/2亦为原制品。重编号后的v45编解码、main新增类型和四项功能组合尚未执行验证，也不消除前次main未复验失败。

构建通过；模块边界216文件、Python语法、43处现有本地链接/锚点及差异检查通过。CTest只预览注册74项，类型五项与pg_lag_lead均保留integration标签及正常resident环境；没有执行测试。证据保存runs/operator-extension-main-integration。只做这四个提交的合并与必要版本整合，不新增类型/算子，不推送。目标worktree在开始时已不存在且未登记，完整合入并确认干净后清理已合并分支；其他活跃分支/worktree和stash保留。
