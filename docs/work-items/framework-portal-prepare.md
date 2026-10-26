# 五条 SQL：Portal 准备复用 adapter 已生成对象

2026-10-26；基线 edf0e78。本轮仅 Q93/Q01/Q14/Q64/Q88 的新旧局部对照，未追加 99 SQL。

## trace 与调用链

前序样本的 Q14 SQL 11.55s 中，Gateway 之外约 3.62s、Master planning 约 2.11s。
源码显示 PortalStart 调用 adapter 得到 wire 后，再 cspark_pg_decode_plan，后者完整 decode、
handle 再 encode、重新求 Schema；Portal 实际只用这次 handle 的字段描述，重编码的 wire 未被使用。

增加成功业务 SELECT 的 PortalStart 单调计时：显式 CSPARK_AQE_TELEMETRY_DIR 非空才读取时钟，
成功准备后向原 PG stderr 日志写一行 CSPARK_PORTAL_PREPARE ns=N，无 SQL、参数或结果内容。
失败/写入分支不出此记录。runner 在单客户端独占 fixture 的实际 SQL 前后提取新记录，
要求每条正好一条，保存 portal_prepare_ns 与 capture count。并发 backend 或漏采会显式报告，
不是通用跨查询追踪协议。旧报告没有此字段，不应当作零。

该计时包括 adapter 生成、codec、wire 复制和 TupleDesc/Slot 准备；不包括之前 PG 分析/初始规划，
不等于全前端时间。它属于 request/Gateway 之外视角内的子区间，不能相加重复计费。

## 最小修改

plan_adapter.c 拆出内部 cspark_pg_adapt_owned_plan，由 PortalStart 直接取得刚生成的 owned
handle，同一 PG_TRY/PG_FINALLY 内复制原 canonical wire、读取已确定 Schema、建立原 TupleDesc，
最后释放 handle。删除仅为读取 Schema 而产生的额外 BoundPlan decode+encode+Schema 重验。

原函数 cspark_pg_adapt_plan 仍按相同规则返回 wire 并释放对象，供 compile/EXPLAIN 等使用。
INSERT runtime 仍走该 wire 路径；其原 query wire→INSERT handle→最终 wire 的步骤保留。
函数 EXECUTE/关系权限重检、实际参数转换、输出签名与 labels、wire/codec 规则都不改。
每个 Portal 独立转换，不缓存跨 Portal 的运行对象，不改变首次 Execute 的 read-context refresh。
C++ 异常仍在原 C ABI 捕获，PG API 不在 C++ 栈上执行；PG 分配错误时同样释放 handle。
无 PG core patch、Portal ABI、Task/网络协议或后台执行策略改变。

## 聚焦验证

pg_adapter 1/1 通过（0.11s），直接相关 resident --case duplicate-labels 通过：
10 组 SQL 的原始返回/statement Describe/Portal Describe/Execute 对照、缓存 Portal、Unicode 与重复
列名、游标、可失败表达式零交付和歧义拒绝。该场景不是完整 resident 生命周期回归。
证据 runs/framework-portal/adapter-test.log、portal-test.log；后者引用原验收目录及 JSON。
INSERT/崩溃恢复未新增整套验证，未声称覆盖；runtime 写入路径保留原流程。

两轮同数据/原始 SQL/来源类型/runner/master-worker binary、相同 timeout 与两个单槽 Worker，
AQE off、SF0.01、Debug/macOS ARM64。仅 PG 模块不同。
两轮均 5/5 精确正确，无失败/超时，BoundPlan 字节与任务数相同，Portal 计时每条一份，
Worker Attempt 日志与前后计数器无缺采；冻结 binary/module/runner 在测试和优化后测量后核对。

| SQL | Portal prepare 前→后 s | SQL 前→后 s | Worker execute 前→后 s |
|---|---:|---:|---:|
| Q93 | 0.025688→0.014405 | 0.657906→0.696932 | 0.101677→0.105143 |
| Q01 | 0.075920→0.044019 | 1.511329→1.334330 | 0.219723→0.178213 |
| Q14 | 0.840765→0.527444 | 14.727498→11.709563 | 1.934417→1.279856 |
| Q64 | 0.547737→0.230676 | 8.778207→6.736540 | 1.780721→1.261162 |
| Q88 | 0.255914→0.173736 | 4.423622→4.471742 | 0.529895→0.569235 |

目标准备阶段五条都下降；SQL 总时间 Q93/Q88 略升，其他路径/Worker 也有波动。
不能把全部端到端变化归因于局部修改或宣称稳定速度提升。

## 余下定位

优化后 Q14 Master planning 2.062s，Gateway 之外 3.307s，其中 Portal prepare 0.527s；
余下约 2.779s 包含 PG 分析/初始规划、Gateway 构造解码及其他边界，尚未细分，不能直接称 PG
规划耗时。Q64 对应 Master 0.636s、Gateway 之外 1.723s、Portal prepare 0.231s。
下一步应细分这些边界并追踪 Master 中的关系优化/局部图构造/重复校验，不扩大 SQL 集合。

原始证据：runs/framework-portal/{baseline-off,optimized-off}/report.json、query-cycles.json/md、
frontend/postgres.log、telemetry/；comparison.json/csv 为逐项比较；baseline binary/module 在
artifacts/baseline，摘要在 frozen-sha256.json。
