# TPC-H Q6：首个分布式 SQL 闭环

> 2026-10-22 前端统一说明：本文旧 SQL 能力/复现记录属于历史版本。当前单表 PG 主线明确拒绝 Join、DECIMAL 来源/算术和 INSERT SELECT；底层执行/存储能力保留。当前入口及依赖见 [frontend.md](../reference/frontend.md)。

## 实现

原始 DuckDB v1.4.3 Q6 不改写，经 PostgreSQL AST、自有表达式/类型绑定进入两阶段计划：每个源文件在 Worker 过滤并计算局部 SUM，按全局 NULL 键交换后合并，Coordinator 收集结果。没有将整条查询转交单机执行。

- 类型增加 DATE 与 INTEGER；Parquet 发现、任务/计划编解码和 Catalog 服务 Schema 传输均支持。现有类型编号不变，新编号为 DATE=4、INTEGER=5；旧二进制拒绝未知类型，混合版本部署不受支持。恢复计划使用显式类型名，旧检查点仍可读。
- DATE 字面量接受 `DATE 'YYYY-MM-DD'` 或 `CAST('YYYY-MM-DD' AS date)`，年份限定 0001–9999，绑定时检查闰年/月日；不支持一般 CAST、日期算术、时区或特殊日期值。
- 新增精确 DECIMAL 字面量、乘法和 BETWEEN。当前乘法结果精度为 min(38, p1+p2)，标度为 s1+s2；标度超过 38 在绑定时拒绝，实际数值溢出在执行时拒绝，不自动降低标度。整数参与乘法时显式转为 DECIMAL(19,0)/DECIMAL(10,0)。当前另支持数值加减法，结果标度取两侧最大值，精度为 min(38, max(p1-s1,p2-s2)+max(s1,s2)+1)；不支持除法、指数小数常量或任意表达式投影。宽乘法使用显式宽中间值，防止可表示的结果在较窄中间值中溢出。
- 数值比较采用无损公共 DECIMAL 类型：整数位取两侧最大值，标度取最大值；超过 38 则拒绝。非数值比较仍要求同类型。BETWEEN 降为两个含边界的比较与 AND，只接受当前无副作用表达式。
- SUM 支持整数/DECIMAL 表达式，结果和中间值均为 DECIMAL(38,s)，s 为参数标度；空输入/全 NULL 保留 NULL，超范围由 DuckDB 报错。Q6 乘法参数是 DECIMAL(30,4)，SUM 为 DECIMAL(38,4)。COUNT 仍输出 BIGINT。

本轮未扩展 Iceberg DATE/INTEGER 的读取/写入适配，写入这两个类型会明确拒绝；新增类型首先用于本地 Parquet SQL。Catalog 保存这些类型不等于表格式适配已支持。

## 实测

| 数据 | 行数 | 分区/Worker | 精确 revenue |
| --- | ---: | --- | ---: |
| dbgen SF=0.01 | 60,175 | 1、4 / 2 | 1193053.2253 |
| dbgen SF=0.1 | 600,572 | 1、4 / 2 | 11803420.2534 |

两种规模均拆成三个 Parquet 文件，两轮均使用未修改且 SHA-256 匹配的 Q6。输出类型检查和双向 EXCEPT ALL 通过；两 Worker 均有执行，执行数分别为 3+1、3+4，源拉取字节等于输入大小，Exchange 字节大于零。报告与原始计划在 `runs/tpch-q6-sf001/`、`runs/tpch-q6-sf01/`。这是本机正确性验证，不是 TPC 认证或性能比较。

`network_cluster` 增加 DATE/INTEGER 输入和检查点往返，覆盖 1/4 分区、重复输入、大额小数、日期上下界、折扣上下界、数量边界、NULL、全 NULL 和空文件。前端另检查非法日期、闰年、非法 CAST、超标度乘法、实际算术溢出和不支持的除法；Catalog 服务验证类型传输。

## 复现

先按 README 构建引擎，并按 [能力盘点](tpch-capability.md) 下载固定查询。测试 Python 使用 DuckDB 1.4.3。macOS ARM64 的签名 TPC-H 扩展可按如下方式准备，运行引擎本身不依赖该扩展：

```sh
curl -fL https://extensions.duckdb.org/v1.4.3/osx_arm64/tpch.duckdb_extension.gz \
  -o .deps/tpch-audit/tpch.duckdb_extension.gz
python3 - <<'PY'
from pathlib import Path
import gzip, hashlib
p = Path('.deps/tpch-audit/tpch.duckdb_extension.gz')
data = p.read_bytes()
assert hashlib.sha256(data).hexdigest() == 'f269faba1ac7dbad2a0c7d82870cb9b167b8a5e086510dafae47a9e3b8a9fc34'
p.with_suffix('').write_bytes(gzip.decompress(data))
PY
.deps/iceberg-tools/bin/python scripts/tpch/run_q6.py \
  --extension .deps/tpch-audit/tpch.duckdb_extension \
  --query .deps/tpch-audit/queries/q06.sql \
  --output runs/q6-new --scale 0.01
```

输出目录必须不存在；脚本只管理自己启动的两个 Worker，保留报告/日志/数据。可选规模为 0.01、0.1、1；SF=1 尚未运行。Linux 的生成扩展及本轮新代码运行尚未验证。

## 验证记录

首次聚焦检查的新增 Q6 用例通过，但既有网络取消用例一次超过三秒返回期限；未调整超时或取消代码，后续网络聚焦检查通过，首次超时原因未确定。新增 Catalog 类型测试曾留下未索引快照，触发回收保护；已为该夹具建立引用索引。扩展下载的 urllib 403 属于环境问题，curl 获取并校验、签名加载成功。

最终完整回归 **19/19 通过，136.52 秒**，包括此前出现超时的网络取消用例；日志为 `runs/q6-regression.log`。首次取消超时保留为一次未定位的时序波动，不声称已修复其根因。最终制品摘要及数据验证报告索引为 `runs/tpch-q6-delivery.json`。后续能力与实施顺序由新任务另定，本历史验证不授权 Q1 实施。

## 后续 Git 基线

上述 Q6 验证记录对应历史制品。后续算术扩展已保留在源码中，但不代表 Q1 完成；当前基线验证见 [分支交接记录](../work-items/baseline.md)。
