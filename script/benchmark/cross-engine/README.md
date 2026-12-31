# LakeSoul 跨引擎基准

五个场景，两张榜：**比表格式**（所有格式都由同一个 Spark 读取）和**比整套系统**（每个引擎走自己的查询路径）。LakeSoul 同时出现在两张榜上。

| 场景 | 脚本 | 系统 | 主指标 |
|---|---|---|---|
| A 主键更新 | `lsb/upsert.py` | 5 种 Spark 格式，LakeSoul / DuckLake / Doris / Lance 原生 | 更新吞吐；第 10 轮后的查询耗时 |
| B TPC-H 衍生查询 | `lsb/tpch.py` | 同 A | 22 条查询热跑时间的几何平均 |
| C 向量检索 | `lsb/vector.py` | LakeSoul、Lance、Doris、pgvector | recall@10 ≥ 0.95 时的 QPS |
| D 全文检索 | `lsb/text.py` | LakeSoul、Lance、Doris | nDCG@10、Recall@100、P99 |
| E 主键点查 | `lsb/lookup.py` | 同 A | P99 |

结果逐行追加到 `$LSB_RESULTS/<track>.jsonl`，`LSB_RUN_ID` 区分每一次重复。

## 运行

```sh
cd script/benchmark/cross-engine
./run.sh prepare smoke          # 或 formal
./run.sh repeat smoke-1 smoke   # 先跑一遍小规模，确认每个系统都能跑通
./run.sh repeat formal-1 formal # 正式规模，重复三次：formal-1 formal-2 formal-3
./run.sh report /opt/lsbench/report formal-1 formal-2 formal-3
```

规则：

- 同一时间只跑一个系统。`run.sh` 会按系统启停 LakeSoul 端点和 Doris；手工运行时也要这样做，16 GB 内存放不下两个引擎。
- 正式规模：A 为 1000 万行底表加 10 轮、每轮 100 万行（80% 更新）；B 正式跑 SF10，SF1 只用于试跑；C 为 SIFT-1M 与 Cohere-1M，各 1000 条查询；E 在 A 最后一轮留下的表上点查。
- 每次重复之间不要改脚本。某个系统失败时记录失败，继续跑其余系统，不要为了让它通过而改查询或参数。
- 默认参数上主榜。调优结果用 `--variant` 单独跑，报告里单独列出。
- 小规模（smoke）的耗时不能引用，数据太小。

## 口径说明

- 正确性优先：每条查询都和参考答案比对（A、E 用生成数据时算出的答案，B 用 DuckDB 在同一份数据上算出的答案，并与 LakeSoul 仓库中的 TPC-H 答案核对过）。答案错误或执行失败的系统列出但不排名。
- 判定：差距小于 10%，或小于各次重复之间的波动，记为“持平”。冷跑（清空页缓存后的第一次）和热跑分开列出。
- B 组所有系统都建成无主键的追加表，只测扫描、连接和聚合；合并路径由 A 组覆盖。查询源自 TPC-H，结果不是 TPC 官方结果。
- C 组沿用 VectorDBBench 的数据集和场景，但由本目录脚本驱动。Cohere 向量先归一化，统一用 L2。每个引擎扫描一组检索参数，报告取达到 recall 0.95 的最便宜一档。
- Doris 的数据在本机磁盘，其余系统在同一个对象存储上。
- E 组 Spark 系统只测单客户端、十分之一的键数，因为每个键一次 Spark 作业，测到的主要是调度开销。
- LakeSoul 4.1 默认文件格式是 `vortex-compact`；`--variant parquet` 用于和以 Parquet 为主的格式对齐。LakeSoul 原生路径没有用户触发的合并，合并由 Spark 路径覆盖。
- 已知问题：LakeSoul Spark 读取路径在下推 `LIKE '%…'` 过滤条件时失败（`parse binary string failed`），B 组 q02、q09、q16、q20 因此失败。这是被测系统的结果，照实记录。
- 已知问题：Doris 4.2 不支持 `AS 别名 (列名, …)` 这种派生表列名写法，B 组 q13 因此失败。同样照实记录。
- 临时措施：LakeSoul 4.1.0 在向量检索中丢失索引读租约时，基准脚本对同一条查询重试一次。这不是引擎修复。引擎侧的重试在另一个拉取请求里，当前正式测试用的仍是未修补的 4.1.0。
- 已知问题：LakeSoul 的 SQL 向量检索带高选择性过滤时不会补足被过滤掉的候选行。小规模试跑中 `label < 1`（约 1% 的行）的查询大多返回不足 10 行，recall 停在 0.64 左右，调高 `nprobe` 和 `exact_overfetch` 都没有改变。报告用 `short` 记录返回不足 k 行的查询数。
