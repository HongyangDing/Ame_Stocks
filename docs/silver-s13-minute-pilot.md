# S13 未复权分钟线：两日试跑与分盘全量

S13 消费已经归档的 [Massive Minute Aggregates](https://massive.com/docs/flat-files/stocks/minute-aggregates)。
单日 `pilot` 入口只读一个明确交易日和对应的 S7.5 身份，不调用供应商 API。它在
`staging/silver` 内临时写一个 Parquet，校验后清除；**不发布 release，不修改任何上游指针**。

```bash
POLARS_MAX_THREADS=2 OPENBLAS_NUM_THREADS=1 .venv/bin/python -m ame_stocks_api.cli.silver_minute_bars pilot --data-root <data-root> --session 2026-07-09
POLARS_MAX_THREADS=2 OPENBLAS_NUM_THREADS=1 .venv/bin/python -m ame_stocks_api.cli.silver_minute_bars pilot --data-root <data-root> --session 2024-11-29
```

两个进程**串行**启动，使各日的进程峰值内存可以独立测量。报告中的耗时拆为绑定输入、
解压解析、绑定身份与排序、写入、回读与清理。gzip 分块读取，Parquet 分行组写入和验证；
查重和排序只在内存中保留**一个交易日**，并非整条流水线都流式。没有解压 CSV 落盘或第二份
输出副本。

## 一行的含义

- 来源是原始 ticker 的真实分钟记录；保留原始行号、区分大小写的代码、纳秒 UTC 时间、
  未复权 OHLC、小数成交量和交易笔数。不补无成交分钟，不把缺失值换成 0，不与 S11/S12 拼接。
- 正常核心时段是美东 `[09:30, 16:00)`，本次半日市是 `[09:30, 13:00)`。
  核心时段由锁定版本的 XNYS 日历读取；只在对齐的核心时段计算从 0 开始的 `minute_index`。
  盘前从 04:00 起，盘后到 20:00（半日 17:00）止。它们是统一的**分析窗口**，不证明
  任一场所此时可成交。区间左闭右开，窗口外仍保留。
  参考 [NYSE 交易时段](https://www.nyse.com/trade/hours-calendars) 与
  [2024 半日市公告](https://ir.theice.com/press/news-details/2023/NYSE-Group-Announces-2024-2025-and-2026-Holiday-and-Early-Closings-Calendar/default.aspx)。
- 用**同一交易日** S7.5 membership 绑定资产。源分钟键或资产分钟键碰撞时，该组所有行
  保留但不可进入研究子集。缺身份、坏行情、非整分钟/错日或参考窗口外也不进入子集。
  `s13_research_bar_eligible` 不是策略交易许可，更不是当时已知；项目归档可用日、身份
  证据可用日和 S7.5 发布可用日另存。试跑文件不能作为 PIT 发布读取。
- 原始键为 `(session_date, ticker_at_source, bar_start_utc)`；研究键为
  `(session_date, asset_id, bar_start_utc)`。按资产、时间、ticker、原始行号排序，
  无资产行放在最后；完整来源和身份引用放在文件元数据，不为每分钟复制长路径。

## 验收与容量门槛

校验实际消费的 gzip 字节及 SHA-256，读到 EOF；回读 Parquet 按原始行号核对全部八个
源字段、每一行恰好出现一次、派生字段和顺序。另与既有 Bronze 独立审计对账，不重跑
全市场审计。输出的分时段行数、身份覆盖、重复键、每 ticker 分钟数和成交量可供复核。

容量判断使用两种外推：实测每行字节 × 历史总行数，以及 Parquet/gzip 比 × 历史 gzip
总字节。两天不是统计置信区间。已有规则：数据盘低于 60 GiB 预警，预计低于 40 GiB
不得启动全量；不删除 Bronze、旧 release 或审计证据来腾空间。S14 不在本次范围内。

## 2026-12-02 单盘试跑记录：样本通过，单盘不足

部署版本 `677fff7`。普通日和半日市各在独立进程中串行试跑两次；每次都完成原始八字段
逐行还原，第二次生成的 Parquet 与首次的 SHA-256 完全相同。以下资源数取首次，耗时包含
输入核验、写盘、回读和清理。服务器同期在补 S7.5 日更，试跑以低优先级运行；这不是空载基准。

| 交易日 | 源行 / ticker 数 | 盘前 / 常规 / 盘后行 | 研究候选 / 身份未决行 | Parquet 字节 | 峰值 RSS | 耗时 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-07-09 普通日 | 1,796,905 / 11,713 | 115,510 / 1,618,158 / 63,237 | 1,633,354 / 163,551 | 33,091,219 | 1,022 MiB | 16.27 秒 |
| 2024-11-29 半日市 | 887,834 / 10,078 | 68,481 / 804,385 / 14,968 | 799,550 / 88,284 | 14,983,937 | 758 MiB | 14.61 秒 |

两天合计 2,684,739 行，无丢行、坏行情、非规范时间戳、窗口外行或重复分钟键；251,835 行
身份未决保留但不进入研究子集。全市场分别观察到 390 和 210 个不同的常规分钟槽，并不表示
每只股票都有这么多行。时段行数与从原始 UTC 转美东的独立统计一致；源文件 SHA、总行数和
ticker 数与[既有 Bronze 市场审计](bronze-audit-2026-07-12.md)一致。

- 两天绑定同一个不可变 S7.5 快照（截至 2026-07-23，marker SHA-256
  `d800bb1d83f6c403f112878bec82d5ddf944cc4b787d40cf0cc4df12438c2566`）及各自交易日的身份分区。
- 候选 Parquet SHA-256：普通日 `27eedc71622c10894d8f87e597cc9219d12b69c438e2ce07ddce76ecec07a50e`；
  半日市 `be8bf01bf3cab273d53bb2228d4c122b462c1573277eb80c7a03e296d9047927`。当日临时文件
  峰值就是表中的 Parquet 字节数。试跑后临时目录无残留，无 S13 正式数据或发布指针；
  S7.5、S11 v2 与 S12 指针在本次试跑前后校验值相同。

**磁盘判断。** 截至 2026-07-09，分钟归档含 2,513 个交易日、3,689,316,811 行、
45,506,071,374 字节 gzip。按两天各自的每行字节外推，Parquet 为 **62.3–67.9 GB**；
按 Parquet/gzip 比外推为 **56.0–60.4 GB**。试跑后数据盘可用 **75.57 GB**，扣除 40 GiB
（42.95 GB）保留线，只能新增 **32.62 GB**。即使较低估计也放不下。按样本较高估计，
至少还差约 **35.3 GB** 净可用空间；同卷如能增加 **60 GB** 可用空间，可为估算误差和
日更留余量。以上 GB 均为十进制，开跑前仍须按届时归档和实际可用空间重新核算。

**运行方式。** 单日分块解析、单日排序和回读在两种样本上可行。两次首次试跑分别花了
11.68 和 11.76 秒核验输入，其中包含完整 S7.5 快照；若对 2,513 天重复这个步骤，
光重复绑定就约 8.2 小时。正式构建应每次固定并复用一份不可变快照，每个交易日只按
该日源文件、身份分区和转换规则判断是否重建，不因日更推进全局指针而重做历史。按实测
单行耗时外推，单进程转换、写盘和回读部分约 **2.6–3.3 小时**，不含正式发布和其他负载波动，
不是全量运行承诺。该轮单日试跑没有启动 S13 全量或 S14。

## 分盘 Full：构建、暂停和续跑

不扩容，不迁移 Bronze、Docker 或已有 release。输入固定为独立分钟审计
`full-2026-07-12-v5.json`（SHA-256 `d5a2e03a2c04f9f3fc4157b5499ed14c4f7ed61ca9ad65662b0918613243009d`）
及首次运行锁定的不可变 S7.5 快照。即使上游随后日更，续跑仍读原快照并按每个交易日绑定身份。

| 交易日期（含首尾） | 天数 | 成品位置 | 保留线 | 预估新增 |
| --- | ---: | --- | ---: | ---: |
| 2016-07-11 至 2022-02-28 | 1,420 | 系统盘 `/srv/american-stocks-s13` | 20 GiB | 35.54 GB |
| 2022-03-01 至 2026-07-09 | 1,093 | 数据盘 `/mnt/HC_Volume_106309665/american_stocks` | 40 GiB | 32.70 GB |

这里 GB 为十进制，GiB 为二进制。预估取各日的行数与 gzip 两种样本外推中的较大值，不是上限。
开始/续跑先评估两盘能否承受剩余分区；每天开始前、写 Parquet 的每个数据块之前均复查两盘真实可用空间，
另外预留 16 MiB 给目录和进度记录。任一盘不足即结束本次进程（`paused_space`，退出码 75），
不会靠侵占保留空间或清理其他文件继续。当其他服务也占用磁盘时，这约束的是 S13 自身，不是系统配额。

在部署目录执行以下命令；`build` 只允许这一固定日期范围，一个进程串行处理。先验证边界两日，
再用同一参数启动全量。中断或到线后，只需在空间恢复时重新执行不带 `--probe` 的命令：

```bash
data=/mnt/HC_Volume_106309665/american_stocks
system=/srv/american-stocks-s13
export POLARS_MAX_THREADS=2 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
.venv/bin/python -m ame_stocks_api.cli.silver_minute_bars build --data-root "$data" --system-root "$system" --probe
.venv/bin/python -m ame_stocks_api.cli.silver_minute_bars build --data-root "$data" --system-root "$system"
.venv/bin/python -m ame_stocks_api.cli.silver_minute_bars status --data-root "$data"
```

两盘使用同一相对目录 `silver/schema=v1/market/minute_unadjusted/session_date=…/partition_id=…/bars.parquet`。
每日回读并逐行还原八个源字段，核对当日身份派生值、排序、行数及重复键；成品同盘就位，不产生第二份拷贝。
数据盘的 `manifests/silver/s13/minute_unadjusted/full-20160711-20260709-v1/` 保存一个逐日进度库：
只登记已验证的完整分区。续跑复核已登记文件的大小、SHA 和 Parquet 行数，不重新转换它们。
若中断在就位与登记之间，只补验原文件，不覆盖它。输入或已登记成品不符则报错，不通过清理或降级掩盖。
全部 2,513 日都通过后才生成 `FULL_READY.json`，按日给出盘符、相对路径、SHA 和质量统计。
该清单是构建结果，不是对外发布；本命令不写任何 `CURRENT` 或启动 S14。

### 2026-12-02 部署验收

不扩容。再次核对文件路径、占用和使用状态后，只删除已完成语义审计的临时 SQLite（2.38 GB），
以及最后一条记录也已超过 30 天的 78 个已归档系统日志（3.54 GB）。另外 18 个日志文件保留。
随后系统盘可用 55.23 GiB，数据盘可用 72.40 GiB；分盘前未移动 Docker、Bronze 或任何已有 release。

部署的构建版本为 `cf5a3b9`。两天的原始行与 Parquet 逐行一致，成品实际位于不同设备；
第二次执行 `--probe` 复核同一快照和成品，新增 **0 天**。试跑前后 S7.5、S11 v2、S12 权威指针哈希一致。

| 边界日 | 盘 | 行数 | ticker 数 | Parquet 字节 | SHA-256 |
| --- | --- | ---: | ---: | ---: | --- |
| 2022-02-28 | 系统 | 1,681,773 | 11,018 | 27,167,209 | `62e9e18598b21eeda713416df0efdeccab1cfa70951b6fd11c913c6815df7237` |
| 2022-03-01 | 数据 | 1,712,056 | 11,050 | 27,882,144 | `5e3f37ccc0c5471614dcb4eb83c526693822345a0acdec2cda61868832746bbd` |

北京时间 19:28 启动全量后台任务 `ame-s13-minute-full-20160711-20260709.service`；
启动不表示全量完成。以只读 `status`、以及完成后生成的 `FULL_READY.json` 为准。
