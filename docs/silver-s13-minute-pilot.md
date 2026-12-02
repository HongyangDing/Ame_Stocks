# S13 未复权分钟线：先验证两天，再决定全量

S13 消费已经归档的 [Massive Minute Aggregates](https://massive.com/docs/flat-files/stocks/minute-aggregates)。
这个入口一次只读一个明确交易日和对应的 S7.5 身份，不调用供应商 API。它在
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
