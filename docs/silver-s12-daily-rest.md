# S12 未复权 REST 日线

S12 从已归档的 Massive Daily Market Summary 生成独立的
`market/provider_daily_rest`。不访问供应商 API、不复权，也不在 REST 日线与 S11 Flat 日线
之间补值或选优。

## 使用

```bash
ame-silver-daily-rest build --data-root <data-root>
ame-silver-daily-rest verify --data-root <data-root>
ame-silver-daily-rest verify --data-root <data-root> --release-id <id> --session 2024-11-29
```

未重装命令入口的部署可以用 `.venv/bin/python -m ame_stocks_api.cli.silver_daily_rest`。
首次历史构建和全量逐值验证可传 `--workers 4`，默认每次仅处理一个交易日。验证可用
`--structure-only` 只检查固定的输入输出、行数和 schema。`--through` 指定必须覆盖的末日。
省略它时只接续已完成的归档，缺失的末尾不补造，内部缺日或不完整来源报错。
本项目归档从 **2016-07-13** 开始；2016-07-11 和 2016-07-12 不创建 REST 分区。

## 行情、身份和时间

- 粒度是一个原始响应行。原样保留合法 OHLCV、可为小数的成交量、原始 `t` 和行序号。
  `vw`、`n` 或 `otc` 缺失时有单独标识；前两个字段为 null，省略的 `otc` 按官方口径
  表示 false。请求和响应都必须是未复权、默认不纳入 OTC 的完整单页。
- `requested_session_date` 来自请求；`provider_window_end_utc` 来自供应商的毫秒时间戳。
  按本项目归档验证，后者是名义美东 16:00。真实日历收盘另存为 `exchange_close_utc`，
  提前收市不会被标成 16:00。收盘前抓取的响应不能当成完整日线。
- 项目归档可用日和 release 可用日独立计算。严格 as-known 读取时
  `open_s12_daily_rest(..., as_of_session=...)` 会拒绝尚未可用的发布。
- 身份只按同日 S7.5 membership 绑定，保留原生 alias 版本或有范围限制的外部 FIGI 证据。
  `s12_research_bar_eligible` 要求合法行情、非 OTC、准确时间戳、唯一 ticker 和资产，
  以及完整身份链。未决、重键和损坏值保留行和来源，排除出研究子集。
  `read(session, require_identity=True)` 拒绝身份层未覆盖的日期。

## 独立对账和更新

S12 固定一个 S11 v2 release，按同日的原始 ticker 比较覆盖、OHLC、成交量和笔数。
只有双方各有一条且对应字段非空的值参与数值比较，比较容差沿用 Bronze 双产品审计。
缺对照日或双产品数值差异只影响诊断，不影响任一产品的原始值或身份资格。全日 REST VWAP
也不能替代 09:30–10:00 的执行窗口 VWAP。

新分区由 Bronze manifest 和同日身份引用决定。只有 S11 对照变化时，只重算受影响日的
比较结果，不重写 REST Parquet。无变化时无需重读历史响应或身份数据，返回同一个 release。
每次发布的验收摘要记录原始和身份就绪末日，以及对账覆盖和各字段的差异数。

```text
silver/schema=v1/market/provider_daily_rest/session_date=<date>/partition_id=<id>/bars.parquet
manifests/silver/s12/provider_daily_rest/releases/release_id=<id>/manifest.json
manifests/silver/s12/provider_daily_rest/CURRENT.json
```

## 2026-12-02 正式发布与验收

- Release ID 为 `ada30bba4737351b7e31ed42d2aa01ad7a7a891e1f596706476f4941c079a509`，
  manifest SHA-256 为 `43b9e989672b7d1cee28f4a052681d4e314a765341c4febec140a930c05b61da`，
  发布可用日为 2026-12-02。
- 覆盖 2016-07-13 至 2026-07-09 的 2,511 个交易日，共 24,460,838 行。
  18,072,915 行具有同日身份；452 条同日资产碰撞行排除后，
  18,072,463 行进入研究子集。无丢行、无非规范 REST 时间戳。
- VWAP 和笔数各缺失 143,676 行，保留 null。与 S11 有 24,452,482 个共同 ticker-day，
  REST 独有 8,356 个，Flat 独有 64 个。成交量有 8,643,243 个差异，不能在因子输入中混用。
- Parquet 共 3,248,525,446 bytes。构建耗时 419.89 秒，独立全量逐值复验耗时
  482.65 秒；原 Bronze 双产品审计的覆盖、可比字段数量和各字段差异数全部重现。
- 无输入变化时重跑耗时 5.84 秒，复用全部 2,511 个分区和同一 release，不重算对账。
  S11 与 S7.5 当前指针的校验值不变。

参考 [Massive Daily Market Summary](https://massive.com/docs/rest/stocks/aggregates/daily-market-summary)。
