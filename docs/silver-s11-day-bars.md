# S11 unadjusted Day Flat File bars

S11 把 Massive `day_aggregates` Bronze 转成按交易日分区的未复权日行情。它只负责保存 provider
观察、解码时间戳并连接 S7.5 身份；不会应用 S9/S10 公司行动、不会覆盖 S12 REST 日线，也不会
启动 S12 或 S15。

## 单一运行入口

```bash
ame-silver-day-bars build --data-root <data-root>
ame-silver-day-bars verify --data-root <data-root>
```

`build` 验证全部 Day Flat File manifest、gzip SHA 和固定 S7.5 marker，然后逐日生成或复用内容寻址
Parquet。`verify` 再从 release 固定的旧源和旧身份快照逐日重建，逐值比较，不需要 preview、Full、
Publish 或额外审批链。

完成标记位于：

```text
manifests/silver/s11/provider_day_flat/S11_DAY_BARS_COMPLETE.json
```

成功状态为 `factor_ready_for_s12`，同时保留 `s12_started=false`。

## 分区与增量更新

物理布局是：

```text
silver/schema=v1/market/provider_day_flat/
  session_date=YYYY-MM-DD/
    partition_id=<source-and-identity-content-id>/bars.parquet
```

每个交易日只有一个当前 release 选中的 `bars.parquet`。`partition_id` 同时绑定：

- exact Bronze manifest 与 gzip artifact；
- 当日源 ticker 实际命中的 S7.5 alias slice；
- schema contract 与转换算法。

新增 Bronze 日期后仍执行同一条 `build`。程序会顺序扫描输入，但已有日期只要源对象和实际相关
identity slice 未变，就复用原分区，不重写、复制或重新发布历史 Parquet。身份快照增加未来日期时，
与旧日无关的 alias 变化不会改变旧分区 ID。中断前已经原子写完的内容寻址分区也能在下一次安全
复用；`.tmp` 文件由写入器清理。

S11 release 不把 S9/S10 事件作为行情分区输入。未复权 bar 不应因公司行动快照更新而被全量重建；
S15 才会明确绑定 S9/S10 和 S11。

## 一张表保留 source 与研究子集

每个 Parquet 保留该 gzip CSV 的全部 source row，并以
`session_date:source_sha256:source_row_ordinal` 形成稳定 `source_record_id`。没有另写一份几乎重复的
quarantine Parquet，因此不会把 2,513 个自然分区膨胀成两套文件。

正式 source-row 主键是 `source_record_id`。只有满足
`s11_research_bar_eligible=true` 的条件子集才具有研究键 `(session_date, asset_id)`，且这个条件键被
强制唯一。未解析证券、provider 异常和碰撞行仍保留原 OHLCV、ticker、timestamp 与 QA flags，
但不能进入研究子集。

```text
s11_research_bar_eligible
  = canonical_midnight_et
  AND market_values_valid
  AND source_ticker_key_unique
  AND research_identity_eligible
  AND asset_session_key_unique
```

这仍然只是行情与身份层的必要条件，不是最终交易资格：

```text
final_tradability_eligible
  = s11_research_bar_eligible
  AND security_type_policy
  AND price/liquidity availability
  AND entitlement/corporate-action policy
  AND strategy-specific rules
```

所以 S11 不会因为当天有 bar 就推断 active，也不会因当天没有 bar 推断 delisting、强平或零收益。

## 时间与 availability

以下字段分开保存：

- `source_window_start_ns`：provider 原始 Unix 纳秒，绝不修正；
- `bar_start_utc`：由原值解码的 UTC instant；
- `observed_session_date_et` / `observed_start_time_et`：同一 instant 的美东日期和时钟；
- `session_date`：认证 manifest 声明的市场数据分区；
- `source_capture_at_utc`：本项目实际抓取 Bronze 的时间；
- `source_archive_available_session`：抓取后首个 XNYS open；
- `identity_evidence_available_session`：S7.5 身份证据可用日。

2026 年抓取时间不会回填成 2016–2026 年行情事件日期。历史研究可以使用被明确标记为回顾性归档的
bar，但严格 as-known 模式必须读取 availability 字段，不能假装本项目当时已经持有这份档案。

## 身份与碰撞

Flat ticker 保持 provider 的大小写，不做 upper-case、标点或模糊归一化。只允许 ticker + session
精确命中一个 S7.5 alias interval。状态包括：

- `matched_s7_5_alias`；
- `no_s7_5_alias`；
- `ambiguous_s7_5_alias`；
- `ineligible_s7_5_alias`；
- `before_s7_5_coverage`；
- `after_s7_5_cutoff`。

若同日两个 source ticker 精确映射到同一 `asset_id`，两行都保留、都标记
`same_session_asset_collision`、都令 `s11_research_bar_eligible=false`。程序不会按 ticker 排序、最新
时间、流动性或多数规则自动选择一个。原始碰撞量作为 warning 报告，而
`eligible_asset_collision_rows=0` 是 Critical 不变量。

Day Flat File 包含 ETF、优先股、权证等 S7.5 CS 研究 bedrock 未必覆盖的品种。因此未解析 bar 是
可解释的范围差异，不是自动的数据损坏；它们保留为 `identity_unresolved`，不会进入普通股票因子池。

## 已知 provider 时间戳异常

2019-08-12 有 29 行使用 2019-08-13 的美东午夜。S11：

1. 原样保存错误的 `source_window_start_ns`；
2. 将 `observed_session_date_et` 解码为 2019-08-13；
3. 标记 `noncanonical_provider_timestamp` 与 `noncanonical_timestamp`；
4. disposition 设为 `source_quality_quarantine`；
5. 保证这 29 行不能成为 research bar。

不会把时间戳静默改回 2019-08-12，也不会因为这 29 行阻断其余 2,400 多万行。

## QA 阻断边界

以下错误会阻断 release：

- source row 没有被恰好保留一次；
- XNYS 日期区间缺源或缺输出分区；
- eligible 行缺失完整 asset/alias 外键；
- eligible 行仍处于同日 asset collision；
- eligible 行仍有 timestamp、OHLCV、transaction 或 source-key 质量问题。

以下原始事实会计数、保留并 warning，但只要都已 fail closed 就不阻断全市场发布：

- 非规范时间戳；
- 无 S7.5 identity 的品种；
- 原始 same-session asset collision；
- OHLCV/transaction 异常；
- 同一 source ticker 重复。

这种划分保证“原始 collision 数量进入 review”与“任何 collision 都不能进入 eligible 子集”同时成立，
不会按优先级自动消解，也不会让一条已隔离的 provider 异常拖垮整次构建。

## 正式远程发布

2026-09-01 的正式构建已完成，状态是 `factor_ready_for_s12`，并明确记录
`s12_started=false`：

- build ID：`29d4099c0daf1ebd57b03e2dab6a690bbe3f15cb911d0386a9c1c476161008fa`；
- release ID：`508611223c68282f68a8eea08a4266588dd85e4228a87f114289e8d09b802e81`；
- marker ID：`cd327e58556248382b8b0ffef30e9d7653344421992a86fa35f6c2a94dadbd2d`；
- 2,513 个交易日，范围 2016-07-11 至 2026-07-09；
- 24,468,470 个 source row，Bronze gzip 共 478,652,174 bytes；
- 2,513 个 Parquet 共 3,044,568,522 bytes，没有残留 `.tmp` 文件；
- 全量首轮构建耗时 2,587.566918 秒，即约 43 分 08 秒；运行中 RSS 采样最高约
  426 MiB，这只是采样值而不是 allocator 的精确峰值。

身份与研究子集结果：

- 18,073,620 行精确命中 S7.5 identity，identity coverage 为 73.8649372%；
- 18,073,154 行满足 `s11_research_bar_eligible=true`；
- 6,394,850 行无可用 S7.5 identity，全部保留并 fail closed；
- 29 行是已知非规范 provider timestamp；
- 226 个原始 asset collision group 涉及 452 行，全部保留并 fail closed；
- ambiguous identity、无效 OHLCV/transactions、重复 source ticker 均为 0。

所有 Critical QA 都为 0：没有 source row 丢失或重复、没有缺失交易日分区、没有 eligible 行缺
identity、asset collision 或 source-quality failure。Release 总状态为 `warning`，仅来自上面三类已经
隔离的原始事实，不代表 Critical 失败。

正式验证分为三层：

1. build 对每个源 manifest、gzip SHA、Parquet pin、schema、metadata 与逐日 row count 做结构自检；
2. 全量结构 verifier 明确返回 exit 0、stderr 0，并重算 2,513 个分区及 release/marker/QA；
3. 2016-07-11、碰撞日 2016-08-09、29 行时间戳异常日 2019-08-12、末日 2026-07-09
   逐值重建并比较 source、S7.5 slice 和 Parquet，明确返回 exit 0、stderr 0。

一次额外的全历史逐值 replay 已遍历全部日期且未输出 mismatch，但其 SSH channel 在进程结束后没有
回收 exit status，因此不把它冒充为正式的 exit-0 证据；正式验收采用上面可复现、状态明确的结构
全量验证和四个固定日期逐值验证。后续常规追加只需要运行同一个 `build`，无需重跑这次 43 分钟的
历史写入，也无需生成 preview/approval 垃圾链。
