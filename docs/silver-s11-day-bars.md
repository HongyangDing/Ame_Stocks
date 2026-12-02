# S11 unadjusted Day Flat File bars

S11 将 Massive `day_aggregates` 转成未复权日行情。Flat Day、REST Daily 和分钟派生行情各自保留
来源与口径。拆股和股息由 S15 接入。

## 运行与读取

```bash
ame-silver-day-bars build --data-root <data-root> --through YYYY-MM-DD
ame-silver-day-bars verify --data-root <data-root>
ame-silver-day-bars verify --data-root <data-root> --release-id <id> --session YYYY-MM-DD
```

`--through` 固定预期末日，缺少该日 Bronze 时构建报错。省略它时，构建覆盖现有日期和已发布历史
范围。所选窗口必须恰好包含全部 XNYS 交易日，每日源文件至少有一条记录。
`verify` 默认逐值重放，可用 `--session` 限定日期，也可用 `--structure-only` 检查固定的文件和 schema。

v2 的发布指针位于 `manifests/silver/s11/provider_day_flat_v2/S11_DAY_BARS_COMPLETE.json`。
每次发布有一份不可变 manifest，指向 `silver/schema=v2/market/provider_day_flat` 下按交易日分区的
Parquet。研究读取使用 `s11_daily_release.open_s11_day_bars` 打开一次 manifest，再用
`read(session, require_identity=True)` 拒绝超出身份就绪范围的日期；检查原始行情可用
`read(session)`。可传 `release_id` 或固定的 `release_artifact` 选版本。
历史 v1 可按原 release ID 读取和验证。
省略版本时先选已完成的 v2，再选 v1。

`raw_through` 是原始行情末日，`identity_ready_from` 和 `identity_ready_through` 是已绑定
逐日身份的交易日区间。行情快于 S7.5 时，末尾行情照常保留，状态为 `identity_pending`；
身份补齐后只重建受影响日期。旧 v2 不改写，根据其已绑定的日分区计算这几个日期。
日期就绪不代表所有股票都合格，研究仍需逐行检查 `s11_research_bar_eligible`。

## 按交易日绑定身份

取固定 S7.5 release 的同日 `universe_daily`，按原始 ticker 精确匹配。
原生合格行使用该日记录的 `asset_id`、`alias_segment_id`、`alias_resolution_version_id`
与证据可用日。注册表冲突行进入未决；缺行、证据不合格或尚未覆盖的日期也保留原行情。
已核准的外部 FIGI 补全从绑定交易日起生效。绑定日校验原 membership 分区及源记录；
以后日期须继续命中同一 ticker、MIC 和 CIK，并且原生 FIGI 与 canonical 身份仍缺失。
该路径以 `external_figi_attempt_id` 关联证据，原生 alias 字段留空。

`s11_research_bar_eligible` 要求原始时间戳为该日美东午夜、OHLCV 与笔数合理、源 ticker 键唯一、
身份链接完整，且同日 `asset_id` 唯一。同一资产出现多条行情时整组隔离。
`active_cs_membership` 用于报告活跃普通股的行情覆盖。普通策略池还需应用临时证券和权益规则，
ANABV 的独立身份在这一层照常保留。

## 日常增量

首次 v2 构建为历史行情建立新的日身份基线。以后 `build` 根据上一版不可变 manifest、日期范围和
当日身份输入决定是否复用。旧日记录先核对文件状态；状态变化时用上一版 SHA 验证，哈希不一致会
停止。源 manifest 与每日身份输入均未变时，旧日 gzip、身份分区和 Parquet 内容无需重新读取。
S7.5 向前追加的一般 alias 续期保留旧日身份分区，因此只处理新日。历史某日身份或源输入更新时，
只重建受影响日期。无变更时返回相同 release。
较大的历史构建可以用 `--workers` 并行处理日期，日常更新默认单进程。

构建采用单写进程和原子 current 指针。读者先固定 manifest，再选择具体日期的 artifact，并验证其
SHA。全量结构验证和逐值重放可独立执行。

## 时间、异常与验证

`source_window_start_ns` 保存原始时间锚，`source_archive_available_session` 保存项目归档可用日，
`identity_available_session` 保存同日 membership 和证据可用日。项目发布可用日从分区完成后的
发布时间、归档和身份证据共同确定。严格 as-known 读取应提供 `as_of_session`。复盘整天行情时，
发布可用日最早落在该行情日之后的交易日。

原始行键为 `session_date:source_sha256:source_row_ordinal`。构建用解析的源记录数对比输出行数。
数值解析失败或非有限值在 Silver 用 null 和 QA 标记表示，原文可从固定的 gzip 源行定位。
2019-08-12 那 29 行保留原始时间戳并排除出研究子集。

## v2 正式发布记录

- Release ID 为 `09b697840c5318d3a355d0eee4f54f11175f127aaadf89a9fbb40be042fcc6f7`。
  Manifest SHA-256 为 `d0c93a964fb116bb74493e60a1d47dc083c4b2dc9c63042166cdc93e43d6a669`。
- 发布于 2026-12-02 04:31 UTC，项目发布可用日为 2026-12-02。首次构建耗时 1,008.23 秒。
- 覆盖 2016-07-11 至 2026-07-09 的 2,513 个交易日，共 24,468,470 行，Parquet 为
  3,043,498,352 bytes。18,073,620 行取得按日原生身份，18,073,154 行进入研究行情子集。
- 活跃普通股有 12,299,220 个源行情行，其中 9,566,091 行通过 S11 研究行情条件。
- Critical QA 为零。29 个异常时间戳、452 条同日资产碰撞行和 6,394,850 条未解析行情
  保留并隔离。真实 S7.5 的 989 条外部补全起于 2026-07-10，已按真实目标分区核验。
  当前 Day Flat File 历史末日是 2026-07-09。
- 正式独立对账耗时 139.04 秒。校验两版所有 Parquet 的 SHA、schema 与行数，对齐全部
  24,468,470 行的原始值，并从同日 S7.5 分区独立核对全部身份链接及研究行情资格。
- v2 的首日、碰撞日 2016-08-09、时间戳异常日 2019-08-12 和末日通过逐值重放。
  v1 的碰撞日、异常日和末日也通过旧口径逐值重放，原 manifest 和 marker 的 SHA 分别与修复前一致。
- 同一生产输入重跑耗时 29.05 秒，复用全部 2,513 个分区，并返回同一 release 和 marker SHA。
- 就绪边界验收复用同一 release。原始行情和身份就绪均截至 2026-07-09，分别用首日、时间戳异常日
  和末日逐值复验；发布指针 SHA 不变。

## v1 正式远程发布记录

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

正式验收以全量结构验证和四个固定日期逐值验证的 exit 0 为准。另一轮全历史逐值 replay 遍历了全部
日期，SSH channel 在远程进程结束后未返回 exit status。
