# S8 IPO / listing events

S8 把 Massive IPO 历史快照整理为一张小型 `identity/asset_listing_event` 版本表。它依赖并显式
绑定 S7.5 身份 bedrock，但不修改 S7.5 四表、不扩写 `universe_daily`，也不把今天看到的 IPO 状态
或发行条款伪装成历史 PIT 因子。

## 活动入口

正式构建和复核使用同一个 CLI：

```bash
ame-silver-ipos build --data-root /mnt/HC_Volume_106309665/american_stocks
ame-silver-ipos verify --data-root /mnt/HC_Volume_106309665/american_stocks
ame-silver-ipos verify --data-root /mnt/HC_Volume_106309665/american_stocks --release-id <id>
```

`build` 用 Bronze IPO manifest 和固定 S7.5 marker，只读事件日期对应的 `universe_daily`。
输入未变时只核对固定的 manifest 和输出文件，直接返回现有 release；无需解压重算。
S7.5 仅新增无 IPO 事件的日期时，只核对事件日的分区引用并复用 release。
`verify` 可逐值重放当前或指定 release。新版本独立发布，旧 release 和 Parquet 保持不可变。

## 产物

```text
silver/schema=v2/identity/asset_listing_event/build_id=<build_id>/part-000.parquet
manifests/silver/s8/ipos/daily_v2/builds/build_id=<build_id>/source-observations.json
manifests/silver/s8/ipos/daily_v2/releases/release_id=<release_id>/manifest.json
manifests/silver/s8/ipos/daily_v2/CURRENT.json
```

- Parquet 粒度为一个 `listing_event_id × listing_event_version_id`。同一 provider payload 在多个
  source occurrence 出现时只保留一行，并通过 lineage artifact 保存全部来源。
- `listing_event_id` 由 provider、精确 ticker 和 listing date 生成；完整 source payload hash 定义
  version。原始 payload 另存 canonical JSON，因此未来 provider 增加字段时不会静默丢失。
- 所有版本均保留。只有版本唯一或仅 exchange code 不同时才有资格成为
  `listing_age_representative`。同一资产最多一条代表记录；出现两个不同的已绑定上市日期时，
  该资产的所有记录都保留，但不产生上市年龄输入。
- current marker 只是小型可替换指针；数据、lineage 和 release 均不可变且可由 exact pins 重放。

## 身份边界

S8 用 `listing_date` 和 ticker 精确匹配同日 S7.5 membership，并采用该行原生 alias 版本。
它不使用名称模糊匹配、ticker root、CIK 推断或当前 OpenFIGI 结果反推历史 asset：

```text
research_identity_eligible
  = exact_native_s7_5_membership_on_listing_date
  AND membership.backtest_identity_eligible
```

未覆盖、非交易日、无原生 alias 和身份冲突的事件仍完整输出，但
`research_identity_eligible=false` 且 canonical identity 字段为空。维护中的 external-FIGI
overlay 不会凭空产生历史 alias。

这仍不是最终交易资格。后续 factor reader 使用：

```text
listing_age_candidate
  = research_identity_eligible
  AND listing_age_representative

final_tradability_eligible
  = listing_age_candidate
  AND security_type_policy
  AND price/liquidity availability
  AND entitlement/corporate-action policy
  AND strategy policy
```

`listing_age_days` 或 cohort 不存进每日 universe，而是在 factor 读取 session 时由
`session_date - listing_date` 计算。

## 两条时间轴

- `listing_date` 是 retrospective provider listing fact；它不证明本项目在历史 listing date 当时已经
  知道该记录。
- `source_first_capture_at_utc` / `source_available_session` 记录 Bronze 实际抓取时间和其后首个 XNYS
  open。
- `event_available_session` 不早于 source、S7.5 日身份可用日和 S8 文件完成后的首个 XNYS open。
- `ipo_status`、价格、发行股数和 offer size 的固定范围是
  `retrospective_offer_terms_snapshot_not_point_in_time_v1`；
  `offer_terms_factor_eligible` 在 S8 恒为 false。

因此，latest-reviewed 研究可以明确选择 retrospective listing fact；historical-as-known reader 必须在
`event_available_session` 前 mask 整行，不能回填 availability。

## 会阻断构建的检查

只有会改变研究结果的错误阻断：source bytes/shape 不可重放、event/version 主键重复、eligible 行缺少
唯一 asset/alias、同一 asset 或 event 有多个 listing-age representative、availability 逆序、或发行条款被错误
标成 factor eligible。未决身份数量、provider variant 和价格区间异常只进入 QA review，不因非零数量
阻断整个 S8。

回归测试还覆盖：真实 provider 字段形状及未知字段保留、exact duplicate collapse、字节篡改、幂等、
新增 manifest 生成新 release、歧义 alias fail closed，以及剩余 119 个无 FIGI 情形不能被 external
overlay 静默提升。

## v2 远程验收（2026-12-02）

- Release ID 为 `8d8c371fd94b3485fa2d004561bb7cac931786f0c2bdb5ab1a8cf106c727d12e`，
  发布可用日为 2026-12-02。构建耗时 89.01 秒，独立逐值重放耗时 84.03 秒。
  无输入变化重跑耗时 3.84 秒，返回同一 release。
- 与 v1 的 5,492 条来源行及版本键全量对账一致。1,296 条取得同日原生身份，8 个资产有多个
  矛盾上市日期，保留事件但暂停上市年龄。最终 1,280 个资产各有一条代表记录。

## 历史 v1 release（2026-09-01）

正式远程构建与随后一次幂等复跑均成功：

- source inventory：19 manifests、5,492 observations，日期 2008-12-11 至 2026-07-09；
- source inventory ID：`ca28a3348f59f2412e6ecb6cce77beabaefd847f740a9fdd2bdfb0eed4c31824`；
- input-set ID：`204f03cf80957ece004d1a667b93f64b0e2773218cbdd0f612b878cea0573ad0`；
- build ID：`67a14b319375f0308bf7ddac55d8a0b262a85e56ffed18d389ba70f93da75a0c`；
- release ID：`34060b09bfdb3712f4676bb223a359c89dbbadf0fe494ddf028391ccd937159b`；
- event Parquet：5,492 rows、1,438,934 bytes、SHA-256
  `2ffe9dfaa7eb5620dbcca59975618a432085da2823008eef07f9507667e27a39`；
- current marker SHA-256：`28e4f0289b00a714c244c67f14ef74c300648cf281f6dbd7a33eb9289bad4fc5`；
- availability session：2026-09-01；复跑返回 `reused=true` 且所有 IDs、paths 和 SHAs 不变。

身份结果为 `matched_s7_alias=1,296`、`before_s7_coverage=1,632`、
`unresolved_in_s7=2,564`。因此 listing-age 候选为 1,296；其中 security type 为 CS 且 exchange 为
XNAS/XNYS/XASE 的候选为 913。未决和边界外事件未被 ticker 推断提升。

五项 Critical 指标全部为 0：主键重复、eligible 缺身份、同 event 多 representative、availability
逆序、offer terms 错误提权。两组 exchange-only provider variant 与 Bronze 审计一致。另有 860 条
`low/final/high` snapshot 范围差异作为 Low review 统计保留；它不是 source-integrity 失败，且 S8 对
全部 offer terms 仍写 `offer_terms_factor_eligible=false`。
