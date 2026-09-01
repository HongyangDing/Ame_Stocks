# S9/S10 corporate-action events

S9/S10 把 Massive `splits` 与 `dividends` Bronze 转成两张事件粒度小表。它们共同绑定同一份
S7.5 身份快照并作为一个原子 release 发布，但不会生成逐日复权因子、不会改写行情，也不会启动
S11 或 S15。

## 单一运行入口

```bash
ame-silver-corporate-actions build --data-root <data-root>
ame-silver-corporate-actions verify --data-root <data-root>
```

`build` 验证完整 Bronze manifest、gzip 页及 S7.5 marker，生成或复用一个内容寻址 release，随后
执行一次精确重放。`verify` 从 release 绑定的旧 manifest 与旧 S7.5 marker 重建两张表并逐值比较。
没有 preview、Full、Publish 三套重复入口，也没有额外审批目录。

完成标记位于：

```text
manifests/silver/s9_s10/corporate_actions/S9_S10_COMPLETE.json
```

成功状态为 `factor_ready_for_s11`，同时保留 `s11_started=false`；S9/S10 不自行启动行情层。

## 输入和输出

当前 Bronze 输入是：

- `splits`：2003-09-10 至 2026-07-09，共 26,337 行；
- `dividends`：2003-09-10 至 2026-07-09，共 710,559 行。

输出是：

```text
silver/schema=v1/corporate_actions/split_event/build_id=<id>/part-000.parquet
silver/schema=v1/corporate_actions/dividend_event/build_id=<id>/part-000.parquet
```

## 正式远程发布

2026-09-01 的正式构建和独立进程复验均已通过：

- build ID：`984342da98853c7bd618f5fb1e67032d4ea28a76c4cc056d0c796365049bace2`；
- release ID：`f3f6df50d6234759da08c8851be755d2fca2ab503734b5476abc286bbc1bdd4a`；
- split Parquet：26,337 行，SHA-256
  `6f862e5019615d5e13874163ecfdf20d4f9ae77e5f2860019a7fc5494c12a450`；
- dividend Parquet：710,559 行，SHA-256
  `0463e235016da50eede0deea0e9652f1149c5d232862c5edfb00c3345bb555f9`；
- completion marker SHA-256：
  `f5a1d9655c10008a13c11ecd3778a233425979f6ce0c72465e660883c1f913ef`。

正式结果包含 2,985 条 split adjustment candidates 和 239,164 条 USD total-return candidates。
所有 Critical QA numerator 均为 0。独立 `verify` 从两个 Bronze manifest 和固定 S7.5 marker 重建
两张表并逐值一致；正式目录只有 completion marker、release manifest 和两张 Parquet，临时文件为 0。

每个 provider event ID 可以有多个 payload version。完全相同的重复抓取折叠为一行并记录 occurrence
数量和集合 digest；存在修订时只选择唯一的最新 capture。若同一最新 capture 出现两个不同版本，
两行都保留但均不自动入选，不通过“最新文件名”、多数或任意排序猜测赢家。

## S9 拆股语义

事件比例只从该行的 `split_from` 和 `split_to` 独立计算：

```text
split_ratio_new_per_old   = split_to / split_from
price_factor_old_to_new   = split_from / split_to
volume_factor_old_to_new  = split_to / split_from
```

例如 1:2 forward split 的新股/旧股比例为 2，历史价格映射到新股份基础的乘数为 0.5，历史成交量或
股份数的乘数为 2。Massive `historical_adjustment_factor` 原样保存为
`provider_historical_adjustment_factor`，只用于回顾性 QA；它不能作为单事件因子再次连乘。

同 ticker、同 execution date 的多个 provider event 继续保持多行。日频 S15 可以对价格因子取乘积；
乘法可交换，因此 S9 不伪造源数据并未提供的日内事件顺序。

## S10 分红语义

`cash_amount` 与 `split_adjusted_cash_amount` 分开保存。后者缺失时保留 `raw_cash_only`，由 S15 结合
拆股链换算，不能把两个字段混成一个无口径的 cash amount。

只有同时满足以下条件的版本才是 `total_return_adjustment_candidate=true`：

1. 它是该 provider event 的唯一最新版本；
2. ex-date 上精确命中一个 S7.5 eligible alias；
3. `currency=USD`。

非 USD 和缺失币种事件仍保留；在 FX policy 存在前不会进入 USD 总收益。所有 distribution type
都保留，`special`、`irregular` 和 `unknown` 不会被伪装成普通季度分红。

`announcement_signal_eligible` 恒为 false。Bronze 只有 declaration calendar date，没有发布时间和
历史 vintage，因此不能用 2026 年抓取的快照制造历史公告信号。ex-date 仍是以后构造已实现总收益的
经济日期；项目抓取时间另存为 `source_available_session`，两条时间轴不混用。

## 身份和可交易性边界

两张表都只用精确 ticker + event date 命中 S7.5 terminal alias interval。匹配状态包括：

- `matched_s7_alias`；
- `before_s7_coverage`；
- `after_s7_cutoff`；
- `unresolved_in_s7`；
- `ambiguous_s7_alias`；
- `ineligible_s7_alias`。

没有唯一 eligible identity 的事件仍输出，但 adjustment candidate 为 false。这里的
`research_identity_eligible` 只是身份层必要条件，不是最终 tradability；S14/S15 仍需结合证券类型、
价格覆盖、公司行动和策略政策。

S9/S10 不修改 S7.5、S8、observed FIGI、asset lifecycle 或 membership，也不以身份缺失触发退市或
强制平仓。

## QA 策略

会阻断构建的只有影响事件计算正确性的错误：

- event/version 主键重复；
- 同一 provider event 选出多个版本；
- 非有限或非正的拆股比例、现金金额；
- eligible 行缺失必要身份键；
- adjustment candidate 与选择/身份/币种规则不一致；
- 分红公告字段被错误提升为历史信号。

下列真实 provider 内容只报告 warning，不阻断整个 release：

- S7.5 覆盖前或未解析身份；
- 同日多个事件；
- 周末 execution/ex-date；
- provider 累计因子与独立事件因子不同；
- 非 USD 或缺失币种；
- declaration/record/pay date 的异常顺序；
- 最新 capture 内存在冲突修订。

这种划分保证已知异常不会让 736,896 行全部失效，同时任何被交给 S15 的 adjustment candidate 都
满足窄而明确的计算合同。

## 后续新增数据

新增完整 Bronze manifest 后再次执行同一条 `build` 命令即可。输入集合不变时精确复验并返回
`reused=true`；输入改变时发布新的不可变 release，旧 Parquet 和旧 manifest 不重写。这个版本化规则
同时覆盖新增事件、完全重复抓取和 provider 修订，不需要重新运行 S7.5 或 S8。
