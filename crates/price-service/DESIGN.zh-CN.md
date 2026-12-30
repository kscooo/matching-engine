# 指数与标记

[English](DESIGN.md) · [配置](example.toml) · [接收方](../price-api/DESIGN.zh-CN.md) · [协议资料](../market-core/DESIGN.zh-CN.md)

## 输入与计算

两台进程按 sample_ms 独立采样。每源一个独立 HTTP GET，按名称和 URL 去重，部署时须确认实际来源独立、标的正确且满足调用限额。整数适配接收单个 JSON 对象 price 和 timestamp_ns。[Binance 最近成交](https://github.com/binance/binance-spot-api-docs/blob/0bdd70b9b4dc52631819a1cb57be5949602e0770/rest-api.md#recent-trades-list) 取 price/time，[OKX 最近成交](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-trades) 取 code=0 下的 px/ts。两个外部适配均要求 limit=1，毫秒乘一百万。报价按十进制精确读入，最多 18 位小数，乘 numerator 除 denominator 后四舍五入到合约整数，半数远离零。负值、零、未来时间、溢出、解析错误和断连剔除。旧时间不能覆盖新样本，同时间不同值也不替换。年龄达到 max_age_ms 即失效。

1. 对剩余报价求非加权中位数，偶数取两中值平均，按双倍值精确比较。相对偏差超过 outlier_bps 才剔除。有效源不少于 min_sources 且至少两个时取按 weight 加权算术平均。中间计算用 i128，舍入同上。
2. 双边有效时先对买卖中点取整。有 5 秒内的成交时取指数、中点和最近成交的中位数作本地参考，避免孤立成交把参考推过中点。无新鲜成交用中点。基差按指数乘 basis_limit_bps 除 10000 向下取整，对称限幅。同步空簿或单边簿贡献零基差，保证首单可用，补齐双边即恢复正常采样。
3. 标记为当前指数加最近 window 个基差的简单均值，均值按上述规则舍入。失去本地同步、指数不成立或采样停顿超过三个周期会清空窗口。预热未满、盘口交叉、计算溢出或无效结果不发布有效标记。有效指数仍可展示。进入降级写告警，连续完整窗口恢复后才能风控使用。绝不单用本所成交。

[OKX 基差](https://www.okx.com/help/ii-mark-price-and-last-price)、[Bybit 定价](https://www.bybit.com/en/learn/trading/last-price-vs-mark-price-in-futures)、[Hyperliquid 指数](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/robust-price-indices) 和 [Binance USDⓈ-M 字段](https://github.com/binance/binance-connector-python/blob/4a34b44f75c38919b5f0e01988727b61146e313b/clients/derivatives_trading_usds_futures/src/binance_sdk_derivatives_trading_usds_futures/websocket_streams/models/mark_price_stream_response.py) 区分指数、标记和成交。此处选用外部加权指数与限幅平滑基差，不引入资金费率预估或其他合约模型。参数是本系统策略。

为[资金费结算](../counter-server/DESIGN.zh-CN.md#资金费与下币清算)单独采集 `premium_ppm`。以 I 为有效指数，取 `(max(买一 − I, 0) − max(I − 卖一, 0)) × 1000000 / I`，按 i128 计算、向零取整，限制在正负一百万。当前本地行情只提供最优价，故按最优价计算，未建模深度冲击。同步空簿或单边簿取零。失去同步、指数无效或盘口交叉时缺失。标记的平滑基差不参与此项计算。

## 发布与补发

每合约用 etcd v3 JSON 网关申请 3 秒租约，原子比较 owner 不存在后创建。创建修订作 epoch。约 600 ms 续约，按请求开始时间保守设本地上限 2 秒，单个请求超时 450 ms。每个样本事务校验创建修订与租约，写 head 和有序待发记录，成功才唤醒最新值订阅。失去资格立即撤下报价。新主读取 head，时间不得倒退。etcd 不可用时暂停发布，禁止恢复到更低的修订号。

独立任务从待发队列顺序读取，最多 64 条，按合约号大端键、合约号余 partitions 投递 Kafka。值为 Price 的 protobuf，previous 头为上一条 epoch 和 seq 各 8 字节大端，新合约全零。幂等生产、acks=all，确认后经相同资格检查删除。失败从 100 ms 退避到 2 秒，history_per_second 限制每合约平均重放速率。接管会重发未确认尾段。短时 broker 故障不影响 Watch。代价是每次发布需要一次 etcd 事务，须配置压缩、容量告警和匹配采样量的吞吐，耗尽配额会停发。不要在待发期间更换前缀、主题或分区数。
