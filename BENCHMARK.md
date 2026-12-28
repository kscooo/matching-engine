# Benchmarks · 压测

[中文说明](./BENCHMARK.zh-CN.md) · [Commands](./README.md#tests-and-benchmarks)

2026-12-26. Three voters on one NVMe host. Median of four 3 s runs. Peak throughput counts successful commands. Times in ms from submission to reply exclude MQ. Each gRPC contract uses one local stream.

## Queue · 本地队列

| 合约/组 · Contracts/groups | 并发 · Clients | 批 · Batch | TPS | P50 | P99 | RSS |
|---|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 256 | 128 | 81,612 | 2.78 | 4.55 | 0.2 GiB |
| 1 / 1 | 8,192 | 4,096 | 962,114 | 8.16 | 10.78 | 1.1 GiB |
| 4 / 1 | 256 | 128 | 77,566 | 2.97 | 5.16 | 0.2 GiB |
| 4 / 4 | 256 | 128 | 94,240 | 2.42 | 4.31 | 0.3 GiB |
| 16 / 4 | 32,768 | 16,384 | 3,161,832 | 9.34 | 18.22 | 3.7 GiB |
| 4 / 4 @ 2,100/s | 256 | 128 | 2,086 | 1.30 | 2.96 | 0.2 GiB |

## gRPC

| 合约/组 · Contracts/groups | 并发 · Clients | Leader TPS | P50 | P99 | Follower TPS | P50 | P99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 256 | 79,900 | 2.86 | 4.62 | 79,177 | 2.89 | 4.62 |
| 1 / 1 | 8,192 | 813,831 | 10.06 | 13.21 | 782,628 | 10.26 | 12.75 |
| 16 / 4 | 32,768 | 2,353,269 | 12.68 | 21.36 | 2,103,654 | 14.35 | 24.31 |

## Recovery

| 快照挂单 · Orders | 之后 · Tail | 切主 · Failover | 重启 · Restart |
|---:|---:|---:|---:|
| 0 | 1,000,000 | 7.7 | 383 |
| 1,000,000 | 640,000 | 7.4 | 606 |
| 1,000,000 | 2,560,000 | 7.4 | 1,300 |

| 挂单 · Orders | MB | 持锁 · Lock | 构建 · Build | 安装 · RPC | 追平 · Catch-up |
|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 20.2 | 101 | 282 | 194 | 396 |
| 5,000,000 | 101.6 | 581 | 1,439 | 1,021 | 1,243 |

Failover measures election to first reply. Restart includes WAL replay. On 2026-12-23, three-replica Kafka 4.4.0 and Redpanda 26.2.2 tests killed or froze the partition leader or restarted two brokers. Delivery paused 4.5–16.9 s without gaps. Matching continued.

Debian 13, Ryzen 9 9955HX, 92 GiB, ext4, Rust 1.100, jemalloc. 5% IOC, rest GTC, cancellations at depth 8 per side, no external sink.
