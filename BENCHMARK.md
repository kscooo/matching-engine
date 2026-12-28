# Benchmarks

[简体中文](./BENCHMARK.zh-CN.md) · [Commands](./README.md#tests-and-benchmarks)

2026-12-26. Three voters shared one host and one NVMe drive. Throughput and latency are medians of 4 runs of 3 seconds each. TPS counts successful commands. Latency covers submission to reply, excluding MQ acknowledgments. Each contract used one local stream in the gRPC test.

## Local queue

| Contracts / groups | Concurrency | Batch limit | TPS | P50 ms | P99 ms | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 256 | 128 | 81,612 | 2.78 | 4.55 | 0.2 GiB |
| 1 / 1 | 8,192 | 4,096 | 962,114 | 8.16 | 10.78 | 1.1 GiB |
| 4 / 1 | 256 | 128 | 77,566 | 2.97 | 5.16 | 0.2 GiB |
| 4 / 4 | 256 | 128 | 94,240 | 2.42 | 4.31 | 0.3 GiB |
| 16 / 4 | 32,768 | 16,384 | 3,161,832 | 9.34 | 18.22 | 3.7 GiB |
| 4 / 4 @ 2,100/s | 256 | 128 | 2,086 | 1.30 | 2.96 | 0.2 GiB |

## gRPC

| Contracts / groups | Concurrency | Leader TPS | P50 ms | P99 ms | Follower TPS | P50 ms | P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 256 | 79,900 | 2.86 | 4.62 | 79,177 | 2.89 | 4.62 |
| 1 / 1 | 8,192 | 813,831 | 10.06 | 13.21 | 782,628 | 10.26 | 12.75 |
| 16 / 4 | 32,768 | 2,353,269 | 12.68 | 21.36 | 2,103,654 | 14.35 | 24.31 |

## Recovery

| Orders in snapshot | Orders after snapshot | Failover ms | Restart ms |
|---:|---:|---:|---:|
| 0 | 1,000,000 | 7.7 | 383 |
| 1,000,000 | 640,000 | 7.4 | 606 |
| 1,000,000 | 2,560,000 | 7.4 | 1,300 |

| Resting orders | Snapshot MB | Lock held ms | Build ms | Install RPC ms | Voter catch-up ms |
|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 20.2 | 101 | 282 | 194 | 396 |
| 5,000,000 | 101.6 | 581 | 1,439 | 1,021 | 1,243 |

Failover measures time from election to first reply. Restart includes WAL replay. On 2026-12-23, we tested Kafka 4.4.0 and Redpanda 26.2.2 with 3 replicas each. Killing or freezing the partition leader or restarting 2 brokers paused delivery for 4.5–16.9 seconds. Matching continued without gaps in reports.

Debian 13, Ryzen 9 9955HX, 92 GiB, ext4, Rust 1.100, jemalloc. About 5% of new orders were IOC, the rest GTC. Each task began canceling at 8 orders per side. The load test used no external sink.
