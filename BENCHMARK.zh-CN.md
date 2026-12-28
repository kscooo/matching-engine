# 压测报告

[完整双语数据表](./BENCHMARK.md) · [复现命令](./README.zh-CN.md#测试和压测)

2026-12-26，三个投票节点共用一台机器和一块 NVMe。16 个合约分 4 组时，本地队列、gRPC 直连 Leader 和经 Follower 转发的短时峰值分别约为每秒 316 万、235 万和 210 万笔。每轮 3 秒，取 4 轮中位数。只计成功指令，耗时单位毫秒，从提交到回包，不含 MQ。gRPC 每合约一条本机流。

[恢复](./BENCHMARK.md#recovery)表中，切主从重选到首次回包，重启包含重放 WAL。2026-12-23 用 Kafka 4.4.0 和 Redpanda 26.2.2 各三副本，杀死或冻结分区 Leader，或重启两个 broker。投递暂停 4.5～16.9 秒，无缺号，撮合继续。

Debian 13、Ryzen 9 9955HX、92 GiB、ext4、Rust 1.100、jemalloc。新单约 5% IOC，其余 GTC，每侧挂满 8 笔开始撤单，不接外部下游。
