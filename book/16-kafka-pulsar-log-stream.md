# DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶

> **一句话**：分布式流存储把随机状态变更转为只追加的分区顺序日志，靠动态同步副本集（ISR）与 OS 页缓存零拷贝兼得毫秒级延迟与 `GB/s` 级吞吐；但漏配 `min.insync.replicas` 或放开脏选主、百 `GiB` 回溯突破页缓存水线、单条慢 RPC 越过 `300 s` 触发重平衡，都会使其退化为静默丢数、写尾延迟百倍升高与消费活锁。
>
> 🎯 **这篇文档解决什么问题**：流存储最常见的四类线上故障是——三副本集群配了 `acks=all` 却保留默认 `min.insync.replicas=1` 或误开 `unclean.leader.election.enable=true`，掉电切主后已确认事件静默丢失；离线任务从 `120 GiB` 历史位点全速回溯，越过 `64 GiB` 页缓存热窗口，冷盘读驱逐热页把在线 Produce p99 从 `3 ms` 拖到 `400 ms`；消费组沿用 Eager 全量吊销或默认拉 `500` 条遇慢调用超 `300 s`，陷入“踢出组→提交失败→重拉”死循环；单分区热 Key 倾斜或扩缩容搬迁 `TB` 级历史段占满单盘。本篇拆解 Kafka（含 KRaft 与 KIP-405 分层存储）及 Pulsar/BookKeeper 机理，用 `arith.py` 复算页缓存水线与追赶时长，给出 12 步止血规程。
>
> 使用方式：第 1 章剖析 ISR 动态法定人数、`HW` 与 `Leader Epoch` 截断及零丢数矩阵；第 2 章拆解顺序段、`sendfile` 零拷贝与冷读污染算术；第 3 章推演速率配额、KRaft、S3 分层与 BookKeeper 存算分离；第 4 章拆解增量重平衡、`300 s` 活锁、死信队列（DLQ）与热键打散；第 5 章复盘形式化验证与公开故障案例。线上告警直翻第 6 章执行 12 步清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **`RF=3` 集群须配齐 `acks=all`、`min.insync.replicas=2` 与 `unclean.leader.election.enable=false` 才兑现 `RPO = 0`**。保留默认 `min.insync.replicas=1` 时，两从掉出 ISR 后退化为单副本孤岛直返 [[4]](https://kafka.apache.org/documentation/#brokerconfigs)；放开脏选主则允许落后非 ISR 副本升主抹除已提交位点 [[18]](https://aphyr.com/posts/293-jepsen-kafka)。
- **纯高水位（HW）截断存在一轮 Fetch 滞后窗口，须靠 KIP-101 `Leader Epoch` 与幂等序列（`PID + Seq`）防丢防重**。`OffsetsForLeaderEpoch` 让重启或切主副本按任期权威末端对齐 [[6]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/67634337/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation)，幂等生产者拦截 `max.in.flight <= 5` 管道化重试乱序与双写 [[7]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)。
- **高吞吐关键在于“热尾全命中页缓存 + `sendfile` 零拷贝 `0` 磁盘读”，积压越过水线即拖慢写尾延迟**。写入 `200 MiB/s`、`64 GiB` 页缓存仅驻留最近 `328 s`；从 `120 GiB` 位点以 `500 MiB/s` 追赶（`410 s`）会换出热页，按图 5 的示意工况令 Produce p99 从 `3 ms` 升至 `400 ms` [[3]](https://kafka.apache.org/documentation/#design)。
- **消除冷读污染与 `TB` 级搬迁靠两条路线：Kafka KIP-405 S3 分层 + 流量配额，或 Pulsar + BookKeeper 双盘分离**。KRaft 支撑百万级分区 [[10]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/123898922/KIP-500+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)，KIP-405 将冷段卸载至 S3 [[9]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97554472/KIP-405+Kafka+Tiered+Storage)；BookKeeper 物理分离 Journal WAL 盘与 `Ledger` 盘实现扩容 `0` 搬迁 [[15]](https://dl.acm.org/doi/10.1145/2433140.2433144)。
- **消费端拥塞主因是 Eager 全量吊销与 `poll()` 越界活锁**。切换 `CooperativeStickyAssignor` 或 KIP-848 可将 `12` 分区扩容时的 `45 s` 全局冻结压至未迁分区 `0 ms` 停顿 [[12]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103090108/KIP-429+Kafka+Consumer+Incremental+Rebalance+Protocol)；把 `max.poll.records` 压至 `50` 加 `3` 次转 `DLQ` 可消除超 `300 s` 踢出死循环 [[11]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/63406974/KIP-62+Allow+consumer+to+send+heartbeats+from+a+background+thread)。

本文对应四个数据维度中的复制与共识（ISR、`HW`、`Leader Epoch`、KRaft）与吞吐与放大（稀疏段索引、页缓存热窗口、冷读污染），并联动持久与事务（多副本内存持久性、`PID + Seq`、Outbox，见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-09](./09-2pc-saga-outbox.md)）和分片与恢复（热键打散、增量重平衡、分层扩容，见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-08](./08-etcd-zk-controlplane.md)），上承 [DATA-15](./15-cache-db-consistency.md) CDC 失效总线，下接 [DATA-17](./17-olap-search-engines.md) 分析引擎写入。

![流存储高可靠高吞吐受法定人数、页缓存与消费组四层约束](assets/16-kafka-pulsar-log-stream/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · ISR 水位与零丢数契约 | 配了 `acks=all` 为何切主仍丢数？ | ISR 动态副本集、KIP-101 `Leader Epoch`、`PID+Seq` | `min.insync.replicas=2`、禁 `unclean` |
| 第 2 章 · 段索引与页缓存污染 | 为何离线补数把在线写入卡到 `400 ms`？ | `1 GiB` 段、`sendfile`、`arith.py kafka_lag` | `iostat`、`dirty_bytes`、冷读定位 |
| 第 3 章 · 追赶限流与分层存算分离 | 百 `GiB` 积压怎么追？扩容怎样免搬 `TB` 段？ | 字节配额、KRaft、KIP-405 S3、BookKeeper `Ledger` | `consumer_byte_rate`、Tiered Storage |
| 第 4 章 · 重平衡风暴与毒丸隔离 | 发版为何全组停 `45 s`？为何无限重拉同批？ | Cooperative / KIP-848、KIP-62 `300 s` 活锁、DLQ | `CooperativeSticky`、`poll.records=50` |
| 第 5–6 章 · 案例复盘与 Runbook | `UnderReplicated` 或 Lag 升高前 `5` 分钟查哪？ | Jepsen / Cloudflare / Uber 复盘、三路决策树 | `kafka-topics.sh`、消费限速与转储 |

## 第 1 章 · 动态法定人数与零丢数契约：ISR 水位、Leader Epoch 截断、Unclean 选主与幂等序列

机架断电恢复后监控显示仅单节点闪断，下游对账却发现数万条返回过 `RecordMetadata` 成功确认的账务事件丢失——根因是把动态收缩的 ISR 误当成了固定多数派 Raft，忽视了 `min.insync.replicas` 与脏选主开关的退化边界 [[2]](https://www.vldb.org/pvldb/vol8/p1654-wang.pdf) [[18]](https://aphyr.com/posts/293-jepsen-kafka)。

### 1.1 四层流存储底座与 PacificA 风格动态 ISR：为何偏离固定多数派 Quorum

如图 1 所示，流存储可靠性与吞吐受四层约束 [[1]](https://notes.stephenholiday.com/Kafka.pdf) [[3]](https://kafka.apache.org/documentation/#design)：
1. **接入与消费层（客户端侧）**：微批压缩与幂等（`PID + Seq` 防重试乱序）、增量协同重平衡（`Cooperative / KIP-848`）、批次上限与 `DLQ`（防越过 `300 s` 离组红线）。
2. **共识与水位层（防丢与防脏）**：`ISR` 动态副本集（`acks=all + min.isr=2`）、`HW` 高水位边界（消费者仅见已提交位点）、`Leader Epoch`（`KIP-101` 精准截断防分叉）。
3. **页缓存零拷贝（内存快路径）**：`Page Cache` 热尾（`64 GiB` 驻留最近 `328 s`）、`sendfile` 零拷贝（DMA 直推网卡 `0` 磁盘读）、冷读隔离限流（防历史回溯驱逐热写页）。
4. **物理段与分层（持久化底座）**：`1 GiB` 顺序日志段（稀疏索引 $`O(\log N)`$ 定位）、`KRaft` 元数据日志（突破百万分区控制器瓶颈）、`S3 / BookKeeper`（冷段卸载或读写盘分离）。

固定多数派 Raft 容忍 `2` 故障需 `5` 副本（见 [DATA-06](./06-raft-paxos-quorum.md)）。Kafka 官方设计文档称与其实际实现最相近的学术方案是微软 PacificA [[3]](https://kafka.apache.org/documentation/#design)，采用由 Leader 维护的动态同步副本集（ISR）[[23]](https://docs.confluent.io/kafka/design/index.html)：Follower 只要在 `replica.lag.time.max.ms`（默认 `30000 ms`，旧版条数阈值 `replica.lag.max.messages` 已因突发流量误踢从库而废弃 [[4]](https://kafka.apache.org/documentation/#brokerconfigs)）内跟上拉取即留在 ISR。慢节点超时 `30 s` 会被移出 ISR 以免拖慢尾延迟；但若不设底线，全员超时后 ISR 会合法退化为仅含 `{Leader}` 的单副本孤岛。

### 1.2 `RF=3` 持久性契约真值表：配齐三项护栏才兑现 `RPO = 0`

三副本（`RF=3`）跨三机架或三可用区部署时，持久性由 `acks`、`min.insync.replicas`（`min.isr`）与 `unclean.leader.election.enable` 共同锁定 [[4]](https://kafka.apache.org/documentation/#brokerconfigs) [[5]](https://kafka.apache.org/documentation/#producerconfigs)：

![RF=3 下须配齐 acks=all、min.insync=2 与禁脏选主才零丢数](assets/16-kafka-pulsar-log-stream/fig-02.svg)

对照图 2 五组契约：
- **`acks=0`**：写入本地 Socket 缓冲即返，容忍 `2` 节点故障但无持久保证，闪断或队列满时在途批次全丢。
- **`acks=1`**：仅 Leader 写入本地页缓存即返，容忍 `2` 节点有损切主；Leader 在 Follower 拉取前掉电即丢数秒尾部已确认消息。
- **`acks=all + min.isr=1`**（高频伪高可靠陷阱：Broker 默认 `min.insync.replicas=1`）：两从慢盘或抖动掉出 ISR 后，`ISR` 退化至仅剩 `1` 副本仍可接写（容忍 `2` 节点但退化同 `acks=1`），孤岛单副本宕机即丢数。
- **`acks=all + min.isr=2 + unclean=true`**：正常写满 `2` 个 ISR 副本（`1` 节点故障无损）；但若 `2` 个 ISR 副本同挂、落后非 ISR 冷副本率先恢复升主（脏选主），双挂脏恢复会截断抹除已提交位点。
- **`acks=all + min.isr=2 + unclean=false`**（核心流合规基线）：至少 `2` 个异机架 ISR 副本追加成功才确认，`1` 节点故障 `RPO = 0`（宁停不脏）；同时挂 `2` 节点使 `|ISR| < 2` 时拒写抛 `NotEnoughReplicas`（`NotEnoughReplicasException`）。

注意物理刷盘边界：Kafka 默认不对每批消息调 `fsync()`（`log.flush.interval.messages = Long.MAX_VALUE` [[3]](https://kafka.apache.org/documentation/#design)），强开逐条刷盘会大幅折损吞吐（见 [DATA-01](./01-btree-lsm-wal.md)）。依赖多机页缓存不丢数的前提是 `broker.rack` 将 `min.isr=2` 副本跨独立供电回路或可用区打散；若需防范整机房掉电，须跨可用区部署或改用 BookKeeper 独立 Journal 盘组提交 `fsync` [[15]](https://dl.acm.org/doi/10.1145/2433140.2433144) [[19]](https://jack-vanlightly.com/blog/2018/10/2/understanding-how-apache-pulsar-works)。巡检与加固命令：

```bash
# 1. 排查 ISR 缩水（Under-Replicated）分区：下例 Broker 3、1 已掉出 ISR，Partition 7 正拒写保护
$ kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --under-replicated-partitions
Topic: trade-orders  Partition: 7  Leader: 2  Replicas: 2,3,1  Isr: 2

# 2. 锁定核心 Topic 最小同步副本与禁脏选主护栏（切勿因拒写而临时改开 unclean=true）
$ kafka-configs.sh --bootstrap-server kafka-1:9092 --entity-type topics --entity-name trade-orders \
    --alter --add-config min.insync.replicas=2,unclean.leader.election.enable=false
```

### 1.3 高水位（HW）滞后窗口、KIP-101 `Leader Epoch` 精准截断与幂等序列号

定义 LEO（Log End Offset）为副本下一条待写位点，HW（High Watermark）为 $`\text{HW} = \min_{r \in \text{ISR}} \text{LEO}_r`$，消费者仅可见 `<= HW` 边界内的已提交消息。早期纯 HW 截断协议存在 Follower 本地 `HW` 滞后一轮 Fetch 的窗口缺陷 [[6]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/67634337/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation) [[8]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/75978352/KIP-279+Fix+log+divergence+between+leader+and+follower+after+fast+leader+fail+over)：

![Leader Epoch 取代纯 HW 截断，阻断重启与切主时的日志分叉](assets/16-kafka-pulsar-log-stream/fig-03.svg)

如图 3 所示：（1）原主 `Broker A`（`Epoch=1`）与从库 `Broker B` 均写完 `m1`（`offset=10`），双端 `LEO=11`，A 推进 `HW=11`；（2）`m1` 已跨过 `HW=11` 对消费者 C 可见，但 B 本地仍记旧 `HW=10`；（3）B 此刻重启，旧协议按本地 `HW=10` 截断会误删 `m1`，若紧接着 A 宕机、B 升主，`m1` 即丢失。（4–6）KIP-101 引入单调递增任期纪元并在 `leader-epoch-checkpoint` 记录 `(Epoch, StartOffset)`：B 重启后向 A 发 `OffsetsForLeaderEpoch(Epoch=1)`，拿到权威末端 `LEO=11` 从而完整保留 `m1`；若 A 宕机 B 升主（`Epoch=2`），A 恢复后也按 `Epoch=1` 权威末端截断未同步孤儿尾部，配合 KIP-279 [[8]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/75978352/KIP-279+Fix+log+divergence+between+leader+and+follower+after+fast+leader+fail+over) 阻断丢数与日志分叉。

在生产者到 Leader 一跳，KIP-98 [[7]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging) 引入幂等生产者，Kafka 3.0 起默认开启 `enable.idempotence=true` [[5]](https://kafka.apache.org/documentation/#producerconfigs)，为每个批次打上 `64 bit` `PID` 与单调 `32 bit` `Seq`。Broker 缓存每 `PID` 最近 `5` 个批次状态：命中旧 `Seq` 静默去重返回原位点，`Seq` 跳号则拒写报 `OutOfOrderSequenceException`，从而在 `max.in.flight.requests.per.connection <= 5` 并发流水线下保障单分区严格保序不重。跨分区原子流处理则借 `__transaction_state` 与 `COMMIT`/`ABORT` 控制标记，令 `read_committed` 消费者按 LSO（Last Stable Offset）过滤未决事务（首跳库表投递配合 [DATA-09](./09-2pc-saga-outbox.md) Outbox）。

## 第 2 章 · 顺序段文件、OS 页缓存零拷贝与冷积压读污染算术

按 2.2 节的示意工况，单台 Kafka Broker 能以 `0.00 MB/s` 物理磁盘读同时支撑 `200 MiB/s` 写入与 `600 MiB/s` 多组实时扇出，因为 Kafka 深度依赖页缓存与零拷贝 [[24]](https://www.confluent.io/blog/kafka-fastest-messaging-system/)；可一旦离线任务回溯半天前数据，磁盘 `%util` 占满 `100%`，连带把实时写入 p99 从 `3 ms` 拖到 `400 ms`——分水岭全在页缓存热窗口。

### 2.1 `1 GiB` 顺序日志段、稀疏索引二分定位与 `sendfile` 内核零拷贝

每个分区目录按 `log.segment.bytes`（默认 `1 GiB` [[4]](https://kafka.apache.org/documentation/#brokerconfigs)）滚动切分不可变段文件，文件名取 `20` 位基准位移（Base Offset）：

```text
/data/kafka-logs/trade-orders-7/
├── 00000000000000000000.log          # 封存历史段：1 GiB 顺序 RecordBatch 字节流
├── 00000000000000000000.index        # 稀疏位移索引：每 4 KiB 写一条 8 B 相对索引项（mmap）
├── 00000000000000000000.timeindex    # 稀疏时间戳索引：每项 12 B (8 B timestamp + 4 B relOffset)
├── 00000000001048576000.log          # 当前活跃段：唯一接收顺序追加写入的文件
└── leader-epoch-checkpoint           # KIP-101 (Epoch, StartOffset) 映射表
```

1. **`8 B` 稀疏索引 $`O(\log N)`$ 定位**：每累积写入 `4096 B`（`4 KiB`）才向 `.index` 写一条 `(4 B relOffset, 4 B position)`。查询位点时先跳表选段，再对 `mmap` 的 `.index` 二分查找 $`O(\log N)`$ 定位最近物理偏移，最后顺序扫最多 `4 KiB` 命中目标批次（`log.index.interval.bytes` 默认 `4096` [[4]](https://kafka.apache.org/documentation/#brokerconfigs)）；过期回收直接 `unlink()` 最老封存段，零墓碑零写放大（对比 [DATA-03](./03-compaction-gc-stall.md)）。
2. **`sendfile` 零拷贝与堆外驻留**：Broker 将 JVM Heap 压在 `6–8 GiB` 防 GC 停顿，把剩余内存全让给 OS `Page Cache` [[3]](https://kafka.apache.org/documentation/#design)。明文消费调 `FileChannel.transferTo()`（Linux `sendfile()`），将传统 `4` 次上下文切换 + `4` 次拷贝压缩为由网卡 SG-DMA 直接从页缓存把压缩块（`zstd`/`lz4`）推向网卡——全程 `0` 磁盘读、`0` CPU 拷贝（启用 TLS 后 Kafka 不再走 `sendfile`，官方文档写明它不支持内核态 `SSL_sendfile`，块层原理见 [`SRE-System`](https://zyaochen.github.io/sre-system/)）。

### 2.2 【示意】页缓存热尾窗口与冷积压读污染算术：`arith.py kafka_lag` 定量推导

设 Broker 可用页缓存为 $`M_{\text{pc}}`$（`GiB`），总写入吞吐为 $`R_{\text{prod}}`$（`MiB/s`），滞后积压量为 $`B_{\text{lag}}`$（`GiB`），追赶拉取速率为 $`R_{\text{cons}} > R_{\text{prod}}`$（`MiB/s`），则页缓存热尾驻留窗口 $`T_{\text{cache}}`$ 与积压追平耗时 $`T_{\text{catchup}}`$ 满足：

$$T_{\text{cache}} = \frac{M_{\text{pc}} \times 1024}{R_{\text{prod}}}, \qquad T_{\text{catchup}} = \frac{B_{\text{lag}} \times 1024}{R_{\text{cons}} - R_{\text{prod}}}$$

用 `tools/arith.py kafka_lag` 复算写入 `200 MiB/s`、页缓存 `64 GiB` 下的三组工况：

```bash
$ python3 tools/arith.py kafka_lag 120 200 500 64   # 120 GiB 积压全速 500 MiB/s 追赶
pagecache window 328 s, catch-up 410 s (COLD DISK READ)
$ python3 tools/arith.py kafka_lag 32 200 500 64    # 32 GiB 积压仍在 64 GiB 热缓存内
pagecache window 328 s, catch-up 109 s (in pagecache)
$ python3 tools/arith.py kafka_lag 120 200 280 64   # 配额限速至 280 MiB/s（净追 80 MiB/s）
pagecache window 328 s, catch-up 1536 s (COLD DISK READ)
```

![热尾消费全命中页缓存零拷贝，冷积压读盘驱逐热页拖垮写延迟](assets/16-kafka-pulsar-log-stream/fig-04.svg)

对照图 4 拆解工况 1 的级联链条：`64 GiB` 页缓存在 `200 MiB/s` 写入下仅驻留最近 `328 s` 热数据，实时热尾消费组（`Lag < 5 GiB`）全走 `sendfile` 零拷贝 `0` 磁盘读，在线写 p99 仅 `3 ms`；而滞后组从 `120 GiB` 冷段以 `500 MiB/s` 拉取时，在 `410 s` 追赶期内持续触发物理盘冷读与内核预读，换入的一次性冷页驱逐刚写入的热页与 `.index` 页，迫使实时消费与 ISR 复制连环退入冷读，写线程触及内核脏页回写上限同步等盘，令 Produce p99 升至 `400 ms`（示意值）。

### 2.3 线上冷读污染与脏页回写墙的 `5` 分钟取证命令

```bash
# 1. 查物理读带宽：纯热流 Broker 的 rMB/s 应接近 0，下例 497.5 MB/s 印证冷读风暴
$ iostat -xz 1 3 nvme0n1
Device       r/s     rMB/s   rrqm/s  %rrqm  r_await    w/s     wMB/s   w_await  aqu-sz  %util
nvme0n1   3980.0    497.50    120.0   2.93    18.40 1620.0    202.10     24.60   78.20  99.80

# 2. 抓出落后上亿位点扫冷盘的消费组，并检查 Linux 脏页回写阈值
$ kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group etl-backfill-job
$ sysctl vm.dirty_background_bytes vm.dirty_bytes
```

大内存机器若保留默认 `vm.dirty_ratio = 20%`，会攒满十余 `GiB` 脏页才前台阻塞刷盘；生产 Broker 宜统一设置 `vm.dirty_background_bytes = 268435456`（`256 MiB`）与 `vm.dirty_bytes = 1073741824`（`1 GiB`）平滑回写。

## 第 3 章 · 积压追赶隔离、KRaft 元数据日志与分层存算分离架构

百 `GiB` 历史回溯突破页缓存受物理内存容量制约，需靠客户端配额限速与存储冷热解耦（S3 分层或双盘分离）消除冷读污染与 `TB` 级扩缩容搬迁。

### 3.1 【示意】跨过 `64 GiB` 水线的尾延迟跃迁与字节级动态配额限速

固定单机写入 `200 MiB/s`、页缓存 `64 GiB`（`328 s` 窗口），逐步拉大追赶消费组起始积压量，对比本地盘混跑与开启 S3 分层 + 流量限速的 Produce p99：

![消费积压跨过 64 GiB 页缓存水线后，Broker 写 p99 跃升百倍](assets/16-kafka-pulsar-log-stream/fig-05.svg)

如图 5 所示：起始积压在 `8 GiB`、`16 GiB`、`32 GiB` 时全命中页缓存，两条曲线 Produce p99 均为 `3 ms`、`3 ms`、`4 ms`；触及 `64 GiB`（`328 s`）水线时，本地混跑跳至 `18 ms`，跨入 `96 GiB`、`120 GiB`、`180 GiB` 后升至 `185 ms`、`400 ms`、`420 ms`（纵轴上限 `450 ms`）；而开启 S3 分层存储卸载 + 追赶流量限速后，同区间写 p99 稳在 `6 ms`、`9 ms`、`12 ms`、`14 ms`。图 5 是按水线模型绘制的示意曲线，不是实测；KIP-405 附带的实测是另一种工况：每台 Broker 另有 `180 MB/s` 旧数据追赶读时，`acks=all` 生产 P99 不开分层为 `60 ms`、开分层为 `42 ms`（约 `1.5` 倍差距），`acks=1` 两者都是 `10 ms` [[9]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97554472/KIP-405+Kafka+Tiered+Storage)。存量本地盘集群宜配置客户端字节速率配额与补副本复制限流 [[4]](https://kafka.apache.org/documentation/#brokerconfigs)：

```bash
# 1. 对回溯客户端 client.id=etl-backfill 动态限速 80 MiB/s（超速返回 ThrottleTimeMs 延迟回包）
$ kafka-configs.sh --bootstrap-server kafka-1:9092 --alter \
    --add-config 'consumer_byte_rate=83886080' --entity-type clients --entity-name etl-backfill

# 2. 分区迁移或补副本期间，设置 Broker 复制带宽上限为 100 MiB/s 防止占满磁盘
$ kafka-configs.sh --bootstrap-server kafka-1:9092 --alter \
    --add-config 'leader.replication.throttled.rate=104857600,follower.replication.throttled.rate=104857600' \
    --entity-type brokers --entity-name 2
```

### 3.2 KRaft 元数据自举、KIP-405 对象存储分层与 BookKeeper 双盘存算分离

早期 Kafka 依赖外部 ZooKeeper 存元数据（见 [DATA-08](./08-etcd-zk-controlplane.md)），分区达 `20 万` 时切主需分钟级全量加载。KIP-500 KRaft（Kafka 4.0 已移除 ZK 依赖）[[10]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/123898922/KIP-500+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum) 改用内置 `__cluster_metadata` Raft 日志，备用 Controller 内存实时热备状态图，切主缩至毫秒级并支撑百万级分区。数据面解耦则分化出两条路线（图 6）：

![S3 分层与 BookKeeper 双盘隔离均可消除冷读污染与搬迁瓶颈](assets/16-kafka-pulsar-log-stream/fig-06.svg)

1. **① 经典本地盘 Kafka**：`KRaft` 百万级分区，少 `1` 跳使热延迟 `p99 < 5 ms`；但冷热读共享缓存易被污染，扩缩容需跨网搬迁 `TB` 级历史段。
2. **② Kafka + S3 分层（KIP-405，存量升级首选）** [[9]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97554472/KIP-405+Kafka+Tiered+Storage)：活跃热段留本地保热读 `< 5 ms`，封存 `1 GiB` 段异步卸载至 S3（见 [DATA-18](./18-object-storage-ec-cache.md)），冷读直走 S3 独立堆外缓冲不碰本地盘，扩缩容仅迁数小时热数据。
3. **③ Pulsar + BookKeeper（无状态存算分离）** [[15]](https://dl.acm.org/doi/10.1145/2433140.2433144) [[16]](https://pulsar.apache.org/docs/next/concepts-architecture-overview/) [[17]](https://bookkeeper.apache.org/docs/overview/)：无状态 Broker 之下按有界不可变 `Ledger` 分段切分。每个 `Ledger` 按法定人数三元组 `(Ensemble E, Write Quorum Q_w, Ack Quorum Q_a)`（典型如 `(3, 3, 2)`）并发条带化写入 Bookie 池，附带推进 `LAC`（Last Add Confirmed）已确认边界；当原 Broker 故障切换时，新 Broker 先向该 `Ledger` 全体 Bookie 发送 Fencing 请求封存旧段拒绝僵尸写入、确定性对齐 `LAC` 末端后，立即在存活与新扩容的 Bookie 上开启全新 `Ledger` 接写，实现节点扩容与切主全程 `0` 历史数据搬迁 [[15]](https://dl.acm.org/doi/10.1145/2433140.2433144) [[19]](https://jack-vanlightly.com/blog/2018/10/2/understanding-how-apache-pulsar-works)。Bookie 内部还将同步组提交 `fsync` 的 WAL（Journal）专用 NVMe 盘与异步排序落盘的 Entry Log（`Ledger` 数据盘）物理分盘隔离 [[16]](https://pulsar.apache.org/docs/next/concepts-architecture-overview/)，使百 `GiB` 历史冷读完全绕开写事务刷盘队列，代价是比单跳本地写多 `1` 次网络 RPC（热路径延迟约 `5–10 ms`）。

## 第 4 章 · 消费组重平衡风暴、慢调用活锁、毒丸死信与热键倾斜治理

Broker 平稳时，消费端高发的故障是滚动发版引发全组数十秒停消费，或单条慢调用诱发反复重复拉取。

### 4.1 【示意】从 Eager 全量吊销 `45 s` 冻结到增量协同（KIP-429）与 KIP-848

传统 Eager 协议在任一实例进出组时要求全体成员在 `JoinGroup` 前吊销全部分区：

![Eager 重平衡停顿全组 45 s，增量协同将未迁分区停顿压至 0 ms](assets/16-kafka-pulsar-log-stream/fig-07.svg)

如图 7 所示，`12` 分区消费组（`0..11`）在 `t=10 s`（观测轴 `0–60 s`）扩容 `1` 台新实例：Eager 全量吊销导致全组在 `10 s–55 s` 全局冻结 `45 s`，至 `55 s` 才恢复；切换 KIP-429 `CooperativeStickyAssignor` [[12]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103090108/KIP-429+Kafka+Consumer+Incremental+Rebalance+Protocol) 后，未迁移的 `10` 个分区（`0..9`）持续消费 `0 ms` 停顿，仅迁出的 `2` 个分区（`10..11`）在 `10 s–13 s`（`13 s` 恢复）短暂停 `3 s`。配合 KIP-345 静态成员 `group.instance.id` [[13]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87300241/KIP-345+Introduce+static+membership+protocol+to+reduce+consumer+rebalances) 可规避容器秒级重启触发重分片，Kafka 4.0 KIP-848（`group.protocol=consumer`）[[14]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217387038/KIP-848+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) 进一步将分区分配异步下沉至协调器，消除了全局同步屏障。

### 4.2 【示意】KIP-62 后台心跳假象、超 `300 s` 活锁循环、毒丸 DLQ 与热键加盐打散

KIP-62 [[11]](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/63406974/KIP-62+Allow+consumer+to+send+heartbeats+from+a+background+thread) 将心跳拆至后台线程，主线程改由 `max.poll.interval.ms`（默认 `300 s`）兜底活锁。下游变慢时即触发图 8 死循环：

![拉取 500 条遇慢 RPC 超 300 s 会触发无限重平衡与重复消费](assets/16-kafka-pulsar-log-stream/fig-08.svg)

1. `t = 0 s` 默认 `max.poll.records=500` 拉回 `500` 条消息；2. 下游外部 RPC 退化至 `800 ms/条`，串行耗时 `400 s`；3. 越过 `max.poll.interval=300 s` 被协调器移出消费组并触发重平衡；4. 旧实例调 `commitSync` 抛 `CommitFailed`（`CommitFailedException`），接管者从旧位点重拉同批 `500` 条反复循环。5. 止血方案：将批次压至 `50` 条，毒丸或异常重试满 `3` 次自动转入 `DLQ` [[22]](https://web.archive.org/web/20220721033403/https://eng.uber.com/reliable-reprocessing/)，确保单轮耗时 `< 60 s`。

针对头部商户幂律热键（`zipf_s = 1.2`）压满单分区单消费线程的问题，用 `arith.py shard_hotspot` 复算 `12` 分区、`60,000 QPS`：

```bash
$ python3 tools/arith.py shard_hotspot 12 60000 1.2 100000   # 原始热键：最热分区 3.16x 倾斜
mean 5000.0 QPS/shard, hottest 15802.1 QPS/shard (3.16x skew)
$ python3 tools/arith.py shard_hotspot 12 60000 0 100000     # 加随机盐或细粒度订单键：1.03x
mean 5000.0 QPS/shard, hottest 5157.6 QPS/shard (1.03x skew)
```

无全局单键保序需求时加随机盐打散，强保序业务则将分区键从粗粒度 `merchant_id` 下沉至细粒度 `order_id`。

## 第 5 章 · 验证报告与故障复盘：ISR 收缩丢数、单站点强依赖与重平衡级联

### 5.1 【公开事件·审计报告】Jepsen 测试与 Vanlightly 分析：动态 ISR 收缩与多机同时掉电边界

Kyle Kingsbury 在早期 Jepsen Kafka 测试报告 [[18]](https://aphyr.com/posts/293-jepsen-kafka) 中针对 0.8 预发布版，先用 iptables 把 Leader 与其他 Kafka 节点隔离，ISR 几秒内收缩到只剩 Leader 并继续确认写入，再把 Leader 完全分区，ZooKeeper 随即让落后的节点升主：`987` 条已确认写入里丢了 `520` 条。当时还没有限制 ISR 下限、ISR 为空即停写的开关，Kingsbury 据此建议 ISR 不低于 `N/2`、ISR 为空时阻塞并告警，而不是静默丢数。Jack Vanlightly 在 Pulsar 架构解读中指出，BookKeeper 确认写入前先写 WAL 并 fsync，整个集群突然断电也不会丢数，这是 Pulsar 相对 Kafka 的额外安全边际 [[19]](https://jack-vanlightly.com/blog/2018/10/2/understanding-how-apache-pulsar-works)；他在 2023 年的文章里说明 Kafka 不靠 fsync、靠复制协议里的恢复机制保证安全，代价是所有 Broker 同时断电时有丢数风险，多可用区部署可以基本规避 [[26]](https://jack-vanlightly.com/blog/2023/4/24/why-apache-kafka-doesnt-need-fsync-to-be-safe)。换到本篇的配置上：即便配齐 `RF=3, acks=all, min.isr=2, unclean=false`，若两个 ISR 副本未执行 `fsync()` 即遭遇机房级同时断电，重启后内存页缓存未落盘尾部回退，可能使 `LEO` 回落至历史 `HW` 之下而丢失已确认记录。因此金融与核心账务流必须将 `broker.rack` 跨独立供电可用区打散，或采用独立 Journal 盘组提交 `fsync()` 的存储底座 [[15]](https://dl.acm.org/doi/10.1145/2433140.2433144) [[19]](https://jack-vanlightly.com/blog/2018/10/2/understanding-how-apache-pulsar-works)。

### 5.2 【公开事故】Cloudflare 2023 年控制面与日志流断电级联及消费者假死治理

2023 年 11 月 2 日至 4 日，Cloudflare 北美核心数据中心（PDX-04）遭遇主配电与发电机组连环故障，导致承载全网分析与消息总线的单站点 Kafka 与 ClickHouse 集群整体掉电离线 [[20]](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)。控制面主体部署在俄勒冈三座机房组成的高可用集群上，但其中一部分本应高可用的服务依赖只在 PDX-04 运行的 Kafka 与 ClickHouse，依赖过紧、未能优雅降级；控制面自 11:43 UTC 起中断，13:40 UTC 决定切到欧洲灾备站点，17:57 UTC 迁到灾备的服务才稳定（约 `6 小时 14 分钟`），22:48 UTC 供电恢复后，团队决定次日再迁回；11 月 3 日起对 PDX-04 做整机房完整 bootstrap（配置管理服务器重建 3 小时，单台服务器重建 10 分钟到 2 小时），11 月 4 日 04:25 UTC 才全部恢复（自 11:44 UTC 起约 `41 小时`）；原始日志服务在事件大部分时间不可用，Logpush 未处理的日志无法补回。此外，Cloudflare 团队在 2023 年 1 月的一篇工程博文 [[25]](https://blog.cloudflare.com/intelligent-automatic-restarts-for-unhealthy-kafka-consumers/) 中写到：他们的消费库实现里，消费者在重平衡时若没有确认分区被收回，会一直等待已不属于自己的分区而陷入死锁，只检查 Broker 连接的存活探针却仍报告健康；他们参考 PagerDuty 的做法，按分区比较已提交位点与最新位点，已提交位点在两次检查之间没有前进就让存活探针失败、由 Kubernetes 重启实例，并在重平衡时重建内存里的分区位点表以免误判。事故复盘 [[20]](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/) 列出的整改则包括让控制面不再依赖核心数据中心、对每个核心机房做整体下线的混沌测试，以及制定全部核心机房失效时也不丢日志的日志与分析灾备方案。

### 5.3 【公开事故】Uber 跨机房复制 uReplicator 与阶梯重试死信队列（DLQ）演进

Uber 在跨数据中心复制实践中记录了动态消费组的典型退化 [[21]](https://web.archive.org/web/20191230074204/https://eng.uber.com/ureplicator/)：早期采用 Kafka 0.8.2 自带的 MirrorMaker 时，高层消费者的重平衡有时会让复制停摆约 `5–10` 分钟，停摆后积压的大量数据集中追赶，在目标集群及其全部下游消费者上形成流量尖峰，造成生产故障并拉高端到端延迟。Uber 遂引入基于 Apache Helix 中心化静态增量调度的 `uReplicator` [[21]](https://web.archive.org/web/20191230074204/https://eng.uber.com/ureplicator/)，节点扩缩容时仅原地交接差异分区、其余分区零停顿；针对在线消费端的单条异常毒丸消息，Uber 进一步沉淀了多级延迟 Retry Topics 串联最终死信队列（`DLQ`）的非阻塞重处理架构 [[22]](https://web.archive.org/web/20220721033403/https://eng.uber.com/reliable-reprocessing/)，将实时主Topic与慢重试物理拆离，避免单条超时卡住整条分区流水线。

## 第 6 章 · Runbook：分布式消息与流存储异常排障 12 步应急清单

接警后 5 分钟内按三路决策树定界，切勿盲目打开脏选主或无差别重启 Broker：

![流存储告警按 ISR 缩水、页缓存冷读与消费重平衡三路定界](assets/16-kafka-pulsar-log-stream/fig-09.svg)

- [ ] **1. 核查离线分区与禁脏选主红线**：跑 `kafka-topics.sh ... --unavailable-partitions`。阈值：`= 0`，且 `unclean=false`（`unclean.leader.election.enable=false`）。动作：宁停写报 `NotEnoughReplicas` 绝不造脏，优先恢复最后存活的原 ISR 节点。
- [ ] **2. 摘除慢盘恢复 `UnderReplicated` 分区**：跑 `--under-replicated-partitions` 与 `iostat -xz 1 3`。阈值：`UnderReplicated = 0`，盘 `await <= 20 ms`。动作：盘 `await > 20 ms` 立即摘盘或下线慢节点并限流补副本。
- [ ] **3. 锁定 `RF=3` 零丢数三件套与跨机架打散**：查 `kafka-configs.sh --describe`。阈值：`RF=3`、`min.insync.replicas=2`、`acks=all` 且 `broker.rack` 跨三故障域。动作：在线将漏配的 `min.isr=1` 升至 `2`。
- [ ] **4. 限速突破页缓存的历史冷读消费组**：Produce p99 从 `3 ms` 升至 `400 ms` 时查 `iostat` `rMB/s` 与消费积压。阈值：热流 `rMB/s < 10 MB/s`，积压 `<= 64 GiB`。动作：对 `Lag > 64 GiB` 回溯组动态施加 `consumer_byte_rate` 限速或切 S3 分层读。
- [ ] **5. 锁定内核脏页字节水线防同步回写墙**：查 `sysctl vm.dirty_bytes`。阈值：`vm.dirty_background_bytes=268435456`（`256 MiB`），`dirty_bytes=1 GiB`（`1073741824`）。动作：替换默认 `20%` 比例阈值并核查跨机架网卡带宽。
- [ ] **6. 扩缩容与坏机恢复配置复制限流**：跑 `kafka-reassign-partitions.sh --throttle`。阈值：复制限流 `<= 盘写带宽 20%`（如 `100 MiB/s`）。动作：迁完跑 `--verify` 清除临时限速。
- [ ] **7. 切换增量协同重平衡消除全局停顿**：查消费者 `partition.assignment.strategy`。阈值：未迁分区停顿 `= 0 ms`。动作：切为 `CooperativeStickyAssignor` 或 KIP-848 `group.protocol=consumer`，配静态 `group.instance.id`。
- [ ] **8. 压小拉取批次斩断 `300 s` 活锁循环**：查 `CommitFailedException` 日志。阈值：单轮 `poll()` 耗时 `< 60 s`。动作：将 `poll.records` 压至 `50`，外部 RPC 设 `2 s` 超时。
- [ ] **9. 剥离毒丸消息投递死信队列（DLQ）**：查单分区位点停滞与反序列化报错。阈值：单条重试 `<= 3` 次。动作：`3` 次失败转 `DLQ` 并推进主位点，禁原地死等。
- [ ] **10. 加盐或细化分区键治理单分片倾斜**：对比同 Topic 各分区写入与 `LAG`。阈值：最热分区 `<= 均值 1.5x`。动作：无序流热键加随机盐打散，保序流由商户键细化为订单键。
- [ ] **11. 清理悬挂僵尸事务释放 `LSO` 水位**：查 `LastStableOffsetLag`。阈值：无超 `15 min` 未决事务。动作：跑 `kafka-transactions.sh ... find-hanging` 并 `abort` 悬挂事务。
- [ ] **12. 巡检 KRaft 控制器与段文件句柄**：查 `ActiveControllerCount = 1`、磁盘 `< 80%` 与 `ulimit -n`。阈值：句柄上限 `>= 1,000,000`。动作：淘汰废弃 Topic 或开启 KIP-405 卸载冷段。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：对比 B+Tree/LSM 写放大与流存储顺序段 `unlink()` 零写放大淘汰。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：对照 Raft 多数派与动态 ISR，以及 ZooKeeper 向 KRaft 演进的控制面边界。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md) 与 [DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏](./15-cache-db-consistency.md)：衔接数据库 Outbox/CDC 投递至 Kafka 与下游缓存异步失效。
- 📎 [DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md)：承接流消费微批攒批写入 ClickHouse 与 Elasticsearch 的防 `Too many parts` 实践。

## 参考文献

[1] Jay Kreps, Neha Narkhede & Jun Rao. Kafka: a Distributed Messaging System for Log Processing (ACM SIGMOD NetDB, 2011) [https://notes.stephenholiday.com/Kafka.pdf](https://notes.stephenholiday.com/Kafka.pdf)

[2] Guozhang Wang, Joel Koshy, Sriram Subramanian et al. Building a Replicated Logging System with Apache Kafka (PVLDB, Vol. 8, No. 12, 2015) [https://www.vldb.org/pvldb/vol8/p1654-wang.pdf](https://www.vldb.org/pvldb/vol8/p1654-wang.pdf)

[3] Apache Kafka Documentation. Design (2025) [https://kafka.apache.org/documentation/#design](https://kafka.apache.org/documentation/#design)

[4] Apache Kafka Documentation. Broker Configurations (2025) [https://kafka.apache.org/documentation/#brokerconfigs](https://kafka.apache.org/documentation/#brokerconfigs)

[5] Apache Kafka Documentation. Producer and Consumer Configurations (2025) [https://kafka.apache.org/documentation/#producerconfigs](https://kafka.apache.org/documentation/#producerconfigs)

[6] Ben Stopford. KIP-101: Alter Replication Protocol to Use Leader Epoch Rather than High Watermark for Truncation (Apache Kafka KIP, 2017) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/67634337/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/67634337/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation)

[7] Apurva Mehta, Jason Gustafson, Guozhang Wang et al. KIP-98: Exactly Once Delivery and Transactional Messaging (Apache Kafka KIP, 2017) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)

[8] Anna Povzner. KIP-279: Fix Log Divergence between Leader and Follower after Fast Leader Failover (Apache Kafka KIP, 2018) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/75978352/KIP-279+Fix+log+divergence+between+leader+and+follower+after+fast+leader+fail+over](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/75978352/KIP-279+Fix+log+divergence+between+leader+and+follower+after+fast+leader+fail+over)

[9] Harsha Chintalapani, Satish Duggana et al. KIP-405: Kafka Tiered Storage (Apache Kafka KIP, 2019) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97554472/KIP-405+Kafka+Tiered+Storage](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97554472/KIP-405+Kafka+Tiered+Storage)

[10] Colin P. McCabe. KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum (Apache Kafka KIP, 2019) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/123898922/KIP-500+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/123898922/KIP-500+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)

[11] Jason Gustafson. KIP-62: Allow Consumer to Send Heartbeats from a Background Thread (Apache Kafka KIP, 2016) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/63406974/KIP-62+Allow+consumer+to+send+heartbeats+from+a+background+thread](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/63406974/KIP-62+Allow+consumer+to+send+heartbeats+from+a+background+thread)

[12] Boyang Chen. KIP-429: Kafka Consumer Incremental Rebalance Protocol (Apache Kafka KIP, 2019) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103090108/KIP-429+Kafka+Consumer+Incremental+Rebalance+Protocol](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103090108/KIP-429+Kafka+Consumer+Incremental+Rebalance+Protocol)

[13] Boyang Chen & Guozhang Wang. KIP-345: Introduce Static Membership Protocol to Reduce Consumer Rebalances (Apache Kafka KIP, 2018) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87300241/KIP-345+Introduce+static+membership+protocol+to+reduce+consumer+rebalances](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87300241/KIP-345+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)

[14] David Jacot, Guozhang Wang & Jason Gustafson. KIP-848: The Next Generation of the Consumer Rebalance Protocol (Apache Kafka KIP, 2022) [https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217387038/KIP-848+The+Next+Generation+of+the+Consumer+Rebalance+Protocol](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217387038/KIP-848+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)

[15] Flavio P. Junqueira, Ivan Kelly & Benjamin Reed. Durability with BookKeeper (ACM SIGOPS Operating Systems Review, Vol. 47, No. 1, 2013) [https://dl.acm.org/doi/10.1145/2433140.2433144](https://dl.acm.org/doi/10.1145/2433140.2433144)

[16] Apache Pulsar Documentation. Pulsar Architecture Overview (2025) [https://pulsar.apache.org/docs/next/concepts-architecture-overview/](https://pulsar.apache.org/docs/next/concepts-architecture-overview/)

[17] Apache BookKeeper Documentation. Apache BookKeeper Overview (2025) [https://bookkeeper.apache.org/docs/overview/](https://bookkeeper.apache.org/docs/overview/)

[18] Kyle Kingsbury. Jepsen: Kafka (aphyr.com, 2013) [https://aphyr.com/posts/293-jepsen-kafka](https://aphyr.com/posts/293-jepsen-kafka)

[19] Jack Vanlightly. Understanding How Apache Pulsar Works (Technical Blog, 2018) [https://jack-vanlightly.com/blog/2018/10/2/understanding-how-apache-pulsar-works](https://jack-vanlightly.com/blog/2018/10/2/understanding-how-apache-pulsar-works)

[20] Matthew Prince. Post Mortem on the Cloudflare Control Plane and Analytics Outage (Cloudflare Blog, 2023) [https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)

[21] Chinmay Soman, Yuanchi Ning, Xiang Fu & Hongliang Xu. uReplicator: Uber Engineering's Robust Apache Kafka Replicator (Uber Engineering Blog, 2016) [https://web.archive.org/web/20191230074204/https://eng.uber.com/ureplicator/](https://web.archive.org/web/20191230074204/https://eng.uber.com/ureplicator/)

[22] Ning Xia. Building Reliable Reprocessing and Dead Letter Queues with Apache Kafka (Uber Engineering Blog, 2018) [https://web.archive.org/web/20220721033403/https://eng.uber.com/reliable-reprocessing/](https://web.archive.org/web/20220721033403/https://eng.uber.com/reliable-reprocessing/)

[23] Confluent Documentation. Kafka Design Overview (2025) [https://docs.confluent.io/kafka/design/index.html](https://docs.confluent.io/kafka/design/index.html)

[24] Alok Nikhil & Vinoth Chandar. Benchmarking Apache Pulsar, Kafka, and RabbitMQ (Confluent Blog, 2020) [https://www.confluent.io/blog/kafka-fastest-messaging-system/](https://www.confluent.io/blog/kafka-fastest-messaging-system/)

[25] Chris Shepherd & Andrea Medda. Intelligent, Automatic Restarts for Unhealthy Kafka Consumers (Cloudflare Blog, 2023) [https://blog.cloudflare.com/intelligent-automatic-restarts-for-unhealthy-kafka-consumers/](https://blog.cloudflare.com/intelligent-automatic-restarts-for-unhealthy-kafka-consumers/)

[26] Jack Vanlightly. Why Apache Kafka Doesn't Need fsync to Be Safe (Technical Blog, 2023) [https://jack-vanlightly.com/blog/2023/4/24/why-apache-kafka-doesnt-need-fsync-to-be-safe](https://jack-vanlightly.com/blog/2023/4/24/why-apache-kafka-doesnt-need-fsync-to-be-safe)

---

上一篇：[DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏](./15-cache-db-consistency.md) · [目录](./README.md) · 下一篇：[DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md)
