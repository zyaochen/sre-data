# DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散

> **一句话**：把分库分表中间件换成 Spanner、TiDB 或 CockroachDB 并不会让热点倾斜、跨分片锁等待与底层 LSM 写停顿自动消失——分布式 SQL 将路由与事务下沉为内核态 Multi-Raft 动态范围分片与两阶段提交（2PC）；若沿用 `AUTO_INCREMENT` 自增主键、放任跨区同步等锁或无节制触发副本搬迁，百节点集群照样会被最右侧单个尾部分片（TiDB 现行默认 `256 MiB` Region）阻塞在单核 `100%`。
>
> 🎯 **这篇文档解决什么问题**：迁入分布式 SQL 后最典型的四类线上陷阱是——直接沿用单调自增主键或时间索引，令 `64,000 QPS` 新写入全挤进最右尾片，持续触发分裂并报 `Server Is Busy`；跨分片 `2PC` 叠加网络 RTT 拉长锁持有窗口，协调者崩溃残留未决锁阻塞读取；异地只读全走远端 Leader 白交 `30 ms` 往返税，大查询扫表冲垮行存块缓存；节点下线时并发补副本占满磁盘带宽，诱发 RocksDB / Pebble `L0` 写停顿。本篇拆解四大分布式 SQL 的时钟与共识底座，给出主键打散算术、单轮提交优化、行列隔离与止血规程。
>
> 使用方式：第 1 章拆解四层解耦架构及 TrueTime、TSO、HLC 三条时钟路线；第 2 章剖析 Range 分裂机理并用 `arith.py` 复算前缀打散削峰比；第 3 章推演 Percolator `2PC`、单轮提交优化与残留锁清理；第 4 章给出跨区 Follower/Stale Read、TiFlash Learner 隔离及调度限速；第 5 章复盘 Jepsen 验证报告与典型故障案例。线上告警请直翻第 6 章执行 12 步排障清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **分布式 SQL 靠四层解耦兼顾弹性扩展与 ACID，但受制于全局时钟误差与多数派 RTT**。无状态 SQL 层可秒级扩缩容，硬状态沉在动态范围分片（TiDB 默认 `256 MiB` Region（v8.4.0 之前为 `96 MiB`）[[8]](https://docs.pingcap.com/tidb/stable/tidb-storage/)、CockroachDB 默认 `512 MiB` Range [[24]](https://www.cockroachlabs.com/docs/stable/configure-replication-zones)、Spanner Split 随数据增长与负载自动拆分 [[22]](https://docs.cloud.google.com/spanner/docs/schema-design)）与 `3` 副本或 `5` 副本共识组中。
- **范围分片遇单调自增主键易出右偏热点，`4` 位隐式随机前缀即可将 `64,000 QPS` 削峰 `15.4` 倍**。字典序切分使 `AUTO_INCREMENT` 持续命中 `[Max, +∞)` 单一尾片，分裂出的左半区迅速变冷 [[10]](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/) [[22]](https://docs.cloud.google.com/spanner/docs/schema-design)。启用 `AUTO_RANDOM(4)` 配合 `16` 个预分裂片后，最热分片从 `64000.0 QPS` 降至 `4148.9 QPS`（均值 `4000.0 QPS`，倾斜 `1.04x`），远低于单分片 `15,000 QPS` 安全水位线。
- **标准 Percolator 两阶段提交需两轮共识落盘（`8 ms`），并行与异步提交可压至单轮共识（`4 ms`）返回**。同城跨可用区（`RTT 2 ms`、本地落盘 `1 ms`，单轮共识 `3 ms`）下，串行 `Prewrite` 与主锁 `Commit` 需 `8 ms` [[2]](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/)；CockroachDB Parallel Commits [[12]](https://www.cockroachlabs.com/blog/parallel-commits/) 与 TiDB Async Commit / `1PC` [[13]](https://docs.pingcap.com/tidb/stable/latency-breakdown/) 把客户端等待减半至 `4 ms`。
- **异地 `30 ms` RTT 下 Stale Read 可降为 `0` 次跨区往返，十亿行分析宜借 Raft Learner 物理隔离**。容忍 `-5 s` 有界陈旧的查询走本地副本即可省去 `30 ms` RTT [[15]](https://docs.pingcap.com/tidb/stable/follower-read/) [[16]](https://www.cockroachlabs.com/docs/stable/follower-reads)；OLAP 扫表宜路由至无投票权的 TiFlash Learner 列存节点 [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) [[17]](https://docs.pingcap.com/tidb/stable/tiflash-overview/)，避免污染行存缓存与共识法定人数。
- **故障自愈期的隐形风险是并发 Snapshot 风暴与 LSM `L0` 写停顿**。节点下线补副本时需用 PD `store limit` 收紧补副本速率 [[23]](https://docs.pingcap.com/tidb/stable/configure-store-limit/)，防止快照搬迁挤占在线 `fsync` 与 Compaction I/O 而诱发全集群 `Server Is Busy`。

本文对应全书四个数据维度中的分片与恢复（Range 分裂合并、热点前缀打散、补副本限速）与持久与事务（多列族 MVCC、Percolator `2PC` 主锁决断、`ResolveLock` 清理），并联动复制与共识（见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)）与吞吐与放大（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-03](./03-compaction-gc-stall.md)），承接静态分片迁移（见 [DATA-11](./11-sharding-online-ddl.md)）并铺垫跨地域多活对账（见 [DATA-13](./13-multi-region-data-reconcile.md)）。

![分布式 SQL 用四层解耦把单机引擎扩展为强一致弹性集群](assets/12-newsql-distributed-sql/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 四层架构与路线分化 | Spanner、TiDB、CRDB、Yugabyte 底层差在哪？ | 四层解耦、TrueTime / TSO / HLC 误差代价 | `TIKV_REGION_STATUS`、时钟偏移监控 |
| 第 2 章 · 分片分裂与热点打散 | 为何百节点集群被自增主键卡在单核 `100%`？ | Range 尾片分裂、`arith.py shard_hotspot` | `AUTO_RANDOM`、哈希索引、`SPLIT TABLE` |
| 第 3 章 · 2PC 提交与尾延迟优化 | 跨分片事务为何慢？协调者挂了残留锁谁清？ | Percolator 主锁、Parallel / Async Commit | `DATA_LOCK_WAITS`、`ResolveLock`、`1PC` |
| 第 4 章 · 跨区读、HTAP 与调度 | 异地读如何省去 `30 ms` RTT？大查询怎么隔离？ | Follower / Stale Read、Raft Learner、PD 限流 | `AS OF TIMESTAMP`、TiFlash、`pd-ctl limit` |
| 第 5–6 章 · 案例复盘与 Runbook | 报 `Server Is Busy` 或 P99 升高时前 `5` 分钟查哪？ | Jepsen 报告、快照风暴场景、12 步四路定界树 | Key Visualizer、`CLUSTER_TIDB_TRX`、LSM `L0` 监控 |

## 第 1 章 · 四层解耦架构与路线分化：无状态 SQL、全局时钟源与 Multi-Raft 动态分片

单库规模突破数 `TiB` 后，传统分库分表迫使业务割舍跨片 ACID 事务与全局二级索引（见 [DATA-11](./11-sharding-online-ddl.md)）。Google Spanner [[1]](https://research.google/pubs/spanner-googles-globally-distributed-database/) [[6]](https://dl.acm.org/doi/10.1145/3035918.3056103)、CockroachDB [[3]](https://dl.acm.org/doi/10.1145/3318464.3386134)、TiDB [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) 与 Yugabyte [[7]](https://docs.yugabyte.com/stable/architecture/docdb/) 通过在关系层之下构建分布式有序键值底座，在弹性集群上重现了强一致事务语义。

### 1.1 从单机共享内存到分布式四层解耦：SQL 表行如何编码为有序 KV

如图 1 所示，分布式 SQL 将单机紧耦合内核拆解为四级流水线 [[3]](https://dl.acm.org/doi/10.1145/3318464.3386134) [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf)：
1. **无状态 SQL 层**：兼容 PG / MySQL 协议，负责语法解析与鉴权、代价优化器 CBO（选索引或列存下推）及分片路由缓存（Region / Range 寻址），无本地持久化状态，可秒级水平扩缩容。
2. **分布式事务层（MVCC + 2PC）**：通过两阶段提交协调（Percolator / 并行提交）、混合与中心授时（TrueTime / TSO / HLC）及锁探测清理（`ResolveLock` 防阻塞）保证跨片隔离与原子性。
3. **多组共识层（Multi-Raft）**：将全局有序键空间切分为动态范围分片（TiDB 默认 `256 MiB` / CockroachDB 默认 `512 MiB`，自动分裂），每分片由 `3` 副本或 `5` 副本跨区多数派复制，全局放置调度器（如 PD）持续均衡容量与热点。
4. **本地存储层（有序 KV 底座）**：单机采用 RocksDB / Pebble 等 LSM-Tree 引擎 [[18]](https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/)，以 `Lock` / `Data` / `Write` 多列族物理隔离未决锁与多版本值，并支持挂载异构列存副本（TiFlash DeltaTree [[17]](https://docs.pingcap.com/tidb/stable/tiflash-overview/)）。

关系表与二级索引通过保序二进制编码（Memcomparable Encoding）映射进统一有序键空间 [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) [[8]](https://docs.pingcap.com/tidb/stable/tidb-storage/)：

$$\text{RowKey} = \texttt{t} \parallel \text{encode}(\text{table\_id}) \parallel \texttt{\_r} \parallel \text{encode}(\text{pk\_val}) \parallel \text{invert}(\text{commit\_ts})$$

$$\text{IdxKey} = \texttt{t} \parallel \text{encode}(\text{table\_id}) \parallel \texttt{\_i} \parallel \text{encode}(\text{index\_id}) \parallel \text{encode}(\text{idx\_cols}) \parallel \text{encode}(\text{pk\_val})$$

同一张表的相邻主键在 KV 空间严格紧邻，范围查询只需扫 `1–2` 个分片，但这也决定了单调自增写入会全部聚焦在区间右端；末尾拼接按位取反的 `invert(commit_ts)` 则令最新版本排在最前，加速点查（见 [DATA-01](./01-btree-lsm-wal.md)）。

### 1.2 全局时钟源三条路线：TrueTime 硬件原子钟、PD 中心授时（TSO）与混合逻辑时钟（HLC）

跨节点执行因果相继的两个事务 $`T_1 \to T_2`$ 时，若运行 $`T_2`$ 的机器本地石英钟偏慢，其提交时间戳就会早于 $`T_1`$，破坏外部一致性（Strict Serializability，见 [DATA-07](./07-clock-lease-fencing.md)）。四大分布式 SQL 对此分化出三条工程路线：

![四大分布式 SQL 在时钟源、提交协议与分片粒度上路线分化](assets/12-newsql-distributed-sql/fig-02.svg)

1. **Google Spanner · TrueTime（GPS + 原子钟）** [[1]](https://research.google/pubs/spanner-googles-globally-distributed-database/) [[6]](https://dl.acm.org/doi/10.1145/3035918.3056103)：`TT.now()` 返回必含真实物理时间的区间 $`[t_{\text{earliest}}, t_{\text{latest}}]`$，半宽误差为 $`\epsilon`$（论文给出的生产值在约 `1–7 ms` 间锯齿波动、多数时间约 `4 ms`；下文算例取 $`\epsilon \approx 3.5\text{ ms}`$，即 $`2\epsilon \approx 7\text{ ms}`$）。协调者取提交位点 $`s_1 \ge TT.\text{now}().\text{latest}`$ 后执行 Commit Wait，等到 $`TT.\text{now}().\text{earliest} > s_1`$（预期等待至少 `2ε`，按论文多数时间 ε≈`4 ms` 约 `8 ms`，通常与 `Multi-Paxos` 通信重叠）才释放锁返回，换取全球任意副本零通信无锁快照读，底层运行在 Ressi + Colossus 之上。
2. **TiDB · PD TSO（中心授时）** [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf)：由 etcd 选出的 PD Leader 集中分配 `46 bit` 物理毫秒 + `18 bit` 逻辑计数器的 `64 bit` 单调时间戳，底层配对 RocksDB + Raft Engine。同城三可用区（`RTT < 2 ms`）批量流水线取 TSO 仅需 `0.5–1 ms` 且无需读重启；但跨洲部署时每次取 TSO 都需跨区多跑 `1` 次 RTT。
3. **CockroachDB 与 Yugabyte · HLC（混合逻辑时钟）** [[3]](https://dl.acm.org/doi/10.1145/3318464.3386134) [[5]](https://cse.buffalo.edu/tech-reports/2014-04.pdf) [[7]](https://docs.yugabyte.com/stable/architecture/docdb/)：去中心化融合 NTP 物理时钟与逻辑计数器（CRDB 底层为自研 Pebble LSM，Yugabyte 为定制 DocDB RocksDB 并配事务状态表快速提交）。由于无通信节点间仍存在物理偏移上限 `max_offset`（CRDB 默认 `500 ms`），当事务读到落入不确定窗口 $`(t_{\text{read}}, t_{\text{read}} + \text{max\_offset}]`$ 的版本时，须推高时间戳触发不确定窗口重读（Read Restart） [[3]](https://dl.acm.org/doi/10.1145/3318464.3386134)。

### 1.3 Multi-Raft 分片粒度权衡：`256 MiB` Region、`512 MiB` Range 与按负载拆分的 Split

如图 2 所示，TiDB Region 默认 `256 MiB`（涨至 `region-max-size` 约 `384 MiB` 触发分裂；缩小至 `54 MiB` 以下且键数少于 `540,000` 时由 PD 触发相邻分片 `Merge` 合并；v8.4.0 之前这几项分别为 `96 MiB`、`144 MiB`、`20 MiB` 与 `200,000`）[[8]](https://docs.pingcap.com/tidb/stable/tidb-storage/) [[25]](https://docs.pingcap.com/tidb/stable/tikv-configuration-file/) [[26]](https://docs.pingcap.com/tidb/stable/pd-configuration-file/)，CockroachDB Range 默认 `512 MiB` [[24]](https://www.cockroachlabs.com/docs/stable/configure-replication-zones)，Yugabyte 采用动态分裂 Tablet [[7]](https://docs.yugabyte.com/stable/architecture/docdb/)，Spanner Split 随数据增长与负载自动拆分 [[22]](https://docs.cloud.google.com/spanner/docs/schema-design)。`96 MiB`（v8.4.0 之前的默认值）细粒度分片在热点打散与故障补副本时搬迁敏捷，但百 `TiB` 集群会产生百万级 Region；若每个空闲分片仍按百毫秒周期独立发送 Raft 心跳，仅网络小包中断与 Raftstore 轮询就会占去大量 CPU。为此工程上依赖 Hibernate Region（无读写流量的空闲分片协商进入休眠态暂停周期性 Tick，有新提案到达时即时唤醒）与 Store 级合并心跳（Coalesced Heartbeats）将百万分片的空载底噪压回个位数核开销 [[25]](https://docs.pingcap.com/tidb/stable/tikv-configuration-file/) [[28]](https://www.cockroachlabs.com/blog/scaling-raft/)。用 `tools/arith.py quorum` 复算单机可用率 `99.9%` 下 `3` 副本与 `5` 副本可用度（见 [DATA-06](./06-raft-paxos-quorum.md)）：

```bash
$ python3 tools/arith.py quorum 3 2 2 99.9
strict (overlap=1), fault tol W=1/R=1, write avail 99.999700%, read avail 99.999700%
$ python3 tools/arith.py quorum 5 3 3 99.9
strict (overlap=1), fault tol W=2/R=2, write avail 99.999999%, read avail 99.999999%
```

同城三可用区标配 `3` 副本（容忍 `1` 故障）；跨三城或兼顾滚动维护与坏盘叠加时，核心库应升至 `5` 副本（容忍 `2` 故障）。

## 第 2 章 · 范围分片分裂与写热点打散：从自增主键尾片过载到前缀哈希预分裂

迁入分布式 SQL 首周常见的高优故障是：`30` 台存储节点整体 CPU 不足 `8%`，客户端却大批报 `TiKV Server Is Busy`，单条 `INSERT` 升至数秒。根因多是将单机常用的单调自增主键（`AUTO_INCREMENT`）或创建时间索引直接搬进了字典序 Range 分片集群 [[10]](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/) [[11]](https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview) [[22]](https://docs.cloud.google.com/spanner/docs/schema-design)。

### 2.1 Range 分片的两步原子分裂与单调递增尾片瓶颈

当单分片超过分裂线（TiDB 默认 `256 MiB` Region 涨到约 `384 MiB`，v8.4.0 之前为 `96 MiB` / `144 MiB`）或负载超阈值时，内核分裂无需拷贝物理数据：Leader 采样中位键 $`K_{\text{mid}}`$ 向调度器申请新 ID，随后在 Raft 组内提交一条 `SplitAdminRequest` 日志；`2/3` 多数派 Apply 后，原区间在内存元数据层切为左右两半并递增 `RegionEpoch.version`（客户端持旧路由访问收到 `EpochNotMatch` 后自动刷新重试）[[8]](https://docs.pingcap.com/tidb/stable/tidb-storage/) [[9]](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer)。然而面对单调递增写入，自动分裂难以疏解热点：

![单调递增主键把全部新写入挤进最右侧单个尾部分片](assets/12-newsql-distributed-sql/fig-03.svg)

如图 3 所示：业务 `AUTO_INCREMENT` 以 `64,000 QPS` 顺次追加时，新主键恒大于历史最大值，`100%` 落入最右端单一尾片 `[Max, +∞)`，其余百个分片全闲置；尾片涨满分裂线（TiDB 现行默认 `256 MiB` Region）被动一分为二后，左半历史区间迅速变冷，全部 `64,000 QPS` 继续涌向新尾片，导致承载节点的 Raftstore 单核 `100%` 饱和并抛出 `Server Is Busy` [[10]](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/) [[21]](https://docs.pingcap.com/tidb/stable/tune-region-performance/)。普通时间戳二级索引 `idx_created(created_at)` 同样会在索引分片空间复现相同的右偏尾片过载 [[11]](https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview)。

### 2.2 前缀哈希打散算术：为什么 `4` 位随机前缀即可将 `6.4 万` 写入削峰 `15.4` 倍

治本方案是在键最高有效位注入 `B` 位随机或哈希前缀（如 TiDB `AUTO_RANDOM(4)` 将 `64 bit` 主键高 `4` 位随机化，低 `59` 位保持递增 [[10]](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/)），并在建表时预分裂出 $`M = 2^B`$ 个活跃分片（`16` 或 `64` 片）均匀打散到各节点。计入随机落桶统计涨落，最热分片吞吐满足：

$$Q_{\text{mean}} = \frac{Q_{\text{total}}}{M}, \qquad Q_{\text{hot}} \approx Q_{\text{mean}} + \sqrt{2 \, Q_{\text{mean}} \ln M}$$

用 `tools/arith.py shard_hotspot` 复算总写入 `64,000 QPS`、`1,000,000` 键规模下不同打散位数及强幂律单键热点（`zipf_s = 1.2`）的峰值：

```bash
$ python3 tools/arith.py shard_hotspot 1 64000 0 1000000
mean 64000.0 QPS/shard, hottest 64000.0 QPS/shard (1.00x skew)
$ python3 tools/arith.py shard_hotspot 16 64000 0 1000000
mean 4000.0 QPS/shard, hottest 4148.9 QPS/shard (1.04x skew)
$ python3 tools/arith.py shard_hotspot 64 64000 0 1000000
mean 1000.0 QPS/shard, hottest 1091.2 QPS/shard (1.09x skew)
$ python3 tools/arith.py shard_hotspot 64 64000 1.2 1000000
mean 1000.0 QPS/shard, hottest 12940.6 QPS/shard (12.94x skew)
```

![4 位隐式随机前缀即可把 6.4 万写入削峰 15.4 倍](assets/12-newsql-distributed-sql/fig-04.svg)

对照图 4：单调自增下单一活跃分片承载 `100%` 的 `64000.0 QPS`（倾斜记为 `1.00x`），远超单分片 Raft 写入安全水位线（`15,000 QPS`）；启用 `SHARD_BITS=4`（`16` 预分裂片）后均值降至 `4000.0 QPS`、最热片仅 `4148.9 QPS`（倾斜仅 `1.04x`，削峰 $`64000.0 / 4148.9 \approx 15.4`$ 倍）；`SHARD_BITS=6`（`64` 预分裂片）下均值 `1000.0 QPS`、最热片 `1091.2 QPS`（倾斜 `1.09x`）。注意两道边界：建表漏配 `PRE_SPLIT_REGIONS` 会令新表在涨满前仍困在初始单分片；而同一物理行高频扣款（`zipf_s = 1.2`，最热片 `12940.6 QPS`）需靠应用层拆分子账户解决。

### 2.3 三大引擎主键与二级索引打散建表范式及线上热点定位实操

生产大并发写表应避免裸用 `AUTO_INCREMENT`，三大引擎标准打散 DDL 与热点排查 SQL 如下 [[10]](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/) [[11]](https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview) [[22]](https://docs.cloud.google.com/spanner/docs/schema-design)：

```sql
-- 1. TiDB：AUTO_RANDOM(4) 主键 + 计算列前缀打散时间索引 + 预分裂 16 个 Region 并自动 Scatter
SET GLOBAL tidb_scatter_region = 'table';
CREATE TABLE payment_orders (
    order_id   BIGINT PRIMARY KEY AUTO_RANDOM(4),
    amount_cts BIGINT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    bucket_id  TINYINT AS (CRC32(order_id) % 16) VIRTUAL,
    INDEX idx_bucket_created (bucket_id, created_at)
) PRE_SPLIT_REGIONS = 4;

-- 2. CockroachDB：UUID 主键 + 16 桶 Hash-Sharded 时间索引
CREATE TABLE crdb_events (
    event_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    INDEX idx_created_hash (created_at) USING HASH WITH (bucket_count = 16)
);

-- 3. Cloud Spanner：按位反转序列打散单调主键
CREATE SEQUENCE order_seq OPTIONS (sequence_kind = 'bit_reversed_positive');
CREATE TABLE spanner_orders (
    order_id INT64 DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq))
) PRIMARY KEY (order_id);

-- 线上定位流量最高的前 10 个热点 Region 并对存量表在线切分止血
SELECT h.table_name, h.index_name, h.type, h.region_id,
       ROUND(h.flow_bytes/1048576, 2) AS mib_min, p.store_id AS leader_store
FROM INFORMATION_SCHEMA.TIDB_HOT_REGIONS h
JOIN INFORMATION_SCHEMA.TIKV_REGION_PEERS p ON h.region_id = p.region_id AND p.is_leader = 1
ORDER BY h.flow_bytes DESC LIMIT 10;

SPLIT TABLE payment_orders INDEX idx_bucket_created BETWEEN (0, '2026-12-01') AND (16, '2026-12-04') REGIONS 16;
```

## 第 3 章 · 分布式两阶段提交（2PC）与尾延迟削减：Percolator 主锁决断、并行提交与锁清理

打散分片后，一笔跨账户扣款与订单写入必然跨越多个分片。既要兑现跨分片原子提交，又不能像传统 XA 那样因协调者宕机而无限期阻塞数据（见 [DATA-09](./09-2pc-saga-outbox.md)），TiDB 以 Google Percolator [[2]](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/) 为内核，CockroachDB 用事务记录变体，Spanner 则在 Paxos 组之上跑带锁的两阶段提交 [[1]](https://research.google/pubs/spanner-googles-globally-distributed-database/)。

### 3.1 Percolator 多列族布局、主锁原子决断与 `ResolveLock` 崩溃自愈

Percolator 将协调状态直接存进多数派高可用的底层 KV 中 [[2]](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/) [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf)。TiKV 本地 RocksDB 物理切分为三个列族：`Data` 列族按 `Key || start_ts` 存多版本大行值；`Lock` 列族按裸 `Key` 存未决排他锁（含 `start_ts`、主锁指针 `Primary Key` 与默认 `3,000 ms` `TTL`），体积小常驻内存（见 [DATA-02](./02-mvcc-locks-isolation.md)、[DATA-03](./03-compaction-gc-stall.md)）；`Write` 列族按 `Key || commit_ts` 存已提交或回滚元数据。

![标准 Percolator 两阶段提交需两次共识落盘与主锁原子决断](assets/12-newsql-distributed-sql/fig-05.svg)

如图 5 所示，无状态 SQL 协调者任选一个写入键作 Primary Lock（主锁），其余作 Secondary Keys（次级键） [[2]](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/) [[14]](https://docs.pingcap.com/tidb/stable/pessimistic-transaction/)：
1. **阶段 1（Prewrite）**：向 PD 授时服务取 `start_ts`，并发向主锁分片与次级分片群发起 `Prewrite`，经 Raft 写 `Data+Lock` 列族（次级锁指针指向主键），全员多数派落盘后返回 ACK。
2. **阶段 2（Commit）**：向 PD 取 `commit_ts`，仅向主锁分片写 `Write` 列族并删主锁。主锁提交落盘后，全事务即不可逆转地原子提交成功，随即向客户端返回成功；次级分片群转后台异步清理锁并补齐提交记录。

若协调者中途崩溃残留次级锁，后续读者触发 `ResolveLock` [[14]](https://docs.pingcap.com/tidb/stable/pessimistic-transaction/)：待锁 `TTL` 超时后顺着指针去查主锁分片——主锁未提交则原子回滚并写 `Rollback` 墓碑，主锁已提交则代为将次级锁转正，从而消除协调者单点阻塞。高争用业务宜开启悲观事务模式 [[14]](https://docs.pingcap.com/tidb/stable/pessimistic-transaction/)，在语句执行期提前写悲观锁拦截冲突。

### 3.2 把两轮共识压成一轮：Parallel Commits、Async Commit / `1PC` 与 Commit Wait 关键路径核算

在同城三可用区（跨区 `RTT 2 ms`、本地落盘 `1 ms`，单轮共识 `3 ms`，取中心时间戳 `1 ms`）下，图 6 对比了三种提交协议在 `0–12 ms` 轴上的关键路径：

![并行提交与异步提交把客户端等待压缩至单轮多数派落盘](assets/12-newsql-distributed-sql/fig-06.svg)

1. **经典串行 `2PC`（`8 ms` 返回）**：`0–1 ms` 取 `start_ts` → `1–4 ms` Prewrite 共识（`3 ms`）→ `4–5 ms` 取 `commit_ts` → `5–8 ms` 主锁提交共识（`8 ms` 返回）。
2. **CockroachDB Parallel Commits（`4 ms` 返回，`1` 轮共识）** [[3]](https://dl.acm.org/doi/10.1145/3318464.3386134) [[12]](https://www.cockroachlabs.com/blog/parallel-commits/)：`0–1 ms` HLC 本地取时后，`1–4 ms` 并发发出全部写意图与带完整键表的 `STAGING` 事务记录；集齐单轮多数派 ACK（`4 ms`，即 `1 轮共识返回点`）即向客户端返回成功，`4–7 ms` 后台异步转正。
3. **TiDB Async Commit 与 `1PC`（单轮返回）** [[13]](https://docs.pingcap.com/tidb/stable/latency-breakdown/)：开启 `tidb_enable_1pc = ON` 与 `tidb_enable_async_commit = ON` 后，单 Region 事务直走 `1PC` 单轮落盘即返；跨 Region 事务走 Async Commit，将全部参与键列表写入主锁记录并按各片本地 `max_ts` 算定 `min_commit_ts`，首轮 Prewrite 多数派落盘即向客户端返回成功。工程上需注意其生效边界：为避免超大键表撑胀常驻内存的 `Lock` 列族，Async Commit 默认仅对修改键数 `<= 256` 且参与键总字节 `<= 4 KiB` 的中小事务生效，超出阈值的批处理事务会自动回退至标准 `2PC`；对于无需跨会话外部线性一致的流水写入，还可声明 `START TRANSACTION WITH CAUSAL CONSISTENCY ONLY` 省去提交阶段的PD `commit_ts` 往返 [[13]](https://docs.pingcap.com/tidb/stable/latency-breakdown/)。
4. **Spanner 提交等待（`11 ms` 返回）** [[1]](https://research.google/pubs/spanner-googles-globally-distributed-database/)：`0–4 ms` 完成 `2PC Prepare` 共识（`4 ms`）后，`4–11 ms` 执行 `Commit Wait` 等 `2ε = 7 ms`（重叠落盘），换取全球无锁快照读。

线上定位分布式锁等待链与持锁源头的标准查询如下（注意 `CLUSTER_TIDB_TRX.id` 为事务 `start_ts`，执行 `KILL TIDB` 所需会话连接号取自 `t.session_id`，当前语句摘要取自 `t.current_sql_digest_text`）[[14]](https://docs.pingcap.com/tidb/stable/pessimistic-transaction/)：

```sql
-- TiDB 联查分布式锁等待链：等待方事务 ID、持锁会话连接 ID、持锁毫秒数与阻塞 SQL 摘要
SELECT w.key, w.trx_id AS wait_ts, w.current_holding_trx_id AS hold_ts,
       t.session_id AS blocking_conn_id,
       ROUND(TIMESTAMPDIFF(MICROSECOND, t.start_time, NOW(6))/1000, 1) AS hold_ms,
       SUBSTR(t.current_sql_digest_text, 1, 80) AS blocking_sql
FROM INFORMATION_SCHEMA.DATA_LOCK_WAITS w
LEFT JOIN INFORMATION_SCHEMA.CLUSTER_TIDB_TRX t ON w.current_holding_trx_id = t.id
ORDER BY hold_ms DESC LIMIT 10;

-- CockroachDB 查看全局未授权锁排队队列
SELECT lock_key_pretty, table_name, txn_id, duration
FROM crdb_internal.cluster_locks WHERE NOT granted ORDER BY duration DESC LIMIT 10;
```

## 第 4 章 · 跨可用区就近读、HTAP 行列隔离与存储调度护栏

跨地域部署（异地 `RTT 30 ms`）下，若占总量八成以上的只读请求与后台报表全去远端分片主节点排队，跨区带宽、连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）与行存缓存易被迅速占满。

### 4.1 跨区 `30 ms` RTT 下的三种读取契约：Leader 读、Follower 强一致读与 Stale 快照读

![跨可用区只读请求按一致性需求在三种读取路径间取舍](assets/12-newsql-distributed-sql/fig-07.svg)

如图 7 所示，跨区查询按一致性需求分三级路由 [[15]](https://docs.pingcap.com/tidb/stable/follower-read/) [[16]](https://www.cockroachlabs.com/docs/stable/follower-reads)：
- **① Leader 强一致读**：直连远端主副本（见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)），付 `1` 次数据 RTT（`30 ms`）且受单 Leader CPU 限制，仅用于扣款校验与查重。
- **② Follower 强一致读** [[15]](https://docs.pingcap.com/tidb/stable/follower-read/)：本区副本向远端主发轻量 `ReadIndex` 握手（`30 ms`）校对位点后本地扫表返回，省跨区大包传输带宽并由 `3–5` 副本分摊扫描，适合热销详情与大行查询。
- **③ Stale 历史快照读（异地就近读首选）** [[15]](https://docs.pingcap.com/tidb/stable/follower-read/) [[16]](https://www.cockroachlabs.com/docs/stable/follower-reads)：允许 `5 s` 有界陈旧一致（`-5 s`）的信息流与配置字典，依托本区副本 `Resolved TS / Closed Timestamp` 实现 `0` 次跨区 RTT 本机房返回：

```sql
-- TiDB 与 CockroachDB 零跨区 RTT 读取 5 秒前强一致快照
SET SESSION tidb_replica_read = 'closest-adaptive';
SELECT * FROM product_catalog AS OF TIMESTAMP TIDB_BOUNDED_STALENESS(NOW() - INTERVAL 5 SECOND, NOW()) WHERE category_id = 42 LIMIT 50;

SELECT * FROM product_catalog AS OF SYSTEM TIME follower_read_timestamp() WHERE category_id = 42 LIMIT 50;
```

### 4.2 HTAP 行列物理隔离：用无投票权 Raft Learner 挡住十亿行大查询

![TiFlash 借无投票权 Raft Learner 隔离分析扫描与在线事务](assets/12-newsql-distributed-sql/fig-08.svg)

如图 8 所示，TiDB 通过 Raft 角色切分隔离 OLTP 高频点查与十亿行 OLAP 聚合大查询 [[4]](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf) [[17]](https://docs.pingcap.com/tidb/stable/tiflash-overview/)：行存侧 `1` 个 TiKV Leader 与 `2` 个 TiKV Followers（`3` Voter 凑齐 `2/3` 多数派）保障在线写；列存侧 TiFlash 以无投票权 Raft Learner 异步接收日志转存列块，不参与多数派提交仲裁。CBO 将大查询下推至 TiFlash 与 MPP 向量化引擎时，先借轻量 `ReadIndex` 校位点守住实时一致性，再于独立列存集群内并行聚合。

### 4.3 扩缩容快照风暴与底层 LSM 写停顿护栏

当坏节点下线触发数万分片并发补副本时，过宽的快照流会占满存活节点 NVMe 带宽，阻塞后台 Compaction（见 [DATA-03](./03-compaction-gc-stall.md)）。一旦 TiKV 本地 RocksDB `L0` 文件数突破减速线（`20` 个）与停写红线（`36` 个）（TiKV 默认值；默认开启的流控在 `L0` 达 `20` 个时即开始拒绝部分写入并报 `ServerIsBusy`；CockroachDB 的 Pebble 不用这组阈值）[[25]](https://docs.pingcap.com/tidb/stable/tikv-configuration-file/)，前台 Raft Apply 被挂起，引发全集群 `Server Is Busy`。生产高峰期宜用 PD 令牌桶 `store limit` 收紧补副本速率（如 `pd-ctl store limit all 5 add-peer`，即每个 Store 每分钟最多新增 `5` 个副本；`store-balance-rate` 是 v4.0 时的旧配置项，默认即 `15` 个/分钟）[[23]](https://docs.pingcap.com/tidb/stable/configure-store-limit/)。

## 第 5 章 · 验证报告与故障复盘：隐式重试异常、时钟偏移保护与补副本快照风暴

### 5.1 【公开事件·审计报告】Jepsen 验证报告：TiDB 内部自动重试异常与 CockroachDB 时钟偏移保护

- **TiDB 2.1.7 乐观事务隐式重试异常（2019）** [[20]](https://jepsen.io/analyses/tidb-2.1.7)：早期默认开启 `tidb_disable_txn_auto_retry = OFF` 时，交互式事务在 `COMMIT` 撞上冲突后仅用新 `start_ts` 重放缓存的 `UPDATE`，却无法重跑已返回客户端的 `SELECT`，导致旧快照覆盖新值。TiDB 3.0.0-rc.2 起默认关闭两种自动重试，v3.0.8 起新建集群默认使用悲观事务 [[14]](https://docs.pingcap.com/tidb/stable/pessimistic-transaction/) [[20]](https://jepsen.io/analyses/tidb-2.1.7)。
- **CockroachDB HLC 时钟跃变主动退出保护（2017）** [[19]](https://jepsen.io/analyses/cockroachdb-beta-20160829)：Jepsen 只在不超过当时默认阈值 `250 ms` 的时钟偏移下测试并通过；偏移超过阈值时部分节点会自行关闭，但关闭前可能已出现异常 [[19]](https://jepsen.io/analyses/cockroachdb-beta-20160829)。现行版本 `max_offset` 默认 `500 ms`，节点发现与过半其他节点的偏差超过其 `80%`（`400 ms`）时自行关闭 [[27]](https://www.cockroachlabs.com/docs/stable/operational-faqs)；生产环境宜用 Chrony 将时钟漂移控制在 `< 100 ms`（见 [DATA-07](./07-clock-lease-fencing.md)）[[3]](https://dl.acm.org/doi/10.1145/3318464.3386134) [[19]](https://jepsen.io/analyses/cockroachdb-beta-20160829)。

### 5.2 【示意】Cloud Spanner 与 TiDB/CRDB 迁移反模式：时间戳二级索引尾片过载

Cloud Spanner 反模式文档 [[22]](https://docs.cloud.google.com/spanner/docs/schema-design) 与 TiDB / CRDB 迁移指南 [[10]](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/) [[11]](https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview) 都指出单调递增列上的二级索引同样会形成写热点（Spanner 文档以 `LastAccess` 时间列索引为例）。按这一机制构造的典型场景是：业务虽把主键改为 UUID，却保留了单列时间索引 `idx_updated_at(updated_at)`；高并发切流（例如 `50,000+ QPS`）后索引尾片把单核 Raftstore 推至 `100%`、尾延迟升至秒级。前置 `16` 桶哈希前缀列并在线预分裂替换索引后，单分片写入即可回落至均衡水位。

### 5.3 【示意】存储节点下线触发并发 Snapshot 风暴与 LSM Write Stall 级联场景

典型高危缩容场景如下：某生产 Multi-Raft 集群在晚高峰前同时下线 `2` 台节点并将 PD 调度速率调高 `10` 倍，数千 `96 MiB` Region 并发传快照占满磁盘 `1.5 GB/s` 写带宽，引发目标节点 RocksDB `L0` 堆积触发 Write Stall，反过来阻塞全集群跨片 `2PC` 锁释放与连接池 [[18]](https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/) [[21]](https://docs.pingcap.com/tidb/stable/tune-region-performance/)。因此应避免高峰期缩容，且扩缩容全程锁定 `store limit` 低水位。

## 第 6 章 · Runbook：分布式 SQL 尾延迟升高、锁冲突与热点过载 12 步应急清单

收到 P99 升高或 `Server Is Busy` 告警时，切勿盲目重启存储节点（会诱发大规模重选主与路由抖动）。按下图四路排查树与 12 步清单依序止血：

![分布式 SQL 尾延迟按写热点、锁冲突、调度限速、存储写停顿四路排查](assets/12-newsql-distributed-sql/fig-09.svg)

- [ ] **1. 30 秒拆解 SQL 耗时归属层**：查 `INFORMATION_SCHEMA.CLUSTER_SLOW_QUERY`（看 `Wait_TS`、`Lock_keys_time`、`Prewrite_time`、`Cop_time`）。阈值：`Wait_TS > 5 ms` 转第 9 步；锁耗时高转第 4–5 步；单机慢转第 2–3 步。动作：先定界再止血，禁无差别重启。
- [ ] **2. 核查单分片写热点与右偏斜线**：看单节点 Raftstore CPU > `85%` 及 Key Visualizer 右偏亮线，跑 `SELECT * FROM INFORMATION_SCHEMA.TIDB_HOT_REGIONS ORDER BY flow_bytes DESC LIMIT 10;`。阈值：单分片写入 `<= 15,000 QPS`。动作：应急跑 `SPLIT TABLE ... REGIONS 16` 与 `scatter-region`，治本改 `AUTO_RANDOM` 或哈希分桶索引并配预分裂。
- [ ] **3. 分流热点只读大表与异地读**：查 `TIDB_HOT_REGIONS` 中 `type = 'read'` 大表。阈值：异地非核心读 `0` 次跨区 RTT，单读主 CPU `< 70%`。动作：强一致大行开 `Follower Read`，容忍秒级陈旧开 `Stale Read`（`-5 s`）。
- [ ] **4. 斩断高频行悲观锁争用与长事务**：联查 `DATA_LOCK_WAITS` 与 `CLUSTER_TIDB_TRX`（取 `t.session_id`，CRDB 查 `crdb_internal.cluster_locks`）。阈值：锁等待 `< 500 ms`，无超 `10 s` 悬挂写事务。动作：`KILL TIDB <blocking_conn_id>` 释锁，缩减事务跨度并设锁超时 `3 s`。
- [ ] **5. 核查协调者崩溃残留锁与 `ResolveLock` 清理率**：查监控 `Lock Resolve` OPS 与慢日志 `Resolve_lock_time`。阈值：清锁耗时占比 `< 5%`。动作：止住 SQL 节点 OOM 重启循环，对 `<= 256` 键事务确认开启 `Async Commit` 与 `1PC`。
- [ ] **6. 关闭乐观事务内部隐式重试**：核查 `tidb_disable_txn_auto_retry` 与 `tidb_txn_mode`。阈值：`tidb_disable_txn_auto_retry = ON` 且默认 `pessimistic`。动作：将冲突幂等重试收归应用外层。
- [ ] **7. 压降扩缩容与补副本并发 Snapshot**：执行 `pd-ctl store limit`（CRDB 查 `kv.snapshot_rebalance.max_rate`）。阈值：快照带宽 `< 磁盘带宽 15%`。动作：抖动期执行 `pd-ctl store limit all 5 add-peer` 收紧补副本速率。
- [ ] **8. 控制物理时钟偏移**：查 `node_timex_offset_seconds` 或 CRDB `clock.offset.meannanos`。阈值：全节点时钟漂移 `< 100 ms`。动作：修复 Chrony 异常节点，防 HLC 越界退出或 TSO 等待。
- [ ] **9. 保障 PD TSO 授时与 etcd 低延迟**：查 `pd_client_cmd_handle_cmds_duration_seconds`。阈值：同城取 TSO P99 `< 2 ms`，WAL `fsync` P99 `< 5 ms`。动作：盘慢或争核时 `pd-ctl member leader transfer` 切主至独占 NVMe 节点（见 [DATA-08](./08-etcd-zk-controlplane.md)）。
- [ ] **10. 解除底层 LSM `L0` 写停顿**：查 `rocksdb_l0_num_files`、`compaction_pending_bytes` 与 `write_stall_duration`。阈值：`L0` 文件数 `< 20`，Write Stall 为 `0`。动作：扩容 IOPS、适度上调后台合并并发或入口限流，避免触及 `36` 文件停写线（见 [DATA-03](./03-compaction-gc-stall.md)）。
- [ ] **11. 隔离全表扫大查询防行缓存冲垮与 OOM**：查慢日志 `Process_keys > 1,000,000` 的行存扫描。阈值：SQL 节点内存 `< 80%`（设单查询内存硬限 `1 GiB`）。动作：大表加 `TiFlash` Learner 副本并启用资源组（Resource Control）限流。
- [ ] **12. 守护 MVCC GC SafePoint 正常推进**：查 `mysql.tidb` 中 `tikv_gc_safe_point`。阈值：落后当前时间 `<= tikv_gc_life_time + 10 min`。动作：清理僵死备份锁或停滞 CDC 任务，防历史墓碑堆积拖垮扫描。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：深入理解本地 RocksDB / Pebble 写放大模型与 `L0` Write Stall 机理。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：完整推导 Multi-Raft 法定人数、`ReadIndex`、Leader 租约与 TrueTime $`2\epsilon`$ 边界。
- 📎 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md) 与 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：PD 内嵌 etcd 维护及内核态 Percolator `2PC` 与应用层 Saga 的边界对比。
- 📎 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md) 与 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：上承静态哈希分片迁移，下接跨洲超远 RTT 下的单元化多活与实时对账。

## 参考文献

[1] James C. Corbett, Jeffrey Dean et al. Spanner: Google's Globally-Distributed Database (USENIX OSDI, 2012；链接页为 ACM TOCS 31(3), 2013 期刊版) [https://research.google/pubs/spanner-googles-globally-distributed-database/](https://research.google/pubs/spanner-googles-globally-distributed-database/)

[2] Daniel Peng & Frank Dabek. Large-Scale Incremental Processing Using Distributed Transactions and Notifications (USENIX OSDI, 2010) [https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/)

[3] Rebecca Taft, Irfan Sharif et al. CockroachDB: The Resilient Geo-Distributed SQL Database (ACM SIGMOD, 2020) [https://dl.acm.org/doi/10.1145/3318464.3386134](https://dl.acm.org/doi/10.1145/3318464.3386134)

[4] Dongxu Huang, Qi Liu et al. TiDB: A Raft-based HTAP Database (PVLDB, Vol. 13, No. 12, 2020) [https://www.vldb.org/pvldb/vol13/p3072-huang.pdf](https://www.vldb.org/pvldb/vol13/p3072-huang.pdf)

[5] Sandeep S. Kulkarni, Murat Demirbas et al. Logical Physical Clocks and Consistent Snapshots in Globally Distributed Databases (OPODIS, 2014) [https://cse.buffalo.edu/tech-reports/2014-04.pdf](https://cse.buffalo.edu/tech-reports/2014-04.pdf)

[6] David F. Bacon, Nathan Bales et al. Spanner: Becoming a SQL System (ACM SIGMOD, 2017) [https://dl.acm.org/doi/10.1145/3035918.3056103](https://dl.acm.org/doi/10.1145/3035918.3056103)

[7] YugabyteDB Documentation. DocDB Storage Architecture (2024) [https://docs.yugabyte.com/stable/architecture/docdb/](https://docs.yugabyte.com/stable/architecture/docdb/)

[8] PingCAP TiDB Documentation. TiDB Storage (2024) [https://docs.pingcap.com/tidb/stable/tidb-storage/](https://docs.pingcap.com/tidb/stable/tidb-storage/)

[9] Cockroach Labs Documentation. Replication Layer (2024) [https://www.cockroachlabs.com/docs/stable/architecture/replication-layer](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer)

[10] PingCAP TiDB Documentation. Troubleshoot Hotspot Issues (2024) [https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/](https://docs.pingcap.com/tidb/stable/troubleshoot-hot-spot-issues/)

[11] Cockroach Labs Documentation. SQL Performance Best Practices (2024) [https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview](https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview)

[12] Nathan VanBenschoten. Parallel Commits: An Atomic Commit Protocol for Globally Distributed Transactions (Cockroach Labs Blog, 2019) [https://www.cockroachlabs.com/blog/parallel-commits/](https://www.cockroachlabs.com/blog/parallel-commits/)

[13] PingCAP TiDB Documentation. Analyze Transaction Latency Breakdown: 2PC, Async Commit, and 1PC (2024) [https://docs.pingcap.com/tidb/stable/latency-breakdown/](https://docs.pingcap.com/tidb/stable/latency-breakdown/)

[14] PingCAP TiDB Documentation. TiDB Pessimistic Transaction Mode (2024) [https://docs.pingcap.com/tidb/stable/pessimistic-transaction/](https://docs.pingcap.com/tidb/stable/pessimistic-transaction/)

[15] PingCAP TiDB Documentation. Follower Read (2024) [https://docs.pingcap.com/tidb/stable/follower-read/](https://docs.pingcap.com/tidb/stable/follower-read/)

[16] Cockroach Labs Documentation. Follower Reads (2024) [https://www.cockroachlabs.com/docs/stable/follower-reads](https://www.cockroachlabs.com/docs/stable/follower-reads)

[17] PingCAP TiDB Documentation. TiFlash Overview (2024) [https://docs.pingcap.com/tidb/stable/tiflash-overview/](https://docs.pingcap.com/tidb/stable/tiflash-overview/)

[18] Peter Mattis. Pebble: A RocksDB Inspired Key-Value Store Written in Go (Cockroach Labs Blog, 2020) [https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/](https://www.cockroachlabs.com/blog/pebble-rocksdb-kv-store/)

[19] Kyle Kingsbury. Jepsen: CockroachDB beta-20160829 (Jepsen Report, 2017) [https://jepsen.io/analyses/cockroachdb-beta-20160829](https://jepsen.io/analyses/cockroachdb-beta-20160829)

[20] Kyle Kingsbury. Jepsen: TiDB 2.1.7 (Jepsen Report, 2019) [https://jepsen.io/analyses/tidb-2.1.7](https://jepsen.io/analyses/tidb-2.1.7)

[21] PingCAP TiDB Documentation. Tune Region Performance (2024) [https://docs.pingcap.com/tidb/stable/tune-region-performance/](https://docs.pingcap.com/tidb/stable/tune-region-performance/)

[22] Google Cloud Documentation. Spanner Schema Design Best Practices (2024) [https://docs.cloud.google.com/spanner/docs/schema-design](https://docs.cloud.google.com/spanner/docs/schema-design)

[23] PingCAP TiDB Documentation. Store Limit (2026) [https://docs.pingcap.com/tidb/stable/configure-store-limit/](https://docs.pingcap.com/tidb/stable/configure-store-limit/)

[24] Cockroach Labs Documentation. Replication Controls (2026) [https://www.cockroachlabs.com/docs/stable/configure-replication-zones](https://www.cockroachlabs.com/docs/stable/configure-replication-zones)

[25] PingCAP TiDB Documentation. TiKV Configuration File (2026) [https://docs.pingcap.com/tidb/stable/tikv-configuration-file/](https://docs.pingcap.com/tidb/stable/tikv-configuration-file/)

[26] PingCAP TiDB Documentation. PD Configuration File (2026) [https://docs.pingcap.com/tidb/stable/pd-configuration-file/](https://docs.pingcap.com/tidb/stable/pd-configuration-file/)

[27] Cockroach Labs Documentation. Operational FAQs (2026) [https://www.cockroachlabs.com/docs/stable/operational-faqs](https://www.cockroachlabs.com/docs/stable/operational-faqs)

[28] Ben Darnell. Scaling Raft (Cockroach Labs Blog, 2015) [https://www.cockroachlabs.com/blog/scaling-raft/](https://www.cockroachlabs.com/blog/scaling-raft/)

---

上一篇：[DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md) · [目录](./README.md) · 下一篇：[DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)