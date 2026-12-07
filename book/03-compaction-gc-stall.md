# DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge

> **一句话**：前台写入之所以能在亚毫秒内返回，靠的是把物理有序重写、死元组清理与历史版本截断推迟为后台债务；一旦回收速度追不上造债速度或被未提交长快照钉死水位，RocksDB 会在 `L0 >= 36` 时把写吞吐瞬间归 `0`，PostgreSQL 会在距 `21 亿` 事务年龄上限剩 `3,000,000` 时拒绝写入，InnoDB 则会在 `History List Length` 突破 `1,000,000` 后让主键与索引查询退化成穿透百万级 Undo 链的慢查询退化。
>
> 🎯 **这篇文档解决什么问题**：线上存储最隐蔽的一类故障，表现为 CPU 与 NVMe 带宽远未打满，系统却周期性出现数秒至数十秒写停顿（Write Stall），或磁盘十几个小时翻倍、查询 `p99` 从 `2 ms` 升至 `500 ms` 以上，甚至凌晨突发全库拒写。根源往往在于只盯前台 QPS，却对 LSM 归并流控、PostgreSQL 事务号冻结半环与 InnoDB Undo Purge 水位缺乏定量护栏。本文穿透 RocksDB `9.x`、PostgreSQL `17` 与 MySQL `8.0` 后台回收内核，给出背压算术、I/O 配额公式、排障指令与故障案例复盘。
>
> 使用方式：第 1 章拆解 RocksDB 三道写停顿水线、放大权衡、SILK 削峰与 `RateLimiter` 调优；第 2 章剖析 LSM 删除墓碑扫描退化与 `10 亿` 键分片索引内存治理；第 3 章推导 PostgreSQL `32 位` 事务号回卷与 NVMe 下 Autovacuum 代价算术；第 4 章拆解 InnoDB Purge、`51.50 GiB` 长快照膨胀曲线与无锁碎片回收；第 5 章复盘三起后台回收故障与演进案例。值班救急可直接翻至第 6 章执行 12 条检查单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **异地追加写与 MVCC 消灭了前台随机覆写，却把磁盘整理变成了需要按时清偿的后台债务**。RocksDB 追加写 WAL 与 `MemTable` [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)，PostgreSQL 每次更新追加新 Heap Tuple [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)，InnoDB 原地改页但把旧镜像写入 Undo 日志 [[14]](https://dev.mysql.com/doc/refman/8.0/en/innodb-multi-versioning.html)。后台 `Compaction`、`Autovacuum` 与 `Purge` 长期欠速终会触及停写或尾延迟红线。
- **RocksDB 写停顿由三道阈值裁决，盲目调大阈值只会把短毛刺憋成分钟级停摆**。默认 `L0` 达 `20` 个或待合并字节达 `64 GiB` 即触发 `16 MiB/s` 起步的退避限速，`L0` 达 `36` 个或待合并达 `256 GiB` 则挂起前台写令吞吐归 `0`；`MemTable` 数达 `max_write_buffer_number`（默认 `2`）即停写，只有把它调到大于 `3`（如 `6`）时才会在满 `5` 个时先限速 [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。根治靠 `RateLimiter` 约束深层合并带宽，并参照 SILK 在波峰保 `Flush` 与 `L0→L1`、波谷清偿深层积压 [[4]](https://www.usenix.org/conference/atc19/presentation/balmau)。
- **LSM 大量 `Delete` 后越删越慢，源于墓碑沉底前迫使读路径线性空扫**。范围扫描跨过百万级点墓碑会耗死在比较器跳过逻辑中，宜改用 `DeleteRange` 并挂载删除比例触发器 [[6]](https://rocksdb.org/blog/2018/11/21/delete-range.html)。`10 亿` 键规模下开启两阶段分片索引与过滤器可将常驻锁定内存从 `1.38 GiB` 压至 `< 64 MiB` [[7]](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)。
- **PostgreSQL 32 位事务号可见窗口仅约 `21 亿`，旧默认 Vacuum 限速在 TB 级大表上容易饥饿**。年龄满 `200,000,000`（`2 亿`）强制拉起反回卷，距上限剩 `3,000,000`（`300 万`）直接停写 [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。旧的 `20 ms / 200 点` 限速（按 PG `14+` 的 `miss = 2` 计）将单 Worker 锁在 `1.18 MiB/s`（扫 `2 TiB` 需 `20 天`），NVMe 环境应将 `autovacuum_vacuum_cost_limit` 提至 `2000`，释放单 Worker `118.37 MiB/s` 吞吐 [[9]](https://www.postgresql.org/docs/17/runtime-config-autovacuum.html)。
- **跨小时长事务或孤儿复制槽会冻死全局回收水线，`HLL` 与最老快照年龄应列为一级告警**。`5000 TPS` 下驻留 `12 小时` 的未提交读视图会扣留 `2.16 亿` 死行，在 `50 GiB` 活数据上制造 `51.50 GiB` 膨胀（翻至 `2.03x`）；InnoDB 按经验取 `HLL > 100,000` 告警介入、`1,000,000` 为全表回溯退化红线；History 积压失控会造成严重性能退化 [[17]](https://www.percona.com/blog/innodb-transaction-history-often-hides-dangerous-debt/)。

本文把四个数据维度落到引擎后台生命周期：持久与事务剖析 MVCC 快照水位、`FrozenXID` 冻结语义与 Undo 安全界（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-02](./02-mvcc-locks-isolation.md)）；复制与共识揭示复制槽与底层 RocksDB 写停顿如何反噬上层选主心跳（见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-10](./10-mysql-pg-replication-ha.md)）；吞吐与放大核算 LSM 写放大、分片 Bloom 内存、Vacuum 限额与膨胀速率；分片与恢复落地分区剪枝、`pg_repack` / `gh-ost` 无锁整理与反回卷抢险（见 [DATA-11](./11-sharding-online-ddl.md)）。

![三类存储引擎异地写与多版本债务，都靠后台回收偿还](assets/03-compaction-gc-stall/fig-01.svg)

| 章节 | 回答的线上问题 | 引擎机制与关键水线 | 首选观测指标与工具 |
|---|---|---|---|
| 第 1 章 · RocksDB 写停顿与合并流控 | 磁盘未满为何写掉零或读 `p99` 周期跳变？ | `WriteController` 三阈值、WAF/SAF、SILK、`RateLimiter` | `LOG`、`rocksdb.cfstats`、`compaction_pending` |
| 第 2 章 · LSM 墓碑退化与分片索引 | 大批删除后为何扫描卡死？`10 亿` 键如何控内存？ | 点墓碑、`DeleteRange`、删除触发器、`Partitioned Filters` | `num-deletes`、`block-cache-pinned-usage` |
| 第 3 章 · PostgreSQL XID 回卷与 Vacuum | 为何强起反回卷仍停写？NVMe 怎样算清理配额？ | 模 $`2^{32}`$ 半环、`xidStopLimit`、`MultiXact`、代价公式 | `age(datfrozenxid)`、`pg_stat_progress_vacuum` |
| 第 4 章 · InnoDB Purge 与碎片整理 | `DELETE` 后空间为何不减？`HLL` 破百万怎么救？ | Undo 版本链、`History List Length`、表空间截断、`gh-ost` | `trx_rseg_history_len`、`innodb_trx`、`data_free` |
| 第 5–6 章 · 案例复盘与 Runbook | 突发停写或空间上涨，前 `5 分钟` 先敲哪条命令？ | Sentry/Mandrill 回卷、Uber/Discord 回收放大、12 步检查单 | 三引擎五分钟分流树与应急阈值表 |

## 第 1 章 · RocksDB 写停顿（Write Stall）解剖：三道背压水线、合并带宽争抢与 Rate Limiter

在 TiKV、Kafka Streams、Flink State Backend 与 MyRocks 中，RocksDB 承担着核心持久化角色（CockroachDB 早期也用 RocksDB，现已换成受其启发、用 Go 重写的 Pebble） [[5]](https://dl.acm.org/doi/10.1145/3483840)。LSM-Tree 靠顺序写 WAL 与内存跳表换取低延迟写入；但内存受限且磁盘 SSTable 不允许无序堆积，后台 `Flush` 与 `Compaction` 一旦落后于摄入速率，RocksDB 就会通过流控刹停前台写，避免读放大与磁盘容量在数分钟内失控 [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。

### 1.1 `WriteController` 三道背压水线：`Delayed` 指数退避与 `Stalled` 硬挂起

RocksDB 用实例级 `WriteController` 统一裁决所有列族（Column Family）的写入准入——哪怕 `8` 个列族里仅 `1` 个列族积压，同一 `DB` 实例下的全部 `WriteBatch` 也会被同步限速或挂起 [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)：

![RocksDB 三道背压阈值任一越界，前台写入即刻降速或停摆](assets/03-compaction-gc-stall/fig-02.svg)

1. **`MemTable` 队列水线（防 OOM）**：活跃 `MemTable` 写满（默认 `64 MiB`）转为 Immutable 等待 `Flush` 落盘为 `L0` SSTable。数量达 `max_write_buffer_number`（默认 `2`）即切入 Stalled 停写态；只有该值大于 `3` 时才多出一级 Delayed，例如调成 `6` 后满 `5` 个先限速、满 `6` 个再停写 [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。
2. **`L0` 重叠文件数水线（防读放大）**：`L1` 至 $`L_n`$ 层内键区间互不重叠，唯独 `L0` 由内存直刷产生、键范围全量交叠，点查未命中需遍历全部 `L0` 文件 [[2]](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction)。默认达 `level0_slowdown_writes_trigger = 20` 触发 Delayed；达 `level0_stop_writes_trigger = 36` 进入 Stalled。
3. **待合并字节数水线（防爆盘）**：引擎累加超标层的预估合并输入量（`estimate-pending-compaction-bytes`）：越过 `soft_pending_compaction_bytes_limit = 64 GiB` 启动 Delayed；突破 `hard_pending_compaction_bytes_limit = 256 GiB` 切入 Stalled [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。

进入 `Delayed` 态后，限速器以 `delayed_write_rate`（默认 `16 MiB/s`）起步；若下一统计窗口积压仍涨，配额按衰减因子（如 `0.8`）逐级下探至数十 `KiB/s`，前台线程在 `DelayWrite()` 中按写入字节换算微秒休眠让路 [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。一旦触及 `max_write_buffer_number`（默认 `2`）、`36` 或 `256 GiB` 硬红线，前台线程直接在条件变量 `bg_cv_` 上挂起，写吞吐归 `0`。RocksDB 文档也把「把停写与限速阈值调到很大」列为避开写停顿的一种做法，但这不增加 `1 MB/s` 物理合并带宽，只是放任 `L0` 文件与待合并字节继续累积，换来更高的读放大与空间放大 [[1]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)；把阈值调成 `200` 或 `2 TiB` 之前要先确认合并带宽跟得上。

### 1.2 Leveled 与 Universal 放大算术，以及 `L0→L1` 单线程瓶颈拆解

判断给定写流量是否会触发 Write Stall，先算清 $`L`$ 层、层间容量比 $`T`$、WAL 系数 $`w_{\text{wal}} = 1.0`$ 下的写放大（WAF）与空间放大（SAF）（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-22](./22-data-arithmetic.md)）：

$$\text{WAF}_{\text{leveled}} = w_{\text{wal}} + 1 + (L - 1) \cdot T, \qquad \text{SAF}_{\text{leveled}} = 1 + \frac{1}{T - 1}$$

$$\text{WAF}_{\text{tiered}} = w_{\text{wal}} + L, \qquad \text{SAF}_{\text{tiered}} = T$$

用 `tools/arith.py` 复算 `4` 层（$`L = 4`$）、$`T = 10`$、$`w_{\text{wal}} = 1`$ 的对照结果：

```bash
$ python3 tools/arith.py lsm_waf 4 10 1
leveled WAF 32.0x / SAF 1.11x, tiered WAF 5.0x / SAF 10.0x
```

- **Leveled Compaction（默认）**：数据从 $`L_{i-1}`$ 合入大 `10` 倍的 $`L_i`$ 最坏需重写 `10` 倍重叠文件，总写放大达 `32.0x`（前台灌入 `100 MB/s` 随机写需底层提供约 `3.2 GB/s` 稳态合并读写带宽），换来仅 `1.11x` 的极低空间放大 [[2]](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction)。
- **Tiered / Universal Compaction**：同层允许多个有序运行段，写放大压至 `5.0x`；但全量大合并期间新旧双份文件并存，瞬时空间放大可达 `2x` 至理论界 `10.0x`（`SAF 10.0x`），盘使用率超 `50%` 极易爆 `ENOSPC` [[22]](https://github.com/facebook/rocksdb/wiki/Universal-Compaction)。

即便磁盘总带宽充裕，RocksDB 也可能在磁盘远未打满时出现 `L0` 停写，常见病根在 `L0→L1` 默认不并行：因 `L0` 文件全范围重叠，单次 `L0→L1` 归并会占住 `L1` 重叠区间，跑完前新刷下的 `L0` 无法并发合入 `L1`，官方文档说它可能成为限制总合并速度的瓶颈 [[2]](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction)。两项配置可直接破局：一是将 `max_subcompactions` 从 `1` 调至 `4`，按 `L1` 键边界将单次大归并切分为 `4` 路并行子任务；二是保持 `level_compaction_dynamic_level_bytes = true`（RocksDB `8.4` 起默认开启），按最底层实际体量倒推各层目标大小，维持 `L0` 与基础层体积接近 `1:1` [[2]](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction)。

### 1.3 合并抢占前台 I/O：SILK 削峰填谷机制与生产 `RateLimiter` 护栏

后台合并太慢会停写，跑得太猛又会塞满 NVMe 提交队列（见 [`SRE-System` SYS-04](https://zyaochen.github.io/sre-system/04-vfs-block-nvme/)），把前台 `4 KiB` 点查 `p99` 从 `< 2 ms` 顶到 `50–150 ms`。USENIX ATC 2019 的 SILK 给出了削峰填谷准则：按离前台阻塞的远近排定后台优先级，借流量波谷偿还深层合并债务 [[4]](https://www.usenix.org/conference/atc19/presentation/balmau)：

![SILK 按前台负载削峰填谷，消除 L0→L1 合并引发的尾延迟尖峰](assets/03-compaction-gc-stall/fig-03.svg)

上图按 SILK 的机制画成示意，带宽与时间数值都是示意值，不是论文实测（论文实验给 LSM 分配的总 I/O 带宽是 `200 MB/s`）。观察 `0–60 s` 周期（刻度 `0`、`15`、`30`、`45`、`60 s`，`30 s` 波峰转波谷）：`0–30 s` 业务高峰（`350 MB/s`）期间，`MemTable Flush` 享最高优免限流（`2–12 s`、`18–27 s`），`L0→L1` 享次高优（`8–26 s`）控住 `L0 < 20`，而深层 $`L_2 \to L_n`$ 合并被主动压至 `20 MB/s` 挂起让路，守住前台 `p99 < 5 ms`；转入 `30–60 s` 波谷（`50 MB/s`）后，除常规刷盘（`40–46 s`）与 `L0→L1` 收尾（`31–44 s`）外，限流器立即释放 `450 MB/s` 带宽清偿深层积压 [[4]](https://www.usenix.org/conference/atc19/presentation/balmau)。

生产中可通过 `NewGenericRateLimiter`（开启 `auto_tuned`）与渐进刷盘复刻该防线 [[3]](https://github.com/facebook/rocksdb/wiki/Rate-Limiter)（CockroachDB 走的是另一条路：在 Pebble 之上做写入准入控制，把读放大压在默认阈值 `20` 以内 [[21]](https://www.cockroachlabs.com/blog/admission-control-in-cockroachdb/)）：

```cpp
rocksdb::DBOptions db_opts;
db_opts.max_background_jobs = 12;          // 自动按 1:3 切分 High(Flush) 与 Low(Compaction)
db_opts.max_subcompactions = 4;            // 4 路并行切分 L0->L1 大归并
db_opts.bytes_per_sync = 1048576;          // 每 1 MiB 渐进 sync_file_range，防 64 MiB 关文件毛刺
db_opts.wal_bytes_per_sync = 524288;
db_opts.rate_limiter.reset(rocksdb::NewGenericRateLimiter(
    500LL * 1024 * 1024, 100 * 1000, 10,   // 上限 500 MB/s (盘写带宽 60%~70%), fairness=10
    rocksdb::RateLimiter::Mode::kWritesOnly, true /* auto_tuned */));
```

线上定位 Write Stall 只需检索 `LOG` 与列族统计：

```bash
$ grep -E "Stalling writes|Stopping writes|Cumulative stall" /data/rocksdb/LOG | tail -n 6
2026/11/18-14:22:09.412831 [WARN] [column_family_name] Stalling writes because we have 24 level-0 files rate 13421772
2026/11/18-14:22:18.904112 [WARN] [column_family_name] Stopping writes because we have 36 level-0 files
Cumulative stall: 00:01:42.318 H:M:S, 4.7 percent
Stalls(count): 192 level0_slowdown, 14 level0_numfiles, 0 memtable_compaction, 38 pending_compaction_bytes
```

日志中限速已从 `16 MiB/s` 退避至 `13,421,772 B/s`（`12.8 MiB/s`），随后 `L0` 触及 `36` 停写 `14` 次且伴随 `38` 次 `pending_compaction_bytes` 越界，直接锁定为后台合并总带宽不足。

## 第 2 章 · LSM 隐形尾延迟隐患：删除墓碑（Tombstone）读退化与两阶段分片索引

即便监控上 `stall_micros` 为 `0`，LSM 引擎仍常因删除墓碑（Tombstone）空扫与十亿键索引元数据撑爆内存触发读退化。

### 2.1 为什么越删越慢？点墓碑、`DeleteRange` 与删除触发式合并

在追加写的 LSM-Tree 中，`db->Delete(key)` 只是向 `MemTable` 写入一条删除墓碑（`kTypeDeletion`）[[6]](https://rocksdb.org/blog/2018/11/21/delete-range.html)。在墓碑经多层 Compaction 沉降到最底层（Bottommost Level）前不能中途丢弃，否则底层旧版本会重新暴露。若把 RocksDB 当消息队列顺序写并逐条 `Delete` 队首已消费消息，`5,000,000` 条点墓碑会堆在队首；消费者每次调 `SeekToFirst()` 找第 `5,000,001` 条活消息时，`MergingIterator` 需在内存里逐键比对序列号空转跳过 `5,000,000` 个墓碑，令 `< 1 ms` 的读取劣化至 `400–900 ms`（示意量级，非官方实测）；官方博客指出逐键删除会产生大量墓碑并拖慢迭代器 [[6]](https://rocksdb.org/blog/2018/11/21/delete-range.html)。

三条生产防线可消除墓碑空扫（切勿在高峰调全库阻塞式 `CompactRange`）：
1. **连续区间清理改用 `DeleteRange(begin, end)`**：基于 `FragmentedRangeTombstoneList` 只写 `1` 条区间墓碑，迭代器遇遮蔽直接内部二分 `Seek(end)` 跨过整片已删区间 [[6]](https://rocksdb.org/blog/2018/11/21/delete-range.html)。
2. **挂载滑动窗口删除触发器**：配置 `NewCompactOnDeletionCollectorFactory(10000, 5000)`，单 SSTable 任意连续 `10,000` 键内墓碑达 `5,000` 条，就把该文件标记为待合并（need-compaction），由后台调度向下合并（见 [`table_properties_collectors.h`](https://github.com/facebook/rocksdb/blob/main/include/rocksdb/utilities/table_properties_collectors.h)）。
3. **TTL 过滤器与周期沉底**：用 `CompactionFilter` 在归并流中直接丢弃过期键免写墓碑，并设 `periodic_compaction_seconds = 604800`（`7 天`）保底清空冷层墓碑。

### 2.2 十亿键元数据内存算术：单体常驻 OOM 与两阶段分片索引（Partitioned Index/Filters）

LSM 点查靠 Bloom Filter 拦截不存在键，靠 Data Block Index 定位 `4 KiB` 数据块。给定目标假阳性率 $`p = 0.01`$（`1%`），最优每键比特数 $`b`$ 与哈希数 $`k`$ 为（见 [DATA-22](./22-data-arithmetic.md)）：

$$b = -\frac{\ln p}{(\ln 2)^2}, \qquad k = \mathrm{round}(b \cdot \ln 2)$$

复算 `1 亿`（`100,000,000`）键的 Bloom 内存开销：

```bash
$ python3 tools/arith.py bloom 100000000 0.01
9.59 bits/key, k=7 hashes, 114.3 MiB, actual FP 1.004%
```

每 `1 亿` 键需 `9.59 bits/key`、`k=7` 次哈希（实际假阳性率 `1.004%`），占 `114.3 MiB`。扩展至 `10 亿` 键时，Bloom Filter 占 `1,143.1 MiB`（`1.12 GiB`），叠加 `4 KiB` 块索引（约 `0.26 GiB`），Filter + Index 总元数据约 `1.38 GiB`（本文估算，块索引那部分取决于键值大小；官方文档给的典型值是 `256 MB` 的 SST 配 `0.5 MB` 索引、`5 MB` 过滤器 [[7]](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)）：

![两阶段分片索引将 10 亿键元数据常驻内存从 1.38 GiB 压至百 MiB](assets/03-compaction-gc-stall/fig-04.svg)

1. **单体加载并全量常驻（`cache_index_and_filter_blocks = false`）**：`1.38 GiB` 元数据游离在 `BlockCache` 外直占堆内存，易触发容器 OOM，且打开新 SSTable 集中加载数 `MiB` 单体块会产生毛刺。
2. **单体进缓存且不锁驻（常驻锁定 `0 MiB`）**：全靠缓存竞争，`3–5 MiB` 单体大过滤器一旦被扫描驱逐，点查同步重读整块会导致读 `p99` 跳变 [[7]](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)。
3. **分片索引 + 锁顶层目录（推荐）**：开启 `kTwoLevelIndexSearch`、`partition_filters = true` 与 `metadata_block_size = 4096`，将 `1.38 GiB` 元数据切为 `4 KiB` 块并开启 `pin_top_level_index_and_filter = true`；顶层目录常驻仅 `< 64 MiB`，冷分片未命中也只需按需补读 `4 KiB`；官方文档说顶层索引只占索引/过滤器总量的 `0.1%–1%` [[7]](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)。

## 第 3 章 · PostgreSQL Autovacuum 与 32 位 XID 回卷停服：从半环可见性到代价限速算术

PostgreSQL 选择了“无回滚段异地多版本”路线（见 [DATA-02](./02-mvcc-locks-isolation.md)）：`UPDATE` 不覆写旧页，直接在主表堆（Heap）插入新元组并将旧元组 `t_xmax` 标为当前事务号 [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。这让回滚只需翻转 CLOG 状态位，却把两副重担全压给后台 `Autovacuum`：清理死元组防膨胀，以及冻结（Freeze）旧事务号防 32 位 XID 回卷停写。

### 3.1 模 $`2^{32}`$ 环形空间、可见窗口半环与 `xidStopLimit` 停写五步升级

PostgreSQL 元组头的 `t_xmin` 与 `t_xmax` 各占 `4 B`（`32 位`无符号整数，共 $`2^{32} = 4,294,967,296`$）[[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。内核按模 $`2^{32}`$ 环形有符号比较裁决可见性：当前事务号前方 $`2^{31} = 2,147,483,648`$（约 `21 亿`）个事务属“过去（可见）”，后方约 `21 亿` 个属“未来（不可见）”。若某静态行在事务 `100` 写入后从未修改，当系统再推进 `2,147,483,649` 个写事务跨过半环来到 `2,147,483,749` 时，`t_xmin = 100` 会瞬间落入“未来半环”，已提交历史数据不报任何错直接对新查询隐身 [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。

因此 `VACUUM` 必须在元组年龄触及 `21 亿` 前置上 `HEAP_XMIN_FROZEN` 标志，并更新可见性映射表（VM）的 `all_frozen` 位跳过重复扫描 [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。一旦冻结受阻，PostgreSQL `17`（文档 `§24.1.5`）按五步升级直至停写：

![PostgreSQL 32 位事务号跨过 21 亿半环后，未冻结旧行会瞬间隐身](assets/03-compaction-gc-stall/fig-05.svg)

1. **常规可见半环（`< 2 亿`）**：`age(relfrozenxid)` 低于 `autovacuum_freeze_max_age`（默认 `200,000,000`）时，仅按死行比例（默认 `20%`）常规清理。
2. **强制反回卷唤醒（达 `2 亿`）**：年龄突破 `200,000,000` 立即拉起反回卷进程——即便显式配了 `autovacuum=off` 也会无视开关强制启动 [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。同批创建的百 GiB 大表同日跨过 `2 亿` 线是日间突发扫盘风暴的常见诱因。
3. **清理饥饿与阻塞（`1.18 MiB/s` 或 `MultiXact` 累积）**：受旧默认限速、长快照/孤儿槽卡住 `OldestXmin`，或高频 `FOR KEY SHARE` 共享行锁撑高 `MultiXact`（`autovacuum_multixact_freeze_max_age = 400,000,000`）拖累，冻结进度停滞 [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。
4. **告警冲刺红区（剩 `4000 万`）**：距上限剩 `40,000,000`（`xidWarnLimit`）时，每次写事务刷出 `WARNING: database must be vacuumed` [[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。
5. **`xidStopLimit` 停写（剩 `300 万`）**：距上限剩 `3,000,000` 时内核拒绝分配新 XID 的一切写请求，已在跑的事务可以继续、只读事务仍可开启；文档要求先处理悬挂 2PC、长事务与旧复制槽，再由超级用户执行普通 `VACUUM`，明确不要用 `VACUUM FULL` 或 `VACUUM FREEZE`，也无需停库进单用户模式（PG `14+` 在年龄达 `16 亿` 时还会触发 `vacuum_failsafe_age` 自动跳过索引清理全速抢冻）[[8]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。

### 3.2 NVMe 上的 Vacuum 代价限速算术：为什么默认配置必饥饿？

为什么换上 `3 GB/s` 的 NVMe，几百 GiB 大表反回卷仍要跑几天？症结在机械盘时代的代价延迟公式 [[9]](https://www.postgresql.org/docs/17/runtime-config-autovacuum.html)：扫每个 `8 KiB` 页，命中 `shared_buffers` 计 `hit = 1` 点，缺页读入计 `miss = 2` 点（PG `14` 起的默认值，PG `13` 及以前为 `10`），清理或冻结标脏加计 `dirty = 20` 点；且全局 `autovacuum_vacuum_cost_limit`（默认继承 `200`）由所有并发 Worker（默认 `autovacuum_max_workers = 3`）均分——只把 `max_workers` 调大而忘提 `cost_limit`，单表反而更慢。

按大表缺页并标脏冻结每 `8 KiB` 页计 $`2 + 20 = 22`$ 点代价，休眠周期 $`d`$（`ms`）、总配额 $`L`$、`W = 3` 个 Worker 均分下的整机总上限 $`R_{\text{total}}`$ 与单 Worker 速率 $`R_{\text{worker}}`$ 为：

$$R_{\text{total}} = \frac{L}{22} \times \frac{1000}{d} \times 8\text{ KiB}, \qquad R_{\text{worker}} = \frac{R_{\text{total}}}{W}$$

![默认 Vacuum 限速在 NVMe 上严重饥饿，调高配额后提速 10 倍](assets/03-compaction-gc-stall/fig-06.svg)

- **`20 ms / 200`（PG ≤11 的旧延迟，按 `miss = 2` 计）**：整机上限 `3.55 MiB/s`，单 Worker 仅 `1.18 MiB/s`，扫完 `2 TiB` 大表需 `20 天`；PG ≤11 实际默认 `miss = 10`，每页 `30` 点，单 Worker 只有 `0.87 MiB/s`（约 `28 天`），高频写库很容易先撞上停写线。
- **PG 14+ 默认（`2 ms / 200`；PG 12–13 延迟同为 `2 ms` 但 `miss = 10`，更慢）**：整机 `35.51 MiB/s`、单 Worker `11.84 MiB/s`，扫 `2 TiB` 仍需近 `50 小时`。
- **NVMe 调优（`2 ms / 2000`）**：设 `cost_limit=2000` 后，整机 `355.11 MiB/s`、单 Worker 跃升至 `118.37 MiB/s`，轻松越过 `6 小时` 扫完 `2 TiB` 的单表底线（`97.09 MiB/s`）。

此外，百 GiB 大表宜将 `autovacuum_vacuum_scale_factor` 改为 `0.0` 并配固定行数阈值（如 `500000`）与 `fillfactor = 85` 激活页内 HOT 更新链 [[10]](https://www.postgresql.org/docs/17/storage-hot.html)；存量膨胀不要在高峰执行锁全表的 `VACUUM FULL`，统一用 [`pg_repack`](https://reorg.github.io/pg_repack/) 在线重整 [[13]](https://reorg.github.io/pg_repack/)。线上巡检回卷与阻塞源只需两条 SQL：

```sql
-- 1. 核查各库最老 XID / MultiXact 年龄及距 21 亿半环百分比
SELECT datname, age(datfrozenxid) AS xid_age,
       round(100.0 * age(datfrozenxid) / 2147483648, 2) AS wrap_pct, mxid_age(datminmxid) AS mxid_age
FROM pg_database WHERE datallowconn ORDER BY xid_age DESC;

-- 2. 揪出钉死 OldestXmin 的长事务、孤儿复制槽与悬挂 2PC 预备事务
SELECT 'tx' AS src, pid::text AS id, age(backend_xmin) AS age, left(query, 50) AS info
FROM pg_stat_activity WHERE backend_xmin IS NOT NULL OR backend_xid IS NOT NULL
UNION ALL
SELECT 'slot', slot_name, age(xmin) + age(catalog_xmin), active::text FROM pg_replication_slots
UNION ALL
SELECT '2pc', gid, age(transaction), database FROM pg_prepared_xacts ORDER BY age DESC NULLS LAST LIMIT 10;
```

## 第 4 章 · MySQL InnoDB Purge 滞后、长快照膨胀算术与三引擎横向对比

MySQL InnoDB 原地更新聚簇索引页，将旧字段镜像写入独立 Undo 表空间并用 `DB_TRX_ID` 与 `DB_ROLL_PTR` 串成历史链 [[14]](https://dev.mysql.com/doc/refman/8.0/en/innodb-multi-versioning.html) [[16]](https://blog.jcole.us/2014/04/16/the-basics-of-the-innodb-undo-logging-and-history-system/)。`48 位`事务号消除了回卷风险，但长读视图引发的 History List 穿透退化与表空间删除空洞同样需要防范。

### 4.1 长快照锁死回收水线：`5000 TPS` 下 `51.50 GiB` 死版本膨胀复算

无论 PostgreSQL 的 `idle in transaction` 连接、MySQL `REPEATABLE READ` 下的长报表 `ReadView`，还是失活的孤儿逻辑复制槽，都会钉死全局最老可读水位（`OldestXmin` / `low_limit_no`），令晚于该水位的全部死版本无法回收（见 [DATA-02](./02-mvcc-locks-isolation.md)）。以 `5000 TPS` 写入、单版本 `256 B`、活数据 `50 GiB` 为例，复算 `10 min` 至 `12 h` 的滞留膨胀：

```bash
$ for s in 600 1800 3600 14400 43200; do python3 tools/arith.py mvcc_bloat 5000 $s 256 50; done
dead tuples 3,000,000, bloat 0.72 GiB, table size 1.01x live
dead tuples 9,000,000, bloat 2.15 GiB, table size 1.04x live
dead tuples 18,000,000, bloat 4.29 GiB, table size 1.09x live
dead tuples 72,000,000, bloat 17.17 GiB, table size 1.34x live
dead tuples 216,000,000, bloat 51.50 GiB, table size 2.03x live
```

![5000 TPS 下长快照拖住回收 12 小时，死元组膨胀至 51.50 GiB](assets/03-compaction-gc-stall/fig-07.svg)

快照驻留 `30 min` 扣留 `900 万` 死行（`2.15 GiB`，`1.04x`）；过夜驻留 `12 h`（`43,200 s`）则拦住 `2.16 亿` 死行、膨胀 `51.50 GiB`，把表体积撑至 `2.03x`，直接稀释一半 Buffer Pool 热行密度。

### 4.2 InnoDB `History List Length` 破百万退化与表空间碎片无锁回收

InnoDB 前台 `DELETE` 仅置 `deleted_flag = 1`；提交后 Undo 头页挂入回滚段历史链表，未清理事务节点数即 `History List Length`（`HLL`）[[16]](https://blog.jcole.us/2014/04/16/the-basics-of-the-innodb-undo-logging-and-history-system/)，由后台 `innodb_purge_threads`（默认 `4`）异步摘除死记录并收缩超 `1 GiB` 的独立 Undo 表空间（`innodb_undo_log_truncate = ON`）[[15]](https://dev.mysql.com/doc/refman/8.0/en/innodb-undo-tablespaces.html)。

History 积压失控会造成严重性能退化甚至占满空间 [[17]](https://www.percona.com/blog/innodb-transaction-history-often-hides-dangerous-debt/)；本文按经验取 `HLL > 100,000` 告警、`1,000,000` 为退化红线（经验阈值，Percona 原文只建议持续监控并按负载设告警）：因二级索引页只记 `PAGE_MAX_TRX_ID`，`HLL` 堆积百万时覆盖索引纷纷失效被迫回表，且聚簇索引需顺着 `DB_ROLL_PTR` 逐跳回溯成千上万节 Undo 链，单次点查逻辑读放大数十至上百倍。同时，`DELETE` 千万行仅把页标为表内 `DATA_FREE` 空洞，不向 OS 归还 `.ibd` 空间。线上标准诊断 SQL 如下：

```sql
-- 1. 查 HLL 水位与阻塞 Purge 的最老事务线程 ID (trx_mysql_thread_id)
SELECT count AS history_list_length FROM information_schema.innodb_metrics WHERE name = 'trx_rseg_history_len';
SELECT trx_id, trx_state, TIMESTAMPDIFF(SECOND, trx_started, NOW()) AS age_s, trx_mysql_thread_id
FROM information_schema.innodb_trx ORDER BY trx_started ASC LIMIT 5;

-- 2. 盘点单表 data_free 空洞碎片率（> 40% 时纳入低峰重整）
SELECT table_schema, table_name, ROUND(data_free/1073741824, 2) AS free_gib,
       ROUND(100.0 * data_free / NULLIF(data_length + index_length + data_free, 0), 1) AS frag_pct
FROM information_schema.tables WHERE engine = 'InnoDB' AND data_free > 10737418240 ORDER BY data_free DESC;
```

治理 `.ibd` 空洞遵循两条准则：时间流水表一律建 Range 分区表用 `DROP PARTITION` 秒级删文件；已产生 `> 40%` 碎片的大单表避开易引发 MDL 锁阻塞的 `OPTIMIZE TABLE`（见 [DATA-11](./11-sharding-online-ddl.md)），改用 [`gh-ost`](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)（`--alter="ENGINE=InnoDB"`）按主从延迟限流平滑重建 [[20]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)。

### 4.3 三引擎后台回收横向对齐

横向对齐 RocksDB `9.x`、PostgreSQL `17` 与 MySQL `8.0` 的后台回收控制边界：

![三引擎后台回收机制同源异构，核心水线与调优参数各异](assets/03-compaction-gc-stall/fig-08.svg)

- **RocksDB Compaction**：回收重叠键与墓碑，红线为 `L0>=36` / `256 GiB`；护栏为自动调速 `rate_limiter` 与分片索引。
- **PostgreSQL Vacuum**：清理死元组并冻结旧 XID，红线为年龄逼近 `21 亿`（剩 `300 万` 停写）；护栏为 NVMe 上设 `cost_limit=2000` 并清理孤儿复制槽。
- **InnoDB Purge**：截断 Undo 链与删标行，红线为 `HLL > 1,000,000`；护栏为 `purge_threads=4`（高写配 `8`）与查杀长读视图。

## 第 5 章 · 三起后台回收故障与演进复盘

### 5.1 【公开事故】Sentry（2015）与 Mandrill（2019）PostgreSQL XID 回卷停写事故

现象与根因：2015 年 7 月 Sentry 核心 PostgreSQL 库报 `not accepting commands to avoid wraparound data loss` 停写数小时 [[11]](https://blog.sentry.io/transaction-id-wraparound-in-postgres/)；2019 年 2 月 4 日 Mandrill 的热点分片 shard4 触发回卷保护停写，到 2 月 5 日才恢复 [[12]](https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/)。两份复盘都没有给出确切根因：Sentry 写入密集、单表极大，此前 `autovacuum_freeze_max_age` 设得过高、只用默认 `3` 个 Worker 且清理延迟过大，其中一次 autovacuum 失败或未生效、原因不明，最后截断一张巨型事件映射表才恢复写入；Mandrill 的哈希让 shard4 偏热，autovacuum「很可能」因负载落后（也可能直接失败），最后截断 TB 级的 Search 与 Url 表才让 VACUUM 跑完。整改：Sentry 换上大内存维护机，把 `autovacuum_vacuum_cost_delay` 调为 `0`、Worker 增至 `6`，并计划拆库；Mandrill 补上 XID 回卷告警。

### 5.2 【公开事故】Discord 万亿级消息从 Cassandra 合并/GC 毛刺迁往 ScyllaDB

现象与根因：Discord 早期 `177` 节点 Cassandra 集群在热点频道并发读写遇上后台 LSM Compaction 时，延迟变得不可预测 [[19]](https://discord.com/blog/how-discord-stores-trillions-of-messages)：热分区的高并发读拖慢整个节点并经 Quorum 读写扩散到更多请求，Compaction 经常落后，节点合并时出现级联延迟；JVM GC 停顿同样造成明显的延迟尖峰，严重时要人工重启节点。整改：在 API 与数据库之间加一层用 Rust 写的数据服务，做请求合并并按频道一致性哈希路由；存储迁往 C++ 编写、没有 GC 的 ScyllaDB（2022 年 5 月切换，节点从 `177` 台降到 `72` 台），历史消息读取 `p99` 从 Cassandra 的 `40–125 ms` 降到 `15 ms` [[19]](https://discord.com/blog/how-discord-stores-trillions-of-messages)。

### 5.3 【公开事故】Uber 高频更新下的 PostgreSQL 多二级索引写放大

现象与根因：Uber 2016 年的工程文章（基于 Postgres 9.2）指出，更新一行要生成新元组（新 `ctid`），表上每个索引都得跟着写；原文举例说一张有十几个索引的表，改一个只被一个索引覆盖的字段也要写进全部 `12` 个索引，WAL 随之膨胀，跨数据中心复制带宽和 WAL 归档都跟不上 [[18]](https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/)。原文没有讨论 HOT；按 PG 机制，只有被更新的列不在任何索引里、且旧行所在页有空位时才能走 HOT [[10]](https://www.postgresql.org/docs/17/storage-hot.html)。Uber 的结论是把这类场景迁到基于 MySQL 的 Schemaless；下面是本文的建议，不是 Uber 原文：PG 高频更新表应控制索引数、设 `fillfactor = 80~85` 保障 HOT 更新率 `> 80%`，或将高频翻转状态列垂直拆表。

## 第 6 章 · Runbook：后台回收积压、写停顿与空间膨胀应急排障清单

收到写停顿、空间翻倍或事务年龄告警时，先按引擎栈在 `5 分钟` 内止血定界，切勿盲目重启或在高峰执行锁表重建命令：

![线上写停顿与空间暴涨按 LSM、PG、InnoDB 三路五分钟定界](assets/03-compaction-gc-stall/fig-09.svg)

- [ ] **1. 定位 RocksDB Write Stall 触发水线**：执行 `grep -E "Stalling|Stopping|Stalls\(count\)" /data/rocksdb/LOG | tail -n 10`。阈值：稳态 `L0 < 20`（`L0>=20` 限速）、待合并 `< 64 GiB`（`64GiB`）、`stall_micros` 增量为 `0`。动作：`memtable` 积压增 Flush 线程；`L0` 或待合并积压转第 2 步提速合并，不要盲目放大停写阈值。
- [ ] **2. 校准 RocksDB Rate Limiter 与子合并并发**：核查 `rate_limiter`、`max_subcompactions` 与 `bytes_per_sync`。阈值：`Rate Limiter` 设为盘稳态写带宽 `60%–70%` 且 `auto_tuned=true`，`max_subcompactions >= 4`，`bytes_per_sync = 1 MiB`。动作：读 `p99` 周期跳变时用 `SetDBOptions` 动态下压限流上限；`L0→L1` 卡住则开启子合并并行。
- [ ] **3. 治理 LSM 删除墓碑空扫与元数据内存**：核查 `rocksdb.num-deletes-active-mem-table` 与 `block-cache-pinned-usage`。阈值：扫描跳过墓碑 `< 1,000`；`10 亿` 键顶层常驻锁定内存 `< 128 MiB`。动作：批量删除改 `DeleteRange` 并配 `CompactOnDeletionCollector`；启用 `4 KiB` 分片索引锁驻顶层目录。
- [ ] **4. 巡检 PostgreSQL XID 与 MultiXact 年龄**：运行 `SELECT datname, age(datfrozenxid), mxid_age(datminmxid) FROM pg_database`。阈值：`age(datfrozenxid) <= 5 亿`（`> 5 亿` 立即介入）、`mxid_age < 3 亿`。动作：超阈值时查杀阻塞源（第 5 步），对最老表会话级执行 `SET vacuum_cost_delay=0; VACUUM (FREEZE, INDEX_CLEANUP OFF) <tbl>;` 抢冻。
- [ ] **5. 斩断钉死 PostgreSQL `OldestXmin` 的幽灵快照**：联查 `pg_stat_activity`、`pg_replication_slots` 与 `pg_prepared_xacts`。阈值：空闲事务 `< 60 s`，无失活 `> 30 min` 孤儿复制槽，无悬挂 2PC。动作：`pg_terminate_backend` 杀长事务，`pg_drop_replication_slot` 删废弃槽，固化 `idle_in_transaction_session_timeout = '60s'`。
- [ ] **6. 解除 NVMe 上 Autovacuum 代价饥饿**：检查 `autovacuum_vacuum_cost_delay` 与 `autovacuum_vacuum_cost_limit`。阈值：NVMe 库 `cost_delay <= 2ms`、`cost_limit >= 2000`（单 Worker 达 `118.37 MiB/s`）。动作：`ALTER SYSTEM SET autovacuum_vacuum_cost_limit = 2000; SELECT pg_reload_conf();` 在线提速。
- [ ] **7. 优化 PostgreSQL 大表触发阈值与 HOT 命中率**：查 `pg_stat_user_tables` 死行率与 `n_tup_hot_upd / n_tup_upd`。阈值：死行率 `< 10%`，高频更新表 HOT 率 `> 75%`。动作：大表设 `scale_factor = 0.0, threshold = 200000, fillfactor = 85`；存量膨胀低谷跑 `pg_repack`。
- [ ] **8. 处置 InnoDB `History List Length` 上涨**：查 `innodb_metrics` 的 `trx_rseg_history_len`。阈值：稳态 `< 10,000`，`HLL > 100,000` 高优告警，`> 1,000,000` 退化红线。动作：关联 `innodb_trx` 定位最老 `trx_mysql_thread_id`，评估后 `KILL` 放行 Purge。
- [ ] **9. 保障 InnoDB Purge 线程与 Undo 在线截断**：查 `innodb_purge_threads` 与 `innodb_undo_log_truncate`。阈值：`purge_threads >= 4`（高写设 `8`），`undo_log_truncate = ON`，单 Undo 文件 `< 4 GiB`。动作：确认保留至少 `2` 个独立 Undo 表空间并适度上调 `innodb_purge_batch_size = 1000`。
- [ ] **10. 无锁回收 InnoDB 表空间碎片（`data_free`）**：运行第 4.2 节 `information_schema.tables` 空洞盘点 SQL。阈值：大表碎片率 `<= 40%`。动作：碎片 `> 40%` 时避免在高峰敲 `OPTIMIZE TABLE`，低谷用 `gh-ost --alter="ENGINE=InnoDB" --max-lag-millis=1500 --execute` 平滑回收。
- [ ] **11. 收紧代理与连接池未提交会话超时**：核查主从读写分离与事务超时策略。阈值：OLTP 主库避免跑 `> 60 s` 交互事务，PG 从库慎开无界 `hot_standby_feedback`。动作：在连接池与中间件下发慢查询与空闲事务自动熔断。
- [ ] **12. 留足磁盘容量安全余量（防回收满盘死锁）**：巡检 `df -h` 数据盘使用率。阈值：常规引擎 `< 80%`；Universal Compaction 或需跑 `pg_repack` / `gh-ost` 节点 `< 50%`。动作：超 `85%` 先挪走旧 WAL/Binlog 腾空间，不要在满盘边缘启动双倍体积的全表重整。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：B+Tree 页分裂、LSM 分层落盘与写放大系数（WAF）的物理推导。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：PostgreSQL 快照与 InnoDB `ReadView` 如何划定后台回收安全水位。
- 📎 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：CoW B+Tree（BoltDB）历史版本压缩与 `defrag` 停顿治理。
- 📎 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)：用 `gh-ost` 影子表零停服完成大表变更与空间回收。
- 📎 [DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md)：ClickHouse `Too many parts` 背压停写与 Lucene Segment 合并限流。
- 📎 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：`lsm_waf`、`bloom`、`mvcc_bloat` 等核心公式与复算脚本速查。

## 参考文献

[1] Meta RocksDB Team. RocksDB Wiki: Write Stalls (2024) [https://github.com/facebook/rocksdb/wiki/Write-Stalls](https://github.com/facebook/rocksdb/wiki/Write-Stalls)

[2] Meta RocksDB Team. RocksDB Wiki: Leveled Compaction (2024) [https://github.com/facebook/rocksdb/wiki/Leveled-Compaction](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction)

[3] Meta RocksDB Team. RocksDB Wiki: Rate Limiter (2024) [https://github.com/facebook/rocksdb/wiki/Rate-Limiter](https://github.com/facebook/rocksdb/wiki/Rate-Limiter)

[4] Oana Balmau, Florin Dinu, Willy Zwaenepoel, Karan Gupta, Ravishankar Chandhiramoorthi & Diego Didona. SILK: Preventing Latency Spikes in Log-Structured Merge Key-Value Stores (USENIX ATC, 2019) [https://www.usenix.org/conference/atc19/presentation/balmau](https://www.usenix.org/conference/atc19/presentation/balmau)

[5] Siying Dong, Andrew Kryczka, Yanqin Jin & Michael Stumm. RocksDB: Evolution of Development Priorities in a Key-Value Store Serving Large-Scale Applications (ACM Transactions on Storage, 2021) [https://dl.acm.org/doi/10.1145/3483840](https://dl.acm.org/doi/10.1145/3483840)

[6] Abhishek Madan. DeleteRange: A New Native RocksDB Operation (RocksDB Engineering Blog, 2018) [https://rocksdb.org/blog/2018/11/21/delete-range.html](https://rocksdb.org/blog/2018/11/21/delete-range.html)

[7] Meta RocksDB Team. RocksDB Wiki: Partitioned Index/Filters (2024) [https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)


[8] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Preventing Transaction ID Wraparound Failures (2024) [https://www.postgresql.org/docs/17/routine-vacuuming.html](https://www.postgresql.org/docs/17/routine-vacuuming.html)

[9] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Automatic Vacuuming (2024) [https://www.postgresql.org/docs/17/runtime-config-autovacuum.html](https://www.postgresql.org/docs/17/runtime-config-autovacuum.html)

[10] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Heap-Only Tuples (HOT) (2024) [https://www.postgresql.org/docs/17/storage-hot.html](https://www.postgresql.org/docs/17/storage-hot.html)

[11] David Cramer. Transaction ID Wraparound in Postgres (Sentry Engineering Blog, 2015) [https://blog.sentry.io/transaction-id-wraparound-in-postgres/](https://blog.sentry.io/transaction-id-wraparound-in-postgres/)

[12] Eric Muntz. What We Learned from the Recent Mandrill Outage (Mailchimp, 2019) [https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/](https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/)

[13] Reorg Project Contributors. pg_repack: Reorganize Tables in PostgreSQL Databases with Minimal Locks (2024) [https://reorg.github.io/pg_repack/](https://reorg.github.io/pg_repack/)

[14] Oracle Corporation. MySQL 8.0 Reference Manual: InnoDB Multi-Versioning (2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-multi-versioning.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-multi-versioning.html)

[15] Oracle Corporation. MySQL 8.0 Reference Manual: Undo Tablespaces (2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-undo-tablespaces.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-undo-tablespaces.html)

[16] Jeremy Cole. The Basics of the InnoDB Undo Logging and History System (Jeremy Cole Technical Blog, 2014) [https://blog.jcole.us/2014/04/16/the-basics-of-the-innodb-undo-logging-and-history-system/](https://blog.jcole.us/2014/04/16/the-basics-of-the-innodb-undo-logging-and-history-system/)

[17] Peter Zaitsev. Innodb Transaction History Often Hides Dangerous 'Debt' (Percona Database Performance Blog, 2014) [https://www.percona.com/blog/innodb-transaction-history-often-hides-dangerous-debt/](https://www.percona.com/blog/innodb-transaction-history-often-hides-dangerous-debt/)

[18] Evan Klitzke. Why Uber Engineering Switched from Postgres to MySQL (Uber Engineering Blog, 2016; Wayback archive) [https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/](https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/)

[19] Bo Ingram. How Discord Stores Trillions of Messages (Discord Engineering Blog, 2023) [https://discord.com/blog/how-discord-stores-trillions-of-messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)

[20] Shlomi Noach. gh-ost: GitHub's Online Migration Tool for MySQL (GitHub Blog, 2016) [https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)

[21] Sumeer Bhola. Admission Control in CockroachDB (Cockroach Labs Blog, 2022) [https://www.cockroachlabs.com/blog/admission-control-in-cockroachdb/](https://www.cockroachlabs.com/blog/admission-control-in-cockroachdb/)

[22] Meta RocksDB Team. RocksDB Wiki: Universal Compaction (2024) [https://github.com/facebook/rocksdb/wiki/Universal-Compaction](https://github.com/facebook/rocksdb/wiki/Universal-Compaction)

---

上一篇：[DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md) · [目录](./README.md) · 下一篇：[DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)
