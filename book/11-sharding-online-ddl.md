# DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链

> **一句话**：单机关系型数据库撞上主库写墙与 TB 级恢复时间墙后，堆只读从库、裸跑业务双写或直接敲 `ALTER TABLE` 容易诱发跨库脏写与 `3 s` 全站元数据锁（MDL）阻塞——唯有按一致性哈希环与热键拆桶控制倾斜、用快照加行日志追平的五步状态机替代裸双写、并以 `INSTANT` 变更搭配 `gh-ost` 影子表与 `2 s` 锁超时护栏，才能在百 TB 规模下不停机扩展与演进。
>
> 🎯 **这篇文档解决什么问题**：突破单主容量极限后，常见的三类生产故障往往在演进操作中触发——一是见热点打满单分片就盲目把分片数翻倍，却忽略幂律指数 $`s > 1.0`$ 时单热键倾斜达 `13.37x`，且放任无分片键查询向 `64` 个分片扇出广播拉高尾延迟；二是拆片时在代码里写“先写旧库再写新库”裸双写，并发乱序与局部超时制造持久脏行；三是以为加字段只需 `0.1 s` 就裸敲 `ALTER TABLE`，遇到未提交慢查询触发 MDL 排他锁插队，在 `3 s` 内积压 `3000` 线程占满连接池。本篇从分片倾斜算术、流式拆片协议、MDL 锁机制到 `gh-ost` 追平收敛边界建立完整工程闭环。
>
> 使用方式：第 1 章推导一致性哈希路由、Zipf 倾斜算术与全局二级索引两跳寻址；第 2 章拆解裸双写陷阱与五步零停机拆片状态机；第 3 章解剖 MDL 与 `ACCESS EXCLUSIVE` 阻塞链及 `INSTANT` / `CONCURRENTLY` 边界；第 4 章剖析 `gh-ost` 无触发器状态机与追平窗口发散算术；第 5 章复盘三起水平拆片与无锁变更演进案例。线上应急请直翻第 6 章执行 12 步止血清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **读写分离治不了主库写墙，单实例跨过 `2 TiB` 或写上限后宜拆向 `64–256` 逻辑分片**。所有只读从库都需全量重放主库 `100%` 的 `ROW Binlog / WAL` 写入流（见 [DATA-10](./10-mysql-pg-replication-ha.md)）；切分为 `64–256` 个逻辑分片后，既分摊写入与 B+Tree 缓冲池压力，也将单分片物理快照恢复 `RTO 压回 30 min 内`（Vitess 建议单分片约 `250 GB`、全量恢复预计 `15 min` 内，并非硬上限）[[3]](https://vitess.io/docs/faq/operating-vitess/overview/am-i-really-limited-to-250-gb-as-my-tablet-size/)。
- **Zipf 指数 $`s > 1.0`$ 后单纯加分片救不了单热键倾斜，需靠热键加盐拆桶或大租户独立片解耦**。`64` 分片、总吞吐 `128000 QPS`、`100000` 键规模下，`s=0.0` 最热分片仅 `2129.0 QPS`（均值 `2000.0 QPS` 的 `1.06x`）；而 `s=1.2` 时最热分片升至 `26746.7 QPS`（倾斜达 `13.37x`）[[6]](https://archive.org/details/in.ernet.dli.2015.90211)。
- **非分片键查询应避免 `64` 路扇出广播，改用异步映射表收束为两跳点查**。单分片 `p99 = 15 ms` 时，`64` 路并发广播遇到慢分片的概率达 $`1 - 0.99^{64} = 47.4\%`$ [[5]](https://dl.acm.org/doi/10.1145/2408776.2408794)；建按 `order_no` 哈希存 `user_id` 的 Lookup 映射表并由 Binlog / Outbox 异步补写，可收敛为 `2` 跳精确点查 [[4]](https://vitess.io/docs/24.0/reference/features/vindexes/)。
- **拆片不要采用业务裸双写，统一走“快照拷贝 + 日志追平 + `CRC32` 对账 + 秒级切流 + `72 h` 反向复制”五步状态机**。利用 Vitess `Reshard` 或 PG 逻辑复制槽把延迟追至 `< 1 s`，可在 `1–10 s` 禁写窗口内原子翻转路由并保留反向复制回退通道（本文建议观察 `72 h`） [[7]](https://vitess.io/docs/24.0/reference/vreplication/) [[8]](https://www.postgresql.org/docs/17/logical-replication.html) [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。
- **原生 DDL 应设 `lock_timeout = 2 s`；重排大表走 `gh-ost` 并避开高写入时段**。未提交长查询阻塞排他锁后，MDL 高优插队会在 `3 s` 内拦截 `3000` 读写连接 [[9]](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)。加列优先选 `0 行拷贝` 的 `INSTANT` [[10]](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)；重排 `200,000,000` 行表走 `gh-ost` [[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/) 时，写入从 `3,000 行/s` 升至 `13,500 行/s` 会令总耗时从 `208.3 min` 发散至 `1666.7 min`（`27.8 h`）。

本文对应全书四个数据维度中的分片与恢复（一致性哈希拆片、在线迁移 `CRC32` 对账、分片级 `30 min` 快照恢复与无锁 Schema 演进），同时紧密咬合吞吐与放大（消除扇出广播读放大与触发器双写放大，见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-04](./04-pool-slowquery-overload.md)）、持久与事务（MDL 表级元数据锁与 MVCC 长事务阻塞链，见 [DATA-02](./02-mvcc-locks-isolation.md)）以及复制与共识（基于 `GTID / LSN` 水位的增量流追平与从库 `< 1000 ms` 延迟闭环限流，见 [DATA-10](./10-mysql-pg-replication-ha.md)）。

![单机写墙倒逼从读写分离走向水平分片与无锁变更](assets/11-sharding-online-ddl/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 水平分片与倾斜算术 | 分多少片合适？大租户热键与非分片键查询怎么破？ | 一致性哈希环、Zipf 偏斜公式、Lookup 两跳索引 | `arith.py shard_hotspot`、Keyspace Range |
| 第 2 章 · 在线无损拆片状态机 | 为什么业务双写易出脏数据？怎样把切流停写压进 `10 s`？ | 快照位点对齐、ROW 日志过滤、反向复制回退 | Vitess `Reshard`、`pg_create_logical_replication_slot` |
| 第 3 章 · MDL 锁阻塞与原生 DDL | 为何 `0.1 s` 加列能在 `3 s` 堵住全站连接池？ | MDL 排他锁高优插队、`INSTANT` `64` 版本界、`CONCURRENTLY` | `metadata_locks`、`lock_wait_timeout = 2` |
| 第 4 章 · `gh-ost` 解剖与追平算术 | 无触发器影子表如何保一致？晚高峰跑 DDL 为何追不平？ | 同连接增量覆盖仲裁、双连接 `RENAME`、追平双曲方程 | `arith.py ddl_copy`、`gh-ost` Socket 节流 |
| 第 5–6 章 · 案例复盘与 Runbook | 线上单库冲顶、切流漂移或 MDL 锁等待时如何 `5 min` 止血？ | 三起工程演进复盘、四路定界与 12 步应急清单 | `sys.schema_table_lock_waits`、`panic-flag` |

## 第 1 章 · 水平分片拓扑与倾斜算术：一致性哈希、Zipf 幂律热键与全局二级索引

单主库写入 CPU 突破 `80%` 或单表突破 `5 亿` 行时，继续挂载只读副本降不下主库的写入负载，还会因更多 Binlog Dump 线程争抢网络与 I/O 加剧主从延迟。

### 1.1 单机写墙的三重物理天花板与 `64–256` 逻辑分片准则

关系型数据库从主从读写分离迈向水平分片，受制于三条单机物理边界：

1. **全量重放写墙**：主库承受 `100%` 脏页刷盘与日志写入，且每台从库都需全量重放同一份 WAL / `ROW Binlog` 流（见 [DATA-10](./10-mysql-pg-replication-ha.md)）；业务写入一旦超过单机并行回放上限（常见 NVMe 实例 `20,000–50,000` 行/s），全集群延迟便单调发散。
2. **B+Tree 缓冲池悬崖**：单表涨至 `2 TiB`、热索引页溢出 `128 GiB` Buffer Pool 后，唯一索引校验与页分裂（见 [DATA-01](./01-btree-lsm-wal.md)）退化为随机磁盘读。
3. **恢复与变更时间墙**：单库 `4 TiB` 物理快照拉取加日志回放耗时数小时（见 [DATA-05](./05-corruption-backup-pitr.md)），大表索引重建同样可能以小时计（本文估算）。

水平分片按分片键（`user_id / tenant_id`）将状态切分为独立故障域。即便初期仅有 `4` 台物理主机，也宜一次性规划 `64–256` 分片（每机初期承载 `16–64` 个逻辑片），将单分片压在 `100–500 GiB` 内（Vitess 建议约 `250 GB`，主要由故障后恢复时间决定）[[3]](https://vitess.io/docs/faq/operating-vitess/overview/am-i-really-limited-to-250-gb-as-my-tablet-size/)：热索引可常驻内存、单分片物理快照恢复 `RTO 压回 30 min 内`，后续扩容只需整片搬迁（`MoveTables`）而免改哈希函数。

### 1.2 一致性哈希范围映射与 Zipf 幂律热键倾斜算术

静态取模 $`\text{hash}(k) \bmod M`$ 在非翻倍扩容（如 `64` 扩 `80`）时会令约 `80%` 的键重新映射（$`1 - M/M' = 20\%`$ 只是一致性哈希能做到的理论下界）。Vitess 把分片键哈希成定长 Keyspace ID，再让每个分片负责一段 Keyspace ID 区间，拆分时只替换被拆的那个分片 [[4]](https://vitess.io/docs/24.0/reference/features/vindexes/)；它与 Karger 一致性哈希 [[1]](https://dl.acm.org/doi/10.1145/258533.258660)、Dynamo 的哈希环分区 [[2]](https://dl.acm.org/doi/10.1145/1294261.1294281) 追求的是同一目标——扩容只搬动少量数据：先对 `user_id` 做无偏哈希（如 `xxHash64`）映射至 $`[0x0000\dots, 0x\text{FFFF}\dots]`$ 环空间以打散自增写热点；再让每个分片负责一段左闭右开区间（如 `-40`、`40-80`、`80-c0`、`c0-`）。当 `80-c0` 过热一拆二为 `80-a0` 与 `a0-c0` 时，其余分片零扰动，搬迁量等于理论下界 $`1/M`$。

但哈希只能均匀分散“键”，拆不开打向同一个热键的流量。多租户 SaaS 与社交头部账户流量服从 Zipf 幂律分布 [[6]](https://archive.org/details/in.ernet.dli.2015.90211)：在 $`K`$ 个活跃键、偏斜指数 $`s`$ 下，第 $`k`$ 名热键流量占比为：

$$p_k = \frac{k^{-s}}{H_{K, s}}, \qquad H_{K, s} = \sum_{i=1}^{K} i^{-s}$$

设 $`M`$ 分片均值为 $`\bar{Q} = Q_{\text{total}} / M`$（对应 `tools/arith.py shard_hotspot`）：均匀随机到达（$`s = 0.0`$）时最热分片由泊松波动决定 $`Q_{\text{hot}} \approx \bar{Q} + \sqrt{2 \bar{Q} \ln M}`$；而幂律主导（$`s > 0`$）时 Top-1 热键独占 $`Q_{\text{total}} / H_{K, s}`$ 并完整压在单一分片上，最热分片吞吐与倾斜度为：

$$Q_{\text{hot}} = \frac{Q_{\text{total}}}{H_{K, s}} + \frac{Q_{\text{total}} \left(1 - 1 / H_{K, s}\right)}{M}, \qquad \text{Skew} = \frac{Q_{\text{hot}}}{\bar{Q}} = 1 + \frac{M - 1}{H_{K, s}}$$

当 $`s > 1.0`$ 时 $`H_{K, s}`$ 收敛于常数，盲目翻倍分片数 $`M`$ 只会让均值减半，最热分片绝对流量几乎不变，倾斜倍数反而随 $`M`$ 线性放大。复算 `64` 分片、总吞吐 `128000 QPS`、`100000` 键规模下的负载演进（均值 `2000.0 QPS`，纵轴上限 `48000 QPS`）：

```bash
$ for s in 0.0 0.8 1.0 1.2 1.4; do
    printf "s=%s -> " "$s"
    python3 tools/arith.py shard_hotspot 64 128000 "$s" 100000
  done
s=0.0 -> mean 2000.0 QPS/shard, hottest 2129.0 QPS/shard (1.06x skew)
s=0.8 -> mean 2000.0 QPS/shard, hottest 4765.4 QPS/shard (2.38x skew)
s=1.0 -> mean 2000.0 QPS/shard, hottest 12421.7 QPS/shard (6.21x skew)
s=1.2 -> mean 2000.0 QPS/shard, hottest 26746.7 QPS/shard (13.37x skew)
s=1.4 -> mean 2000.0 QPS/shard, hottest 42901.8 QPS/shard (21.45x skew)
```

![Zipf 指数超 1.0 后单纯加分片救不了单热键倾斜](assets/11-sharding-online-ddl/fig-02.svg)

`s=0.0`（`2129.0 QPS`，`1.06x`）与 `s=0.8`（`4765.4 QPS`，`2.38x`）下普通哈希仍可控；跨过 `s=1.0`（`12421.7 QPS`，`6.21x`）进入 `s=1.2`（`26746.7 QPS`，`s=1.2 倾斜达 13.37x`）与 `s=1.4`（`42901.8 QPS`，`21.45x`）后单分片过载。解法主要有两条：写热点加盐拆桶（拼接随机后缀 `salt ∈ [0, 15]` 把单键打散至 `16` 片，读时小扇出归并）与大租户独立分片（在哈希环上叠加目录路由表，将 Top `0.1%` 大租户绑定专属物理分片隔离）。

### 1.3 跨分片扇出反模式与全局二级索引（Lookup Vindex）两跳点查

按 `user_id` 分片后，客服与支付回调常需按订单号执行 `SELECT * FROM orders WHERE order_no = ?`。若向全部 `64` 分片并发广播（`64 路并发` Scatter-Gather），按《The Tail at Scale》尾延迟定律 [[5]](https://dl.acm.org/doi/10.1145/2408776.2408794)，单分片 `p99 = 15 ms` 时，全链路遇到至少一个慢分片的概率达：

$$P(\text{慢一即卡}) = 1 - (1 - 0.01)^{64} = 1 - 0.99^{64} \approx 47.4\%$$

除在内部生成的 `order_no` 中直接植入 `user_id` 哈希低位的基因嵌入法（`1` 跳直达）外，外部单号通用解法是建全局二级索引映射表（Vitess Lookup Vindex） [[4]](https://vitess.io/docs/24.0/reference/features/vindexes/)：

![跨分片二级索引靠异步映射表把扇出读收束为两跳点查](assets/11-sharding-online-ddl/fig-03.svg)

1. **两跳点查读链路**：建窄表 `order_no_lookup(order_no PRIMARY KEY, user_id)` 并按 `order_no` 哈希分片。查询时第 1 跳查映射命中唯一索引分片取出 `user_id`，第 2 跳精确点查按 `user_id` 命中唯一目标数据分片，将 `64` 路扇出收敛为 `2` 次单键点查。
2. **一致性写链路**：强唯一场景（如邮箱）用 `Consistent Lookup Vindex` 带锁两步回填 [[4]](https://vitess.io/docs/24.0/reference/features/vindexes/)；高吞吐订单场景避免主路径 2PC（见 [DATA-09](./09-2pc-saga-outbox.md)），让主表与本地 `Outbox` 同事务落盘，再由 Binlog 异步补写幂等更新映射表（未命中且创建 `< 5 s` 的少数新单才降级回查）。

## 第 2 章 · 在线无损拆片与迁移工程：为什么裸双写易出脏数据，以及五步状态机切换

### 2.1 为什么不要在应用代码里硬写“裸双写”迁移

在业务代码里加开关“先写 `DB_old` 再写 `DB_new`”缺乏全局定序点，高并发下易出静默脏数据：① 并发更新乱序覆盖（线程 $`T_1`$ 改 `100` 在写完旧库后 GC 停顿 `15 ms`，线程 $`T_2`$ 改 `200` 完成双写，$`T_1`$ 苏醒把新库覆写回 `100`，新旧库状态分裂）；② 存量回填覆盖实时新写（慢速回填脚本用旧快照覆写刚提交的新状态）；③ 第二跳超时半提交（旧库已提交无法回滚）。因此，Vitess `Reshard` [[7]](https://vitess.io/docs/24.0/reference/vreplication/)、Shopify `Ghostferry` [[18]](https://shopify.engineering/mysql-database-shard-balancing-terabyte-scale) 与 Figma 拆片流水线 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/) 均遵循同一原则：应用始终只写单一源分片，新分片全量与增量均由源库底层 `ROW Binlog / WAL` 的 `GTID / LSN` 全序流单向驱动。

### 2.2 零停机分片拆分的五步闭环状态机

![零停机分片拆分靠五步状态机把切换停写压到秒级](assets/11-sharding-online-ddl/fig-04.svg)

- **阶段 1 · `T-24h` 一致性快照拷贝**：在源从库冻结瞬时读视图并记录精确 `GTID / LSN` 水位（MySQL `START TRANSACTION WITH CONSISTENT SNAPSHOT`；PG `pg_create_logical_replication_slot` [[8]](https://www.postgresql.org/docs/17/logical-replication.html)），按新分片键过滤并行流式拉取源片存量行，记录分块主键水位 `lastpk`。
- **阶段 2 · `T-4h` 增量日志追平**：从阶段 1 精确位点订阅 `ROW` Binlog/WAL，按目标键区间过滤行事件并幂等回放（`<= lastpk` 实时覆写，`> lastpk` 交后续块拷贝自然带过）[[7]](https://vitess.io/docs/24.0/reference/vreplication/)，直至复制延迟压入 `< 1 s`。
- **阶段 3 · `T-1h` 全量对账与影子读**：启动在线对账（如 `VDiff` 逐行比对源与目标全部行，要求不一致行数为 `0`）；随后在代理层将 `1%→100%` 读流量旁路镜像至新分片比对结果并预热 Buffer Pool。
- **阶段 4 · `T=0` 秒级禁写原子切流**：源片设 `super_read_only = ON` 等待在途短事务落盘（超 `3 s` 立即放弃回退），读取末位 `GTID_final / LSN_final`，等目标片百毫秒追平后建立反向位点，在 `1–10 s` 内原子翻转路由表 [[7]](https://vitess.io/docs/24.0/reference/vreplication/) [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。
- **阶段 5 · `T+72h` 反向复制兜底观察**：切流瞬间自动启动新片向旧片实时回流增量的反向复制流 [[7]](https://vitess.io/docs/24.0/reference/vreplication/)，防止新片上线数小时后因异常回退丢失新写入数据；稳定观察 `72 h` 无异常后再下线旧片。

### 2.3 Vitess `Reshard` 与 PostgreSQL 逻辑复制拆片生产实操

在 Vitess 集群中，将热点分片 `80-c0` 在线一拆为二（`80-a0` 与 `a0-c0`）全流程由内置 VReplication 状态机托管，核心运维控制流与核验命令如下 [[7]](https://vitess.io/docs/24.0/reference/vreplication/)：

```bash
# 阶段 1-2：基于一致性快照位点 + Keyspace ID 过滤启动流式拆片并巡检延迟 <= 1s
vtctldclient Reshard --target-keyspace commerce create \
  --workflow split_80_c0 --source-shards "80-c0" \
  --target-shards "80-a0,a0-c0" --tablet-types "RDONLY,REPLICA"
vtctldclient Reshard --target-keyspace commerce show --workflow split_80_c0

# 阶段 3：执行 VDiff 逐行在线对账（需 0 mismatch）并灰度切换只读副本流量
vtctldclient VDiff --target-keyspace commerce --workflow split_80_c0 create
vtctldclient VDiff --target-keyspace commerce --workflow split_80_c0 show last
vtctldclient Reshard --target-keyspace commerce switchtraffic \
  --workflow split_80_c0 --tablet-types "rdonly,replica"

# 阶段 4-5：主库秒级禁写原子割接（自动建反向流）；72 h 稳定后 complete（异常则 reversetraffic）
vtctldclient Reshard --target-keyspace commerce switchtraffic \
  --workflow split_80_c0 --tablet-types "primary" --timeout 5s
vtctldclient Reshard --target-keyspace commerce complete --workflow split_80_c0
```

原生 PostgreSQL（`15+` 支持 `WHERE` 行过滤发布）拆片遵循同样的位点握手法则 [[8]](https://www.postgresql.org/docs/17/logical-replication.html)（Figma 没有用行过滤，而是把整份数据复制过去、再只放行属于本分片的读写 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)）：

```sql
CREATE PUBLICATION pub_shard_even FOR TABLE orders
  WHERE (abs(hashtextextended(user_id::text, 0)) % 2 = 0);

CREATE SUBSCRIPTION sub_shard_even
  CONNECTION 'host=pg-src-primary port=5432 dbname=prod user=repl_admin'
  PUBLICATION pub_shard_even
  WITH (copy_data = true, create_slot = true, synchronous_commit = off);

-- 阶段 4 割接前对账：源库置只读查 pg_current_wal_lsn()，确认槽位 lag_bytes == 0（在源库执行）
SELECT slot_name, confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS lag_bytes
FROM pg_replication_slots WHERE slot_name = 'sub_shard_even';
```

注意 PG 逻辑拆片的运维边界：逻辑复制槽停滞未消费会导致源库 WAL 持续堆积直至满盘停机（见 [DATA-03](./03-compaction-gc-stall.md)、[DATA-10](./10-mysql-pg-replication-ha.md)）。开启拆片前，源库应设 `max_slot_wal_keep_size` 上限，宁让异常槽失效重跑，也不拖停源库。

## 第 3 章 · 元数据锁（MDL）阻塞链与原生 DDL 边界：`3 秒` 堵住全表的物理机制

分片将单库体积压回可控区间后，日常迭代中高风险操作往往来自表结构变更（Schema Migration）：不少线上连接池占满故障，起因只是研发在下午平峰期执行了一条预期耗时 `0.1 s` 的 `ALTER TABLE ... ADD COLUMN`。

### 3.1 【示意】元数据锁（MDL）排他插队：一条 `60 s` 长查询如何在 `3 秒` 内阻塞 `3000` 连接

MySQL Server 层用表级元数据锁（MDL）防止事务期间表定义被修改 [[9]](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)：常规 `SELECT` 自动获 `SHARED_READ`、DML 获 `SHARED_WRITE`，均直至事务提交才释放；而任何 `ALTER TABLE`（包括 `INSTANT` 加列在准备与提交瞬间）都需申请 `EXCLUSIVE` 排他锁 [[10]](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)。关键机制在于 MDL 锁调度器赋予等待中的 `EXCLUSIVE` 锁高于后续共享锁的插队优先级 [[9]](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)：

![一条未提交长查询借 MDL 排他锁在 3 秒内堵死全表](assets/11-sharding-online-ddl/fig-05.svg)

1. **`T=0 s`**：慢查询会话 A 执行 `BEGIN; SELECT 大表`（或未提交事务挂起 `60 s`），持有 `SHARED_READ` 未释放。
2. **`T=10 s`**：变更会话 B 发起本仅需 `0.1 s` 的加列 `ALTER TABLE` 请求 `EXCLUSIVE` 锁，受阻于会话 A 并挂在等待队列最前端。
3. **`T=10–13 s`**：业务会话群 C 的 `1000 QPS` 常规读写请求共享锁时全部被排在 `EXCLUSIVE` 之后，短短 `3 s` 积压 `3000` 个后续读写连接（`3000 线程`），迅速占满连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。PostgreSQL 的 `ALTER TABLE` 申请 `AccessExclusiveLock` 阻塞 `AccessShareLock` 时同样会引发相同的队头阻塞 [[11]](https://www.postgresql.org/docs/17/explicit-locking.html) [[22]](https://docs.gitlab.com/development/migration_style_guide/)。

### 3.2 `INSTANT`、`INPLACE` 与 `CONCURRENTLY` 的真实边界与暗礁

![大表结构变更优先选 INSTANT，重排表必须走 gh-ost](assets/11-sharding-online-ddl/fig-06.svg)

1. **`INSTANT` 元数据（加列首选，`64` 版本上限）**：MySQL `8.0.12/8.0.29+` 仅改数据字典、`0 行拷贝`、主从延迟 `< 10 ms`，配合 `2 s` 自动放弃护栏开销很小 [[10]](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)。但每次加删列都会递增 `TOTAL_ROW_VERSIONS`，行版本上限封顶 `64 版格式`——满 `64` 版后继续执行会报错（漏写 `ALGORITHM=INSTANT` 甚至静默退化全表拷贝），需用 `gh-ost` 重建清零。
2. **原生 `INPLACE`（大表从库积压源）**：引擎内重建索引不可按复制延迟刹停，且主库跑完数十分钟落盘后才将单条 DDL 写入 Binlog，从库收到后从零重跑，导致主从延迟升至数十分钟至数小时（见 [DATA-10](./10-mysql-pg-replication-ha.md)）[[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)。
3. **`gh-ost` 影子表（重排大表常用方案）**：新建干净影子表，伪从库拉 `ROW Binlog`，从库延迟超过 `--max-lag-millis`（下文示例设 `1000 ms`，默认 `1500 ms`）即暂停，最终以 `3 s` 双连接切换收尾 [[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/) [[14]](https://github.com/github/gh-ost/tree/master/doc)。

PostgreSQL 无锁变更对应规程为 [[11]](https://www.postgresql.org/docs/17/explicit-locking.html) [[12]](https://www.postgresql.org/docs/17/sql-createindex.html) [[22]](https://docs.gitlab.com/development/migration_style_guide/)：`11+` 加静态默认值列免重写（避开 `random()` 等易失默认值）；建删索引带 `CONCURRENTLY`（失败残留 `indisvalid = false` 的 `INVALID` 废索引需先 `DROP INDEX CONCURRENTLY` 清理）；加外键/检查约束拆为 `NOT VALID` + `VALIDATE CONSTRAINT` 两步。

### 3.3 防 MDL 阻塞的锁超时护栏与阻塞链定位 SQL

无论变更看起来多么轻量，生产环境执行原生 DDL 前均应绑定会话级锁超时 + 退避重试循环（本文取 `2 s`；GitLab `with_lock_retries` 从 `100 ms` 起按阶梯放宽）[[22]](https://docs.gitlab.com/development/migration_style_guide/)，避免排他锁在等待队列里停留超过 `2 s`：

```sql
-- MySQL 8.0 安全加列标准范式：显式指定 ALGORITHM=INSTANT（防静默退化拷贝）+ 2s 锁超时自动让路
SELECT NAME, TOTAL_ROW_VERSIONS FROM information_schema.INNODB_TABLES
WHERE NAME = 'commerce/orders';  -- 先核验 TOTAL_ROW_VERSIONS < 64

SET SESSION lock_wait_timeout = 2;
ALTER TABLE orders ADD COLUMN risk_score INT NOT NULL DEFAULT 0, ALGORITHM=INSTANT;
```

```sql
-- PostgreSQL 安全变更标准范式（GitLab with_lock_retries 核心原理）：2s 拿不到锁立即回滚重试
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5s';
ALTER TABLE orders ADD COLUMN risk_score INT NOT NULL DEFAULT 0;
COMMIT;
```

当线上已经出现 `Waiting for table metadata lock` 连接堆积时，通过 `performance_schema.metadata_locks`（MySQL `8.0` 默认开启 [[17]](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-metadata-locks-table.html)）或 `sys.schema_table_lock_waits` 可在 `1 s` 内定位阻塞会话：

```sql
-- MySQL 8.0 精准定位 MDL 阻塞源头线程与排队中的 DDL 线程
SELECT waiting_pid, waiting_lock_type, LEFT(waiting_query, 60) AS blocked_ddl,
       blocking_pid, blocking_lock_type, sql_kill_blocking_connection
FROM sys.schema_table_lock_waits;
```

止血先后顺序尤为关键：第一步优先 `KILL <waiting_pid>`（即卡在队列头部的变更会话 B 的 DDL 线程）。只要排他锁请求消失，后面积压的 `3000` 个常规读写共享锁会在毫秒级全部放行，线上流量迅速恢复；第二步再去排查并 `KILL <blocking_pid>`（未提交的慢查询会话 A），避免只杀慢查询却让未知耗时的重排 DDL 顺势拿到锁继续阻塞表读写。

## 第 4 章 · `gh-ost` 无触发器在线 DDL 解剖与追平收敛算术

当业务需要修改列数据类型（`INT` 升 `BIGINT`）、调整联合主键顺序、转换字符集（`utf8mb3` 升 `utf8mb4`）或回收碎裂表空间时，全表物理重排不可避免。此时行业为何从早期的 `pt-online-schema-change` 转向了 `gh-ost` 与 Vitess VReplication？

### 4.1 为什么触发器方案（`pt-osc`）在高并发写主库上风险较高

`pt-online-schema-change` 在原表挂载 `AFTER INSERT/UPDATE/DELETE` 同步触发器 [[15]](https://docs.percona.com/percona-toolkit/pt-online-schema-change.html)，在同一业务事务内同步双写影子表，存在三处局限 [[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)：① 每笔 DML 都要在同一事务里解释执行触发器并争抢影子表上的锁，写并发越高争用越重；② 高峰期暂停分块拷贝也停不掉触发器双写，删触发器本身又需抢 MDL 排他锁；③ 影子表锁竞争易引发跨表死锁并回滚前台业务事务。

### 4.2 `gh-ost` 五步无触发器状态机、单线程冲突仲裁与双连接割接

`gh-ost` 移除触发器，将增量捕获剥离至异步 `ROW Binlog` 流 [[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/) [[14]](https://github.com/github/gh-ost/tree/master/doc)：

![gh-ost 借无触发器影子表与行日志合并消除主库写放大](assets/11-sharding-online-ddl/fig-07.svg)

1. **建影子表与心跳表**：建新结构空表 `_gho` 与记录位点心跳的 `_ghc` 表，原表零触发器侵入。
2. **伪装从库拉取日志**：挂载只读从库（或主库）拉取 `binlog_format=ROW` + `binlog_row_image=FULL` 完整列镜像 [[14]](https://github.com/github/gh-ost/tree/master/doc)。
3. **分块低优扫描旧表**：按主键每次切 `1000 行` 执行 `INSERT IGNORE INTO _gho SELECT ...`。
4. **串行仲裁增量冲突**：块拷贝与 Binlog 回放在同一单线程连接内串行交替执行 [[14]](https://github.com/github/gh-ost/tree/master/doc)——Binlog 的更新事件按 `UPDATE`、删除按 `DELETE` 回放，插入事件早期改写为 `REPLACE INTO`（2026 年 3 月 PR #1633 为避免加唯一索引时静默删行改为 `INSERT IGNORE`），块拷贝用 `INSERT IGNORE`（若 Binlog 已提前写入则跳过），无需行锁即可收敛一致。
5. **双连接原子切换**：利用 MySQL 中 `RENAME TABLE` 在 `LOCK TABLES` 队列里优先级高于被阻塞 DML 的内核特性 [[14]](https://github.com/github/gh-ost/tree/master/doc)——连接 C1 `LOCK TABLES` 排空最后几毫秒 Binlog，连接 C2 发起原子 `RENAME` 插队就位后 C1 解锁瞬时换表；全流程受 `--cut-over-lock-timeout-seconds=3`（`3 s`） 保护，超时无损退回追平循环。

### 4.3 【示意】在线 DDL 追平窗口收敛算术：`13,500 行/s` 写入下的双曲发散陷阱

设原表 $`N`$ 行、块拷贝速率 $`r_{\text{copy}}`$、期间前台写入速率 $`r_{\text{dml}}`$、影子表增量回放上限 $`r_{\text{apply}}`$（对应 `tools/arith.py ddl_copy`）。拷贝期 $`T_{\text{copy}} = N / r_{\text{copy}}`$ 积压增量 $`r_{\text{dml}} T_{\text{copy}}`$，追平期净削减速率仅为 $`(r_{\text{apply}} - r_{\text{dml}})`$：

$$T_{\text{catchup}} = \frac{r_{\text{dml}} \times T_{\text{copy}}}{r_{\text{apply}} - r_{\text{dml}}}, \qquad T_{\text{total}} = T_{\text{copy}} + T_{\text{catchup}} = \frac{N}{r_{\text{copy}}} \cdot \frac{r_{\text{apply}}}{r_{\text{apply}} - r_{\text{dml}}}$$

复算 `200,000,000` 行表（块拷贝 `20,000 行/s`、增量回放上限 `15,000 行/s`） 在 `6` 档业务写入下的总耗时（对照 `6 小时` 低谷变更窗口红线 `360.0 min` / `360 min`）：

```bash
$ for dml in 0 3000 6000 9000 12000 13500; do
    printf "dml=%5d rows/s -> " "$dml"
    python3 tools/arith.py ddl_copy 200000000 20000 "$dml" 15000
  done
dml=    0 rows/s -> copy 10000 s + binlog catch-up 0 s = 166.7 min total
dml= 3000 rows/s -> copy 10000 s + binlog catch-up 2500 s = 208.3 min total
dml= 6000 rows/s -> copy 10000 s + binlog catch-up 6667 s = 277.8 min total
dml= 9000 rows/s -> copy 10000 s + binlog catch-up 15000 s = 416.7 min total
dml=12000 rows/s -> copy 10000 s + binlog catch-up 40000 s = 833.3 min total
dml=13500 rows/s -> copy 10000 s + binlog catch-up 90000 s = 1666.7 min total
```

![线上写入逼近回放上限时，在线 DDL 追平窗口呈非线性发散](assets/11-sharding-online-ddl/fig-08.svg)

静默期 `0 行/s`（纯拷贝 `10000 s`，`166.7 min`）、低谷期 `3,000 行/s`（追平 `2500 s`，`208.3 min`）与平峰期 `6,000 行/s`（追平 `6667 s`，`277.8 min`）均可落在 `6 小时`（`360 min`） 低谷变更窗口内；一旦拖入中负载 `9,000 行/s`（追平 `15000 s`，`416.7 min`）即越过红线；而在晚高峰 `12,000 行/s`（追平 `40000 s`，`833.3 min`）或临界态 `13,500 行/s`（追平 `90000 s`，总计 `1666.7 min` / `27.8 h`）启动则会引发全天追平发散。生产启动 `gh-ost` 应配齐从库拉流、延迟刹停、空间余量（预留 `> 2.2x` 表空间，本文经验值）与急停标志 [[14]](https://github.com/github/gh-ost/tree/master/doc) [[16]](https://vitess.io/docs/24.0/user-guides/schema-changes/managed-online-schema-changes/)：

```bash
gh-ost --max-load="Threads_running=25" --critical-load="Threads_running=80" \
  --chunk-size=1000 --max-lag-millis=1000 \
  --host="mysql-shard04-replica1" --assume-master-host="mysql-shard04-primary" \
  --database="commerce" --table="orders" \
  --alter="MODIFY COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT" \
  --cut-over-lock-timeout-seconds=3 \
  --postpone-cut-over-flag-file="/tmp/ghost.orders.postpone" \
  --panic-flag-file="/tmp/ghost.orders.panic" \
  --serve-socket-file="/tmp/ghost.orders.sock" --execute

# 运行期经 Unix Socket 动态降块节流；若遇满盘风险立即 touch panic-flag 秒级中止
echo "chunk-size=250" | nc -U /tmp/ghost.orders.sock
echo "throttle" | nc -U /tmp/ghost.orders.sock
```

## 第 5 章 · 三起水平拆片与无锁变更演进复盘

### 5.1 【公开事故】Figma 2022–2024 PostgreSQL 水平拆片演进：逻辑复制位点对齐与秒级切流

Figma 在 2020 年给单个 RDS PostgreSQL 加上 PgBouncer 连接池（当时连接数「数千」）、到 2022 年 10 月按表垂直拆成多个库后 [[20]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)，部分数 TB、数十亿行的大表在 Vacuum 时开始影响可靠性，写入最高的表也将超过 RDS 支持的最大 IOPS [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。团队放弃业务层双写，按分片键的哈希值路由 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)：先在原库上用按哈希区间划分的 Postgres 视图做逻辑分片，用影子读框架比对经视图与不经视图查询的性能和正确性，出问题可在秒级切回原表；物理拆分不做行过滤，而是把整份数据复制到新库、只放行属于本分片的读写，切换沿用垂直拆库时「暂停流量、等新库回放过源库末位 `LSN` 再改路由」的做法 [[20]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)。2023 年 9 月首张表完成水平拆分，主库约 `10 s` 部分不可用，副本不受影响 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。

### 5.2 【公开事故】GitHub 核心 MySQL 在线变更演进与 `gh-ost` 诞生：剥离触发器与闭环限流

GitHub 多年使用触发器方案 `pt-online-schema-change`，随流量增长，触发器与业务查询争锁曾让表乃至整个库接近或完全锁死，高负载时节流也停不掉触发器，迁移收尾删除触发器时还因元数据锁卡顿数秒到一分钟；MySQL 原生 Online DDL 则因复制流串行执行 ALTER 造成复制延迟，且不能节流或暂停 [[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)。2016 年 8 月 GitHub 开源无触发器架构 `gh-ost` [[13]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)，改从副本读取 `ROW Binlog` 获取增量，并按自注入心跳测得的复制延迟自动节流（阈值 `--max-lag-millis`，默认 `1500 ms`）[[14]](https://github.com/github/gh-ost/tree/master/doc)。2019 年起 GitHub 用 schema domain 做虚拟分区，再用 Vitess 的垂直拆分与自研 write-cutover 把表迁到新集群，到 2021 年原 `mysql1` 各主机平均负载减半 [[21]](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-scale/)。

### 5.3 【厂商公告】GitLab 生产 PostgreSQL 迁移锁阻塞治理：`lock_timeout` 与 `with_lock_retries` 护栏

GitLab 持续交付实践中总结了未设 `lock_timeout` 的表锁级联风险 [[22]](https://docs.gitlab.com/development/migration_style_guide/)：轻量 `ALTER TABLE` 若恰逢后台慢查询持有 `AccessShareLock`，挂起等待 `AccessExclusiveLock` 后，会把本不冲突的后续读写阻塞在锁队列里，最坏持续到 `statement_timeout` 才失败。为此 GitLab 在迁移规范中推行 `with_lock_retries` 辅助宏 [[22]](https://docs.gitlab.com/development/migration_style_guide/)，以毫秒至秒级阶梯 `lock_timeout` 拿不到锁即主动退避重试，并要求外键走 `NOT VALID`、索引走 `CONCURRENTLY`。

## 第 6 章 · Runbook：水平分片倾斜、在线拆片与无锁 DDL 变更 12 步应急清单

当线上收到“单分片 CPU `100%` 倾斜冲顶”、“拆片迁移延迟/对账异常”、“`Waiting for table metadata lock` 连接上升”或“`gh-ost` 追平停滞/磁盘告急”告警时，按下图四路定界树与 12 步检查项在 `5 分钟` 内收敛止血：

![分片与在线 DDL 异常按倾斜、迁移、锁队、延迟四路收敛](assets/11-sharding-online-ddl/fig-09.svg)

- [ ] **1. 核算分片倾斜度与定位热键**：汇总各分片 QPS / CPU 水位并运行 `python3 tools/arith.py shard_hotspot <M> <QPS> <s> <K>`。阈值：最热分片与均值之比（倾斜度）`> 3.0x`。动作：确认单键幂律热点（$`s > 1.0`$）时不要盲目翻倍总分片数，转第 2 步治理。
- [ ] **2. 热键拆桶加盐与大租户独立片隔离**：抓取热点分片 Top 10 `tenant_id / user_id` 请求占比。阈值：单一键占单分片流量 `> 25%`。动作：流水/计数型写热点追加 `[0..15]` 随机盐后缀拆桶；强事务大租户通过路由表（Vitess `MoveTables`）在线迁往独立物理分片。
- [ ] **3. 拦截全分片扇出广播 SQL 补建 Lookup 映射表**：巡检 VTGate / 代理层 `Scatter` 查询计数。阈值：核心链路 `64` 路广播 QPS 压至 `0`（容忍度 `< 10 QPS` 后台任务）。动作：限流慢广播指纹，按非分片查询键（如 `order_no`）建立异步 Binlog 同步的 Lookup 二级索引映射表收束为两跳点查。
- [ ] **4. 杜绝裸双写并核查逻辑复制槽积压**：检查拆片迁移架构与源库 WAL/Binlog 保留水位。阈值：应用层裸双写代码数 `== 0`；PG 源库配置 `max_slot_wal_keep_size` 且磁盘使用率 `< 75%`。动作：若僵尸复制槽停滞引发源库满盘风险，立即删除失效槽保源库写入，修复后再重拉快照。
- [ ] **5. 拆片割接前过 `CRC32` 全量对账与影子读**：执行 `vtctldclient VDiff` 或分块校验脚本，并灰度开启 `1%→100%` 旁路影子读。阈值：分块 `CRC32` 差异行数 `== 0`，目标片缓冲池预热后影子读 `p99` 不高于源片 `1.2x`。动作：存在未解释的数据漂移时不执行阶段 4 切流。
- [ ] **6. 秒级禁写割接水位核验与 `72 h` 反向复制兜底**：检查源目复制延迟与反向流状态。阈值：源目延迟 `> 1 s` 不执行切流；禁写等待超 `3 s` 自动回退；切流后反向复制流保持 `Running` 满 `72 h`。动作：切流后 `72 h` 内若出现路由漏配或数据异常，通过反向复制流秒级无损回切旧片，不在 `72 h` 内提前 `DROP` 旧片。
- [ ] **7. MDL / 表锁占满连接池的两步止血顺序**：MySQL 查 `sys.schema_table_lock_waits`（PG 查 `pg_blocking_pids` 与 `wait_event = 'relation'`）。阈值：`Waiting for table metadata lock`（`Waiting for MDL`）会话数 `> 10` 且持续 `> 2 s`。动作：第一步优先 `KILL` 排在等待队列头部的阻塞 DDL 线程秒级放行读写请求；第二步再清理未提交长事务或慢查询。
- [ ] **8. 固化所有原生 DDL 的 `2 s` 锁超时护栏**：审计变更平台与研发迁移脚本。阈值：MySQL 前置 `SET SESSION lock_wait_timeout = 2;`（`lock_wait_timeout=2`），PG 前置 `SET LOCAL lock_timeout = '2s';`。动作：CI 拦截未设锁超时或未拆步 `NOT VALID` 的裸 `ALTER TABLE`。
- [ ] **9. 核查 MySQL `INSTANT` `64` 版本水位与 PG `INVALID` 废索引**：变更前查 `INNODB_TABLES.TOTAL_ROW_VERSIONS`，PG 变更后查 `pg_index.indisvalid`。阈值：`TOTAL_ROW_VERSIONS < 60`（硬顶 `64`）方可走 `ALGORITHM=INSTANT`；`indisvalid = false` 废索引数 `== 0`。动作：行版本逼近 `64` 的表改走 `gh-ost` 重建清零；发现失败残留的 `INVALID` 索引立即 `DROP INDEX CONCURRENTLY`。
- [ ] **10. 启动前复算 `gh-ost` 追平窗口与 `> 2.2x` 磁盘余量**：跑 `python3 tools/arith.py ddl_copy <rows> <copy_rate> <dml_rate> <apply_rate>` 并执行 `df -h` 检查实例空间。阈值：预计总耗时小于低谷变更窗口（`< 360 min`），业务写入低于回放上限的 `60%`，实例可用磁盘空间预留 `> 2.2x` 原表大小。动作：高峰高写入时段推迟启动。
- [ ] **11. `gh-ost` 运行期复制延迟节流与满盘熔断**：实时监控从库延迟与磁盘水位。阈值：设置 `--max-lag-millis=1000` 确保从库延迟 `< 1000 ms`；磁盘占用越过 `85%` 立即告警。动作：延迟抖动时通过 Unix Socket 下发 `chunk-size=250` 或 `throttle` 调大休眠节流；面临满盘风险立即写入 `--panic-flag-file`（`panic-flag`）秒级中止并清理 `_gho` 表。
- [ ] **12. 双连接割接人工确认与 `_del` 旧表延迟回收**：大表 `gh-ost` 默认带 `--postpone-cut-over-flag-file` 启动，追平至 `100%` 后由值班工程师在业务低峰删标志位放行切换。阈值：`--cut-over-lock-timeout-seconds=3`；换表后保留 `_del` 旧表 `24–48 h` 确认业务读写正常，再用慢速文件截断（`hard link + truncate`）回收大表文件以防 ext4/XFS `unlink` I/O 抖动。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：单表溢出缓冲池后的 B+Tree 随机 IOPS 悬崖与触发器双写放大机制。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：持有 MDL `SHARED_READ` 或 `AccessShareLock` 不释放的 `idle in transaction` 长事务排查。
- 📎 [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：MDL 锁阻塞在 `3 s` 内占满连接池与代理层熔断联防。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：结合 `tools/arith.py`（完整公式见 `DATA-22`）统一核算单分片恢复 `RTO` 与在线追平时间界。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：用本地事务 Outbox + CDC 异步维护跨分片全局二级索引映射表。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md)：`GTID / LSN` 位点体系与原生 `INPLACE` DDL 引发从库延迟积压的根因。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：中间件水平分片与原生分布式 SQL 自动 Region/Range 分裂及无锁 Schema 状态机的对比。

## 参考文献

[1] David Karger, Eric Lehman, Tom Leighton, Rina Panigrahy, Matthew Levine & Daniel Lewin. Consistent Hashing and Random Trees: Distributed Caching Protocols for Relieving Hot Spots on the World Wide Web (ACM STOC, 1997) [https://dl.acm.org/doi/10.1145/258533.258660](https://dl.acm.org/doi/10.1145/258533.258660)

[2] Giuseppe DeCandia, Deniz Hastorun, Madan Jampani, Gunavardhan Kakulapati, Avinash Lakshman, Alex Pilchin, Swaminathan Sivasubramanian, Peter Vosshall & Werner Vogels. Dynamo: Amazon's Highly Available Key-value Store (ACM SOSP, 2007) [https://dl.acm.org/doi/10.1145/1294261.1294281](https://dl.acm.org/doi/10.1145/1294261.1294281)

[3] Vitess Project. Vitess FAQ: Am I really limited to 250 GB as my tablet size? Why? (CNCF, 2025) [https://vitess.io/docs/faq/operating-vitess/overview/am-i-really-limited-to-250-gb-as-my-tablet-size/](https://vitess.io/docs/faq/operating-vitess/overview/am-i-really-limited-to-250-gb-as-my-tablet-size/)

[4] Vitess Project. Vitess Documentation: Vindexes (CNCF, 2024) [https://vitess.io/docs/24.0/reference/features/vindexes/](https://vitess.io/docs/24.0/reference/features/vindexes/)

[5] Jeffrey Dean & Luiz André Barroso. The Tail at Scale (Communications of the ACM, Vol. 56, No. 2, 2013) [https://dl.acm.org/doi/10.1145/2408776.2408794](https://dl.acm.org/doi/10.1145/2408776.2408794)

[6] George Kingsley Zipf. Human Behavior and the Principle of Least Effort: An Introduction to Human Ecology (Addison-Wesley, 1949) [https://archive.org/details/in.ernet.dli.2015.90211](https://archive.org/details/in.ernet.dli.2015.90211)

[7] Vitess Project. Vitess Documentation: VReplication (CNCF, 2024) [https://vitess.io/docs/24.0/reference/vreplication/](https://vitess.io/docs/24.0/reference/vreplication/)

[8] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Logical Replication (2024) [https://www.postgresql.org/docs/17/logical-replication.html](https://www.postgresql.org/docs/17/logical-replication.html)

[9] Oracle Corporation. MySQL 8.0 Reference Manual: Metadata Locking (2024) [https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)

[10] Oracle Corporation. MySQL 8.0 Reference Manual: InnoDB Online DDL Operations (2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Explicit Locking (2024) [https://www.postgresql.org/docs/17/explicit-locking.html](https://www.postgresql.org/docs/17/explicit-locking.html)

[12] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: CREATE INDEX (2024) [https://www.postgresql.org/docs/17/sql-createindex.html](https://www.postgresql.org/docs/17/sql-createindex.html)

[13] Shlomi Noach. gh-ost: GitHub's online schema migration tool for MySQL (GitHub Blog, 2016) [https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)

[14] GitHub Open Source. gh-ost Documentation (2024) [https://github.com/github/gh-ost/tree/master/doc](https://github.com/github/gh-ost/tree/master/doc)

[15] Percona LLC. Percona Toolkit Documentation: pt-online-schema-change (2024) [https://docs.percona.com/percona-toolkit/pt-online-schema-change.html](https://docs.percona.com/percona-toolkit/pt-online-schema-change.html)

[16] Vitess Project. Vitess Documentation: Managed Online Schema Changes (CNCF, 2024) [https://vitess.io/docs/24.0/user-guides/schema-changes/managed-online-schema-changes/](https://vitess.io/docs/24.0/user-guides/schema-changes/managed-online-schema-changes/)

[17] Oracle Corporation. MySQL 8.0 Reference Manual: The metadata_locks Table (2024) [https://dev.mysql.com/doc/refman/8.0/en/performance-schema-metadata-locks-table.html](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-metadata-locks-table.html)

[18] Paarth Madan & Xiaoli Liang. Shard Balancing: Moving Shops Confidently with Zero-Downtime at Terabyte-scale (Shopify Engineering Blog, 2021) [https://shopify.engineering/mysql-database-shard-balancing-terabyte-scale](https://shopify.engineering/mysql-database-shard-balancing-terabyte-scale)

[19] Sammy Steele. How Figma's databases team lived to tell the scale (Figma Blog, 2024) [https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)

[20] Tim Liang. The growing pains of database architecture (Figma Blog, 2023-04-04) [https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)

[21] Thomas Maurer. Partitioning GitHub's relational databases to handle scale (GitHub Blog, 2021) [https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-scale/](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-scale/)

[22] GitLab Documentation. Migration Style Guide (2024) [https://docs.gitlab.com/development/migration_style_guide/](https://docs.gitlab.com/development/migration_style_guide/)

---

上一篇：[DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) · [目录](./README.md) · 下一篇：[DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)