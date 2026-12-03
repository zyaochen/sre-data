# DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链

> **一句话**：单机关系型数据库撞上主库写墙与 TB 级恢复时间墙后，堆只读从库、裸跑业务双写或直接敲 `ALTER TABLE` 只会诱发跨库脏写与 `3 s` 全站元数据锁（MDL）雪崩——唯有按一致性哈希环与热键拆桶控制倾斜、用快照加行日志追平的五步状态机替代裸双写、并以 `INSTANT` 变更搭配 `gh-ost` 影子表与 `2 s` 锁超时护栏，才能在百 TB 规模下不停机扩展与演进。
>
> 🎯 **这篇文档解决什么问题**：突破单主容量极限后，最惨烈的三类生产事故往往在演进操作中引爆——一是见热点打爆单分片就盲目把分片数翻倍，却不懂幂律指数 $`s > 1.0`$ 时单热键倾斜达 `13.37x`，且放任无分片键查询向 `64` 个分片扇出广播拖垮尾延迟；二是拆片时在代码里硬写“先写旧库再写新库”裸双写，并发乱序与局部超时制造永久脏行；三是以为加字段只需 `0.1 s` 就裸敲 `ALTER TABLE`，撞上未提交慢查询触发 MDL 排他锁插队，在 `3 s` 内积压 `3000` 线程焊死连接池。本篇从分片倾斜算术、流式拆片协议、MDL 锁机制到 `gh-ost` 追平收敛边界建立完整工程闭环。
>
> 使用方式：第 1 章推导一致性哈希路由、Zipf 倾斜算术与全局二级索引两跳寻址；第 2 章拆解裸双写陷阱与五步零停机拆片状态机；第 3 章解剖 MDL 与 `ACCESS EXCLUSIVE` 阻塞链及 `INSTANT` / `CONCURRENTLY` 边界；第 4 章剖析 `gh-ost` 无触发器状态机与追平窗口发散算术；第 5 章复盘 Figma、GitHub 与 GitLab 公开案例。线上应急请直翻第 6 章执行 12 步止血清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **读写分离治不了主库写墙，单实例跨过 `2 TiB` 或写上限后须拆向 `64–256` 逻辑分片**。所有只读从库都必须全量重放主库 `100%` 的 `ROW Binlog / WAL` 写入流（见 [DATA-10](./10-mysql-pg-replication-ha.md)）；切分为 `64–256` 个逻辑分片后，既分摊写入与 B+Tree 缓冲池压力，也将单分片物理快照恢复 `RTO 压回 30 min 内` [[3]](https://vitess.io/docs/20.0/concepts/) [[21]](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-to-handle-scale/)。
- **Zipf 指数 $`s > 1.0`$ 后单纯加分片救不了单热键倾斜，须靠热键加盐拆桶或大租户独立片解耦**。`64` 分片、总吞吐 `128000 QPS`、`100000` 键规模下，`s=0.0` 最热分片仅 `2129.0 QPS`（均值 `2000.0 QPS` 的 `1.06x`）；而 `s=1.2` 时最热分片飙至 `26746.7 QPS`（倾斜达 `13.37x`）[[6]](https://archive.org/details/in.ernet.dli.2015.90211)。
- **非分片键查询严禁 `64` 路扇出广播，须用异步映射表收束为两跳点查**。单分片 `p99 = 15 ms` 时，`64` 路并发广播撞上慢分片的概率达 $`1 - 0.99^{64} = 47.4\%`$ [[5]](https://dl.acm.org/doi/10.1145/2408776.2408794)；建按 `order_no` 哈希存 `user_id` 的 Lookup 映射表并由 Binlog / Outbox 异步补写，可恒定收敛为 `2` 跳精确点查 [[4]](https://vitess.io/docs/20.0/reference/features/vindexes/)。
- **拆片严禁业务裸双写，统一走“快照拷贝 + 日志追平 + `CRC32` 对账 + 秒级切流 + `72 h` 反向复制”五步状态机**。利用 Vitess `Reshard` 或 PG 逻辑复制槽把延迟追至 `< 1 s`，可在 `1–10 s` 禁写窗口内原子翻转路由并保留 `72 h` 回退通道 [[7]](https://vitess.io/docs/20.0/reference/vreplication/) [[8]](https://www.postgresql.org/docs/17/logical-replication.html) [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。
- **任何 DDL 必设 `lock_timeout = 2 s`；重排大表走 `gh-ost` 并避开高写入时段**。未提交长查询阻塞排他锁后，MDL 高优插队会在 `3 s` 内拦截 `3000` 读写连接 [[9]](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)。加列首选 `0 行拷贝` 的 `INSTANT` [[10]](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)；重排 `200,000,000` 行表走 `gh-ost` [[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/) 时，写入从 `3,000 行/s` 升至 `13,500 行/s` 会令总耗时从 `208.3 min` 发散至 `1666.7 min`（`27.8 h`）。

本文对应全书四个数据维度中的**分片与恢复**（一致性哈希拆片、在线迁移 `CRC32` 对账、分片级 `30 min` 快照恢复与无锁 Schema 演进），同时紧密咬合**吞吐与放大**（消除扇出广播读放大与触发器双写放大，见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-04](./04-pool-slowquery-overload.md)）、**持久与事务**（MDL 表级元数据锁与 MVCC 长事务阻塞链，见 [DATA-02](./02-mvcc-locks-isolation.md)）以及**复制与共识**（基于 `GTID / LSN` 水位的增量流追平与从库 `< 1000 ms` 延迟闭环限流，见 [DATA-10](./10-mysql-pg-replication-ha.md)）。

![单机写墙倒逼从读写分离走向水平分片与无锁变更](assets/11-sharding-online-ddl/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 水平分片与倾斜算术 | 分多少片合适？大租户热键与非分片键查询怎么破？ | 一致性哈希环、Zipf 偏斜公式、Lookup 两跳索引 | `arith.py shard_hotspot`、Keyspace Range |
| 第 2 章 · 在线无损拆片状态机 | 为什么业务双写必出脏数据？怎样把切流停写压进 `10 s`？ | 快照位点对齐、ROW 日志过滤、反向复制逃生舱 | Vitess `Reshard`、`pg_create_logical_replication_slot` |
| 第 3 章 · MDL 锁雪崩与原生 DDL | 为何 `0.1 s` 加列能在 `3 s` 堵死全站连接池？ | MDL 排他锁高优插队、`INSTANT` `64` 版本界、`CONCURRENTLY` | `metadata_locks`、`lock_wait_timeout = 2` |
| 第 4 章 · `gh-ost` 解剖与追平算术 | 无触发器影子表如何保一致？晚高峰跑 DDL 为何追不平？ | 同连接增量覆盖仲裁、双连接 `RENAME`、追平双曲方程 | `arith.py ddl_copy`、`gh-ost` Socket 节流 |
| 第 5–6 章 · 公开事故与 Runbook | 线上单库冲顶、切流漂移或 MDL 锁死时如何 `5 min` 止血？ | 三起公开工程复盘、四路定界与 12 步应急清单 | `sys.schema_table_lock_waits`、`panic-flag` |

## 第 1 章 · 水平分片拓扑与倾斜算术：一致性哈希、Zipf 幂律热键与全局二级索引

单主库写入 CPU 突破 `80%` 或单表突破 `5 亿` 行时，继续挂载只读副本非但降不下主库一分一毫的写入负载，反而会因更多 Binlog Dump 线程争抢网络与 I/O 把主从延迟推向雪崩。

### 1.1 单机写墙的三重物理天花板与 `64–256` 逻辑分片准则

关系型数据库从主从读写分离迈向水平分片，受制于三条单机物理边界：

1. **全量重放写墙**：主库承受 `100%` 脏页刷盘与日志写入，且每台从库都必须全量重放同一份 WAL / `ROW Binlog` 流（见 [DATA-10](./10-mysql-pg-replication-ha.md)）；业务写入一旦超过单机并行回放上限（常见 NVMe 实例 `20,000–50,000` 行/s），全集群延迟便单调发散。
2. **B+Tree 缓冲池悬崖**：单表涨至 `2 TiB`、热索引页溢出 `128 GiB` Buffer Pool 后，唯一索引校验与页分裂（见 [DATA-01](./01-btree-lsm-wal.md)）退化为随机磁盘读。
3. **恢复与变更时间墙**：单库 `4 TiB` 物理快照拉取加日志回放耗时数小时（见 [DATA-05](./05-corruption-backup-pitr.md)），大表索引重建动辄十余小时 [[21]](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-to-handle-scale/)。

水平分片按分片键（`user_id / tenant_id`）将状态切分为独立故障域。即便初期仅有 `4` 台物理主机，也应一次性规划 **`64–256` 分片**（每机初期承载 `16–64` 个逻辑片），将单分片压在 `100–500 GiB` 内 [[3]](https://vitess.io/docs/20.0/concepts/) [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)：热索引可常驻内存、单分片物理快照恢复 **`RTO 压回 30 min 内`**，后续扩容只需整片搬迁（`MoveTables`）而免改哈希函数。

### 1.2 一致性哈希范围映射与 Zipf 幂律热键倾斜算术

静态取模 $`\text{hash}(k) \bmod M`$ 在非翻倍扩容（如 `64` 扩 `80`）时会令 $`1 - M/M' = 20\%`$ 以上的键重新映射。现代分片中间件（Vitess、Citus）普遍采用 **Karger 一致性哈希 [[1]](https://dl.acm.org/doi/10.1145/258533.258660) 与定长 Keyspace ID 范围映射** [[2]](https://dl.acm.org/doi/10.1145/1294261.1294281) [[3]](https://vitess.io/docs/20.0/concepts/)：先对 `user_id` 做无偏哈希（如 `xxHash64`）映射至 $`[0x0000\dots, 0x\text{FFFF}\dots]`$ 环空间以打散自增写热点；再让每个分片负责一段左闭右开区间（如 `-40`、`40-80`、`80-c0`、`c0-`）。当 `80-c0` 过热一拆二为 `80-a0` 与 `a0-c0` 时，其余分片零扰动，搬迁量严格等于理论下界 $`1/M`$。

但**哈希只能均匀分散“键”，拆不开打向同一个热键的流量**。多租户 SaaS 与社交头部账户流量服从 **Zipf 幂律分布** [[6]](https://archive.org/details/in.ernet.dli.2015.90211)：在 $`K`$ 个活跃键、偏斜指数 $`s`$ 下，第 $`k`$ 名热键流量占比为：

$$p_k = \frac{k^{-s}}{H_{K, s}}, \qquad H_{K, s} = \sum_{i=1}^{K} i^{-s}$$

设 $`M`$ 分片均值为 $`\bar{Q} = Q_{\text{total}} / M`$（对应 `tools/arith.py shard_hotspot`）：均匀随机到达（$`s = 0.0`$）时最热分片由泊松波动决定 $`Q_{\text{hot}} \approx \bar{Q} + \sqrt{2 \bar{Q} \ln M}`$；而幂律主导（$`s > 0`$）时 Top-1 热键独占 $`Q_{\text{total}} / H_{K, s}`$ 并完整压在单一分片上，最热分片吞吐与倾斜度为：

$$Q_{\text{hot}} = \frac{Q_{\text{total}}}{H_{K, s}} + \frac{Q_{\text{total}} \left(1 - 1 / H_{K, s}\right)}{M}, \qquad \text{Skew} = \frac{Q_{\text{hot}}}{\bar{Q}} = 1 + \frac{M - 1}{H_{K, s}}$$

当 $`s > 1.0`$ 时 $`H_{K, s}`$ 收敛于常数，盲目翻倍分片数 $`M`$ 只会让均值减半，最热分片绝对流量几乎不变，倾斜倍数反而随 $`M`$ 线性恶化！复算 **`64` 分片、总吞吐 `128000 QPS`、`100000` 键规模**下的负载演进（均值 `2000.0 QPS`，纵轴上限 `48000 QPS`）：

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

`s=0.0`（`2129.0 QPS`，`1.06x`）与 `s=0.8`（`4765.4 QPS`，`2.38x`）下普通哈希仍可控；跨过 `s=1.0`（`12421.7 QPS`，`6.21x`）进入 `s=1.2`（**`26746.7 QPS`**，**`s=1.2 倾斜达 13.37x`**）与 `s=1.4`（**`42901.8 QPS`**，`21.45x`）后单分片直接被打穿。解法唯有两条：**写热点加盐拆桶**（拼接随机后缀 `salt ∈ [0, 15]` 把单键打散至 `16` 片，读时小扇出归并）与**大租户独立分片**（在哈希环上叠加目录路由表，将 Top `0.1%` 超级租户绑定专属物理分片隔离 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)）。

### 1.3 跨分片扇出反模式与全局二级索引（Lookup Vindex）两跳点查

按 `user_id` 分片后，客服与支付回调常需按订单号执行 `SELECT * FROM orders WHERE order_no = ?`。若向全部 `64` 分片并发广播（`64 路并发` Scatter-Gather），按《The Tail at Scale》尾延迟定律 [[5]](https://dl.acm.org/doi/10.1145/2408776.2408794)，单分片 `p99 = 15 ms` 时，全链路撞上至少一个慢分片的概率高达：

$$P(\text{慢一即卡}) = 1 - (1 - 0.01)^{64} = 1 - 0.99^{64} \approx 47.4\%$$

除在内部生成的 `order_no` 中直接植入 `user_id` 哈希低位的**基因嵌入法（`1` 跳直达）**外，外部单号通用解法是建**全局二级索引映射表（Vitess Lookup Vindex）** [[4]](https://vitess.io/docs/20.0/reference/features/vindexes/)：

![跨分片二级索引靠异步映射表把扇出读收束为两跳点查](assets/11-sharding-online-ddl/fig-03.svg)

1. **两跳点查读链路**：建窄表 `order_no_lookup(order_no PRIMARY KEY, user_id)` 并按 `order_no` 哈希分片。查询时**第 1 跳查映射**命中唯一索引分片取出 `user_id`，**第 2 跳精确点查**按 `user_id` 命中唯一目标数据分片，将 `64` 路扇出锁死为 `2` 次单键点查。
2. **一致性写链路**：强唯一场景（如邮箱）用 `Consistent Lookup Vindex` 带锁两步回填 [[4]](https://vitess.io/docs/20.0/reference/features/vindexes/)；高吞吐订单场景避免主路径 2PC（见 [DATA-09](./09-2pc-saga-outbox.md)），让主表与本地 `Outbox` 同事务落盘，再由 **Binlog 异步补写**幂等更新映射表（未命中且创建 `< 5 s` 的极少数新单才降级回查）。

## 第 2 章 · 在线无损拆片与迁移工程：为什么裸双写必出脏数据，以及五步状态机切换

### 2.1 为什么严禁在应用代码里硬写“裸双写”迁移

在业务代码里加开关“先写 `DB_old` 再写 `DB_new`”缺乏全局定序点，高并发下必出静默脏数据：**① 并发更新乱序覆盖**（线程 $`T_1`$ 改 `100` 在写完旧库后 GC 停顿 `15 ms`，线程 $`T_2`$ 改 `200` 完成双写，$`T_1`$ 苏醒把新库覆写回 `100`，新旧库永久分裂）；**② 存量回填覆盖实时新写**（慢速回填脚本用旧快照覆写刚提交的新状态）；**③ 第二跳超时半提交**（旧库已提交无法回滚）。因此，Vitess `Reshard` [[7]](https://vitess.io/docs/20.0/reference/vreplication/)、Shopify `Ghostferry` [[18]](https://shopify.engineering/move-fast-and-migrate-things-how-we-automated-migrations-in-rails) 与 Figma 拆片流水线 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/) 恪守同一铁律：**应用始终只写单一源分片，新分片全量与增量均由源库底层 `ROW Binlog / WAL` 的 `GTID / LSN` 全序流单向驱动**。

### 2.2 零停机分片拆分的五步闭环状态机

![零停机分片拆分靠五步状态机把切换停写压到秒级](assets/11-sharding-online-ddl/fig-04.svg)

- **阶段 1 · `T-24h` 一致性快照拷贝**：在源从库冻结瞬时读视图并记录精确 `GTID / LSN` 水位（MySQL `START TRANSACTION WITH CONSISTENT SNAPSHOT`；PG `pg_create_logical_replication_slot` [[8]](https://www.postgresql.org/docs/17/logical-replication.html)），按新分片键过滤并行流式拉取源片存量行，记录分块主键水位 `lastpk`。
- **阶段 2 · `T-4h` 增量日志追平**：从阶段 1 精确位点订阅 `ROW` Binlog/WAL，按目标键区间过滤行事件并幂等回放（`<= lastpk` 实时覆写，`> lastpk` 交后续块拷贝自然带过）[[7]](https://vitess.io/docs/20.0/reference/vreplication/)，直至复制延迟压入 **`< 1 s`**。
- **阶段 3 · `T-1h` 全量对账与影子读**：启动分块在线对账（如 `VDiff`）逐块校验全列 **`CRC32`** 达成零差异；随后在代理层将 **`1%→100%` 读流量**旁路镜像至新分片比对结果并预热 Buffer Pool。
- **阶段 4 · `T=0` 秒级禁写原子切流**：源片设 `super_read_only = ON` 等待在途短事务落盘（超 `3 s` 立即放弃回退），读取末位 `GTID_final / LSN_final`，等目标片百毫秒追平后建立反向位点，在 **`1–10 s`** 内原子翻转路由表 [[7]](https://vitess.io/docs/20.0/reference/vreplication/) [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。
- **阶段 5 · `T+72h` 反向复制兜底观察**：切流瞬间自动启动**新片向旧片实时回流增量的反向复制流** [[7]](https://vitess.io/docs/20.0/reference/vreplication/)，防止新片上线数小时后因异常回退丢失新写入数据；稳定观察 **`72 h` 无异常**后再下线旧片。

### 2.3 Vitess `Reshard` 与 PostgreSQL 逻辑复制拆片生产实操

在 Vitess 集群中，将热点分片 `80-c0` 在线一拆为二（`80-a0` 与 `a0-c0`）全流程由内置 VReplication 状态机托管，核心运维控制流与核验命令如下 [[7]](https://vitess.io/docs/20.0/reference/vreplication/)：

```bash
# 阶段 1-2：基于一致性快照位点 + Keyspace ID 过滤启动流式拆片并巡检延迟 <= 1s
vtctldclient Reshard --target-keyspace commerce create \
  --workflow split_80_c0 --source-shards "80-c0" \
  --target-shards "80-a0,a0-c0" --tablet-types "RDONLY,REPLICA"
vtctldclient Reshard --target-keyspace commerce show --workflow split_80_c0

# 阶段 3：执行分块 CRC32 在线对账（必须 0 mismatch）并灰度切换只读副本流量
vtctldclient VDiff --target-keyspace commerce --workflow split_80_c0 create
vtctldclient VDiff --target-keyspace commerce --workflow split_80_c0 show last
vtctldclient Reshard --target-keyspace commerce switchtraffic \
  --workflow split_80_c0 --tablet-types "rdonly,replica"

# 阶段 4-5：主库秒级禁写原子割接（自动建反向流）；72 h 稳定后 complete（异常则 reversetraffic）
vtctldclient Reshard --target-keyspace commerce switchtraffic \
  --workflow split_80_c0 --tablet-types "primary" --timeout 5s
vtctldclient Reshard --target-keyspace commerce complete --workflow split_80_c0
```

原生 PostgreSQL（`15+` 支持 `WHERE` 行过滤发布）拆片遵循同样的位点握手法则 [[8]](https://www.postgresql.org/docs/17/logical-replication.html) [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)：

```sql
CREATE PUBLICATION pub_shard_even FOR TABLE orders
  WHERE (abs(hashtextextended(user_id::text, 0)) % 2 = 0);

CREATE SUBSCRIPTION sub_shard_even
  CONNECTION 'host=pg-src-primary port=5432 dbname=prod user=repl_admin'
  PUBLICATION pub_shard_even
  WITH (copy_data = true, create_slot = true, synchronous_commit = off);

-- 阶段 4 割接前对账：源库置只读查 pg_current_wal_lsn()，确认目标端 unapplied_bytes == 0
SELECT subname, received_lsn, latest_end_lsn,
       pg_wal_lsn_diff(received_lsn, latest_end_lsn) AS unapplied_bytes
FROM pg_stat_subscription WHERE subname = 'sub_shard_even';
```

注意 PG 逻辑拆片的高危暗礁：**逻辑复制槽卡死未消费会导致源库 WAL 无限堆积直至满盘停机**（见 [DATA-03](./03-compaction-gc-stall.md)、[DATA-10](./10-mysql-pg-replication-ha.md)）。开启拆片前，源库必须设 `max_slot_wal_keep_size` 硬上限，宁让异常槽失效重跑，也绝不拖死源库。

## 第 3 章 · 元数据锁（MDL）阻塞链与原生 DDL 边界：`3 秒` 堵死全表的物理机制

分片将单库体积压回可控区间后，日常迭代中最危险的扳机变成了高频表结构变更（Schema Migration）：无数线上 P0 级全站瘫痪，起因仅仅是研发在下午平峰期执行了一条自以为耗时 `0.1 s` 的 `ALTER TABLE ... ADD COLUMN`。

### 3.1 元数据锁（MDL）排他插队：一条 `60 s` 长查询如何在 `3 秒` 内憋死 `3000` 连接

MySQL Server 层用**表级元数据锁（MDL）**防止事务期间表定义被篡改 [[9]](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)：常规 `SELECT` 自动获 **`SHARED_READ`**、DML 获 `SHARED_WRITE`，均直至事务提交才释放；而任何 `ALTER TABLE`（哪怕是 `INSTANT` 加列在准备与提交瞬间）都必须申请 **`EXCLUSIVE` 排他锁** [[10]](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)。致命点在于 **MDL 锁调度器赋予等待中的 `EXCLUSIVE` 锁高于后续共享锁的插队优先级** [[9]](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)：

![一条未提交长查询借 MDL 排他锁在 3 秒内堵死全表](assets/11-sharding-online-ddl/fig-05.svg)

1. **`T=0 s`**：慢查询会话 A 执行 `BEGIN; SELECT 大表`（或未提交事务挂起 `60 s`），持有 `SHARED_READ` 未释放。
2. **`T=10 s`**：变更会话 B 发起本仅需 `0.1 s` 的加列 `ALTER TABLE` 请求 `EXCLUSIVE` 锁，受阻于会话 A 并挂在等待队列最前端。
3. **`T=10–13 s`**：业务会话群 C 的 `1000 QPS` 常规读写请求共享锁时全部被排在 `EXCLUSIVE` 之后，短短 **`3 s` 积压 `3000` 个后续读写连接（`3000 线程`）**，瞬间打爆连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。PostgreSQL 的 `ALTER TABLE` 申请 `AccessExclusiveLock` 阻塞 `AccessShareLock` 时同样会引发一模一样的队头雪崩 [[11]](https://www.postgresql.org/docs/17/explicit-locking.html) [[22]](https://docs.gitlab.com/ee/development/migration_style_guide.html)。

### 3.2 `INSTANT`、`INPLACE` 与 `CONCURRENTLY` 的真实边界与暗礁

![大表结构变更优先选 INSTANT，重排表必须走 gh-ost](assets/11-sharding-online-ddl/fig-06.svg)

1. **`INSTANT` 元数据（加列首选，`64` 版本上限）**：MySQL `8.0.12/8.0.29+` 仅改数据字典、**`0 行拷贝`**、**主从延迟 `< 10 ms`**，配合 **`2 s` 自动放弃**护栏极度轻量 [[10]](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)。但每次加删列都会递增 `TOTAL_ROW_VERSIONS`，**行版本上限封顶 `64 版格式`**——满 `64` 版后继续执行会报错（漏写 `ALGORITHM=INSTANT` 甚至静默退化全表拷贝），须用 `gh-ost` 重建清零。
2. **原生 `INPLACE`（大表从库雪崩源）**：引擎内重建索引不可按复制延迟刹停，且主库跑完数十分钟落盘后才将单条 DDL 写入 Binlog，从库收到后从零重跑，导致**主从延迟飙至数十分钟至数小时**（见 [DATA-10](./10-mysql-pg-replication-ha.md)）[[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/)。
3. **`gh-ost` 影子表（重排大表生产标配）**：新建干净影子表，伪从库拉 `ROW Binlog`，从库延迟 **`> 1000 ms` 即暂停**，最终以 **`3 s` 双连接切换**收尾 [[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/) [[14]](https://github.com/github/gh-ost/tree/master/doc)。

PostgreSQL 无锁变更对应守则为 [[11]](https://www.postgresql.org/docs/17/explicit-locking.html) [[12]](https://www.postgresql.org/docs/17/sql-createindex.html) [[22]](https://docs.gitlab.com/ee/development/migration_style_guide.html)：`11+` 加静态默认值列免重写（禁 `random()` 等易失默认值）；建删索引必带 `CONCURRENTLY`（失败残留 `indisvalid = false` 的 `INVALID` 废索引须先 `DROP INDEX CONCURRENTLY` 清理）；加外键/检查约束拆为 `NOT VALID` + `VALIDATE CONSTRAINT` 两步。

### 3.3 防 MDL 雪崩的硬超时护栏与阻塞链定位 SQL

无论变更看起来多么轻量，生产环境执行任何原生 DDL 前必须绑定**会话级 `2 s` 硬锁超时 + 退避重试循环** [[18]](https://shopify.engineering/move-fast-and-migrate-things-how-we-automated-migrations-in-rails) [[22]](https://docs.gitlab.com/ee/development/migration_style_guide.html)，绝不允许排他锁在等待队列里蹲守超过 `2 s`：

```sql
-- MySQL 8.0 安全加列标准范式：显式锁死 ALGORITHM=INSTANT（防静默退化拷贝）+ 2s 锁超时自动让路
SELECT NAME, TOTAL_ROW_VERSIONS FROM information_schema.INNODB_TABLES
WHERE NAME = 'commerce/orders';  -- 先核验 TOTAL_ROW_VERSIONS < 64！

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

当线上已经爆发 `Waiting for table metadata lock` 连接堆积时，通过 `performance_schema.metadata_locks`（MySQL `8.0` 默认开启 [[17]](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-metadata-locks-table.html)）或 `sys.schema_table_lock_waits` 可在 `1 s` 内揪出罪魁祸首：

```sql
-- MySQL 8.0 精准定位 MDL 阻塞源头线程与排队中的 DDL 线程
SELECT waiting_pid, waiting_lock_type, LEFT(waiting_query, 60) AS blocked_ddl,
       blocking_pid, blocking_lock_type, sql_kill_blocking_connection
FROM sys.schema_table_lock_waits;
```

**止血先后顺序至关重要**：第一刀**优先 `KILL <waiting_pid>`（即卡在队列头部的变更会话 B 的 DDL 线程）**！只要排他锁请求一消失，后面积压的 `3000` 个常规读写共享锁会在毫秒级瞬间全部放行，线上流量立刻恢复；第二刀再去排查并 `KILL <blocking_pid>`（未提交的慢查询会话 A），避免只杀慢查询却让未知耗时的重排 DDL 顺势拿到锁继续堵表。

## 第 4 章 · `gh-ost` 无触发器在线 DDL 解剖与追平收敛算术

当业务需要修改列数据类型（`INT` 升 `BIGINT`）、调整联合主键顺序、转换字符集（`utf8mb3` 升 `utf8mb4`）或回收碎裂表空间时，全表物理重排不可避免。此时为何行业从早期的 `pt-online-schema-change` 全面转向了 `gh-ost` 与 Vitess VReplication？

### 4.1 为什么触发器方案（`pt-osc`）在高并发写主库上充满风险

`pt-online-schema-change` 在原表挂载 `AFTER INSERT/UPDATE/DELETE` 同步触发器 [[15]](https://docs.percona.com/percona-toolkit/pt-online-schema-change.html)，在**同一业务事务内**同步双写影子表，存在三大硬伤 [[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/)：① 每笔 DML 同步修改两棵 B+Tree 并争抢间隙锁，推高主库 `30%–50%` CPU；② 高峰期暂停分块拷贝也停不掉触发器双写，删触发器本身又需抢 MDL 排他锁；③ 影子表锁竞争极易引发跨表死锁并回滚前台业务事务。

### 4.2 `gh-ost` 五步无触发器状态机、单线程冲突仲裁与双连接割接

`gh-ost` 彻底废除触发器，将增量捕获剥离至异步 `ROW Binlog` 流 [[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/) [[14]](https://github.com/github/gh-ost/tree/master/doc)：

![gh-ost 借无触发器影子表与行日志合并消除主库写放大](assets/11-sharding-online-ddl/fig-07.svg)

1. **建影子表与心跳表**：建新结构空表 **`_gho`** 与记录位点心跳的 **`_ghc`** 表，原表零触发器侵入。
2. **伪装从库拉取日志**：挂载只读从库（或主库）拉取 `binlog_format=ROW` + `binlog_row_image=FULL` 完整列镜像 [[14]](https://github.com/github/gh-ost/tree/master/doc)。
3. **分块低优扫描旧表**：按主键每次切 **`1000 行`** 执行 `INSERT IGNORE INTO _gho SELECT ...`。
4. **串行仲裁增量冲突**：块拷贝与 Binlog 回放在**同一单线程连接内串行交替执行** [[14]](https://github.com/github/gh-ost/tree/master/doc)——Binlog 插入/更新改写为 **`REPLACE INTO`**（无条件覆盖旧快照），块拷贝用 **`INSERT IGNORE`**（若 Binlog 已提前写入新值则静默跳过旧值），无需行锁即可严格收敛一致。
5. **双连接原子切换**：利用 MySQL 中 `RENAME TABLE` 在 `LOCK TABLES` 队列里优先级高于被阻塞 DML 的内核特性 [[14]](https://github.com/github/gh-ost/tree/master/doc)——连接 C1 `LOCK TABLES` 排空最后几毫秒 Binlog，连接 C2 发起原子 `RENAME` 插队就位后 C1 解锁瞬时换表；全流程受 **`--cut-over-lock-timeout-seconds=3`（`3 s`）** 保护，超时无损退回追平循环。

### 4.3 在线 DDL 追平窗口收敛算术：`13,500 行/s` 写入下的双曲发散陷阱

设原表 $`N`$ 行、块拷贝速率 $`r_{\text{copy}}`$、期间前台写入速率 $`r_{\text{dml}}`$、影子表增量回放上限 $`r_{\text{apply}}`$（对应 `tools/arith.py ddl_copy`）。拷贝期 $`T_{\text{copy}} = N / r_{\text{copy}}`$ 积压增量 $`r_{\text{dml}} T_{\text{copy}}`$，追平期净削减速率仅为 $`(r_{\text{apply}} - r_{\text{dml}})`$：

$$T_{\text{catchup}} = \frac{r_{\text{dml}} \times T_{\text{copy}}}{r_{\text{apply}} - r_{\text{dml}}}, \qquad T_{\text{total}} = T_{\text{copy}} + T_{\text{catchup}} = \frac{N}{r_{\text{copy}}} \cdot \frac{r_{\text{apply}}}{r_{\text{apply}} - r_{\text{dml}}}$$

复算 **`200,000,000` 行表（块拷贝 `20,000 行/s`、增量回放上限 `15,000 行/s`）** 在 `6` 档业务写入下的总耗时（对照 **`6 小时` 低谷变更窗口红线 `360.0 min` / `360 min`**）：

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

**静默期 `0 行/s`**（纯拷贝 `10000 s`，**`166.7 min`**）、**低谷期 `3,000 行/s`**（追平 `2500 s`，**`208.3 min`**）与**平峰期 `6,000 行/s`**（追平 `6667 s`，**`277.8 min`**）均可稳稳落在 **`6 小时`（`360 min`）** 低谷变更窗口内；一旦拖入**中负载 `9,000 行/s`**（追平 `15000 s`，**`416.7 min`**）即越过红线；而在**晚高峰 `12,000 行/s`**（追平 `40000 s`，**`833.3 min`**）或**临界态 `13,500 行/s`**（追平 **`90000 s`**，总计 **`1666.7 min` / `27.8 h`**）发车则会引发全天追平发散。生产启动 `gh-ost` 须配齐从库拉流、延迟刹停、空间余量（**预留 `> 2.2x` 表空间**）与急停标志 [[14]](https://github.com/github/gh-ost/tree/master/doc) [[16]](https://vitess.io/docs/20.0/user-guides/schema-changes/managed-online-schema-changes/)：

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

## 第 5 章 · 公开生产事故复盘：水平拆片切流、无触发器 DDL 演进与 MDL 锁雪崩

### 5.1 Figma 2022–2024 PostgreSQL 水平拆片演进：逻辑复制位点对齐与秒级切流

Figma 核心 PostgreSQL 在完成 PgBouncer 事务级连接池化 [[20]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/) 与垂直拆库后，文件与权限大表仍撞上单主 WAL 写入与 Vacuum 极限 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)。团队摒弃业务层双写，构建了基于一致性哈希逻辑分片与 PostgreSQL 逻辑复制槽的在线拆片流水线 [[19]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)：先在原集群划分逻辑分片视图隔离跨片事务，再经逻辑复制流同步至新物理集群，通过旁路影子读与分块哈希对账确认零差异后，仅用 `1–10 s` 禁写窗口核验末位 `LSN` 并原子翻转路由，零事故承载百倍增长。

### 5.2 GitHub 核心 MySQL 在线变更演进与 `gh-ost` 诞生：剥离触发器与闭环限流

GitHub 早期使用触发器方案变更核心仓库表时，屡遭主库行锁放大且洪峰期无法无锁摘除触发器的困境；同时原生 `INPLACE` 落盘引发的数小时从库延迟会击穿读高可用水位 [[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/)。2016 年 GitHub 开源无触发器架构 `gh-ost` [[13]](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/)，将增量捕获迁至从库 `ROW Binlog` 流并以 `< 1000 ms` 复制延迟闭环自动节流，随后结合 Vitess 将单体大库演进为水平分片与受管在线 DDL 体系 [[16]](https://vitess.io/docs/20.0/user-guides/schema-changes/managed-online-schema-changes/) [[21]](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-to-handle-scale/)。

### 5.3 GitLab 生产 PostgreSQL 迁移锁雪崩：漏设 `lock_timeout` 与 `with_lock_retries` 护栏

GitLab 早期持续交付中曾因迁移脚本未设 `lock_timeout` 引发全站中断 [[22]](https://docs.gitlab.com/ee/development/migration_style_guide.html)：轻量 `ALTER TABLE` 恰逢后台慢查询持有 `AccessShareLock`，挂起等待 `AccessExclusiveLock` 后数秒内将全站 API 连接堵死在锁队列。事后 GitLab 在 CI 强制推行 `with_lock_retries` 辅助宏 [[22]](https://docs.gitlab.com/ee/development/migration_style_guide.html)，以毫秒至 `2 s` 阶梯 `lock_timeout` 拿不到锁即主动退避重试，并强制外键走 `NOT VALID`、索引走 `CONCURRENTLY`。

## 第 6 章 · Runbook：水平分片倾斜、在线拆片与无锁 DDL 变更 12 步应急清单

当线上收到“单分片 CPU `100%` 倾斜冲顶”、“拆片迁移延迟/对账异常”、“`Waiting for table metadata lock` 连接暴涨”或“`gh-ost` 追平停滞/磁盘告急”告警时，按下图四路定界树与 12 步检查项在 `5 分钟` 内收敛止血：

![分片与在线 DDL 异常按倾斜、迁移、锁队、延迟四路收敛](assets/11-sharding-online-ddl/fig-09.svg)

- [ ] **1. 核算分片倾斜度与定位热键**：汇总各分片 QPS / CPU 水位并运行 `python3 tools/arith.py shard_hotspot <M> <QPS> <s> <K>`。**阈值**：最热分片与均值之比（倾斜度）`> 3.0x`。**动作**：确认单键幂律热点（$`s > 1.0`$）时严禁盲目翻倍总分片数，转第 2 步治理。
- [ ] **2. 热键拆桶加盐与大租户独立片隔离**：抓取热点分片 Top 10 `tenant_id / user_id` 请求占比。**阈值**：单一键占单分片流量 `> 25%`。**动作**：流水/计数型写热点追加 `[0..15]` 随机盐后缀拆桶；强事务大租户通过路由表（Vitess `MoveTables`）在线迁往独立物理分片。
- [ ] **3. 拦截全分片扇出广播 SQL 补建 Lookup 映射表**：巡检 VTGate / 代理层 `Scatter` 查询计数。**阈值**：核心链路 `64` 路广播 QPS 严格压至 `0`（容忍度 `< 10 QPS` 后台任务）。**动作**：紧急限流慢广播指纹，按非分片查询键（如 `order_no`）建立异步 Binlog 同步的 Lookup 二级索引映射表收束为两跳点查。
- [ ] **4. 严禁裸双写并核查逻辑复制槽积压**：检查拆片迁移架构与源库 WAL/Binlog 保留水位。**阈值**：应用层裸双写代码数 `== 0`；PG 源库必须配置 `max_slot_wal_keep_size` 且磁盘使用率 `< 75%`。**动作**：若僵尸复制槽卡死引发源库满盘风险，立即删除失效槽保源库写入，修复后再重拉快照。
- [ ] **5. 拆片割接前强制过 `CRC32` 全量对账与影子读**：执行 `vtctldclient VDiff` 或分块校验脚本，并灰度开启 `1%→100%` 旁路影子读。**阈值**：分块 `CRC32` 差异行数 `== 0`，目标片缓冲池预热后影子读 `p99` 不高于源片 `1.2x`。**动作**：存在任何未解释的数据漂移严禁执行阶段 4 切流。
- [ ] **6. 秒级禁写割接水位核验与 `72 h` 反向复制兜底**：检查源目复制延迟与反向流状态。**阈值**：源目延迟 **`> 1 s` 严禁执行切流**；禁写等待超 `3 s` 自动回退；切流后反向复制流必须保持 `Running` 满 **`72 h`**。**动作**：切流后 `72 h` 内若出现路由漏配或数据异常，立即通过反向复制流秒级无损回切旧片，严禁在 `72 h` 内提前 `DROP` 旧片。
- [ ] **7. MDL / 表锁打满连接池的两刀止血顺序**：MySQL 查 `sys.schema_table_lock_waits`（PG 查 `pg_blocking_pids` 与 `wait_event = 'relation'`）。**阈值**：`Waiting for table metadata lock`（`Waiting for MDL`）会话数 `> 10` 且持续 `> 2 s`。**动作**：**第一刀优先 `KILL` 排在等待队列头部的阻塞 DDL 线程**秒级放行读写洪峰；**第二刀再清理未提交长事务或慢查询**。
- [ ] **8. 固化所有原生 DDL 的 `2 s` 硬锁超时护栏**：审计变更平台与研发迁移脚本。**阈值**：MySQL 强制前置 `SET SESSION lock_wait_timeout = 2;`（`lock_wait_timeout=2`），PG 强制前置 `SET LOCAL lock_timeout = '2s';`。**动作**：CI 拦截一切未设锁超时或未拆步 `NOT VALID` 的裸 `ALTER TABLE`。
- [ ] **9. 核查 MySQL `INSTANT` `64` 版本水位与 PG `INVALID` 废索引**：变更前查 `INNODB_TABLES.TOTAL_ROW_VERSIONS`，PG 变更后查 `pg_index.indisvalid`。**阈值**：`TOTAL_ROW_VERSIONS < 60`（硬顶 `64`）方可走 `ALGORITHM=INSTANT`；`indisvalid = false` 废索引数 `== 0`。**动作**：行版本逼近 `64` 的表改走 `gh-ost` 重建清零；发现失败残留的 `INVALID` 索引立即 `DROP INDEX CONCURRENTLY`。
- [ ] **10. 发车前复算 `gh-ost` 追平窗口与 `> 2.2x` 磁盘余量**：跑 `python3 tools/arith.py ddl_copy <rows> <copy_rate> <dml_rate> <apply_rate>` 并执行 `df -h` 检查实例空间。**阈值**：预计总耗时须小于低谷变更窗口（`< 360 min`），业务写入须低于回放上限的 `60%`，实例可用磁盘空间 **预留 `> 2.2x` 原表大小**。**动作**：高峰高写入时段一律推迟发车。
- [ ] **11. `gh-ost` 运行期复制延迟节流与满盘熔断**：实时监控从库延迟与磁盘水位。**阈值**：设置 `--max-lag-millis=1000` 确保从库延迟 **`< 1000 ms`**；磁盘占用越过 `85%` 立即告警。**动作**：延迟抖动时通过 Unix Socket 下发 `chunk-size=250` 或 `throttle` 调大休眠节流；面临满盘风险立即写入 `--panic-flag-file`（`panic-flag`）秒级中止并清理 `_gho` 表。
- [ ] **12. 双连接割接人工确认与 `_del` 旧表延迟回收**：大表 `gh-ost` 默认带 `--postpone-cut-over-flag-file` 启动，追平至 `100%` 后由值班工程师在业务低峰删标志位放行切换。**阈值**：`--cut-over-lock-timeout-seconds=3`；换表后保留 `_del` 旧表 `24–48 h` 确认业务读写正常，再用慢速文件截断（`hard link + truncate`）回收大表文件以防 ext4/XFS `unlink` I/O 抖动。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：单表溢出缓冲池后的 B+Tree 随机 IOPS 悬崖与触发器双写放大机制。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：持有 MDL `SHARED_READ` 或 `AccessShareLock` 不释放的 `idle in transaction` 长事务排查。
- 📎 [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：MDL 锁阻塞在 `3 s` 内打穿连接池与代理层熔断联防。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：结合 `tools/arith.py`（完整公式见 `DATA-22`）统一核算单分片恢复 `RTO` 与在线追平时间界。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：用本地事务 Outbox + CDC 异步维护跨分片全局二级索引映射表。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md)：`GTID / LSN` 位点体系与原生 `INPLACE` DDL 引发从库延迟雪崩的根因。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：中间件水平分片与原生分布式 SQL 自动 Region/Range 分裂及无锁 Schema 状态机的对比。

## 参考文献

[1] David Karger, Eric Lehman, Tom Leighton, Rina Panigrahy, Matthew Levine & Daniel Lewin. Consistent Hashing and Random Trees: Distributed Caching Protocols for Relieving Hot Spots on the World Wide Web (ACM STOC, 1997) [https://dl.acm.org/doi/10.1145/258533.258660](https://dl.acm.org/doi/10.1145/258533.258660)

[2] Giuseppe DeCandia, Deniz Hastorun, Madan Jampani, Gunavardhan Kakulapati, Avinash Lakshman, Alex Pilchin, Swaminathan Sivasubramanian, Peter Vosshall & Werner Vogels. Dynamo: Amazon's Highly Available Key-value Store (ACM SOSP, 2007) [https://dl.acm.org/doi/10.1145/1294261.1294281](https://dl.acm.org/doi/10.1145/1294261.1294281)

[3] Vitess Project. Vitess Documentation — Keyspaces, Shards, VSchema & Vindexes (CNCF, 2024) [https://vitess.io/docs/20.0/concepts/](https://vitess.io/docs/20.0/concepts/)

[4] Vitess Project. Vitess Documentation — Lookup Vindexes & Consistent Lookup (CNCF, 2024) [https://vitess.io/docs/20.0/reference/features/vindexes/](https://vitess.io/docs/20.0/reference/features/vindexes/)

[5] Jeffrey Dean & Luiz André Barroso. The Tail at Scale (Communications of the ACM, Vol. 56, No. 2, 2013) [https://dl.acm.org/doi/10.1145/2408776.2408794](https://dl.acm.org/doi/10.1145/2408776.2408794)

[6] George Kingsley Zipf. Human Behavior and the Principle of Least Effort: An Introduction to Human Ecology (Addison-Wesley, 1949) [https://archive.org/details/in.ernet.dli.2015.90211](https://archive.org/details/in.ernet.dli.2015.90211)

[7] Vitess Project. Vitess Documentation — VReplication, MoveTables, Reshard & VDiff Workflows (CNCF, 2024) [https://vitess.io/docs/20.0/reference/vreplication/](https://vitess.io/docs/20.0/reference/vreplication/)

[8] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — Chapter 29 Logical Replication & Row Filters (2024) [https://www.postgresql.org/docs/17/logical-replication.html](https://www.postgresql.org/docs/17/logical-replication.html)

[9] MySQL 8.0 Reference Manual. Section 10.11.4 Metadata Locking (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html](https://dev.mysql.com/doc/refman/8.0/en/metadata-locking.html)

[10] MySQL 8.0 Reference Manual. Section 17.12.1 InnoDB Online DDL Operations — INSTANT & INPLACE Algorithms (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-online-ddl-operations.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — Section 13.3 Explicit Locking & Table-Level Lock Modes (2024) [https://www.postgresql.org/docs/17/explicit-locking.html](https://www.postgresql.org/docs/17/explicit-locking.html)

[12] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — CREATE INDEX CONCURRENTLY & Invalid Index Recovery (2024) [https://www.postgresql.org/docs/17/sql-createindex.html](https://www.postgresql.org/docs/17/sql-createindex.html)

[13] GitHub Engineering (Shlomi Noach). gh-ost: GitHub's Online Schema Migration Tool for MySQL (GitHub Blog, 2016) [https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/](https://github.blog/engineering/infrastructure/gh-ost-github-s-online-migrations-for-mysql/)

[14] GitHub Open Source. gh-ost Architecture & Operational Documentation — Triggerless Design, Sub-second Cut-over & Throttling (2024) [https://github.com/github/gh-ost/tree/master/doc](https://github.com/github/gh-ost/tree/master/doc)

[15] Percona LLC. pt-online-schema-change — Percona Toolkit Documentation & Trigger Limitations (2024) [https://docs.percona.com/percona-toolkit/pt-online-schema-change.html](https://docs.percona.com/percona-toolkit/pt-online-schema-change.html)

[16] Vitess Project. Vitess Documentation — Managed Online Schema Changes (vitess & gh-ost Strategies) (CNCF, 2024) [https://vitess.io/docs/20.0/user-guides/schema-changes/managed-online-schema-changes/](https://vitess.io/docs/20.0/user-guides/schema-changes/managed-online-schema-changes/)

[17] MySQL 8.0 Reference Manual. Section 29.12.13.3 The metadata_locks Table in Performance Schema (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/performance-schema-metadata-locks-table.html](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-metadata-locks-table.html)

[18] Shopify Engineering. Move Fast and Migrate Things: How We Automated Migrations in Rails & Zero-Downtime Resharding (Shopify Engineering Blog, 2020) [https://shopify.engineering/move-fast-and-migrate-things-how-we-automated-migrations-in-rails](https://shopify.engineering/move-fast-and-migrate-things-how-we-automated-migrations-in-rails)

[19] Figma Engineering (Sammy Steele). How Figma's Databases Team Lived to Tell the Scale — Logical Sharding & Replication Cutover (Figma Blog, 2023) [https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)

[20] Figma Engineering (Sammy Steele). How Figma Scaled to Multiple Databases & PgBouncer Pooling (Figma Blog, 2022) [https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)

[21] GitHub Engineering. Partitioning GitHub's Relational Databases to Handle Scale (GitHub Blog, 2021) [https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-to-handle-scale/](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-to-handle-scale/)

[22] GitLab Engineering. Database Migration Style Guide — `with_lock_retries`, Lock Timeouts & Zero-Downtime DDL (GitLab Docs, 2024) [https://docs.gitlab.com/ee/development/migration_style_guide.html](https://docs.gitlab.com/ee/development/migration_style_guide.html)

---

上一篇：[DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) · [目录](./README.md) · 下一篇：[DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)