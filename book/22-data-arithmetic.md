# DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本

> **一句话**：不少有状态系统事故源于白板上的线性外推——把单次 `2.0 ms` 的 `fsync` 折算为万级串行 TPS、在 `78.1%` 连接池水位按均值预估耗时、忽略 `2048 GiB` 快照拉取期间的新写增量，或漏算命中率微跌 `4.5` 个百分点给源库砸去的 `10.00x` 穿透洪峰；把全书 `20` 条算式与失效边界固化为 `tools/arith.py`，才能十分钟完成可复核的容量核算。
>
> 🎯 **这篇文档解决什么问题**：数据库选型、扩容与灾备评审高频踩中四类盲区——「只看裸盘带宽却被写放大与长事务死元组撑爆空间」、「把稳态均值当高水位尾延迟或忽略 PITR 追赶分母」、「只算多数派容错数却漏掉时钟漂移、GC 停顿与配额耗尽时间」、「误以为加分片就能摊平 Zipf 热键倾斜、缓存雪崩与冷盘消费风暴」。本篇收拢 `DATA-01` 至 `DATA-20` 定量模型浓缩为七组公式与 2026 数据面耗时速查表，并通过 `tools/arith.py run 23` / `run 24` 直调扩展专题 `DATA-23`（无主仲裁与一致性谱系）与 `DATA-24`（CDC 派生数据与有状态流处理）的完整仿真脚本。
>
> 使用方式：导读给出双进制单位铁律与 `tools/arith.py` 全部 `20` 个子命令路由表；第 1–7 章逐条拆解① 数学表达式、② 物理口径、③ 适用与失效边界、④ 复算与输出；第 8 章汇总 `15 μs` 至小时级重建耗时阶梯；评审现场直接翻至第 9 章勾选 12 条核对清单。数据与脚本核对于 2026 年 12 月。

## 导读 · 先给结论

- **脱离失效边界套公式比不估算更危险**。B+Tree 高度假设内节点常驻内存 [[1]](https://doi.org/10.1145/356770.356776)，缓冲池失温后点查读盘从 `1` 次退化至 `height` 次；Erlang-C 假设泊松到达、服务时间服从指数分布且相互独立 [[8]](https://en.wikipedia.org/wiki/Erlang_%28unit%29#Erlang_C_formula)，遇慢 SQL 行锁阻塞则等待呈数量级跳升。
- **二进制内存（`KiB/MiB/GiB`，$`2^{10}`$）与十进制磁盘/网络（`GB/TB`、$`10^9\text{ B/s}`$）不可混算**。`48 TB` 阵列（$`3.84 \times 10^{14}`$ bit）在 $`10^{-14}`$ 误码率下全盘扫描遇至少一次 URE 概率按泊松近似达 `97.85%`；`1` 亿条 `768` 维 `FP32` HNSW 占 `298.02 GiB` [[24]](https://doi.org/10.1109/TPAMI.2018.2889473)。
- **分母「净追赶余量」决定恢复能否收敛**。PITR 追赶 $`R_{\text{replay}} - R_{\text{ingest}}`$ [[9]](https://www.postgresql.org/docs/17/continuous-archiving.html)、主从排空 $`R_{\text{apply}} - R_{\text{post}}`$ [[15]](https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html)、在线 DDL 追平 $`R_{\text{apply}} - R_{\text{dml}}`$ [[17]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/) 与 Kafka 追赶 $`B_{\text{cons}} - B_{\text{prod}}`$ [[21]](https://notes.stephenholiday.com/Kafka.pdf)，凡新写逼近处理上限即发散。
- **比例微跌与幂律倾斜会成倍放大下游压力**。缓存命中率从 `99.5%` 跌至 `95.0%` 令源库承压上涨 `10.00x` [[19]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)；`64` 分片遇 `Zipf s=1.2` 最热分片升至均值 `13.37x` [[16]](https://doi.org/10.1145/1807128.1807152)。

仓库内置 `tools/arith.py` 仅依赖标准库，`20` 个子命令路由如下：

| 组 | 子命令与关键参数 | 核心输出 | 失效与警戒拐点 | 主篇章 |
|---|---|---|---|---|
| 一 | `btree <rows> [page_kib ...]` | 扇出、树高、内节点内存、IOPS | 宽键降扇出；冷池放大读 | [DATA-01](./01-btree-lsm-wal.md) |
| 一 | `lsm_waf <levels> [ratio] [wal]` | Leveled / Tiered `WAF`、`SAF` | 递增键降 WAF；满盘禁 Tiered | [DATA-01](./01-btree-lsm-wal.md) |
| 一 | `wal_sync <fsync_ms> [batch] [b]` | 串行/组提交 TPS、WAL `MiB/s` | 单连接无并发无法凑批 | [DATA-01](./01-btree-lsm-wal.md) |
| 一 | `mvcc_bloat <tps> <hold_s> [...]` | 死元组、膨胀 `GiB`、体积比 | 索引连带膨胀；复制槽钉死 | [DATA-02](./02-mvcc-locks-isolation.md) |
| 二 | `pool <qps> <svc_ms> <pool>` | 利用率、Erlang-C、等待耗时 | `>= 100%` 发散；锁争用连锁 | [DATA-04](./04-pool-slowquery-overload.md) |
| 二 | `pitr <snap> <rest> <wal> <rep>` | 快照、回放、追赶秒数与 `RTO` | 新写 `>=` 回放率不收敛 | [DATA-05](./05-corruption-backup-pitr.md) |
| 二 | `bitrot <array_tb> [ber_exp]` | 期望错位数、`P(>=1 URE)` | 固件损坏须靠页校验和 | [DATA-05](./05-corruption-backup-pitr.md) |
| 三 | `quorum <n> [w] [r] [avail%]` | 重叠数、容错数、可用率 | 同可用区共模破坏独立性 | [DATA-06](./06-raft-paxos-quorum.md) |
| 三 | `raft_lease <ms> <ppm> <rtt> [gc]` | 漂移护栏、安全窗 `ms` | 冻结与 NTP 阶跃越界 | [DATA-07](./07-clock-lease-fencing.md) |
| 三 | `etcd_quota <qps> [b] [gib] [ovh]` | 增长率、修订数、`NOSPACE` 小时 | 只压缩不 `defrag` 不缩容 | [DATA-08](./08-etcd-zk-controlplane.md) |
| 四 | `repl_lag <pri> <app> <min> [post]` | 积压数、洪峰结束与峰值滞后 `s`、排空 `min` | 无主键大事务令回放归零 | [DATA-10](./10-mysql-pg-replication-ha.md) |
| 四 | `shard_hotspot <m> <qps> [zipf_s]` | 均值、最热 QPS、倾斜倍率 | 单热键加分片无效 | [DATA-11](./11-sharding-online-ddl.md) |
| 四 | `ddl_copy <rows> <cp> <dml> <app>` | 拷贝与追赶秒数、总窗口 `min` | 切表长查询堵死 MDL | [DATA-11](./11-sharding-online-ddl.md) |
| 五 | `bloom <num_keys> [target_fp]` | `bits/key`、`k`、内存 `MiB` | 禁原生删除；范围扫无效 | [DATA-14](./14-redis-cache-anomalies.md) |
| 五 | `cache_miss <qps> <norm%> <deg%>` | 常态/峰值回源 QPS、倍率 | 随机不存在键须配布隆 | [DATA-14](./14-redis-cache-anomalies.md) |
| 五 | `redis_cow <gib> <w_s> <s_s> [kib]` | 脏页率、CoW `GiB`、峰值 `RSS` | 开 `2 MiB` 大页令内存翻倍 | [DATA-14](./14-redis-cache-anomalies.md) |
| 六 | `kafka_lag <gib> <prod> <cons> <c>` | 保温窗 `s`、追赶 `s`、冷读 | 冷读反噬在线生产写 | [DATA-16](./16-kafka-pulsar-log-stream.md) |
| 六 | `es_shards <gib> <n> <heap> [...]` | 均分片体积、堆密度、推荐数 | `> 31 GiB` 堆指针失效 | [DATA-17](./17-olap-search-engines.md) |
| 七 | `ec_rebuild <k> <m> <tb> <h> [afr]` | 冗余比、读 `TB`、带宽、持久度 | 同机架部署丧失容错域 | [DATA-18](./18-object-storage-ec-cache.md) |
| 七 | `hnsw_mem <vecs> <dim> [m] [...]` | 向量/图 `GiB`、`SQ8`、KV 数 | 合并另留 `30%`；严过滤断连 | [DATA-20](./20-vector-db-kv-store.md) |
| 扩展 | `run 23`、`run 24`（或 `run all`） | PBS 脏读、Merkle/墓碑/vnodes 与 CDC/Flink/Watermark/EOS 仿真 | 见 `calc/23.py`、`calc/24.py` | [DATA-23](./23-leaderless-quorum-consistency.md)、[DATA-24](./24-derived-data-stream-consistency.md) |

---

## 第 1 章 · 第一组：存储引擎读写放大、组提交与快照膨胀（`btree` / `lsm_waf` / `wal_sync` / `mvcc_bloat`）

### 1.1 B+Tree 扇出、树高、内部页常驻内存与随机读 IOPS（`btree`）

- **① 数学表达式**：设行数 $`N_{\text{rows}}`$、页大小 $`P_{\text{KiB}}`$、填充率 $`\alpha`$、行宽 $`B_{\text{row}}`$、内节点键值指针宽 $`B_{\text{kp}}`$，有效页字节 $`P_{\text{eff}} = 1024 P_{\text{KiB}} \alpha`$，叶容量 $`C_{\text{leaf}} = \lfloor P_{\text{eff}} / B_{\text{row}} \rfloor`$，扇出 $`F = \lfloor P_{\text{eff}} / B_{\text{kp}} \rfloor`$，叶页数 $`L = \lceil N_{\text{rows}} / C_{\text{leaf}} \rceil`$ [[1]](https://doi.org/10.1145/356770.356776)：

$$
H = 1 + \left\lceil \log_{F}(L) \right\rceil, \qquad M_{\text{int}} = \frac{P_{\text{KiB}}}{1024^2} \sum_{k=1}^{H-1} \left\lceil \frac{L}{F^k} \right\rceil, \qquad \text{IOPS}_{\text{read}} = \text{QPS} \times \left(1 - \frac{h\%}{100}\right)
$$

- **② 物理口径**：`1` 亿行（`16 KiB` 页、行宽 `200 B`、键指针 `24 B`、填充率 `0.7`）扇出 `477`、叶页 `1,754,386`、树高 `4`，内节点仅 `0.06 GiB`（`10` 亿行 `0.56 GiB`）可全驻内存；`10,000 QPS` 在 `95%` 叶子命中率下仅需 `500.0 IOPS`（`80%` 命中升至 `2000.0 IOPS`）。
- **③ 适用与失效边界**：未覆盖二级索引回表令物理读翻倍；超长复合键/UUID 拉低扇出 $`F`$ 推高内节点内存；大范围扫描与长 Undo 链会放大随机 I/O。
- **④ 复算与输出**（见 [DATA-01](./01-btree-lsm-wal.md)）：

```bash
$ python3 tools/arith.py btree 100000000 16 200 24 0.7 10000 95
fanout 477, leaf pages 1,754,386, height 4, internal RAM 0.06 GiB, disk read 500.0 IOPS
```

### 1.2 LSM-Tree 层级合并写放大与空间放大对偶律（`lsm_waf`）

- **① 数学表达式**：设磁盘层数 $`L \ge 1`$、层间容量比 $`T \ge 2`$、WAL 因子 $`w_{\text{wal}}`$，均匀随机写稳态下 Leveled 与 Tiered 的写放大（`WAF`）及最坏空间放大（`SAF`）为 [[2]](https://doi.org/10.1007/s002360050048) [[3]](https://doi.org/10.1145/3035918.3064054)：

$$
\text{WAF}_{\text{leveled}} = w_{\text{wal}} + 1 + (L - 1)T, \quad \text{SAF}_{\text{leveled}} = 1 + \frac{1}{T - 1}, \quad \text{WAF}_{\text{tiered}} = w_{\text{wal}} + L, \quad \text{SAF}_{\text{tiered}} = T
$$

- **② 物理口径**：如下图所示，`4` 层树（容量比 `T=10`，即层间容量比 `10`，WAL 因子 `1` 即 `1.0x`）下，Leveled 每层向下归并重写重叠 SSTable，`WAF` 达 `32.0x`，换取 `1.11x` 极低空间放大 [[4]](https://github.com/meta/rocksdb/wiki/RocksDB-Tuning-Guide)；Tiered 同层追加归并把 `WAF` 压至 `5.0x`，但底层全量合并前须双倍留空，最坏 `SAF` 达 `10.0x`。

![Leveled 写放大 32.0x 换 1.11x 空间，Tiered 反之](assets/22-data-arithmetic/fig-01.svg)

- **③ 适用与失效边界**：时序递增键走元数据直移（Trivial Move），`WAF` 接近 `2.0x`；RocksDB 调优指南按 L0→L1 写放大 `2`、此后每层约 `10` 估算，其 `5` 层示例总写放大约 `33` [[4]](https://github.com/meta/rocksdb/wiki/RocksDB-Tuning-Guide)；剩余盘容 `< 50%` 不宜切 Tiered。
- **④ 复算与输出**（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-03](./03-compaction-gc-stall.md)）：

```bash
$ python3 tools/arith.py lsm_waf 4 10 1
leveled WAF 32.0x / SAF 1.11x, tiered WAF 5.0x / SAF 10.0x
```

### 1.3 WAL `fsync` 持久性天花板与组提交吞吐放大（`wal_sync`）

- **① 数学表达式**：设单次持久 `fsync` 延迟 $`t_{\text{fsync}}`$（`ms`）、组提交批次大小 $`B \ge 1`$、单事务日志字节 $`b_{\text{tx}}`$，则串行与组提交 TPS 及日志带宽（`MiB/s`）为 [[5]](https://doi.org/10.1145/128765.128770) [[6]](https://www.postgresql.org/docs/17/wal-configuration.html)：

$$
\text{TPS}_{\text{serial}} = \frac{1000}{t_{\text{fsync}}}, \qquad \text{TPS}_{\text{group}} = B \times \text{TPS}_{\text{serial}}, \qquad \text{BW}_{\text{wal}} = \frac{\text{TPS}_{\text{group}} \times b_{\text{tx}}}{1024^2}
$$

- **② 物理口径**：开启双 `1` 强持久刷盘且单次 `fsync` 为 `2.0 ms` 时，单连接串行上限死锁在 `500.0 TPS`（`0.24 MiB/s`）；并发凑满 `32` 笔事务组提交（`512 B/tx`）即可飙至 `16000.0 TPS`（日志带宽仅 `7.81 MiB/s`）。
- **③ 适用与失效边界**：单线程逐行自动提交令 $`B \equiv 1`$ 退回串行上限；无断电保护（PLP）消费级盘谎报刷盘完成会虚高 TPS 并在掉电时丢数。
- **④ 复算与输出**（见 [DATA-01](./01-btree-lsm-wal.md)）：

```bash
$ python3 tools/arith.py wal_sync 2.0 32 512
serial 500.0 TPS, group(x32) 16000.0 TPS, WAL 7.81 MiB/s
```

### 1.4 长事务钉死 MVCC 快照水位引发的死元组膨胀（`mvcc_bloat`）

- **① 数学表达式**：设写速率 $`R_{\text{write}}`$（`TPS`）、最老快照滞留时长 $`T_{\text{hold}}`$（`s`）、元组宽 $`b_{\text{tuple}}`$、原有效体积 $`S_{\text{live}}`$（`GiB`），则扣留死元组数、净膨胀体积与表体积比为 [[25]](https://www.postgresql.org/docs/17/routine-vacuuming.html)：

$$
N_{\text{dead}} = R_{\text{write}} \times T_{\text{hold}}, \qquad S_{\text{bloat}} = \frac{N_{\text{dead}} \times b_{\text{tuple}}}{1024^3}, \qquad K_{\text{size}} = \frac{S_{\text{live}} + S_{\text{bloat}}}{S_{\text{live}}}
$$

- **② 物理口径**：报表会话 `idle in transaction` 空挂 `1800 s`，在 `5000 TPS` 更新（`256 B/tuple`，原表 `50 GiB`）下阻断 `VACUUM/Purge` 扣留 `9,000,000` 死元组，堆膨胀 `2.15 GiB`（`1.04x`）。
- **③ 适用与失效边界**：非 HOT 更新会同步撑大所有二级索引（实际磁盘增量 `2–4` 倍）；断连废弃的逻辑复制槽同样按此速率锁死历史水位。
- **④ 复算与输出**（见 [DATA-02](./02-mvcc-locks-isolation.md)、[DATA-03](./03-compaction-gc-stall.md)）：

```bash
$ python3 tools/arith.py mvcc_bloat 5000 1800 256 50
dead tuples 9,000,000, bloat 2.15 GiB, table size 1.04x live
```

---

## 第 2 章 · 第二组：连接池排队发散、PITR 恢复与静默位衰减（`pool` / `pitr` / `bitrot`）

### 2.1 Little 定律与 M/M/c（Erlang-C）连接池排队模型（`pool`）

- **① 数学表达式**：请求率 $`\lambda`$、服务耗时 $`W_s = t_{\text{svc}} / 1000`$、池上限 $`c`$ 下，平均活跃连接 $`a = \lambda W_s`$ [[7]](https://doi.org/10.1287/opre.9.3.383)，利用率 $`\rho = a / c < 1`$，排队概率 $`C(c, a)`$ 与等待耗时 $`W_q`$（`ms`）为 [[8]](https://en.wikipedia.org/wiki/Erlang_%28unit%29#Erlang_C_formula)：

$$
C(c, a) = \frac{\dfrac{a^c}{c!(1 - \rho)}}{\sum_{k=0}^{c-1} \dfrac{a^k}{k!} + \dfrac{a^c}{c!(1 - \rho)}}, \qquad W_q = \frac{C(c, a) \times t_{\text{svc}}}{c (1 - \rho)}, \qquad W_{\text{total}} = t_{\text{svc}} + W_q
$$

- **② 物理口径**：如下图所示，连接池容量 `32`、SQL 耗时 `5 ms` 时：`2000`、`3200`、`4000 QPS`（利用率 `62.5%`）排队率仅 `0.0%`、`0.0%`、`0.9%`（等待 `0.00 ms`）；跨过 `5000 QPS`（`78.1%` 水位拐点）升至 `12.7%`；在 `5600`、`6000`、`6200`、`6350 QPS`（`96.9%`、`99.2%` 水位）陡升至 `36.3%`、`63.0%`、`80.2%`、`94.8%`，等待从 `4.01 ms`（总耗时 `9.01 ms`）飙至 `18.96 ms`。

![32 连接池过 78.1% 水位后 Erlang-C 排队陡升至 94.8%](assets/22-data-arithmetic/fig-02.svg)

- **③ 适用与失效边界**：数百微服务副本直连须加代理层事务池收敛；统计失真诱发慢 SQL 或行锁等待会瞬间令 $`\rho \ge 100\%`$ 发散，必须配置取连接与 SQL 执行双超时熔断。
- **④ 复算与输出**（见 [DATA-04](./04-pool-slowquery-overload.md)）：

```bash
$ python3 tools/arith.py pool 4000 5 32
active 20.0, util 62.5%, Erlang-C 0.9%, queue wait 0.00 ms, total 5.00 ms
```

### 2.2 物理快照加 WAL 时间点恢复（PITR）与追赶收敛时长（`pitr`）

- **① 数学表达式**：快照 $`S_{\text{snap}}`$（`GiB`）拉取率 $`R_{\text{restore}}`$（`MiB/s`）、历史归档 WAL $`S_{\text{wal}}`$（`GiB`）重做率 $`R_{\text{replay}}`$（`MiB/s`）、持续新写率 $`R_{\text{ingest}} < R_{\text{replay}}`$ 下，三段耗时与总 `RTO`（`min`）为 [[5]](https://doi.org/10.1145/128765.128770) [[9]](https://www.postgresql.org/docs/17/continuous-archiving.html)：

$$
T_{\text{restore}} = \frac{1024 S_{\text{snap}}}{R_{\text{restore}}}, \quad T_{\text{replay}} = \frac{1024 S_{\text{wal}}}{R_{\text{replay}}}, \quad T_{\text{catchup}} = \frac{(T_{\text{restore}} + T_{\text{replay}}) R_{\text{ingest}}}{R_{\text{replay}} - R_{\text{ingest}}}, \quad \text{RTO} = \frac{T_{\text{restore}} + T_{\text{replay}} + T_{\text{catchup}}}{60}
$$

- **② 物理口径**：如下图所示，`2048 GiB` 快照按 `512 MiB/s` 拉取耗 `4096 s`，`128 GiB` WAL 按 `64 MiB/s` 回放耗 `2048 s`，叠加期间 `8 MiB/s` 新写净追赶 `878 s`，合计 `7022 s` 除以 `60 s` 得总 RTO `117.0 min`。

![2048 GiB 快照加持续增量将 PITR 恢复拉长至 117.0 分钟](assets/22-data-arithmetic/fig-03.svg)

- **③ 适用与失效边界**：WAL 重做受随机读页制约（`recovery_prefetch` 默认 `try`，在提供 `posix_fadvise` 的系统上已开启预取）；云盘快照懒加载未预热会令吞吐打折；$`R_{\text{ingest}} \ge R_{\text{replay}}`$ 时永远无法追平。
- **④ 复算与输出**（见 [DATA-05](./05-corruption-backup-pitr.md)）：

```bash
$ python3 tools/arith.py pitr 2048 512 128 64 8
restore 4096 s + replay 2048 s + catch-up 878 s = RTO 117.0 min
```

### 2.3 大容量阵列全盘扫描不可恢复读错误（URE）与静默损坏概率（`bitrot`）

- **① 数学表达式**：十进制容量 $`C_{\text{TB}}`$（总比特 $`N_{\text{bits}} = 8 \times 10^{12} C_{\text{TB}}`$）在误码率 $`\text{BER} = 10^{-e}`$ 下的期望错位数与遭遇至少一次 URE 的概率为（按厂商标称 BER 的泊松近似；闪存现场研究发现不可纠正错误与读取量并不相关，标称 UBER 不宜直接外推 [[10]](https://www.usenix.org/conference/fast16/technical-sessions/presentation/schroeder)）：

$$
\Lambda = N_{\text{bits}} \times 10^{-e}, \qquad P(\text{URE} \ge 1) = 1 - e^{-\Lambda}
$$

- **② 物理口径**：按 $`\text{BER} = 10^{-14}`$ 全量扫描 `48 TB` 阵列，期望错位 `3.840` 个，撞上至少一次 URE 概率高达 `97.85%`；企业近线盘（如 Seagate Exos X18）标称每 $`10^{15}`$ bit 1 个扇区 [[28]](https://www.seagate.com/www-content/datasheets/pdfs/exos-x18-channel-DS2045-4-2106US-en_US.pdf)，同阵列期望 `0.384` 个、概率约 `31.89%`。
- **③ 适用与失效边界**：磁盘与机柜固件缺陷、内存与适配器故障、撕裂写与错位写引发的静默损坏不在介质 BER 之内 [[29]](https://www.usenix.org/conference/fast-08/analysis-data-corruption-storage-stack)，必须开启数据库页级校验和与后台 Scrubbing 巡检。
- **④ 复算与输出**（见 [DATA-05](./05-corruption-backup-pitr.md)）：

```bash
$ python3 tools/arith.py bitrot 48 14
expected UREs 3.840, P(>=1 URE) 97.85%
```

---

## 第 3 章 · 第三组：多数派法定人数、租约时钟界与控制面配额（`quorum` / `raft_lease` / `etcd_quota`）

### 3.1 严格法定人数（Strict Quorum）交集、容错数与理论可用率（`quorum`）

- **① 数学表达式**：总副本 $`N`$、写法定数 $`W`$、读法定数 $`R`$、单节点独立可用率 $`p`$ 下，防旧读交集 $`\text{overlap} = \max(0, R + W - N) \ge 1`$ [[11]](https://doi.org/10.1145/320071.320076) [[12]](https://raft.github.io/raft.pdf)，容错数为 $`N - W`$ 与 $`N - R`$，写可用率（读将 $`W`$ 换为 $`R`$）为：

$$
A_W = 1 - \sum_{k=0}^{W-1} \binom{N}{k} p^k (1 - p)^{N - k}
$$

- **② 物理口径**：如下表所示，单节点可用率 `99.9%` 且独立故障时，`(3, 2, 2)` 严格多数派（`strict (overlap=1)`）容错 `W=1 / R=1`，读写可用率 `99.999700%`；`(5, 3, 3)` 容错 `W=2 / R=2`，可用率跃升至 `99.999999%`；而 `(5, 1, 1)` 最终一致（`eventual (overlap=0)`）虽容错 `W=4 / R=4` 且可用率 `100.000000%`，却无读写交集，随时读旧或丢数。

![5 副本多数派将单节点 99.9% 可用性提升至 99.999999%](assets/22-data-arithmetic/fig-04.svg)

- **③ 适用与失效边界**：偶数 `N=4, W=3` 仅容错 `1` 台且写可用率劣于 `N=3`；同机柜/同可用区共模故障会使真实可用率退回 `99.9%`；Dynamo 式替补写（Sloppy Quorum）不强制严格法定成员，读写集合可能不相交，只保证最终一致 [[26]](https://doi.org/10.1145/1294261.1294281)。
- **④ 复算与输出**（见 [DATA-06](./06-raft-paxos-quorum.md)）：

```bash
$ python3 tools/arith.py quorum 5 3 3 99.9
strict (overlap=1), fault tol W=2/R=2, write avail 99.999999%, read avail 99.999999%
```

### 3.2 Raft Leader Lease 时钟漂移护栏与 GC 停顿安全窗口（`raft_lease`）

- **① 数学表达式**：选举承诺租约 $`L_{\text{lease}}`$（`ms`）、最大晶振漂移率 $`\rho = \text{ppm} \times 10^{-6}`$、消息确认时延上界 $`\text{RTT}`$（`ms`）、进程最大调度/GC 停顿 $`T_{\text{gc}}`$（`ms`）下，有效租约、漂移护栏与安全窗为 [[12]](https://raft.github.io/raft.pdf) [[13]](https://doi.org/10.1145/74850.74870)：

$$
L_{\text{eff}} = L_{\text{lease}} \frac{1 - \rho}{1 + \rho}, \qquad \Delta_{\text{drift}} = L_{\text{lease}} - L_{\text{eff}}, \qquad W_{\text{safe}} = L_{\text{eff}} - \text{RTT} - T_{\text{gc}}
$$

- **② 物理口径**：租约 `1000 ms`、漂移 `500 ppm`（护栏 $`\Delta_{\text{drift}} = 1.00\text{ ms}`$）、`RTT = 10 ms` 时，`200 ms` GC 下安全有效窗为 `+789.00 ms`（`SAFE`）；若遇 `995 ms` Full GC 或虚机热迁移冻结，窗口跌至 `-6.00 ms`（`UNSAFE`，触发双主脏读）。
- **③ 适用与失效边界**：严禁用受 NTP 阶跃影响的 `CLOCK_REALTIME`；跨服务写外部存储必须附带单调递增 `Fencing Token`（`term/epoch`）由存储层拒写旧主 [[27]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)。
- **④ 复算与输出**（见 [DATA-07](./07-clock-lease-fencing.md)）：

```bash
$ python3 tools/arith.py raft_lease 1000 500 10 200
drift guard 1.00 ms, safe window +789.00 ms -> SAFE
```

### 3.3 etcd BoltDB 多版本配额耗尽时间（`NOSPACE` TTE）（`etcd_quota`）

- **① 数学表达式**：写速率 $`R_{\text{w}}`$（`QPS`）、载荷 $`b_{\text{entry}}`$（`B`）、页碎片系数 $`\gamma \ge 1.0`$、配额 $`Q_{\text{GiB}}`$ 下，有效字节 $`b_{\text{eff}} = \gamma b_{\text{entry}}`$，分钟增长率与 `NOSPACE` 耗尽小时数为 [[14]](https://etcd.io/docs/v3.5/op-guide/maintenance/)：

$$
G_{\text{min}} = \frac{60 R_{\text{w}} b_{\text{eff}}}{1024^2}, \qquad \text{TTE}_{\text{hours}} = \frac{Q_{\text{GiB}} \times 1024^3}{3600 R_{\text{w}} b_{\text{eff}}}
$$

- **② 物理口径**：异常控制器每秒打入 `2000` 次更新（`1024 B`，碎片系数 `1.25`），存储以 `146.5 MiB/min` 增长，写满 `6,710,886` 修订仅 `0.93 h` 即触发 `8 GiB` `NOSPACE` 全集群只读锁死。
- **③ 适用与失效边界**：`compact` 仅将旧页归入内部 `freelist` 而不缩减物理文件，配额告警后必须滚动执行 `etcdctl defrag` 才能释放磁盘配额 [[14]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。
- **④ 复算与输出**（见 [DATA-08](./08-etcd-zk-controlplane.md)）：

```bash
$ python3 tools/arith.py etcd_quota 2000 1024 8 1.25
growth 146.5 MiB/min, max revisions 6,710,886, NOSPACE in 0.93 h
```

---

## 第 4 章 · 第四组：主从复制追赶、热点分片倾斜与在线 DDL 收敛（`repl_lag` / `shard_hotspot` / `ddl_copy`）

### 4.1 主库写洪峰下的主从复制滞后峰值与排空耗时（`repl_lag`）

- **① 数学表达式**：主库突发 $`R_{\text{pri}}`$（`TPS`）持续 $`T_{\text{burst}}`$（`min`）、从库回放上限 $`R_{\text{apply}} < R_{\text{pri}}`$、洪峰后稳态写入 $`R_{\text{post}} < R_{\text{apply}}`$ 下，积压事务数、洪峰结束时滞后秒数、峰值滞后秒数（第 $`T_{\text{burst}} R_{\text{pri}} / R_{\text{apply}}`$ min 见顶）与洪峰结束后的排空分钟数为 [[15]](https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html)：

$$
N_{\text{backlog}} = 60 T_{\text{burst}} (R_{\text{pri}} - R_{\text{apply}}), \qquad L_{\text{end}} = 60 T_{\text{burst}} \left(1 - \frac{R_{\text{apply}}}{R_{\text{pri}}}\right), \qquad L_{\text{peak}} = 60 T_{\text{burst}} \left(\frac{R_{\text{pri}}}{R_{\text{apply}}} - 1\right), \qquad T_{\text{catchup}} = \frac{N_{\text{backlog}}}{60 (R_{\text{apply}} - R_{\text{post}})}
$$

- **② 物理口径**：主库 `8000 TPS` 突发 `10 min` 而从库仅能回放 `2000 TPS`，攒下 `3,600,000 tx`、洪峰结束时滞后 `450 s`；此后从库仍在回放洪峰期事务，滞后继续上涨，第 `40 min` 见顶 `1,800 s`；回落至 `1000 TPS` 后按净余量 `1000 TPS` 排空积压仍需 `60.0 min`（第 `70 min` 归零）。
- **③ 适用与失效边界**：ROW 格式下无主键大表 `DELETE/UPDATE` 在从库退化为逐行全表扫令 $`R_{\text{apply}} \to 0`$；MySQL 8.4 源端已固定按 writeset 生成并行依赖（`binlog_transaction_dependency_tracking` 已移除），调高多线程回放线程数（`replica_parallel_workers`，默认 `4`）可提升回放上限 [[15]](https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html)。
- **④ 复算与输出**（见 [DATA-10](./10-mysql-pg-replication-ha.md)）：

```bash
$ python3 tools/arith.py repl_lag 8000 2000 10 1000
backlog 3,600,000 tx, lag at burst end 450 s, peak lag 1800 s at 40.0 min, catch-up 60.0 min after burst
```

### 4.2 水平分片在 Zipf 分布下的热键倾斜倍率（`shard_hotspot`）

- **① 数学表达式**：$`M`$ 个分片承接 $`Q_{\text{total}}`$（均值 $`\bar{Q} = Q_{\text{total}} / M`$）、$`K`$ 个活跃键服从 Zipf 指数 $`s`$ 时，榜首热键独占 $`Q_{\text{top}} = Q_{\text{total}} / H_{K,s}`$，最热分片吞吐与倾斜倍率为 [[16]](https://doi.org/10.1145/1807128.1807152)：

$$
Q_{\text{hot}}(s > 0) = Q_{\text{top}} + \frac{Q_{\text{total}} - Q_{\text{top}}}{M}, \qquad Q_{\text{hot}}(s = 0) \approx \bar{Q} + \sqrt{2 \bar{Q} \ln M}, \qquad \text{Skew} = \frac{Q_{\text{hot}}}{\bar{Q}}
$$

- **② 物理口径**：如下图所示，`64` 分片跑 `128,000 QPS`（均值 `2000.0 QPS`）时：均匀哈希（`s=0.0`）最热仅 `2129.0 QPS`（`1.06x`）；当热点倾斜升至 `s=1.2`，最热分片冲上 `26746.7 QPS`（倾斜 `13.37x`）。

![Zipf 倾斜度 1.2 让最热分片吞吐飙至均值 13.37 倍](assets/22-data-arithmetic/fig-05.svg)

- **③ 适用与失效边界**：加分片无法拆分单个主键流量，必须业务侧加随机后缀拆桶或挂进程内极短 TTL 缓存；TiDB 中无主键或非聚簇主键的表用 `SHARD_ROW_ID_BITS` 打散隐式 `_tidb_rowid` 的写尾热点，聚簇自增整数主键改用 `AUTO_RANDOM`。
- **④ 复算与输出**（见 [DATA-11](./11-sharding-online-ddl.md)、[DATA-12](./12-newsql-distributed-sql.md)）：

```bash
$ python3 tools/arith.py shard_hotspot 64 128000 1.2 100000
mean 2000.0 QPS/shard, hottest 26746.7 QPS/shard (13.37x skew)
```

### 4.3 在线无锁 DDL（`gh-ost`）全量拷贝与增量追赶窗口（`ddl_copy`）

- **① 数学表达式**：存量行数 $`N_{\text{rows}}`$、影子表拷贝率 $`R_{\text{copy}}`$、原表并发 DML 速率 $`R_{\text{dml}}`$、binlog 增量回放上限 $`R_{\text{apply}} > R_{\text{dml}}`$（均以 `rows/s` 计）下，总收敛窗口（`min`）为 [[17]](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)：

$$
T_{\text{copy}} = \frac{N_{\text{rows}}}{R_{\text{copy}}}, \qquad T_{\text{catchup}} = \frac{R_{\text{dml}} \times T_{\text{copy}}}{R_{\text{apply}} - R_{\text{dml}}}, \qquad T_{\text{total}} = \frac{T_{\text{copy}} + T_{\text{catchup}}}{60}
$$

- **② 物理口径**：`2` 亿行大表按 `20000 rows/s` 拷贝需 `10000 s`，叠加期间 `3000 rows/s` DML 按净余量 `15000 - 3000 = 12000 rows/s` 追赶 `2500 s`，合计 `208.3 min` 收敛。
- **③ 适用与失效边界**：能走元数据级 `ALGORITHM=INSTANT` 绝不物理拷表；最终 Cut-over 切表瞬间必须设 `lock_wait_timeout = 2` 秒防长查询堵死 MDL 队列，并预留 `1.5x` 表空闲空间。
- **④ 复算与输出**（见 [DATA-11](./11-sharding-online-ddl.md)）：

```bash
$ python3 tools/arith.py ddl_copy 200000000 20000 3000 15000
copy 10000 s + binlog catch-up 2500 s = 208.3 min total
```

---

## 第 5 章 · 第五组：布隆过滤、缓存穿透放大与快照写时拷贝（`bloom` / `cache_miss` / `redis_cow`）

### 5.1 最优布隆过滤器位宽、哈希次数与常驻内存（`bloom`）

- **① 数学表达式**：键数 $`N_{\text{keys}}`$、目标误判率 $`p`$ 下，最优每键比特数、哈希次数 $`k`$ 与内存（`MiB`）为 [[18]](https://doi.org/10.1145/362686.362692) [[3]](https://doi.org/10.1145/3035918.3064054)：

$$
b_{\text{key}} = -\frac{\ln p}{(\ln 2)^2}, \qquad k = \max\!\left(1, \operatorname{round}(b_{\text{key}} \ln 2)\right), \qquad M_{\text{MiB}} = \frac{N_{\text{keys}} \times b_{\text{key}}}{8 \times 1024^2}
$$

- **② 物理口径**：拦截 `1` 亿键在 `1%` 误判率下仅需 `9.59 bits/key`、`k=7` 次哈希，常驻内存仅 `114.3 MiB`（实得误判率 `1.004%`）。
- **③ 适用与失效边界**：标准布隆不支持单键删除（需改 Cuckoo Filter）；全键哈希对无固定前缀的范围查询无效；塞入超额键数会让假阳率指数级恶化。
- **④ 复算与输出**（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-14](./14-redis-cache-anomalies.md)）：

```bash
$ python3 tools/arith.py bloom 100000000 0.01
9.59 bits/key, k=7 hashes, 114.3 MiB, actual FP 1.004%
```

### 5.2 缓存命中率微跌引发的源库穿透放大与 TTL 抖动（`cache_miss`）

- **① 数学表达式**：总请求 $`Q_{\text{total}}`$、常态命中率 $`H_{\text{norm}}\%`$、退化命中率 $`H_{\text{deg}}\%`$、TTL 随机打散因子 $`J \ge 1`$ 下，常态回源、峰值回源与负载放大倍率为 [[19]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)：

$$
Q_{\text{db,norm}} = Q_{\text{total}}\!\left(1 - \frac{H_{\text{norm}}\%}{100}\right), \quad Q_{\text{db,spike}} = Q_{\text{db,norm}} + \frac{Q_{\text{total}}(H_{\text{norm}}\% - H_{\text{deg}}\%)}{100 J}, \quad M_{\text{load}} = \frac{Q_{\text{db,spike}}}{Q_{\text{db,norm}}}
$$

- **② 物理口径**：如下图所示，`100,000 QPS` 下常态 `99.5%` 命中仅回源 `500 QPS`；同秒集中过期（`jitter_factor = 1`）令命中率跌 `4.5` 个百分点至 `95.0%`，回源飙至 `5000 QPS`（放大 `10.00x`）；加 `5` 倍窗口 TTL 抖动（`jitter_factor = 5`）后压回 `1400 QPS`（`2.80x`）。

![命中率跌 4.5 个百分点令源库承压暴涨 10.00 倍](assets/22-data-arithmetic/fig-06.svg)

- **③ 适用与失效边界**：单个超热键过期须靠 `Singleflight` 或 `Lease` 互斥回填防击穿 [[19]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)；恶意随机不存在键须靠布隆过滤器加短空值缓存拦截。
- **④ 复算与输出**（见 [DATA-14](./14-redis-cache-anomalies.md)、[DATA-15](./15-cache-db-consistency.md)）：

```bash
$ python3 tools/arith.py cache_miss 100000 99.5 95.0 1
origin DB 500 -> 5000 QPS (10.00x load multiplier)
```

### 5.3 Redis `fork()` 快照写时拷贝（CoW）内存峰值（`redis_cow`）

- **① 数学表达式**：数据集 $`D_{\text{GiB}}`$（页宽 $`P_{\text{KiB}}`$ 时总页数 $`N_{\text{pages}} = 1024^2 D_{\text{GiB}} / P_{\text{KiB}}`$）在快照窗 $`T_{\text{save}}`$（`s`）内承受 $`R_{\text{write}}`$（`ops/s`）随机写（触页 $`U = R_{\text{write}} T_{\text{save}}`$），脏页比例与峰值 `RSS` 为 [[20]](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)：

$$
f_{\text{dirty}} = 1 - e^{-U / N_{\text{pages}}}, \qquad M_{\text{cow}} = D_{\text{GiB}} \times f_{\text{dirty}}, \qquad \text{RSS}_{\text{peak}} = D_{\text{GiB}} + M_{\text{cow}}
$$

- **② 物理口径**：`32 GiB` 实例（`4 KiB` 页）在 `50000` 写/秒下转储 `60 s`，触脏 `30.1%` 页面，CoW 膨胀 `+9.62 GiB`，峰值 RSS 冲至 `41.62 GiB`。
- **③ 适用与失效边界**：宿主机若开启 `2 MiB` 透明大页（THP），微小的键写入也会瞬间写脏整页令内存彻底翻倍至 `64 GiB`；生产 `maxmemory` 严禁超过容器物理限额的 `65%`。
- **④ 复算与输出**（见 [DATA-14](./14-redis-cache-anomalies.md)）：

```bash
$ python3 tools/arith.py redis_cow 32 50000 60 4
dirtied 30.1% pages, CoW +9.62 GiB, peak RSS 41.62 GiB
```

---

## 第 6 章 · 第六组：流存储页缓存冷读悬崖与检索分片膨胀（`kafka_lag` / `es_shards`）

### 6.1 Kafka 积压追赶窗口与页缓存冷读悬崖判定（`kafka_lag`）

- **① 数学表达式**：Broker 页缓存 $`M_{\text{cache}}`$（`GiB`）、生产带宽 $`B_{\text{prod}}`$（`MiB/s`）、消费上限 $`B_{\text{cons}} > B_{\text{prod}}`$、积压量 $`S_{\text{lag}}`$（`GiB`）下，保温窗与追赶秒数为 [[21]](https://notes.stephenholiday.com/Kafka.pdf)：

$$
T_{\text{cache}} = \frac{1024 M_{\text{cache}}}{B_{\text{prod}}}, \qquad T_{\text{catchup}} = \frac{1024 S_{\text{lag}}}{B_{\text{cons}} - B_{\text{prod}}}, \qquad \text{ColdRead} \iff S_{\text{lag}} > M_{\text{cache}}
$$

- **② 物理口径**：`64 GiB` 页缓存配 `200 MiB/s` 写入仅提供 `328 s` 热保温窗；积压 `120 GiB` 后按 `500 MiB/s` 消费不仅需 `410 s` 追平，且跌入 `COLD DISK READ` 打满磁盘反噬实时生产流。
- **③ 适用与失效边界**：多消费组错位回溯会提前冲刷 LRU 缓存；须配 `consumer_byte_rate` 限流或启用分层存储隔离历史冷读。
- **④ 复算与输出**（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）：

```bash
$ python3 tools/arith.py kafka_lag 120 200 500 64
pagecache window 328 s, catch-up 410 s (COLD DISK READ)
```

### 6.2 Elasticsearch 分片过度膨胀与堆内存元数据税（`es_shards`）

- **① 数学表达式**：总数据 $`D_{\text{total}}`$（`GiB`）、分片数 $`N_{\text{shards}}`$、总 JVM 堆 $`H_{\text{jvm}}`$（`GiB`）、目标单分片 $`S_{\text{target}}`$、每分片元数据 $`m_{\text{shard}}`$（`MiB`）下 [[22]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)：

$$
\bar{S} = \frac{D_{\text{total}}}{N_{\text{shards}}}, \qquad \delta_{\text{heap}} = \frac{N_{\text{shards}}}{H_{\text{jvm}}}, \qquad M_{\text{meta}} = \frac{N_{\text{shards}} \times m_{\text{shard}}}{1024}, \qquad N_{\text{rec}} = \left\lceil \frac{D_{\text{total}}}{S_{\text{target}}} \right\rceil
$$

- **② 物理口径**：`1800 GiB` 数据切成 `3600` 分片跑在 `64 GiB` 堆上，均分片仅 `0.50 GiB`，密度达 `56.25 shards/GiB-heap`（超出 Elasticsearch 7.x 文档「每 GiB 堆不超过 `20` 个分片」的经验线；现行文档已改为按索引数与字段映射估算堆），静态开销吞掉 `14.06 GiB`；按 `30 GiB` 收敛至 `60` 个分片，单分片落在官方建议的 `10–50 GB` 区间 [[22]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)。
- **③ 适用与失效边界**：单节点 JVM 堆严禁跨过 `31–32 GiB` 压缩指针失效线；小体积高吞吐索引分片数须不低于活跃数据节点数。
- **④ 复算与输出**（见 [DATA-17](./17-olap-search-engines.md)）：

```bash
$ python3 tools/arith.py es_shards 1800 3600 64 30 4
avg 0.50 GiB/shard, 56.2 shards/GiB-heap, metadata 14.06 GiB, recommended 60 shards
```

---

## 第 7 章 · 第七组：对象存储纠删码重建带宽与向量/KV 内存底盘（`ec_rebuild` / `hnsw_mem`）

### 7.1 Reed-Solomon 纠删码冗余比、重建带宽与持久度九数（`ec_rebuild`）

- **① 数学表达式**：`RS(k+m)`（总宽 $`n = k + m`$）坏单盘 $`D_{\text{TB}}`$、修复限期 $`T_{\text{reb}}`$（`h`）、单盘年故障率 $`\lambda = \text{AFR}\% / 100`$、修复率 $`\mu = 8760 / T_{\text{reb}}`$ 下 [[23]](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)：

$$
O_{\text{ec}} = \frac{k + m}{k}, \quad R_{\text{read}} = k D_{\text{TB}}, \quad \text{BW}_{\text{Gbps}} = \frac{8000 R_{\text{read}}}{3600 T_{\text{reb}}}, \quad D_{\text{nines}} = -\log_{10}\!\left((m + 1) \binom{n}{m + 1} \frac{\lambda^{m + 1}}{\mu^{m}}\right)
$$

- **② 物理口径**：`RS(8+4)` 冗余比 `1.50x`，坏 `16 TB` 盘须跨机架读取 `128.0 TB`，在 `4 h` 内修复吃掉 `71.11 Gbps` 带宽（`AFR=1.5%` 下约 `18.9` 个 `9` 持久度）。
- **③ 适用与失效边界**：全部 `k+m` 块必须跨独立机架散列防整柜掉电；超宽条带宜用局部重构码（LRC）减半跨机架修复流量 [[23]](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)。
- **④ 复算与输出**（见 [DATA-18](./18-object-storage-ec-cache.md)）：

```bash
$ python3 tools/arith.py ec_rebuild 8 4 16 4 1.5
overhead 1.50x, repair read 128.0 TB, bandwidth 71.11 Gbps, ~18.9 nines durability
```

### 7.2 HNSW 向量索引常驻内存、量化与分布式 KV 池核算（`hnsw_mem`）

- **① 数学表达式**：$`N_{\text{vec}}`$ 条 $`d`$ 维向量、邻接度 $`M`$、元素宽 $`b_{\text{elem}}`$ 及容量 $`C_{\text{kv}}`$（`GiB`）、块宽 $`s_{\text{kv}}`$（`MiB`）的 KV 池内存为 [[24]](https://doi.org/10.1109/TPAMI.2018.2889473)：

$$
M_{\text{vec}} = \frac{N_{\text{vec}} d b_{\text{elem}}}{1024^3}, \quad M_{\text{graph}} = \frac{8 N_{\text{vec}} M}{1024^3}, \quad M_{\text{sq8}} = \frac{N_{\text{vec}} (d + 8 M)}{1024^3}, \quad N_{\text{kv}} = \left\lfloor \frac{1024 C_{\text{kv}}}{s_{\text{kv}}} \right\rfloor
$$

- **② 物理口径**：如下图所示，`1` 亿条 `768` 维向量（`M=16`）`FP32` 裸向量占 `286.10 GiB`（占总内存 `298.02 GiB` 的 `96.0%`），邻接图占 `11.92 GiB`；切 `SQ8` 后向量压至 `71.53 GiB`，总驻留降至 `83.45 GiB`；`512 GiB` 分布式 KV 池按单条 `32 MiB` 容纳 `16,384` 条上下文。

![1 亿向量 HNSW 占 298.02 GiB，SQ8 量化压至 83.45 GiB](assets/22-data-arithmetic/fig-07.svg)

- **③ 适用与失效边界**：段合并需额外预留 `25%–35%` 内存，十亿级宜下沉 NVMe DiskANN；高过滤比标量条件会打断图连通性导致召回骤降。
- **④ 复算与输出**（见 [DATA-20](./20-vector-db-kv-store.md)）：

```bash
$ python3 tools/arith.py hnsw_mem 100000000 768 16 4 512 32
vectors 286.10 GiB + graph 11.92 GiB = 298.02 GiB (SQ8 83.45 GiB), KV pool 16,384 entries
```

---

## 第 8 章 · 2026 数据面关键操作与异常恢复耗时量级速查表

下图将 `9` 个关键数据面事件折算为统一毫秒（`ms`）对数坐标，紧接完整速查表（右列将 `15 μs` 本地 NVMe 裸读放大为人类直觉的 `1` 秒）：

![从页缓存命中到冷盘追赶，数据面耗时横跨 7 个数量级](assets/22-data-arithmetic/fig-08.svg)

| 数据面操作 / 异常恢复事件 | 2026 基准值 | 对数图毫秒口径 | 拟人尺度（`15 μs` = `1 s`） | 关联算式与篇章 |
|---|---|---|---|---|
| 布隆过滤器 `k=7` 哈希探测 | `0.10 μs` | `0.0001 ms` | `6.7` 毫秒 | `DATA-14` · `bloom` |
| NVMe `4K` 裸页随机读（`QD=1`） | `15 μs` | `0.015 ms` | `1` 秒 | `DATA-01` · `btree` |
| 同机房 Redis 单跳读往返 | `250 μs` | `0.25 ms` | `16.7` 秒 | `DATA-14` |
| 本地 NVMe WAL `fsync` 刷盘（`2 ms`） | `2.0 ms` | `2.0 ms` | `2.2` 分钟 | `DATA-01` · `wal_sync` |
| `32` 连接池 `96.9%` 水位耗时（排队 `4.01 ms`） | `9.01 ms` | `9.01 ms` | `10.0` 分钟 | `DATA-04` · `pool` |
| 跨地域 Raft 多数派单轮提交 | `35.0 ms` | `35.0 ms` | `38.9` 分钟 | `DATA-06`、`DATA-12` |
| 租约扣漂移与 `200 ms` GC 安全有效窗 | `+789.00 ms` | `789 ms` | `14.6` 小时 | `DATA-07` · `raft_lease` |
| `32 GiB` Redis 快照窗（`+9.62 GiB` CoW） | `60 s` | `60,000 ms` | `46.3` 天 | `DATA-14` · `redis_cow` |
| Kafka `64 GiB` 页缓存保温窗 | `328 s` | `328,000 ms` | `8.3` 个月 | `DATA-16` · `kafka_lag` |
| Kafka `120 GiB` 冷盘追赶耗时 | `410 s` | `410,000 ms` | `10.4` 个月 | `DATA-16` · `kafka_lag` |
| 主从 `10 分钟` 突发结束时滞后（第 `40 min` 峰值 `1,800 s`） | `450 s` | `450,000 ms` | `11.4` 个月 | `DATA-10` · `repl_lag` |
| etcd `2000` 写/秒写满 `8 GiB` 配额 | `0.93 h` | `3,355,443 ms` | `7.1` 年 | `DATA-08` · `etcd_quota` |
| `2048 GiB` 快照加 `128 GiB` WAL PITR | `117.0 min` | `7,022,000 ms` | `14.8` 年 | `DATA-05` · `pitr` |
| `2` 亿行 `gh-ost` 拷贝加追赶收敛 | `208.3 min` | `12,500,000 ms` | `26.4` 年 | `DATA-11` · `ddl_copy` |
| `RS(8+4)` 坏 `16 TB` 盘重建窗 | `4.0 h` | `14,400,000 ms` | `30.4` 年 | `DATA-18` · `ec_rebuild` |

---

## 第 9 章 · Runbook：数据架构评审与容量估算防翻车 12 条核对清单

变更与投产签字前，按下方四维分流树定位 `tools/arith.py` 子命令逐项验算：

![数据架构评审先拆四维硬约束，拒绝拍脑袋上线](assets/22-data-arithmetic/fig-09.svg)

- [ ] **1. 校验 B+Tree 内节点常驻率与 LSM 合并放大**：跑 `arith.py btree` 与 `lsm_waf`。判据：Buffer Pool 须远超内节点体积（如 `0.56 GiB`）且叶子命中 `>= 95%`；切 Tiered 前空闲盘容 `>= 55%`（防 `10.0x` 空间放大），切 Leveled 按 `32.0x` 写放大校核盘寿命。
- [ ] **2. 核对持久刷盘等级与组提交批次**：`fio --fsync=1` 实测裸盘后跑 `arith.py wal_sync <ms> <batch>`。判据：批导禁逐行自动提交（退化至 `500.0 TPS`）；核心库禁关 `fsync`，靠并发凑批（如 `x32` 得 `16000.0 TPS`）。
- [ ] **3. 封杀长事务钉死 MVCC 水位**：跑 `arith.py mvcc_bloat <tps> <hold_s>`。判据：强制配 `idle_in_transaction_session_timeout = 60s` 与 `max_slot_wal_keep_size`，禁闲置事务超 `300 s`（`5000 TPS` 下 `300 s` 攒 `1,500,000`、`1800 s` 攒 `9,000,000` 死元组）。
- [ ] **4. 严控连接池利用率在 `70%` 以内并配双超时**：汇总全实例数跑 `arith.py pool <qps> <ms> <c>`。判据：峰值利用率 `< 70%`（避开 `78.1%` 拐点），总连接超 `500` 加代理池化，设取连接超时 `<= 500 ms` 与 `statement_timeout`。
- [ ] **5. 实测回放速率验算 PITR `RTO` 并开页校验和**：季度演练代入 `arith.py pitr` 与 `bitrot`。判据：含增量追赶 `RTO`（如 `117.0 min`）超标时加密快照或配延迟备库；`>= 10 TB` 阵列（`48 TB` URE 概率 `97.85%`）必开页 Checksum 与 Scrubbing。
- [ ] **6. 共识集群严守奇数跨故障域部署**：跑 `arith.py quorum <N> <W> <R>`。判据：禁用 `N=4`；`3` 副本（`99.999700%`）或 `5` 副本（`99.999999%`）必须跨独立机架/可用区打散。
- [ ] **7. 租约直读必须扣漂移、RTT 与最坏 GC 停顿**：跑 `arith.py raft_lease <ms> <ppm> <rtt> <gc>`。判据：`safe_window_ms < +200 ms` 或存在百毫秒 STW 时禁本地 Lease Read，切 `ReadIndex` 并校验单调 `Fencing Token`。
- [ ] **8. 为 etcd 配自动压缩、碎片整理与配额告警**：跑 `arith.py etcd_quota <qps> <bytes> 8`。判据：`TTE < 24 h`（`2000` 写/秒仅 `0.93 h`）立即查异常控制器；`db` 达配额 `60%` 时滚动执行 `etcdctl defrag`。
- [ ] **9. 核算复制排空时长与 Zipf 热键倾斜**：跑 `arith.py repl_lag` 与 `shard_hotspot`。判据：批处理限速在从库回放上限 `70%` 内；`Zipf s >= 1.0`（`s=1.2` 倾斜 `13.37x`）必须业务加盐拆桶或加进程内微缓存。
- [ ] **10. 在线 DDL 必算追赶余量并给切表加锁超时**：跑 `arith.py ddl_copy`。判据：优先 `ALGORITHM=INSTANT`；物理拷表须 `apply_r >= 2 * dml_r`、空闲盘 `>= 1.5x` 表体积，切表设 `lock_wait_timeout <= 2s`。
- [ ] **11. 缓存配布隆防穿透、TTL 抖动与 `35%` CoW 余量**：跑 `arith.py bloom`、`cache_miss` 与 `redis_cow`。判据：TTL 加随机抖动，把集中过期摊到 `5` 倍窗口（`jitter_factor = 5`，压回 `2.80x`），热键加 `Lease/Singleflight`；禁 THP，Redis `maxmemory <= 65%` 容器上限（留 `+9.62 GiB` CoW 余量）。
- [ ] **12. 校核流缓存保温窗、ES 分片密度、EC 带宽与向量底盘**：跑 `arith.py kafka_lag`、`es_shards`、`ec_rebuild`、`hnsw_mem`。判据：Kafka 积压告警设页缓存 `70%`；ES 按单分片 `10–50 GB` 控制分片数（7.x 旧经验线为 `< 20 shards/GiB-heap`）；EC 预留跨机架重建带宽（`71.11 Gbps` 限流）；大向量索引开 `SQ8` 并留 `30%` 合并内存。

---

## 延伸阅读

- 📎 [DATA-00｜索引｜SRE-Data：地图、篇目与阅读路径](./README.md)：按五层数据栈与线上症状检索全书 20 篇底层机制。
- 📎 [DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md)：黄金五分钟数据面止血定界顺序与 18 例数据故障案例库。
- 📎 [`SRE-System` · SYS-22 系统工程算术速查](https://zyaochen.github.io/sre-system/22-system-arithmetic/)：单机 CPU 流水线、USL 扩展律、页缓存脏页墙、NVMe 磨损寿命与 PCIe/NUMA 算术。
- 📎 [`SRE-Network`](https://zyaochen.github.io/sre-network/)：跨地域 RTT 光速下界、带宽时延积（BDP）与 RDMA 无损网络水线核算。

## 参考文献

[1] Douglas Comer. The Ubiquitous B-Tree (ACM Computing Surveys, Vol. 11, No. 2, 1979) [https://doi.org/10.1145/356770.356776](https://doi.org/10.1145/356770.356776)

[2] Patrick O'Neil, Edward Cheng, Dieter Gawlick & Elizabeth O'Neil. The Log-Structured Merge-Tree (LSM-Tree) (Acta Informatica, Vol. 33, No. 4, 1996) [https://doi.org/10.1007/s002360050048](https://doi.org/10.1007/s002360050048)

[3] Niv Dayan, Manos Athanassoulis & Stratos Idreos. Monkey: Optimal Navigable Key-Value Store (ACM SIGMOD, 2017) [https://doi.org/10.1145/3035918.3064054](https://doi.org/10.1145/3035918.3064054)

[4] Meta RocksDB Team. RocksDB Tuning Guide (2025) [https://github.com/meta/rocksdb/wiki/RocksDB-Tuning-Guide](https://github.com/meta/rocksdb/wiki/RocksDB-Tuning-Guide)

[5] C. Mohan, Don Haderle, Bruce Lindsay, Hamid Pirahesh & Peter Schwarz. ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging (ACM TODS, Vol. 17, No. 1, 1992) [https://doi.org/10.1145/128765.128770](https://doi.org/10.1145/128765.128770)

[6] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: WAL Configuration (2025) [https://www.postgresql.org/docs/17/wal-configuration.html](https://www.postgresql.org/docs/17/wal-configuration.html)

[7] John D. C. Little. A Proof for the Queuing Formula: $`L = \lambda W`$ (Operations Research, Vol. 9, No. 3, 1961) [https://doi.org/10.1287/opre.9.3.383](https://doi.org/10.1287/opre.9.3.383)

[8] Wikipedia. Erlang (unit): Erlang C formula (after Leonard Kleinrock, Queueing Systems Volume 1: Theory, 1975, p. 103) [https://en.wikipedia.org/wiki/Erlang_%28unit%29#Erlang_C_formula](https://en.wikipedia.org/wiki/Erlang_%28unit%29#Erlang_C_formula)

[9] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: 25.3. Continuous Archiving and Point-in-Time Recovery (PITR) (2025) [https://www.postgresql.org/docs/17/continuous-archiving.html](https://www.postgresql.org/docs/17/continuous-archiving.html)

[10] Bianca Schroeder, Raghav Lagisetty & Arif Merchant. Flash Reliability in Production: The Expected and the Unexpected (USENIX FAST, 2016) [https://www.usenix.org/conference/fast16/technical-sessions/presentation/schroeder](https://www.usenix.org/conference/fast16/technical-sessions/presentation/schroeder)

[11] Robert H. Thomas. A Majority Consensus Approach to Concurrency Control for Multiple Copy Databases (ACM TODS, Vol. 4, No. 2, 1979) [https://doi.org/10.1145/320071.320076](https://doi.org/10.1145/320071.320076)

[12] Diego Ongaro & John Ousterhout. In Search of an Understandable Consensus Algorithm (Extended Version) (USENIX ATC, 2014) [https://raft.github.io/raft.pdf](https://raft.github.io/raft.pdf)

[13] Cary G. Gray & David R. Cheriton. Leases: An Efficient Fault-Tolerant Mechanism for Distributed File Cache Consistency (ACM SOSP, 1989) [https://doi.org/10.1145/74850.74870](https://doi.org/10.1145/74850.74870)

[14] etcd Authors. Maintenance, Space Quota and Compaction (2025) [https://etcd.io/docs/v3.5/op-guide/maintenance/](https://etcd.io/docs/v3.5/op-guide/maintenance/)

[15] MySQL Documentation. Replication and Binary Logging Options and Variables (MySQL 8.4 Reference Manual, 2025) [https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html](https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html)

[16] Brian F. Cooper, Adam Silberstein, Erwin Tam, Raghu Ramakrishnan & Russell Sears. Benchmarking Cloud Serving Systems with YCSB (ACM SoCC, 2010) [https://doi.org/10.1145/1807128.1807152](https://doi.org/10.1145/1807128.1807152)

[17] Shlomi Noach. gh-ost: GitHub's Online Schema Migration Tool for MySQL (GitHub Blog, 2016) [https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/](https://github.blog/news-insights/company-news/gh-ost-github-s-online-migration-tool-for-mysql/)

[18] Burton H. Bloom. Space/Time Trade-offs in Hash Coding with Allowable Errors (Communications of the ACM, Vol. 13, No. 7, 1970) [https://doi.org/10.1145/362686.362692](https://doi.org/10.1145/362686.362692)

[19] Rajesh Nishtala, Hans Fugal, Steven Grimm et al. Scaling Memcache at Facebook (USENIX NSDI, 2013) [https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)

[20] Redis Documentation. Redis Persistence (2025) [https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

[21] Jay Kreps, Neha Narkhede & Jun Rao. Kafka: A Distributed Messaging System for Log Processing (NetDB, 2011) [https://notes.stephenholiday.com/Kafka.pdf](https://notes.stephenholiday.com/Kafka.pdf)

[22] Elastic Documentation. Size Your Shards (2025) [https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)

[23] Cheng Huang, Huseyin Simitci, Yikang Xu et al. Erasure Coding in Windows Azure Storage (USENIX ATC, 2012) [https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)

[24] Yu. A. Malkov & D. A. Yashunin. Efficient and Robust Approximate Nearest Neighbor Search Using Hierarchical Navigable Small World Graphs (IEEE TPAMI, Vol. 42, No. 4, 2020) [https://doi.org/10.1109/TPAMI.2018.2889473](https://doi.org/10.1109/TPAMI.2018.2889473)

[25] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: 24.1. Routine Vacuuming (2025) [https://www.postgresql.org/docs/17/routine-vacuuming.html](https://www.postgresql.org/docs/17/routine-vacuuming.html)

[26] Giuseppe DeCandia, Deniz Hastorun, Madan Jampani et al. Dynamo: Amazon's Highly Available Key-value Store (ACM SOSP, 2007) [https://doi.org/10.1145/1294261.1294281](https://doi.org/10.1145/1294261.1294281)

[27] Martin Kleppmann. How to do distributed locking (2016) [https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)

[28] Seagate. Exos X18 Data Sheet (DS2045-4-2106US, 2021) [https://www.seagate.com/www-content/datasheets/pdfs/exos-x18-channel-DS2045-4-2106US-en_US.pdf](https://www.seagate.com/www-content/datasheets/pdfs/exos-x18-channel-DS2045-4-2106US-en_US.pdf)

[29] Lakshmi N. Bairavasundaram, Garth R. Goodson, Bianca Schroeder, Andrea C. Arpaci-Dusseau & Remzi H. Arpaci-Dusseau. An Analysis of Data Corruption in the Storage Stack (USENIX FAST, 2008) [https://www.usenix.org/conference/fast-08/analysis-data-corruption-storage-stack](https://www.usenix.org/conference/fast-08/analysis-data-corruption-storage-stack)

---

上一篇：[DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md) · [目录](./README.md)
