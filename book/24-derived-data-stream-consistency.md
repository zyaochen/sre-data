# DATA-24｜缓存与流存储｜派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次

> **一句话**：记录系统（System of Record）驱动的缓存、检索与物化视图若依赖应用双写，必在并发乱序与局部失败下永久漂移；须以 Log-based CDC 配 DBLog 水印增量将 `1.2 TiB` 全量补数 WAL 滞留从 `1,638.40 GiB` 压至 `0.16 GiB`，以 State TTL 把 `50,000 events/s` 双流 Join 锁在 `2.09 TiB`（增量 CP `11.95 s`），以 FLIP-76 非对齐叠 Buffer Debloating 将重压检查点从 `204.00 s` 超时拉回 `12.56 s`，以 `30 s` 水印配 `Allowed Lateness` 与侧流化解 `18.713%` 丢数，并以幂等 Upsert 或足额超时的 2PC 事务配合 T+0/T+1 审计闭环一致性。
>
> 🎯 **这篇文档解决什么问题**：运维 Debezium、PostgreSQL 逻辑复制、Kafka 与 Flink 派生链路时，高频踩中五类故障——非交错全量快照冻结复制槽，主库 `80 MiB/s` 写入 `1.78 h` 撑爆 `500 GiB` WAL 盘或被 `max_slot_wal_keep_size` 熔断；破坏性 DDL 制造毒丸卡死消费链；无 TTL 双流 Join 令 RocksDB 在 `7` 天膨至 `14.64 TiB`、`30` 天飙至 `62.73 TiB`，增量检查点达 `76.18 s`–`322.43 s` 击穿 `60 s` 周期并诱发堆外 OOM；背压将对齐屏障堵在 `32 MiB` 队尾，引发 `204.00 s`–`396.00 s` 超时死循环；空闲分区冻结 Watermark、过紧水印丢弃 `6.143%`–`18.713%` 迟到事件，以及 2PC `KafkaSink` 重启越过 `transaction.timeout.ms` 丢失 `3,000,000` 条记录。本篇对照 DDIA Ch.4/10–12，以 `calc/24.py` 给出可复算护栏。
>
> 使用方式：第 1 章拆解真源与派生边界、DBLog 水印快照、复制槽 WAL 算术（Model 1）、Schema 契约与 Kappa/Lambda 选型；第 2 章剖析 RocksDB 状态算术（Model 2）、Chandy-Lamport / ABS 背压死锁与 FLIP-76/183（Model 3）；第 3 章厘清事件时间、空闲分区解冻、重尾水印权衡（Model 4a）与三类流式 Join；第 4 章辨析引擎内与端到端 EOS、2PC 超时边界（Model 4b）、幂等 Upsert 与不可变审计；第 5 章复盘三起公开案例与 `50,000 events/s` 推演（Model 5）。应急直翻第 6 章执行 12 步清单。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **全量 CDC 快照与主库 WAL 滞留呈线性乘积，DBLog 水印增量把滞留压降四个数量级**。`1.2 TiB` 源表、`500 GiB` WAL 盘与 `350 GiB` `max_slot_wal_keep_size` 护栏下，单线程 `60 MiB/s` 非交错全量快照历时 `5.83 h`（临界写速 `17.09 MiB/s`），主库 `80 MiB/s` 写入即滞留 `1,638.40 GiB` 并于 `1.78 h` 爆盘；即便拉满 `16` 并发 `420 MiB/s`（`0.83 h`），`120–200 MiB/s` 仍滞留 `351.09–585.14 GiB` 触发槽位失活 [[1]](https://dataintensive.net/) [[2]](https://arxiv.org/abs/2010.12597) [[3]](https://debezium.io/blog/2021/10/07/incremental-snapshots/) [[4]](https://www.postgresql.org/docs/current/runtime-config-replication.html)。DBLog 水印增量（`128 MiB` / `2.00 s` 片）每片即推进 `confirmed_flush_lsn`，将 `80 / 200 MiB/s` 滞留锁死在 `0.16 GiB`（`160 MiB`）与 `0.39 GiB`（`400 MiB`），压降 `10,486x`。
- **无 TTL 双流 Join 是流作业隐形状态炸弹，存量 Compaction 改写最终击穿增量检查点周期**。`50,000 events/s`（`21.97 MiB/s` 原始流入，RocksDB 乘数 `1.155`）下，`24 h` 窗口状态 `2,141.30 GiB`（`2.09 TiB`），增量检查点仅 `19.11 GiB`（`11.95 s < 60 s`）、冷恢复 `14.87 min` [[5]](https://www.vldb.org/pvldb/vol10/p1718-carbone.pdf)。放任至 `7 d`（`168 h`）状态膨至 `14.64 TiB`，叠加每 `60 s` `0.8%` 存量 Compaction 改写后增量飙至 `121.90 GiB`（`76.18 s > 60 s`）、恢复 `104.09 min`；`30 d`（`720 h`）失控至 `62.73 TiB` 与 `322.43 s`。
- **背压下对齐屏障堵在队尾形成死锁，非对齐叠 Buffer Debloating 稳守 `12.6 s`**。`K=3`、`P=32`、全集群 `3.00 GiB` 缓冲、基础快照 `12.0 s` 与 `180 s` 超时下，Chandy-Lamport 对齐模式在 `20.0 MiB/s` 仅需 `12.24 s` [[6]](https://lamport.azurewebsites.net/pubs/chandy.pdf) [[7]](https://arxiv.org/abs/1506.08603)；排空跌至 `0.50` / `0.25 MiB/s` 时总耗时飙至 `204.00 s` / `396.00 s` 超时。FLIP-76 非对齐锁死 `16.25 s`（`+3.00 GiB` 在途），叠 FLIP-183 Buffer Debloating（目标 `1.0 s`）把在途压至 `0.05–0.02 GiB`、总耗时 `12.56–12.53 s` [[8]](https://flink.apache.org/2020/10/15/from-aligned-to-unaligned-checkpoints-part-1-checkpoints-alignment-and-backpressure/) [[9]](https://cwiki.apache.org/confluence/display/FLINK/FLIP-183%3A+Dynamic+buffer+size+adjustment)。
- **重尾乱序须用“温和水印 + Allowed Lateness + 侧流”三段治理**。`95%` 常规网络（中位 `0.8 s`/`p99 6 s`）+ `5%` 端侧重传（中位 `18 s`/`p99 180 s`）下，`delta = 2 s` 丢数 `18.713%`（`561,398 ev/min`），`5 s` 仍丢 `6.143%`；硬拉至 `300 s` 虽压至 `0.011%`，却把 `60 s` 窗口 `1.65 GiB` 基线状态放大 `6.00x` 至 `9.91 GiB` [[10]](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf) [[11]](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/) [[12]](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/)。拐点取 `30 s`（丢数 `1.516%`、状态 `1.50x` / `2.48 GiB`），叠 `300 s` `Allowed Lateness` 与 `Side Output` 补算实现 `0.000%` 未追回丢数。
- **引擎内精确一次不等于端到端不重不丢，优先主键幂等 Upsert 配不可变审计**。Flink `KafkaSink` 2PC 须满足 $`T_{\text{tx\_timeout}} > T_{\text{cp\_max}} + T_{\text{down}}`$ [[13]](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/)：`T_cp_max = 120 s`、每 `60 s` `3,000,000` 条记录下，`420 s` 切主重载（需 `> 540 s`）遇 `300 s` 超时即丢失 `3,000,000` 条，`1,200 s` 维护击穿默认 `900 s` 上限。遵循 Saltzer 端到端原则 [[14]](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.pdf)，异构库优先版本条件 Upsert，辅以 T+0/T+1 审计对账兜底业务 Bug。

本文衔接存储引擎 WAL（[DATA-01](./01-btree-lsm-wal.md)）、Compaction（[DATA-03](./03-compaction-gc-stall.md)）、Outbox/2PC（[DATA-09](./09-2pc-saga-outbox.md)）、缓存一致（[DATA-15](./15-cache-db-consistency.md)）、Kafka 内核（[DATA-16](./16-kafka-pulsar-log-stream.md)）、湖仓列存（[DATA-19](./19-lakehouse-training-data.md)）及无主复制（[DATA-23](./23-leaderless-quorum-consistency.md)），闭合 DDIA Ch.4/10–12 体系。

![派生数据体系靠唯一真源、状态隔离、检查点与幂等审计四层闭合](assets/24-derived-data-stream-consistency/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 真源、CDC 与 Kappa | 双写为何漂移？快照为何爆 WAL？Schema 怎么防毒丸？ | DBLog 水印、WAL 算术（Model 1）、Schema Registry、Kappa | `pg_replication_slots`、`max_slot_wal_keep_size` |
| 第 2 章 · 状态与检查点 | 双流 Join 为何 OOM？背压下检查点为何连续超时？ | RocksDB TTL（Model 2）、ABS 与 FLIP-76/183（Model 3） | `state.ttl`、`aligned-checkpoint-timeout`、`jeprof` |
| 第 3 章 · 事件时间与 Join | 窗口为何停产？Watermark 怎么权衡丢数与状态？ | `withIdleness`、重尾丢数（Model 4a）、三类流式 Join | `currentInputWatermark`、`Allowed Lateness`、侧流 |
| 第 4 章 · 端到端 EOS 与审计 | 开了 `EXACTLY_ONCE` 为何仍丢数？如何兜底口径 Bug？ | 2PC 超时边界（Model 4b）、幂等 Upsert、T+0/T+1 审计 | `transaction.timeout.ms`、`read_committed`、对账 |
| 第 5–6 章 · 案例与 Runbook | 遇槽位失控、大事务阻塞或背压超时前 `5` 分钟怎么止血？ | Netflix DBLog、Zalando FES、Flink 演进、推演（Model 5） | 12 步清单、四路定界树、`calc/24.py` |

## 第 1 章 · 记录系统、CDC 增量快照与 Kappa 单流架构

DDIA 第 10–12 章将数据架构划成两层：记录系统（System of Record）保存规范化唯一真源；派生数据（缓存、检索索引、物化视图、分析宽表）由真源经确定性函数变换生成，损坏或口径升级时可由日志无损重建 [[1]](https://dataintensive.net/) [[15]](https://martin.kleppmann.com/2015/03/04/turning-the-database-inside-out.html)。

### 1.1 系统真源与派生数据：双写竞态、事件溯源与日志压缩

应用层同步双写存在两类结构性缺陷（缓存竞态见 [DATA-15](./15-cache-db-consistency.md)）：并发写 `v1`/`v2` 在数据库与搜索索引按相反顺序落盘造成零报错永久分叉；库提交后进程崩溃留下持久空洞，而硬上 XA 会把派生库尾延迟耦合进核心 OLTP 路径（见 [DATA-09](./09-2pc-saga-outbox.md)）。

“把数据库由内向外翻转”将排号权收归单一有序日志 [[15]](https://martin.kleppmann.com/2015/03/04/turning-the-database-inside-out.html)：Log-based CDC 尾随 PostgreSQL 逻辑 WAL 或 MySQL Row-based Binlog，对存量 CRUD 零侵入且以提交序为权威序；事件溯源（Event Sourcing）+ CQRS 则把不可变领域意图（如 `OrderPlaced`）直接入日志，写模型与多个异步读模型彻底解耦。为支持新视图全量回溯又不撑爆磁盘，Kafka 日志压缩（`cleanup.policy=compact`）按 Key 仅保留主键最新状态，删除以 `Key + null` 墓碑保留 `delete.retention.ms`（默认 `24 h`），让单条主题同时充当可回溯全量快照与实时增量流 [[16]](https://kafka.apache.org/documentation/#compaction)。

### 1.2 基于日志的 CDC 与 DBLog 水印增量快照协议

PostgreSQL 逻辑解码经 `pgoutput` 插件与 `pg_replication_slots` 输出已提交行变更，由 `restart_lsn`（主库必留最老 WAL 起点）、`confirmed_flush_lsn`（下游已确认位点）与 `catalog_xmin`（钉住系统目录）维护进度 [[17]](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)。传统非交错全量快照（`initial` 模式）建槽后开启数小时 `REPEATABLE READ` 长事务扫表并暂停增量消费 [[18]](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)——同时引爆 `pg_wal` 暴涨、`xmin` 阻断 `Autovacuum`（见 [DATA-03](./03-compaction-gc-stall.md)）及中途重启从头重扫三场故障。

Netflix DBLog（arXiv:2010.12597）[[2]](https://arxiv.org/abs/2010.12597) 与 2021 年 Debezium 增量快照 [[3]](https://debezium.io/blog/2021/10/07/incremental-snapshots/) 借助源库信号表，把无锁主键分段 `SELECT` 与实时 WAL 交错合并在同一条有序日志中：

![DBLog 水印信号表把全量分段与增量日志交错合并，零锁表不漂移](assets/24-derived-data-stream-consistency/fig-02.svg)

对每个主键微切片（如 `chunk_k = 128 MiB`）执行三步闭环：

1. **阶段一 · 写低水印并无锁读切片**：向源库信号表写入 `low_watermark(chunk_k)` 落入主库 WAL，随后无锁短事务执行 `SELECT * WHERE pk IN chunk_k` 暂存内存缓冲。
2. **阶段二 · 写高水印并按“日志胜出”淘汰碰撞行**：切片读毕写入 `high_watermark(chunk_k)`。增量 WAL 尾随全程不停顿；消费到 `[low_wm, high_wm]` 间实时变更时直接转发下游，并删除内存缓冲中同主键旧快照行——窗口内实时事务必不早于快照读，碰撞由日志胜出。
3. **阶段三 · 发射残余快照并推进复制槽**：收到 `high_watermark` 后发射未碰撞快照行，记录断点并立即推进 `confirmed_flush_lsn` 释放 WAL。全程零表锁、支持崩溃断点续传与单表/指定主键在线 ad-hoc 重刷。

### 1.3 量化算术（Model 1）：PostgreSQL 复制槽 WAL 滞留与 `max_slot_wal_keep_size` 红线

设源表 $`S_{\text{table}} = 1.2\text{ TiB}`$（`1,228.8 GiB`）、快照读速 $`R_{\text{read}}`$、主库 WAL 写速 $`r_{\text{wal}}`$、WAL 盘 $`V_{\text{disk}} = 500\text{ GiB}`$、`max_slot_wal_keep_size` 护栏 $`V_{\text{guard}} = 350\text{ GiB}`$ [[4]](https://www.postgresql.org/docs/current/runtime-config-replication.html)。非交错快照读完前无法推进槽位；DBLog 切片（`128 MiB` 按 `80 MiB/s` 读 `1.60 s` 加水印归并 `0.40 s` 得 $`T_{\text{win}} = 2.00\text{ s}`$，叠 `0.50 s` 增量让道共 `9,831` 片、墙钟 `6.83 h`）把滞留与表体积彻底脱钩：

$$T_{\text{snap}} = \frac{S_{\text{table}}}{R_{\text{read}}}, \qquad V_{\text{wal}} = r_{\text{wal}} \cdot T_{\text{snap}}, \qquad r_{\text{crit}} = \frac{V_{\text{guard}}}{T_{\text{snap}}}, \qquad V_{\text{inc}} = r_{\text{wal}} \cdot T_{\text{win}}$$

```bash
$ python3 calc/24.py | sed -n '/MODEL 1:/,/MODEL 2:/p'
=== MODEL 1: CDC Snapshot PostgreSQL WAL Retention (1.2 TiB table, 500 GiB WAL disk, 350 GiB guard) ===
  单线程全量快照 (60 MiB/s)           | dur= 5.83 h | r_crit= 17.09 MiB/s | @80MiB/s=1638.40 GiB (disk_full@1.78h ) | @120MiB/s=2457.60 GiB | @200MiB/s=4096.00 GiB
  4 并发分段非交错 (200 MiB/s)        | dur= 1.75 h | r_crit= 56.97 MiB/s | @80MiB/s= 491.52 GiB (slot_invalidated) | @120MiB/s= 737.28 GiB | @200MiB/s=1228.80 GiB
  8 并发分段非交错 (320 MiB/s)        | dur= 1.09 h | r_crit= 91.15 MiB/s | @80MiB/s= 307.20 GiB (safe            ) | @120MiB/s= 460.80 GiB | @200MiB/s= 768.00 GiB
  16 并发分段非交错 (420 MiB/s)       | dur= 0.83 h | r_crit=119.63 MiB/s | @80MiB/s= 234.06 GiB (safe            ) | @120MiB/s= 351.09 GiB | @200MiB/s= 585.14 GiB
  DBLog Watermark Incremental  | chunk=128 MiB | win=2.00 s | chunks=9831 | wall=6.83 h | @80MiB/s=0.16 GiB (160 MiB) | @200MiB/s=0.39 GiB (400 MiB)
```

![非交错全量快照撑爆主库 WAL 盘，水印增量把滞留压至 0.16 GiB](assets/24-derived-data-stream-consistency/fig-03.svg)

单线程 `60 MiB/s`（`5.83 h`、`r_crit = 17.09 MiB/s`）在 `80 MiB/s` 下滞留 `1,638.40 GiB`、`1.78 h` 写满 `500 GiB` 触发 `PANIC`（`200 MiB/s` 达 `4,096.00 GiB`）；`4` 并发（`1.75 h`）在 `80 MiB/s` 滞留 `491.52 GiB` 越过 `350 GiB` 失活（`200 MiB/s` 为 `1,228.80 GiB`）；`8` 并发（`1.09 h`、`307.20 / 768.00 GiB`）与 `16` 并发（`0.83 h`、`234.06 / 585.14 GiB`）在高峰 `120–200 MiB/s` 仍越线；DBLog 水印增量仅滞留 `0.16 GiB`（`160 MiB`）与 `0.39 GiB`（`400 MiB`）。主库必设 `max_slot_wal_keep_size` 为 WAL 盘 `60%–70%`（宁可 `wal_status = 'lost'` 重刷也不拖垮主库），低活跃表须配 `heartbeat.interval.ms` + 心跳表或 `lsn.flush.mode`；满盘宕机严禁手删 `pg_wal`，须先在线扩容卷、启库删槽再 `CHECKPOINT`。

### 1.4 Schema 演化契约与序列化毒丸防线（Avro / Protobuf / Schema Registry）

DDIA 第 4 章强调压缩日志跨多代版本长期共存 [[1]](https://dataintensive.net/)，二进制编码须取代无约束 JSON [[19]](https://martin.kleppmann.com/2012/12/05/schema-evolution-in-avro-protocol-buffers-thrift.html)：Protobuf 凭字段 Tag 路由，严禁改 Tag、复用已删 Tag 或缩窄 `int64 -> int32`；Apache Avro 配合 Confluent Schema Registry Wire Format 在消息前缀嵌入 `5 B` 头部（`1 B` 版本魔数 + `4 B` Schema ID），消费时拉取 Writer's/Reader's Schema 按字段名动态对齐，契合跨代回放压缩主题。Confluent Schema Registry 须把兼容门禁前置到 CI [[20]](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)：常规流至少 `BACKWARD`（仅删列或加带默认值可选列），双版本滚动用 `FULL`，多年压缩主题用 `BACKWARD_TRANSITIVE` / `FULL_TRANSITIVE`。上游破坏性 DDL 统一走“扩充新列 -> 双写迁移 -> 下游切换后收缩旧列（Expand-and-Contract）”三步法，并在消费侧配死信队列（DLQ）旁路偶发毒丸记录，防止单条坏字节流卡死复制槽。

### 1.5 批流融合范式抉择：Lambda 双链、Kappa 单流压缩与湖仓一体分层

![Kappa 借日志压缩实现单一代码回溯，规避 Lambda 双链漂移](assets/24-derived-data-stream-consistency/fig-04.svg)

1. **Lambda 双链路架构**：批处理层与速度层并行计算、查询层拼接；Jay Kreps（2014）指出两套引擎与代码在边界窗口、去重与空值语义上必然漂移且双倍运维 [[21]](https://www.oreilly.com/radar/questioning-the-lambda-architecture/)。
2. **Kappa 单流重放架构**：仅维护一套流代码，锚定不可变压缩日志；口径升级时起新作业 `v2` 并行追平写入 `view_v2`，影子核对后原子切流并回收旧表。
3. **湖仓一体流批统一（Flink + Iceberg / Paimon）**：PB 级数年冷历史重算借 Apache Iceberg [[22]](https://iceberg.apache.org/docs/latest/) 或 Paimon 列存直读承接，追平临界点无缝衔接实时流，免去把 PB 数据倒灌 Kafka（湖仓治理见 [DATA-19](./19-lakehouse-training-data.md)）。

## 第 2 章 · 有状态流处理、RocksDB 状态算术与 Chandy-Lamport 分布式检查点

去重、滑动窗口与双流 Join 依靠算子本地共置状态叠加对象存储异步快照兼顾吞吐与容错 [[5]](https://www.vldb.org/pvldb/vol10/p1718-carbone.pdf)，也将 LSM 膨胀、堆外 OOM 与背压检查点超时引入流计算层。

### 2.1 状态后端与 RocksDB 双流 Join 膨胀、堆外 OOM 与冷恢复算术（Model 2）

Apache Flink 提供堆内 `HashMapStateBackend`（纳秒访问，数 GiB 以上受 Full GC 掣肘且无增量快照）与本地盘 `EmbeddedRocksDBStateBackend`（支撑数 TiB 状态与基于不可变 SSTable 的增量检查点）[[23]](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/state_backends/)。生产两类高频雷区：一是 Flink SQL Regular Join 漏配 `table.exec.state.ttl` 与 `cleanupInRocksdbCompactFilter` 导致两侧全量历史无限滚雪球；二是 RocksDB Block Cache、Write Buffer 与 glibc `malloc` 碎片引发堆外 RSS 越过容器 `memory.limit` 被 OOMKill [[24]](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/memory/mem_trouble/)。基线须开启 `state.backend.rocksdb.memory.managed: true`、换 `jemalloc` + `jeprof` 剖析、挂本地 NVMe SSD 并在对齐检查点场景开本地恢复（Flink 1.x `state.backend.local-recovery` / Flink 2.x `execution.state-recovery.from-local: true`；非对齐检查点当前不支持本地恢复）。

以 `50,000 events/s` 订单-支付双流 Join 为例（订单 `30,000/s * 512 B` + 支付 `20,000/s * 384 B`，原始 `21.97 MiB/s`；RocksDB 空间放大 `1.65 * 0.70` 压缩 = 净乘数 `1.155`；`60 s` CP、`64` Slots 上传 `1.60 GiB/s`、冷恢复下载 `2.40 GiB/s`；每 `60 s` 增量含新写 `WA=2.2 * 0.70` 得 `1.98 GiB` 与 `0.8%` 存量 Compaction 改写）：

$$S_{\text{state}}(H) = r_{\text{raw}} \cdot 3600 H \cdot 1.155, \qquad \Delta_{\text{inc}}(H) = 1.98 + 0.008 \cdot S_{\text{state}}(H), \qquad T_{\text{inc}} = \frac{\Delta_{\text{inc}}}{1.60}$$

```bash
$ python3 calc/24.py | sed -n '/MODEL 2:/,/MODEL 3:/p'
=== MODEL 2: Flink RocksDB Stream-Stream Join State & Checkpoint (50k ev/s, 21.97 MiB/s raw, mult=1.155) ===
  Base new-ingest delta per 60 s CP (WA=2.2, comp=0.70): 1.98 GiB
  15 min (0.25 h)      | state=   22.31 GiB ( 0.02 TiB) | full_cp=    13.9 s | inc_delta=  2.16 GiB ( 1.35 s, OK         ) | cold_rec=  0.15 min
  1 h                  | state=   89.22 GiB ( 0.09 TiB) | full_cp=    55.8 s | inc_delta=  2.70 GiB ( 1.69 s, OK         ) | cold_rec=  0.62 min
  6 h                  | state=  535.33 GiB ( 0.52 TiB) | full_cp=   334.6 s | inc_delta=  6.27 GiB ( 3.92 s, OK         ) | cold_rec=  3.72 min
  24 h (推荐上限)          | state= 2141.30 GiB ( 2.09 TiB) | full_cp=  1338.3 s | inc_delta= 19.11 GiB (11.95 s, OK         ) | cold_rec= 14.87 min
  7 d (168 h)          | state=14989.13 GiB (14.64 TiB) | full_cp=  9368.2 s | inc_delta=121.90 GiB (76.18 s, EXCEEDS_60s) | cold_rec=104.09 min
  30 d (720 h 无 TTL)   | state=64239.12 GiB (62.73 TiB) | full_cp= 40149.5 s | inc_delta=515.90 GiB (322.43 s, EXCEEDS_60s) | cold_rec=446.11 min
```

![双流 Join 窗口拉长至 7 天，RocksDB 增量检查点越过 60 s 红线](assets/24-derived-data-stream-consistency/fig-05.svg)

“开了增量检查点就无惧状态膨胀”是典型误区：`15 min`（`22.31 GiB`、`13.9 s` 全量、`2.16 GiB`/`1.35 s` 增量、恢复 `0.15 min`）、`1 h`（`89.22 GiB`、`55.8 s`、`2.70 GiB`/`1.69 s`、`0.62 min`）与 `6 h`（`535.33 GiB`、`334.6 s`、`6.27 GiB`/`3.92 s`、`3.72 min`）开销轻盈；`24 h` 上限状态 `2,141 GiB`（`2.09 TiB`、`1,338.3 s` 全量），增量仅 `19.11 GiB`（`11.95 s`）、恢复 `14.87 min`；拉至 `7 d`（`168 h`）状态 `14.64 TiB`（`9,368.2 s` 全量），仅 `0.8%` 存量 Compaction 改写就把增量推至 `121.90 GiB`（`76.18 s > 60 s`）、恢复 `104.09 min`；`30 d`（`720 h`）泄漏更达 `62.73 TiB`（`40,149.5 s`）、增量 `515.90 GiB`（`322.43 s`）与冷恢复 `446.11 min`。热双流 Join TTL 须锁在 `<= 24 h`。

### 2.2 Chandy-Lamport 分布式快照、ABS 异步屏障对齐与背压死锁机理

Chandy & Lamport（1985）在 FIFO 通道注入 Marker 录制节点状态与未收齐 Marker 通道的在途消息，得到全局一致切面 [[6]](https://lamport.azurewebsites.net/pubs/chandy.pdf)。Flink 以 ABS 异步屏障快照落地 [[7]](https://arxiv.org/abs/1506.08603)：Source 记消费位点并播 `Barrier(n)`；对齐模式（Aligned）下多输入算子收到快通道 `Input-1` 的 `Barrier(n)` 后暂缓处理其新数据，专等慢通道 `Input-2` 排空积压并送达 `Barrier(n)` 后建本地硬链接、转发屏障并异步上传 SSTable 回传 `ACK`。

![背压下对齐屏障被堵在缓冲队尾，非对齐检查点超车破死锁](assets/24-derived-data-stream-consistency/fig-06.svg)

其阿喀琉斯之踵在于屏障与业务数据共排 FIFO 网络缓冲 [[8]](https://flink.apache.org/2020/10/15/from-aligned-to-unaligned-checkpoints-part-1-checkpoints-alignment-and-backpressure/)：慢 Sink 或热 Key 触发背压将 `Input-2` 的 `32 MiB` 缓冲填至 `100%` 时，`Barrier(n)` 被堵在队尾缓慢移动，快通道暂停消费进一步放大上游背压，对齐越过 `180 s` 超时失败；叠加重启回退旧检查点追赶积压，即陷“背压 -> 超时 -> 重启 -> 更重背压”死锁。

### 2.3 FLIP-76 非对齐检查点与 Buffer Debloating 量化权衡（Model 3）

Flink `1.11` / `1.12` 借 FLIP-76 引入非对齐检查点：算子首次收到 `Barrier(n+1)` 立刻令其跃至缓冲队头转发，并把被越过的在途网络缓冲记录一并异步持久化，彻底解耦检查点速度与数据流速 [[8]](https://flink.apache.org/2020/10/15/from-aligned-to-unaligned-checkpoints-part-1-checkpoints-alignment-and-backpressure/)。为消除数 GiB 在途快照冲击，Flink `1.14` 经 FLIP-183 引入 Buffer Debloating [[9]](https://cwiki.apache.org/confluence/display/FLINK/FLIP-183%3A+Dynamic+buffer+size+adjustment)，按实测排空速率 $`\mu`$ 动态将通道缓冲收紧至目标 `1.0 s` 排空量（全集群上限 `0.30 GiB`）。

设 `K = 3`、`P = 32`、单通道 `B_sub = 32 MiB`（全集群 `3.00 GiB`）、基础上传 `T_state = 12.0 s`、超时 `180 s`、在途上传 `0.80 GiB/s` + `0.50 s` 收尾、恢复回放 `256 MiB/s`：

$$T_{\text{aligned}} = \frac{K \cdot B_{\text{sub}} \cdot \text{fill}}{\mu} + T_{\text{state}}, \qquad T_{\text{unaligned}} = T_{\text{state}} + 0.50 + \frac{V_{\text{inflight}}}{0.80}$$

```bash
$ python3 calc/24.py | sed -n '/MODEL 3:/,/MODEL 4a:/p'
=== MODEL 3: Aligned vs Unaligned Checkpoint Under Backpressure (K=3 stages, P=32, 3.00 GiB buf cap, timeout=180 s) ===
  健康稳态 (100%)        | mu=20.00 MiB/s | fill=   5% | aligned= 12.24 s (align=  0.24 s, OK     ) | unaligned=12.69 s (+0.15 GiB, rec+ 0.6 s) | debloat=12.69 s (+0.15 GiB)
  轻度抖动 (50%)         | mu=10.00 MiB/s | fill=  25% | aligned= 14.40 s (align=  2.40 s, OK     ) | unaligned=13.44 s (+0.75 GiB, rec+ 3.0 s) | debloat=12.88 s (+0.30 GiB)
  中度背压 (20%)         | mu= 4.00 MiB/s | fill=  80% | aligned= 31.20 s (align= 19.20 s, OK     ) | unaligned=15.50 s (+2.40 GiB, rec+ 9.6 s) | debloat=12.88 s (+0.30 GiB)
  重度倾斜 (5%)          | mu= 1.00 MiB/s | fill= 100% | aligned=108.00 s (align= 96.00 s, OK     ) | unaligned=16.25 s (+3.00 GiB, rec+12.0 s) | debloat=12.62 s (+0.09 GiB)
  极度背压 (2.5%)        | mu= 0.50 MiB/s | fill= 100% | aligned=204.00 s (align=192.00 s, TIMEOUT) | unaligned=16.25 s (+3.00 GiB, rec+12.0 s) | debloat=12.56 s (+0.05 GiB)
  Sink 濒停 (1.25%)    | mu= 0.25 MiB/s | fill= 100% | aligned=396.00 s (align=384.00 s, TIMEOUT) | unaligned=16.25 s (+3.00 GiB, rec+12.0 s) | debloat=12.53 s (+0.02 GiB)
```

![背压降速令对齐检查点超时，非对齐配去膨胀稳守 12.6 s](assets/24-derived-data-stream-consistency/fig-07.svg)

稳态 `20.0 MiB/s` 与轻抖 `10.0 MiB/s` 下对齐仅 `12.24 s` / `14.40 s`（中压 `4.0 MiB/s` 达 `31.20 s`、倾斜 `1.0 MiB/s` 达 `108.00 s`）；跌至 `0.50` / `0.25 MiB/s` 时对齐飙至 `204.00 s` / `396.00 s` 超时，纯非对齐锁定 `16.25 s`（`+3.00 GiB`、恢复 `+12.0 s`），叠去膨胀后在途仅 `+0.09 / +0.05 / +0.02 GiB`、耗时稳守 `12.62 / 12.56 / 12.53 s`（约 `12.6 s`）。线上推荐三联：`unaligned.enabled: true`、`aligned-checkpoint-timeout: 15 s` 与 `buffer-debloat.enabled: true`（目标 `1.0 s`），注意 `max-concurrent-checkpoints = 1` 且改拓扑升级前走 `STOP WITH SAVEPOINT`。

## 第 3 章 · 事件时间、Watermark 迟到数据与三类流式 Join 语义

### 3.1 事件时间、Watermark 推进机制与空闲分区卡死陷阱

Dataflow Model（PVLDB 2015）确立事件时间基石 [[10]](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf)：计费、订单与物化视图须按载荷内嵌 Event Time 切窗，确保重放与追赶确定可复现。Watermark $`W(t)`$ 是随流广播的单调水位（固定界 $`W = \max(\text{event\_time}) - \delta`$），触发结束时间 $`\le t`$ 的窗口计算并清状态 [[11]](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/)。

多输入算子按木桶法则取 $`W_{\text{op}} = \min_i W_i`$：只要上游有 `1` 个低频 Kafka 分区无新消息，其水印停滞便冻结下游全部窗口，造成“吞吐正常但零产出、RocksDB 狂涨”。必须在 Source 启用 `WatermarkStrategy.withIdleness(Duration.ofSeconds(30))` 摘除静默分区，且阈值不小于 `10 s` 以防短暂 GC 误摘慢分区导致正常数据被错判迟到丢弃。

### 3.2 量化算术（Model 4a）：重尾乱序下的 Watermark 延迟、丢数率与窗口状态乘数

设 `50,000 events/s`（`512 B/条`，RocksDB 乘数 `1.155`）按 `60 s` 滚动窗口聚合（基线状态 `1.65 GiB`），乱序呈 `95%` 常规网络（中位 `0.8 s`/`p99 6 s`）+ `5%` 端侧重传（中位 `18 s`/`p99 180 s`）混合对数正态分布：

$$p_{\text{late}}(\delta) = 0.95 \cdot P(X_1 > \delta) + 0.05 \cdot P(X_2 > \delta), \qquad m_{\text{state}}(\delta) = \frac{W_{\text{win}} + \delta}{W_{\text{win}}}$$

```bash
$ python3 calc/24.py | sed -n '/MODEL 4a:/,/MODEL 4b:/p'
=== MODEL 4a: Heavy-Tailed Out-of-Orderness Watermark Trade-off (95% med=0.8s/p99=6s + 5% med=18s/p99=180s) ===
  Base 60 s tumbling window RocksDB state: 1.65 GiB
  delta=    2 s | late_drop=18.713% (   561398 ev/min) | state_mult=1.03x | open_state= 1.71 GiB
  delta=    5 s | late_drop= 6.143% (   184289 ev/min) | state_mult=1.08x | open_state= 1.79 GiB
  delta=   10 s | late_drop= 3.787% (   113604 ev/min) | state_mult=1.17x | open_state= 1.93 GiB
  delta=   30 s | late_drop= 1.516% (    45475 ev/min) | state_mult=1.50x | open_state= 2.48 GiB
  delta=   60 s | late_drop= 0.560% (    16788 ev/min) | state_mult=2.00x | open_state= 3.30 GiB
  delta=  180 s | late_drop= 0.050% (     1500 ev/min) | state_mult=4.00x | open_state= 6.61 GiB
  delta=  300 s | late_drop= 0.011% (      336 ev/min) | state_mult=6.00x | open_state= 9.91 GiB
```

![重尾乱序下 Watermark 过紧丢数 18.7%，过长令状态翻 6 倍](assets/24-derived-data-stream-consistency/fig-08.svg)

`delta = 2 s` 虽仅 `1.03x` 状态（`1.71 GiB`）却丢 `18.713%`（约 `18.7%`，`561,398 ev/min`），`5 s`/`10 s` 仍丢 `6.143%`/`3.787%`；拉至 `60 / 180 / 300 s` 虽压到 `0.560% / 0.050% / 0.011%`，却把开放状态推至 `2.00x`（`3.30 GiB`）、`4.00x`（`6.61 GiB`）与 `6.00x`（`9.91 GiB`）并拖慢出数 `5` 分钟。标准解法是三段协同 [[12]](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/)：主水印取拐点 `30 s`（`1.50x` / `2.48 GiB`、丢 `1.516%`）；叠 `300 s` `Allowed Lateness` 仅留轻量累加器发增量修正（降至 `0.011%` / `336 ev/min`）；超窗冷数据经 `sideOutputLateData` 进侧流与湖仓小时补算，实现 `0.000%` 未追回丢数。

### 3.3 三类流式 Join 的状态边界与正确性陷阱

对照 DDIA 第 11 章与 Flink SQL 算子 [[1]](https://dataintensive.net/) [[25]](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/joins/)：

| Join 类型 | 典型场景 | 状态形态 | 运维与正确性红线 |
|---|---|---|---|
| 流-流 Interval Join | 订单关联 `30 min` 内支付 | 两侧仅留 `[t - a, t + b]` 区间 | 水印精确淘汰过期状态，杜绝无界 Regular Join 泄漏或处理时间 TTL 误删匹配 |
| 流-表 Temporal Join | 订单按成交时刻汇率折算 | CDC 维表按 `(pk, version_time)` 存版本 | `FOR SYSTEM_TIME AS OF o.event_time`，历史全量重放确定可复现 |
| 流-表 Lookup Join | 在线按最新标签打标 | 外部维库 + 小 LRU 缓存 | 重放历史会以“今日维表”错配“昨日事件”，须控并发防打垮维库 |
| 表-表物化视图 Join | 两张 CDC 表实时宽表化 | 两侧保存全量主键最新状态 | 输出 `+I / -U / +U / -D` Changelog，下游 Sink 须支持主键覆写与墓碑删 |

## 第 4 章 · 端到端精确一次（EOS）的真相、2PC 边界与不可变审计对账

网络必有重传、节点必有崩溃，工程上的精确一次本质是有效一次（Effectively-Once）——重试重放后留存在状态与外部视图的业务效果等价于仅生效一次 [[1]](https://dataintensive.net/) [[26]](https://kafka.apache.org/documentation/#semantics)。

### 4.1 引擎内精确一次 vs 端到端精确一次：Saltzer 端到端原则

Saltzer、Reed 与 Clark（1984）的端到端原则指出底层局部可靠无法替代端到端正确性 [[14]](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.pdf)。Kafka Offset 配 ABS 检查点仅保证引擎内状态精确一次；一旦在检查点提交前发出不可撤回外部副作用（短信、第三方扣款、非幂等增量更新），故障重放就会重复执行。实现端到端精确一次唯有两条路径：2PC 事务 Sink 或确定性主键幂等 Upsert [[27]](https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/)。

### 4.2 两阶段提交（2PC）事务 Sink、Kafka `read_committed` 与超时丢数边界（Model 4b）

Kafka KIP-98 事务（`transactional.id` + Epoch 栅栏 + `isolation.level = read_committed`）[[26]](https://kafka.apache.org/documentation/#semantics) 与 Flink `KafkaSink`（`DeliveryGuarantee.EXACTLY_ONCE`）将提交绑定检查点 [[13]](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/) [[27]](https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/)：遇 `Barrier(n)` 预提交并持久化事务句柄，检查点落盘后在 `notifyCheckpointComplete(n)` 发 `CommitTransaction`。

四处线上陷阱：下游 `read_committed` 可见延迟被迫等于检查点周期且未决事务卡住 Last Stable Offset（LSO）；Flink 默认 `transaction.timeout.ms = 1 h` 高于 Kafka 默认 `transaction.max.timeout.ms = 15 min`（`900 s`）引发 `InvalidTxnTimeoutException`；跨作业复用 `transactionalIdPrefix` 触发 Epoch Fencing 互踢；最致命的是预提交后、正式提交前宕机，一旦检查点与恢复重载耗时之和越过 `transaction.timeout.ms`，Broker 单方面中止事务而 Flink 恢复后误认已落盘，整批数据静默蒸发（社区正以 KIP-939 推动原生外部 2PC 消除 Broker 超时中止缺陷 [[28]](https://cwiki.apache.org/confluence/display/KAFKA/KIP-939%3A+Support+Participation+in+2PC)）：

$$T_{\text{tx\_timeout}} > T_{\text{cp\_max}} + T_{\text{down}}$$

设 $`T_{\text{cp\_max}} = 120\text{ s}`$、每 `60 s` `3,000,000` 条记录，复算 `calc/24.py` Model 4b：

```bash
$ python3 calc/24.py | sed -n '/MODEL 4b:/,/MODEL 5:/p'
=== MODEL 4b: 2PC KafkaSink transaction.timeout.ms vs Failover Downtime (T_cp_max=120 s, 3,000,000 rec/CP) ===
  Pod 秒级重启                       | down=    45 s | need>   165 s | tx_timeout=   300 s | SAFE
  JobManager 切主 + 2 TiB 重载       | down=   420 s | need>   540 s | tx_timeout=   300 s | DATA_LOSS(3,000,000)
  JobManager 切主 + 2 TiB 重载       | down=   420 s | need>   540 s | tx_timeout=   900 s | SAFE
  Broker 滚动重启 + 人工介入             | down=  1200 s | need>  1320 s | tx_timeout=   900 s | DATA_LOSS(3,000,000)
  Broker 滚动重启 + 人工介入             | down=  1200 s | need>  1320 s | tx_timeout=  1800 s | SAFE
```

激进 `300 s` 扛住 `45 s` 重启（需 `> 165 s`），却在 `420 s` 切主与 `2 TiB` 重载（需 `> 540 s`）下丢失 `3,000,000` 条；`900 s` 默认上限仍扛不住 `1,200 s` Broker 维护加人工介入（需 `> 1,320 s`），须同步将 Broker 上限与作业超时抬至 `1,800 s`。

### 4.3 确定性幂等 Upsert、Fencing Token 与 T+0/T+1 不可变审计闭环

面向异构派生库（Redis、Elasticsearch、ClickHouse、MySQL），优先“至少一次 + 确定性主键版本幂等 Upsert”：以业务主键或 `(topic, partition, offset)` 哈希为键，携带源库单调 LSN/版本条件覆写（`ON CONFLICT DO UPDATE ... WHERE EXCLUDED.ver > tbl.ver`、ES `version_type=external`、ClickHouse `ReplacingMergeTree(ver)`），配 Fencing Token（[DATA-07](./07-clock-lease-fencing.md)）防僵尸任务晚到写，毫秒可见且无 LSO 卡顿。同时按 DDIA 第 12 章 [[1]](https://dataintensive.net/) 建双层审计兜底代码口径 Bug：T+0 按 `5 min` 窗口核对行数与金额校验和，T+1 以真源备库/湖仓快照对派生表全量主键哈希对账，差异由 DBLog 信号表定向无锁回补（跨区对账见 [DATA-13](./13-multi-region-data-reconcile.md)）。

## 第 5 章 · 三起公开案例与一组示意推演

### 5.1 【厂商公告】Netflix DBLog 无锁水印 CDC 框架与 Debezium 增量快照落地（2020–2021）

2020 年 10 月 23 日，Netflix 工程师 Andreas Andreakis 与 Ioannis Papapanagiotou 发表 DBLog 论文（arXiv:2010.12597）[[2]](https://arxiv.org/abs/2010.12597)，公开已在 Netflix 数十个微服务（MySQL/PostgreSQL）投产的无锁水印 CDC 框架：在切片前后向源库写入低/高水印，将主键分块 `SELECT` 与实时事务日志交错合并，窗口内以日志淘汰碰撞快照行，支持断点续传及全表/单表/指定主键按需补数。2021 年 10 月 7 日，Debezium 正式以信号表将该算法合入开源增量快照主线 [[3]](https://debezium.io/blog/2021/10/07/incremental-snapshots/)。

### 5.2 【公开事故】Zalando Fabric Event Streams 大事务阻塞解码与低活跃库 WAL 失控（2023–2026）

2025 年 12 月 19 日与 2026 年 12 月 2 日，Zalando 高级首席工程师 Conor Gallagher 披露其 Kubernetes 声明式流平台 Fabric Event Streams（嵌入式 Debezium 跨约 `80` 个 Kubernetes 集群、约 `1,100` 个连接器 Pod，生产约 `600` 个，日均超 `10` 亿事件、峰值每秒数十万事件）将进度钉在 PostgreSQL 复制槽后的三类生产故障 [[29]](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html) [[30]](https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html)：单笔事务重排 `300 GB` 膨胀表，因逻辑解码按提交序串行阻塞后续交易，令约 `28,000` 名客户订单确认延迟 `2.5` 小时；2023 年 6 月 5 日事件总线 Nakadi 中断 `3` 小时 `20` 分钟（写入成功率跌三分之二、超 `100` 个 Pod 进 `CrashLoopBackOff`），复制槽保住零丢数，但另一条未开批量发布的流在写峰下掉队写满 WAL 盘被迫紧急切主；低活跃库即便配心跳仍因 `CHECKPOINT`/`VACUUM`/`pg_switch_wal()` 令 WAL 失控，Zalando 在 `pgjdbc 42.7.2` + Debezium `2.7.4` 以 KeepAlive 推进位点稳跑近两年零丢数，并向上游贡献 `DBZ-9641` / `PR #6881`（`lsn.flush.mode = connector_and_driver`）。

### 5.3 【厂商公告】Apache Flink 背压检查点超时与 `KafkaSink` 2PC 超时边界演进（2018–2024）

2020 年 10 月 15 日，Arvid Heise 与 Stephan Ewen 在 Flink 官方博客指出对齐检查点在背压下受阻超时 [[8]](https://flink.apache.org/2020/10/15/from-aligned-to-unaligned-checkpoints-part-1-checkpoints-alignment-and-backpressure/)，促成 Flink `1.11` / `1.12` FLIP-76 非对齐检查点与 `1.14` FLIP-183 Buffer Debloating [[9]](https://cwiki.apache.org/confluence/display/FLINK/FLIP-183%3A+Dynamic+buffer+size+adjustment)。2PC 侧，2018 年 2 月 28 日官方发布基于 Kafka `0.11+` 事务的 Flink `1.4.0`（2017 年 12 月）端到端精确一次架构 [[27]](https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/)；随后 Flink `KafkaSinkBuilder` 默认 `1` 小时超时与 Kafka `15` 分钟上限冲突，以及 `KafkaSink` 文档警示的超时中止丢数边界，催生 Kafka KIP-939 原生外部 2PC 协议 [[28]](https://cwiki.apache.org/confluence/display/KAFKA/KIP-939%3A+Support+Participation+in+2PC)。

### 5.4 【示意】50,000 events/s 订单-支付双流 Join 与派生视图流水线治理推演（Model 5）

设 `50,000 events/s` 订单-支付派生视图流水线（`1.2 TiB` 源表、`500 GiB` WAL 盘、写 `80 MiB/s`；Flink `64` Slots/`P=32`、RocksDB、`60 s` CP、`180 s` 超时；`5%` 端侧重传重尾），治理前叠加单线程阻塞快照、`7` 天无 TTL Join、纯对齐检查点、`5 s` 过紧水印与 `300 s` 2PC 超时。按 `calc/24.py` Model 5 实跑对照：

| 治理维度 | 治理前（高危组合） | 治理后（工程基线） | 量化改善（`calc/24.py`） |
|---|---|---|---|
| CDC 快照 WAL 滞留（`@80 MiB/s`） | `1,638.40 GiB`（`1.78 h` 爆 `500 GiB` 盘） | `0.16 GiB`（DBLog `128 MiB`/`2.00 s` + `350 GiB` 护栏） | 压降 `10,486x`（Model 1） |
| Join RocksDB 状态 / 增量 CP / 恢复 | `14.64 TiB`（`7 d`），增量 `76.18 s`，恢复 `104.1 min` | `2.09 TiB`（`24 h` TTL），增量 `11.95 s`，恢复 `14.9 min` | 状态降 `85.7%`，恢复快 `7.0x`（Model 2） |
| 重度背压检查点（`0.50 MiB/s`） | `204.00 s`（`> 180 s` 超时死循环） | `12.56 s`（非对齐 + Debloat，`+0.05 GiB`） | 耗时降 `93.8%` 破死锁（Model 3） |
| 重尾乱序迟到丢数率 | `6.143%`（`184,289 ev/min`，`delta = 5 s`） | `30 s` 水印（`1.516%`）+ `300 s` AL（`0.011%`）+ 侧流 | 未追回丢数 `0.000%`（Model 4a） |
| `420 s` 切主重载 2PC 丢数 | `3,000,000` 条记录丢失（`300 s < 540 s`） | `0` 丢失（主键版本幂等 Upsert / `>= 900 s`） | 封堵静默丢数缺口（Model 4b） |

## 第 6 章 · Runbook：CDC 复制槽、RocksDB 检查点、Watermark 与派生视图一致性排障 12 步清单

遇 WAL 盘告警、检查点超时、TaskManager OOM、窗口停产或视图漂移时，按四路定界树分流并逐项执行 12 步清单：

![CDC 滞留、检查点超时、Watermark 卡死与视图漂移四路定界树](assets/24-derived-data-stream-consistency/fig-09.svg)

- [ ] **1. 核查 PostgreSQL 复制槽滞留与 `max_slot_wal_keep_size`**：跑 `psql -c "SELECT slot_name, active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal FROM pg_replication_slots ORDER BY pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) DESC;"` 与 `SHOW max_slot_wal_keep_size;`。判据：`active = t`、`wal_status = 'reserved'`、`wal < 50 GiB`，护栏非 `-1`（如 `350 GB`）。动作：孤儿槽立即 `pg_drop_replication_slot()` 并 `CHECKPOINT`；满盘严禁手删 `pg_wal`，先在线扩容卷再删槽。
- [ ] **2. 排查低活跃库槽位停滞与巨型事务阻塞**：跑 `psql -c "SELECT pid, now()-xact_start AS dur, left(query,80) FROM pg_stat_activity WHERE state<>'idle' ORDER BY dur DESC LIMIT 10;"` 及查连接器 `heartbeat.interval.ms` 与 `lsn.flush.mode`。判据：零超 `10 min` 整表重排/大 DML；低活跃库已开心跳写表或 `connector_and_driver`。动作：分批重排大表并补齐心跳配置。
- [ ] **3. 拦截破坏性 Schema 变更与反序列化毒丸**：跑 `curl -s http://<sr>:8081/config/<topic>-value` 及 `kafka-get-offsets.sh --bootstrap-server <brokers> --topic <dlq>`。判据：压缩主题兼容 `>= BACKWARD_TRANSITIVE`，DLQ 增量 `== 0`。动作：毒丸先旁路 DLQ 保槽位推进，DDL 走 Expand-and-Contract 回滚或双字段发版。
- [ ] **4. 审计全量快照模式与 DBLog 信号表进度**：跑 `curl -s http://<connect>:8083/connectors/<name>/config | jq '{snap:.["snapshot.mode"], sig:.["signal.data.collection"]}'` 与 `psql -c "SELECT * FROM debezium_signal ORDER BY id DESC LIMIT 10;"`。判据：`> 100 GiB` 表禁用阻塞单线程快照，须走水印增量（`128 MiB` 片、`<= 5 s` 窗）。动作：中止卡死阻塞快照，切信号表主键分片无锁重刷。
- [ ] **5. 核对 RocksDB 状态体积、TTL 与增量 CP 耗时**：跑 `curl -s http://<jm>:8081/jobs/<jid>/checkpoints | jq '.latest.completed | {id, duration, state_size}'` 及查 `execution.checkpointing.incremental`（Flink 1.x 旧键 `state.backend.incremental`）/ `ttl`。判据：大状态配 RocksDB + 增量 CP + 显式 TTL/Interval Join，`duration < 0.5 * checkpoint_interval`（`< 30 s`）。动作：无收敛时审无界 Regular Join 并限期加 TTL。
- [ ] **6. 定位 RocksDB 堆外内存泄漏与本地盘 I/O**：跑 `kubectl exec <tm> -- sh -c "cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.max && iostat -xz 1 3"` 与 `jeprof --show_bytes --pdf /usr/bin/java /tmp/jeprof.*.heap`。判据：RSS `< 85%` 限额，挂本地 NVMe 且 `%util < 75%`、写延 `< 5 ms`。动作：glibc 碎片时切 `jemalloc`、开 `rocksdb.memory.managed: true`。
- [ ] **7. 拆解 Alignment vs Async 耗时定界背压算子**：跑 `curl -s http://<jm>:8081/jobs/<jid>/checkpoints/details/<cpid> | jq '.tasks'` 及 PromQL `flink_taskmanager_job_task_backPressuredTimeMsPerSecond` 与 `flink_taskmanager_job_task_busyTimeMsPerSecond`。判据：稳态对齐 `< 2 s`，无持续 `> 5 min` 红区背压（`> 500 ms/s`）。动作：`alignment` 占 `> 70%` 锁定下游首个 `busy > 800` 瓶颈算子治慢 Sink 或热 Key；`async` 慢查对象存储限流。
- [ ] **8. 启用自适应非对齐检查点与 Buffer Debloating**：跑 `curl -s http://<jm>:8081/jobs/<jid>/checkpoints/config`。判据：高背压作业配 `unaligned.enabled: true`、`aligned-checkpoint-timeout: 15 s`、`buffer-debloat.enabled: true`（`1 s`）且 `max_concurrent_checkpoints == 1`。动作：对齐连续超时立刻滚动开启该三联止血，再根治慢 Sink。
- [ ] **9. 排查 Watermark 停滞与 Kafka 空闲分区冻结**：跑 PromQL `min by (operator_name) (flink_taskmanager_job_task_operator_currentInputWatermark)` 与子任务水位极差。判据：水位随壁钟推进，跨子任务差 `< 60 s`，零分区卡 `Long.MIN_VALUE`。动作：Source 补配 `WatermarkStrategy.withIdleness(Duration.ofSeconds(30))` 并查分区倾斜。
- [ ] **10. 量化迟到丢数率并校验 Allowed Lateness 与侧流**：跑 PromQL `sum(rate(flink_taskmanager_job_task_operator_numLateRecordsDropped[5m])) / sum(rate(flink_taskmanager_job_task_operator_numRecordsIn[5m]))` 与 `kafka-consumer-groups.sh --describe --group <late-backfill>`。判据：裸丢 `== 0%`，进侧流比例 `< 0.05%` 且小时级清零。动作：按乱序分位把主水印调至 `30 s` 拐点，补齐 `Allowed Lateness` 与侧流。
- [ ] **11. 审计 `KafkaSink` 2PC 超时、LSO 与幂等契约**：跑 `kafka-configs.sh --entity-type brokers --describe --all | grep transaction.max.timeout.ms` 与 `kafka-transactions.sh --list`。判据：`transaction.timeout.ms > T_cp_max + T_down`（`>= 900 s` 且 `<=` Broker 上限），前缀全局唯一，零长悬 `ONGOING` 卡 LSO。动作：长恢复链路迁主键版本幂等 Upsert；僵尸事务旋转前缀或 `--abort`。
- [ ] **12. 执行 T+0/T+1 不可变对账与无锁定向回补**：核对 T+0 窗口校验和与 T+1 全量哈希报告（`SELECT count(*), sum(amount_cents) FROM sor_orders WHERE updated_at BETWEEN $t1 AND $t2` 对比派生表）。判据：行数差 `== 0%`、金额差 `== 0`。动作：先锁根因（丢数/TTL/口径 Bug），再借 DBLog 信号表按差异主键无锁补数，或走 Kappa 新作业并行重放切换。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：深入 RocksDB LSM 放大与长事务阻断 `Autovacuum` 机理。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md) 与 [DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏](./15-cache-db-consistency.md)：对照双写竞态、Outbox 与 CDC 异步缓存失效。
- 📎 [DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md) 与 [DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md)：延伸 Kafka 分区内核与 Iceberg 湖仓冷回溯底座。
- 📎 [DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md)、[DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md) 与 [DATA-23｜共识与协调｜无主复制、仲裁幻觉与一致性谱系：Dynamo/Cassandra 读写修复、版本向量、线性一致与因果序](./23-leaderless-quorum-consistency.md)：速查全书 Runbook 与 DDIA 一致性谱系。

## 参考文献

[1] Martin Kleppmann. Designing Data-Intensive Applications (O'Reilly Media, 2017) [https://dataintensive.net/](https://dataintensive.net/)

[2] Andreas Andreakis & Ioannis Papapanagiotou. DBLog: A Watermark Based Change-Data-Capture Framework (arXiv:2010.12597, 2020-10-23) [https://arxiv.org/abs/2010.12597](https://arxiv.org/abs/2010.12597)

[3] Debezium Project. Incremental Snapshots in Debezium (Debezium Blog, 2021-10-07) [https://debezium.io/blog/2021/10/07/incremental-snapshots/](https://debezium.io/blog/2021/10/07/incremental-snapshots/)

[4] PostgreSQL Global Development Group. Replication Configuration: max_slot_wal_keep_size (PostgreSQL Docs) [https://www.postgresql.org/docs/current/runtime-config-replication.html](https://www.postgresql.org/docs/current/runtime-config-replication.html)

[5] Paris Carbone et al. State Management in Apache Flink (PVLDB, Vol. 10, No. 12, 2017) [https://www.vldb.org/pvldb/vol10/p1718-carbone.pdf](https://www.vldb.org/pvldb/vol10/p1718-carbone.pdf)

[6] K. Mani Chandy & Leslie Lamport. Distributed Snapshots: Determining Global States of Distributed Systems (ACM TOCS, Vol. 3, No. 1, 1985) [https://lamport.azurewebsites.net/pubs/chandy.pdf](https://lamport.azurewebsites.net/pubs/chandy.pdf)

[7] Paris Carbone et al. Lightweight Asynchronous Snapshots for Distributed Dataflows (arXiv:1506.08603, 2015) [https://arxiv.org/abs/1506.08603](https://arxiv.org/abs/1506.08603)

[8] Arvid Heise & Stephan Ewen. From Aligned to Unaligned Checkpoints - Part 1 (Apache Flink Blog, 2020-10-15) [https://flink.apache.org/2020/10/15/from-aligned-to-unaligned-checkpoints-part-1-checkpoints-alignment-and-backpressure/](https://flink.apache.org/2020/10/15/from-aligned-to-unaligned-checkpoints-part-1-checkpoints-alignment-and-backpressure/)

[9] Apache Flink Project. FLIP-183: Dynamic buffer size adjustment / Buffer Debloating (Apache Flink Wiki) [https://cwiki.apache.org/confluence/display/FLINK/FLIP-183%3A+Dynamic+buffer+size+adjustment](https://cwiki.apache.org/confluence/display/FLINK/FLIP-183%3A+Dynamic+buffer+size+adjustment)

[10] Tyler Akidau et al. The Dataflow Model (PVLDB, Vol. 8, No. 12, 2015) [https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf)

[11] Apache Flink Project. Generating Watermarks and Dealing with Idle Sources (Apache Flink Docs) [https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/)

[12] Apache Flink Project. Windows: Allowed Lateness and Late Data Side Outputs (Apache Flink Docs) [https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/)

[13] Apache Flink Project. Apache Kafka Connector: KafkaSink and Fault Tolerance (Apache Flink Docs) [https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/)

[14] J. H. Saltzer, D. P. Reed & D. D. Clark. End-to-End Arguments in System Design (ACM TOCS, Vol. 2, No. 4, 1984) [https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.pdf](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoend.pdf)

[15] Martin Kleppmann. Turning the database inside-out with Apache Samza (2015-03-04) [https://martin.kleppmann.com/2015/03/04/turning-the-database-inside-out.html](https://martin.kleppmann.com/2015/03/04/turning-the-database-inside-out.html)

[16] Apache Kafka Project. Log Compaction (Apache Kafka Docs) [https://kafka.apache.org/documentation/#compaction](https://kafka.apache.org/documentation/#compaction)

[17] PostgreSQL Global Development Group. Logical Decoding Concepts (PostgreSQL Docs) [https://www.postgresql.org/docs/current/logicaldecoding-explanation.html](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)

[18] Debezium Project. Debezium Connector for PostgreSQL (Debezium Docs) [https://debezium.io/documentation/reference/stable/connectors/postgresql.html](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)

[19] Martin Kleppmann. Schema evolution in Avro, Protocol Buffers and Thrift (2012-12-05) [https://martin.kleppmann.com/2012/12/05/schema-evolution-in-avro-protocol-buffers-thrift.html](https://martin.kleppmann.com/2012/12/05/schema-evolution-in-avro-protocol-buffers-thrift.html)

[20] Confluent Documentation. Schema Evolution and Compatibility (Confluent Platform) [https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)

[21] Jay Kreps. Questioning the Lambda Architecture (O'Reilly Radar, 2014-07-02) [https://www.oreilly.com/radar/questioning-the-lambda-architecture/](https://www.oreilly.com/radar/questioning-the-lambda-architecture/)

[22] Apache Iceberg Project. Apache Iceberg Documentation [https://iceberg.apache.org/docs/latest/](https://iceberg.apache.org/docs/latest/)

[23] Apache Flink Project. State Backends: HashMapStateBackend and EmbeddedRocksDBStateBackend (Apache Flink Docs) [https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/state_backends/](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/state_backends/)

[24] Apache Flink Project. Troubleshooting OutOfMemoryError and RocksDB Native Memory (Apache Flink Docs) [https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/memory/mem_trouble/](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/memory/mem_trouble/)

[25] Apache Flink Project. Flink SQL Joins: Regular, Interval, and Temporal Joins (Apache Flink Docs) [https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/joins/](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/joins/)

[26] Apache Kafka Project. Message Delivery Semantics and Transactions (Apache Kafka Docs) [https://kafka.apache.org/documentation/#semantics](https://kafka.apache.org/documentation/#semantics)

[27] Piotr Nowojski & Mike Winters. An Overview of End-to-End Exactly-Once Processing in Apache Flink (Apache Flink Blog, 2018-02-28) [https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/](https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/)

[28] Apache Kafka Project. KIP-939: Support Participation in 2PC (Apache Kafka Wiki) [https://cwiki.apache.org/confluence/display/KAFKA/KIP-939%3A+Support+Participation+in+2PC](https://cwiki.apache.org/confluence/display/KAFKA/KIP-939%3A+Support+Participation+in+2PC)

[29] Conor Gallagher. Declarative Event Streaming on Kubernetes at a Billion Events a Day (Zalando Engineering Blog, 2026-12-02) [https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html)

[30] Conor Gallagher. Contributing to Debezium: Fixing Logical Replication at Scale (Zalando Engineering Blog, 2025-12-19) [https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html](https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html)

---

上一篇：[DATA-23｜共识与协调｜无主复制、仲裁幻觉与一致性谱系：Dynamo/Cassandra 读写修复、版本向量、线性一致与因果序](./23-leaderless-quorum-consistency.md) · [目录](./README.md) · 下一篇：[DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md)
