# DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层

> **一句话**：ClickHouse 与 Elasticsearch 能在百亿行日志与宽表上跑出亚秒级聚合与检索，靠的是放弃原地单行覆盖、将每次写入固化为不可变列式目录（Part）或倒排段（Segment）并交由后台持续归并——一旦上游照搬 OLTP 微批直写、按天切出上万碎分片或跨过 `31 GiB` JVM 指针压缩边界，合并写放大与常驻元数据会迅速耗尽磁盘带宽与堆内存，把集群推入拒写与掉线。
>
> 🎯 **这篇文档解决什么问题**：大规模日志、追踪与实时分析落地时最常见的四类存储故障是——每秒数百次百行微批直写突破 ClickHouse `parts_to_throw_insert` 水线（23.6 起默认 `3000`，此前 `300`）抛 `Code: 252 (Too many parts)` 拒写，或高频 `ALTER UPDATE` 触发全副本磁盘重写风暴；Elasticsearch 按天建碎索引攒出数万分片，耗尽 JVM 堆与 Master `ClusterState` 带宽；误配 `32 GiB` 堆触发指针压缩失效倒挂，叠加 `text fielddata` 或高基数 `GROUP BY` 占满内存；`90` 天以上历史数据滞留昂贵 NVMe，迁移时被 `forcemerge` 与磁盘 `85%`/`90%` 水位锁阻塞。本篇拆解两套引擎物理布局，给出分片合并算术、参数护栏与止血规程。
>
> 使用方式：第 1 章拆解列式颗粒裁剪与 Lucene 不可变段内存边界；第 2 章推演 ClickHouse `Too many parts`、Keeper 协调与 Mutation 止血；第 3 章用 `arith.py es_shards` 复算分片膨胀与 `31 GiB` 堆指针倒挂；第 4 章给出 `refresh_interval` 调优与四级冷热分层；第 5 章剖析查询内存隔离与工程案例复盘。线上排障请直翻第 6 章执行 12 步 Runbook。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **列式分析与倒排检索共享「不可变段 + 后台归并」骨架，但常驻内存索引决定了扩容边界**。ClickHouse `MergeTree` 按 `8192` 行切分颗粒（Granule），仅驻留稀疏主键 `primary.idx` [[1]](https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf)；Elasticsearch 底层 Lucene 维护前缀压缩词典（FST）、倒排表与列式 `DocValues` [[12]](https://lucene.apache.org/core/9_11_0/core/org/apache/lucene/codecs/lucene99/package-summary.html)，每多一个分片与段都增加常驻元数据。
- **ClickHouse 宜避免微批直写，单批攒够 `10,000–100,000` 行或开启 `async_insert = 1`** [[25]](https://clickhouse.com/docs/concepts/features/operations/insert/bulkinserts)。单分区活跃 Part 跨过 `parts_to_delay_insert`（23.6 起默认 `1000`，此前 `150`）注入最高 `1 s` 慢写节流，触碰 `parts_to_throw_insert`（23.6 起默认 `3000`，此前 `300`）直接抛 `Too many parts`（`Code: 252`）拒写 [[5]](https://clickhouse.com/docs/reference/settings/merge-tree-settings) [[6]](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts)。
- **Elasticsearch 单分片锚定 `10–50 GiB`（本文取 `30 GiB` 为目标），每节点非冻结分片默认不超过 `1000`；7.x 文档另有每 `GiB` 堆不超过 `20` 个分片的经验值**。`1800 GiB` 数据切成 `20,000` 个碎分片（`0.09 GiB`/片）若按每片 `4.0 MiB` 元数据估算（本文假设），就占去 `78.12 GiB` 堆；按 `30 GiB` 归并为 `60` 片后仅占 `0.23 GiB` [[14]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)。
- **ES 节点宜锁定 `-Xms` = `-Xmx`，且低于压缩指针阈值（官方：多数系统 `26 GB` 安全，部分系统可到 `30 GB`）**。跨过 `31 GiB` 后 32 位 Compressed OOPs 失效退回 `64` 位指针，按引用开销约 `18%` 估算，`32 GiB` 堆等效容量只有约 `26.2 GiB`（比 `31 GiB` 少约 `4.8 GiB`），估算要到约 `38 GiB` 才追平；Elastic 旧版指南的估计更保守，要 `40–50 GB` 堆 [[27]](https://www.elastic.co/guide/en/elasticsearch/guide/current/heap-sizing.html) [[15]](https://www.elastic.co/docs/reference/elasticsearch/jvm-settings)。
- **日志流可把 `refresh_interval` 放宽到 `30s` 提升写入速度，四级冷热分层把旧数据按时间下沉到更便宜的介质** [[17]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed) [[20]](https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management)。

本文主守全书四个数据维度的吞吐与放大（MergeTree 归并、Lucene Tiered 合并、`refresh_interval` 与 Mutation 写放大）和分片与恢复（分片膨胀收敛、ILM 冷热迁移、对象存储可搜索快照），联动持久与事务（攒批与 `translog` 刷盘 RPO，见 [DATA-01](./01-btree-lsm-wal.md)）及复制与共识（Keeper 块去重与 Master `ClusterState`，见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-08](./08-etcd-zk-controlplane.md)），承接消息流削峰（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）并铺垫对象存储与湖仓底座（见 [DATA-18](./18-object-storage-ec-cache.md)、[DATA-19](./19-lakehouse-training-data.md)）；采集管线见 [`SRE-Observability`](https://zyaochen.github.io/sre-observability/)。

![列式颗粒与倒排段各司其职，写合并与分片元数据是核心瓶颈](assets/17-olap-search-engines/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 列式与倒排分野 | 为何百亿行聚合选 ClickHouse、多词检索选 ES？ | `8192` 行颗粒裁剪 vs FST + `DocValues` | `system.parts_columns`、`_segments` |
| 第 2 章 · MergeTree 合并复制 | 为何微批报 `Code: 252`？`ALTER UPDATE` 为何打爆盘？ | `1000`/`3000` Parts 水线（23.6 前为 `150`/`300`）、Keeper 去重、Mutation | `system.parts`、`async_insert=1`、`KILL MUTATION` |
| 第 3 章 · ES 分片与堆红线 | 为何盘未满却频繁 GC 掉线、Master 超时？ | `arith.py es_shards`、`31 GiB` 指针压缩 | `_cat/shards`、ILM `30 GiB` Rollover、`_shrink` |
| 第 4 章 · 写调优与冷热分层 | 如何提升日志写入吞吐并压低历史数据成本？ | `refresh_interval=30s`、四级分层、可搜索快照 | `translog` 策略、`forcemerge`、`s3_cold` |
| 第 5–6 章 · 熔断、案例与 Runbook | 大查询防 OOM 与告警前 `5` 分钟止血怎么做？ | 外部聚合溢盘、父熔断器、12 步四路定界树 | `max_memory_usage`、`_nodes/stats/breaker` |

## 第 1 章 · 列式扫描与倒排检索的物理分野：稀疏颗粒裁剪、Lucene 不可变段与内存边界

日增数十 `TB` 的日志与分析宽表会让传统行存 B+Tree（见 [DATA-01](./01-btree-lsm-wal.md)）遇到两道瓶颈：查询仅读 `100` 列中的 `3–5` 列时，读整行 `16 KiB` 页的有效 I/O 只有约 `3%–5%`（按列数比例估算）；多列稠密二级索引还会带来大量随机页分裂。ClickHouse 论文的说法是：B 树、基数树、哈希表这类逐行索引在大数据量、高写入速率下空间与更新开销过高 [[1]](https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf)。ClickHouse 与 Elasticsearch 均以类 LSM（见 [DATA-03](./03-compaction-gc-stall.md)）的不可变段 + 后台归并化随机写为顺序写，但在内存索引与读取路径上明显分野。

### 1.1 为什么同一套存储底座撑不起百亿行聚合与毫秒级全文检索

如图 1 所示，两套引擎从接入到底层冷存形成四层对照：
1. **攒批接入层**：ClickHouse 靠 `10,000–100,000` 行/批客户端攒批或服务端 `async_insert = 1` 控频；ES 靠内存缓冲并在日志流将 Refresh 窗口调至 `30s`。
2. **内存索引层**：ClickHouse `primary.idx` 每 `8192` 行仅存 `1` 条目录；Lucene 将 FST 词典前缀常驻 JVM 堆（Lucene 9+ 部分迁至堆外映射，但每段元数据与字段映射仍占堆），`DocValues` 列存走 OS Page Cache。
3. **不可变段层**：`MergeTree Part` 超 `parts_to_throw_insert`（23.6 起默认 `3000`，此前 `300`）拒写，多副本靠 `Keeper` 块去重；`Lucene Segment` 靠 `Tiered` 合并回收删标，由 `Master` 同步全局 `ClusterState`。
4. **对象冷分层**：ClickHouse 用 `TTL` 将历史分区迁往 `S3` 零拷贝/对象冷盘；ES 用可搜索快照挂载 `Frozen` 层按需拉取字节范围缓存。

因此，扫描数亿行做分组聚合与分位数计算时，ClickHouse 凭按列分块压缩（默认 `LZ4`，可叠加 Delta、Gorilla 等专用编码）与 `SIMD` 向量化执行胜出 [[1]](https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf)；在百亿文档中按任意非固定字段、分词或错误栈毫秒级召回 Top-K 时，Lucene 倒排跳表可跳过 `99.99%` 无关文档而免于整块解压。

### 1.2 ClickHouse MergeTree 磁盘布局：`8192` 行颗粒、稀疏主键索引与跳数裁剪

`MergeTree` 按 `ORDER BY` 物理排序并默认作为主键，每隔 `index_granularity = 8192` 行（受 `10 MiB` 自适应约束）切出一个逻辑颗粒（Granule）作为裁剪与向量化读取的最小原子 [[2]](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree) [[3]](https://clickhouse.com/docs/guides/clickhouse/data-modelling/sparse-primary-indexes)。

![稀疏主键索引常驻内存，按 8192 行颗粒裁剪无关压缩块](assets/17-olap-search-engines/fig-02.svg)

如图 2 所示，超过 `10 MiB` 的 Wide 格式 Part（微小 Part 用单文件 Compact 格式省 `inode`）由三层文件协同裁剪：
1. **稀疏主键 `primary.idx`**：每 `8192` 行抽取 `1` 个主键值顺序常驻内存。对 $`N = 10^{11}`$（`1000` 亿）行、`8 B` 复合主键 `(tenant_id, event_time)`，索引体积仅为：

$$M_{\text{idx}} = \left\lceil \frac{10^{11}}{8192} \right\rceil \times 8\text{ B} = 12,207,032 \times 8\text{ B} \approx 93.13\text{ MiB}$$

相比稠密 B+Tree 叶子层（按 `16 B`、填充率 `0.7` 计约 `2.08 TiB`）省内存逾 `22,000` 倍 [[3]](https://clickhouse.com/docs/guides/clickhouse/data-modelling/sparse-primary-indexes)。
2. **列标记 `.mrk2` / `.mrk3` 与压缩列 `.bin`**：列数据 `.bin` 按 `64 KiB–1 MiB` 压缩块用 `LZ4` 或 `ZSTD` 分块压缩；`.mrk2`（Wide）或 `.mrk3`（Compact）为每个颗粒记录 `(块文件偏移, 解压内偏移)` 双坐标，使引擎经 `primary.idx` 二分命中颗粒号后直跳目标压缩块送入 `SIMD` 向量算子。
3. **跳数索引（Data Skipping Indexes）**：当过滤条件未命中排序键前缀时，可声明每 `K` 个颗粒汇总的 `minmax`、`set` 或 `bloom_filter` 跳数索引跳过无关块 [[4]](https://clickhouse.com/docs/concepts/features/performance/skip-indexes/skipping-indexes)。但若高基数 `trace_id` 均匀随机散布在每个颗粒块内，`bloom_filter` 将因每块皆命中而退化为额外读负担。线上通过 `system.parts_columns` 核验各列压缩比：

```sql
SELECT column, formatReadableSize(sum(data_compressed_bytes)) AS comp,
       formatReadableSize(sum(data_uncompressed_bytes)) AS uncomp,
       round(sum(data_uncompressed_bytes) / nullIf(sum(data_compressed_bytes), 0), 2) AS ratio
FROM system.parts_columns WHERE active AND database = 'otel' AND table = 'logs_v2'
GROUP BY column ORDER BY sum(data_compressed_bytes) DESC LIMIT 8;
```

稀疏索引的代价是不支持原地单行更新，每次 `INSERT` 必产独立 Part，全靠后台归并维持大颗粒连续布局。

### 1.3 Elasticsearch / Lucene 不可变段解剖：FST 词典、倒排表与 DocValues 列存双轨制

每个 Elasticsearch 分片都是独立的 Lucene 实例，单段（Segment）在磁盘上并行维护三套结构 [[12]](https://lucene.apache.org/core/9_11_0/core/org/apache/lucene/codecs/lucene99/package-summary.html)：
1. **倒排索引（`.tip` + `.tim` + `.doc`）**：词典 `.tim` 指向差值压缩的有序文档号倒排表 `.doc`（高频过滤缓存在 Roaring Bitmap）；前缀索引 `.tip` 用有限状态转换器（FST）定位 `.tim` 磁盘块偏移，多词交集用跳表对齐 `DocID`。
2. **列式正排 `DocValues`（`.dvd` + `.dvm`）**：为排序与聚合（Aggregations）在写段时同步生成按列压缩文件，绕开 JVM 堆，经 `mmap` 交由 OS Page Cache 缓存。
3. **行存 `_source`（`.fdt`）与多维数值树（BKD Tree `.kdd`）**：分别支撑 Top-K 原文取回与快速时间戳/数值区间过滤。

由于每个 Segment 都持有独立的 `.tip`、`.dvm`、删除位图 `.liv` 及段元数据对象，分片与碎段一旦膨胀至数十万级，仅句柄与常驻结构就会掏空 JVM 老年代。

---

## 第 2 章 · ClickHouse 写入合并拥塞与副本协调：`Too many parts`、Keeper 共识与重型 Mutation

官方文档把同步模式下大量小批次写入列为 `Too many parts` 报错的典型成因：上游沿用 OLTP 逐行或百行微批直写 `MergeTree` [[6]](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts) [[10]](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/)。

### 2.1 【示意】高频微批直写如何突破 `parts_to_delay_insert` 节流线与 `parts_to_throw_insert` 拒写墙（`Code: 252`）

每次 `INSERT` 会在每个命中分区落盘一个独立活跃目录 `<partition>_<min>_<max>_<level>`；后台合并池（`background_pool_size` 默认 `16`）周期性将同分区 `k` 个相邻小 Part 归并重写为 `1` 个大 Part。设单分区写入批频次为 $`\lambda_{\text{ins}}`$，分配合并线程数为 $`C_{\text{merge}}`$，单次耗时 $`T_{\text{merge}}`$ 合并 $`k`$ 个 Part，则净消减速率上限为：

$$R_{\text{drain}} = C_{\text{merge}} \cdot \frac{k - 1}{T_{\text{merge}}}$$

![高频微批写入击穿 Parts 拒写水线，触发慢写节流至拒绝](assets/17-olap-search-engines/fig-03.svg)

一旦 $`\lambda_{\text{ins}} > R_{\text{drain}}`$，活跃 Part 数线性发散。如图 3 所示，若上游每秒发起 `200` 次单批 `100` 行直写（仅 `20,000` 行/秒，却新产 `200 Parts/s`）：
1. **后台归并饱和（`WAF > 10x`）**：即便 `8` 线程每次 `0.4 s` 合 `8` 个 Part（$`R_{\text{drain}} = 140\text{ Parts/s}`$），每秒仍净积压 `60` 个碎 Part，多轮重写令写放大升至 `WAF > 10x`。
2. **跨过节流线（最高延迟 `1 s`）**：活跃 Part 达 `parts_to_delay_insert`（23.6 起默认 `1000`，此前 `150`）时注入指数级慢写休眠（最高延迟 `1 s`）[[5]](https://clickhouse.com/docs/reference/settings/merge-tree-settings)。
3. **触碰拒写墙（`Code: 252`）**：跨过 `parts_to_throw_insert`（23.6 起默认 `3000`，此前 `300`）直接抛出 `Too many parts (Code: 252)`；无退避重试随即引发上游队列级联阻塞。

排障红线：切勿在默认值之上继续盲目调大 `parts_to_throw_insert`（23.6 起默认已是 `3000`）：官方文档提示，阈值调得越高，`SELECT` 要处理的 Part 越多、性能越可能下降，合并出问题（例如磁盘不足）时也越晚才发现。定界 SQL 如下：

```sql
SELECT database, table, partition, count() AS active_parts, round(avg(rows), 0) AS avg_rows,
       formatReadableSize(sum(bytes_on_disk)) AS disk_size
FROM system.parts WHERE active GROUP BY 1, 2, 3 HAVING active_parts >= 80 ORDER BY active_parts DESC LIMIT 10;
```

治本手段有两条 [[6]](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts) [[25]](https://clickhouse.com/docs/concepts/features/operations/insert/bulkinserts)：一是在消费端攒够 `10,000–100,000` 行/批（每 `1–5 s` 一批，按天/月分区），稳态维持 `< 50 Parts`；二是开启服务端 `async_insert=1`（保持默认 `wait_for_async_insert = 1` 等刷盘后再返回以守住 `RPO = 0` 持久边界）。

### 2.2 `ReplicatedMergeTree` 块级幂等去重与 `ClickHouse Keeper` 协调瓶颈

生产高可用采用 `ReplicatedMergeTree` 配合无 GC 停顿的 C++ Raft 协调器 `ClickHouse Keeper` [[7]](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication) [[8]](https://clickhouse.com/docs/guides/oss/deployment-and-scaling/keeper)。列数据不进 Keeper；合并由 Keeper `log` 排定，默认各副本按同一决议在本地独立归并，网络上只传插入的原始数据（满足 `prefer_fetch_merged_part_*` 条件或开启 `always_fetch_merged_part` 时，副本也会直接拉取已合并的 Part）。

![ReplicatedMergeTree 靠 Keeper 排定日志，重型变更触发全副本重写](assets/17-olap-search-engines/fig-04.svg)

如图 4 阶段一所示：写入副本 `R1` 落盘临时 Part 并算块哈希，事务写入 Keeper `blocks/`（按 `replicated_deduplication_window` 保留最近一批块哈希：早期默认 `100`，23.11 起 `1000`，现行文档为 `10000`，另受 `replicated_deduplication_window_seconds` 限制；网络重试重复块直接幂等跳过）与 `log` 队列；Keeper 经 Watch 推送对等副本 `R2`，`R2` 通过内部 HTTP 拉取缺失 Part 并本地校验（强一致写可设 `insert_quorum = 2`）。若微批占满 Keeper Raft `fsync` 致会话超时，表会切入 `is_readonly = 1` 保护态。

### 2.3 为什么高频 `ALTER UPDATE` 会拉起全副本重写风暴：Mutation 止血与轻量删除演进

如图 4 阶段二所示，执行标准 `ALTER UPDATE` / `DELETE` 时，`R1` 向 Keeper 提交 `mutations/000001` 并广播至全体副本；哪怕 `50 GiB` 大 Part 仅 `1` 行命中，全体副本也必须解压重写受影响列文件，且连续提交 `50` 条变更会串行重写 `50` 遍，迅速占满磁盘带宽并饿死常规归并 [[9]](https://clickhouse.com/docs/reference/statements/alter/update)。线上应急先查 `system.mutations` 并终止异常队列：

```sql
SELECT database, table, mutation_id, command, parts_to_do, latest_fail_reason FROM system.mutations WHERE NOT is_done;
KILL MUTATION WHERE database = 'trade' AND table = 'orders' AND mutation_id = '000001';
```

替代方案按频次分级 [[9]](https://clickhouse.com/docs/reference/statements/alter/update)：高频状态流转改用 `ReplacingMergeTree` / `CollapsingMergeTree` 追加写新版本行；低频合规点删用 23.3+ 轻量删除 `DELETE FROM`（仅写 `_row_exists = 0` 掩码列）；过期清理统一走 `DROP PARTITION` 或分区级 `TTL` 直接 `unlink` 目录。

## 第 3 章 · Elasticsearch 分片膨胀与 JVM 堆边界：元数据算术、`31 GiB` 指针压缩倒挂与父熔断器

Elasticsearch 集群失稳的常见主因是碎分片膨胀（Oversharding） [[14]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)。按「每服务每天 `5` 主 × `1` 副 = `10` 分片」建索引，`200` 个服务留存 `10` 天即制造出 `20,000` 个分片——即便总数据不到 `2 TiB`，也会引发频繁 GC 停顿与 Master `ClusterState` 同步超时。

### 3.1 【示意】分片膨胀算术：`tools/arith.py es_shards` 复算 `20,000` 个碎分片的堆内存代价

每个活跃分片都是完整 Lucene 实例，需在 JVM 堆内常驻维护段目录、Field Mappings、FST 引用与句柄表（本文取均值 $`m_{\text{meta}} \approx 4.0\text{ MiB}`$/片作估算；官方文档只说每个索引、分片、段和字段都有堆开销，没有给出每片数值）[[14]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)。设总数据量为 $`D`$（`GiB`）、分片数为 $`S`$、数据节点总堆为 $`H`$（`GiB`）、目标单分片容量 $`G_{\text{target}} = 30\text{ GiB}`$（官方推荐 `10–50 GiB`），则均值大小、堆分片密度、元数据总堆开销与推荐分片数为：

$$\bar{g} = \frac{D}{S}, \quad \rho_{\text{heap}} = \frac{S}{H}, \quad M_{\text{meta}} = \frac{S \cdot m_{\text{meta}}}{1024}, \quad S_{\text{rec}} = \left\lceil \frac{D}{G_{\text{target}}} \right\rceil$$

用 `tools/arith.py es_shards` 复算 `1800 GiB` 数据在四档粒度下的堆占用：

```bash
$ python3 tools/arith.py es_shards 1800 20000 124 30 4
avg 0.09 GiB/shard, 161.3 shards/GiB-heap, metadata 78.12 GiB, recommended 60 shards
$ python3 tools/arith.py es_shards 1800 3600 64 30 4
avg 0.50 GiB/shard, 56.2 shards/GiB-heap, metadata 14.06 GiB, recommended 60 shards
$ python3 tools/arith.py es_shards 1800 300 64 30 4
avg 6.00 GiB/shard, 4.7 shards/GiB-heap, metadata 1.17 GiB, recommended 60 shards
$ python3 tools/arith.py es_shards 1800 60 64 30 4
avg 30.00 GiB/shard, 0.9 shards/GiB-heap, metadata 0.23 GiB, recommended 60 shards
```

![20000 个碎分片吃掉 78.12 GiB 堆内存，按 30 GiB 归并仅需 60 个](assets/17-olap-search-engines/fig-05.svg)

如图 5 所示：`20,000` 分片（平均 `0.09 GiB`/片）即便配 `124 GiB` 总堆，密度仍达 `161.3` 片/GiB 堆（是 7.x 文档「每 GiB 堆不超过 `20` 个分片」经验值的 `8` 倍 [[28]](https://www.elastic.co/guide/en/elasticsearch/reference/7.17/size-your-shards.html)），静态元数据独占 `78.12 GiB`；按天建索引的 `3,600` 分片（平均 `0.50 GiB`/片，`64 GiB` 堆）密度为 `56.2` 片/GiB 堆，占 `14.06 GiB`；收敛至 `300` 分片（`6.00 GiB`/片，占 `1.17 GiB`）乃至按 `30 GiB` 目标推算的 `60` 分片（平均 `30.00 GiB`/片，`0.9` 片/GiB 堆）后，元数据降至 `0.23 GiB`。治理上增量改走 Data Stream + ILM `30 GiB` `rollover` 并设置 `cluster.max_shards_per_node: 1000`，存量只读碎索引批量调用 `POST /<index>/_shrink/<target>` 硬链接缩片或低峰 `_reindex` 合并。

### 3.2 `31 GiB` JVM 堆上限准则：Compressed OOPs 指针压缩失效与 `32 GiB` 容量倒挂

在 `128 GiB` 物理机上把 ES `-Xmx` 从 `30 GiB` 调到 `32 GiB`，按下文约 `18%` 引用开销估算，可用对象空间反而缩水约 `3.8 GiB`（`30` → `26.2 GiB`） [[15]](https://www.elastic.co/docs/reference/elasticsearch/jvm-settings) [[16]](https://wiki.openjdk.org/display/HotSpot/CompressedOops)。OpenJDK 利用对象 `8 B`（$`2^3`$）对齐特性启用 32 位 Compressed OOPs，以 `4 B` 偏移左移 `3` 位寻址 $`2^{32} \times 8\text{ B} = 32\text{ GiB}`$ 空间（实际阈值因 JVM 与平台而异，Elastic 现行文档称多数系统 `26 GB` 安全、部分系统可到 `30 GB`）。

![JVM 堆跨过 31 GiB 指针压缩失效，可用对象空间在 32 GiB 处倒挂](assets/17-olap-search-engines/fig-06.svg)

跨过 `32 GiB` 后指针退回 `64` 位（`8 B`），引用密集型对象图空间折损约 `15%–18%`。如图 6 所示，`-Xmx` 在 `16 GiB`、`24 GiB`、`30 GiB`、`31 GiB` 时等效对象容量线性对应 `16.0`、`24.0`、`30.0`、`31.0 GiB`；跨入 `32 GiB` 降至 `26.2 GiB`（损失约 `4.8 GiB`），`36 GiB` 仅 `29.5 GiB`，直至 `38 GiB`（`31.1 GiB`）才追平 `31 GiB`，`48 GiB` 升至 `39.3 GiB`（以上均按 `18%` 引用开销线性估算，非实测；Elastic 旧版指南估计需 `40–50 GB` 才追平 [[27]](https://www.elastic.co/guide/en/elasticsearch/guide/current/heap-sizing.html)），且大堆更易引发 `GC STW > 10 s` 心跳脱网。因此应锁定 `-Xms` = `-Xmx` 且不超过压缩指针阈值（官方：多数系统 `26 GB`，部分系统可到 `30 GB`，以节点日志 `compressed ordinary object pointers [true]` 为准），将剩余 `>= 50%` 物理内存留给 OS Page Cache 加速 `DocValues` 并开启 `bootstrap.memory_lock: true`。

### 3.3 内存熔断防线：父熔断器（Parent Circuit Breaker）与 `text fielddata` 陷阱

Elasticsearch 通过父熔断器 `indices.breaker.total.limit`（默认真实堆 `95%`）拦截高危查询返回 `429 circuit_breaking_exception` [[18]](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/circuit-breaker-settings)。最常见的触发源是对分词 `text` 字段开启 `fielddata: true` 做聚合，迫使引擎在堆内反向构建全量词项矩阵迅速耗尽内存。凡聚合排序字段均应声明 `keyword` 走磁盘 `DocValues`，并用下述命令巡检跳闸计数：

```bash
curl -s 'http://localhost:9200/_nodes/stats/breaker?human' | \
  jq '.nodes | to_entries[] | {node: .value.name, parent: .value.breakers.parent, fielddata: .value.breakers.fielddata}'
```

---

## 第 4 章 · 高吞吐写入调优与四级冷热分层：`refresh_interval`、段合并收敛与对象存储卸载

日志与追踪流兼具持续高速写入与长留存需求：Uber 的 Spark 集群忙时一天可产生最多 `200 TB` 日志，用户要求把留存期从 `3` 天延长到至少一个月；ILM 则按 hot / warm / cold / frozen 阶段把旧索引挪到更便宜的硬件 [[11]](https://web.archive.org/web/20220930114340/https://www.uber.com/blog/reducing-logging-cost-by-two-orders-of-magnitude-using-clp/) [[20]](https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management)。

### 4.1 日志流写入调优：`refresh_interval` 放宽至 `30s` 与 `translog` 异步刷盘边界

默认 `refresh_interval = 1s` 每秒冻结内存缓冲生成微型段，迫使 `TieredMergePolicy` 持续归并碎段 [[13]](https://blog.mikemccandless.com/2011/02/visualizing-lucenes-segment-merges.html)。

![日志流将 refresh_interval 调至 30s，减少刷新与小段生成以提升写入速度](assets/17-olap-search-engines/fig-07.svg)

如图 7 所示，对容忍半分钟可见延迟的日志流调整四项策略，官方文档只说放宽刷新间隔（例如 `30s`）可能有助于提升写入速度，没有给出量化收益 [[17]](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed)：
1. **`refresh_interval` 调至 `30s`**：攒大单次内存缓冲直产大段，跳过底层碎段归并。
2. **`translog` 刷盘权衡**：默认 `request` 每次 Bulk 同步 `fsync`（`RPO = 0`）；上游有 Kafka 可重放时，改为 `async 5s`（容忍 `5s` RPO）换取顺序批量落盘。
3. **ILM Rollover 按量切分**：满 `30–50 GiB` 或 `7d` 才切新索引，单批 Bulk 控在 `5–15 MiB`。
4. **回填期零副本导入**：大批量导数先设副本为 `0`（省去 `1–2` 副本实时建索引开销），写完 `forcemerge` 后恢复为 `1` 整段文件流复制。

### 4.2 四级冷热分层架构：ILM / Storage Policy 按时间下沉历史数据

结合 ES ILM [[20]](https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management) 与 ClickHouse Storage Policy [[21]](https://clickhouse.com/docs/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse)，四级分层按时间把旧数据移到更便宜的介质，以查询延迟换硬件成本（两份文档都没有给出降本比例，下文各层窗口与 p99 为示意取值）：

![四级冷热分层按时间把历史数据下沉到更便宜的介质](assets/17-olap-search-engines/fig-08.svg)

如图 8 所示：Hot 热层（`0–3 天`，NVMe SSD，p99 `20–150 ms`）独占实时写并按 `30 GiB` 滚动切分；Warm 温层（`3–14 天`，高密 SSD，p99 `100–500 ms`）禁写迁出 Hot 节点后执行 `forcemerge(max_num_segments=1)` 回收删标压低 FST（避免对仍在写的 Hot 索引做 `forcemerge`）；Cold 冷层（`14–90 天`，HDD 或 S3 盘，p99 `0.5–3.0 s`）由 ClickHouse `TTL` 自动迁 `s3_cold`、ES 裁减冗余副本；Frozen 冰层（`90–365 天`，对象存储可搜索快照，p99 `2.0–15.0 s`）本地仅驻留元数据，查询时通过 HTTP Range 按需拉取缓存块。

### 4.3 冷热迁移暗礁：ClickHouse `22.8+` S3 元数据模式与 ES 磁盘三级水位锁

落地时须把住两处边界：第一，旧式零拷贝复制 `allow_remote_fs_zero_copy_replication` 官方标注为尚未达到生产可用，`22.8` 起默认关闭（`22.7` 及更早默认开启），多副本挂 S3 应优先采用原生 S3-backed MergeTree 独立元数据模式配合本地 `filesystem_cache` [[21]](https://clickhouse.com/docs/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse)：

```xml
<storage_configuration>
  <disks><s3_cold_raw><type>s3</type>
    <endpoint>https://s3.us-east-1.amazonaws.com/corp-logs-cold/ch-data/</endpoint>
  </s3_cold_raw>
  <s3_cold><type>cache</type><disk>s3_cold_raw</disk>
    <path>/var/lib/clickhouse/disks/s3_cold_cache/</path><max_size>10Gi</max_size>
  </s3_cold></disks>
  <policies><hot_to_s3>
    <volumes><hot><disk>default</disk></hot><cold><disk>s3_cold</disk></cold></volumes>
  </hot_to_s3></policies>
</storage_configuration>
```

第二，ES 磁盘分配三级水位线 [[19]](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings)：达 `85%`（Low）停分新片致 Warm 迁入停滞；达 `90%`（High）强制驱逐存量分片；达 `95%`（Flood Stage）打上 `read_only_allow_delete = true` 只读锁拒写。因 `forcemerge` 峰值需 `2` 倍源分片剩余空间，Warm 盘须常备 `25%` 净空。

---

## 第 5 章 · 查询内存隔离与工程案例复盘

### 5.1 ClickHouse 高基数 `GROUP BY` 内存膨胀与外部溢盘聚合护栏

无护栏的高基数 `GROUP BY trace_id` 在数十亿行上构建内存哈希表可占去数十 `GiB` 内存，招致 OS `OOM Killer` 终止整个 `clickhouse-server` 进程 [[22]](https://clickhouse.com/docs/concepts/features/configuration/settings/query-complexity)。生产 Profile 应设置双栅栏：单查询上限 `max_memory_usage = 10000000000`（`10 GB`，约 `9.31 GiB`，超限仅抛 `Code: 241` 终止单条慢 SQL），节点级总内存由服务端 `max_server_memory_usage` / `max_server_memory_usage_to_ram_ratio`（默认物理内存的 `0.9`）兜底，按用户可再设 `max_memory_usage_for_user`（旧设置 `max_memory_usage_for_all_queries` 已废弃），并开启外部溢盘聚合 `max_bytes_before_external_group_by = 5000000000`（`5 GB`，约 `4.66 GiB`）与 `max_bytes_before_external_sort = 5000000000`（`5 GB`，约 `4.66 GiB`），当单条查询哈希表或排序缓冲达到硬限一半时即自动分批溢出至本地临时盘做两阶段归并，以可控延迟换取进程存活 [[22]](https://clickhouse.com/docs/concepts/features/configuration/settings/query-complexity)。

线上排查长尾内存尖刺时，可直接从 `system.query_log` 提取过去 `1` 小时内存峰值最高或触发 `Code: 241` 的查询指纹，精准定位未做时间范围裁剪或对高基数字段做全量去重聚合的异常调用方：

```sql
SELECT normalized_query_hash, user, count() AS runs,
       formatReadableSize(max(memory_usage)) AS peak_mem,
       round(max(query_duration_ms) / 1000.0, 2) AS max_sec,
       any(substring(query, 1, 100)) AS sample_sql
FROM system.query_log
WHERE event_time >= now() - INTERVAL 1 HOUR
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
GROUP BY normalized_query_hash, user
ORDER BY max(memory_usage) DESC LIMIT 5;
```

同理，在 Elasticsearch 侧，除禁用 `text` 字段的 `fielddata` 外，还应保持 JVM 父熔断器（`indices.breaker.total.limit`，默认开启实时堆内存校验时为 `95%`，关闭时为 `70%`）与单请求聚合桶上限 `search.max_buckets`（默认 `65,536` [[29]](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/search-settings)）处于激活态 [[18]](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/circuit-breaker-settings)，在协调节点反序列化数十万个嵌套聚合桶耗尽老年代堆空间前提前返回 `CircuitBreakingException` 快败拦截。

### 5.2 【公开事故】公开工程案例复盘：Cloudflare、GitLab、Uber 与 Discord

- **Cloudflare `6M req/s` HTTP 分析流攒批入库治理** [[10]](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/)：面对每秒 `600` 万条边缘 HTTP 请求日志（峰值折合数十 `Gbps`），Cloudflare 前置 Kafka 流集群承接脉冲（见 [DATA-16](./16-kafka-pulsar-log-stream.md)），每个 Kafka 分区配一个 Go 消费者（共 `106` 个），只解析出 `100+` 个字段、不再做聚合，写入 `36` 节点、三副本的 ClickHouse 非聚合请求表，再由物化视图（`ReplicatedAggregatingMergeTree`、`SummingMergeTree`）生成聚合；整个集群平均写入约 `1,100` 万行/秒（所有管线合计）。
- **GitLab.com 全局代码搜索集群扩容、OOM 治理与路由剪枝** [[23]](https://handbook.gitlab.com/handbook/engineering/ai/search/es-rollout-timeline/)：2020-01-24，GitLab.com 给首批两家客户开启高级搜索时，Elasticsearch 节点在初始索引期间内存耗尽崩溃，高级搜索服务整体下线；01-30 在 Elastic 支持协助下查明根因：排队待写入的较大 Bulk 请求叠加偏小的堆。工程团队随后落地四项改造：引入基于 Redis ZSET 的幂等去重攒批缓冲器控制单批 Bulk 流量；调优 `index_options` 并改用前缀检索替代 SHA 字段 N-gram 分词，将主索引磁盘与词典体积直接压缩 `44.4%`；2020-03-12 在 GitLab.com 打开路由（Routing）功能，查询延迟改善 `5–6` 倍；04-07 起用索引别名做重建索引，实现零停机重建索引 [[23]](https://handbook.gitlab.com/handbook/engineering/ai/search/es-rollout-timeline/)。
- **Uber 与 Discord 的日志与万亿消息存储分层重构** [[11]](https://web.archive.org/web/20220930114340/https://www.uber.com/blog/reducing-logging-cost-by-two-orders-of-magnitude-using-clp/) [[24]](https://discord.com/blog/how-discord-stores-trillions-of-messages)：Uber 在 PB 级日志架构演进中将结构化 JSON 微服务日志从运维与硬件开销高昂的 Elasticsearch 迁入 ClickHouse，而针对日增最高 `200 TB`（`30` 天原日志达 `5.38 PB`）的无模式 Spark 非结构化日志，则在 Log4j 侧内嵌 CLP（Compressed Log Processor）拆离静态日志模板与动态变量，作业结束后由 YARN 日志聚合上传 HDFS，取得 `169:1` 压缩比（压至 `31.4 TB`）且支持免全量解压检索 [[11]](https://web.archive.org/web/20220930114340/https://www.uber.com/blog/reducing-logging-cost-by-two-orders-of-magnitude-using-clp/)；Discord 的消息主存储于 2022 年从 Cassandra 迁到 ScyllaDB [[24]](https://discord.com/blog/how-discord-stores-trillions-of-messages)；全文检索另建在 Elasticsearch 上：消息经队列由 worker 批量写入，按应用层路由分散到一组较小的 ES 集群，且只给有人搜索过的服务器建索引 [[26]](https://discord.com/blog/how-discord-indexes-billions-of-messages)。

![列式与检索故障按写入拒收、分片内存、查询熔断、冷热迁移四路收敛](assets/17-olap-search-engines/fig-09.svg)

如图 9 所示，线上异常均可沿写入拒收滞后、分片膨胀断连、慢查询占满内存、冷热迁移停滞四路快速定界。

---

## 第 6 章 · Runbook：列式分析与检索存储 12 步排障清单

- [ ] **1. 核查 ClickHouse 活跃 Part 防 `Code: 252`**：查 `SELECT database, table, partition, count() AS parts, round(avg(rows)) FROM system.parts WHERE active GROUP BY 1,2,3 ORDER BY parts DESC LIMIT 10;`。阈值：`Active Parts < 50`（默认 `>= 1000` 节流、`>= 3000` 拒写，23.6 前为 `150`/`300`；以 `system.merge_tree_settings` 实际值为准）。动作：禁盲调上限；改 `10,000+` 行/批攒批或开 `async_insert = 1, wait_for_async_insert = 1`。
- [ ] **2. 斩断重型 Mutation 磁盘风暴**：查 `SELECT database, table, mutation_id, parts_to_do FROM system.mutations WHERE NOT is_done;`。阈值：积压 `< 3` 条。动作：执行 `KILL MUTATION` 止血，业务改 `ReplacingMergeTree` 或 23.3+ 轻量 `DELETE FROM`。
- [ ] **3. 解除 `ReplicatedMergeTree` 只读与 Keeper 滞后**：查 `system.replicas` 中 `is_readonly` 与 `absolute_delay`。阈值：`is_readonly = 0`，延迟 `< 60 s`。动作：排查 Keeper Raft `fsync < 10 ms`，损坏副本跑 `SYSTEM RESTORE REPLICA`。
- [ ] **4. 收敛 ES 分片膨胀密度**：查 `GET /_cat/shards?v&s=store:asc` 并跑 `arith.py es_shards`。阈值：单分片 `10–50 GiB`（本文目标 `30 GiB`），每节点非冻结分片 `< 1000`（默认上限），可参考 7.x 经验值每 `GiB` 堆 `< 20` 分片。动作：增量配 ILM `30 GiB` `rollover`，存量碎索引执行 `Shrink`（`_shrink`）缩片。
- [ ] **5. 锁死 ES `31 GiB` 堆与指针压缩**：查 `GET /_nodes/jvm?filter_path=**.using_compressed_ordinary_object_pointers`。阈值：`-Xms`=`-Xmx` 且低于压缩指针阈值（官方：多数系统 `26 GB` 安全，部分系统可到 `30 GB`），返回 `"true"`，GC STW `< 10 s`。动作：回调误配 `32–37 GiB` 节点，留 `>= 50%` 内存给 OS Page Cache。
- [ ] **6. 解除 ES 父熔断器与 `text fielddata`**：查 `GET /_nodes/stats/breaker?human`。阈值：父熔断 `< 85%`，`fielddata < 10%`。动作：`POST /_cache/clear?fielddata=true` 应急，禁用 `text fielddata` 改 `keyword`。
- [ ] **7. 拦截 ClickHouse 慢查询 OOM**：查 `system.processes` 按 `memory_usage` 排序。阈值：单查询受限于 `max_memory_usage=10 GB`（约 `9.31 GiB`）。动作：`KILL QUERY` 杀失控 SQL，配置 `max_bytes_before_external_group_by = 5G` 溢盘。
- [ ] **8. 放宽日志流 `refresh_interval`**：查 `GET /<index>/_settings` 与 `_nodes/stats/indices/merges`。阈值：日志流 `refresh_interval >= 30s`。动作：动态调至 `30s`，大批量回填期设副本为 `0` 写完恢复 `1`。
- [ ] **9. 疏通 ES 磁盘 `85%`/`90%`/`95%` 水位锁**：查 `GET /_cat/allocation?v&s=disk.percent:desc`。阈值：节点盘占用 `< 85%`（Warm 预留 `25%` 净空）。动作：清理孤儿快照或扩容，降回 `90%` 以下后解除 `read_only_allow_delete`。
- [ ] **10. 恢复卡死的 ILM 冷热迁移**：查 `GET /<index>/_ilm/explain`。阈值：无 `ERROR` 滞留超 `30 min`。动作：确保先迁至 Warm 节点再跑 `forcemerge(max_num_segments=1)` 并限速 `max_bytes_per_sec`。
- [ ] **11. 巡检 ClickHouse `TTL` 冷迁与 S3 模式**：查 `system.disks` 与 `system.moves`。阈值：Hot NVMe 剩余 `> 20%`，`22.8+` 默认关闭旧 zero-copy（确认未被手动打开）。动作：核验 `s3_cold` 桶权限与 `filesystem_cache` 命中率。
- [ ] **12. 阻断动态字段爆炸**：查 `GET /<index>/_mapping` 字段数。阈值：单索引字段 `<= 1000`。动作：禁动态 UUID Key，改用 ES `flattened` 或 ClickHouse `Map(String, String)`。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：深入对照 LSM-Tree Leveled/Tiered 写放大模型与 MergeTree / Lucene 不可变段归并的同源物理定律。
- 📎 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：理解 ClickHouse Keeper / ZooKeeper 会话超时、Watch 广播风暴与 Raft 快照落盘调优。
- 📎 [DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md)：上游日志与事件流如何利用页缓存削峰，为 ClickHouse 与 Elasticsearch 提供稳定的批量攒批供给。
- 📎 [DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md) 与 [DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md)：继续下探 Cold/Frozen 层背后的对象存储前缀限流规律，以及开放湖仓列式格式（Parquet / Iceberg）的小文件治理。

## 参考文献

[1] Robert Schulze, Tom Schreiber, Ilya Yatsishin, Ryadh Dahimene, Alexey Milovidov. ClickHouse - Lightning Fast Analytics for Everyone (PVLDB, Vol. 17, No. 12, 2024) [https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf](https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf)

[2] ClickHouse Documentation. MergeTree (2025) [https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree)

[3] ClickHouse Documentation. Understanding ClickHouse Sparse Primary Indexes (2025) [https://clickhouse.com/docs/guides/clickhouse/data-modelling/sparse-primary-indexes](https://clickhouse.com/docs/guides/clickhouse/data-modelling/sparse-primary-indexes)

[4] ClickHouse Documentation. Understanding Data Skipping Indexes (2025) [https://clickhouse.com/docs/concepts/features/performance/skip-indexes/skipping-indexes](https://clickhouse.com/docs/concepts/features/performance/skip-indexes/skipping-indexes)

[5] ClickHouse Documentation. MergeTree Settings (2025) [https://clickhouse.com/docs/reference/settings/merge-tree-settings](https://clickhouse.com/docs/reference/settings/merge-tree-settings)

[6] ClickHouse Documentation. Asynchronous Inserts (2025) [https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts)

[7] ClickHouse Documentation. Data Replication (2025) [https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication)

[8] ClickHouse Documentation. ClickHouse Keeper (2025) [https://clickhouse.com/docs/guides/oss/deployment-and-scaling/keeper](https://clickhouse.com/docs/guides/oss/deployment-and-scaling/keeper)

[9] ClickHouse Documentation. ALTER TABLE ... UPDATE Statements (2025) [https://clickhouse.com/docs/reference/statements/alter/update](https://clickhouse.com/docs/reference/statements/alter/update)

[10] Alex Bocharov. HTTP Analytics for 6M Requests per Second Using ClickHouse (Cloudflare Blog, 2018) [https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/)

[11] Jack (Yu) Luo, Devesh Agrawal. Reducing Logging Cost by Two Orders of Magnitude Using CLP (Uber Blog, 2022) [https://web.archive.org/web/20220930114340/https://www.uber.com/blog/reducing-logging-cost-by-two-orders-of-magnitude-using-clp/](https://web.archive.org/web/20220930114340/https://www.uber.com/blog/reducing-logging-cost-by-two-orders-of-magnitude-using-clp/)

[12] Apache Lucene Documentation. Package `org.apache.lucene.codecs.lucene99` (v9.11, 2024) [https://lucene.apache.org/core/9_11_0/core/org/apache/lucene/codecs/lucene99/package-summary.html](https://lucene.apache.org/core/9_11_0/core/org/apache/lucene/codecs/lucene99/package-summary.html)

[13] Michael McCandless. Visualizing Lucene's Segment Merges (2011) [https://blog.mikemccandless.com/2011/02/visualizing-lucenes-segment-merges.html](https://blog.mikemccandless.com/2011/02/visualizing-lucenes-segment-merges.html)

[14] Elastic Documentation. Size Your Shards (2024) [https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards)

[15] Elastic Documentation. Advanced JVM Settings (2024) [https://www.elastic.co/docs/reference/elasticsearch/jvm-settings](https://www.elastic.co/docs/reference/elasticsearch/jvm-settings)

[16] OpenJDK HotSpot Wiki. CompressedOops (2023) [https://wiki.openjdk.org/display/HotSpot/CompressedOops](https://wiki.openjdk.org/display/HotSpot/CompressedOops)

[17] Elastic Documentation. Tune for Indexing Speed (2024) [https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed)

[18] Elastic Documentation. Circuit Breaker Settings (2024) [https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/circuit-breaker-settings](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/circuit-breaker-settings)

[19] Elastic Documentation. Cluster-Level Shard Allocation and Routing Settings (2024) [https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings)

[20] Elastic Documentation. Index Lifecycle Management (2024) [https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management](https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management)

[21] ClickHouse Documentation. Integrating S3 with ClickHouse (2025) [https://clickhouse.com/docs/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse](https://clickhouse.com/docs/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse)

[22] ClickHouse Documentation. Restrictions on Query Complexity (2025) [https://clickhouse.com/docs/concepts/features/configuration/settings/query-complexity](https://clickhouse.com/docs/concepts/features/configuration/settings/query-complexity)

[23] GitLab Search Team. Advanced Global Search Rollout on GitLab.com (GitLab Handbook, 2020) [https://handbook.gitlab.com/handbook/engineering/ai/search/es-rollout-timeline/](https://handbook.gitlab.com/handbook/engineering/ai/search/es-rollout-timeline/)

[24] Bo Ingram. How Discord Stores Trillions of Messages (Discord Blog, 2023) [https://discord.com/blog/how-discord-stores-trillions-of-messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)

[25] ClickHouse Documentation. Bulk Inserts (2025) [https://clickhouse.com/docs/concepts/features/operations/insert/bulkinserts](https://clickhouse.com/docs/concepts/features/operations/insert/bulkinserts)

[26] Jake Heinz. How Discord Indexes Billions of Messages (Discord Blog, 2017) [https://discord.com/blog/how-discord-indexes-billions-of-messages](https://discord.com/blog/how-discord-indexes-billions-of-messages)

[27] Elastic. Heap: Sizing and Swapping (Elasticsearch: The Definitive Guide [2.x], legacy) [https://www.elastic.co/guide/en/elasticsearch/guide/current/heap-sizing.html](https://www.elastic.co/guide/en/elasticsearch/guide/current/heap-sizing.html)

[28] Elastic Documentation. Size Your Shards (Elasticsearch Guide 7.17) [https://www.elastic.co/guide/en/elasticsearch/reference/7.17/size-your-shards.html](https://www.elastic.co/guide/en/elasticsearch/reference/7.17/size-your-shards.html)

[29] Elastic Documentation. Search Settings [https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/search-settings](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/search-settings)

---

上一篇：[DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md) · [目录](./README.md) · 下一篇：[DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md)