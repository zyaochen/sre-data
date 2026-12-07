# DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大

> **一句话**：UUID 主键写吞吐减半、NVMe 寿命提前耗尽、双 `1` 下单连接 TPS 跌至百位、内核吞掉 `fsync` 报错酿成坏块——这些线上怪象本质都是内存缓冲、预写日志刷盘屏障与磁盘有序结构在读写放大、空间开销与持久契约间的物理交换。
>
> 🎯 **这篇文档解决什么问题**：线上存储常撞见四类反直觉现场——「磁盘带宽仅用两成，随机插入延迟却上升十倍且表体积翻倍」、「启用 `mmap` 或默认页缓存后，实例在高压回写时卡死甚至被 `SIGBUS` 杀进程」、「为保吞吐把 `innodb_flush_log_at_trx_commit` 改 `2` 或关掉 `full_page_writes`，宿主机掉电重启后整库坏页无法拉起」、「RocksDB 前期写入飞快，数小时后刷屏 `Stalling writes` 吞吐归零」。本篇从磁盘字节布局出发，把 B+Tree、LSM-Tree、WAL 组提交与内核 I/O 路径还原成可测量、可复算的工程模型。
>
> 使用方式：第 1 章拆解 InnoDB `16 KiB` 聚簇页与 PostgreSQL `8 KiB` 堆页布局、扇出算术、随机页分裂与半页写防护；第 2 章剖析 LSM-Tree 的 `MemTable`、多层 `SSTable` 与 Bloom 点查算术；第 3 章量化 Leveled/Tiered 写放大（WAF）并推导双 `1` 组提交吞吐；第 4 章对比 `Buffered I/O`、`mmap` 与 `O_DIRECT` 及 `fsync` `EIO` 陷阱；第 5 章复盘三起存储故障案例。值班排障可直接翻至第 6 章执行 12 项量化 Runbook。文中公开数据核对于 2026 年 12 月。

## 导读 · 先给结论

- **B+Tree 靠高扇出把亿级点查锁在 `4` 层内，代价是无序主键引发 `50%` 页分裂与双写放大**。单行 `200 B`、填充率 `0.7` 下，`1` 亿行 InnoDB `16 KiB` 页扇出 `477`、树高 `4` 层，内部页仅占 `0.06 GiB` 内存 [[1]](https://doi.org/10.1145/356770.356776) [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html)；但 `UUIDv4` 随机插入反复劈开满页，叠加跨 `4 KiB` 原子块边界的 `2×16 KiB` Doublewrite 或 `8 KiB` `full_page_writes` 防护，单次 `200 B` 修改会放大为数十 KiB 盘写 [[4]](https://www.postgresql.org/docs/17/storage-page-layout.html)。
- **LSM-Tree 把随机写拉直为 `WAL + MemTable` 顺序流，代价转嫁给后台合并与多层点查**。`64 MiB` `SkipList` 冻结刷入 `L0` 后，默认 `4` 个 `L0` SSTable 键区间重叠 [[7]](https://doi.org/10.1007/s002360050048) [[8]](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview)；`1%` 误判率 Bloom 过滤器（`9.59 bits/key`，工程常取 `10 bits`）可挡掉 `99%` 不存在键空读，而无前缀范围扫描仍需多路归并。
- **RUM 猜想限定读、写、空间最多优化两项：Leveled 用 `32.0x` 写放大换 `1.11x` 空间，Tiered 用 `10.0x` 空间换 `5.0x` 写放大**。在 $`L=4`$、层比 $`T=10`$ 含 `1.0x` WAL 时，Leveled 跨层十倍重排最坏写放大达 `32.0x`，易加速 SSD 磨损或触发 `L0 >= 20` 减速、`36` 停写；Size-Tiered 写放大仅 `5.0x`，但按 `tools/arith.py lsm_waf` 的简化模型最坏空间放大达 `10.0x`（RocksDB 随机写基准实测 Tiered 最大空间开销 `94.4%` [[11]](https://doi.org/10.1145/3483840)）；三者此消彼长即 RUM 猜想 [[10]](https://doi.org/10.5441/002/edbt.2016.42)。
- **崩溃不丢单的物理判据是日志 LSN 经 `fdatasync` 穿透易失缓存，吞吐靠组提交线性挽回**。按 ARIES 规则，脏页落盘前对应 Redo 必须先持久化 [[14]](https://doi.org/10.1145/128765.128770)；在 `2.0 ms` `fsync` 云盘上，串行上限仅 `500 TPS`，而 MySQL 双 `1` 三阶段队列将 `32` 笔并发事务合并进单次 `fdatasync()`，零丢数下吞吐可达 `16000 TPS`（WAL 带宽 `7.81 MiB/s`）。
- **自管缓冲池引擎宜选用 `O_DIRECT`，规避超内存 `mmap` 抖动与 `fsync` `EIO` 静默坏块**。`Buffered I/O` 造成 `2x` 双重驻留与 `dirty_ratio` 阻塞；`mmap` 纵容 OS 偷刷未持久 WAL 的脏页，超内存时更因 `TLB Shootdown` 等页回收开销使吞吐比 `O_DIRECT` 差 `2–20` 倍 [[18]](https://db.cs.cmu.edu/mmap-cidr2022/)；Linux 页缓存回写报 `EIO` 后文件系统通常把失败页标为干净（`4.13` 及以后的内核也是如此），重调 `fsync` 反回成功，这正是 2018 年 PostgreSQL `fsyncgate` 暴露的问题 [[20]](https://lwn.net/Articles/752063/)。

本篇把全书四个数据维度锚定到存储文件与块层交界：持久与事务压实 WAL 先行契约、组提交屏障、半页写修复与 `fsync` 错误处理；复制与共识拆解 Redo 与 Binlog 内部 XA 两阶段流水线；吞吐与放大复算页分裂、Leveled/Tiered 的 `WAF/RAF/SAF` 与 `L0` 停写水位；分片与恢复建立页面校验和（`data_checksums`）与检查点 LSN 边界。

![单机存储引擎横跨缓冲、日志与文件三道刷盘关卡](assets/01-btree-lsm-wal/fig-01.svg)

| 章节 | 回答的线上问题 | 核心引擎结构与内核机制 | 首选排障与复算工具 |
|---|---|---|---|
| 第 1 章 · B+Tree 物理解剖 | 为何 `UUIDv4` 让写入掉半、关双写会毁库？ | `16 KiB` 聚簇页、`8 KiB` 堆页 + `HOT`、页分裂、Doublewrite | `tools/arith.py btree`、`pgstattuple` |
| 第 2 章 · LSM-Tree 顺序写 | LSM 如何消灭随机写？不存在的键为何拖慢读？ | `64 MiB` MemTable、`L0` 重叠、SSTable 块、Bloom 过滤 | `tools/arith.py bloom`、RocksDB `ldb` |
| 第 3 章 · 写放大与组提交 | Leveled 为何写穿 SSD？双 `1` 怎样跑到万级 TPS？ | RUM 猜想、`WAF/SAF`、ARIES `WAL`、Flush/Sync/Commit | `tools/arith.py lsm_waf` / `wal_sync` |
| 第 4 章 · 内核 I/O 路径 | 为何数据库不用 `mmap`？`fsync` 报错为何会丢数？ | `O_DIRECT`、双重缓存、TLB 风暴、`errseq_t`、`FUA` | `iostat -xz`、`smartctl`、`dmesg` |
| 第 5–6 章 · 复盘与 Runbook | 遇到写停顿、坏页或丢单告警怎样十分钟内止血？ | 三起存储故障复盘 + 四路定界树 + 12 项核查表 | `SHOW ENGINE INNODB STATUS`、`psql` |

## 第 1 章 · B+Tree 物理解剖：槽位页、扇出算术、随机页分裂与半页写防护

关系型数据库长期以 B+Tree 为默认存储结构，源于块设备最小读写 `4 KiB` 的硬件约束：在定长页内塞满分隔键与子页指针可将树高压至极矮，使点查与范围扫描只需可预期的少量页访问 [[1]](https://doi.org/10.1145/356770.356776) [[2]](https://doi.org/10.1561/1900000028)。但在「行数据存在哪里」上，MySQL InnoDB 与 PostgreSQL 走出了两条截然不同的物理路线。

### 1.1 槽位页布局与两派分野：InnoDB `16 KiB` 聚簇表 vs PostgreSQL `8 KiB` 堆表

关系引擎的数据文件（`.ibd` 或 `relfilenode`）由连续编号的定长槽位页（Slotted Page）组成 [[2]](https://doi.org/10.1561/1900000028)：页首存放页头（含 `Page LSN`、校验和、兄弟页指针），槽位数组从页首向高地址生长，变长行记录从页尾向低地址倒序填充，中间夹着空闲区。页内记录物理搬移时只需更新页首槽位偏移，无需重写父节点指针。

![InnoDB 16 KiB 聚簇页与 PostgreSQL 8 KiB 堆页各有取舍](assets/01-btree-lsm-wal/fig-02.svg)

- **InnoDB 聚簇 B+Tree（索引组织表，IOT）**：默认页大小 `16 KiB` [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html)。表本身即按主键排序的 B+Tree，叶子页直接存放完整行（含 `6 B` 事务 ID 与 `7 B` 回滚指针），主键点查单次遍历即可取回整行。代价在于二级索引叶子页只存主键值：未覆盖查询需回聚簇树二次查找（回表），且若主键用 `36 B` 字符串 UUID，所有二级索引体积同步膨胀。
- **PostgreSQL 堆表 + B+Tree（堆组织表，Heap）**：默认页大小 `8 KiB` [[4]](https://www.postgresql.org/docs/17/storage-page-layout.html)。行数据无序存于堆表，主键与二级索引地位平等，叶子载荷均为指向堆页槽位的 `6 B` 物理指针 `ctid`（`4 B` 块号 + `2 B` 偏移）。回表只需一次 `O(1)` 堆页直取，随机主键插入也在堆尾追加而仅分裂索引。但 PG 每次 `UPDATE` 都会写入带新 `ctid` 的新元组——一旦触碰任意索引列，表上所有二级索引均须追加新项（Uber 2016 年迁往 MySQL 复盘的核心痛点 [[21]](https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/)）；仅当不改索引列且同个 `8 KiB` 页尚有余量时，才走 HOT（Heap-Only Tuple） 页内链式跳转免除索引维护 [[26]](https://www.postgresql.org/docs/17/storage-hot.html)。

### 1.2 1 亿行 B+Tree 扇出、树高与缓冲池内存算术（`tools/arith.py btree`）

单表涨到 `1` 亿行后点查会慢多少？设总行数 $`N`$，页大小 $`P`$（`KiB`），平均填充率 $`f`$（随机分裂稳态约 $`\ln 2 \approx 0.693`$，取 `0.7` [[1]](https://doi.org/10.1145/356770.356776)），单行载荷 $`R`$（`B`），内部路由页单条「键 + 指针」开销 $`K`$（`B`）。有效页字节 $`P_{\text{eff}} = 1024 P \cdot f`$，单叶页容量 $`C_{\text{leaf}} = \lfloor P_{\text{eff}} / R \rfloor`$，扇出 $`F = \lfloor P_{\text{eff}} / K \rfloor`$，总叶页 $`L_{\text{leaf}} = \lceil N / C_{\text{leaf}} \rceil`$，树高 $`H`$ 与内部页内存 $`M_{\text{int}}`$ 为：

$$
H = 1 + \lceil \log_{F}(L_{\text{leaf}}) \rceil, \qquad M_{\text{int}} = \frac{P}{1024^2} \sum_{k=1}^{H-1} \left\lceil \frac{L_{\text{leaf}}}{F^k} \right\rceil \;\text{(GiB)}
$$

内部页常驻内存且热叶页命中率为 $`h`$ 时，并发点查 $`Q`$ 落盘读负载为 $`\text{IOPS}_{\text{read}} = Q \cdot (1 - h)`$。用 `tools/arith.py btree` 复算 `1` 亿行（`100,000,000` 行，行宽 `200 B`，键指针 `24 B`，填充率 `0.7`，`10,000 QPS`，叶子命中率 `95%`）：

```bash
$ python3 tools/arith.py btree 100000000 16 200 24 0.7 10000 95
fanout 477, leaf pages 1,754,386, height 4, internal RAM 0.06 GiB, disk read 500.0 IOPS
$ python3 tools/arith.py btree 100000000 8 200 24 0.7 10000 95
fanout 238, leaf pages 3,571,429, height 4, internal RAM 0.11 GiB, disk read 500.0 IOPS
```

1. **亿行树高仅 `4` 层，非叶子路由页不足百余 MiB**：`16 KiB` 页扇出 `477`，内部页仅占 `0.06 GiB`；`8 KiB` 页扇出 `238`、叶子 `3,571,429` 页，树高同样 `4` 层、内部页仅 `0.11 GiB`，全部常驻缓冲池，主键点查最多 `1` 次随机读盘。
2. **延迟拐点取决于热叶子集命中率而非总行数**：`1,754,386` 个 `16 KiB` 叶子页共 `26.77 GiB`。叶子命中率维持 `95%` 时，`10,000 QPS` 仅产生 `500.0 IOPS` 读盘；若全表随机扫穿大表令命中率跌至 `20%`，读盘随即升至 `8,000 IOPS`。

### 1.3 随机主键页分裂、填充率塌陷与半页写（Torn Page）防护机制

主键严格递增（如自增 ID 或 `UUIDv7` [[6]](https://datatracker.ietf.org/doc/html/rfc9562)）时，InnoDB 将当前右端叶页写满 `15/16` 后直接开辟新页顺序追加 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html)。而 `UUIDv4` 随机插入等概率砸向历史满页，触发五步物理放大：

![随机主键写入触发页分裂，写放大叠加双写缓冲成倍上升](assets/01-btree-lsm-wal/fig-03.svg)

1. **命中满载叶页**：单行 `200 B` 随机插入调入 `16 KiB` 历史满页，剩余空间不足 `200 B`。
2. **`50%` 页分裂**：引擎加 `SX` 树锁申请新页，搬移原页约 `50%`（`8 KiB`）行记录并上推分割键改父页 [[2]](https://doi.org/10.1561/1900000028)，分裂后双页各剩半满，长期留下高碎片空洞。
3. **写 Redo 日志**：跨页原子结构变更（MTR）先把约 `512 B` 物理逻辑日志刷入 Redo。
4. **半页写（Torn Page）防护**：文件系统与 SSD 原子写通常仅 `4 KiB`，远小于 `16 KiB`/`8 KiB` 数据库页。刷脏途中掉电会留下新旧参半的撕裂半页；因物理逻辑 Redo 依赖完好基线页重放槽位偏移，单靠 Redo 无法修复撕裂页 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html)。为此 InnoDB 引入 Doublewrite Buffer，刷脏前先将 `2×16 KiB` 脏页顺序写入 `.dblwr` 并单次 `fsync` 保完整镜像；PostgreSQL 则开启 `full_page_writes = on`，每次 Checkpoint 后页面首次修改时将完整 `8 KiB` 镜像（FPI）写进 WAL [[5]](https://www.postgresql.org/docs/17/wal.html)。
5. **原位随机刷脏**：双写落盘后再离散覆写 `.ibd` 原位页。单行 `200 B` 随机插入由此放大为逾 `64 KiB` 块层写入。

线上排查页分裂与碎片率可直接查询非阻塞视图：

```sql
-- MySQL 8.4：核查页分裂计数、双写页数与大表空洞比
SELECT NAME, COUNT FROM information_schema.INNODB_METRICS
WHERE NAME IN ('index_page_splits', 'index_page_merge_successful', 'innodb_dblwr_pages_written');

SELECT TABLE_SCHEMA, TABLE_NAME, ROUND(DATA_LENGTH/1048576, 1) AS data_mib,
       ROUND(DATA_FREE * 100.0 / NULLIF(DATA_LENGTH + INDEX_LENGTH + DATA_FREE, 0), 1) AS frag_pct
FROM information_schema.TABLES WHERE ENGINE='InnoDB' AND DATA_LENGTH > 1073741824 ORDER BY DATA_FREE DESC LIMIT 10;

-- PostgreSQL 17（pgstattuple）：实测主键平均叶子密度
SELECT tree_level, ROUND(index_size/1048576.0, 1) AS idx_mib, avg_leaf_density, leaf_fragmentation
FROM pgstatindex('public.orders_pkey');
```

若 `avg_leaf_density < 55%` 或分裂陡增，应将 `UUIDv4` 切换为高 `48` 位嵌毫秒时间戳的 `UUIDv7`（RFC 9562，`BINARY(16)`） [[6]](https://datatracker.ietf.org/doc/html/rfc9562)，直接砍掉 `50%` 页分裂。

## 第 2 章 · LSM-Tree 顺序写引擎：MemTable、SSTable 布局与 Bloom 点查加速

针对 B+Tree 随机原地更新引发的离散刷脏与页分裂，1996 年提出的 LSM-Tree 给出了反转设计：放弃原地更新，一切增删改全部化作不可变的顺序追加，再由后台归并排序逐层压实 [[7]](https://doi.org/10.1007/s002360050048)。这契合了 NVMe SSD 顺序块擦写特性，使 RocksDB、Pebble、TiKV 与 Cassandra 成为写密集底座主力 [[8]](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview) [[11]](https://doi.org/10.1145/3483840)。

### 2.1 前台顺序写流水线：`WAL + MemTable`、`L0` 重叠区与多层 SSTable

以 RocksDB 默认 Leveled 架构为例，`Put` 或 `Delete`（追加墓碑 `Tombstone`）按四站单向推进 [[8]](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview)：

![LSM-Tree 把随机写转成顺序流，代价转嫁后台合并与点查](assets/01-btree-lsm-wal/fig-04.svg)

1. **前台顺序双写（WAL + MemTable）**：先顺序追加磁盘 WAL，再写入内存活跃 MemTable（默认 `64 MiB` 无锁 `SkipList`），无读盘寻道。
2. **冻结与 `L0` 刷盘**：`MemTable` 写满 `64 MiB` 后冻结为只读 Immutable，后台 Flush 线程按键序写成 `L0` 不可变 SSTable（`.sst`）并回收旧 WAL。
3. **`L0` 键区间重叠区**：因 `L0` 是内存直刷快照，不同 `L0` 文件键区间彼此重叠。默认攒满 `4` 个文件触发 `L0 → L1` 合并；涨至 `20` 个与 `36` 个将强制减速与停写 [[22]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。
4. **`L1–L4` 十倍有序归并**：`L1` 起同层 SSTable 键区间互不重叠、全局有序，相邻层容量按 `T=10` 递增（静态层大小时如 `L1` `256 MiB` → `L4` `256 GiB`；RocksDB `8.4` 起默认的动态层大小改为从最底层按 `10` 倍反推）[[8]](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview)。上层超标时挑出文件与下层重叠的约 `10` 个文件归并，清理旧版本与墓碑后原子更新 `MANIFEST`。

### 2.2 `BlockBasedTable` 内部解剖与点查 Bloom 算术（`tools/arith.py bloom`）

拆开 `BlockBasedTable` SSTable [[8]](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview)，数据按 `4–16 KiB` 切为前缀压缩的 Data Block（每 `16` 条设重启点二分定位，附 `CRC32C`/`XXH3` 与 `LZ4`/`Zstd` 压缩），文件尾部存放 Filter Block 与二分 Index Block。内存中配 Block Cache 缓存热数据块，并建议开启 `pin_l0_filter_and_index_blocks_in_cache=true` 锁住索引与过滤器块 [[27]](https://github.com/facebook/rocksdb/wiki/Block-Cache)。

点查不存在的键时，最坏需探遍 `4` 个重叠 `L0` 文件加 `L1–L4` 共 `8` 个 SSTable，引发高读放大（RAF）。Bloom 过滤器 [[9]](https://doi.org/10.1145/362686.362692) 为每个 SSTable 建立位图，任一探针位为 `0` 即 `100%` 跳过读盘。给定目标误判率 $`p`$，最优每键比特数与哈希数为：

$$
\frac{m}{n} = -\frac{\ln p}{(\ln 2)^2}, \qquad k = \text{round}\!\left(\frac{m}{n} \ln 2\right), \qquad p_{\text{actual}} = \left(1 - e^{-k / (m/n)}\right)^k
$$

复算 `1` 亿个键在 `1%` 误判率下的内存开销：

```bash
$ python3 tools/arith.py bloom 100000000 0.01
9.59 bits/key, k=7 hashes, 114.3 MiB, actual FP 1.004%
```

每键仅需 `9.59 bits/key`（工程常配 `10 bits` Bloom）、`k=7` 次哈希，总计 `114.3 MiB` 内存（实际误判率 `1.004%`）即可省掉 `99%` 的不存在键读盘；SIGMOD 2017 Monkey 进一步给上层 `L0–L2` 倾斜分配更多比特，同内存预算下可将最坏点查读放大再降过半 [[12]](https://doi.org/10.1145/3035918.3064054)。注意两条边界：一是无固定前缀的范围扫描无法命中全键 Bloom（需配 `prefix_extractor` 前缀过滤），且批量删除留下的墓碑会拖慢区间扫描；二是单值 `> 4 KiB` 的大 Value 场景应启用 WiscKey / BlobDB 键值分离，把大值拆进独立 Blob 文件避免随树重复归并 [[13]](https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu)。

## 第 3 章 · RUM 权衡、WAL 持久性契约与双 1 组提交算术

### 3.1 RUM 猜想与写放大（WAF）/ 空间放大（SAF）算术（`tools/arith.py lsm_waf`）

EDBT 2016 RUM 猜想指出：读开销（RAF）、写开销（WAF）与空间开销（SAF）三者最多同时优化两项 [[10]](https://doi.org/10.5441/002/edbt.2016.42)。设 LSM 共 $`L`$ 层、层间比 $`T=10`$、前台日志倍数 $`w_{\text{wal}}=1.0`$：

- **Leveled 归并**：数据写 `1.0x` WAL 与 `1.0x` Flush 后，每往下推一层最坏需读出下层重叠的 $`T`$ 倍文件重排写回；空间上仅上层留存约 $`1/(T-1)`$ 旧版本：

$$
\text{WAF}_{\text{leveled}} = w_{\text{wal}} + 1 + (L - 1) \cdot T, \qquad \text{SAF}_{\text{leveled}} \approx 1 + \frac{1}{T - 1}
$$

- **Size-Tiered 归并**：同层攒满 $`T`$ 个重叠段才一次性多路归并入下一层，每层仅写 `1` 次，但主合并瞬间磁盘空间峰值膨胀至 $`T`$ 倍：

$$
\text{WAF}_{\text{tiered}} = w_{\text{wal}} + L, \qquad \text{SAF}_{\text{tiered}} \approx T
$$

调用 `tools/arith.py lsm_waf` 复算 $`L = 2..5`$ 层（`T=10`，含 `1.0x` WAL）：

```bash
$ python3 tools/arith.py lsm_waf 2 10 1
leveled WAF 12.0x / SAF 1.11x, tiered WAF 3.0x / SAF 10.0x
$ python3 tools/arith.py lsm_waf 3 10 1
leveled WAF 22.0x / SAF 1.11x, tiered WAF 4.0x / SAF 10.0x
$ python3 tools/arith.py lsm_waf 4 10 1
leveled WAF 32.0x / SAF 1.11x, tiered WAF 5.0x / SAF 10.0x
$ python3 tools/arith.py lsm_waf 5 10 1
leveled WAF 42.0x / SAF 1.11x, tiered WAF 6.0x / SAF 10.0x
```

![Leveled 用 32.0x 写放大换 1.11x 空间，Tiered 恰好相反](assets/01-btree-lsm-wal/fig-05.svg)

1. **Leveled 在典型 `L = 4` 层最坏 WAF 达 `32.0x`（`L = 5` 为 `42.0x`），换取 `1.11x` 紧凑空间**：`50 MiB/s` 随机更新可放大成 `1,600 MiB/s`（约 `1.56 GiB/s`）盘写，RocksDB 论文给出生产中 Leveled 写放大通常在 `10–30` 之间（RocksDB 5.9 随机写基准实测 `16.07`，不含 WAL）[[11]](https://doi.org/10.1145/3483840)；`level_compaction_dynamic_level_bytes=true`（RocksDB `8.4` 起默认开启）主要把空间开销压到约 `13%`，不是压写放大的开关。当后台合并滞后时，RocksDB 在 `L0 >= 20` 触发限速减速、`36` 个文件挂起前台写入 [[22]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)。
2. **Size-Tiered 在 `L = 4` 层 WAF 仅 `5.0x`（`L = 2, 3, 5` 为 `3.0x, 4.0x, 6.0x`），但要留足 `50%` 磁盘余量**：简化模型给出的最坏空间放大是 `10.0x` 上界，RocksDB 随机写基准实测 Tiered 最大空间开销 `94.4%`（平均 `45.5%`）[[11]](https://doi.org/10.1145/3483840)，磁盘过半后大合并容易写满宕机。

### 3.2 ARIES 预写日志契约与刷盘持久矩阵

按 ARIES 预写日志（WAL）规则 [[14]](https://doi.org/10.1145/128765.128770)：返回 `COMMIT` 前对应日志 LSN 必须落盘，且任何脏页在其 `Page LSN <= Flushed LSN` 之前不得刷回磁盘。从 `write()` 到 NAND 颗粒之间隔着 OS 页缓存与磁盘易失 DRAM 缓存两道关卡 [[16]](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai) [[17]](https://www.usenix.org/conference/fast13/technical-sessions/presentation/zheng)，调用 `fdatasync()` [[23]](https://man7.org/linux/man-pages/man2/fsync.2.html) 之外，还要保证盘上写缓存掉电不丢（带掉电保护电容 PLP 的企业盘、带 BBU 的阵列卡，或关闭写回缓存），才能兑现 `RPO = 0` [[5]](https://www.postgresql.org/docs/17/wal.html) [[15]](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html)：

| 引擎与持久参数组合 | `COMMIT` 时动作 | `kill -9` | 整机掉电 / Panic | 适用场景 |
|---|---|---|---|---|
| MySQL `trx_commit=1` + `sync_binlog=1`（双 `1`） | Redo 与 Binlog 均 `fdatasync` | `0` 丢数 | `0` 丢数（需 PLP 盘） | 交易、核心元数据标准基线 |
| MySQL `trx_commit=2` + `sync_binlog=0/1000` | 仅 `write()` 入页缓存，每秒刷盘 | `0` 丢数 | 丢约 `1 s` 且主从失步 | 非关键日志、临时导数 |
| MySQL `trx_commit=0` | 留进程缓冲，每秒 `write+fsync` | 丢约 `1 s` | 丢约 `1 s` | 不宜用于生产在线库 |
| PG `synchronous_commit = on`（默认） | `XLogFlush` 推进并 `fdatasync` | `0` 丢数 | `0` 丢数 | 核心生产默认基线 |
| PG `synchronous_commit = off` | 异步按 `200 ms` 周期刷 WAL | 丢 `≤ 600 ms` | 丢 `≤ 600 ms`（不坏页） | 高频埋点与遥测流水 |
| RocksDB `WriteOptions::sync = false`（默认） | WAL 仅 `write()` 不调 `fsync` | `0` 丢数 | 丢失未刷页缓存尾巴 | 上层自带 Raft 刷盘或允许丢尾 |

### 3.3 双 1 内部 XA 两阶段与组提交算术（`tools/arith.py wal_sync`）

MySQL 用 `InnoDB Prepare → 刷 Binlog → InnoDB Commit` 内部两阶段提交焊死引擎数据与复制日志的一致性（崩溃恢复时凡 `XID` 已落入 Binlog 者提交，否则回滚），并借 Flush → Sync → Commit 三阶段组提交队列 摊薄 `2.0 ms` 云盘 `fsync` 开销 [[25]](https://dev.mysql.com/doc/refman/8.4/en/binary-log.html)：

![双 1 组提交借三阶段队列把 32 笔事务合并为单次 fsync](assets/01-btree-lsm-wal/fig-06.svg)

`32` 个并发会话完成 InnoDB Prepare 后进入 Binlog Flush 队列，队首线程当选 Leader，先代全组把已 Prepare 的 Redo 批量刷盘，再一次性 `write()` 合并 Binlog 事件，随即率队在 Sync 队列发起单次 `fdatasync()`（耗时 `2.0 ms`），落盘后在 Commit 队列依序写引擎提交标记并释放行锁。给定单次刷盘延迟 $`L_{\text{fsync}}`$（`ms`）、合并批大小 $`B`$ 与单事务日志 $`S_{\text{tx}}`$（`B`）：

$$
\text{TPS}_{\text{serial}} = \frac{1000}{L_{\text{fsync}}}, \qquad \text{TPS}_{\text{group}} = B \times \frac{1000}{L_{\text{fsync}}}, \qquad \text{BW}_{\text{wal}} = \frac{\text{TPS}_{\text{group}} \cdot S_{\text{tx}}}{1024^2} \;\text{(MiB/s)}
$$

复算 `2.0 ms` 云盘、单事务 `512 B` 下批大小 `1`、`8`、`32`、`128` 的吞吐扩展：

```bash
$ python3 tools/arith.py wal_sync 2.0 1 512
serial 500.0 TPS, group(x1) 500.0 TPS, WAL 0.24 MiB/s
$ python3 tools/arith.py wal_sync 2.0 8 512
serial 500.0 TPS, group(x8) 4000.0 TPS, WAL 1.95 MiB/s
$ python3 tools/arith.py wal_sync 2.0 32 512
serial 500.0 TPS, group(x32) 16000.0 TPS, WAL 7.81 MiB/s
$ python3 tools/arith.py wal_sync 2.0 128 512
serial 500.0 TPS, group(x128) 64000.0 TPS, WAL 31.25 MiB/s
```

![单次 fsync 2.0 ms 时，组提交批大小 32 把吞吐推到 16000 TPS](assets/01-btree-lsm-wal/fig-07.svg)

`batch=1` 单连接压测受限于网络存储 RTT，卡死在 `500.0 TPS`（`0.24 MiB/s`）；并发升至 `batch=8`、`batch=32` 与 `batch=128` 时，吞吐线性跃升至 `4000.0` → `16000.0`（WAL `7.81 MiB/s`）→ `64000.0 TPS`（`31.25 MiB/s`），无需牺牲双 `1` 安全性。

## 第 4 章 · 内核 I/O 路径抉择：`O_DIRECT`、`mmap` 陷阱与 `fsync` 错误吃吞

存储引擎的数据页读写与 WAL 落盘均须穿过 Linux VFS 与页缓存（块层与回写水位详见 [`SRE-System`](https://zyaochen.github.io/sre-system/)）。选错内核 I/O 路径，轻则浪费半数内存，重则在磁盘瞬断时静默毁库。

### 4.1 三种文件 I/O 路径全维度对比：为何自管缓冲池多选 `O_DIRECT`

Crotty、Leis 与 Pavlo 在 CIDR 2022 论文 [[18]](https://db.cs.cmu.edu/mmap-cidr2022/) 中拆解了 MongoDB、InfluxDB 与 SingleStore 先后弃用 `mmap` 的深层原因：

![O_DIRECT 自管缓冲池规避双重缓存与 mmap 缺页失控陷阱](assets/01-btree-lsm-wal/fig-08.svg)

1. **`Buffered I/O`（经内核 Page Cache）**：自带缓冲池的引擎若走标准读写，同一页在用户态与内核态 `2x` 重复驻留；且内核脏页触及 `dirty_ratio` 时会触发同步回写阻塞前台写入。
2. **`mmap` 内存映射**：埋有三大隐患 [[18]](https://db.cs.cmu.edu/mmap-cidr2022/)——其一，`kswapd` 可随时偷刷未落 WAL 的脏页，破坏 WAL 先行落盘契约（除非采用 LMDB/BoltDB 写时拷贝影子页）；其二，读坏块触发缺页异常时内核直抛 `SIGBUS` 杀进程；其三，工作集超出物理内存后，页框回收引发跨核 `TLB Shootdown` 中断风暴与页表锁争用：论文实测页缓存写满后随机读吞吐先跌近零约 `5` 秒、再恢复到 fio `O_DIRECT` 的约一半（其他 madvise 提示更差），汇总为比 fio 差 `2–20` 倍。
3. **`O_DIRECT` + 自管缓冲池（生产标准）**：InnoDB `innodb_flush_method = O_DIRECT` [[15]](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html) 与 RocksDB `use_direct_io_for_flush_and_compaction = true` 让对齐块直走 DMA，实现 `0` 内核数据页缓存，将 `70%–80%` 内存交由感知冷热链表的引擎缓冲池按 `LSN` 管控刷脏。

### 4.2 `fsync` 失败后重试反而返回 `0`？`EIO` 状态清除与 `PANIC` 保命法则

在 `Buffered I/O` 下调用 `fsync(fd)` 收到 `-1 (EIO)` 后睡眠重试，第二次往往返回 `0 (OK)`——但那批脏页早已被丢弃，磁盘仍是旧数据。USENIX ATC 2020 研究 [[19]](https://www.usenix.org/conference/atc20/presentation/rebello) 与 LWN `fsyncgate` 报道 [[20]](https://lwn.net/Articles/752063/) 揭示：Linux 文件系统在回写遭遇 `EIO` 时通常直接把失败页标为干净，错误也只上报一次，导致重调 `fsync` 因无脏页而误返 `0`，`4.13+` 并未改变这一点（ATC 2020 在 `5.2.11` 内核上测得 ext4、XFS、Btrfs 均如此）；`4.13+` 引入 `errseq_t` 游标后，错误发生之后才打开的文件描述符仍可能漏报前序后台回写失败 [[24]](https://wiki.postgresql.org/wiki/Fsync_Errors)。因此 PostgreSQL 在 12 开发分支提交并回补到 `9.4`–`11` 的小版本（2019 年 2 月）里确立默认保护机制：`fsync` 报 `EIO` 不再原地重试，直接触发 `PANIC` 停库，清空不可信页缓存后从上一检查点重放 WAL 恢复 [[24]](https://wiki.postgresql.org/wiki/Fsync_Errors)；而 `O_DIRECT` 写入不经异步页缓存，坏块当场在 `pwrite()` 同步报错。

## 第 5 章 · 三起存储引擎故障复盘

### 5.1 【公开事件·审计报告】2018 年 PostgreSQL `fsyncgate` 静默坏块事件（`Buffered I/O` 重试吞 `EIO`）

故障现场与根因：2018 年 3 月底 Craig Ringer 在 pgsql-hackers 报告：一名 PostgreSQL 用户在存储报错后遭遇数据损坏，PostgreSQL 把本应致命的 `fsync` 错误当成可重试，放行了检查点 [[20]](https://lwn.net/Articles/752063/)。根因是 Checkpointer 通过 `Buffered I/O` 刷脏并在首次 `fsync` 报 `EIO` 后于下一轮重试；内核在回写失败时已把失败页标为干净，首次 `fsync` 报 `EIO` 时又清掉了错误标记，第二次 `fsync` 误返 `0`，骗过引擎推进检查点并回收了救命的旧 WAL 段 [[19]](https://www.usenix.org/conference/atc20/presentation/rebello)。修复：PostgreSQL 12 提交并回补到 `9.4`–`11` 的小版本，默认 `data_sync_retry = off`（遇 `EIO` 直接 `PANIC` 重放 WAL） [[24]](https://wiki.postgresql.org/wiki/Fsync_Errors)。

### 5.2 【公开事故】Uber 高频行更新下的二级索引写放大（2016）与 InnoDB 无序主键分裂

故障现场与根因：2016 年 Uber 撰文说明弃用 Postgres 的原因：更新任一字段都要写入新元组并改写表上全部索引，这份写放大又经物理 WAL 复制放大成跨机房复制带宽与 WAL 归档带宽不足（文章基于 Postgres 9.2，未给出 IOPS 数字）[[21]](https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/)。PG 堆表挂有多个二级索引时，只要 `UPDATE` 改动任一索引列或 `8 KiB` 页满无法走 `HOT`，就会生成新 `ctid` 并向全部二级索引插入新指针 [[26]](https://www.postgresql.org/docs/17/storage-hot.html)；而迁入 InnoDB 聚簇表虽解耦了非关联二级索引，但若误用无序 `UUIDv4` 主键（这一段是引擎机制延伸，Uber 原文没有涉及主键选择），又会陷入 `50%` 页分裂与 `2×16 KiB` Doublewrite 随机刷脏 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html)。Uber 的处理是把多数数据迁到基于 MySQL 的 Schemaless 分片层 [[21]](https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/)，原文没有调 `fillfactor` 或换主键的整改；按本篇机制可补两条做法：PG 高频更新表调低 `fillfactor`（如 `80`）提升 `HOT` 比例 [[26]](https://www.postgresql.org/docs/17/storage-hot.html)，InnoDB 聚簇表改用自增 ID 或 `UUIDv7` [[6]](https://datatracker.ietf.org/doc/html/rfc9562)。

### 5.3 【示意】RocksDB `L0` 合并失速写停顿与超内存 `mmap` 缺页退化

故障现场：在大规模 KV 与时序生产负载下（机制见 Meta RocksDB 总结 [[11]](https://doi.org/10.1145/3483840) 及 CIDR 2022 剖析 [[18]](https://db.cs.cmu.edu/mmap-cidr2022/)），批量导数数小时后容易出现两类性能退化：一是 RocksDB 刷屏 `Stalling writes because we have 20 level-0 files`，写入 P99 从 `2 ms` 升至数秒甚至挂起；二是开 `allow_mmap_reads=true` 的实例在数据量越过 `128 GiB` 内存后，CPU `%sys` 升至 `80%` 以上，读吞吐降至十分之一。

根因链条：前者源于前台突发导数速率超越了后台 `max_background_jobs`（旧配置常仅 `2–4` 线程）的 `32.0x` Leveled 归并消化上限，导致 `64 MiB` `MemTable` 刷出的 `L0` 文件一路越过 `20` 减速线直至撞上 `36` 停写红线 [[22]](https://github.com/facebook/rocksdb/wiki/Write-Stalls)；后者则是工作集溢出 RAM 后，多线程并发访问 `mmap` 映射的 SSTable 频繁触发缺页中断与 `kswapd` 页框回收，全核陷入跨核 `TLB Shootdown` IPI 风暴与页表锁互斥 [[18]](https://db.cs.cmu.edu/mmap-cidr2022/)。

工程修复与教训：NVMe 实例统一关闭 `mmap` 读写，切回 `BlockBasedTable` + `O_DIRECT` + 受控 `Block Cache`；将 `max_background_jobs` 提升至 `8–16` 并启用 RocksDB 自动平滑限速器（`RateLimiter`）与动态层大小，让后台合并曲线平滑贴合磁盘稳态带宽。

## 第 6 章 · Runbook：存储引擎写抖动、停顿与持久性风险 12 步排障清单

值班收到「提交延迟尖刺、磁盘 IOPS 异常打满、前台写停顿或重启报坏页/丢数据」告警时，先按下方四路定界树快速锁定所属子系统，再逐条核对量化阈值执行止血：

![存储引擎写停顿、丢数与坏页告警的四路定界树](assets/01-btree-lsm-wal/fig-09.svg)

- [ ] **1. 核查 MySQL 双 `1` 与 PostgreSQL 同步提交持久契约**：执行 `SHOW VARIABLES WHERE Variable_name IN ('innodb_flush_log_at_trx_commit', 'sync_binlog');` 或 `psql -c "SHOW synchronous_commit; SHOW wal_sync_method;"`。判据：核心库应满足 `trx_commit=1` 且 `sync_binlog=1`（PG 为 `synchronous_commit=on` 且 `fdatasync`）；发现被临时改成 `0/2` 应立即评估掉电丢数窗口并排期切回双 `1`。
- [ ] **2. 审计半页写（Torn Page）防护开关**：MySQL 核对 `SELECT @@innodb_doublewrite;`（应为 `ON` 或 `DETECT_AND_RECOVER`）；PostgreSQL 核对 `SHOW full_page_writes;`（应为 `on`）。判据：除非底层文件系统与存储硬件经官方认证具备 `16 KiB/8 KiB` 原子写能力，切勿在生产关闭 `dblwr` 或 `full_page_writes`，否则掉电可能留下无法通过 Redo 修复的撕裂坏页。
- [ ] **3. 开启页面校验和并核查内核 `EIO` 与 `PANIC` 日志**：检查 `psql -c "SHOW data_checksums;"`（MySQL 核查 `@@innodb_checksum_algorithm` 为 `crc32`），同时执行 `dmesg -T | grep -iE 'I/O error|blk_update_request|Buffer I/O error|nvme'` 与 `smartctl -a /dev/nvme0n1`。判据：`media_errors` 或内核 `EIO` 计数应为 `0`；一旦出现块层写报错，不要手工跳过 WAL 强拉进程，应立即切流至健康从库并排空换盘。
- [ ] **4. 实测底层磁盘 `fdatasync` 物理延迟与掉电保护（PLP）**：查看 `iostat -xzm 1 5` 的 `w_await` / `f_await`（Flush 请求延迟），或对独立测试目录执行 `fio --name=wal --rw=write --bs=4k --fsync=1 --size=64M --runtime=10`。判据：本地企业级 NVMe 单次 `fsync` p99 应 `< 0.3 ms`，高可用云盘应 `< 3.0 ms`；若 `f_await > 10 ms`，排查云盘 IOPS/吞吐突发额度耗尽或 RAID 卡电池（BBU）充放电学习降级为 Write-Through。
- [ ] **5. 核算组提交批大小并调优并发吞吐**：在双 `1` 吞吐受限实例上查 `SHOW GLOBAL STATUS LIKE 'Binlog_commits';` 与 `Binlog_group_commits`，计算平均合并比 `Binlog_commits / Binlog_group_commits`（并用 `python3 tools/arith.py wal_sync <fsync_ms> <batch> 512` 复算上限）。判据：高并发下若合并比接近 `1.0`，适度设置 `binlog_group_commit_sync_delay = 500`（`0.5 ms`）与 `binlog_group_commit_sync_no_delay_count = 32` 攒批提速。
- [ ] **6. 筛查 B+Tree 随机主键导致的 `50%` 页分裂与碎片膨胀**：查询 `information_schema.INNODB_METRICS` 的 `index_page_splits` 增量速率及大表 `DATA_FREE / (DATA_LENGTH + INDEX_LENGTH)`（PG 查 `pgstatindex` 的 `avg_leaf_density`）。判据：表大于 `10 GiB` 且空洞率 `> 35%`（或 `avg_leaf_density < 55%`）且主键为随机 `UUIDv4` 时，新增业务表强制改为 `BINARY(16)` `UUIDv7`，存量表在低峰期用 `gh-ost` / `pg_repack` 在线重整回收空间。
- [ ] **7. 监控 PostgreSQL `HOT` 页内更新命中率以压制二级索引放大**：执行 `SELECT relname, n_tup_upd, n_tup_hot_upd, ROUND(n_tup_hot_upd*100.0/NULLIF(n_tup_upd,0),1) AS hot_pct FROM pg_stat_user_tables ORDER BY n_tup_upd DESC LIMIT 10;`。判据：高频更新非索引列的大表若 `hot_pct < 50%`，将表 `fillfactor` 调至 `80–85` 留出页内冗余槽位，并删掉无人使用的冗余二级索引。
- [ ] **8. 核算 B+Tree 热叶子集缓存命中率**：MySQL 核对 `1 - Innodb_buffer_pool_reads / Innodb_buffer_pool_read_requests`；PostgreSQL 核对 `pg_statio_user_tables` 块命中率（配合 `python3 tools/arith.py btree` 核算内部页与磁盘读 IOPS）。判据：在线 OLTP 缓冲池命中率跌破 `95%` 且伴随磁盘随机读 `r/s` 大幅上升时，排查缺失索引引发的全表扫描污染或扩容内存缓冲池。
- [ ] **9. 盯防 RocksDB `L0` 文件堆积与写停顿水位**：检索 RocksDB `LOG` 或 Prometheus 指标 `rocksdb_num_files_at_level0`、`rocksdb_compaction_pending_bytes` 与 `stall_micros`。判据：`L0` 文件数常态应 `< 8`；一旦逼近 `L0 >= 20`（减速线）或 `36`（停写线），立即上调 `max_background_jobs`（如 `4 → 12`）、检查磁盘带宽是否被旁路备份抢占，并对批量导数客户端启用限流。
- [ ] **10. 按业务读写画像复核 LSM 合并策略与 SSD 寿命余量**：用 `python3 tools/arith.py lsm_waf 4 10 1` 与 `iostat` 实际写字节比值测算真实 WAF，并查 `smartctl -a` 的 `Percentage Used`。判据：纯追加时序/日志负载若误用默认 Leveled 跑出 `> 25x` WAF，切换为 Universal/FIFO Compaction 或确认 `level_compaction_dynamic_level_bytes=true`（RocksDB `8.4` 起默认开启，主要控制空间放大）；大 Value（`> 4 KiB`）开启 `BlobDB` 键值分离；Tiered 策略下磁盘空闲空间不应低于 `50%`。
- [ ] **11. 为点查密集型 LSM 配齐 `10 bits` Bloom 过滤器并钉住索引块**：核查 RocksDB `OPTIONS` 文件中 `filter_policy=bloomfilter:10` 及 `rocksdb.bloom.filter.useful` 命中计数。判据：存在大量空键点查（如防重校验、缓存穿透）的列族应开启 `10 bits/key` 全文件/分块 Bloom（省掉 `99%` 不存在键读盘），并开启 `pin_l0_filter_and_index_blocks_in_cache=true`。
- [ ] **12. 统一启用 `O_DIRECT` 并清退超内存 `mmap` 映射**：核查 MySQL `@@innodb_flush_method = O_DIRECT`、RocksDB `use_direct_io_for_flush_and_compaction = true` 且 `allow_mmap_reads = false`。判据：自管缓冲池实例不宜混用大内存 `Buffered I/O`（防 `2x` 双重缓存与内核回写卡顿），工作集超出可用内存 `80%` 的节点不要启用 `mmap`（防 `TLB Shootdown` 使吞吐比 `O_DIRECT` 差 `2–20` 倍及坏块 `SIGBUS` 杀库）。

## 延伸阅读

- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：在槽位页与 Undo/堆多版本物理布局之上，拆解 Read View 快照可见性、Next-Key 间隙锁死锁与长事务锁住旧版本引发的空间膨胀。
- 📎 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：深入展开 `L0 >= 20` 写停顿平抑、PostgreSQL 20 亿事务 ID 冻结紧急抢救与 Purge 滞后治理。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：顺着 WAL LSN 与页面 Checksum 往下，核算物理备份拉取与百 GiB 日志重放的真实 `RTO/RPO`。
- 📎 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：剖析采用写时拷贝（CoW）B+Tree + `mmap` 的嵌入式引擎 BoltDB 为何能在 `8 GiB` 小配额下安全运作及其碎片压缩边界。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md)：将单机双 `1` 组提交延伸至跨机半同步复制与并行回放。
- 📎 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：汇总本篇 `btree`、`lsm_waf`、`wal_sync`、`bloom` 四套算式及适用前提。
- 📎 兄弟系列 [`SRE-System`](https://zyaochen.github.io/sre-system/)：Linux VFS 页缓存回写水位（`dirty_ratio`）、`io_uring`、NVMe FTL 垃圾回收与 `TLB Shootdown` 微架构原理见该书存储与内存卷。

## 参考文献

[1] Douglas Comer. The Ubiquitous B-Tree (ACM Computing Surveys, 1979) [https://doi.org/10.1145/356770.356776](https://doi.org/10.1145/356770.356776)

[2] Goetz Graefe. Modern B-Tree Techniques (Foundations and Trends in Databases, 2011) [https://doi.org/10.1561/1900000028](https://doi.org/10.1561/1900000028)

[3] Oracle Corporation. MySQL 8.4 Reference Manual: 17.6 InnoDB On-Disk Structures (incl. 17.6.2.2 The Physical Structure of an InnoDB Index, 17.6.4 Doublewrite Buffer) (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-on-disk-structures.html)

[4] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: 65.6. Database Page Layout (2024) [https://www.postgresql.org/docs/17/storage-page-layout.html](https://www.postgresql.org/docs/17/storage-page-layout.html)

[5] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Chapter 28. Reliability and the Write-Ahead Log (2024) [https://www.postgresql.org/docs/17/wal.html](https://www.postgresql.org/docs/17/wal.html)

[6] K. Davis, B. Peabody & P. Leach. RFC 9562: Universally Unique IDentifiers (UUIDs) (IETF, 2024) [https://datatracker.ietf.org/doc/html/rfc9562](https://datatracker.ietf.org/doc/html/rfc9562)

[7] Patrick O'Neil, Edward Cheng, Dieter Gawlick & Elizabeth O'Neil. The Log-Structured Merge-Tree (LSM-Tree) (Acta Informatica, 1996) [https://doi.org/10.1007/s002360050048](https://doi.org/10.1007/s002360050048)

[8] Meta Platforms. RocksDB Wiki: RocksDB Overview, MemTable, Leveled Compaction & BlockBasedTable (2024) [https://github.com/facebook/rocksdb/wiki/RocksDB-Overview](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview)

[9] Burton H. Bloom. Space/Time Trade-offs in Hash Coding with Allowable Errors (Communications of the ACM, 1970) [https://doi.org/10.1145/362686.362692](https://doi.org/10.1145/362686.362692)

[10] Manos Athanassoulis, Michael S. Kester, Lukas M. Maas, Radu Stoica, Stratos Idreos, Anastasia Ailamaki & Mark Callaghan. Designing Access Methods: The RUM Conjecture (EDBT, 2016) [https://doi.org/10.5441/002/edbt.2016.42](https://doi.org/10.5441/002/edbt.2016.42)

[11] Siying Dong, Andrew Kryczka, Yanqin Jin & Michael Stumm. RocksDB: Evolution of Development Priorities in a Key-Value Store Serving Large-Scale Applications (ACM Transactions on Storage, 2021) [https://doi.org/10.1145/3483840](https://doi.org/10.1145/3483840)

[12] Niv Dayan, Manos Athanassoulis & Stratos Idreos. Monkey: Optimal Navigable Key-Value Store (ACM SIGMOD, 2017) [https://doi.org/10.1145/3035918.3064054](https://doi.org/10.1145/3035918.3064054)

[13] Lanyue Lu, Thanumalayan Sankaranarayana Pillai, Andrea C. Arpaci-Dusseau & Remzi H. Arpaci-Dusseau. WiscKey: Separating Keys from Values in SSD-Conscious Storage (USENIX FAST, 2016) [https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu](https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu)

[14] C. Mohan, Don Haderle, Bruce Lindsay, Hamid Pirahesh & Peter Schwarz. ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging (ACM TODS, 1992) [https://doi.org/10.1145/128765.128770](https://doi.org/10.1145/128765.128770)

[15] Oracle Corporation. MySQL 8.4 Reference Manual: 17.14 InnoDB Startup Options and System Variables (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html)

[16] Thanumalayan Sankaranarayana Pillai, Vijay Chidambaram, Ramnatthan Alagappan, Samer Al-Kiswany, Andrea C. Arpaci-Dusseau & Remzi H. Arpaci-Dusseau. All File Systems Are Not Created Equal: On the Complexity of Crafting Crash-Consistent Applications (USENIX OSDI, 2014) [https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai)

[17] Mai Zheng, Joseph Tucek, Feng Qin & Mark Lillibridge. Understanding the Robustness of SSDs under Power Fault (USENIX FAST, 2013) [https://www.usenix.org/conference/fast13/technical-sessions/presentation/zheng](https://www.usenix.org/conference/fast13/technical-sessions/presentation/zheng)

[18] Andrew Crotty, Viktor Leis & Andrew Pavlo. Are You Sure You Want to Use MMAP in Your Database Management System? (CIDR, 2022) [https://db.cs.cmu.edu/mmap-cidr2022/](https://db.cs.cmu.edu/mmap-cidr2022/)

[19] Anthony Rebello, Yuvraj Patel, Ramnatthan Alagappan, Andrea C. Arpaci-Dusseau & Remzi H. Arpaci-Dusseau. Can Applications Recover from fsync Failures? (USENIX ATC, 2020) [https://www.usenix.org/conference/atc20/presentation/rebello](https://www.usenix.org/conference/atc20/presentation/rebello)

[20] Jonathan Corbet. PostgreSQL's fsync() Surprise (LWN.net, 2018) [https://lwn.net/Articles/752063/](https://lwn.net/Articles/752063/)

[21] Evan Klitzke. Why Uber Engineering Switched from Postgres to MySQL (Uber Engineering Blog, 2016; Wayback archive) [https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/](https://web.archive.org/web/20220629064234/https://eng.uber.com/postgres-to-mysql-migration/)

[22] Meta Platforms. RocksDB Wiki: Write Stalls (2024) [https://github.com/facebook/rocksdb/wiki/Write-Stalls](https://github.com/facebook/rocksdb/wiki/Write-Stalls)

[23] Linux man-pages Project. fsync(2) & fdatasync(2) — Synchronize a File's In-Core State with Storage Device (2024) [https://man7.org/linux/man-pages/man2/fsync.2.html](https://man7.org/linux/man-pages/man2/fsync.2.html)

[24] PostgreSQL Wiki. Fsync Errors (2019) [https://wiki.postgresql.org/wiki/Fsync_Errors](https://wiki.postgresql.org/wiki/Fsync_Errors)

[25] Oracle Corporation. MySQL 8.4 Reference Manual: 7.4.4 The Binary Log (2024) [https://dev.mysql.com/doc/refman/8.4/en/binary-log.html](https://dev.mysql.com/doc/refman/8.4/en/binary-log.html)

[26] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: 65.7. Heap-Only Tuples (HOT) (2024) [https://www.postgresql.org/docs/17/storage-hot.html](https://www.postgresql.org/docs/17/storage-hot.html)

[27] Meta Platforms. RocksDB Wiki: Block Cache (2024) [https://github.com/facebook/rocksdb/wiki/Block-Cache](https://github.com/facebook/rocksdb/wiki/Block-Cache)

---

[目录](./README.md) · 下一篇：[DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)
