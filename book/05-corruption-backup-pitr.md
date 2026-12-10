# DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术

> **一句话**：硬件 RAID 与同城主从复制只能抵御整盘断电或单机宕机——它们拦不住固件丢失写与潜伏坏扇区引发的静默位衰减，也会在 `10 ms` 内把 `DROP TABLE` 同步到所有高可用从库，更挡不住生产凭证泄露后的连环删备；唯有打通端到端校验和、物理热备加连续日志、延迟复制截停、跨账号 WORM 合规锁与周级自动恢复沙箱，才能把 RPO 与 RTO 变成可复算的工程上界。
>
> 🎯 **这篇文档解决什么问题**：线上数据损毁常见的三类盲区是——关闭引擎页校验裸跑，等到 `48 TB` 阵列重建撞上 `97.85%` 概率的不可恢复读错误或固件丢失写时，脏页早已污染历史备份；TB 级核心库仍依赖 `mysqldump` / `pg_dump`，做时间点恢复（PITR）时被 `30–80 MiB/s` 回灌吞吐或 `16 MiB/s` 单线程冷读 WAL 回放拖进近 `7` 小时停机；备份与生产共用云账号凭证且从不演练，事故现场才发现备份桶被清空或归档全是 `0 B` 空文件。本篇从位衰减概率算术、父指针哈希树、物理热备与卷快照契约，推演到三阶段 PITR 回放加速、延迟备库截停与防勒索不可变架构。
>
> 使用方式：第 1 章核算扫盘误码率并拆解页内校验与 ZFS 父指针哈希树；第 2 章对比逻辑导出、物理热备与卷快照及云盘懒加载陷阱；第 3 章推导三阶段 PITR 收敛方程，给出 `recovery_prefetch`、延迟备库 `3600 s` 截停与 ROW Binlog 闪回实操；第 4 章建立跨账号 WORM 合规锁与周级沙箱验收；第 5 章复盘 GitLab 与 Atlassian 两起数据恢复案例。线上应急请直翻第 6 章执行 12 步清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **RAID 与实时主从复制不等于备份，`48 TB` 全盘重建在 $`10^{-14}`$ 误码率下有 `97.85%` 概率撞上坏扇区**。按泊松误码模型复算（`tools/arith.py bitrot 48 14`），按 $`10^{-14}`$ 规格上限，阵列扫过 `48 TB` 期望遭遇 `3.840` 次不可恢复读错误（URE），生产环境里潜伏扇区错误与校验和失配也确实大量存在 [[1]](https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf) [[2]](https://dl.acm.org/doi/10.1145/1254882.1254917)；同城高可用从库则会在 `10 ms` 内同步执行误敲的 `DROP TABLE`。
- **页内 `CRC32C` 能抓撕裂写与位翻转，但漏检固件“丢失写”，需靠父指针哈希树或后台 Scrub 兜底**。固件谎报刷盘成功却在盘片留下旧页（`LSN=100`）时，旧页头尾与 `CRC32C` 依然合法；OpenZFS 将 `256-bit` 校验和存入父块指针（`blkptr`）并收敛至 `Uberblock`，读取时立即识破过期旧块并从镜像副本在线自愈 [[3]](https://www.usenix.org/legacy/events/fast10/tech/full_papers/zhang.pdf) [[4]](https://openzfs.github.io/openzfs-docs/Basic%20Concepts/Checksums.html)。
- **TB 级实例应用“物理热备 + 连续 WAL/Binlog 归档”，逻辑导出仅适合 `< 100 GiB` 小库或跨版本迁移**。`mysqldump` / `pg_dump` 回灌吞吐仅 `30–80 MiB/s` 且长快照阻塞 MVCC 回收；`Percona XtraBackup 8.0` 与 `pgBackRest` 按原始页流并行拉取达 `500–2000 MiB/s` [[9]](https://docs.percona.com/percona-xtrabackup/8.0/how-xtrabackup-works.html) [[10]](https://pgbackrest.org/user-guide.html)，`10 TiB+` 实例叠加云盘快照应用 FSR 或全盘预热消除懒加载冷读毛刺 [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/initalize-volume.html)。
- **开启并行预取可将 `2048 GiB` 库 RTO 从串行 `409.6 min` 压至 `117.0 min`**。在 `512 MiB/s` 快照拉取、`128 GiB` 待回放 WAL 与 `8 MiB/s` 增量写入下，单线程冷读回放（`16 MiB/s`）会卡在 `8192 s` 回放加 `12288 s` 追平；开启 `recovery_prefetch` 推上 `64 MiB/s` 后总 RTO 收敛至 `117.0 min` [[11]](https://www.postgresql.org/docs/17/continuous-archiving.html) [[14]](https://www.postgresql.org/docs/17/runtime-config-wal.html)；滞后 `3600 s` 的延迟备库更可将单表误删缩短为分钟级截停 [[15]](https://dev.mysql.com/doc/refman/8.0/en/replication-delayed.html)。
- **未经跨账号 WORM 锁死与周级恢复沙箱验证的备份等同于零备份**。归档应单向投递至独立云账号并开启保留期 `30` 天的 S3 Object Lock `Compliance` 合规锁与独立 KMS 密钥 [[18]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html) [[20]](https://doi.org/10.6028/NIST.SP.800-209)，每周自动拉起实测 RTO 并完成全表行数 `100%` 对账。

本文对应全书四个数据维度中的持久与事务（端到端页校验和、模糊热备前滚契约，承接 [DATA-01](./01-btree-lsm-wal.md) 与 [DATA-02](./02-mvcc-locks-isolation.md)）与分片与恢复（PITR RTO 核算、延迟备库截停与不可变防毁），关联后台回收冻结（见 [DATA-03](./03-compaction-gc-stall.md)）及主从高可用与纠删码重建（见 [DATA-10](./10-mysql-pg-replication-ha.md)、[DATA-13](./13-multi-region-data-reconcile.md)、[DATA-18](./18-object-storage-ec-cache.md)）。通用事故指挥与密钥体系见 [`SRE-RunBook`](https://zyaochen.github.io/sre-runbook/) 与 [`SRE-Security`](https://zyaochen.github.io/sre-security/)。

![端到端校验和、连续归档与对象锁闭合三类数据防线](assets/05-corruption-backup-pitr/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 静默损坏与校验和 | 磁盘未报 SMART 故障，为何读出乱码或索引错乱？ | 泊松 URE 方程、页内 `CRC32C`、ZFS 父指针哈希 | `arith.py bitrot`、`pg_checksums`、`zpool scrub` |
| 第 2 章 · 三类备份机制解剖 | 为何 TB 级库不宜靠 `pg_dump`？云盘快照挂载后为何卡顿？ | XtraBackup Redo 跟读、并行归档、EBS 懒加载水合 | `xtrabackup --prepare`、`pgBackRest`、FSR / `fio` |
| 第 3 章 · PITR 算术与误删闪回 | 快照 `1` 小时拉完，为何 WAL 回放与追平卡了近 `6` 小时？ | 三阶段 PITR 方程、`recovery_prefetch`、延迟备库 | `arith.py pitr`、`SQL_BEFORE_GTIDS`、Binlog 闪回 |
| 第 4 章 · 防勒索与自动演练 | 生产凭证泄露如何保住备份？怎样杜绝 `0 B` 假备份？ | 跨账号只追加写、WORM `Compliance` 锁、沙箱对账 | S3 Object Lock、Vault Lock、`amcheck` |
| 第 5–6 章 · 案例复盘与 Runbook | 遇坏块、误敲 `DROP` 或整库损毁，前 `5` 分钟怎么分流？ | GitLab / Atlassian 复盘、三路恢复决策树 | 停自动选主、停 Purge/Vacuum、12 步应急单 |

## 第 1 章 · 静默数据损坏（Silent Data Corruption）与端到端校验和：从位衰减算术到父指针哈希树

硬件 RAID-10 或云盘三副本只负责“盘片离线时不断服”，并不核验“盘上读出的字节是否被篡改”——关闭引擎页校验换取 `2%` CPU 余量的做法，往往要等到全备报错 `invalid page in block` 或错误账户余额流入下游时才付出代价。

### 1.1 为什么硬件冗余挡不住静默损坏：存储栈的四类物理失真

Bairavasundaram 等人在 FAST 2008 追踪了超过 `150` 万块磁盘 `41` 个月的生产数据，记录到逾 `400,000` 次存储块校验和失配 [[1]](https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf)；结合潜伏扇区错误（LSE）统计 [[2]](https://dl.acm.org/doi/10.1145/1254882.1254917) 与大规模多核 CPU 静默计算错误（SDC）实证 [[8]](https://dl.acm.org/doi/10.1145/3458336.3465297)，存储栈随时暴露在四类物理失真之下：

1. **位衰减与潜伏扇区错误（Bit Rot & LSE）**：磁介质退磁或 NAND 浮栅电荷泄漏引发比特翻转；冷数据页长期不被读取，扇区 ECC 无法及时纠偏而恶化为不可恢复读错误（URE），直到数月后全量备份或 RAID 重建扫盘时集中暴露 [[2]](https://dl.acm.org/doi/10.1145/1254882.1254917)。
2. **撕裂写（Torn Write）**：InnoDB `16 KiB` 页或 PostgreSQL `8 KiB` 页跨多个 `4 KiB` 物理扇区，掉电崩溃会留下半新半旧拼凑页（防护见 [DATA-01](./01-btree-lsm-wal.md) 的 Doublewrite Buffer 与 `full_page_writes`）[[6]](https://dev.mysql.com/doc/refman/8.0/en/innodb-disk-io.html)。
3. **迷途写（Misdirected Write）**：HBA 固件缺陷、DMA 越界或 SSD FTL 映射表错乱把数据块写到错误物理 LBA，既砸坏邻居页又令目标块停在旧值 [[1]](https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf)。
4. **丢失写（Lost Write / Phantom Write）**：盘控固件向内核谎报 `fsync` 成功却静默丢弃写入，盘片原样保留旧页 [[1]](https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf) [[3]](https://www.usenix.org/legacy/events/fast10/tech/full_papers/zhang.pdf)；此外无 ECC 内存路径或故障 CPU 核心还会在算校验和之前篡改内存页 [[8]](https://dl.acm.org/doi/10.1145/3458336.3465297)。

### 1.2 大容量阵列全盘扫描的泊松算术：`48 TB` 重建为何 `97.85%` 必遇坏扇区

部分桌面级 SATA 盘规格书标不可恢复读错误上限为每 $`10^{14}`$ 比特 `1` 次（下文记作 BER $`10^{-14}`$），Seagate Exos 这类近线企业盘（SATA 与 SAS 版相同）标每 $`10^{15}`$ 比特 `1` 个扇区 [[26]](https://www.seagate.com/www-content/datasheets/pdfs/3-5-barracudaDS1900-11-1806US-en_US.pdf) [[27]](https://www.seagate.com/content/dam/seagate/migrated-assets/www-content/datasheets/pdfs/exos-x18-channel-DS2045-4-2106US-en_US.pdf)。两者都是厂商规格上限（Max），不是实测平均值，下面的泊松算术给出的是按规格上限推算的最坏情形。记全量顺序扫描的十进制数据量为 $`C_{\text{TB}}`$（`1 TB` = $`8 \times 10^{12}`$ 比特），误码率为 $`10^{-k}`$，则泊松分布下期望 URE 次数 $`\lambda`$ 与至少撞上 `1` 次 URE 的概率（对应 `tools/arith.py bitrot`）为：

$$N_{\text{bits}} = 8 \times 10^{12} \cdot C_{\text{TB}}, \qquad \lambda = N_{\text{bits}} \times 10^{-k}, \qquad P(\text{URE} \ge 1) = 1 - e^{-\lambda}$$

用 `tools/arith.py bitrot` 复算 `4 TB`、`12 TB`、`24 TB`、`48 TB`、`96 TB` 五档扫描量下的遇错率：

```bash
$ for tb in 4 12 24 48 96; do printf "SATA 10^-14 | %2d TB -> " "$tb"; python3 tools/arith.py bitrot "$tb" 14; done
SATA 10^-14 |  4 TB -> expected UREs 0.320, P(>=1 URE) 27.39%
SATA 10^-14 | 12 TB -> expected UREs 0.960, P(>=1 URE) 61.71%
SATA 10^-14 | 24 TB -> expected UREs 1.920, P(>=1 URE) 85.34%
SATA 10^-14 | 48 TB -> expected UREs 3.840, P(>=1 URE) 97.85%
SATA 10^-14 | 96 TB -> expected UREs 7.680, P(>=1 URE) 99.95%

$ for tb in 4 12 24 48 96; do printf "NVMe 10^-15 | %2d TB -> " "$tb"; python3 tools/arith.py bitrot "$tb" 15; done
NVMe 10^-15 |  4 TB -> expected UREs 0.032, P(>=1 URE) 3.15%
NVMe 10^-15 | 12 TB -> expected UREs 0.096, P(>=1 URE) 9.15%
NVMe 10^-15 | 24 TB -> expected UREs 0.192, P(>=1 URE) 17.47%
NVMe 10^-15 | 48 TB -> expected UREs 0.384, P(>=1 URE) 31.89%
NVMe 10^-15 | 96 TB -> expected UREs 0.768, P(>=1 URE) 53.61%
```

![全盘重建扫过 48 TB 时，10^-14 误码率下遇错率达 97.85%](assets/05-corruption-backup-pitr/fig-02.svg)

按规格上限推算，算例足以说明大容量单校验 RAID-5 风险过高：`4 × 16 TB` 阵列坏 `1` 盘后重建须读满其余 `3` 盘共 `48 TB`，若按 $`10^{-14}`$ 计遇错概率达 `97.85%`（`96 TB` 达 `99.95%`），单校验条带遇错即发生重建击穿（Puncture）；即便按 `16 TB` 级近线企业盘实际标称的 $`10^{-15}`$ 计，`48 TB` 与 `96 TB` 扫盘遇错率仍有 `31.89%` 与 `53.61%`。生产存储应采用双校验（RAID-6 / RAID-Z2 或三副本，见 [DATA-18](./18-object-storage-ec-cache.md)）并配齐周期后台 Scrub 巡检，趁冗余完好时主动扫除潜伏坏扇区。

### 1.3 页内自校验 vs 父指针哈希树：InnoDB、PostgreSQL、RocksDB 与 OpenZFS

主流引擎与文件系统在三个层次部署端到端校验：

1. **InnoDB 页头页尾 LSN + 硬件 `CRC32C`**：`16 KiB` 页头与 `8 B` 页尾同时记录 LSN 抓撕裂写，MySQL 8.0 默认 `innodb_checksum_algorithm = crc32`，每次写脏页时算、每次读盘时校验，离线备份包还可用 `innochecksum` 逐页扫描文件完整性 [[25]](https://dev.mysql.com/doc/refman/8.0/en/innodb-parameters.html)。
2. **PostgreSQL `data_checksums`、`pg_verifybackup` 与 `amcheck`**：`8 KiB` 页头 `pd_checksum` 存放 SIMD 加速 `16-bit` FNV-1a 校验和（存量库可在维护窗用 `pg_checksums --enable` 开启，避免常开 `zero_damaged_pages = on` 静默抹空坏页）[[5]](https://www.postgresql.org/docs/17/checksums.html)；PostgreSQL `13+` 的 `pg_basebackup` 默认会生成记录逐文件校验和（默认 `CRC32C`，可用 `--manifest-checksums=SHA256` 换成 SHA-256）与所需 WAL 起止区间的 `backup_manifest`，供 `pg_verifybackup` 在不拉起实例的前提下独立核验备份完整性 [[24]](https://www.postgresql.org/docs/17/app-pgbasebackup.html)；配合官方 `amcheck` 扩展 `bt_index_parent_check()` 核验 B+Tree 左右链表有序性与父子键边界（它加 `ShareLock`，期间挡住写入），可捕获内存踩踏或 glibc 排序规则升级导致的逻辑索引错乱 [[23]](https://www.postgresql.org/docs/17/amcheck.html)。
3. **RocksDB 三级校验交接（Checksum Handoff）**：SSTable 块启用 `kXXH3` / `kCRC32c`，文件级开启 `Full File Checksum` 防备份传输损坏，写入路径可设 `WriteOptions::protection_bytes_per_key = 8`（默认 `0` 关闭，目前只支持 `0` 和 `8`）为每条 KV 附带 `8 B` 保护信息，在写入批次进入 MemTable 的路上拦截 CPU/内存位翻转 [[7]](https://github.com/facebook/rocksdb/wiki/Full-File-Checksum-and-Checksum-Handoff) [[8]](https://dl.acm.org/doi/10.1145/3458336.3465297)。

但页内自校验（Self-verifying Block）把校验码与数据存在同一物理页内，原理上无法识破固件丢失写 [[3]](https://www.usenix.org/legacy/events/fast10/tech/full_papers/zhang.pdf)：

![ZFS 把校验和存在父块指针中，单靠页内校验漏检丢失写](assets/05-corruption-backup-pitr/fig-03.svg)

- **页内自校验盲区（上路）**：引擎写入新页 `LSN=200`，固件发生丢失写使盘片留住旧页 `LSN=100`；再次读出时旧页头尾与旧 `CRC32C` 完全自洽，引擎静默吐出回退脏数据。
- **OpenZFS 父指针 Merkle 树（下路）**：ZFS 写时拷贝写入新块 `v2`，将 `256-bit` 校验和存入父块指针 `blkptr` 并递归收敛至根 `Uberblock` [[3]](https://www.usenix.org/legacy/events/fast10/tech/full_papers/zhang.pdf) [[4]](https://openzfs.github.io/openzfs-docs/Basic%20Concepts/Checksums.html)。若固件漏写返回旧块 `v1`，父指针中的 `v2` `256-bit` 哈希当场对比失配，自动从镜像盘拉取正确块完成在线自愈（Self-Healing）。

```bash
# PostgreSQL 页校验状态查询、amcheck 在线索引核验与离线全盘页校验
psql -X -c "SHOW data_checksums; SELECT datname, checksum_failures FROM pg_stat_database;"
psql -X -d prod -c "CREATE EXTENSION IF NOT EXISTS amcheck;
SELECT bt_index_check(indexrelid, true) FROM pg_index WHERE indrelid='public.orders'::regclass AND indisvalid;"
pg_checksums --check --pgdata=/var/lib/postgresql/17/main --progress
zpool scrub tank_pgdata && zpool status -v tank_pgdata
```

## 第 2 章 · 逻辑导出、物理热备与存储卷快照：TB 级实例的备份机制解剖

把百 `GiB` 小库的逻辑导出脚本照搬到 `2 TiB` 核心库，是线上 RTO 违约的头号诱因。

### 2.1 逻辑备份（`mysqldump` / `pg_dump`）的三道硬天花板

当实例超过 `100 GiB` 时，`mysqldump --single-transaction` 与 `pg_dump` 同时撞上三道边界：

1. **恢复吞吐仅 `30–80 MiB/s`**：回灌必须重走 SQL 解析与全部二级索引 B+Tree 随机分裂维护（见 [DATA-01](./01-btree-lsm-wal.md)），`2048 GiB` 实例恢复动辄耗费 `7–20` 小时。
2. **长快照阻塞 MVCC 回收与 MDL 冲突**：数小时导出死死钉住全局最早活跃快照，阻塞 Purge / Vacuum 引发多倍表膨胀（见 [DATA-02](./02-mvcc-locks-isolation.md)、[DATA-03](./03-compaction-gc-stall.md)），遇并发 `ALTER TABLE` 还会触发 MDL 锁等待链（见 [DATA-11](./11-sharding-online-ddl.md)）。
3. **版本失配让备份静默失败**：GitLab.com 的定时任务在应用服务器上用 `9.2` 版 `pg_dump` 导出 `9.6` 的库，`pg_dump` 报错退出，失败告警邮件又被收件方拒收，直到出事才发现 S3 桶里没有备份 [[21]](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/)。同类管道 `pg_dump prod | gzip > out.sql.gz` 不加 `set -o pipefail` 时，脚本退出码只取 `gzip` 的 `0`，只留下几十字节的空压缩包。

### 2.2 物理热备（Percona XtraBackup `8.0` / `pgBackRest` / `WAL-G`）的模糊拷贝契约

`100 GiB – 10 TiB` 核心库标准方案是物理热备 + 连续日志归档 [[9]](https://docs.percona.com/percona-xtrabackup/8.0/how-xtrabackup-works.html) [[10]](https://pgbackrest.org/user-guide.html) [[13]](https://github.com/wal-g/wal-g)，直接并行流式读写原始数据页，恢复吞吐达 `500–2000 MiB/s`。在线拷贝期间前台持续刷脏，拷出的物理文件呈前后不一致的“模糊状态（Fuzzy Copy）”，其字节级一致性由引擎自身的 ARIES 崩溃前滚契约保证：

- **Percona XtraBackup `8.0`** [[9]](https://docs.percona.com/percona-xtrabackup/8.0/how-xtrabackup-works.html)：`--backup` 启动时记录 `from_lsn` 并拉起后台线程实时跟读拷贝新增 Redo Log，主线程并行拷贝 `.ibd` 文件；实例只有 InnoDB 表时直接从 `performance_schema.log_status` 取一致的 Binlog 坐标与 `to_lsn`，不加备份锁也不用 `FLUSH TABLES WITH READ LOCK`，有 MyISAM 等非 InnoDB 表时才在拷完 InnoDB 后用 `LOCK INSTANCE FOR BACKUP` 这类备份锁拷贝它们（带 `--slave-info` 时 MySQL 8.0 仍需 `FLUSH TABLES WITH READ LOCK`）；随后 `--prepare` 阶段重放 `from_lsn -> to_lsn` Redo 将模糊页统一前滚补齐，最后回滚未提交事务。
- **PostgreSQL `pgBackRest` / `WAL-G`** [[10]](https://pgbackrest.org/user-guide.html) [[11]](https://www.postgresql.org/docs/17/continuous-archiving.html)：`pg_backup_start()` 触发检查点钉住起始 LSN，并靠 `full_page_writes = on` 免疫拷贝期撕裂写，`pg_backup_stop()` 返回 `backup_label` 内容、由备份工具写入备份根目录；恢复时重放归档 WAL 跨过结束位点即可对外服务。注意防范 `archive_command` 反噬主库：归档目标故障返回非零码时 PG 会拒绝回收旧 WAL，数小时即可写满 `pg_wal` 致主库 `PANIC` 停机，应监控 `pg_stat_archiver.failed_count` 并配置 `pgBackRest --archive-async` 队列上限 [[10]](https://pgbackrest.org/user-guide.html)。

### 2.3 存储卷写时拷贝快照（EBS / ZFS Snapshot）与云盘懒加载冷读毛刺

`10 TiB+` 超大库宜采用块存储 CoW 快照（AWS EBS / ZFS Snapshot）叠连续 WAL，实现零引擎遍历与秒级挂载 [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/initalize-volume.html)。

![TB 级实例须用物理热备加连续日志，逻辑导出回灌过慢](assets/05-corruption-backup-pitr/fig-04.svg)

但云盘快照存在懒加载（Lazy Loading）冷读毛刺 [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/initalize-volume.html)：从 S3 快照秒级新建的 EBS 卷挂载时物理块尚未水合（Unhydrated），首次读到的块要先从 S3 拉下来，初始化期间 I/O 延迟升高、性能下降（AWS 写明 Provisioned IOPS SSD 卷此时可能跌到预期性能的 `50%` 以下）。切流前应对基线快照启用 Fast Snapshot Restore（FSR），或挂载后立即用 `fio` 多队列顺序通读全盘水合：

```bash
sudo fio --filename=/dev/nvme1n1 --rw=read --bs=128k \
         --iodepth=32 --ioengine=libaio --direct=1 --name=ebs-hydrate --numjobs=4
```

## 第 3 章 · PITR 时间点恢复算术与日志回放加速：为什么快照拉得快却卡在回放与追平

恢复现场常见的容量误判是只用“快照体积 ÷ 网卡带宽”估算 RTO：以为 `2048 GiB` 快照按 `512 MiB/s` 专线吞吐 `68` 分钟就能上线，结果进入 WAL 回放后吞吐降至 `16 MiB/s`，叠加增量日志积压，把 `1` 小时预期拖成近 `7` 小时停机。

### 3.1 三阶段 PITR RTO 收敛方程：快照拉取、日志回放与增量追平

完整的物理快照 + 日志时间点恢复（或新备库重搭追平切流）由三阶段串联而成（对应 `tools/arith.py pitr`）。记快照体积为 $`S_{\text{snap}}`$（`GiB`）、拉取解压速率为 $`v_{\text{restore}}`$（`MiB/s`）、待回放历史日志量为 $`S_{\text{wal}}`$（`GiB`）、引擎日志重放速率为 $`v_{\text{replay}}`$（`MiB/s`）、恢复期间上游持续产生的新日志速率为 $`v_{\text{ingest}}`$（`MiB/s`，纯停写离线恢复取 `0`）：

$$T_{\text{restore}} = \frac{1024 \cdot S_{\text{snap}}}{v_{\text{restore}}}, \qquad T_{\text{replay}} = \frac{1024 \cdot S_{\text{wal}}}{v_{\text{replay}}}$$

在 $`T_{\text{restore}} + T_{\text{replay}}`$ 期间新积压的日志需靠净速率差 $`v_{\text{replay}} - v_{\text{ingest}}`$ 追平（收敛判据为 $`v_{\text{replay}} > v_{\text{ingest}}`$）：

$$T_{\text{catchup}} = \frac{(T_{\text{restore}} + T_{\text{replay}}) \cdot v_{\text{ingest}}}{v_{\text{replay}} - v_{\text{ingest}}}, \qquad \text{RTO} = \frac{T_{\text{restore}} + T_{\text{replay}} + T_{\text{catchup}}}{60}\text{ (min)}$$

用 `tools/arith.py pitr` 对照 `2048 GiB` 库（拉取 `512 MiB/s`、待回放 WAL `128 GiB`、增量写入 `8 MiB/s`）在并行预取（`64 MiB/s`）与串行冷读（`16 MiB/s`）下的耗时：

```bash
$ python3 tools/arith.py pitr 2048 512 128 64 8
restore 4096 s + replay 2048 s + catch-up 878 s = RTO 117.0 min
$ python3 tools/arith.py pitr 2048 512 128 16 8
restore 4096 s + replay 8192 s + catch-up 12288 s = RTO 409.6 min
```

![2048 GiB 库恢复需 117.0 分钟，单线程回放拖至 409.6 分钟](assets/05-corruption-backup-pitr/fig-05.svg)

两套方案拉取快照均占 `4096 s`（`0`–`68.3 min`）；随后并行预取（`64 MiB/s`）仅花 `2048 s`（至 `102.4 min`）回放完 `128 GiB` WAL，并以 $`64 - 8 = 56\text{ MiB/s}`$ 净速率在 `878 s` 内追平增量，总 RTO `117.0 min`。而串行冷读（`16 MiB/s`）历史回放拖至 `8192 s`（`204.8 min`），且因净追赶速率仅剩 $`16 - 8 = 8\text{ MiB/s}`$，增量追平延长至 `12288 s`，总 RTO 升至 `409.6 min`。

### 3.2 为什么冷启动的 WAL 回放可能只有 `16 MiB/s`（算例假设值）：冷缓冲池缺页与 `recovery_prefetch`

新拉起的恢复实例 `shared_buffers` 全空，单线程 `startup` 恢复进程按 LSN 顺序重放时，每触碰一个未缓存 `8 KiB` 页就触发 `IODEPTH = 1` 的同步随机读阻塞（`120 μs` 延迟下每秒仅约 `8,300` 次缺页）；叠加串行 `restore_command` 逐段拉取 `16 MiB` WAL 的 HTTP 空泡，吞吐受限在 `10–20 MiB/s`。破局应打通三项开关 [[10]](https://pgbackrest.org/user-guide.html) [[11]](https://www.postgresql.org/docs/17/continuous-archiving.html) [[14]](https://www.postgresql.org/docs/17/runtime-config-wal.html)：

- **确认并调大恢复预取（PostgreSQL `15+` `recovery_prefetch`）** [[14]](https://www.postgresql.org/docs/17/runtime-config-wal.html)：`recovery_prefetch` 默认 `try`，在提供 `posix_fadvise` 的系统（如 Linux）上已经开启；显式设 `recovery_prefetch = on` 并把 `wal_decode_buffer_size`（默认 `512kB`）调到 `'512MB'`、`maintenance_io_concurrency` 调到 `128`，让它提前解码更远的 WAL 块号并批量异步预读，将 NVMe 队列深度拉满至 `64–128`。
- **多进程异步预拉取归档段与增量块校验恢复** [[10]](https://pgbackrest.org/user-guide.html) [[13]](https://github.com/wal-g/wal-g)：启用 `pgBackRest` `--archive-async --process-max=8`（或 `WALG_DOWNLOAD_CONCURRENCY=8`）提前把数十个 WAL 段并发缓存至本地磁盘；对已有旧数据目录的故障节点重搭时叠加 `pgbackrest restore --delta`，通过逐文件 SHA-1 哈希与备份清单比对，只重新拉取哈希不符的文件，省去数 TiB 未变静态冷表的重复网络传输与 NVMe 擦写损耗。
- **拉大恢复期检查点间隔**：临时设 `max_wal_size = '64GB'`、`checkpoint_timeout = '30min'` 减少刷脏争抢；MySQL 追赶场景同步开启 `replica_parallel_workers = 16` 与 `WRITESET`。

```ini
# postgresql.auto.conf —— 2 TiB 实例并行预取 PITR 配置
shared_buffers = '64GB'
maintenance_io_concurrency = 128
recovery_prefetch = on
wal_decode_buffer_size = '512MB'
max_wal_size = '64GB'
checkpoint_timeout = '30min'
restore_command = 'pgbackrest --stanza=prod --archive-async --process-max=8 archive-get %f "%p"'
recovery_target_time = '2026-12-03 14:29:58+08'
recovery_target_action = 'promote'
```

### 3.3 逻辑误删止血捷径：延迟复制备库（`3600 s` 时间窗）与 ROW Binlog 闪回

同城 HA 从库在 `< 10 ms` 内就会同步执行主库误敲的 `DROP TABLE orders`（见 [DATA-10](./10-mysql-pg-replication-ha.md)）。要把单表误删从整库 `117.0 min` PITR 降为分钟级恢复，需预置两道防线：

1. **延迟复制备库（Delayed Replica）** [[15]](https://dev.mysql.com/doc/refman/8.0/en/replication-delayed.html)：配置 MySQL `SOURCE_DELAY = 3600`（或 PG `recovery_min_apply_delay = '3600s'`），I/O 线程实时收齐 Relay Log 保零 RPO，SQL 线程滞后 `3600 s`。

![延迟备库卡住 3600 秒时间窗，把整库恢复缩短为精准截停](assets/05-corruption-backup-pitr/fig-06.svg)

如上图所示：`t=0 s` 主库误敲 `DROP TABLE orders`（`GTID :900`），同城 HA 从库 `10 ms` 内同步删表；`t=180 s` 告警触发，DBA 在延迟备库执行 `STOP REPLICA SQL_THREAD`，保住剩余 `3420 s` 缓冲窗与完好 `orders` 表；随后执行 `START REPLICA UNTIL SQL_BEFORE_GTIDS='...:900'` 追齐至前置事务 `:899` 停机 [[15]](https://dev.mysql.com/doc/refman/8.0/en/replication-delayed.html)（PostgreSQL 同理通过 `pg_waldump` 定位误删事务号后设 `recovery_target_xid` 与 `recovery_target_inclusive = false`，恰好停在破坏事务提交前夕 [[11]](https://www.postgresql.org/docs/17/continuous-archiving.html)），最后用 InnoDB 可传输表空间（`FLUSH TABLES orders FOR EXPORT` + `IMPORT TABLESPACE`）[[16]](https://dev.mysql.com/doc/refman/8.0/en/innodb-table-import.html) 数分钟内物理回灌主库：

```sql
STOP REPLICA SQL_THREAD;
CHANGE REPLICATION SOURCE TO SOURCE_DELAY = 0; -- 否则 UNTIL 之前的事务仍要各自等满 3600 s 才回放
START REPLICA UNTIL SQL_BEFORE_GTIDS = '3E11FA47-71CA-11E1-9E33-C80AA9429562:900';
FLUSH TABLES prod.orders FOR EXPORT; -- 拷贝 orders.ibd/.cfg 回主库 IMPORT TABLESPACE
UNLOCK TABLES;
```

2. **ROW Binlog 逆向闪回（Flashback）** [[17]](https://mariadb.com/docs/server/server-management/server-monitoring-logs/binary-log/flashback)：针对无 DDL 的误 `DELETE`/`UPDATE`，在开启 `binlog_format = ROW` 与 `binlog_row_image = FULL` 前提下，用 `mariadb-binlog --flashback` 或 `binlog2sql` 将事件逆序排列并翻转 `Delete_rows` ↔ `Write_rows`、互换 `Update_rows` 前后镜像秒级补偿。注意物理边界：`DROP TABLE` 与 `TRUNCATE TABLE` 在 Binlog 中仅记录一条元数据语句而不写逐行前镜像，无法走日志逆向闪回，只能依赖延迟备库截停或物理 PITR。PostgreSQL 无原生逻辑逆向日志，误删第一秒应执行 `ALTER TABLE public.orders SET (autovacuum_enabled = false);` 暂停单表 Vacuum，防止后台清理擦除尚未物理回收的旧堆元组。

## 第 4 章 · 防勒索不可变备份架构与自动化恢复演练闭环

### 4.1 跨账号隔离、WORM 合规锁与独立 KMS：切断生产凭证连环删备路径

若生产主机或云账号管理员凭证泄露且对备份桶拥有删除权限，攻击者或故障清理脚本会一并清空生产库与历史备份。遵循 NIST SP 800-209 [[20]](https://doi.org/10.6028/NIST.SP.800-209) 与云存储安全规范 [[18]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html) [[19]](https://docs.aws.amazon.com/aws-backup/latest/devguide/vault-lock.html)，核心库应落地五步防毁架构：

![跨账号拉取加 WORM 合规锁切断生产凭证连环毁备路径](assets/05-corruption-backup-pitr/fig-07.svg)

1. **生产加密归档**：流式上传并设 `archive_timeout = 60s`，控住 `RPO <= 60 s`。
2. **跨号单向投递**：归档至独立备份云账号，生产角色不配置 `s3:DeleteObject` 与版本删除权限。
3. **WORM 合规锁死**：开启 S3 Object Lock `Compliance` 合规模式（或 AWS Backup Vault Lock）锁死保留期 `30` 天——区别于管理员可绕过的 `Governance` 模式，`Compliance` 锁期内即便 Root 账号亦不可删除或缩短保留期 [[18]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html) [[19]](https://docs.aws.amazon.com/aws-backup/latest/devguide/vault-lock.html)。
4. **独立 KMS 密钥**：使用备份账号独立托管的 KMS CMK 加密，阻断生产密钥被吊销或计划删除引发的加密勒索连坐 [[20]](https://doi.org/10.6028/NIST.SP.800-209)。
5. **周级沙箱演练**：每周自动拉起隔离沙箱实测端到端 RTO 并跑全表行数 `100%` 校验：核对归档体积无 `0 B` 突变与 WAL 零断档、实测恢复耗时低于 `117.0 min` 预算红线、离线 `pg_checksums --check` 加在线 `amcheck` 零坏块 [[5]](https://www.postgresql.org/docs/17/checksums.html) [[23]](https://www.postgresql.org/docs/17/amcheck.html)，以及业务高水位时间戳偏差 `<= 60 s`。

## 第 5 章 · 两起数据损毁与恢复故障复盘

### 5.1 【公开事故】GitLab 2017 年 1 月 31 日删库事故：五道备份机制无一可用，只能退回六小时前的快照

2017 年 1 月 31 日 GitLab.com 公开复盘展示了未经自动恢复演练的五路冗余在出事时无一可用、最终只能退回 `6 h` 前快照 [[21]](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/)：

![GitLab 2017 删库事故中五道备份机制无一可用，只能退回六小时前的快照](assets/05-corruption-backup-pitr/fig-08.svg)

- **`17:20 UTC`**：预发布测试偶然打下一份 LVM 快照（正常周期 `24 h`），距事故发生提前 `6 h`；
- **`22:00 UTC`**：垃圾账号写入撑高负载，主库已删掉从库还需要的 WAL 段，从库 `db2` 落后约 `4 GB` 断链停摆（`21:00 UTC` 是数据库写入卡死）；
- **`23:27 UTC`**：工程师重搭 `db2` 失败后欲清空目录，误在生产主库 `db1` 上删除数据目录，一两秒后发现并终止时约 `300 GB` 数据仅剩约 `4.5 GB`；
- **删库之后**：排查发现五路备份全部不可用——`pg_dump` 因客户端 `9.2` 与服务端 `9.6` 版本失配报错退出、只留下几字节的文件（告警邮件因 DMARC 拒收）、异地 `S3` 空桶、Azure 磁盘快照没给数据库服务器开启、`db2` 已被清空；
- **`次日 18:14`**：靠 `6 h` 前测试快照历经约 `18 h` 停机拉起恢复，丢失约 `5000` 个项目与部分 Issue 变更 [[21]](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/)。

### 5.2 【公开事故】Atlassian 2022 年 4 月多租户误删与存储车队静默损坏教训

2022 年 4 月 5 日，Atlassian 删除已并入 Jira Service Management 的旧版 Insight 应用时，脚本里填的是整个站点的 ID 而不是应用 ID，`07:38`–`08:01 UTC` 间删掉 `883` 个站点（`775` 家客户；事发时初估约 `400` 家）[[22]](https://www.atlassian.com/blog/announcements/post-incident-review-april-2022-outage)。数据库有保留 `30` 天、可按时间点恢复的备份，但每个数据存储里混着多个客户的数据，被删的只是仍在服务其他客户的存储中的一部分，不能整库回滚，只能从备份里逐块抽取回灌；当时只具备恢复单个站点的能力，第一套恢复流程约 `70` 步、要把旧站点标识重新映射到新的 `cloudId`，部分客户停摆最长 `14` 天 [[22]](https://www.atlassian.com/blog/announcements/post-incident-review-april-2022-outage)（分片与多租户隔离见 [DATA-11](./11-sharding-online-ddl.md)）。同时，FAST 2008 存储栈实证记录了大量潜伏的校验和失配 [[1]](https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf)，RocksDB 也提供整文件校验和防备份传输损坏 [[7]](https://github.com/facebook/rocksdb/wiki/Full-File-Checksum-and-Checksum-Handoff)。由此推断：若不开启引擎页校验与备份整文件校验，损坏页可能一直潜伏到超出 `30` 天这类保留窗，干净的旧备份届时已被轮转淘汰。

## 第 6 章 · Runbook：静默损坏、逻辑误删与整库 PITR 12 步应急清单

遇到 `checksum mismatch` 报错、误执行 `DROP` / 无条件 `DELETE` 或整库损毁时，切勿盲目重启主库、触发自动选主或放任后台 Vacuum/Purge 擦除现场证据。按下图决策树与 12 步清单处置：

![按单页损坏、表级误删与整库灾难三路分流线上恢复决策](assets/05-corruption-backup-pitr/fig-09.svg)

- [ ] **1. 30 秒内冻结自动选主与后台清理**：挂起 Orchestrator / Patroni 自动切换；误删行立即在 PG 执行 `ALTER TABLE <tbl> SET (autovacuum_enabled = false);`（MySQL 发布版没有暂停 Purge 的开关，`innodb_purge_stop_now` 只在调试构建里存在，误删行直接走延迟备库或 Binlog 闪回）。阈值：`60 s` 内锁住现场。动作：按单页坏块（2–4 步）、表级误删（5–7 步）或整库灾难（8–11 步）分流。
- [ ] **2. 定界物理坏块范围**：PG 查 `pg_stat_database.checksum_failures` 与 `dmesg`；MySQL 查错误日志损坏页号。阈值：确认是否仅局限在少数孤立页。动作：纯二级索引损坏执行 `REINDEX INDEX CONCURRENTLY`，避免开启 `zero_damaged_pages = on` 抹空堆页。
- [ ] **3. 镜像 Scrub 自愈或切健康副本**：ZFS 底层执行 `zpool scrub <pool>`。阈值：`CKSUM` 修复归零且无不可恢复错。动作：普通文件系统核验 HA 从库对应页完好后平滑切主，下线坏盘重搭。
- [ ] **4. 全库页校验与索引结构核验**：PG 在线跑 `amcheck` `bt_index_check()`（只加 `AccessShareLock`；`bt_index_parent_check()` 会加 `ShareLock` 挡住写入，放到备库或维护窗）、停机跑 `pg_checksums --check`；MySQL 跑 `innochecksum`。阈值：`data_checksums = on`、`crc32` 开启，失配数为 `0`。动作：未开校验的老库借滚动搭新从库补齐。
- [ ] **5. `3600 s` 窗内急停延迟备库并截停前置 GTID**：误 `DROP` 在 `3600 s` 内时登录延迟备库敲 `STOP REPLICA SQL_THREAD;`。阈值：剩余缓冲窗 `> 0 s`。动作：定位目标 GTID `:N`，执行 `START REPLICA UNTIL SQL_BEFORE_GTIDS='<uuid>:N';` 追齐至 `:N-1`。
- [ ] **6. 可传输表空间单表回灌**：对截停备库执行 `FLUSH TABLES <tbl> FOR EXPORT;`。阈值：物理拷贝吞吐 `>= 500 MiB/s`。动作：主库建空表 `DISCARD TABLESPACE` 后拷入 `.ibd`/`.cfg` 执行 `IMPORT TABLESPACE`（多租户库按 `tenant_id` 选择性回灌，避免整库回滚）。
- [ ] **7. ROW Binlog 逆向闪回补偿**：无 DDL 的误 `DELETE`/`UPDATE` 核查 `binlog_row_image`。阈值：`ROW` + `FULL`。动作：用 `mariadb-binlog --flashback` 逆序生成补偿流，沙箱验行数后分批回放。
- [ ] **8. `arith.py pitr` 复算并开启并行预取**：运行 `python3 tools/arith.py pitr <snap> <restore> <wal> <replay> <ingest>`。阈值：确保 $`v_{\text{replay}} \ge 8 \times v_{\text{ingest}}`$，把 `2048 GiB` 库 RTO 压在 `117.0 min` 内（只有 `4` 倍时 RTO 为 `182.0 min`）。动作：开启 `recovery_prefetch = on`、`wal_decode_buffer_size = '512MB'` 与 `pgBackRest --archive-async --process-max=8`。
- [ ] **9. 消除云盘快照懒加载冷读毛刺**：检查新挂载 EBS 快照卷水合状态。阈值：随机读 p99 `<= 2 ms`。动作：核心快照预开 FSR；未开 FSR 卷执行 `fio --rw=read --bs=128k --iodepth=32` 全盘顺序读预热。
- [ ] **10. 监控 WAL 归档防写满 `pg_wal`**：巡检 `pg_stat_archiver.failed_count` 与备份脚本 `set -euo pipefail`。阈值：失败数 `== 0`、`RPO <= 60 s`、`pg_wal` 使用率 `< 70%`，杜绝 `0 B` 假备份。动作：配异步归档队列上限保护主库。
- [ ] **11. 审计跨账号 WORM 合规锁与独立 KMS**：核查备份桶策略与锁模式。阈值：生产角色 `DeleteObject` 权限为 `0`，Object Lock 为 `Compliance` 锁死 `>= 30` 天，绑定备份账号独立 KMS 密钥。动作：补齐 Vault Lock 切断连环删备路径。
- [ ] **12. 切流前 `100%` 对账与重打基线全备**：执行恢复验收套件。阈值：页校验失配 `== 0`、核心表行数与总额 `100%` 吻合、业务时间戳偏差 `<= 60 s`。动作：只读验证通过后切入读写，并立即重打一份物理全备更新基线。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：理解 Doublewrite、`full_page_writes` 防撕裂写机制及逻辑回灌重建二级索引的写放大代价。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：排查长备份快照诱发的表膨胀及误删后冻结 Vacuum/Purge 的底层原理。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md)：掌握 GTID 无损选主与延迟复制备库的拓扑协同。
- 📎 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：跨机房多活与局部恢复后的准实时流式对账与差异修复。
- 📎 [DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md)：从单阵列泊松误码推广至百 PB 对象存储 `RS(8+4)` 纠删码重建带宽与持久性推导。
- 📎 [DATA-21｜索引｜数据面排障 Runbook 总表与公开数据事故案例库](./21-data-runbook-index.md) 与 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：汇总 `bitrot` 与 `pitr` 公式适用边界与故障案例索引。
- 📎 [FAC-13｜硬件故障率](https://zyaochen.github.io/sre-facility/13-hardware-failure-rates/)（SRE-Facility）：磁盘 AFR、DRAM 错误与故障率统计口径

## 参考文献

[1] Lakshmi N. Bairavasundaram, Garth R. Goodson, Bianca Schroeder, Andrea C. Arpaci-Dusseau & Remzi H. Arpaci-Dusseau. An Analysis of Data Corruption in the Storage Stack (USENIX FAST, 2008) [https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf](https://www.usenix.org/legacy/events/fast08/tech/full_papers/bairavasundaram/bairavasundaram.pdf)

[2] Lakshmi N. Bairavasundaram, Garth R. Goodson, Shankar Pasupathy & Jiri Schindler. An Analysis of Latent Sector Errors in Disk Drives (ACM SIGMETRICS, 2007) [https://dl.acm.org/doi/10.1145/1254882.1254917](https://dl.acm.org/doi/10.1145/1254882.1254917)

[3] Yupu Zhang, Abhishek Rajimwale, Andrea C. Arpaci-Dusseau & Remzi H. Arpaci-Dusseau. End-to-End Data Integrity for File Systems: A ZFS Case Study (USENIX FAST, 2010) [https://www.usenix.org/legacy/events/fast10/tech/full_papers/zhang.pdf](https://www.usenix.org/legacy/events/fast10/tech/full_papers/zhang.pdf)

[4] OpenZFS Project. OpenZFS Documentation: Checksums (2024) [https://openzfs.github.io/openzfs-docs/Basic%20Concepts/Checksums.html](https://openzfs.github.io/openzfs-docs/Basic%20Concepts/Checksums.html)

[5] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Data Checksums (2024) [https://www.postgresql.org/docs/17/checksums.html](https://www.postgresql.org/docs/17/checksums.html)

[6] Oracle Corporation. MySQL 8.0 Reference Manual: InnoDB Disk I/O (2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-disk-io.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-disk-io.html)

[7] Meta RocksDB Team. RocksDB Wiki: Full File Checksum and Checksum Handoff (2024) [https://github.com/facebook/rocksdb/wiki/Full-File-Checksum-and-Checksum-Handoff](https://github.com/facebook/rocksdb/wiki/Full-File-Checksum-and-Checksum-Handoff)

[8] Peter H. Hochschild, Paul Turner, Jeffrey C. Mogul, Rama Govindaraju, Parthasarathy Ranganathan, David E. Culler & Amin Vahdat. Cores That Don't Count (ACM SIGOPS HotOS XVIII, 2021) [https://dl.acm.org/doi/10.1145/3458336.3465297](https://dl.acm.org/doi/10.1145/3458336.3465297)

[9] Percona LLC. Percona XtraBackup 8.0 Documentation: How Percona XtraBackup Works (2024) [https://docs.percona.com/percona-xtrabackup/8.0/how-xtrabackup-works.html](https://docs.percona.com/percona-xtrabackup/8.0/how-xtrabackup-works.html)

[10] pgBackRest Project. pgBackRest User Guide (2024) [https://pgbackrest.org/user-guide.html](https://pgbackrest.org/user-guide.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Continuous Archiving and Point-in-Time Recovery (PITR) (2024) [https://www.postgresql.org/docs/17/continuous-archiving.html](https://www.postgresql.org/docs/17/continuous-archiving.html)

[12] Amazon Web Services. Amazon EBS User Guide: Initialize Amazon EBS Volumes (2024) [https://docs.aws.amazon.com/ebs/latest/userguide/initalize-volume.html](https://docs.aws.amazon.com/ebs/latest/userguide/initalize-volume.html)

[13] WAL-G Project. WAL-G Archival and Restoration Tool (2024) [https://github.com/wal-g/wal-g](https://github.com/wal-g/wal-g)

[14] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Write-Ahead Log Configuration (2024) [https://www.postgresql.org/docs/17/runtime-config-wal.html](https://www.postgresql.org/docs/17/runtime-config-wal.html)

[15] Oracle Corporation. MySQL 8.0 Reference Manual: Delayed Replication (2024) [https://dev.mysql.com/doc/refman/8.0/en/replication-delayed.html](https://dev.mysql.com/doc/refman/8.0/en/replication-delayed.html)

[16] Oracle Corporation. MySQL 8.0 Reference Manual: Copying Tablespaces to Another Instance (2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-table-import.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-table-import.html)

[17] MariaDB Documentation. Flashback (2024) [https://mariadb.com/docs/server/server-management/server-monitoring-logs/binary-log/flashback](https://mariadb.com/docs/server/server-management/server-monitoring-logs/binary-log/flashback)

[18] Amazon Web Services. Amazon S3 User Guide: Locking Objects with Object Lock (2024) [https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html)

[19] Amazon Web Services. AWS Backup Developer Guide: AWS Backup Vault Lock (2024) [https://docs.aws.amazon.com/aws-backup/latest/devguide/vault-lock.html](https://docs.aws.amazon.com/aws-backup/latest/devguide/vault-lock.html)

[20] Ramaswamy Chandramouli & Doron Pinhas. NIST Special Publication 800-209: Security Guidelines for Storage Infrastructure (NIST, 2020) [https://doi.org/10.6028/NIST.SP.800-209](https://doi.org/10.6028/NIST.SP.800-209)

[21] GitLab Infrastructure Team. Postmortem of Database Outage of January 31 (GitLab Blog, 2017) [https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/)

[22] Sri Viswanath. Post-Incident Review on the Atlassian April 2022 Outage (Atlassian Blog, 2022-04-29) [https://www.atlassian.com/blog/announcements/post-incident-review-april-2022-outage](https://www.atlassian.com/blog/announcements/post-incident-review-april-2022-outage)

[23] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: amcheck (2024) [https://www.postgresql.org/docs/17/amcheck.html](https://www.postgresql.org/docs/17/amcheck.html)

[24] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: pg_basebackup (2024) [https://www.postgresql.org/docs/17/app-pgbasebackup.html](https://www.postgresql.org/docs/17/app-pgbasebackup.html)

[25] Oracle Corporation. MySQL 8.0 Reference Manual: InnoDB Startup Options and System Variables (2024) [https://dev.mysql.com/doc/refman/8.0/en/innodb-parameters.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-parameters.html)

[26] Seagate Technology. BarraCuda 3.5 HDD Data Sheet (DS1900.11, 2018) [https://www.seagate.com/www-content/datasheets/pdfs/3-5-barracudaDS1900-11-1806US-en_US.pdf](https://www.seagate.com/www-content/datasheets/pdfs/3-5-barracudaDS1900-11-1806US-en_US.pdf)

[27] Seagate Technology. Exos X18 Data Sheet (DS2045.4, 2021) [https://www.seagate.com/content/dam/seagate/migrated-assets/www-content/datasheets/pdfs/exos-x18-channel-DS2045-4-2106US-en_US.pdf](https://www.seagate.com/content/dam/seagate/migrated-assets/www-content/datasheets/pdfs/exos-x18-channel-DS2045-4-2106US-en_US.pdf)

---

上一篇：[DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md) · [目录](./README.md) · 下一篇：[DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md)