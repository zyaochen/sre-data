# DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库

> **一句话**：本卷将全书 `22` 篇正文（`DATA-01`–`20` 与扩展专题 `DATA-23`、`DATA-24`）底层机制与专篇检查项收拢为三份值班案头工具：前 `60 s` 零写副作用只读分流法与八大高危禁令、贯通四维与五层底座的全书 `264` 项正文（含本卷与算术卷共 `288` 项）双向检索主索引，以及覆盖有状态数据面典型模式的故障案例库。
>
> 🎯 **这篇文档解决什么问题**：无状态节点故障重启即可自愈，而有状态数据面一旦在凌晨处置失当，代价往往是双主脑裂或不可逆丢数——未隔离旧主（Fencing）即强行提拔从库、误删后未在 `30 s` 内停掉 `autovacuum` / Purge、在线对 Redis 敲 `KEYS *` 或在主库裸跑无超时 `ALTER TABLE`，都会把局部毛刺放大为长时间中断。面对 `DATA-01`–`DATA-20` 与 `DATA-23`–`24` 共 `22` 篇正文、`264` 项检查（全书 `288` 项），本卷打通 `5` 分钟内从告警表征直达首选只读探针与量化阈值的最短路径。
>
> 使用方式：第 1 章给出 `0-60 s` 六组只读探针、`0-30 min` 时序矩阵与八大禁令；第 2 章按四个维度与每篇首查索引全部 `22` 篇正文检查；第 3 章拆解六大反直觉症状；第 4–5 章按触发与放大机理归档 `18` 例经典数据故障案例与四象限防线（无主仲裁与流处理派生数据新增案例见 `DATA-23`、`DATA-24` 第 5 章）；第 6 章给出 `12` 项季度审计总门禁。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **有状态排障第一准则是「前 `60 s` 零写副作用保现场，`30 s` 内先停自动破坏源再谈恢复」**。未核清旧主是否只读断网前不强切；遭遇误删或坏块报错时，须在 `30 s` 内挂起自动选主器与后台物理回收（`autovacuum`、InnoDB Purge、Compaction），守住旧 MVCC 版本与快照窗口。
- **全书 `288` 项检查（正文 `264` 项 + 索引卷 `24` 项）收敛于四个数据维度**：持久与事务（刷盘边界、MVCC 隔离与校验和）、复制与共识（法定人数 $`R+W>N`$、无主仲裁/因果序、租约与防脑裂）、吞吐与放大（写放大停顿、连接池排队、流处理检查点背压与缓存穿透）及分片与恢复（热键拆片、无锁 DDL、PITR 与跨区对账）。
- **六大反直觉症状均由排队非线性发散、多版本水位越界或页缓存冷热反转驱动**。盘利用率 `< 40%` 却周期写跌零多卡在 RocksDB `L0 >= 20` 停顿或 `XID` 逼近 $`2^{31}`$；QPS 未涨连接池却 `100%` 耗尽多源于计划跳变或未设 `lock_timeout=2s` 的 DDL 锁链；积压越追越慢则是跌出页缓存窗口变冷盘读。
- **`18` 例数据故障揭示：把 `43 s` 闪断或单条慢查询拖成跨天中断的是「亚稳态重试」与「未经演练的恢复链路」**。从 GitLab `2017` 误删库暴露 `5` 套备份失效（`18.0 h`）、GitHub `2018` 跨区切主数据分叉后降级 `24.2 h`（`1451 min`）到 Atlassian `2022` 级联误删恢复 `14` 天（`336.0 h` / `20160 min`），须靠容量算术门禁与季度盲测回放阻断级联放大。

| 章 | 解决的值班与工程问题 | 核心产出资产 |
|---|---|---|
| 第 1 章 | 前 `60 s` 敲哪 `6` 组只读探针？`0-30 min` 如何止血？哪些命令禁止触碰？ | `0-60 s` 分流图、`0-30 min` 时序表、八大高危排障红线表 |
| 第 2 章 | `DATA-01`–`DATA-20` 共 `240` 项检查（全书 `264` 项）怎样秒级检索？ | 四维检查簇主表、`20` 篇五层首查命令与量化阈值总表 |
| 第 3 章 | 六大反直觉数据面症状怎样两步锁定引擎队列与协议状态？ | 六大症状反向定界树、只读诊断命令与机理拆解 |
| 第 4 章 | `18` 例有状态数据故障案例与模式（`2013`–`2024`）如何触发与治理？ | `18` 例故障技术档案（触发源、放大链与防线） |
| 第 5 章 | 瞬态抖动如何经亚稳态放大？真实 `RTO` 跨度与四象限防线如何部署？ | 亚稳态时序图、`RTO` 对数对比图、四象限防御矩阵 |
| 第 6 章 | 怎样将事故教训固化为季度容灾审计、备份盲测与变更准入门禁？ | 五步防御闭环、`12` 项有状态数据面全局审计 Runbook |

---

## 第 1 章 · 值班现场黄金五分钟数据面定界法（按时序分流与八大高危禁令）

未摸清锁等待根会话、WAL 刷盘水位与副本 GTID/LSN 差距前，任何重启实例、强行切主或清缓存动作都会引发长时间崩溃恢复或双主脑裂。

### 1.1 前 `60 s` 零写副作用只读探针六件套

接到告警后前 `60` 秒按 `6` 个 `10 s` 窗口依次读取内存视图与协议状态 [[1]](https://www.postgresql.org/docs/17/monitoring-stats.html) [[2]](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-lock-tables.html)，全程零写盘、零表锁、开销 `< 1%`：

![前 60 秒敲完 6 组只读探针，零写副作用完成四维分流](assets/21-data-runbook-index/fig-01.svg)

```bash
# [0-10 s] 连接与存活池：查活跃等待事件分布，核对池饱和度是否 > 80%
$ psql -Atc "SELECT state, wait_event_type, wait_event, count(*) FROM pg_stat_activity GROUP BY 1,2,3 ORDER BY 4 DESC LIMIT 8;"
# [10-20 s] 锁树与快照年龄：抓 Root Blocker 根会话，核 XID 年龄与最老长事务
$ psql -Atc "SELECT pid, pg_blocking_pids(pid), now()-xact_start, left(query,50) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid))>0 LIMIT 5;"
$ psql -Atc "SELECT datname, age(datfrozenxid) FROM pg_database ORDER BY 2 DESC LIMIT 3;"
# [20-30 s] 复制与法定人数：查主从 LSN/GTID 延迟，核 Raft Term 与 Kafka ISR 水位
$ psql -Atc "SELECT application_name, sync_state, pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) FROM pg_stat_replication;"
$ etcdctl endpoint status -w table && kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions | head -n 5
# [30-40 s] 刷盘与合并停顿：核 WAL fsync p99 延迟、RocksDB L0 >= 20 停顿与脏页墙
$ iostat -xz 1 2 && grep -E "Stalling|Stopping" /data/rocksdb/LOG 2>/dev/null | tail -n 5
# [40-50 s] 缓存与消费积压：核 Redis 命中率跌破 95% 穿透与慢日志（禁敲 KEYS *）
$ redis-cli INFO stats | grep -E "keyspace_hits|keyspace_misses|latest_fork_usec" && redis-cli SLOWLOG GET 5
# [50-60 s] 坏块与配额告警：抓 checksum 失败、etcd NOSPACE 锁死与对象网关 503
$ psql -Atc "SELECT datname, checksum_failures FROM pg_stat_database WHERE checksum_failures > 0;" && etcdctl alarm list
```

六步判读要点：
1. **`0-10 s`（连接与存活池）**：活跃会话超过池上限 `80%`（本书经验阈值；池大小起点可参照 [[5]](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing) 的 `核数 × 2 + 有效磁盘数` 公式）时看等待类：`CPU/IO` 查慢查询；`Lock` 转第 `2` 步拆锁树；`ClientRead` 伴 `idle in transaction` 系事务内嵌同步 RPC。
2. **`10-20 s`（锁树与快照年龄）**：只抓 `pg_blocking_pids` 或 `sys.schema_table_lock_waits` 顶端的 Root Blocker；`age(datfrozenxid)` 超 `15 亿` 即应按事故处理：PostgreSQL 在距回卷不足 `300 万` 个事务时拒绝分配新 XID [[7]](https://www.postgresql.org/docs/17/routine-vacuuming.html)，此时余量约 `6.4 亿`。
3. **`20-30 s`（复制与法定人数）**：切主前核从库延迟、MySQL `Rpl_semi_sync_source_status`、Raft `Term` 增速与 Kafka `UnderReplicated` 分区。
4. **`30-40 s`（刷盘与合并停顿）**：`w_await > 10 ms` 或 etcd `fsync p99 > 20 ms` 会制造慢盘伪分区；RocksDB 默认 `L0 >= 20` 限速、`L0 >= 36` 停写（默认值见 [`advanced_options.h`](https://github.com/meta/rocksdb/blob/main/include/rocksdb/advanced_options.h)，机制见 [[3]](https://github.com/meta/rocksdb/wiki/Write-Stalls)） 表明 Compaction 欠债。
5. **`40-50 s`（缓存与消费积压）**：命中率从 `99.5%` 跌破 `95%` 即令源库流量上升 `10x`；`latest_fork_usec > 50,000` 查宿主机 THP 与 CoW。
6. **`50-60 s`（坏块与配额告警）**：`checksum_failures > 0` 确认静默损坏；`alarm:NOSPACE` 表明 etcd 触及 `--quota-backend-bytes` 配额（默认 `2 GiB`，官方建议最大 `8 GiB`），进入只接受读与删除的维护模式 [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)；对象网关报 HTTP `503` 直指单前缀超限 [[27]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)。

### 1.2 按值班排障时序划分的三阶段止血矩阵（`0-30 min`）

| 值班时序窗口 | 核心目标 | 标准动作（按故障分支） | 硬判据与升级条件 |
|---|---|---|---|
| `T + 0~1 min`（只读定界） | 零副作用保现场 | 跑完 `6` 组只读探针；留存 `pg_stat_activity` / `INNODB STATUS` / `endpoint status` 快照 | 禁重启主库、禁清页缓存、禁盲改路由 |
| `T + 1~5 min`（冻结破坏源） | 阻断覆写与重试风暴 | ① 误删/坏块：`30 s` 内停选主器，关 `autovacuum` 或开 `innodb_purge_stop_now=ON`；② 锁链/慢 SQL：杀根阻塞会话，按指纹熔断慢 SQL；③ etcd 锁死：跑 `compact` + 逐台 `defrag` + `alarm disarm` | 杀根会话 `15 s` 内连接应回落 `< 60%`；若无退避重试冲顶，立即在代理层限流摘除异常调用方 |
| `T + 5~15 min`（切换裁决） | 明确 `RPO` 下恢复读写 | ① 真死机：旧主 STONITH 或设 `super_read_only=ON` 后核 GTID 零差距切主；② 跨区分区：仅多数派侧可写，少数派侧降只读；③ 缓存击穿：开 Singleflight 或陈旧缓存兜底 | 半同步退化且从库滞后时，无业务签署有损切主授权（`RPO > 0`）严禁强切 |
| `T + 15~30 min`（回放对账） | 独立环境恢复核平 | 用 `arith.py pitr` 算 `RTO`，在全新隔离实例回放至误删前 `1` 个 LSN/GTID 后回迁；启动实时对账 | 切回常态前确认延迟 `< 1 s`、死信归零、跨区对账差异清零 |

### 1.3 有状态数据面绝对禁止误敲的八大高危排障红线

![高危排障动作会引爆脑裂或永久丢数，须严守只读与隔离护栏](assets/21-data-runbook-index/fig-02.svg)

| 红线 | 严禁误敲的高危动作 | 损毁与放大机理 | 零丢数标准方案 |
|---|---|---|---|
| 1 | 未 Fencing 旧主强行提拔从库，或开 Kafka `unclean` 选主 | 旧主残余写入致双主冲突；非 ISR 选主截断未同步已提交消息 | 先 STONITH 或设 `super_read_only=1` + 吊销租约，补齐 Relay Log 再切（[DATA-10](./10-mysql-pg-replication-ha.md)、[DATA-16](./16-kafka-pulsar-log-stream.md)） |
| 2 | 误删后未停后台回收，或直接在原盘重启/追平延迟从库 | `autovacuum` / Purge 数分钟擦除旧版本，延迟从库追平即同步清空 | `30 s` 内停清理、停延迟从库 `SQL_THREAD` 并锁对象存储快照（[DATA-05](./05-corruption-backup-pitr.md)） |
| 3 | 在线对 Redis 敲 `KEYS *` / `FLUSHALL` 或写高峰跑 `BGSAVE` | `KEYS *` 冻结单线程数百毫秒；未关 THP 时 `fork` CoW 翻倍触发 OOM | 改用 `SCAN COUNT 200`；从库低峰快照并关宿主机 THP（[DATA-14](./14-redis-cache-anomalies.md)） |
| 4 | 连接池打满时在线将 `max_connections` 翻 `5`–`10` 倍 | 数千线程争抢底层 Latch 致上下文切换吃光 CPU、TPS 归零 | 锁紧后端池上限，前置 PgBouncer / ProxySQL / Vitess 事务级复用（[DATA-04](./04-pool-slowquery-overload.md)） |
| 5 | 高峰期不设锁超时裸跑 `ALTER TABLE` / 非并发建索引 | 排他 MDL 锁被前方慢查询挡住后会拦死后方全部普通读写 | 前置 `SET lock_timeout = '2s'`（`lock_timeout=2s`）；大表走 `gh-ost` 或 `CONCURRENTLY`（[DATA-11](./11-sharding-online-ddl.md)） |
| 6 | etcd `NOSPACE` 或满盘时手删 `*.wal`、`pg_wal` 或 `.sst` | 撕裂日志连续 LSN 与 Raft 状态机，实例崩溃无法重启入群 | etcd 走 `compact` + `defrag`；PG 删僵尸复制槽或清外部归档（[DATA-08](./08-etcd-zk-controlplane.md)） |
| 7 | 全量 `FLUSHDB` 清缓存，或高峰期不限速跑 `pg_basebackup` | 命中率归零令十倍回源打穿主库；无流控拉快照打爆主库磁盘网卡 | 差异键限速失效配 Lease；从对象快照重搭或加 `--max-rate=100M`（[DATA-15](./15-cache-db-consistency.md)） |
| 8 | 遇坏块盲开 `zero_damaged_pages = on` 继续对外服务 | 损坏的 `8 KiB` 页被清零刷盘，把可恢复记录抹成永久空洞 | 摘除坏块节点保现场；索引坏跑 `REINDEX CONCURRENTLY`，表坏切完好从库（[DATA-05](./05-corruption-backup-pitr.md)） |

---

## 第 2 章 · 全书 20 篇 `240` 项 Runbook 四维主索引与每篇首查总表（`DATA-01`–`DATA-20`）

全书 `20` 篇正文每篇收尾含 `12` 项检查（共 `240` 项），叠本卷第 6 章 `12` 项季度审计门禁与 [DATA-22](./22-data-arithmetic.md) 的 `12` 项算术门禁，合计 `264` 项：

![全书 20 篇 240 项检查按五层架构收敛至四个数据维度](assets/21-data-runbook-index/fig-03.svg)

### 2.1 按四个数据维度归拢全书 `240` 项专篇检查簇

| 数据维度 | 统辖篇目（`240` 项） | 关键防线检查簇 | 核心红线指标 | `arith.py` 算子 |
|---|---|---|---|---|
| 持久与事务 | 主辖 `01/02/05/09`（`48` 项），含 `08/15` | 双 `1` 与 `synchronous_commit`；双写防半页；根阻塞锁树；孤立 `2PC` 清理；Outbox 幂等与 `CRC32C` | 账务落盘 `RPO = 0`；锁超时 `<= 2 s`；悬挂 `XA > 60 s` 为 `0`；`checksum_failures == 0` | `wal_sync`、`mvcc_bloat`、`bitrot` |
| 复制与共识 | 主辖 `06/07/08/10/15/16`（`72` 项），含 `12/13` | Raft `Pre-Vote` / `ReadIndex`；NTP 误差界与 Fencing；etcd `8 GiB` 配额压缩；半同步 GTID；Kafka 禁脏选主；缓存 CAS/Lease | 同城 `fsync p99 <= 10 ms`；NTP 偏移 `< 5 ms`；etcd `< 85%` 配额；`unclean = false` | `quorum`、`raft_lease`、`etcd_quota`、`repl_lag` |
| 吞吐与放大 | 主辖 `03/04/14/17/19`（`60` 项），含 `01/20` | RocksDB `L0` 停顿；PG `XID` 冻结；Erlang-C 池容量；Redis 关 THP 防 CoW；CH Part 与 ES 分片控堆；湖仓小文件合并 | `L0 < 20`；`XID < 5 亿`；池利用率 `<= 75%`；Redis 指令 `< 1,000 us`；`data_time < 5%` | `btree`、`lsm_waf`、`pool`、`bloom`、`cache_miss`、`redis_cow`、`kafka_lag`、`es_shards` |
| 分片与恢复 | 主辖 `11/12/13/18/20`（`60` 项），含 `05` | Zipf 热点加盐；`gh-ost` 与 MDL 护栏；NewSQL 主键打散与 `2PC`；多活零穿回与对账；对象前缀防 `503` 与纠删码带宽；HNSW `SQ8` | 倾斜度 `< 3.0x`；跨区穿回 SQL `= 0`；单前缀 `< 3,500 PUT/s`、`< 11,000 GET/s`（S3 每个分区前缀的起步能力，超出后自动扩展） | `pitr`、`shard_hotspot`、`ddl_copy`、`ec_rebuild`、`hnsw_mem` |

### 2.2 全书 `20` 篇首查项速查总表（`DATA-01`–`DATA-20`）

#### 2.2.1 存储引擎层（`DATA-01`–`DATA-05`）

| 篇目与直达链接 | 主维度 | 典型线上症状 | 第 1 项首查只读命令 | 量化判据与首步处置 |
|---|---|---|---|---|
| [DATA-01 · B+Tree 与 LSM 物理解剖](./01-btree-lsm-wal.md) | 持久 / 吞吐 | 崩溃丢单；单线程卡 `2 ms` 落盘；写放大满盘 | 查 MySQL `innodb_flush_log_at_trx_commit`、`sync_binlog` 或 PG `SHOW synchronous_commit;` | 核心账务必为双 `1` 与 `on`；偏离立改并核对组提交批次与掉电保护 |
| [DATA-02 · 事务隔离与并发控制](./02-mvcc-locks-isolation.md) | 持久与事务 | 间隙锁死锁或报 `40001`；长快照致表膨胀数倍 | PG 跑 `pg_blocking_pids(pid)`；MySQL 查 `sys.innodb_lock_waits` | `5 s` 抓出 Root Blocker；等待 `> 3 s` 杀根阻塞长事务并设空闲事务超时 |
| [DATA-03 · 后台回收与尾延迟雪崩](./03-compaction-gc-stall.md) | 吞吐与放大 | 写 QPS 锯齿跌零；PG 报事务回卷预警 | `grep -E "Stalling\|Stopping" /data/rocksdb/LOG`；PG 查 `age(datfrozenxid)` | 稳态 `L0 < 20`（`>= 20` 限速、`>= 36` 停写）；`XID > 10 亿` 杀老快照提速冻结 |
| [DATA-04 · 连接池与执行计划保护](./04-pool-slowquery-overload.md) | 吞吐与放大 | 连接池瞬间耗尽；计划跳变吃满全库 CPU | `SELECT state, wait_event_type, wait_event, count(*) FROM pg_stat_activity GROUP BY 1,2,3;` | 活跃 `> 80%` 池上限时跑 `ANALYZE` 纠偏统计，慢 SQL 按指纹限流熔断 |
| [DATA-05 · 静默损坏与 PITR 恢复](./05-corruption-backup-pitr.md) | 持久 / 恢复 | 误 `DELETE`/`DROP`；报 `invalid page` 坏块 | 停选主器；PG 设 `autovacuum_enabled = false`（MySQL 开 `innodb_purge_stop_now=ON`） | `30 s` 内冻结选主与物理清理；切完好从库并在隔离实例跑 PITR 回放 |

#### 2.2.2 共识与协调层（`DATA-06`–`DATA-09`）

| 篇目与直达链接 | 主维度 | 典型线上症状 | 第 1 项首查只读命令 | 量化判据与首步处置 |
|---|---|---|---|---|
| [DATA-06 · 多数派共识算术](./06-raft-paxos-quorum.md) | 复制与共识 | 频繁切主拒写；孤立旧主返回脏读 | `etcdctl endpoint status -w table`；查 `has_leader` 与 `leader_changes_seen_total[1h]` | `has_leader == 1` 且每小时切主 `< 1`；开 `Pre-Vote` / `ReadIndex` 并拆慢盘 |
| [DATA-07 · 时钟、租约与脑裂防护](./07-clock-lease-fencing.md) | 复制与共识 | 时钟跳变或 GC 后双客户端越权覆写 | `chronyc tracking && chronyc sources -v` | 偏移 `< 5 ms`、`Root dispersion < 50 ms`；超限驱逐并强制存储校验 Fencing Token |
| [DATA-08 · 元数据控制面高可用](./08-etcd-zk-controlplane.md) | 复制 / 吞吐 | 报 `database space exceeded`；Watch 爆内存 | `etcdctl endpoint status -w table && etcdctl alarm list` | 库 `< 85%` 配额（`8 GiB`）；见 `NOSPACE` 依次 `compact`、逐台 `defrag`、`disarm` |
| [DATA-09 · 跨服务数据一致性](./09-2pc-saga-outbox.md) | 持久与事务 | 扣款后下游漏单；悬挂事务锁死行记录 | PG 查 `pg_prepared_xacts`；MySQL 跑 `XA RECOVER CONVERT XID;` | 存活 `> 60 s` 悬挂事务 `= 0`；核协调者提交/回滚，迁 Outbox + 幂等键 |
| [DATA-23 · 无主复制与一致性谱系](./23-leaderless-quorum-consistency.md) | 复制与共识 | `W+R>N` 仍读旧值；墓碑复活；局部 2i 尾延高 | `nodetool status`、`nodetool tablestats`（查 `tombstone_scanned`）与 `nodetool repair` 周期 | 全环 `repair < 0.5 * gc_grace_seconds`；单查墓碑 `< 1,000`；`num_tokens <= 16` 并限速流复制 |

#### 2.2.3 数据库与多活层（`DATA-10`–`DATA-13`）

| 篇目与直达链接 | 主维度 | 典型线上症状 | 第 1 项首查只读命令 | 量化判据与首步处置 |
|---|---|---|---|---|
| [DATA-10 · 主从复制与高可用切换](./10-mysql-pg-replication-ha.md) | 复制与共识 | 半同步退化；延迟上千秒；僵尸槽撑满盘 | 查 `Rpl_semi_sync_source_status`；PG 查 `SyncRep` 与 `pg_replication_slots` | 半同步 `ON`、等待 `< 5 ms`；非活跃槽滞留 `> 30 min` 且盘 `< 25%` 立删防满盘 |
| [DATA-11 · 水平分片与无锁变更](./11-sharding-online-ddl.md) | 分片与恢复 | 单分片热爆；上线 DDL 瞬间全表挂死 | `python3 tools/arith.py shard_hotspot ...`；查 `performance_schema.metadata_locks` | 倾斜 `> 3.0x` 加盐拆桶；见 `Waiting for table metadata lock` 立杀未成锁 DDL |
| [DATA-12 · 分布式数据库运维](./12-newsql-distributed-sql.md) | 分片 / 复制 | 自增键单分片瓶颈；跨片 `2PC` 尾延高 | 查 `CLUSTER_SLOW_QUERY`（看 `Wait_TS`、`Lock_keys_time`、`Prewrite_time`） | `Wait_TS > 5 ms` 查 TSO；单节点 Raftstore CPU `> 85%` 改 `AUTO_RANDOM` 打散 |
| [DATA-13 · 异地多活数据面](./13-multi-region-data-reconcile.md) | 分片与恢复 | 切流后跨洋穿回 RT 翻十倍；CDC 双向回环 | 查网关 `cross_region_sql_total` 与备库 `SELECT @@global.super_read_only;` | 穿回 SQL `= 0`、备单元 `super_read_only == 1`；对齐路由纪元并开启事务染色 |

#### 2.2.4 缓存与流存储层（`DATA-14`–`DATA-17`）

| 篇目与直达链接 | 主维度 | 典型线上症状 | 第 1 项首查只读命令 | 量化判据与首步处置 |
|---|---|---|---|---|
| [DATA-14 · 内存缓存高可用](./14-redis-cache-anomalies.md) | 吞吐与放大 | 单核百毫秒毛刺；`BGSAVE` 触发 OOM | `redis-cli -h <host> --intrinsic-latency 5` 与 `LATENCY DOCTOR` | 内部峰值 `<= 2 ms`；查 `SLOWLOG` 封 `O(N)` 命令，拆大键并留 `30%+` CoW 余量 |
| [DATA-15 · 缓存与数据库一致性](./15-cache-db-consistency.md) | 复制与共识 | 库已改但缓存常驻旧值；热键过期击穿 | 并行核主库 `version` 与 Redis `TTL <key>`、`HGETALL <key>` | `TTL == -1` 为 `0`；`redis_ver < db_ver` 超 `5 s` 删脏键并改提交后失效 + Lua CAS |
| [DATA-16 · 分布式消息与流存储](./16-kafka-pulsar-log-stream.md) | 复制 / 吞吐 | 分区离线；反复 Rebalance；补数拖垮盘 | `kafka-topics.sh --bootstrap-server $BS --describe --unavailable-partitions` | 离线 `= 0` 且 `unclean=false`；超页缓存积压单独限速隔离历史冷读 |
| [DATA-17 · 列式分析与检索运维](./17-olap-search-engines.md) | 吞吐与放大 | CH 报 `Too many parts`（`Code: 252`）；ES Full GC | CH 查 `SELECT table, partition, count() FROM system.parts WHERE active GROUP BY 1,2;` | 活跃 Part 远离节流/拒写水线（23.6 起默认 `1000`/`3000`，此前 `150`/`300`），改每批 `>= 10,000` 行；ES `< 20 shards/GiB` |
| [DATA-24 · 派生数据与有状态流处理](./24-derived-data-stream-consistency.md) | 吞吐 / 复制 | PG 复制槽撑爆盘；Flink 检查点背压超时；Watermark 卡死 | PG 查 `pg_wal_lsn_diff`；Flink REST 查 `/checkpoints` 与 `backPressuredTimeMsPerSecond` | 槽滞留受 `max_slot_wal_keep_size` 封顶；对齐超时切非对齐 + Debloating；源设 `withIdleness` |

#### 2.2.5 AI 数据底座层（`DATA-18`–`DATA-20`）

| 篇目与直达链接 | 主维度 | 典型线上症状 | 第 1 项首查只读命令 | 量化判据与首步处置 |
|---|---|---|---|---|
| [DATA-18 · 对象存储与缓存加速](./18-object-storage-ec-cache.md) | 分片与恢复 | 频报 HTTP `503`；FUSE `Errno 107` 断连 | 查网关 `503` 比例与挂载端 `dmesg \| grep -i fuse` | `503 > 0.1%` 查单前缀是否超出 `3,500 PUT/s` / `11,000 GET/s` 起步能力且 S3 尚未扩展完成，加哈希前缀并预热缓存 |
| [DATA-19 · 数据湖仓与语料供给](./19-lakehouse-training-data.md) | 吞吐与放大 | GPU 掉零等数据；随机点查网卡满但慢 | 采训练日志 `data_time / step_time` 与网卡 `rx_bytes/s` | `data_time < 5%`；小文件跑 `rewrite_data_files`，多模态点查迁 Lance 消 `> 50x` 读放大 |
| [DATA-20 · 向量索引与推理 KV 池](./20-vector-db-kv-store.md) | 分片 / 吞吐 | HNSW 加载 OOM 或构建慢十倍；TTFT 高 | `python3 tools/arith.py hnsw_mem <N> <dim> <M> 4`；查 `sar -B 1` `majflt/s` | 内存 `< 80%` 且 `majflt/s == 0`；开 `SQ8` 省 `72%–73.5%` 内存，调大 `maintenance_work_mem` |

---

## 第 3 章 · 六大反直觉数据面症状反向定界指南

线上告警只呈现延迟跳变、连接耗尽或对账差异。以下按六大高频反直觉表征给出两步二分定界链路：

![六大高频数据面症状按观测信号二分，两步锁定根因篇目](assets/21-data-runbook-index/fig-04.svg)

### 3.1 症状 ①：磁盘 IOPS 与 CPU 均不足 `40%`，写入却周期性跌零或 P99 升至秒级

硬件未饱和却周期停写，源于引擎流控减速带或串行同步屏障：
1. **LSM-Tree Write Stall**：刷盘快于后台合并时，`L0 >= 20`（默认 `level0_slowdown_writes_trigger`）限速至 `delayed_write_rate`（未配 rate limiter 时默认 `16 MiB/s`，合并欠债继续累积时还会更低）、`L0 >= 36` 完全停写。查 RocksDB `LOG` 的 `Stalling writes`，调高后台合并并发与 `Rate Limiter`（见 [DATA-03](./03-compaction-gc-stall.md)）。
2. **PostgreSQL `XID` 迫近回卷或 `SubTransSLRU` 争用**：`XID` 逼近 $`2^{31}`$ 剩不足 `300 万` 时强制停写；单事务同时打开的子事务超过 `64` 个（每个后端在共享内存里只缓存 `64` 个 subxid）则需查 `pg_subtrans`，引发 `SubTransSLRU` 争用（见 [DATA-02](./02-mvcc-locks-isolation.md)、[DATA-03](./03-compaction-gc-stall.md)）。
3. **慢盘 `fsync` 串行锁**：云盘限速或脏页触及 `dirty_ratio` 令单次 `fdatasync` 卡 `200 ms`，组提交队列即同步冻结（见 [DATA-01](./01-btree-lsm-wal.md) 与 [`SRE-System` SYS-04](https://zyaochen.github.io/sre-system/04-vfs-block-nvme/)）。

### 3.2 症状 ②：QPS 未涨甚至下跌，连接池却在 `5 s` 内 `100%` 耗尽

按 Little 定律 $`L = \lambda W`$，持连接时间 $`W`$ 翻 `10` 倍即令并发连接 $`L`$ 触及 `100%` 池上限进入 Erlang-C 发散区：
- **先拆 MDL 锁链**：满屏 `Waiting for table metadata lock` 或 `Lock / relation` 系未设 `lock_timeout=2s` 的 `ALTER TABLE` 被慢查询挡住后阻塞全表读写；优先终止卡在中间的 DDL 会话（见 [DATA-11](./11-sharding-online-ddl.md)）。
- **再查计划跳变与事务内 RPC**：全卡 `active` 扫盘系新分区缺统计跳变为全表扫（跑 `ANALYZE`）；全卡 `idle in transaction` 系事务块内嵌了超时 HTTP 调用（见 [DATA-04](./04-pool-slowquery-overload.md)、[DATA-09](./09-2pc-saga-outbox.md)）。

### 3.3 症状 ③：切主或网络闪断后出现「已提交订单消失」或「双主主键冲突」

1. **半同步退化丢单**：网络抖动超阈值退化异步后若主库掉电直提落后从库即丢数（`RPO > 0`）；须改 `AFTER_SYNC` 或选主前补齐 Relay Log（见 [DATA-10](./10-mysql-pg-replication-ha.md)）。
2. **跨区闪断或长 GC 双写**：旧主未经 STONITH 或存储未验单调 `Fencing Token`，恢复后的延迟写包会覆盖新主数据（见 [DATA-07](./07-clock-lease-fencing.md)、[DATA-13](./13-multi-region-data-reconcile.md)）。
3. **Cache-Aside 旧值回填**：慢读线程在写删缓存后把旧快照 `SET` 回 Redis；须改版本号 Lua CAS 或 `64-bit Lease`（见 [DATA-15](./15-cache-db-consistency.md)）。

### 3.4 症状 ④：有效业务数据未过半，实例却突报 OOM 或 `NOSPACE` 锁死

- **Redis `fork()` CoW 膨胀**：`32 GiB` 实例在 `50,000 ops/s` 下快照 `60 s`，`4 KiB` 页脏化增 `+9.62 GiB`（峰值 `41.62 GiB`）；未关 `2 MiB` THP 时翻近两倍触发 OOM（见 [DATA-14](./14-redis-cache-anomalies.md)）。
- **etcd 多版本触及配额上限**：真实键值仅百 MiB，漏配自动压缩也会写满配额（默认 `2 GiB`，常调至建议上限 `8 GiB`）触发 `NOSPACE` 只读（见 [DATA-08](./08-etcd-zk-controlplane.md)）。
- **ES 碎分片与 HNSW 图开销**：`3,600` 个碎分片静占 `14.06 GiB` 堆；`1 亿` 条 `768` 维 `FP32` HNSW（`M=16`）在 `286.10 GiB` 向量外另占 `11.92 GiB` 图指针（共 `298.02 GiB`）（见 [DATA-17](./17-olap-search-engines.md)、[DATA-20](./20-vector-db-kv-store.md)）。

### 3.5 症状 ⑤：主从复制延迟或 Kafka 消费积压越追越大

- **跌出页缓存变冷盘读**：`64 GiB` 页缓存在 `200 MiB/s` 写入下热窗口仅 `328 s`；积压达 `120 GiB` 后追赶触发磁盘冷读，把前台 `Produce` 延迟拉高十倍（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）。
- **超时反复 Rebalance 活锁**：单批处理超 `max.poll.interval.ms` 致消费者被踢并反复全组重平衡；须调小单批条数并开 `CooperativeStickyAssignor`。
- **单语句大事务串行回放**：主库百万行 `DELETE` 在从库单线程回放停滞；须拆为 `2,000` 行微批并开 `WRITESET` 并行复制（见 [DATA-10](./10-mysql-pg-replication-ha.md)）。

### 3.6 症状 ⑥：万卡训练吞吐锯齿掉零或对象存储频报 `503 SlowDown`

- **单前缀请求速率超过 S3 已扩展的分区能力**：千节点同读单目录前缀，请求速率超出每个分区前缀 `3,500 PUT/s` / `11,000 GET/s` 的起步能力、S3 又尚未扩展完成时报 `503`；须加十六进制哈希前缀打散并配 JuiceFS/Alluxio 缓存（见 [DATA-18](./18-object-storage-ec-cache.md)）。
- **百万小文件与 Parquet `> 50x` 读放大**：碎文件拖慢 `LIST`，Parquet 存图像点查拉整页致读放大超 `50x`；须合并小文件并迁 Lance（见 [DATA-19](./19-lakehouse-training-data.md)）。
- **跨机推理 KV 池尾延倒挂**：RDMA 拥塞令拉取远端 KV 慢于本地 Prefill；须设带宽水位熔断自动回退重算（见 [DATA-20](./20-vector-db-kv-store.md)）。

---

## 第 4 章 · 18 例有状态数据故障案例与模式库（`2013`–`2024`）

复盘 `2013`–`2024` 年 `18` 例有状态数据故障案例与模式，故障重心从单库事务回卷、误删与内核刷盘缺陷，演进至跨地域脑裂、亚稳态连接池饱和与超大规模控制面过载：

![十二年 18 例数据故障从单库回卷演进至超大控制面过载](assets/21-data-runbook-index/fig-05.svg)

### 4.1 组一：持久契约失守、事务回卷冻结与逻辑损毁（案例 ①–⑤）

1. **① 【公开事故】`2015-07` Sentry PostgreSQL `XID` 事务号回卷触发强制停写** [[6]](https://blog.sentry.io/transaction-id-wraparound-in-postgres/)：写入密集叠加超大表使 `autovacuum` 未能及时完成冻结（复盘称其中一次 autovacuum 失败或未生效，原因不明），`XID` 年龄突破 `20 亿` 逼近 $`2^{31}`$ 上限，PostgreSQL 自动拒绝新写入自保。防线：监控 `age(datfrozenxid) < 5 亿` 告警，配超时清理老快照并调低大表清理休眠延迟（[DATA-02](./02-mvcc-locks-isolation.md)、[DATA-03](./03-compaction-gc-stall.md)）。
2. **② 【公开事故】`2019-02-04` Mailchimp Mandrill 分片 PostgreSQL `XID` 回卷停写约 `40.6 h`** [[8]](https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/)：哈希算法偏向分片 `shard4` 使其写入偏热，该分片 `autovacuum` 可能落后于事务消耗（复盘称也可能直接失败，无法确定是哪一种），触及 `XID` 回卷保护后被迫切入离线单用户模式执行 `VACUUM FREEZE`，核心事务邮件受影响持续 `40 h 34 m`（约 `40.6 h`）。防线：升级 PostgreSQL `14+` 开启 `vacuum_failsafe_age = 16 亿` 应急通道，高吞吐流水表按时间分区直接 `DROP PARTITION`（[DATA-03](./03-compaction-gc-stall.md)）。
3. **③ 【公开事故】`2017-01-31` GitLab.com 生产主库误执行 `rm -rf` 与 `5` 套备份及复制手段失效（丢约 `6 h`、停服约 `18.0 h`）** [[9]](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/)：从库复制滞后、所需 WAL 段已被主库删除（未启用 WAL 归档）须手工重搭，`pg_basebackup` 静默挂起，值班误在主库 `db1.cluster` 删除约 `300 GB` 数据目录；随后发现 `pg_dump` 因版本不匹配仅生成空文件、S3 归档未生效，最终用 `6 h` 前预发环境快照耗时约 `18.0 h`（`1080 min`）恢复。防线：备份开启跨账号 WORM 防删锁，每季度在隔离实例盲测 PITR 回放（[DATA-05](./05-corruption-backup-pitr.md)）。
4. **④ 【公开事件·审计报告】`2018-03` PostgreSQL `fsyncgate` 内核刷盘错误吞没缺陷** [[10]](https://lwn.net/Articles/752063/)：Linux 缓冲写遇硬件级 I/O 错误时，文件系统通常丢弃失败页并标为 `clean`；`4.13` 合入错误上报改进后，检查点进程若在错误发生之后才打开文件，其 `fsync()` 仍会返回成功，PostgreSQL 据此推进 Checkpoint 即可能静默丢数。防线：不能只靠升级内核，保持 `data_sync_retry = off`（默认值），刷盘失败即 `PANIC` 并从 WAL 恢复（[DATA-01](./01-btree-lsm-wal.md)）。
5. **⑤ 【公开事故】`2022-04-05` Atlassian 多租户级联误删脚本致约 `400` 家客户最长停服 `14` 天（`336.0 h`）** [[11]](https://www.atlassian.com/blog/how-we-build/april-2022-outage-update)：旧应用停用清理脚本误传入整站 `Site ID` 列表触发无熔断硬删除；因无法整库回滚波及同池正常客户，只能按租户逐表抽取拼接恢复，最长历时 `14` 天（`336.0 h` / `20160 min`）。防线：删除 API 必配 `7–30` 天软删除墓碑期与单批租户数熔断，大租户做 Cell 隔离（[DATA-05](./05-corruption-backup-pitr.md)、[DATA-13](./13-multi-region-data-reconcile.md)）。

### 4.2 组二：网络分区脑裂、共识控制面死锁与单站点复制级联故障（案例 ⑥–⑩）

6. **⑥ 【公开事故】`2018-10-21` GitHub 美东网络断连 `43 s` 触发跨区切主、MySQL 数据分叉与 `24.2 h` 服务降级** [[12]](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/)：更换故障 100G 光设备时美东网络枢纽与美东主数据中心断连 `43 s`，Orchestrator 按 Raft 多数派把多个集群的写主切到美西，美东主库上有一小段写入未复制到美西，美西随后又写入 `30+ min` 数据，两侧分叉无法安全切回；团队选择向前修复，暂停 webhook 与 Pages 构建，从备份恢复美东副本并等待复制追平，服务降级共 `24.2 h`（`24 h 11 min` / `1451 min`），未复制写入的 Binlog 人工对账在复盘发布时仍在进行。防线：跨域异步拓扑禁无 Fencing 自动切主，同城多数派共识保 `RPO = 0`（[DATA-10](./10-mysql-pg-replication-ha.md)、[DATA-13](./13-multi-region-data-reconcile.md)）。
7. **⑦ 【公开事故】`2020-11-02` Cloudflare 交换机部分失效诱发 etcd 选举僵局、数据库自动切主后副本全量重建致认证库过载（`6.6 h`）** [[13]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)：交换机部分失效（LACP、BGP 仍在而 vPC 与部分转发失效）让 etcd 三个节点对连通性各执一词（拜占庭故障），节点 1 反复为自己发起选举、节点 2 持续投给节点 3，选举僵持使 etcd 只读，直到交换机约 `6 min` 后自愈；期间两个数据库集群无法经 etcd 确认主库健康而自动提拔同步副本，集群管理系统的缺陷要求提拔后全量重建所有副本，承担 API 与仪表盘认证读流量的主库失去副本分担而过载，直到 `21:20` UTC 首个副本重建完成，API 与仪表盘共受影响 `6.6 h`（`6 h 33 min` / `393 min`）。防线：开启 Raft `Pre-Vote` 与 `CheckQuorum` 抑制偏瘫节点扰动选举，修掉提拔后全量重建副本的限制，自动切主不宜过快触发（复盘称事后已调整该配置）（[DATA-06](./06-raft-paxos-quorum.md)）。
8. **⑧ 【公开事故】`2023-11-02` Cloudflare 核心数据中心断电引发单站点 Kafka / ClickHouse 与控制面级联中断** [[14]](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)：美西核心机房（PDX-04）遭遇多重供电故障，集中承载控制面流管线的单站点 Kafka 与 ClickHouse 集群离线，导致核心控制面 API 不可用约 `6.2 h`，原始分析日志恢复历时约 `40 h`。防线：消息与日志底座跨独立供电设施多活部署，机架/可用区感知打散副本并配置 `replication.throttled.rate` 控制恢复期追赶带宽（[DATA-16](./16-kafka-pulsar-log-stream.md)）。
9. **⑨ 【公开事故】`2024-12-11` OpenAI 新遥测服务压垮 Kubernetes API Server 致 DNS 服务发现失效（约 `4.4 h`）** [[15]](https://status.openai.com/incidents/ctrsv3lwd797)：新部署的遥测服务配置让每个集群的每个节点执行开销随集群规模增长的 Kubernetes API 操作，数千节点同时执行压垮 API Server，多数大集群控制面失效；DNS 解析依赖控制面，节点 DNS 缓存在随后约 `20` 分钟内逐步过期，故障延迟暴露使变更继续全量推开，缓存清空后 DNS 负载又反压控制面。修复需要访问 API 删除该服务，团队并行缩容集群、封禁 Kubernetes 管理 API 的网络访问、扩容 API Server 才重新取得控制。防线：基础设施配置变更分阶段发布并同时监控控制面健康，预留 break-glass 控制面访问通道，解耦数据面服务发现与控制面（[DATA-08](./08-etcd-zk-controlplane.md)）。
10. **⑩ 【公开事件·审计报告】`2017`–`2020` Jepsen 评测报告：CockroachDB 时钟偏移保护与 etcd `3.4.3` 锁无 Fencing 双写** [[16]](https://jepsen.io/analyses/cockroachdb-beta-20160829) [[17]](https://jepsen.io/analyses/etcd-3.4.3)：Jepsen 测试验证了 NTP 跃变越过 `max_offset` 时对混合逻辑时钟串行化的威胁，以及客户端持 etcd 租约锁若下游存储不校验单调递增 `ModRevision`，在进程暂停或分区后仍会发生越权覆写。防线：跑 `arith.py raft_lease` 核算安全界，时钟超限自检退出，存储侧强验单调 Fencing Token（[DATA-07](./07-clock-lease-fencing.md)）。

### 4.3 组三：元数据重试亚稳态、连接池饱和与扩容放大、分片演进与 GC 尾延迟（案例 ⑪–⑮）

11. **⑪ 【公开事故】`2015-09-20` AWS DynamoDB `US-EAST-1` 元数据重试亚稳态风暴（`4.9 h`）** [[18]](https://aws.amazon.com/message/5467D2/) [[19]](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf)：网络瞬态抖动令大批存储节点超时并同步重拉分区归属元数据打满元数据库；网络恢复后持续重试洪峰仍将全区维持在亚稳态过载达 `4.9 h`（`4 h 51 min` / `291 min`）。防线：客户端配陈旧元数据静态兜底、全抖动指数退避与令牌桶准入熔断（[DATA-04](./04-pool-slowquery-overload.md)）。
12. **⑫ 【公开事故】`2021-01-04` Slack 返工首日 AWS Transit Gateway 过载丢包与扩容放大** [[20]](https://slack.engineering/slacks-outage-on-january-4th-2021/)：节后首个工作日客户端缓存全冷、流量形态突变，AWS Transit Gateway 扩容不及造成大面积丢包，Web 层调用后端延迟飙升、Apache 工作线程占满，`7:00` PST 前后 Slack 不可用；自动扩容在 `7:01`–`7:15` PST 尝试新增 `1,200` 台实例，压垮负责初始化实例的 provision-service（触及 Linux 打开文件数上限与一项 AWS 配额），大量半初始化实例又顶满扩容组上限，`9:15` PST 前后恢复为降级，`10:40` PST AWS 手工扩容 TGW 后网络恢复。防线：实例初始化链路按极端扩容量压测，健康检查与自动扩缩容配置避免在网络劣化时自我放大（[DATA-04](./04-pool-slowquery-overload.md)）。
13. **⑬ 【公开事故】`2020-02` GitHub 核心 `mysql1` 慢查询与 ProxySQL 连接池饱和触发多日级联降级** [[21]](https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/)：误发到主库的高开销查询、计划内主库切换时的高负载以及应用查询模式变更先后抬升核心主库 `mysql1` 负载，叠加 ProxySQL 节点文件描述符上限远低于预期，使负责连接池的 ProxySQL 过载并在数日内累计造成约 `8 h 14 m` 服务降级。防线：高频核心表按功能域垂直拆分（见 [DATA-11](./11-sharding-online-ddl.md)），连接池与路由变更前经影子流量验证 Erlang-C 拐点（稳态利用率 `<= 75%`）（[DATA-04](./04-pool-slowquery-overload.md)）。
14. **⑭ 【公开事故】`2017`–`2023` Discord 从 Cassandra 迁往 ScyllaDB 治理热分区与 JVM GC 停顿** [[22]](https://discord.com/blog/how-discord-stores-trillions-of-messages)：超大频道热分区并发读写叠加 JVM STW GC 与 Compaction 引发秒级毛刺；前置 Rust 读请求合并（Data Services）并迁入无 GC 的 C++ ScyllaDB 后，历史消息读取 p99 稳定在 `15 ms`。防线：热分区前加 Singleflight 请求合并，低尾延宽表规避大堆托管 GC（[DATA-03](./03-compaction-gc-stall.md)、[DATA-11](./11-sharding-online-ddl.md)）。
15. **⑮ 【公开事故】`2020`–`2024` Figma PostgreSQL 从垂直拆分到水平分片的扩容演进** [[23]](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)：到 `2022` 年底已拆成十几个垂直分区库，但数 TB、数十亿行的大表让 Postgres vacuum 开始影响可靠性，最高写入表也将逼近 RDS 的 IOPS 上限，而垂直拆分的最小单位是一张表；团队自建 DBProxy 做查询解析与路由，按 colo 组织同分片键的表、先逻辑分片再物理分片，`2023-09` 首张水平分片表切换时主库仅约 `10 s` 部分不可用。防线：按 CPU、IO、表大小与写入行数量化每个分片的余量，在触顶前完成拆分（[DATA-11](./11-sharding-online-ddl.md)）。

### 4.4 组四：缓存惊群穿透与百 PB 对象存储 / AI 数据底座案例（案例 ⑯–⑱）

16. **⑯ 【公开事故】`2017-02-28` AWS S3 `US-EAST-1` 误摘索引节点与 `4.3 h` 全量冷启动校验** [[24]](https://aws.amazon.com/message/41926/)：排障命令参数输错导致超预期数量的索引与放置子系统节点下线，索引与放置子系统被迫全量重启，大区域多年未完整重启过，重启与元数据完整性安全检查耗时超出预期，S3 自 `9:37` 至 `13:54` PST 中断 `4.3 h`（`4 h 17 min` / `257 min`，索引子系统 `12:26` 起恢复部分读请求）。防线：运维工具内置单次最大摘除比例护栏与微单元（Cell）隔离，定期实测冷启动耗时上界（[DATA-18](./18-object-storage-ec-cache.md)）。
17. **⑰ 【公开事故】`2013` Meta Memcache 缓存惊群、旧值回填与 `10 s` Lease / Gutter 防护架构** [[25]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)：超热键失效时千台 Web 前端并发穿透数据库并引发旧值乱序回填；引入每键每 `10 s` 单张 `64-bit Lease` 令牌与 `1%` Gutter 替补池消除级联回源（[DATA-15](./15-cache-db-consistency.md)）。
18. **⑱ 【公开事故】`2022` GitLab Redis 驱逐突发毛刺 +【示意】AI 底座 HNSW 构建溢出 / 前缀限流复合模式** [[26]](https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/) [[28]](https://github.com/pgvector/pgvector#index-build-time)：GitLab 线上排查证实：内存触及 `maxmemory` 后驱逐开销把 Redis 主线程单核打满，响应速率跌破请求到达速率，积压请求占用的客户端缓冲计入 `maxmemory` 又加剧驱逐，形成每隔数分钟一次、持续数秒的驱逐突发；以下为按文档归纳的示意模式：`pgvector` HNSW 构建时图超出 `maintenance_work_mem` 会显著变慢，万卡同读单对象前缀、请求速率超出每个分区前缀 `11,000 GET/s` 起步能力且 S3 尚未扩展完成时报 `503`。防线：拆分缓存职能并关 THP，用 `arith.py hnsw_mem` 核算内存开 `SQ8`，对象路径加哈希前缀（[DATA-14](./14-redis-cache-anomalies.md)、[DATA-18](./18-object-storage-ec-cache.md)、[DATA-20](./20-vector-db-kv-store.md)）。

---

## 第 5 章 · 触发放大机理、恢复算术基准与四象限防御矩阵

决定故障停在秒级毛刺还是演变为跨天中断的，是亚稳态反馈环与物理恢复吞吐上界。

### 5.1 亚稳态正反馈链：为何瞬态抖动在诱因消失后仍持续过载？

用 `arith.py pool 4000 5 32` 与 `cache_miss 100000 99.5 95.0 1` 复算 [[19]](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf)：稳态 `4,000 QPS`、耗时 `5 ms` 在 `32` 连接池上占 `62.5%` 利用率；一旦 `43 s` 分区或刷盘抖动拉长耗时，无退避重试将池占满至 `100%`，冷扩容或失效令缓存命中率跌破 `95%`（回源放大 `10.00x`），叠加全速拉快照争抢磁盘带宽，将引擎锁在亚稳态：

![亚稳态正反馈与盲目切主会将 43 秒闪断放大为全站长时瘫痪](assets/21-data-runbook-index/fig-06.svg)

破局准则：入口控制重试放大（重试预算 `< 10%` + 全抖动退避 + 队列快败），协调层约束切换与追赶带宽（无 Fencing 禁切主，重建与拉快照配置流控上限）。

### 5.2 真实恢复时长（`RTO`）对数跨度与 PITR 物理基准

按 `python3 tools/arith.py pitr 2048 512 128 64 8` 复算标准 `2 TiB` 库恢复基准：`512 MiB/s` 拉快照 `4,096 s` + `64 MiB/s` 回放 `128 GiB` WAL `2,048 s` + 追平 `8 MiB/s` 增量 `878 s`，理想总 `RTO` 为 `117 min`。将其与 `5` 起公开大事故实测耗时在 `log10` 对数轴对比：

![典型数据事故恢复时长相差约 170 倍，逻辑级联误删最耗时](assets/21-data-runbook-index/fig-07.svg)

- **物理自动回放基准（`117 min`）**：依赖快照完好、WAL 连续与预热存储就绪。
- **索引冷启校验与副本全量重建（`257 min`–`393 min`）**：AWS S3 `2017`（`257 min` / `4.3 h`）耗在索引与放置子系统全量重启及元数据完整性安全检查；Cloudflare `2020`（`393 min` / `6.6 h`）耗在自动切主后副本全量重建期间认证主库过载。
- **备份失效抢救与双主人工对账（`1080 min`–`1451 min`）**：GitLab `2017`（`1080 min` / `18.0 h`）跨环境捞快照重建；GitHub `2018`（`1451 min` / `24.2 h`）的时间主要耗在数据分叉后从备份恢复副本与等待复制追平。
- **多租户逻辑级联误删拼接（`20160 min` / `336.0 h` / `14` 天）**：Atlassian `2022` 暴露共享大库无法整库回滚的局限，按租户逐表抽取重放耗时两周。

### 5.3 四象限防御归纳：按不可逆丢数风险与爆炸半径部署硬护栏

将 `18` 例数据故障投射至四象限（左上 `5 例`、右上 `5 例`、左下 `4 例`、右下 `4 例`）：

![按不可逆丢数风险与爆炸半径四象限归档 18 例数据故障](assets/21-data-runbook-index/fig-08.svg)

- **右上（跨区脑裂与控制面过载，`5 例`：⑥ ⑦ ⑧ ⑨ ⑩）**：跨区异步禁自动切主（⑥），开 `Pre-Vote` 与时钟偏移熔断（⑦ ⑩），存储验 Fencing Token，控制面剥离高频遥测并多活限流追赶（⑧ ⑨）。
- **左上（单集群损毁与冻结，`5 例`：① ② ③ ④ ⑤）**：删除配软删除墓碑期与批次熔断（⑤），备份开跨账号 WORM 锁并季度盲测（③），盯 `XID` 年龄与 `fsync` 报错（① ② ④）。
- **右下（元数据与穿透亚稳态，`4 例`：⑪ ⑫ ⑯ ⑰）**：客户端配重试预算与陈旧缓存兜底（⑪），运维 CLI 设摘除比例上限（⑯），前置 Lease 令牌（⑰），实例初始化与自动扩容链路按极端扩容量压测（⑫）。
- **左下（单引擎锁链与内存毛刺，`4 例`：⑬ ⑭ ⑮ ⑱）**：按容量余量在触顶前水平分片（⑮），DDL 强制 `lock_timeout=2s`，拆分热点库表、关 THP 并按 `arith.py` 预留缓存与 HNSW 内存（⑬ ⑭ ⑱）。

---

## 第 6 章 · Runbook：有状态数据面季度巡检、灾备演练与变更上线总门禁清单

有状态 SRE 须按五步闭环将每次复盘固化为自动化准入门禁与季度盲测：

![将每次数据事故转化为自动化门禁与恢复演练的五步闭环](assets/21-data-runbook-index/fig-09.svg)

以下 `12` 项有状态数据面全局审计门禁（与前 `20` 篇 `240` 项及 [DATA-22](./22-data-arithmetic.md) 的 `12` 项共 `264` 项）用于核心集群准入、大促封网与季度演练：

- [ ] **1. 持久刷盘契约、防半页写与端到端校验和审计**：核 MySQL 双 `1`、`innodb_doublewrite=ON`，PG `synchronous_commit=on`、`full_page_writes=on`、`data_checksums=on`、`data_sync_retry=off`。阈值：核心账务库合规率 `100%`（`RPO=0`）且 `checksum_failures == 0`。动作：违规配置立改，坏块非零立即摘流查盘与 ECC（见 `DATA-01/05`）。
- [ ] **2. MVCC 快照、`XID` 年龄与孤立 `2PC` 悬挂清零**：扫 PG `age(datfrozenxid)`、`pg_prepared_xacts`，MySQL `History list length` 与 `XA RECOVER`。阈值：`XID < 5 亿`、HLL `< 100,000`、存活 `> 60 s` 悬挂事务 `= 0`，设 `idle_in_transaction_session_timeout <= 60s`。动作：杀老快照并提速 `VACUUM FREEZE`（见 `DATA-02/03/09`）。
- [ ] **3. LSM Compaction、ClickHouse Part 与 ES 分片密度巡检**：查 RocksDB `L0` 数、CH `system.parts`、ES `shards / GiB heap`。阈值：`L0 < 20`，CH 单分区活跃 Part 远离 `parts_to_delay_insert` / `parts_to_throw_insert`（23.6 起默认 `1000`/`3000`，此前 `150`/`300`），ES `< 20 shards/GiB`。动作：调高后台合并并发与写入攒批，碎分片跑 `Shrink` / `Force Merge`（见 `DATA-03/17`）。
- [ ] **4. 连接池 Erlang-C 水位、SQL 超时与代理层复用门禁**：跑 `python3 tools/arith.py pool <QPS> <ms> <conns>` 核算高峰水位。阈值：稳态池利用率 `<= 75%`，事务级代理池全覆盖且配 `statement_timeout` 硬上限。动作：禁盲扩 `max_connections`，清退事务内 RPC 并熔断慢 SQL（见 `DATA-04/09`）。
- [ ] **5. 在线 DDL 锁超时与分片倾斜度门禁**：CI 拦截裸 `ALTER TABLE`，跑 `arith.py shard_hotspot` 扫分片负载。阈值：`100%` 脚本带 `SET lock_timeout = '2s'`（大表走 `gh-ost` / `CONCURRENTLY`），分片倾斜比 `< 3.0x`。动作：无锁超时变更驳回；热点键加盐拆桶或独立迁片（见 `DATA-11/12`）。
- [ ] **6. 共识集群 `Pre-Vote`、时钟误差界与 etcd 配额审计**：查 `chronyc tracking`、`etcdctl endpoint status` 与启动参数。阈值：NTP 偏移 `< 5 ms`，`Pre-Vote` 全开，WAL `fsync p99 <= 10 ms`，etcd 开自动压缩且库 `< 70%` 配额（`8 GiB` 上限）。动作：拆慢盘并滚动 `defrag`（见 `DATA-06/07/08`）。
- [ ] **7. 无损选主、旧主 Fencing 与僵尸复制槽清理**：核 MySQL `AFTER_SYNC` / GTID、Kafka `unclean.leader.election.enable=false`、`min.insync.replicas >= 2` 及 PG 复制槽。阈值：跨区异步禁自动切主，切主 `100%` 绑 STONITH 或纪元令牌，必设 `max_slot_wal_keep_size`。动作：清理废弃槽并演练无损切换（见 `DATA-10/16`）。
- [ ] **8. 异地多活零穿回与跨机房持续对账**：核网关与代理单元路由版本号、CDC 染色防回环与流式对账延迟。阈值：跨区穿回 SQL `= 0`，备单元 `super_read_only == 1`，核心账务 T+0 对账差异 `= 0`。动作：发现漂移立即触发单键幂等复核（见 `DATA-09/13`）。
- [ ] **9. 缓存宿主机关 THP、`fork` 余量与 Lease 防惊群核验**：查宿主机 THP、大键与过期策略。阈值：THP 为 `[never]`，按 `arith.py redis_cow` 留 `>= 30%` 内存，禁 `KEYS *`，TTL 加 `10%–20%` 抖动且热键配 Lease。动作：拆 `> 10 KiB` 大键，回填改版本号 Lua CAS（见 `DATA-14/15`）。
- [ ] **10. 流存储页缓存窗口与限速追赶核查**：跑 `arith.py kafka_lag` 核算热窗口与复制限流。阈值：稳态积压 `< 50%` 页缓存窗口，配 `replication.throttled.rate` 与协作增量重平衡。动作：超窗口历史补数拆至独立限速通道（见 `DATA-16`）。
- [ ] **11. AI 对象前缀打散、小文件合并与 HNSW/KV 内存准入**：查训练桶前缀 QPS、湖仓文件均值与 `arith.py hnsw_mem`。阈值：单前缀 `< 70%` 配额上限，文件均值 `>= 128 MiB`，`data_time < 5%`，HNSW 峰值 `< 80%` 内存且 `majflt/s == 0`。动作：加哈希前缀、合并小文件并开 `SQ8` 量化（见 `DATA-18/19/20`）。
- [ ] **12. 不可变备份（WORM）、软删除墓碑期与季度盲测 PITR 演练**：核跨账号备份 Object Lock、删除 API 墓碑期，并每季在隔离实例盲测完整 PITR 回放。阈值：WORM 覆盖率 `100%`，软删除保留 `>= 7` 天且带批次熔断，实测 `RTO` 偏差 `< 20%` 且校验和 `100%` 吻合。动作：未通过本季盲测回放的集群阻塞重大变更（见 `DATA-05/13`）。

## 延伸阅读

- 📎 [DATA-00｜索引｜SRE-Data：地图、篇目与阅读路径](./README.md)：回到五层有状态架构全景图与分场景跳读路线。
- 📎 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：用 `tools/arith.py` 逐项复算放大倍数、连接池排队、PITR `RTO`、租约安全界与纠删码带宽。
- 📎 兄弟卷 [`SRE-System` SYS-21](https://zyaochen.github.io/sre-system/21-system-runbook-index/) 与 [`SRE-Network` NET-21](https://zyaochen.github.io/sre-network/21-runbook-outage-index/)：下沉排查内核 `dirty_ratio`、NVMe 超时、NUMA 换页或跨机房 BGP/RDMA 丢包。
- 📎 兄弟卷 [`SRE-RunBook`](https://zyaochen.github.io/sre-runbook/)：查阅 On-call 事故指挥、无指责复盘与混沌演练规范。

## 参考文献

[1] PostgreSQL Documentation. Monitoring Database Activity (2024) [https://www.postgresql.org/docs/17/monitoring-stats.html](https://www.postgresql.org/docs/17/monitoring-stats.html)

[2] MySQL 8.0 Reference Manual. Performance Schema Lock Tables (2024) [https://dev.mysql.com/doc/refman/8.0/en/performance-schema-lock-tables.html](https://dev.mysql.com/doc/refman/8.0/en/performance-schema-lock-tables.html)

[3] Meta RocksDB Team. Write Stalls Wiki (2024) [https://github.com/meta/rocksdb/wiki/Write-Stalls](https://github.com/meta/rocksdb/wiki/Write-Stalls)

[4] etcd Authors. Maintenance, Space Quota and Compaction (2024) [https://etcd.io/docs/v3.5/op-guide/maintenance/](https://etcd.io/docs/v3.5/op-guide/maintenance/)

[5] Brett Wooldridge. About Pool Sizing (HikariCP Wiki, 2017) [https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing)

[6] David Cramer. Transaction ID Wraparound in Postgres (Sentry Blog, 2015) [https://blog.sentry.io/transaction-id-wraparound-in-postgres/](https://blog.sentry.io/transaction-id-wraparound-in-postgres/)

[7] PostgreSQL Documentation. Preventing Transaction ID Wraparound Failures (2024) [https://www.postgresql.org/docs/17/routine-vacuuming.html](https://www.postgresql.org/docs/17/routine-vacuuming.html)

[8] Eric Muntz. What We Learned from the Recent Mandrill Outage (Mailchimp, 2019) [https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/](https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/)

[9] GitLab Team. Postmortem of Database Outage of January 31 (GitLab Blog, 2017) [https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/)

[10] Jonathan Corbet. PostgreSQL's fsync() Surprise (LWN.net, 2018) [https://lwn.net/Articles/752063/](https://lwn.net/Articles/752063/)

[11] Sri Viswanath. April 2022 Outage Update (Atlassian Blog, 2022) [https://www.atlassian.com/blog/how-we-build/april-2022-outage-update](https://www.atlassian.com/blog/how-we-build/april-2022-outage-update)

[12] Jason Warner. October 21 Post-Incident Analysis (GitHub Blog, 2018) [https://github.blog/news-insights/company-news/oct21-post-incident-analysis/](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/)

[13] Tom Lianza & Chris Snook. A Byzantine Failure in the Real World (Cloudflare Blog, 2020) [https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)

[14] Matthew Prince. Post-Mortem on Cloudflare Control Plane and Analytics Outage (Cloudflare Blog, 2023) [https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)

[15] OpenAI. API, ChatGPT & Sora Facing Issues (OpenAI Status incident write-up, Dec 11, 2024) [https://status.openai.com/incidents/ctrsv3lwd797](https://status.openai.com/incidents/ctrsv3lwd797)

[16] Kyle Kingsbury. Jepsen: CockroachDB beta-20160829 (2017) [https://jepsen.io/analyses/cockroachdb-beta-20160829](https://jepsen.io/analyses/cockroachdb-beta-20160829)

[17] Kyle Kingsbury. Jepsen: etcd 3.4.3 (2020) [https://jepsen.io/analyses/etcd-3.4.3](https://jepsen.io/analyses/etcd-3.4.3)

[18] Amazon Web Services. Summary of the Amazon DynamoDB Service Disruption and Related Impacts in the US-East Region (Sep 20, 2015) [https://aws.amazon.com/message/5467D2/](https://aws.amazon.com/message/5467D2/)

[19] Nathan Bronson, Abutalib Aghayev, Aleksey Charapko & Timothy Zhu. Metastable Failures in Distributed Systems (ACM HotOS, 2021) [https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf)

[20] Laura Nolan. Slack's Outage on January 4th, 2021 (Slack Engineering, 2021) [https://slack.engineering/slacks-outage-on-january-4th-2021/](https://slack.engineering/slacks-outage-on-january-4th-2021/)

[21] Keith Ballinger. February Service Disruptions Post-Incident Analysis (GitHub Blog, 2020) [https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/](https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/)

[22] Bo Ingram. How Discord Stores Trillions of Messages (Discord Blog, 2023) [https://discord.com/blog/how-discord-stores-trillions-of-messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)

[23] Sammy Steele. How Figma's Databases Team Lived to Tell the Scale (Figma Blog, 2024) [https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/](https://www.figma.com/blog/how-figmas-databases-team-lived-to-tell-the-scale/)

[24] Amazon Web Services. Summary of the Amazon S3 Service Disruption in the Northern Virginia (US-EAST-1) Region (2017) [https://aws.amazon.com/message/41926/](https://aws.amazon.com/message/41926/)

[25] Rajesh Nishtala, Hans Fugal, Steven Grimm et al. Scaling Memcache at Facebook (USENIX NSDI, 2013) [https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)

[26] Matt Smiley. How We Diagnosed and Resolved Redis Latency Spikes with BPF and Other Tools (GitLab Blog, 2022) [https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/](https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/)

[27] Amazon Web Services. Best Practices Design Patterns: Optimizing Amazon S3 Performance (2024) [https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)

[28] pgvector Authors. pgvector README: Index Build Time (GitHub, accessed 2026-12) [https://github.com/pgvector/pgvector#index-build-time](https://github.com/pgvector/pgvector#index-build-time)

---

上一篇：[DATA-24｜缓存与流存储｜派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次](./24-derived-data-stream-consistency.md) · [目录](./README.md) · 下一篇：[DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)
