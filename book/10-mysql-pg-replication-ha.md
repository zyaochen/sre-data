# DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂

> **一句话**：搭起一主两从并不等于拥有高可用——半同步超时退化会静默撕毁 `RPO = 0` 承诺，主库 `10` 分钟写入突刺能让单线程从库滞后 `60` 分钟无法晋升，而未封死旧主存量连接与只读围栏的跨区抢跑切换，更会把 `43` 秒网络闪断放大成 `24` 小时以上的双主脑裂灾难。
>
> 🎯 **这篇文档解决什么问题**：线上关系型数据库高可用最致命的四类盲区是——误把 MySQL 半同步当成绝对零丢数，忽略超 `10000 ms` 自动退化为异步及 `AFTER_COMMIT` 幻读；大促突刺或无主键大事务打穿从库单核回放墙，引发数百秒滞后与 PostgreSQL 复制槽撑满主库磁盘；切换跳过旧主 `super_read_only` 围栏、存量会话 `KILL` 与差异 Relay Log 补齐，酿成双主分叉；读写分离将写后即读发往滞后从库，或全从库延迟超阈值时一把摘空读组打崩主库。本篇从复制确认契约、积压追赶算术、并行回放与位点自对齐，推演到无损选主六步状态机与代理层一致性路由。
>
> 使用方式：第 1 章剖析 MySQL `AFTER_SYNC`、退化窗与 PostgreSQL 五档 `synchronous_commit`；第 2 章推导积压追赶方程与无主键行扫、热备冲突放大；第 3 章详解 `WRITESET` 并行复制、GTID 与 `pg_rewind`；第 4 章给出六步切换状态机、硬件看门狗围栏及 GitHub 与 GitLab 事故复盘；第 5 章落地 ProxySQL / HAProxy 防脑裂切流与位点等待屏障。值班应急直翻第 6 章执行 12 步清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **半同步不等于强一致共识，超时退化窗口内主库宕机仍会导致 `RPO > 0`**。MySQL `AFTER_SYNC` 将网络确认前移至 InnoDB 提交前，消除了 `AFTER_COMMIT` 主库幻读 [[1]](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)；但等待超过 `rpl_semi_sync_master_timeout`（`10000 ms`）会自动退回异步复制。零退化零丢数需采用基于 Paxos 的 MGR 组复制，或 PostgreSQL `synchronous_commit = on / remote_apply` 配合多同步从库法定人数 [[4]](https://www.postgresql.org/docs/17/runtime-config-wal.html)。
- **主库并发写与从库串行回放的剪刀差，会让短暂洪峰拖出数倍时长的滞后长尾**。按 `tools/arith.py repl_lag` 复算：主库 `8000 TPS` 突刺 `10 min`，单线程从库（`2000 TPS`）攒下 `3,600,000` 积压事务、峰值延迟 `450 s`；`10 min` 后主库回落至 `1000 TPS`，仍需净追赶 `60.0 min`（第 `70 min` 归零）。开启 MySQL 8.0 `WRITESET`（`8` 线程破 `10000 TPS`）并封杀无主键 `ROW` 大事务可根治积压 [[8]](https://dev.mysql.com/blog-archive/improving-the-parallel-applier-with-writeset-based-dependency-tracking/)。
- **高可用选主第一铁律是「先围栏封死旧主、补齐差异日志，再开放新主写入」**。跨可用区或跨地域绝不允许脱离法定多数派（`etcd` `3/5` 节点租约锁与 Watchdog `STONITH`）单独升主 [[13]](https://patroni.readthedocs.io/en/latest/watchdog.html)。2018 年 GitHub 因 `43 s` 跨洋光缆闪断触发跨区自动选主酿成双主分叉，耗费 `24 h 11 min` 重建备份与对账才恢复全站 [[16]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)。
- **单靠 VIP 漂移或 DNS 切换防不住池化长连接双写，代理层必须秒级探活并强杀旧主会话**。存量 TCP 连接池不会因 VIP 漂移自动重路由；须由 ProxySQL / HAProxy 轮询 `super_read_only` 或 `pg_is_in_recovery()`，原子翻转 Writer 组并强制断连。
- **读写分离按一致性敏感度做三级分流，严禁无保底摘空全部延迟从库**。转账扣款 `100%` 走主库；「写后即读」带会话 GTID/LSN 走位点等待屏障（`50 ms` 超时回退主库）[[21]](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html)；报表走读组，且延迟 `> 5 s` 摘流必须保留保底副本或前置限流，防止读洪峰反噬打崩主库。

本文对应四个数据维度中的**复制与共识**（半同步确认点、GTID/LSN 对齐、法定人数选主与旧主围栏）与**吞吐与放大**（单核回放墙、无主键行扫放大、热备锁冲突），承接单机 WAL `fsync` 与 MVCC 快照（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-02](./02-mvcc-locks-isolation.md)）及多数派租约护栏（见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)），支撑在线 DDL 与跨地域多活对账（见 [DATA-11](./11-sharding-online-ddl.md) 及 `DATA-13`）。

![主从高可用靠四层协同守住零丢数与单主边界](assets/10-mysql-pg-replication-ha/fig-01.svg)

如上图所示，主从高可用由四层咬合：**回放与位点层**靠 `GTID / WAL LSN`、`WRITESET` `8` 线程与 `50 ms` 位点屏障压低滞后；**传输与确认层**靠 `AFTER_SYNC`、PG 五档同步写或 `MGR` Paxos 控住 `RPO`；**选主与围栏层**靠 `Orchestrator / Patroni`、`etcd` `3/5` 节点租约锁、`STONITH` 与 `super_read_only` 阻断误晋升；**路由与连接层**靠 `ProxySQL / HAProxy`、`KILL` 存量连接与 `VIP / DNS` 管控根除双写。

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 复制确认契约与退化窗 | 开了半同步或流复制，为何主库断电仍会丢数或阻塞写？ | `AFTER_SYNC`、`10000 ms` 退化、五档同步写、复制槽 | `Rpl_semi_sync_source_status`、`pg_stat_replication` |
| 第 2 章 · 复制延迟雪崩算术 | 主库 `10 min` 洪峰为何让从库滞后 `1 h`？何种操作放大百倍？ | `arith.py repl_lag` 积压追赶方程、无主键 `ROW` 行扫 | `Seconds_Behind_Source`、`pg_stat_database_conflicts` |
| 第 3 章 · 并行回放与全局位点 | 如何让从库回放破万 TPS，切换后免全量重建自动归队？ | `WRITESET` 主键哈希并行、GTID 差集、`pg_rewind` | `replication_applier_status_by_worker`、`SOURCE_AUTO_POSITION` |
| 第 4 章 · 无损选主与脑裂复盘 | 切换跳过哪步必出双主？`43 s` 闪断如何变成 `24 h 11 min` 降级？ | 六步切换闭环、Watchdog 围栏、GitHub / GitLab 复盘 | `super_read_only`、`orchestrator-client`、`patronictl` |
| 第 5–6 章 · 代理切流与 Runbook | 写后读查不到新单怎么办？复制与脑裂告警前 `5 min` 怎么止血？ | ProxySQL 主机组、`WAIT_FOR_EXECUTED_GTID_SET`、12 步清单 | `mysql_replication_hostgroups`、`pg_last_wal_replay_lsn()` |

## 第 1 章 · 复制持久性契约与退化边界：MySQL `AFTER_SYNC`、PostgreSQL 五档同步写与复制槽

只见 `Slave_IO_Running: Yes` 或 `streaming` 并不代表 `RPO = 0`：纯异步复制在主库引擎提交时日志尚未出网卡；即便开启半同步或流复制，确认锚点错位、超时降级与僵尸复制槽仍会制造丢数窗口或写停顿。

### 1.1 异步复制与 `AFTER_COMMIT` 幻读陷阱：为什么必须切到 `AFTER_SYNC`

MySQL 经典复制分三步解耦：主库按内部 2PC 刷 Redo Log 与 Binlog 后由 `Binlog Dump` 推送；从库 `I/O Thread` 接收并追加写本地 `Relay Log`；从库 `SQL Coordinator / Worker` 异步读取 `Relay Log` 在 InnoDB 重放 [[1]](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)。纯异步下主库掉盘即永久丢失未传出的尾部 Binlog（`RPO > 0`）。

半同步插件要求主库返回客户端前，至少收到 `rpl_semi_sync_master_wait_for_slave_count`（常设为 `1`）个从库落盘 Relay Log 后的 `Semi-Sync ACK` [[1]](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)。等待 `ACK` 的锚点决定了是否会发生主库幻读：

![AFTER_SYNC 在引擎提交前等从库确认，消除幻读](assets/10-mysql-pg-replication-ha/fig-02.svg)

对比上图两段时序 [[1]](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)：

1. **旧模式 `AFTER_COMMIT`（有损半同步）**：主库先刷 Binlog 并完成 **InnoDB 提交**（向主库其他会话开放可见性），再等从库 `ACK`。若此刻其他会话在主库读到转账成功并触发外部动作，而 Binlog 发出前主库断电宕机，从库升主后该笔已读数据凭空消失，造成严重幻读与账务失衡。
2. **默认模式 `AFTER_SYNC`（无损半同步）**：主库刷完 Binlog 后、**执行 InnoDB 提交之前**阻塞等待；拿到从库 `Semi-Sync ACK` 后才执行 InnoDB 提交并返回 `OK` [[1]](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)。未获确认前主库任何会话均不可见新数据，主库崩溃切至从库后已确认数据完整保留。

### 1.2 `10000 ms` 退化窗口与组复制边界：可用性与零丢数的取舍

即便配齐双一刷盘（见 [DATA-01](./01-btree-lsm-wal.md)）与 `AFTER_SYNC`，原生半同步仍保留**超时自动退化为异步**的后门 [[1]](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)：当从库重启或链路拥塞致等待超过 `rpl_semi_sync_master_timeout`（默认 `10000 ms`），主库将 `Rpl_semi_sync_master_status` 从 `ON` 切为 `OFF` 退回异步提交，并累加 `Rpl_semi_sync_master_no_tx`。这带来两重风险：

- **退化前 `10000 ms` 连接池冻结**：超时前所有 `COMMIT` 卡在 `Waiting for semi-sync ACK`；`2000 TPS` 下仅 `32 ms` 即可塞满 `64` 连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。生产须配「至少 `2` 台同城半同步从库 + `wait_for_slave_count = 1`」，单从库抖动时由另一台在 `1 ms` 内兜底确认。
- **退化期 `RPO > 0` 违约**：若多台从库同时失联超 `10000 ms` 进入异步，期间主库掉电将丢失 `Rpl_semi_sync_master_no_tx` 笔事务。若业务严禁任何退化，可将超时调至极大值（如 `86400000 ms`），或升级至基于 Paxos 的 **MySQL Group Replication（MGR）**，靠多数派（`2/3` 或 `3/5`）认证持久化提交并通过 `group_replication_consistency` 管控跨节点一致读 [[2]](https://dev.mysql.com/doc/refman/8.0/en/group-replication-consistency-levels.html)。

```sql
-- MySQL 8.0 核查半同步实时开关、挂载从库数与退化期未确认事务数
SHOW GLOBAL VARIABLES LIKE 'rpl_semi_sync_source_%';
SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Rpl_semi_sync_source_status',      -- 必须为 ON；OFF 表示已退化为异步
  'Rpl_semi_sync_source_clients',     -- 生产建议 >= 2
  'Rpl_semi_sync_source_yes_tx',
  'Rpl_semi_sync_source_no_tx',       -- > 0 表示发生过退化裸跑，需告警对账
  'Rpl_semi_sync_source_tx_avg_wait_time'
);
```

### 1.3 PostgreSQL 流复制四水位与五档 `synchronous_commit`

PostgreSQL 流复制由主库 `walsender` 将物理 WAL 字节流实时推向从库 `walreceiver`，从库 `startup` 进程重放物理数据页 [[3]](https://www.postgresql.org/docs/17/warm-standby.html)。`pg_stat_replication` 用四个 64 位 LSN 刻画落地进度：

$$\text{sent\_lsn} \ge \text{write\_lsn} \ge \text{flush\_lsn} \ge \text{replay\_lsn}$$

依次对应主库发包、从库 `write()` 进 OS 页缓存、从库 `fsync` 落盘、以及 `startup` 重放至共享缓冲区对读快照可见。围绕这四道边界，PostgreSQL 支持在会话或**单事务级（`SET LOCAL`）**动态切换五档 `synchronous_commit` [[4]](https://www.postgresql.org/docs/17/runtime-config-wal.html)：

![PostgreSQL 五档 synchronous_commit 切分延迟与 RPO](assets/10-mysql-pg-replication-ha/fig-03.svg)

- **`off`（`< 0.1 ms`）**：仅写主库 WAL 内存缓冲，OS 崩溃最多丢 `3×wal_writer_delay`（约 `600 ms`），仅用于非关键埋点。
- **`local`（`0.5–2.0 ms`）**：等主库本地 WAL `fsync` 落盘，不等从库；主盘损毁 `RPO > 0`。
- **`remote_write`（`1.0–3.0 ms`）**：主库落盘 + 同步从库 `write()` 进 OS 缓存；双机同时掉电才丢数，从库未回放不可见。
- **`on`（默认，`1.5–5.0 ms`）**：主库与 `synchronous_standby_names` 指定从库均完成 WAL `flush_lsn` 落盘，单机故障 **`RPO = 0`**，但切读从库仍差数毫秒回放窗。
- **`remote_apply`（`2.0–8.0 ms`）**：主从落盘 + 同步从库 `replay_lsn` 回放完毕对读快照可见，达成 **`RPO = 0` 且切读从库零读延迟** [[4]](https://www.postgresql.org/docs/17/runtime-config-wal.html)。

注意：**PostgreSQL 同步复制绝不会因超时自动退化为异步** [[3]](https://www.postgresql.org/docs/17/warm-standby.html)。若仅配单从库宕机，同步写将无限期挂死在 `SyncRep`！生产必须挂载至少 `2` 台从库并配法定人数语法 `ANY 1 (s1, s2)`。

```sql
-- 单实例内按业务关键度在事务级动态切分 RPO 与可读性边界
BEGIN;
SET LOCAL synchronous_commit = 'remote_apply';
UPDATE ledger_accounts SET balance = balance - 10000 WHERE account_id = 88412;
COMMIT;

BEGIN;
SET LOCAL synchronous_commit = 'local';
UPDATE user_presence SET last_seen_at = now() WHERE user_id = 992014;
COMMIT;
```

### 1.4 复制槽（Replication Slots）撑爆主库磁盘陷阱

为防止从库离线期间主库提前回收旧 WAL 段迫使数 TB `pg_basebackup` 重建，PostgreSQL 复制槽在主库记录下游已消费的 `restart_lsn` 并强制保留后续 `pg_wal` [[5]](https://www.postgresql.org/docs/17/warm-standby.html#STREAMING-REPLICATION-SLOTS)。但若废弃从库或 CDC 订阅未调用 `pg_drop_replication_slot()`，`active = false` 的僵尸槽在 `50 MiB/s` WAL 写入下 `6` 小时即可堆积超 `1 TiB` 日志写满主库磁盘触发 `PANIC`！PostgreSQL 13+ 生产基线**必配 `max_slot_wal_keep_size`**（如磁盘余量的 `60%`），宁让孤儿槽失效（`wal_status = 'lost'`）也绝不拖死主库 [[5]](https://www.postgresql.org/docs/17/warm-standby.html#STREAMING-REPLICATION-SLOTS)。

```sql
-- 巡检 PostgreSQL 四阶段流复制字节差与复制槽保留膨胀量
SELECT application_name, state, sync_state,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), sent_lsn))  AS send_lag,
       pg_size_pretty(pg_wal_lsn_diff(sent_lsn, flush_lsn))             AS flush_lag,
       pg_size_pretty(pg_wal_lsn_diff(flush_lsn, replay_lsn))           AS replay_lag
FROM pg_stat_replication;

SELECT slot_name, slot_type, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots ORDER BY pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) DESC;
```

## 第 2 章 · 复制延迟雪崩算术：非对称积压方程、无主键行扫放大与恢复冲突

为何主库 `10` 分钟秒杀突刺（CPU 仅 `45%`）会让从库延迟飙上 `450 s`，且流量退潮后整整 `1` 小时才追平？根源在于主库 `32–64` 线程并发组提交与单线程从库串行随机读页回放（上限约 `2000 TPS`）之间的吞吐剪刀差。

### 2.1 主从吞吐剪刀差与积压追赶方程：`10 min` 突刺如何拖出 `60.0 min` 追赶窗

设主库在洪峰时长 $`T_{\text{burst}}`$（秒）内以 $`\lambda_p`$（TPS）写入，从库回放上限为 $`\mu_a`$（$`\lambda_p > \mu_a`$），洪峰后主库回落至日常稳态 $`\lambda_{\text{post}}`$（$`0 \le \lambda_{\text{post}} < \mu_a`$）。对应 `tools/arith.py repl_lag` 的三组核心方程为：

1. **洪峰期末积压事务数 $`B`$**：

$$B = (\lambda_p - \mu_a) \times T_{\text{burst}}$$

2. **峰值复制延迟 $`L_{\text{peak}}`$（秒）**：`Seconds_Behind_Source` 等于当前时刻 $`T_{\text{burst}}`$ 减去从库正回放事务的主库生成时间戳 $`t_{\text{ev}} = \frac{\mu_a T_{\text{burst}}}{\lambda_p}`$：

$$L_{\text{peak}} = T_{\text{burst}} \times \left(1 - \frac{\mu_a}{\lambda_p}\right)$$

3. **洪峰后净追赶归零时长 $`T_{\text{catchup}}`$**：从库扣除承接新增写入 $`\lambda_{\text{post}}`$ 后，净追赶速率仅剩 $`(\mu_a - \lambda_{\text{post}})`$：

$$T_{\text{catchup}} = \frac{B}{\mu_a - \lambda_{\text{post}}} = \frac{(\lambda_p - \mu_a) \times T_{\text{burst}}}{\mu_a - \lambda_{\text{post}}}$$

代入 $`\lambda_p = 8000\text{ TPS}`$、$`\mu_a = 2000\text{ TPS}`$、$`T_{\text{burst}} = 10\text{ min}`$（`600 s`）、$`\lambda_{\text{post}} = 1000\text{ TPS}`$ 复算：

```bash
$ python3 tools/arith.py repl_lag 8000 2000 10 1000
backlog 3,600,000 tx, peak lag 450 s, catch-up 60.0 min

$ python3 tools/arith.py repl_lag 8000 10000 10 1000   # 开启 WRITESET 8 线程破 10000 TPS
backlog 0 tx, peak lag 0 s, catch-up 0.0 min
```

![主库 8000 TPS 突刺 10 分钟，单线程从库需 60 分钟追平](assets/10-mysql-pg-replication-ha/fig-04.svg)

如上图轨迹所示：`0–10 min` 内每秒净攒 `6000` 事务、延迟每分钟涨 `45 s`（`2 min` 达 `90 s`，`6 min` 达 `270 s`），第 `10 min` 攒下 **`3,600,000` 事务**、峰值延迟 **`450 s`**；`10 min` 后主库降至 `1000 TPS`，净追赶仅 `1000 TPS`，需整整 **`60.0 min`** 排空（`20 min` 余 `375 s`，`30 min` 余 `300 s`，`50 min` 余 `150 s`，`60 min` 余 `75 s`，第 **`70 min`** 彻底归零）。而 `WRITESET` `8` 线程并行节点全程 `0 s` 无积压。

### 2.2 放大延迟百倍的两颗毒丸：无主键 `ROW` 行扫与单笔百万行大事务

1. **无主键表 `ROW` 格式全表行扫** [[6]](https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html)：主库走普通二级索引 `DELETE` `100,000` 行仅需 `1.5 s`；但 `ROW` 格式下从库若缺乏主键与唯一键，早期 `TABLE_SCAN` 每删一行都要扫一遍 `5,000,000` 行全表（$`O(M \times N)`$ 达 $`5 \times 10^{11}`$ 次比较），即便 8.0 默认 `INDEX_SCAN,HASH_SCAN` 按 Event 建哈希表，跨批次仍需反复全表扫描。线上必须开启 **`sql_require_primary_key = ON`** 杜绝无主键表。
2. **无 `LIMIT` 单笔百万行大事务**：Binlog 在主库 `COMMIT` 时一次性下发；单条跑 `180 s` 的百万行 `UPDATE` 提交瞬间，从库单核独占重放 `180 s+`，并在 `replica_preserve_commit_order = ON` 下堵死后续所有并行 Worker！批量清理必须按主键游标拆为 `LIMIT 2000–5000` 微批循环并校验延迟反压。

### 2.3 PostgreSQL Hot Standby 恢复冲突：从库慢查询反向阻塞回放

PostgreSQL 热备从库（`hot_standby = on`）重放主库 `AUTOVACUUM` 元组清理（`HEAP2_PRUNE`，见 [DATA-03](./03-compaction-gc-stall.md)）或 `ACCESS EXCLUSIVE` 表锁 WAL 时，若与从库上持有旧快照的大报表查询冲突，`startup` 进程最多等待 `max_standby_streaming_delay`（默认 `30s`），超时即杀查询报 `ERROR: canceling statement due to conflict with recovery` [[7]](https://www.postgresql.org/docs/17/hot-standby.html)。严禁在选主候选库将该值设为 `-1`（无限阻塞 WAL 回放会废掉容灾晋升资格）；应将**选主候选从库**（设 `5s`）与**离线报表专用从库**物理隔离（报表库若开 `hot_standby_feedback = on` 须防反向钉死主库膨胀，见 [DATA-02](./02-mvcc-locks-isolation.md)）。

```sql
-- 核查 PostgreSQL 从库五类热备恢复冲突计数
SELECT datname, confl_tablespace, confl_lock, confl_snapshot, confl_bufferpin, confl_deadlock
FROM pg_stat_database_conflicts WHERE datname NOT IN ('template0', 'template1');
```

## 第 3 章 · 并行回放引擎与全局位点对齐：MySQL `WRITESET`、GTID 自寻址与 `pg_rewind`

要把 `60.0 min` 追赶窗口压回 `0 s`，核心是打破从库单核回放墙；而要让故障切换秒级收束，又必须淘汰脆弱的 `File + Position` 手工算偏移，转向全局位点与时间线自动对齐。

### 3.1 MySQL 三代并行复制演进：`WRITESET` 如何用行主键哈希解耦主库并发度

MySQL 先后迭代了三代多线程回放（MTS）机制 [[8]](https://dev.mysql.com/blog-archive/improving-the-parallel-applier-with-writeset-based-dependency-tracking/)：

![MySQL 三代并行复制：WRITESET 彻底解耦主库组提交度](assets/10-mysql-pg-replication-ha/fig-05.svg)

1. **① MySQL 5.6 库级并行（`DATABASE`）**：按 schema 名分流；单实例单大库部署下全挤入 `1` 个线程，峰值退化为串行约 `2000 TPS`，跨库不保序，已淘汰。
2. **② MySQL 5.7 组提交逻辑时钟（`LOGICAL_CLOCK`）**：主库同批 Prepare 无锁冲突事务共享 `last_committed` 可并行；但主库低载或 NVMe 极快令组提交批缩为 `1` 时，从库跟着退化为单核串行。
3. **③ MySQL 8.0 行依赖追踪（`WRITESET`，生产标配）**：主库开启 `transaction_write_set_extraction = XXHASH64`，对修改行的「库表 + 主键/唯一键键值」计算 64 位哈希并在滑动历史表中检测碰撞 [[8]](https://dev.mysql.com/blog-archive/improving-the-parallel-applier-with-writeset-based-dependency-tracking/)。无行冲突即回推 `last_committed`——**即便主库串行提交，从库也能以 `8` 线程并行回放突破 `10000 TPS`**！生产必配显式主键、`ROW` 格式与 **`replica_preserve_commit_order = ON`** 保序提交。

PostgreSQL 单进程 `startup` 物理重放同样受困于随机页缺失：PG 15+ 引入 **`recovery_prefetch = on`**，前瞻扫描后续 WAL 块引用并下发 `posix_fadvise` 异步预读，将 NVMe 读取藏入流水线，重放吞吐提升 `2–4` 倍 [[11]](https://www.postgresql.org/docs/17/runtime-config-wal.html#GUC-RECOVERY-PREFETCH)。

```sql
-- MySQL 8.0 生产并行复制配置与 Worker 负载均衡观测
SET PERSIST binlog_transaction_dependency_tracking = 'WRITESET';
SET PERSIST transaction_write_set_extraction = 'XXHASH64';
SET PERSIST replica_parallel_workers = 8;
SET PERSIST replica_preserve_commit_order = ON;

SELECT WORKER_ID, SERVICE_STATE, LAST_APPLIED_TRANSACTION,
       LAST_APPLIED_TRANSACTION_END_APPLY_TIMESTAMP
FROM performance_schema.replication_applier_status_by_worker;
```

### 3.2 GTID 全局事务标识符与 PostgreSQL `pg_rewind` 闪回对齐

MySQL **GTID** 为每笔事务赋予全局唯一标识 `source_uuid:transaction_id` [[9]](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html)。开启 `SOURCE_AUTO_POSITION = 1` 后，从库改挂新主简化为集合差运算：

$$\Delta \text{GTID}_{\text{send}} = \text{Executed\_Gtid\_Set}_{\text{new\_primary}} \setminus \left(\text{Executed\_Gtid\_Set}_{\text{replica}} \cup \text{Retrieved\_Gtid\_Set}_{\text{replica}}\right)$$

新主仅推送缺失差集，已执行 GTID 自动幂等跳过，使多从库重指毫秒级自挂载 [[9]](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html)。

PostgreSQL 从库 `pg_promote()` 升主后会将时间线（Timeline ID）加 `1` 生成 `.history` 文件 [[10]](https://www.postgresql.org/docs/17/app-pgrewind.html)。若旧主断网前多落盘了未传出的本地页变更，直接重挂会因分叉被拒；无需重拉数 TB `pg_basebackup`，只需在集群开启 `--data-checksums` 或 `wal_log_hints = on` 前提下运行 **`pg_rewind`** [[10]](https://www.postgresql.org/docs/17/app-pgrewind.html)，扫描分叉点后旧主 WAL 脏块列表，仅从新主拉取那几百个 `8 KiB` 干净块覆盖回旧主，数秒内完成倒带归队。

## 第 4 章 · 无损选主六步状态机、旧主围栏与跨区脑裂事故复盘

Orchestrator [[12]](https://openarkkit.appspot.com/blog/mysql/orchestrator-raft-for-high-availability-setup)、MHA [[14]](https://github.com/yoshinorim/mha4mysql-manager/wiki/Architecture) 与 Patroni [[13]](https://patroni.readthedocs.io/en/latest/watchdog.html) 是数据底座权限最高的自动化组件：漏掉仲裁或围栏，切换器自身就会变成双主脑裂放大器。

### 4.1 无损切换六步状态机与 Linux `/dev/watchdog` 硬件自围栏

![高可用无损切换六步闭环：先封死旧主再补齐日志晋升](assets/10-mysql-pg-replication-ha/fig-06.svg)

如上图所示，任何跳过步骤 2 或步骤 4 的抢跑切换都会酿成双主或丢单 [[12]](https://openarkkit.appspot.com/blog/mysql/orchestrator-raft-for-high-availability-setup) [[14]](https://github.com/yoshinorim/mha4mysql-manager/wiki/Architecture)：

1. **多数派失联确认（`3–5 s`）**：Orchestrator 靠跨故障域 `3+` 探针与全从库 `IO_Thread` 断连做 `DeadMaster` 交叉核实 [[12]](https://openarkkit.appspot.com/blog/mysql/orchestrator-raft-for-high-availability-setup)；Patroni 靠 `3/5` 节点 `etcd` 租约锁（见 [DATA-07](./07-clock-lease-fencing.md)、[DATA-08](./08-etcd-zk-controlplane.md)）排除探针单点闪断。
2. **旧主强制围栏（生死红线）**：旧主管理口可达时立即设 `super_read_only = ON`（普通 `read_only` 拦不住 `SUPER` 权限账号 [[15]](https://dev.mysql.com/doc/refman/8.0/en/server-system-variables.html#sysvar_super_read_only)）并 **`KILL` 存量业务连接**；若宿主机假死或网络分区失联，Patroni 强依赖内核 `/dev/watchdog` 硬围栏 [[13]](https://patroni.readthedocs.io/en/latest/watchdog.html)——未能向 `etcd` 续租喂狗时，在 `etcd` 租约过期选出新主前，内核看门狗抢先硬重启宿主机（`STONITH`），物理根绝假死旧主缓醒后复辟双写！
3. **候选节点比选**：剔除禁升与高延迟节点，比对 **`Retrieved_Gtid_Set`**（PG 比对 `receive_lsn`）锁定日志最全的同城候选库。
4. **差异日志补齐（闭合 `RPO`）**：将其他存活从库（或可达旧主）尾部的差异 Relay Log / Binlog 补发给候选库，等 SQL 线程 `100%` 回放追平后再放行 [[14]](https://github.com/yoshinorim/mha4mysql-manager/wiki/Architecture)。
5. **晋升新主开放写**：解除新主只读，其余从库靠 GTID 自动挂载至新主 [[9]](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html)。
6. **代理层原子切流**：更新 Writer 路由组并校验写探针，总 **`RTO < 15 s`**。

### 4.2 公开事故复盘：GitHub 2018 跨洋脑裂与 GitLab 2017 复制失步

2018 年 10 月 21–22 日 GitHub 的主从脑裂事故深刻验证了跨区自动选主的破坏力 [[16]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)：

![GitHub 2018 脑裂事故：43 秒闪断演变为 24 小时 11 分钟降级](assets/10-mysql-pg-replication-ha/fig-07.svg)

- **`22:52 UTC`（闪断 `43 s`）**：`100G` 光设备维护中断，致美东（承载在线主库与写流量）与美西数据中心之间的跨区骨干专线断开 **`43 s`**。
- **`22:53 UTC`（跨洋误晋升）**：Orchestrator Raft 多数派节点位于美西，看不见美东主库，遂自动将美西从库升为新主。
- **`22:54 UTC`（分叉脑裂）**：网络恢复，断网期间美东内部完好已向原主库写入大量未传事务，恢复后美西新主也已接收新写入，东西双主产生不可自动合并的 GTID 分叉！
- **`23:39 UTC` 至次日 `23:03 UTC`（锁写重建与对账）**：为拒绝回滚丢弃用户数据，团队主动冻结 Webhook 与发布变更；次日 `06:51` 从云备份恢复重建美东数 `TB` 副本集并追赶数小时积压 Binlog；直至次日 `23:03` 完成切回与冲突行人工对账，总历时 **`24 h 11 min`** [[16]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)。铁律：**自动选主候选池与仲裁多数派必须锁在同城可用区，跨地域灾备严禁自动抢升**。

2017 年 1 月 GitLab 事故则暴露了复制积压的次生风险 [[17]](https://about.gitlab.com/blog/2017/02/10/postmortem-of-database-outage-of-january-31/)：批量灌水与删贴令未配复制槽的从库滞后超 `4 GB` WAL 断流，`pg_basebackup` 重建受阻后工程师误在主库执行 `rm -rf`，叠加备份失效致丢数 `6` 小时。Jepsen 报告同样指出，缺少法定人数围栏的复制集群在分区重连期极易发生丢失更新与脏读 [[18]](https://jepsen.io/analyses/postgresql-12.3)。

## 第 5 章 · 代理层防脑裂切流与读写分离一致性路由

选出新主只是前半程：若客户端池化长连接仍连着旧主发 `INSERT`，或用户刚下单跳详情页读到滞后从库报 `404`，事故照样爆发。

### 5.1 淘汰裸 VIP / DNS：ProxySQL 与 HAProxy 秒级强切与清连接

裸 Keepalived VIP 漂移或改私有 DNS（`5–30 s` TTL）在连接池架构下有三大死穴：JVM DNS 缓存滞留、跨子网 ARP 双绑 VIP、以及最致命的**已建连常驻 TCP 四元组根本不经 VIP/DNS 重路由**——若旧主未设 `super_read_only` 且不断连，连接池会持续向旧主双写！生产必须由状态感知代理接管 [[19]](https://proxysql.com/documentation/mysql-replication-hostgroups/) [[20]](https://docs.haproxy.org/2.8/configuration.html)：

- **ProxySQL 主机组自动翻转**：`mysql_replication_hostgroups` 绑定 `writer_hostgroup = 10` 与 `reader_hostgroup = 20`，每秒探测 `super_read_only` [[19]](https://proxysql.com/documentation/mysql-replication-hostgroups/)，旧主只读瞬间移出 `HG 10`，新主开放写即刻原子承接。
- **HAProxy `shutdown-sessions` 强断长连接**：探针检查 Patroni `/primary` 或 `pg_is_in_recovery()`，配合 **`on-marked-down shutdown-sessions`** [[20]](https://docs.haproxy.org/2.8/configuration.html)，旧主标 `DOWN` 瞬间主动发 `RST/FIN` 斩断全部存量连接。

```sql
-- ProxySQL (P6032) 配置主从翻转与 > 5 s 延迟自动摘流
INSERT INTO mysql_replication_hostgroups (writer_hostgroup, reader_hostgroup, check_type, comment)
VALUES (10, 20, 'super_read_only', 'Order Primary-Replica');
UPDATE mysql_servers SET max_replication_lag = 5 WHERE hostgroup_id = 20;
LOAD MYSQL SERVERS TO RUNTIME; SAVE MYSQL SERVERS TO DISK;
```

### 5.2 读写分离三级分流与防团灭延迟摘流保底

![读写分离按一致性敏感度分流：写后读走位点屏障](assets/10-mysql-pg-replication-ha/fig-08.svg)

如上图，按一致性敏感度做三级分流 [[21]](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html) [[22]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)：

1. **资金与事务内读（`SELECT FOR UPDATE` / 扣款）**：`100%` 强制路由 `Writer 组 (HG 10)` 直连 `Primary 主库`（见 [DATA-09](./09-2pc-saga-outbox.md)）。
2. **会话写后即读（刚下单跳详情页）**：MySQL 开启 `session_track_gtids = OWN_GTID` 在提交包头捎带返回 GTID（PG 记录 `pg_current_wal_insert_lsn()`，如 Figma 中间件缓存在请求上下文中 [[22]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)）；后续读请求发往从库前置执行 `SELECT WAIT_FOR_EXECUTED_GTID_SET('<gtid>', 0.05)` [[21]](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html)——健康从库 **`50 ms`** 内追平即返回 `0` 本地查出最新值；若超 **`50 ms`** 返回 `1`，中间件透明回退 `Primary 主库` 兜底。
3. **公共目录与大报表**：走 `Reader 组 (HG 20)` 轮询从库。注意**防团灭保底铁律**：设延迟 **`> 5 s`** 自动摘流时 [[19]](https://proxysql.com/documentation/mysql-replication-hostgroups/)，严禁在大事务致全从库齐超 `5 s` 时一把摘空读组将数万读 QPS 全砸向主库！必须保留延迟最小的保底副本或加装回退限流（见 [DATA-04](./04-pool-slowquery-overload.md)）。

## 第 6 章 · Runbook：主从复制阻塞、延迟雪崩与切换脑裂 12 步应急清单

收到主库提交毛刺、复制滞后破百秒、切换阻断或从库报 `1062` 主键冲突告警时，**严禁盲目强切或敲 `sql_slave_skip_counter` 掩盖脑裂**！按下图与 12 步清单处置：

![主从复制与切换异常按写阻塞、滞后、拒切与脑裂分流](assets/10-mysql-pg-replication-ha/fig-09.svg)

- [ ] **1. 排查主库 `COMMIT` 尖峰与半同步等待**：查 MySQL `Rpl_semi_sync_source_status` 或 PG `wait_event = 'SyncRep'`。**阈值**：状态为 `ON`，等待 `< 5 ms`，半同步从库 `>= 2`。**动作**：隔离卡在 `10000 ms` 超时窗（或 PG 同步挂死）的慢 I/O 从库，核实 `ANY 1 (s1, s2)` 冗余。
- [ ] **2. 阻断僵尸复制槽撑爆主库磁盘**：查 `pg_replication_slots` 的 `active` 与保留 WAL 量。**阈值**：`active = false` 滞留 `< 30 min`，WAL 盘空闲 `>= 25%`，必设 `max_slot_wal_keep_size`。**动作**：废弃下游立即 `pg_drop_replication_slot()`。
- [ ] **3. 定界延迟在网络传输还是本地回放**：对比 MySQL `Read_Master_Log_Pos` 与 `Exec_Master_Log_Pos`（PG 对比 `send_lag` 与 `replay_lag`）。**阈值**：同城 `replay_lag < 1 s`。**动作**：传输慢查带宽丢包；回放慢转第 4–6 步。
- [ ] **4. 抓捕无主键 `ROW` 全表行扫表**：查 Worker 是否卡在 `Applying batch of row changes` 并用 `mysqlbinlog -vv` 定位表。**阈值**：`sql_require_primary_key = ON`，`0` 无主键表。**动作**：用 `gh-ost` 在线补主键（见 [DATA-11](./11-sharding-online-ddl.md)），开 `INDEX_SCAN,HASH_SCAN`。
- [ ] **5. 拆分无 `LIMIT` 百万行大事务**：核查单 `GTID` 事件跨度。**阈值**：单笔 DML `<= 5,000` 行、耗时 `< 2 s`。**动作**：停掉大事务脚本，改为主键游标分段微批提交并按 `Seconds_Behind_Source < 3 s` 反压。
- [ ] **6. 开启 `WRITESET` 并行回放与 PG 预读**：跑 `python3 tools/arith.py repl_lag` 复算净追赶率。**阈值**：从库回放上限 $`\mu_a > \lambda_p`$。**动作**：MySQL 开 `WRITESET` + `XXHASH64`、设 `8–16` Worker 与保序提交；PG 15+ 开 `recovery_prefetch = on`。
- [ ] **7. 隔离 PostgreSQL 热备恢复冲突**：查 `pg_stat_database_conflicts`。**阈值**：选主候选库 `max_standby_streaming_delay <= 5s`（禁设 `-1`）。**动作**：将长报表查询迁往独立非候选分析从库。
- [ ] **8. 核查自动切换保护性熔断**：跑 `orchestrator-client -c recovery-status` 或 `patronictl list`。**阈值**：满足 `etcd` `3/5` 法定人数、同城探针共识且候选延迟达标。**动作**：跨区光缆闪断期严禁人工盲目跨区强升。
- [ ] **9. 切换前强制锁死旧主与清连接**：先围栏再升主。**阈值**：旧主 `super_read_only = ON` 且业务连接归 `0`。**动作**：设只读并批量 `KILL` 会话；Patroni 宿主机必配 `/dev/watchdog` 硬围栏。
- [ ] **10. 晋升前追平差异日志与旧主 `pg_rewind` 归队**：比对候选库 `Retrieved_Gtid_Set` 与 `Executed_Gtid_Set`。**阈值**：差集归 `0` 方可开放写。**动作**：PG 旧主修复后跑 `pg_rewind`（需开 `wal_log_hints / data_checksums`）对齐新 Timeline 再挂回。
- [ ] **11. 校验代理层秒级切流与摘流保底**：查 ProxySQL 连接池与 HAProxy `shutdown-sessions`。**阈值**：旧主 `HG 10` 连接 `1 s` 清零；写后读走 `50 ms` GTID 屏障；`> 5 s` 摘流保留至少 `1` 台保底读节点防打挂主库。
- [ ] **12. 处置双主脑裂与 `1062` 主键冲突**：切换后报主键冲突即为脑裂信号。**阈值**：严禁 `sql_slave_skip_counter` 跳过冲突号！**动作**：立即锁死旧主 `super_read_only = ON`，用 `gtid_subtract()` 与 `mysqlbinlog` 提取分叉 GTID 做业务对账修复。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：理解主库单机双一刷盘与组提交如何构成半同步与流复制的本地持久化地基。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：高可用复制防不住主库误删表秒级同步全从库，需配合延迟从库与 PITR 快照兜底。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：拆解选主控制面依赖的 Raft 法定人数、租约时钟漂移界与 Fencing 围栏证明。
- 📎 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)：单主写瓶颈拆分与 `gh-ost` 基于从库复制延迟动态反压的在线无锁加主键实操。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：从主从外挂选主迈向原生 Multi-Raft 分布式 SQL（跨区多活对账与算术速查另见后续 `DATA-13` 与 `DATA-22`）。

## 参考文献

[1] MySQL 8.0 Reference Manual. Semisynchronous Replication — Installation, Configuration & rpl_semi_sync_master_wait_point (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)

[2] MySQL 8.0 Reference Manual. Group Replication — Consistency Guarantees & Single-Primary Mode (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/group-replication-consistency-levels.html](https://dev.mysql.com/doc/refman/8.0/en/group-replication-consistency-levels.html)

[3] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — Chapter 26.2 Log-Shipping Standby Servers & Synchronous Replication (2024) [https://www.postgresql.org/docs/17/warm-standby.html](https://www.postgresql.org/docs/17/warm-standby.html)

[4] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — Section 19.5 Write-Ahead Log & synchronous_commit Modes (2024) [https://www.postgresql.org/docs/17/runtime-config-wal.html](https://www.postgresql.org/docs/17/runtime-config-wal.html)

[5] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — Section 26.2.6 Replication Slots & max_slot_wal_keep_size (2024) [https://www.postgresql.org/docs/17/warm-standby.html#STREAMING-REPLICATION-SLOTS](https://www.postgresql.org/docs/17/warm-standby.html#STREAMING-REPLICATION-SLOTS)

[6] MySQL 8.0 Reference Manual. Binary Logging Options and Variables — binlog_format, binlog_row_image & sql_require_primary_key (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html](https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html)

[7] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — Section 26.4 Hot Standby & Handling Query Conflicts (2024) [https://www.postgresql.org/docs/17/hot-standby.html](https://www.postgresql.org/docs/17/hot-standby.html)

[8] Vitor Oliveira & Luís Soares. Improving the Parallel Applier with Writeset-based Dependency Tracking (MySQL High Availability Blog, Oracle, 2017) [https://dev.mysql.com/blog-archive/improving-the-parallel-applier-with-writeset-based-dependency-tracking/](https://dev.mysql.com/blog-archive/improving-the-parallel-applier-with-writeset-based-dependency-tracking/)

[9] MySQL 8.0 Reference Manual. Replication with Global Transaction Identifiers (GTIDs) & Auto-Positioning (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html)

[10] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — pg_rewind: Synchronize a PostgreSQL Data Directory with Another Copy (2024) [https://www.postgresql.org/docs/17/app-pgrewind.html](https://www.postgresql.org/docs/17/app-pgrewind.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation — recovery_prefetch & WAL Redo I/O Optimization (2024) [https://www.postgresql.org/docs/17/runtime-config-wal.html#GUC-RECOVERY-PREFETCH](https://www.postgresql.org/docs/17/runtime-config-wal.html#GUC-RECOVERY-PREFETCH)

[12] Shlomi Noach (GitHub). Orchestrator Documentation — MySQL Replication Topology Management & Crash Recovery Guarantees (2022) [https://openarkkit.appspot.com/blog/mysql/orchestrator-raft-for-high-availability-setup](https://openarkkit.appspot.com/blog/mysql/orchestrator-raft-for-high-availability-setup)

[13] Zalando Open Source. Patroni Documentation — HA PostgreSQL Template Using Distributed Consensus (etcd / Consul / ZooKeeper) & Watchdog Fencing (2024) [https://patroni.readthedocs.io/en/latest/watchdog.html](https://patroni.readthedocs.io/en/latest/watchdog.html)

[14] Yoshinori Matsunobu. Automated Master Failover in MySQL: MHA Architecture & Relay Log Differential Compensation (GitHub MHA4MySQL, 2016) [https://github.com/yoshinorim/mha4mysql-manager/wiki/Architecture](https://github.com/yoshinorim/mha4mysql-manager/wiki/Architecture)

[15] MySQL 8.0 Reference Manual. Server System Variables — read_only & super_read_only Split-Brain Protection (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/server-system-variables.html#sysvar_super_read_only](https://dev.mysql.com/doc/refman/8.0/en/server-system-variables.html#sysvar_super_read_only)

[16] Jason Warner. October 21 Post-Incident Analysis — 43-Second East-West Network Partition & MySQL Split-Brain Recovery (GitHub Engineering Blog, 2018) [https://github.blog/news-insights/company-news/october-21-post-incident-analysis/](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)

[17] GitLab Infrastructure Team. Postmortem of Database Outage of January 31 — PostgreSQL Replication Lag, pg_basebackup Failure & Data Loss (GitLab Blog, 2017) [https://about.gitlab.com/blog/2017/02/10/postmortem-of-database-outage-of-january-31/](https://about.gitlab.com/blog/2017/02/10/postmortem-of-database-outage-of-january-31/)

[18] Kyle Kingsbury. Jepsen: PostgreSQL 12.3 & Relational Replication Consistency Analyses (Jepsen.io, 2020) [https://jepsen.io/analyses/postgresql-12.3](https://jepsen.io/analyses/postgresql-12.3)

[19] ProxySQL Documentation. MySQL Replication Hostgroups, read_only Monitoring & max_replication_lag (2024) [https://proxysql.com/documentation/mysql-replication-hostgroups/](https://proxysql.com/documentation/mysql-replication-hostgroups/)

[20] HAProxy Technologies. HAProxy Configuration Manual — PostgreSQL / MySQL Health Checks & on-marked-down shutdown-sessions (2024) [https://docs.haproxy.org/2.8/configuration.html](https://docs.haproxy.org/2.8/configuration.html)

[21] MySQL 8.0 Reference Manual. GTID Functions — WAIT_FOR_EXECUTED_GTID_SET() & Session-Track GTIDs for Read-Your-Writes (Oracle, 2024) [https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html)

[22] Figma Engineering (Sammy Steele & Database Infrastructure). Scaling PostgreSQL Read Replicas, Causal LSN Routing & Zero-Downtime Failover (Figma Blog, 2023) [https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)

---

上一篇：[DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md) · [目录](./README.md) · 下一篇：[DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)
