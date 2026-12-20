# DATA-26｜数据库与多活｜生产数据库大版本跨代升级与云块存储突发积分耗尽限速

> 线上把计划内变更变成小时级停机的高危组合，是在云块存储上执行生产数据库大版本跨代升级。团队常紧盯 `pg_upgrade --link` 的几分钟停机窗，却忽略启动新引擎即不可原地降级的回滚悬崖、跨系统 `glibc` 排序规则变更诱发的索引静默损坏、低速拷贝撑爆复制槽的磁盘风险，以及冷统计信息叠加 AWS EBS `gp2` 5.4M 突发积分或小规格实例 30 min 突发带宽归零触发的百倍延迟悬崖。
> 本文围绕原地升级回滚不对称、逻辑复制追平与反向同步、云块存储与实例级突发限速、升级叠加云盘限速的双重共振四条主线，配纯标准库脚本 `calc/26.py`（4 组模型），拆解机理、容量拐点与 12 项 Runbook。公开资料核对于 2026 年 12 月。

## 核心结论

- **原地升级的致命风险在回滚不对称，并非计划停机分钟数**。按 `calc/26.py` Model 1 示意算例复算 4 TiB（4,096 GiB）、80,000 对象、6,000 TPS 主库：`pg_upgrade --link` 计划停机 7.33 min（440.0 s），MySQL 5.7 升 8.0 原地数据字典迁移需 13.89 min（833.3 s），但两者启动新引擎后均不可原地降级 [[1]](https://www.postgresql.org/docs/17/pgupgrade.html) [[9]](https://dev.mysql.com/doc/refman/8.0/en/upgrading.html) [[10]](https://dev.mysql.com/doc/refman/8.4/en/upgrading.html)。切流后 T+30 min 若暴露计划跳变或索引损坏，须按 400 MiB/s 恢复 4 TiB 物理快照（174.76 min）并丢失 30 min 新写（10,800,000 事务）。逻辑复制配 PgBouncer `PAUSE` 将写冻结压至 4.5 s，叠加预建反向订阅后 T+30 min 回滚仅 8.0 s（0.13 min）且 `RPO = 0`。
- **低速全量拷贝会撑爆复制槽，单线程 Apply 在高峰会发散**。4 TiB 主库平峰 WAL 25.0 MiB/s（87.9 GiB/h）、设 `max_slot_wal_keep_size = 512 GiB` 示意算例下（Model 2a）：80 与 160 MiB/s 常规 `copy_data` 耗时 14.56 h / 7.28 h，迫使主库保留 1,280.00 GiB（2.50x 上限）与 640.00 GiB（1.25x 上限）WAL 触发槽失效 [[5]](https://www.postgresql.org/docs/17/monitoring-stats.html) [[21]](https://www.postgresql.org/docs/17/runtime-config-replication.html)；夜间 12.5 MiB/s 低谷下 80 MiB/s 仍攒 640.00 GiB 越线。改用 `physical2logical`（物理备库按位点切换逻辑订阅，PG 14→17 需备库本地 `pg_upgrade --link`，PG 17+ 同大版本可用内置 `pg_createsubscriber`，0.25 h）将 WAL 压至 21.97 GiB（4.3% 上限）[[4]](https://www.postgresql.org/docs/17/app-pgcreatesubscriber.html)。增量期（Model 2b）单线程 Apply（30 MiB/s）平峰追平 320 GiB 需 18.20 h、高峰 35 MiB/s 发散，无主键表 `REPLICA IDENTITY FULL` 退化至 0.10 MiB/s 行扫直接堵死 [[3]](https://www.postgresql.org/docs/17/logical-replication-restrictions.html)；拆 4 路并行订阅配 `streaming = parallel`（95 MiB/s）把 320 GiB 压至 78.02 min，叠 `physical2logical` 仅 5.36 min。
- **跨 OS 升级潜伏 `glibc` 2.28 索引静默损坏与冷统计全表扫**。Linux `glibc` 2.28 变更 ISO 14651 / Unicode 9.0.0 字符串排序规则，物理跨系统升级令文本 B-Tree 索引静默漏行并击穿 `UNIQUE` 约束 [[6]](https://wiki.postgresql.org/wiki/Locale_data_changes)；须查 `pg_collation` 与 `amcheck` 按需 `REINDEX CONCURRENTLY`，或走逻辑复制及 ICU / 内置 `C.UTF-8` [[7]](https://www.postgresql.org/docs/17/amcheck.html) [[8]](https://www.postgresql.org/docs/17/collation.html) [[18]](https://docs.gitlab.com/administration/postgresql/upgrading_os/)。PostgreSQL 13–17 `pg_upgrade` 重置统计信息，放量前必跑分阶段 `ANALYZE` [[1]](https://www.postgresql.org/docs/17/pgupgrade.html)。
- **云盘与实例双层突发积分归零制造百倍延迟悬崖**。AWS EBS `gp2` 按 3 IOPS/GiB 给基线、靠 5.4M 积分桶突发至 3,000 IOPS [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html)。500 GiB `gp2`（基线 1,500 IOPS）在 2,400 IOPS 示意负载下前 100.00 min 响应仅 1.67 ms，第 100 min `BurstBalance` 归零后 256 连接池将 `VolumeQueueLength` 钉死 256，延迟跳至 170.67 ms（102.4x，Model 3a/3b）[[15]](https://docs.aws.amazon.com/ebs/latest/userguide/using_cloudwatch_ebs.html)。即使换 `gp3`，小规格 EC2 仍受 30 min / 24 h 实例 EBS 突发限幅（`r6i.2xlarge` 基线 312.50 MB/s，600 MB/s 持续拷贝 97.83 min 耗尽 `EBSByteBalance%` 并被腰斩，Model 3c）[[14]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html) [[22]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html#ebs-metrics-nitro)。
- **独立配额 `gp3` 比超配 `gp2` 省 21.7%–55.0% 且零突发悬崖**。AWS US-East-1 公开价下（Model 4b），为买确定性 3,000–16,000 IOPS，`gp2` 被迫扩盘至 1,000–5,334 GiB（月费 100.00–533.40 USD 且吞吐死卡 250 MiB/s）；`gp3` 月费仅 45.00–417.68 USD 并提供 250–750 MiB/s 确定性带宽 [[13]](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html) [[20]](https://aws.amazon.com/ebs/pricing/)。

本文承接单机刷盘（[DATA-01](./01-btree-lsm-wal.md)）、连接池与计划跳变（[DATA-04](./04-pool-slowquery-overload.md)）、PITR 恢复（[DATA-05](./05-corruption-backup-pitr.md)）、主从高可用（[DATA-10](./10-mysql-pg-replication-ha.md)）及在线 DDL（[DATA-11](./11-sharding-online-ddl.md)）。

![大版本跨代升级须守住回滚可逆、复制追平与云盘基线四层防线](assets/26-major-db-upgrade-cloud-disk-burst/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 原地升级与隐式跳变 | 为何 7 min 的 `--link` 回滚要 3 小时？跨 OS 为何索引损坏？ | 停机与 T+30 回滚（Model 1）、`glibc` 2.28、冷统计 | `pg_upgrade --check`、`amcheck`、`checkForServerUpgrade()` |
| 第 2 章 · 逻辑复制追平算术 | 全量拷贝为何撑爆 `pg_wal`？无主键表与序列漂移如何阻断？ | WAL 槽滞留（Model 2a）、并行追平（Model 2b）、4.5 s 冻结 | `pg_stat_replication_slots`、`pg_createsubscriber`、`PAUSE` |
| 第 3 章 · 云盘突发积分悬崖 | 前 1 小时平稳为何突发百倍延迟？换 `gp3` 为何仍被限速？ | `gp2` 5.4M 桶（Model 3a/b）、EC2 30 min 窗（Model 3c）、GCP PD | `BurstBalance`、`VolumeQueueLength`、`EBSByteBalance%`、`iostat` |
| 第 4 章 · 双重共振与成本拐点 | 迁移与 Checkpoint 叠加如何核算？`gp2` 转 `gp3`/`io2` 怎么选？ | 叠加预算（Model 4a）、US-East-1 成本拐点（Model 4b） | `modify-volume`、`checkpoint_completion_target`、影子回放 |
| 第 5–6 章 · 实践与 Runbook | GitLab / Knock / RDS 蓝绿怎么做？值班与升级盯哪 12 项？ | 公开工程案例、综合推演、四路定界树 | 12 步 Runbook、`calc/26.py`、`tools/arith.py ebs_burst` |

## 第 1 章 · 生产数据库大版本升级：原地迁徙的回滚不对称与隐式计划跳变

小版本升级只换二进制、磁盘页兼容，滚动重启即可双向回退；跨大版本升级（PostgreSQL 14 → 17、MySQL 5.7 → 8.0 / 8.4 LTS）牵涉系统目录改写、优化器代价模型变化与底层操作系统库迭代。变更评审最常见的盲区，是只看“计划停机几分钟”，却漏算“上线 30 分钟发现故障时的回滚 RTO 与 RPO”。

### 1.1 原地升级与逻辑复制切流的停机及回滚不对称算术（Model 1）

PostgreSQL `pg_upgrade` 先导出旧集群系统目录并在新目录重建元数据，再用 `--copy`（逐字节拷贝）、`--clone`（XFS/Btrfs 写时拷贝）或 `--link`（同文件系统硬链接）迁移用户数据文件 [[1]](https://www.postgresql.org/docs/17/pgupgrade.html)。`--link` 把 4 TiB 数据搬运压到数十秒，但新旧目录共享底层 inode（旧 `global/pg_control` 被追加 `.old` 后缀防误启）；一旦新引擎启动产生写入或 Checkpoint，共享数据页即被新版本改写，旧二进制永久失去回起能力 [[1]](https://www.postgresql.org/docs/17/pgupgrade.html)。

MySQL 5.7 升 8.0 及 8.0 升 8.4 LTS 面对同样的单向门：启动新引擎按 `--upgrade=AUTO` 执行两步升级，原子迁移并改写 InnoDB 事务型数据字典后，官方不支持原地二进制降级 [[9]](https://dev.mysql.com/doc/refman/8.0/en/upgrading.html) [[10]](https://dev.mysql.com/doc/refman/8.4/en/upgrading.html)。在 8.0 → 8.4 原地升级中，若 `my.cnf` 残留已移除参数导致数据字典升级之后启动中止，旧 8.0 二进制也已无法重新拉起该目录。

构建【示意】4 TiB（4,096 GiB）生产主库、80,000 对象、6,000 TPS 算例，比较五条路线在计划停机窗及切流 T+30 min 被迫回滚时的真实代价（物理拷贝与快照恢复速率取 400 MiB/s，4 TiB 耗 $`4{,}096 \times 1{,}024 / 400 = 10{,}485.76\text{ s} = 174.76\text{ min}`$；30 min 累计提交 10,800,000 笔事务）。运行 `calc/26.py` 复算 Model 1：

```bash
$ python3 calc/26.py | sed -n '/MODEL 1:/,/MODEL 2a:/p'
=== MODEL 1: Major DB Upgrade Downtime & Rollback Asymmetry (4 TiB, 80k objects, 6,000 TPS, T+30 min rollback) ===
  pg_upgrade --copy 原地拷贝         | down= 10900.8 s (181.68 min) | rev=YES | rollback_RTO=  3.00 min | RPO=30.0 min (lost=10,800,000 tx)
  pg_upgrade --link 原地硬链         | down=   440.0 s (  7.33 min) | rev=NO  | rollback_RTO=174.76 min | RPO=30.0 min (lost=10,800,000 tx)
  MySQL 5.7→8.0 原地数据字典迁移         | down=   833.3 s ( 13.89 min) | rev=NO  | rollback_RTO=174.76 min | RPO=30.0 min (lost=10,800,000 tx)
  逻辑复制切流（无反向同步）                  | down=     4.5 s (  0.07 min) | rev=NO  | rollback_RTO=  2.00 min | RPO=30.0 min (lost=10,800,000 tx)
  逻辑复制切流 + 反向同步（PgBouncer PAUSE） | down=     4.5 s (  0.07 min) | rev=YES | rollback_RTO=  0.13 min | RPO= 0.0 min (lost=         0 tx)
```

![原地升级停机短却不可逆，逻辑复制配反向同步才消回滚悬崖](assets/26-major-db-upgrade-cloud-disk-burst/fig-02.svg)

三类路线的工程边界如下：

1. **原地硬链与数据字典迁移的回滚悬崖**：`pg_upgrade --copy` 停机长达 181.68 min；`--link` 叠两备库 `rsync --hard-links --size-only`（180.0 s）与首阶段统计（90.0 s）仅停 7.33 min，MySQL 5.7 → 8.0 停 13.89 min（干净关库 180.0 s + 8 万表迁移 533.3 s + 系统校验 120.0 s）。但 T+30 min 一旦被迫回退，两者均须 174.76 min 恢复旧快照且丢 1,080 万事务（`RPO = 30.0 min`）；`--copy` 虽把 RTO 缩至 3.00 min，依然丢失新库 30 min 写入。
2. **无反向同步的逻辑复制仍丢新写**：PgBouncer `PAUSE` 切流将写入冻结压到 4.5 s（LSN 排空 1.5 s + Sequence 同步 1.2 s + 提主 `RESUME` 1.8 s），旧主在线 2.00 min 可切回，但缺乏反向流仍丢 T+30 min 全部增量，账务核心库难以拍板回滚。
3. **预建反向订阅实现 `RPO = 0` 秒级回退**：切流前在旧主预配禁用状态的反向订阅，切流后立即激活并锁定 72 h 观察期禁用旧版不兼容 DDL。T+30 min 遇致命回退只需 8.0 s（0.13 min）反向冻结回切且零丢数。MySQL 8.0 → 8.4 官方 Table 4.1 亦支持回滚期内借复制回退 8.0（前提未启用 8.4 新特性）[[10]](https://dev.mysql.com/doc/refman/8.4/en/upgrading.html)；5.7 → 8.0 因 `utf8mb4_0900_ai_ci` 与新事件格式不支持 8.0 → 5.7 反向复制，切流前须以更严格的影子压测替代 [[9]](https://dev.mysql.com/doc/refman/8.0/en/upgrading.html)。

### 1.2 隐式破坏三连击：`glibc` 排序规则损坏、统计信息重置与计划跳变

升级脚本退出码为 0 后，最隐蔽的故障集中在三处语义变化：

1. **Linux `glibc` 2.28 排序规则变更致 B-Tree 索引静默损坏**：PostgreSQL 在 Linux 上默认经 `glibc` `strcoll()` 排序文本列。`glibc` 2.28（Debian 10、RHEL 8、Ubuntu 18.10+）同步 ISO 14651 / Unicode 9.0.0 规则，改变含标点、连字符与空格字符串的序关系（如 `'a-b'` 与 `'ab'`）[[6]](https://wiki.postgresql.org/wiki/Locale_data_changes)。跨 OS 物理复制、原地升系统或跨镜像恢复 `pg_basebackup` 后，磁盘旧索引按旧规则有序、新引擎按新规则二分查找，造成 `WHERE` 漏行（强制全表扫可查到）、`UNIQUE` 放行重复键及文本范围分区错位 [[6]](https://wiki.postgresql.org/wiki/Locale_data_changes) [[18]](https://docs.gitlab.com/administration/postgresql/upgrading_os/)。治理三板斧：跨 OS 走逻辑复制天然重建索引；物理迁移后查 `pg_collation` 版本差并用 `amcheck` 的 `bt_index_parent_check()` 扫损，逐一 `REINDEX CONCURRENTLY` 后 `REFRESH COLLATION VERSION` [[7]](https://www.postgresql.org/docs/17/amcheck.html) [[8]](https://www.postgresql.org/docs/17/collation.html)；新库彻底弃用 `glibc`，改用受控版本 ICU 或 PG 17 内置 `LOCALE_PROVIDER = builtin`（`C.UTF-8`）[[8]](https://www.postgresql.org/docs/17/collation.html)。
2. **统计信息重置引爆切流全表扫**：PostgreSQL 13–17 `pg_upgrade` 不迁移 `pg_statistic`（直至 PG 18 才支持默认迁移）[[1]](https://www.postgresql.org/docs/17/pgupgrade.html)。空统计下优化器按默认选择率估算，把高频连接误判为 Nested Loop 或大表全表扫，秒级打满 CPU 与磁盘读。放量前必跑 `vacuumdb --all --analyze-in-stages -j <N>`，按目标桶 1 → 10 → 100 三档递进，几十秒内先补齐基线统计 [[1]](https://www.postgresql.org/docs/17/pgupgrade.html)。
3. **优化器代价模型与默认参数漂移**：PostgreSQL CTE 内联与 JIT 阈值变化、MySQL 8.0 默认 `utf8mb4_0900_ai_ci` 引发跨字符集连接索引失效、MySQL 8.4 禁用 `mysql_native_password` 等变更，均会诱发局部 SQL 10x–100x 计划跳变 [[9]](https://dev.mysql.com/doc/refman/8.0/en/upgrading.html) [[11]](https://dev.mysql.com/doc/mysql-shell/8.4/en/mysql-shell-utilities-upgrade.html)。上线前须用只读影子流量回放比对 Top 200 SQL 缓冲页与耗时分布（参见 [DATA-04](./04-pool-slowquery-overload.md)）。

## 第 2 章 · 逻辑复制跨代追平算术：复制槽爆盘、并行 Apply 与 4.5 秒冻结切流

PostgreSQL 原生 `PUBLICATION`/`SUBSCRIPTION`、`pglogical` 与 MySQL GTID 逻辑复制在百 GiB 测试库极顺畅，但放到 4 TiB 繁忙主库，若未算清槽滞留、追平收敛与序列同步三组核心算术，会在全量拷贝或切流瞬间打垮主库。

### 2.1 全量拷贝期 WAL 复制槽堆积与 `physical2logical` 破局（Model 2a）

常规 `copy_data = true` 初始化期间，逻辑复制槽的 `restart_lsn` 牢牢锁在导出快照时刻，旧主期间产生的所有 WAL 段均无法回收 [[2]](https://www.postgresql.org/docs/17/logical-replication.html)。设【示意】主库容量 $`V_{\text{db}} = 4{,}096\text{ GiB}`$，平峰 WAL 速率 $`R_{\text{wal}} = 25.0\text{ MiB/s}`$（87.9 GiB/h），夜间低谷 12.5 MiB/s（43.9 GiB/h），主库配置防爆盘护栏 `max_slot_wal_keep_size = 512 GiB` [[5]](https://www.postgresql.org/docs/17/monitoring-stats.html) [[21]](https://www.postgresql.org/docs/17/runtime-config-replication.html)：

$$T_{\text{copy}} = \frac{V_{\text{db}}}{R_{\text{copy}}}, \qquad W_{\text{slot}} = R_{\text{wal}} \cdot T_{\text{copy}} = V_{\text{db}} \cdot \frac{R_{\text{wal}}}{R_{\text{copy}}}$$

运行 `calc/26.py` 复算 Model 2a：

```bash
$ python3 calc/26.py | sed -n '/MODEL 2a:/,/MODEL 2b:/p'
=== MODEL 2a: Logical Replication Full-Copy WAL Retention (4 TiB, WAL=25.0 MiB/s = 87.9 GiB/h, cap=512 GiB) ===
  copy_data 限速 80 MiB/s                  | dur=14.56 h | WAL@25=1280.00 GiB (2.50x cap) | WAL@12.5=640.00 GiB | SLOT_INVALIDATED
  copy_data 限速 160 MiB/s                 | dur= 7.28 h | WAL@25= 640.00 GiB (1.25x cap) | WAL@12.5=320.00 GiB | SLOT_INVALIDATED
  copy_data 高速 320 MiB/s                 | dur= 3.64 h | WAL@25= 320.00 GiB (0.62x cap) | WAL@12.5=160.00 GiB | SAFE
  physical2logical（物理备库转逻辑）              | dur= 0.25 h | WAL@25=  21.97 GiB (0.04x cap) | WAL@12.5= 10.99 GiB | SAFE
```

![低速全量拷贝会撑爆 512 GiB 复制槽，physical2logical 压 WAL 至 22 GiB](assets/26-major-db-upgrade-cloud-disk-burst/fig-04.svg)

常规 `copy_data` 陷入两难：限速 80 或 160 MiB/s 保护旧主 I/O，拷贝拉长至 14.56 h / 7.28 h，平峰攒出 1,280.00 / 640.00 GiB WAL 直接击穿 512 GiB 护栏导致槽失效（未设护栏则写满 `pg_wal` 宕机，参见 [DATA-24](./24-derived-data-stream-consistency.md)）；即便夜间 12.5 MiB/s 低谷，80 MiB/s 仍攒 640.00 GiB 越线。拉高到 320 MiB/s 虽压进 320.00 GiB，却又把主库云盘读带宽拉爆。

破局路线是 `physical2logical`：先用物理流复制或卷快照拉起同版本物理备库，在旧主建逻辑槽取精确 LSN，令备库按 `recovery_target_lsn` 追平停库，在离线备库本地执行 `pg_upgrade --link` 升大版本（备库无业务流量，失败可弃用重拉），再通过 `CREATE SUBSCRIPTION ... (copy_data = false)` 与 `pg_replication_origin_advance()` 按该精确 LSN 接续逻辑增量；15 min（0.25 h）内完成切换，WAL 滞留仅 21.97 GiB（平峰）或 10.99 GiB（低谷），仅占红线 4.3%。须注意适用边界：PostgreSQL 17 新增的内置工具 `pg_createsubscriber` 要求源主库与目标物理备库处于**相同大版本与同一 system identifier** [[4]](https://www.postgresql.org/docs/17/app-pgcreatesubscriber.html)，不能直接把 PG 14 备库一步升成 PG 17；但它可将 PG 17+ 物理备库免手工位点操作地直接转为逻辑订阅者，既适用于同大版本跨 OS 迁移，也可作为未来 PG 17 → 18 跨代前先转逻辑再对订阅端执行 `pg_upgrade` 的标准化前置步。

### 2.2 增量追平收敛：单线程 Apply 瓶颈、并行订阅与无主键表灾难（Model 2b）

历史数据就位后，追平收敛的充要条件是订阅端有效 Apply 速率 $`R_{\text{apply}} > R_{\text{wal}}`$，耗时 $`T_{\text{catchup}} = W_{\text{backlog}} / (R_{\text{apply}} - R_{\text{wal}})`$。PostgreSQL 单 `SUBSCRIPTION` 默认仅 1 个串行 Apply Worker（PG 16 `streaming = parallel` 仅并行大在途事务）[[2]](https://www.postgresql.org/docs/17/logical-replication.html)。而无主键表若设 `REPLICA IDENTITY FULL`，订阅端每条 `UPDATE`/`DELETE` 触发一次全表顺序扫（1,000 万行约 50 ms/行 = 20 rows/s，有效吞吐仅 0.10 MiB/s）[[3]](https://www.postgresql.org/docs/17/logical-replication-restrictions.html)。复算 Model 2b：

```bash
$ python3 calc/26.py | sed -n '/MODEL 2b:/,/MODEL 3a:/p'
=== MODEL 2b: Incremental Catch-Up Convergence ===
  单 Apply 线程（平峰 25 MiB/s，320 GiB 积压）           | backlog=320.00 GiB | net= +5.00 MiB/s | 1092.27 min (18.20 h)
  单 Apply 线程（高峰 35 MiB/s，320 GiB 积压）           | backlog=320.00 GiB | net= -5.00 MiB/s | DIVERGES (inf)        
  4 路并行订阅 + parallel streaming（320 GiB）        | backlog=320.00 GiB | net=+70.00 MiB/s |   78.02 min ( 1.30 h)
  physical2logical 22 GiB + 4 路并行订阅            | backlog= 21.97 GiB | net=+70.00 MiB/s |    5.36 min ( 0.09 h)
  无主键表 REPLICA IDENTITY FULL（行扫退化）             | backlog=320.00 GiB | net=-24.90 MiB/s | DIVERGES (inf)        
```

单线程 Apply（30 MiB/s）平峰追平 320 GiB 需 18.20 h，遇 35 MiB/s 早高峰净速率转负（-5.00 MiB/s）彻底发散；按业务簇拆为 4 路独立订阅叠 `streaming = parallel`（95 MiB/s，净追平 +70.00 MiB/s），320 GiB 缩至 78.02 min，配 `physical2logical` 21.97 GiB 积压仅需 5.36 min。迁移前须彻底清退无主键高频更新表并锁死 DDL（逻辑复制不自动同步 DDL，未同步结构变更会即刻中断 Apply）[[3]](https://www.postgresql.org/docs/17/logical-replication-restrictions.html)。

### 2.3 4.5 秒冻结切流协议、序列漂移与反向复制建链

PostgreSQL 17 及以前逻辑复制不复制 Sequence 推进值，漏同步会导致新主放开写入后大面积报主键冲突 [[3]](https://www.postgresql.org/docs/17/logical-replication-restrictions.html)。借助 PgBouncer `PAUSE` 将写冻结压在 4.5 s 内完成四步收口：

![零停机跨代切流靠 PAUSE、位点对齐、序列同步与反向订阅四步收口](assets/26-major-db-upgrade-cloud-disk-burst/fig-03.svg)

1. **T+0.0 s（阻断写）**：PgBouncer 执行 `PAUSE <db>` 挂起新事务防应用报错；旧主设 `default_transaction_read_only = on` 并终止残留写会话。
2. **T+1.5 s（位点对齐）**：轮询确认旧主终态 `pg_current_wal_lsn()` 等于复制槽 `confirmed_flush_lsn` 及新主重放位点，确保尾部零遗漏。
3. **T+2.7 s（Sequence 跃迁）**：读取旧主 `pg_sequences`，在新主批量执行 `setval(seq, last_value + 1000, true)` 消除自增冲突。
4. **T+4.5 s（放行与反向保险）**：解除新主只读、切池指向并 `RESUME`，随即删正向订阅并在新主向旧主启动预配反向订阅，锁住 T+30 min 8.0 s `RPO = 0` 回滚能力。

## 第 3 章 · 云块存储突发积分耗尽悬崖：EBS `gp2`/`gp3`、EC2 突发带宽与 GCP PD 限速

许多数据库升级或全量备份在前 30–90 分钟延迟平稳，突然在无外部流量突增时几十秒内全面超时，监控呈现垂直“直角悬崖”。根因在于云块存储卷级与虚拟机实例级两重隐式令牌桶积分的同时归零。

### 3.1 AWS EBS `gp2` 5.4M 积分桶耗尽倒计时算术（Model 3a）

AWS EBS `gp2` 按容量给基线 $`I_{\text{base}}(V) = \max(100,\; \min(16{,}000,\; 3V))`$，小于 1,000 GiB 的卷配固定 $`5{,}400{,}000`$（5.4M）I/O 积分桶以支持最高 3,000 IOPS 突发，每秒按基线补积分、每次 I/O（含操作系统 `TRIM`）扣 1 积分；单卷吞吐硬顶 250 MiB/s，其中 170 GiB 及以下硬封顶 128 MiB/s（即便满积分也无法突破）、170–334 GiB 仅在有积分时可突发至 250 MiB/s、334 GiB 及以上稳态即可达 250 MiB/s [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html) [[15]](https://docs.aws.amazon.com/ebs/latest/userguide/using_cloudwatch_ebs.html)。持续负载 $`I_{\text{base}} < D \le 3{,}000`$ 时，满桶耗尽倒计时与空载补满耗时为：

$$T_{\text{deplete}} = \frac{5{,}400{,}000}{D - I_{\text{base}}}, \qquad T_{\text{refill}} = \frac{5{,}400{,}000}{I_{\text{base}}}$$

运行 `calc/26.py` 复算 Model 3a（亦可运行 `python3 tools/arith.py ebs_burst 200 2400` 随时速算）：

```bash
$ python3 calc/26.py | sed -n '/MODEL 3a:/,/MODEL 3b:/p'
=== MODEL 3a: AWS EBS gp2 5.4M Burst Credit Depletion & Idle Refill ===
     100 GiB | base=  300 IOPS | @3000= 33.33 min | @2400= 42.86 min | refill=5.00 h | post_drop=8.00x
     200 GiB | base=  600 IOPS | @3000= 37.50 min | @2400= 50.00 min | refill=2.50 h | post_drop=4.00x
     500 GiB | base= 1500 IOPS | @3000= 60.00 min | @2400=100.00 min | refill=1.00 h | post_drop=1.60x
     800 GiB | base= 2400 IOPS | @3000=150.00 min | @2400=SUSTAINED  | refill=0.62 h | post_drop=1.00x
    1000 GiB | base= 3000 IOPS | @3000=SUSTAINED  | @2400=SUSTAINED  | refill=N/A    | post_drop=1.00x
```

200 GiB `gp2` 在 20 min 冒烟压测中全程享受 3,000 IOPS 突发，上线持续 2,400 IOPS 至第 50.00 min 积分归零，IOPS 骤跌 4.00x 至 600；100 GiB 卷 42.86 min 后暴跌 8.00x 至 300，空载回满要 5.00 h，持续施压下永远无法自愈。

### 3.2 跌回基线后的排队尾延迟悬崖（Model 3b）

500 GiB `gp2` 从突发 3,000 IOPS 跌回基线 1,500 IOPS，服务能力腰斩 50%，为何数据库延迟却跳涨百倍？因为在 $`\lambda < \mu`$ 稳态区按 M/M/1 近似有 $`W = 1/(\mu - \lambda)`$、$`L = \rho/(1-\rho)`$，而跨过 $`\lambda \ge \mu_{\text{base}}`$ 饱和线后，并发迅速顶满数据库连接池或刷脏并发上限 $`Q_{\text{cap}}`$，由 Little 定律给出 $`W_{\text{sat}} = Q_{\text{cap}} / \mu_{\text{base}}`$。复算 Model 3b：

```bash
$ python3 calc/26.py | sed -n '/MODEL 3b:/,/MODEL 3c:/p'
=== MODEL 3b: 500 GiB gp2 Queue & Latency Cliff (Burst 3,000 IOPS -> Base 1,500 IOPS) ===
  offered=   900 IOPS | burst: q= 0.43, W= 0.48 ms | base: q=   1.5, W=  1.67 ms (  3.5x) | STABLE   
  offered=  1200 IOPS | burst: q= 0.67, W= 0.56 ms | base: q=   4.0, W=  3.33 ms (  6.0x) | STABLE   
  offered=  1425 IOPS | burst: q= 0.90, W= 0.63 ms | base: q=  19.0, W= 13.33 ms ( 21.0x) | STABLE   
  offered=  1800 IOPS | burst: q= 1.50, W= 0.83 ms | base: q= 128.0, W= 85.33 ms (102.4x) | SATURATED
  offered=  2400 IOPS | burst: q= 4.00, W= 1.67 ms | base: q= 256.0, W=170.67 ms (102.4x) | SATURATED
```

![500 GiB gp2 突发积分耗尽瞬间，2,400 IOPS 响应延迟跳升 102 倍](assets/26-major-db-upgrade-cloud-disk-burst/fig-05.svg)

突发期 2,400 IOPS 延迟仅 1.67 ms、队列 4.0，延迟监控全绿；第 100 min `BurstBalance` 触零瞬间，95% 基线水位（1,425 IOPS）即跳涨 21.0x 至 13.33 ms，1,800 / 2,400 IOPS 直接将队列钉死在 128 / 256，延迟飙升至 85.33 / 170.67 ms（均跳涨 102.4x），同时经 WAL `fsync` 串行提交击垮全库吞吐（参见 [DATA-01](./01-btree-lsm-wal.md)）。宿主机 `iostat -xz 1` 呈现典型限速指纹：`%util` 逼近 100%、`aqu-sz` 破百、`await` 破百毫秒，而 `r/s + w/s` 被刀切般压平在 1,500 IOPS。

### 3.3 第二重令牌桶：EC2 实例级 EBS 突发窗口与 GCP Persistent Disk 限速（Model 3c）

即便卷已升至高配 `gp3`/`io2`，小规格虚拟机仍受实例级 EBS 带宽突发桶约束。AWS EC2 `r6i` 系列中，仅 `r6i.8xlarge` 及以上提供持续 10,000 Mbps（1,250 MB/s）/ 40,000 IOPS 专属带宽；`r6i.4xlarge` 及以下每 24 小时仅支持 30 min 满速率突发，耗尽 `EBSByteBalance%` / `EBSIOBalance%` 后全部挂载卷的聚合流量被 Hypervisor 硬封顶回实例基线 [[14]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html) [[22]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html#ebs-metrics-nitro)。复算 Model 3c（600 MB/s 持续拷贝）：

```bash
$ python3 calc/26.py | sed -n '/MODEL 3c:/,/MODEL 4a:/p'
=== MODEL 3c: EC2 Nitro EBS-Optimized 30-min/24h Instance Burst Cliff (demand=600 MB/s) ===
  r6i.xlarge   | base= 156.25 MB/s (  6000 IOPS) | max=1250.00 MB/s | @600MB/s= 73.94 min | clamp=3.84x
  r6i.2xlarge  | base= 312.50 MB/s ( 12000 IOPS) | max=1250.00 MB/s | @600MB/s= 97.83 min | clamp=1.92x
  r6i.8xlarge  | base=1250.00 MB/s ( 40000 IOPS) | max=1250.00 MB/s | @600MB/s=SUSTAINED  | clamp=1.00x
```

`r6i.xlarge` 在 73.94 min 后被压降 3.84x 至 156.25 MB/s，`r6i.2xlarge` 在 97.83 min 后封顶 312.50 MB/s（298.02 MiB/s）。此时单卷指标全正常，须查 `EBSByteBalance%` 与 Nitro 越界指标 `InstanceEBSThroughputExceededCheck` 定界 [[22]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html#ebs-metrics-nitro)。GCP Persistent Disk 虽无 5.4M 积分桶，但存在两处隐蔽封顶：同 VM 多块同型盘仅共享一份基线（挂两块 1,000 GiB `pd-balanced` 等同单块 2,000 GiB），且 IOPS 为读写半双工共享配额，仍受 VM vCPU 出口带宽封顶 [[17]](https://cloud.google.com/compute/docs/disks/performance)：

| 云块存储类型 | 基线与容量公式（$`x`$ 为容量 GiB） | 突发机制与隐藏封顶 | 跨卷 / 实例共享特征 |
|---|---|---|---|
| AWS EBS `gp2` | `max(100, min(16000, 3x))` IOPS；吞吐封顶 250 MiB/s | 5.4M 积分桶突发至 3,000 IOPS，归零跌回基线 [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html) | 单卷独立，再受 EC2 30 min / 24 h 限幅 [[14]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html) |
| AWS EBS `gp3` | 恒定 3,000 IOPS + 125 MiB/s，标准 Region 独立配至 80,000 IOPS / 2,000 MiB/s（Outposts 16,000 / 1,000） | 无突发积分桶，确定性稳态 [[12]](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html) [[13]](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html) | 仍受 EC2 实例级基线与突发封顶 |
| AWS EBS `io2` | 最高 64,000 IOPS（Block Express 达 256k / 4,000 MiB/s） | 无突发桶，99.999% 耐久度与亚毫秒抖动 [[13]](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html) | 仍受 EC2 实例级基线封顶 |
| GCP `pd-balanced` | IOPS `min(inst, 6x+3000, 80000)`；吞吐 `min(inst, 0.28x+140, 1200)` MiB/s | 无积分桶，小盘与小 vCPU 机型提前封顶 [[17]](https://cloud.google.com/compute/docs/disks/performance) | 基线按 VM 每盘型共享 1 份；IOPS 半双工、吞吐全双工 |
| GCP `pd-ssd` | IOPS `min(inst, 30x+6000, 100000)`；吞吐 `min(inst, 0.48x+240, 1200)` MiB/s | 区域型写上限降至 80,000 IOPS / 1,000 MiB/s [[17]](https://cloud.google.com/compute/docs/disks/performance) | 同 VM 多块同型盘合并按总容量计上限 |

## 第 4 章 · 大版本升级 × 云盘限速的双重共振治理与成本拐点

将数据库大版本升级与云盘限速叠在同一时间轴上，即形成五步正反馈雪崩：冷统计或未限速拷贝将 IOPS 推至 6,200–6,800 → 叠加 Checkpoint 加速耗尽 `gp2` 5.4M 桶与 EC2 30 min 突发桶 → 卷与实例同时跌回基线 → `VolumeQueueLength` 锁死 256、延迟跳至 170.67 ms → 连接池爆满重连放大风暴，而选了 `--link` 的集群此时回滚须耗时 175 min。

![冷统计信息叠加云盘突发耗尽，五步引爆数据库大版本切流雪崩](assets/26-major-db-upgrade-cloud-disk-burst/fig-06.svg)

### 4.1 迁移读 + 业务写 + Checkpoint 叠加吞吐预算算术（Model 4a）

评审升级前须按“最坏叠加态”核算预算，确保稳态 OLTP、迁移/预热与 Checkpoint 三者之和低于卷基线与实例基线较小值的 80%（突发积分一律按 0 计）。【示意】算例：稳态 OLTP 2,200 IOPS / 55 MiB/s；无节流拷贝 2,600 IOPS / 240 MiB/s（冷统计全表扫 3,200 IOPS / 180 MiB/s）；Checkpoint 1,400 IOPS / 95 MiB/s。对照 `r6i.2xlarge`（基线 298.02 MiB/s）上的 500 GiB `gp2` 与治理态 `gp3`（6,000 IOPS / 350 MiB/s + 限速拷贝 80 MiB/s + `checkpoint_completion_target = 0.9` + 预热 `ANALYZE`）。复算 Model 4a：

```bash
$ python3 calc/26.py | sed -n '/MODEL 4a:/,/MODEL 4b:/p'
=== MODEL 4a: Upgrade x Cloud Disk Resonance Budget (r6i.2xlarge base=298.02 MiB/s) ===
  无节流逻辑拷贝 + Checkpoint（500 GiB gp2）          | IOPS=  6200/ 1500 (4.13x) | BW=  390/250.00 MiB/s (1.56x) | OVERLOAD
  切流后冷统计信息全表扫 + 刷脏（500 GiB gp2）              | IOPS=  6800/ 1500 (4.53x) | BW=  330/250.00 MiB/s (1.32x) | OVERLOAD
  治理态：gp3(6k/350) + 限速拷贝 + 预热 ANALYZE        | IOPS=  3600/ 6000 (0.60x) | BW=  185/298.02 MiB/s (0.62x) | HEALTHY 
```

治理落地三条抓实动作：迁移拷贝工具强制显式限流（`pg_basebackup --max-rate=80M`、`rsync --bwlimit`、限制 `max_sync_workers_per_subscription`）；PostgreSQL 调 `checkpoint_completion_target = 0.9` 与 `max_wal_size`，MySQL 将 `innodb_io_capacity` 与 `innodb_io_capacity_max` 锚定在卷基线的 50% 与 80% 内；切流前 72 小时在新版只读克隆上完成分阶段 `ANALYZE`、`amcheck` 与影子流量回放，确认 IOPS 与带宽峰值分别留出 40.0% 与 37.9% 余量（利用率 60.0% / 62.1%）后签发切流许可。

### 4.2 `gp2` → `gp3` / `io2` 成本收益拐点算术（Model 4b）

按 AWS US-East-1 公开目录价核算 [[20]](https://aws.amazon.com/ebs/pricing/)：

- **`gp2`**：0.10 USD / GiB-月，买确定性基线 IOPS 须超配容量至 $`\max(V_{\text{req}}, \lceil I / 3 \rceil)`$ GiB 且吞吐封顶 250 MiB/s。
- **`gp3`**：0.08 USD / GiB-月（自带 3,000 IOPS + 125 MiB/s），超额按 0.005 USD / IOPS-月与 0.04 USD / MiB/s-月计费。
- **`io2`**：0.125 USD / GiB-月 + 0.065 USD / IOPS-月（32,000 IOPS 内），提供 99.999% 耐久度与亚毫秒抖动。

运行 `calc/26.py` 复算 Model 4b：

```bash
$ python3 calc/26.py | sed -n '/MODEL 4b:/,$p'
=== MODEL 4b: AWS US-East-1 Monthly Cost Break-Even (gp2 over-provisioned vs gp3 vs io2) ===
  500 GiB / 3,000 IOPS / 250 MiB/s     | gp2( 1000 GiB,BW=OK  )=$100.00 | gp3=$ 45.00 (-55.0%) | io2=$ 257.50 (5.72x gp3)
  1,000 GiB / 6,000 IOPS / 400 MiB/s   | gp2( 2000 GiB,BW=FAIL)=$200.00 | gp3=$106.00 (-47.0%) | io2=$ 515.00 (4.86x gp3)
  2,000 GiB / 10,000 IOPS / 500 MiB/s  | gp2( 3334 GiB,BW=FAIL)=$333.40 | gp3=$210.00 (-37.0%) | io2=$ 900.00 (4.29x gp3)
  4,096 GiB / 16,000 IOPS / 750 MiB/s  | gp2( 5334 GiB,BW=FAIL)=$533.40 | gp3=$417.68 (-21.7%) | io2=$1552.00 (3.72x gp3)
```

![按需独立配置 IOPS 的 gp3 比超配 gp2 省 22%–55% 且无突发悬崖](assets/26-major-db-upgrade-cloud-disk-burst/fig-07.svg)

在 `gp2` 可覆盖的 3,000–16,000 IOPS 四档对照下，`gp3` 比超配 `gp2` 便宜 21.7%–55.0%，同时突破 250 MiB/s 硬顶并消灭积分桶，且支持在线无停机 `modify-volume` 热切（两次修改间隔至少 6 h 冷却期）[[12]](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html) [[13]](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html)。标准 Region 下 `gp3` 现已可独立配至 80,000 IOPS / 2,000 MiB/s，`io2` 费用为 `gp3` 的 3.72x–5.72x，仅建议用于单卷超过 80,000 IOPS / 2,000 MiB/s（Block Express 最高 256k / 4,000 MiB/s）、或对 WAL `fsync` 亚毫秒尾延迟与 99.999% 耐久度有硬性 SLA 的核心账务主卷。

## 第 5 章 · 公开工程实践与综合治理复盘

### 5.1 【厂商公告】GitLab 的 `physical2logical` 零停机升级与 `glibc` 治理

GitLab 官方 PostgreSQL 操作系统升级文档详述了跨 `glibc` 2.28 边界（CentOS 7 `2.17` / Ubuntu 18.04 `2.27` 升至 RHEL 8 / Debian 10 `2.28`）未重建文本索引引发的 CI Runner 标签匹配失效等隐蔽故障，提供了 `pg_collation` 核查 SQL、`REINDEX` 与 `ALTER DATABASE ... REFRESH COLLATION VERSION` 标准流程 [[18]](https://docs.gitlab.com/administration/postgresql/upgrading_os/)。此外，在多 TiB 级大库跨代实践（如 GitLab 开源的零停机逻辑升级变更模板）中，工程界普遍放弃高风险全量 `copy_data`，改用 `physical2logical`：由级联物理备库按精确 `recovery_target_lsn` 对齐逻辑槽、在备库原地 `pg_upgrade --link` 升级后转入逻辑追平，再以 PgBouncer `PAUSE`/`RESUME` 与反向逻辑复制实现秒级切流与跨 `glibc` 无损演进。

### 5.2 【公开实践】Knock 的 Aurora PostgreSQL 11→15 零停机升级（2023）

2023 年底，Knock 工程团队在博客公开了 AWS RDS PostgreSQL 11 停服前从 11.9 跨四代直升 15.3 的零停机手册 [[19]](https://knock.app/blog/zero-downtime-postgres-upgrades)。为满足 60 s 内停机与零 API 错误约束，团队在新 15.3 集群重建库表分区与角色，在旧主建 `PUBLICATION` 追平，配合应用路由短暂冻结、位点确认与序列校验平滑切换，证明逻辑复制不仅能跨多代一次性升级，更能把人工操作沉淀为可在预发反复演练的幂等流程。

### 5.3 【厂商公告】AWS RDS Blue/Green Deployments 的托管边界

AWS RDS Blue/Green Deployments 支持 RDS for PostgreSQL 与 MySQL 跨大版本蓝绿升级，配合 RDS Proxy 可将切流压在 1 min 内 [[16]](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/blue-green-deployments.html)。官方文档明确指出，RDS for PostgreSQL 跨大版本蓝绿底层仍走逻辑复制，因此同样受限于全表主键/Replica Identity 要求、非日志表与 DDL 不同步，以及绿色参数组必须配足 `max_logical_replication_workers` 否则静默漏库的约束 [[16]](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/blue-green-deployments.html)。

### 5.4 【示意】4 TiB 核心交易库从 PG 14（`gp2`）升至 PG 17（`gp3`）综合推演

汇合 `calc/26.py` 四组模型（4 TiB、80,000 对象、6,000 TPS、WAL 25.0 MiB/s 示意对照）：

| 治理维度 | 原高危方案（原地 `--link` + `gp2` / 低速拷贝） | 治理后方案（`physical2logical` + 反向同步 + `gp3`） | 量化收益（`calc/26.py`） |
|---|---|---|---|
| 计划写入停机窗 | `--link` 7.33 min（`--copy` 181.68 min） | PgBouncer `PAUSE` 冻结 4.5 s（0.07 min） | 停机压缩 97.8x（Model 1） |
| T+30 min 紧急回滚 | 快照恢复 174.76 min，丢 1,080 万事务 | 反向订阅切回 8.0 s（0.13 min），RPO = 0 | 消除回滚悬崖（Model 1） |
| 主库复制槽 WAL | 80 MiB/s 保留 1,280.00 GiB（撞穿 512 GiB） | `physical2logical` 仅保留 21.97 GiB（4.3%） | 滞留压降 58.3x（Model 2a） |
| 增量追平收敛 | 单线程追平 320 GiB 需 18.20 h（高峰发散） | 21.97 GiB + 4 路并行订阅仅 5.36 min | 追平缩至分钟级（Model 2b） |
| 云盘限速与月费 | 500 GiB `gp2` 100 min 延迟跳 102.4x（100–533 USD） | 独立 `gp3` 零突发，叠加峰值占基线 60% | 悬崖消除，省 21.7%–55.0%（Model 3/4） |

## 第 6 章 · 值班与升级 Runbook 检查清单

遇大版本切流后慢查询暴涨、复制槽告急或云盘延迟百毫秒断崖时，先按四路定界树 5 分钟分流，再逐条执行以下 12 项检查：

![升级计划跳变、复制槽爆盘与云盘突发限速四路定界树](assets/26-major-db-upgrade-cloud-disk-burst/fig-08.svg)

- [ ] **1. 锁定 T+30 min 回滚 RTO/RPO 门禁**：评审单写明 `pg_upgrade --link` / MySQL 原地数据字典升级的不可降级代价。判据：核心库要求回滚 RTO < 1 min 且 `RPO = 0`。动作：核心库采用 `physical2logical` + 预建反向逻辑订阅，升级前 1 h 冻结 DDL。
- [ ] **2. 跑通官方兼容性预检**：PostgreSQL 跑 `pg_upgrade --check`；MySQL 跑 Shell `util.checkForServerUpgrade()` [[1]](https://www.postgresql.org/docs/17/pgupgrade.html) [[11]](https://dev.mysql.com/doc/mysql-shell/8.4/en/mysql-shell-utilities-upgrade.html)。判据：0 Error 项、认证插件与字符集（`utf8mb4_0900_ai_ci`）已在驱动层验证。动作：清理 `my.cnf` 废弃参数并先在预发冷启验证，防数据字典升级后启动报错。
- [ ] **3. 审计 `glibc` 排序规则与 `amcheck` 索引完整性**：查 `ldd --version` 与 `SELECT collname, collversion, pg_collation_actual_version(oid) FROM pg_collation WHERE collprovider = 'c' AND collversion IS DISTINCT FROM pg_collation_actual_version(oid);` [[18]](https://docs.gitlab.com/administration/postgresql/upgrading_os/)。判据：`bt_index_parent_check()` 返回 0 损坏 [[7]](https://www.postgresql.org/docs/17/amcheck.html)。动作：跨 OS 优先逻辑复制；物理升级失配即 `REINDEX CONCURRENTLY` 后 `REFRESH COLLATION VERSION`，新库选 ICU 或内置 `C.UTF-8`。
- [ ] **4. 清查无主键表与长事务阻塞**：筛选缺失 `PRIMARY KEY` 且依赖 `REPLICA IDENTITY FULL` 的表及运行超 5 min 的长事务。判据：0 张高频更新业务表无主键、建槽前无长事务阻塞快照。动作：补主键或移出发布清单，优雅终止阻塞长事务。
- [ ] **5. 核算 `pg_stat_replication_slots` 与 `max_slot_wal_keep_size`**：用 Model 2a 算 `WAL_retained = R_wal * T_copy`，核查 `pg_stat_replication_slots` [[5]](https://www.postgresql.org/docs/17/monitoring-stats.html) 与 `max_slot_wal_keep_size` [[21]](https://www.postgresql.org/docs/17/runtime-config-replication.html)。判据：已设护栏小于 `pg_wal` 剩余空间 60% 且预计滞留低于护栏 50%。动作：超 1 TiB 库禁用低速 `copy_data`，跨代采用备库 `physical2logical`（同大版本 PG 17+ 可用 `pg_createsubscriber` [[4]](https://www.postgresql.org/docs/17/app-pgcreatesubscriber.html)）；`pg_wal` 破 75% 立即限流或 `pg_drop_replication_slot()` 保主库。
- [ ] **6. 监控增量追平斜率与并行 Apply**：观测 `pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)` 或 MySQL `Seconds_Behind_Source` 斜率。判据：延迟单调下降且 `R_apply - R_wal > 0`。动作：拆 4–8 路并行订阅并启 `streaming = parallel`，全量期暂删非唯一二级索引。
- [ ] **7. 严守 4.5 s 冻结切流与 Sequence 同步**：经 PgBouncer `PAUSE` 停写、核对 `confirmed_flush_lsn` 等于旧主终态 LSN 后批量 `setval()` 推进 Sequence。判据：切流后 0 主键冲突、反向订阅 60 s 内进入 `streaming`。动作：位点不齐自动中止并 `RESUME` 退回旧主。
- [ ] **8. 放量前完成分阶段 `ANALYZE` 与影子流量比对**：跑 `vacuumdb --all --analyze-in-stages -j 8` [[1]](https://www.postgresql.org/docs/17/pgupgrade.html) 并回放 24–72 h 影子读。判据：`last_analyze` 全覆盖，Top 200 SQL 无单条恶化超 3x。动作：对跳变 SQL 补扩展统计 `CREATE STATISTICS` 或加索引，严禁冷统计切流。
- [ ] **9. 配齐 `BurstBalance` 与 `VolumeQueueLength` 阶梯告警**：CloudWatch 盯 `BurstBalance`（< 40% 告警、< 20% 紧急）、`VolumeQueueLength`（> 1 / 1,000 IOPS）与 `VolumeIOPSExceededCheck` [[15]](https://docs.aws.amazon.com/ebs/latest/userguide/using_cloudwatch_ebs.html)。判据：核心库卷无积分桶或 `BurstBalance == 100%`。动作：触发 < 50% 的 `gp2` 立即排期迁 `gp3`。
- [ ] **10. 用 `iostat -xz` 30 秒定界卷级与实例级限速**：跑 `iostat -xz 1 5` 查 `r/s + w/s`、`aqu-sz`、`await` 与 `%util`。判据：IOPS 被切平在 `3 * GiB` 且 `aqu-sz` 破百、`await > 20 ms` 为卷限速；单卷未满而整机吞吐卡死 156 / 312 MB/s 立即查 EC2 `EBSByteBalance%` / `EBSIOBalance%` [[14]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html) [[22]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html#ebs-metrics-nitro)。动作：立即限速备份拷贝、大表 `REINDEX` 或调低 `innodb_io_capacity_max`。
- [ ] **11. 执行 `gp2` 紧急扩卷 / 热切 `gp3` 止血**：确认卷突发耗尽即跑 `aws ec2 modify-volume --volume-id <vol-id> --volume-type gp3 --iops 6000 --throughput 400`（6 h 冷却期内改降载或切主备）[[13]](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html)。判据：数分钟内 `VolumeQueueLength < 4`、`await` 回落 1–3 ms。动作：事后盘点所有 `< 1,000 GiB` `gp2` 卷批量迁 `gp3`，并核查机型是否需升配至非突发专属 EBS 带宽规格。
- [ ] **12. 72 小时稳态验收与废槽安全退场**：切流后保持反向订阅 24–72 h 覆盖完整高峰与备份周期。判据：72 h 零计划回退、零 `BurstBalance`/`EBSByteBalance%` 消耗、卷与实例基线利用率 < 65%。动作：确认不回滚后按序删反向订阅与旧主残留复制槽防锁 WAL，回填实测数据至 `calc/26.py`。

## 延伸阅读

- [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性约定与写放大](./01-btree-lsm-wal.md)：对照 WAL 组提交与单次 `fsync` 延迟如何被云盘限速放大。
- [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：深入冷统计信息与计划跳变在闭环连接池中的排队放大。
- [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：核对物理快照恢复 RTO 下界。
- [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) 与 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)：衔接到并行回放、GTID 对齐与在线迁移限流。
- [DATA-24｜缓存与流存储｜派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次](./24-derived-data-stream-consistency.md)：对照 CDC 复制槽积压爆盘与背压共性。

## 参考文献

[1] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: `pg_upgrade` (`--link`, `--clone`, Standby `rsync` & Post-Upgrade Statistics) [https://www.postgresql.org/docs/17/pgupgrade.html](https://www.postgresql.org/docs/17/pgupgrade.html)

[2] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Logical Replication Architecture & Parallel Streaming [https://www.postgresql.org/docs/17/logical-replication.html](https://www.postgresql.org/docs/17/logical-replication.html)

[3] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Logical Replication Restrictions (DDL, Sequences & Replica Identity) [https://www.postgresql.org/docs/17/logical-replication-restrictions.html](https://www.postgresql.org/docs/17/logical-replication-restrictions.html)

[4] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: `pg_createsubscriber` (Convert Physical Standby to Logical Subscriber) [https://www.postgresql.org/docs/17/app-pgcreatesubscriber.html](https://www.postgresql.org/docs/17/app-pgcreatesubscriber.html)

[5] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Monitoring Database Activity (`pg_stat_replication_slots` & Slot WAL Retention) [https://www.postgresql.org/docs/17/monitoring-stats.html](https://www.postgresql.org/docs/17/monitoring-stats.html)

[6] PostgreSQL Wiki. Locale Data Changes (Linux `glibc` 2.28 Collation Update & B-Tree Index Corruption) [https://wiki.postgresql.org/wiki/Locale_data_changes](https://wiki.postgresql.org/wiki/Locale_data_changes)

[7] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: `amcheck` — Tools to Verify Logical Consistency of Relation Structure [https://www.postgresql.org/docs/17/amcheck.html](https://www.postgresql.org/docs/17/amcheck.html)

[8] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Collation Support (`pg_collation`, ICU & Built-in `C.UTF-8` Provider) [https://www.postgresql.org/docs/17/collation.html](https://www.postgresql.org/docs/17/collation.html)

[9] Oracle Corporation. MySQL 8.0 Reference Manual: Upgrading MySQL (Data Dictionary Migration & Downgrade Restrictions) [https://dev.mysql.com/doc/refman/8.0/en/upgrading.html](https://dev.mysql.com/doc/refman/8.0/en/upgrading.html)

[10] Oracle Corporation. MySQL 8.4 Reference Manual: Upgrading and Downgrading MySQL (8.0 to 8.4 LTS Data Dictionary & Replication Rollback) [https://dev.mysql.com/doc/refman/8.4/en/upgrading.html](https://dev.mysql.com/doc/refman/8.4/en/upgrading.html)

[11] Oracle Corporation. MySQL Shell 8.4 User Guide: Upgrade Checker Utility (`util.checkForServerUpgrade`) [https://dev.mysql.com/doc/mysql-shell/8.4/en/mysql-shell-utilities-upgrade.html](https://dev.mysql.com/doc/mysql-shell/8.4/en/mysql-shell-utilities-upgrade.html)

[12] Amazon Web Services. Amazon EBS User Guide: General Purpose SSD Volumes (`gp2` 3 IOPS/GiB, 5.4M Burst Credits & `gp3` Baseline) [https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html)

[13] Amazon Web Services. Amazon EBS User Guide: Amazon EBS Volume Types (`gp2`, `gp3`, `io2` Specifications & Elastic Volumes) [https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html)

[14] Amazon Web Services. Amazon EC2 User Guide: Amazon EBS–Optimized Instances (Baseline vs 30-Minute/24-Hour Burst Performance) [https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html)

[15] Amazon Web Services. Amazon EBS User Guide: Amazon CloudWatch Metrics for Amazon EBS (`BurstBalance`, `VolumeQueueLength`, `VolumeIOPSExceededCheck`) [https://docs.aws.amazon.com/ebs/latest/userguide/using_cloudwatch_ebs.html](https://docs.aws.amazon.com/ebs/latest/userguide/using_cloudwatch_ebs.html)

[16] Amazon Web Services. Amazon RDS User Guide: Using Amazon RDS Blue/Green Deployments for Major Version Upgrades [https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/blue-green-deployments.html](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/blue-green-deployments.html)

[17] Google Cloud. Compute Engine Documentation: Persistent Disk Performance (`pd-balanced`, `pd-ssd` Per-GiB Scaling & VM Limits) [https://cloud.google.com/compute/docs/disks/performance](https://cloud.google.com/compute/docs/disks/performance)

[18] GitLab Documentation. Upgrading PostgreSQL Operating Systems and `glibc` Locale Compatibility [https://docs.gitlab.com/administration/postgresql/upgrading_os/](https://docs.gitlab.com/administration/postgresql/upgrading_os/)

[19] Brent Anderson (Knock Engineering). Zero Downtime Postgres Upgrades (PostgreSQL 11 to 15 via Logical Replication, 2023) [https://knock.app/blog/zero-downtime-postgres-upgrades](https://knock.app/blog/zero-downtime-postgres-upgrades)

[20] Amazon Web Services. Amazon EBS Pricing (`gp2`, `gp3`, `io2` US-East-1 List Rates) [https://aws.amazon.com/ebs/pricing/](https://aws.amazon.com/ebs/pricing/)

[21] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Replication Configuration (`max_slot_wal_keep_size` & Logical Slots) [https://www.postgresql.org/docs/17/runtime-config-replication.html](https://www.postgresql.org/docs/17/runtime-config-replication.html)

[22] Amazon Web Services. Amazon EC2 User Guide: CloudWatch Metrics for Nitro-Based Instances (`EBSByteBalance%`, `EBSIOBalance%`, `InstanceEBSThroughputExceededCheck`) [https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html#ebs-metrics-nitro](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html#ebs-metrics-nitro)

---

上一篇：[DATA-25｜AI 数据基础设施｜大规模分布式并行文件系统：MDS 元数据瓶颈、小文件放大与 AI 训练混合负载](./25-parallel-fs-metadata-sre.md) · [目录](./README.md) · 下一篇：[DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md)
