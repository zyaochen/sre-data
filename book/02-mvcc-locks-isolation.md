# DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀

> **一句话**：默认 `REPEATABLE READ` 既挡不住并发扣款下的丢失更新与跨行写偏序，又会在区间写入中因间隙锁兼容升级触发 `ERROR 1213` 死锁；同时，一条悬停未提交的小时级空闲事务就能钉死全库 MVCC 水位，在 `5000 TPS` 下让 `50 GiB` 热表 `12` 小时堆积 `51.50 GiB` 死元组。
>
> 🎯 **这篇文档解决什么问题**：线上最常见的四类并发与隔离故障——开了默认 `REPEATABLE READ` 仍发生转账超扣双花；无交叉改表但「先 `SELECT ... FOR UPDATE` 再 `INSERT`」频繁报出 `ERROR 1213 (40001)` 死锁；慢查询不多却因锁等待链打满连接池；业务行数未涨而磁盘、`History List Length` 或 `n_dead_tup` 成倍上涨。本篇穿透 ANSI 隔离盲区、InnoDB 与 PostgreSQL 两套 MVCC 物理结构、Next-Key 锁退化矩阵、SSI 反依赖检测与长快照膨胀算术，给出工程选型与止血流程。
>
> 使用方式：第 1 章厘清丢失更新与写偏序边界；第 2 章拆解回滚链与多版本堆、`ReadView` 水位及膨胀公式；第 3 章剖析间隙锁与插入意向锁死锁取证；第 4 章给出 SSI 与 OLTP 四象限并发防护矩阵；第 5 章复盘三起并发与快照故障案例。处理线上告警请直接翻第 6 章执行 12 步排障 Runbook。文中公开数据核对于 2026 年 12 月。

## 导读 · 先给结论

- **默认「可重复读」并非可串行化，且 MySQL 与 PostgreSQL 同名隔离级别在写冲突上行为相反**。`1992` 年 ANSI SQL 仅用脏读、不可重复读、幻读定义隔离级别，漏掉了致命的丢失更新（Lost Update）与写偏序（Write Skew）[[1]](https://dl.acm.org/doi/10.1145/223784.223785)。InnoDB 默认 `REPEATABLE READ` 下，裸 `SELECT` 读历史快照而 `UPDATE` 走当前读直接覆写最新行，并发扣款会静默覆盖 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)；PostgreSQL `REPEATABLE READ` 实为快照隔离（SI），靠「首提交胜出」抛 `SQLSTATE 40001` 拦截丢失更新，但仍会放行写不相交行的写偏序 [[4]](https://www.postgresql.org/docs/17/transaction-iso.html)。
- **InnoDB 原位更新回滚链与 PostgreSQL 追加多版本堆元组代表相反的物理取舍** [[5]](https://www.vldb.org/pvldb/vol10/p781-Wu.pdf)。InnoDB 原地覆写聚簇页并挂入 `DB_ROLL_PTR` Undo 链，不改索引列时零二级索引写入，但百万行大事务回滚需逐行回放 Undo，耗时可能是原修改操作的数倍 [[6]](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html) [[25]](https://dev.mysql.com/doc/refman/8.4/en/optimizing-innodb-transaction-management.html)；PostgreSQL 每次更新追加新 `HeapTuple`（`xmin`/`xmax`），靠 `2 bit` CLOG 实现 `O(1)` 瞬时回滚，但跨页非 HOT 更新需向全表所有二级索引插入新项 [[7]](https://www.postgresql.org/docs/17/storage-page-layout.html) [[8]](https://www.postgresql.org/docs/17/storage-hot.html)。
- **长事务的核心危害是钉死全局最老快照水位，令后台回收空转** [[9]](https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html) [[10]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。在 `5000 TPS`、单行 `256 B` 的 `50 GiB` 表上，一条连接停在 `idle in transaction` 达 `12` 小时（`43200 s`）将锁死 `2.16` 亿条死元组（`51.50 GiB`），表体积翻至 `2.03x`；`15000 TPS` 下同期膨胀达 `154.50 GiB`（总表 `4.09x`）。
- **间隙锁（Gap Lock）互相兼容，恰是高并发「先查后插」死锁的直接诱因**。InnoDB `RR` 用左开右闭 Next-Key 锁防幻读 [[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)；两笔事务对同一空隙 `(10, 20)` 申请的排他 Gap 锁互不排斥，双双通过 `SELECT ... FOR UPDATE` 后并发 `INSERT` 申请插入意向锁互等，便会报出 `ERROR 1213` [[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)。
- **并发防护应按「同键争用度 × 不变量跨度」选型，切勿仅靠裸快照读扣款**。单行高争用选 `READ COMMITTED` + 原子条件 `UPDATE ... WHERE bal >= ?`；跨行低争用选 PostgreSQL / CockroachDB SSI + 客户端 `40001` 重试 [[17]](https://dl.acm.org/doi/10.1145/1620585.1620587) [[18]](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf)；跨行高争用则在汇总父行加 `SELECT ... FOR UPDATE`。

本文把全书四个数据维度落到并发引擎层：持久与事务界定各级隔离的异常边界与锁协议；复制与共识阐明 `READ COMMITTED` 需配对 `binlog_format=ROW`（见 [DATA-10](./10-mysql-pg-replication-ha.md)）及本地锁向分布式事务的延伸（见 [DATA-09](./09-2pc-saga-outbox.md)、[DATA-12](./12-newsql-distributed-sql.md)）；吞吐与放大核算长快照导致的空间与读放大，衔接后台回收停顿（见 [DATA-03](./03-compaction-gc-stall.md)）；分片与恢复厘清大事务回滚与 MDL 锁链对在线 DDL 和切流 RTO 的约束（见 [DATA-11](./11-sharding-online-ddl.md)）。内核态 Futex 锁见 [`SRE-System`](https://zyaochen.github.io/sre-system/)，通用止血组织见 [`SRE-RunBook`](https://zyaochen.github.io/sre-runbook/)。

| 章节 | 回答的线上核心问题 | 关键引擎机制与指标 | 首选诊断入口 |
|---|---|---|---|
| 第 1 章 · ANSI 隔离盲区 | 默认 `REPEATABLE READ` 下，为什么并发扣款依然把余额扣穿？ | `P0–P4` / `A5B`、首提交胜出、`40001` | 依赖图、隔离级别核查 |
| 第 2 章 · MVCC 物理解剖 | 空闲未提交事务如何把 `50 GiB` 热表撑爆并拖慢点查？ | `DB_ROLL_PTR`、`xmin/xmax`、`ReadView`、HOT | `History List Length`、`pg_stat_user_tables` |
| 第 3 章 · 间隙锁与死锁环 | 单条先查后插或 Upsert 为何频繁报出 `ERROR 1213`？ | Record / Gap / Next-Key / 插入意向锁 | `SHOW ENGINE INNODB STATUS`、`data_lock_waits` |
| 第 4 章 · 写偏序与 SSI | 跨行值班与共享授信怎么防越界？OLTP 选 `RC` 还是 `SSI`？ | `rw` 反依赖环、`SIREAD` 锁、CAS 与原子更新 | `pg_locks` (`SIReadLock`)、四象限矩阵 |
| 第 5–6 章 · 案例与 Runbook | 锁等待打满、死锁积压或表膨胀时，前 5 分钟怎么止血？ | `lock_timeout`、`idle_in_transaction`、12 步表 | `pg_blocking_pids`、`innodb_trx` |

## 第 1 章 · ANSI 隔离级别的盲区：为什么默认「可重复读」挡不住丢钱与双花

许多账务越界故障，都源于把「可重复读（`REPEATABLE READ`）」误认为「并发等价于串行」。`1995` 年 Berenson、Bernstein 与 Jim Gray 等人在 SIGMOD 论文中指出：`ANSI SQL-92` 仅用脏读、不可重复读与幻读定义隔离级别，漏掉了高并发读写中常见的丢失更新与写偏序 [[1]](https://dl.acm.org/doi/10.1145/223784.223785)。

### 1.1 从 `SQL-92` 表象到 Adya 读写依赖环

Adya 在 `ICDE 2000` 用直接依赖图（DSG）给出了严密判定 [[2]](https://doi.org/10.1109/ICDE.2000.839388)：已提交事务间仅存在三类边——写—写依赖（$`T_1 \xrightarrow{ww} T_2`$，$`T_2`$ 覆盖 $`T_1`$ 写入版本）、写—读依赖（$`T_1 \xrightarrow{wr} T_2`$，$`T_2`$ 读到 $`T_1`$ 写入版本）与读—写反依赖（$`T_1 \xrightarrow{rw} T_2`$，$`T_1`$ 读旧版本而并发的 $`T_2`$ 随后写入新版本，迫使串行序中 $`T_1`$ 排在 $`T_2`$ 之前）。依赖图无环则可串行化（Adya 的 PL-3；严格可串行化还要求与实时顺序一致，DSG 不刻画这一点）；任何并发错乱本质上都是图中结出了环 [[2]](https://doi.org/10.1109/ICDE.2000.839388) [[20]](https://jepsen.io/consistency)。对照 Berenson（`SIGMOD 1995`）扩展异常谱系，MySQL 8.4 与 PostgreSQL 17 各级别的真实防线如下：

![ANSI 四级隔离漏掉丢失更新与写偏序，快照隔离并非可串行化](assets/02-mvcc-locks-isolation/fig-01.svg)

- **脏写（`P0`）与脏读（`P1`）**：现代引擎在所有级别均用排他写锁封死脏写，`READ COMMITTED` 及以上全部免疫脏读 [[1]](https://dl.acm.org/doi/10.1145/223784.223785)。
- **不可重复读（`P2`）与幻读（`P3`）**：`READ COMMITTED` 按语句重建快照，重查可见新提交修改（`P2`）或范围新插入行（`P3`）。事务级快照读天然免疫两者；但 InnoDB 混入 `UPDATE` 或 `SELECT ... FOR UPDATE`（当前读）时，必须靠 Next-Key 间隙锁堵幻读 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) [[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)。
- **丢失更新（Lost Update，`P4`）**：$`T_1`$ 与 $`T_2`$ 同读初始值后各自计算并写回同一行，构成双向 `rw` 加 `ww` 覆盖，MySQL 与 PostgreSQL 在此分道扬镳。
- **写偏序（Write Skew，`A5B`）**：双方读取重叠集合后修改不相交的行。因无写—写冲突，InnoDB `RR` 与 PostgreSQL 快照 `RR` 均放行；要拦截，需 SSI 追踪 `rw` 反依赖，或用 `SELECT ... FOR UPDATE` / 基于锁的 `SERIALIZABLE` 把读集也锁住（见第 4 章） [[17]](https://dl.acm.org/doi/10.1145/1620585.1620587) [[18]](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf)。

### 1.2 MySQL `InnoDB RR` 与 PostgreSQL `Snapshot RR` 的同名异构陷阱

假设 `wallet(id, balance)` 初始行 `(101, 100)`，会话 A 扣 `80`、会话 B 扣 `60`，余额禁小于 `0`，均在默认 `REPEATABLE READ` 下执行无锁先读后写：

```sql
-- [t1] 会话 A 快照读得 100 >= 80，应用层算出新值 20
BEGIN; SELECT balance FROM wallet WHERE id = 101;
-- [t2] 会话 B 快照读得 100 >= 60，应用层算出新值 40
BEGIN; SELECT balance FROM wallet WHERE id = 101;
-- [t3] 会话 A 率先写回 20 并提交
UPDATE wallet SET balance = 20 WHERE id = 101; COMMIT;
-- [t4] 会话 B 写回自己算出的 40
UPDATE wallet SET balance = 40 WHERE id = 101; COMMIT;
```

在 `[t4]` 步两款引擎裁决截然相反：
- **MySQL 8.4 InnoDB `RR` 静默覆盖丢钱**：`UPDATE` 走当前读，无视 `[t2]` 的旧 `ReadView`，直接在聚簇页锁住会话 A 刚提交的 `balance = 20` 并原地覆写为 `40` 返回成功 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) [[13]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)。两笔共 `140` 元出款成功，余额却剩 `40` 元。
- **PostgreSQL 17 `RR` 首提交胜出报 `40001`**：执行器检测到目标行 `t_xmax` 在本事务快照之后已被会话 A 提交修改，当即中止会话 B 并抛出 `ERROR: could not serialize access due to concurrent update (SQLSTATE 40001)` [[4]](https://www.postgresql.org/docs/17/transaction-iso.html)，重试重读见 `20 < 60` 安全拒付。

结论极明确：InnoDB `REPEATABLE READ` 从未对「裸快照读 + 当前写」做冲突检测，不加锁、不带版本号也不写条件 `UPDATE` 的先读后写必酿成丢失更新。

## 第 2 章 · MVCC 双流派物理解剖：InnoDB 回滚链、PostgreSQL 多版本堆与长快照膨胀算术

为实现「读不阻塞写、写不阻塞读」，主流引擎均采用多版本并发控制（MVCC），但如 [DATA-01](./01-btree-lsm-wal.md) 所述，聚簇 B+Tree 与无序堆表的布局差异决定了迥异的运维软肋。

### 2.1 `Delta Storage` 与 `Append-only` 物理取舍

Wu 与 Pavlo 等（`VLDB 2017`）按版本存储方式区分 MVCC：InnoDB 属于增量回滚存储（Delta Storage），PostgreSQL 属于追加式存储（Append-only）；Time-Travel 存储是另一类，代表是 SAP HANA [[5]](https://www.vldb.org/pvldb/vol10/p781-Wu.pdf)：

![InnoDB 原位更新回滚链与 PostgreSQL 追加多版本堆元组取舍迥异](assets/02-mvcc-locks-isolation/fig-02.svg)

1. **InnoDB 原位覆写 + Undo 链**：聚簇索引每行附带隐藏列 `6 B` `DB_TRX_ID`、`7 B` `DB_ROLL_PTR`（及无主键时的 `6 B` `DB_ROW_ID`）[[6]](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html)。`UPDATE` 非索引列时，旧值写 Undo Log，聚簇页原地覆写并把 `DB_ROLL_PTR` 挂向旧版，零二级索引写入。软肋有二：一是百万行大事务回滚须逐行用 Undo 还原聚簇页，耗时可能是原修改操作的数倍 [[25]](https://dev.mysql.com/doc/refman/8.4/en/optimizing-innodb-transaction-management.html)；二是热点行深版本快照点查须沿 `DB_ROLL_PTR` 做 `O(k)` 逐跳重构。
2. **PostgreSQL 追加新版本堆元组**：表本体为 `8 KiB` 无序堆页，所有索引均指向 `6 B` 物理槽位 `ctid = (block, offset)`；元组头 `HeapTupleHeaderData`（对齐后 `24 B`）含 `4 B` `t_xmin`、`4 B` `t_xmax`、`t_ctid` 版本链指针与 `t_infomask` 提示位 [[7]](https://www.postgresql.org/docs/17/storage-page-layout.html)。`UPDATE` 标旧版 `xmax` 并追加完整新 `HeapTuple`；百万行大事务回滚仅需在提交日志 CLOG（`pg_xact`，每事务 `2 bit`）标中止，`O(1)` 瞬时完成。但一旦跨页更新或改了索引列，全表所有二级索引都得插新条目。唯有未改索引列且同页留有空余时才触发 HOT（Heap-Only Tuple） 页内链式跳转 [[8]](https://www.postgresql.org/docs/17/storage-hot.html)——故高频更新表推荐设 `fillfactor = 80` 保住高 HOT 率。

### 2.2 `ReadView` 四道水位裁决与 `RC` / `RR` 源码边界

在 MySQL 8.4 `storage/innobase/include/read0types.h` 中，快照读生成的 `ReadView` 记录四个核心水位（PostgreSQL `SnapshotData` 的 `xmin`/`xmax`/`xip` 语义同构 [[4]](https://www.postgresql.org/docs/17/transaction-iso.html) [[6]](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html)）：创建者自身 `creator_id`、活跃事务最小 ID 低水位 `up_limit_id`、下一个待分配 ID 高水位 `low_limit_id`，以及半开区间 `[up_limit_id, low_limit_id)` 内未提交事务有序数组 `m_ids`。读取聚簇行 `DB_TRX_ID`（记为 `trx_id`）时按四步纳秒级裁决：

![ReadView 用四道水位比较在纳秒内裁定历史版本可见性](assets/02-mvcc-locks-isolation/fig-03.svg)

1. `trx_id == creator_id` 或 `trx_id < up_limit_id`：自身修改或快照前早已提交，直接可见；
2. `trx_id >= low_limit_id`：快照之后才开启的未来事务，不可见；
3. 落在 `[up_limit_id, low_limit_id)` 内：二分查找有序数组 `m_ids`，命中说明拍快照时尚未提交，不可见；未命中则可见；
4. 若判不可见，顺 `DB_ROLL_PTR` 从 Undo 重构上一版循环重判，最坏 `O(k)` 回溯。

`READ COMMITTED` 与 `REPEATABLE READ` 在快照读上的唯一区别正是 `ReadView` 创建频次：`RC` 在每条语句执行时重建新 `ReadView`；`RR` 在首条快照读时拍下唯一 `ReadView` 复用至事务结束 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) [[6]](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html)。

### 2.3 长事务钉死回收水线的膨胀算术（`mvcc_bloat`）

InnoDB Purge 与 PostgreSQL `VACUUM` 不会清理任何晚于全局最老活跃快照（最老 `ReadView` 或 `OldestXmin`）的历史版本 [[9]](https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html) [[10]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。只要一条连接因代码在事务内调慢 RPC 或漏归还而悬停在 `idle in transaction` [[11]](https://www.postgresql.org/docs/17/runtime-config-client.html) [[23]](https://aws.amazon.com/blogs/database/understanding-autovacuum-in-amazon-rds-for-postgresql-environments/)：InnoDB 的 `History List Length`（HLL）会升破 `100,000` 乃至超过 `100` 万（`1,000,000`）；PostgreSQL 的 `VACUUM` 空转并打印 `dead row versions cannot be removed yet`，`n_dead_tup` 大幅上涨且 XID 年龄逼近约 `21` 亿（$`2^{31}`$，距回卷点不足 `300` 万时拒绝分配新 XID）停写保护红线 [[10]](https://www.postgresql.org/docs/17/routine-vacuuming.html) [[23]](https://aws.amazon.com/blogs/database/understanding-autovacuum-in-amazon-rds-for-postgresql-environments/)（详见 [DATA-03](./03-compaction-gc-stall.md)）。

设持续更新吞吐为 $`\lambda_w`$（`TPS`），孤儿快照悬停时长为 $`T_{\text{hold}}`$（`s`），单版本物理均值为 $`S_{\text{tuple}}`$（`B`），原表活数据为 $`V_{\text{live}}`$（`GiB`），则锁死死元组数 $`N_{\text{dead}}`$、未回收膨胀量 $`V_{\text{bloat}}`$（`GiB`）与表总规模比 $`R_{\text{size}}`$ 为：

$$
N_{\text{dead}} = \lambda_w \cdot T_{\text{hold}}, \qquad V_{\text{bloat}} = \frac{N_{\text{dead}} \cdot S_{\text{tuple}}}{1024^3}, \qquad R_{\text{size}} = \frac{V_{\text{live}} + V_{\text{bloat}}}{V_{\text{live}}}
$$

取示意参数 $`S_{\text{tuple}} = 256\text{ B}`$、$`V_{\text{live}} = 50\text{ GiB}`$，用 `tools/arith.py mvcc_bloat` 复算 `5000 TPS` 与 `15000 TPS` 下悬停 `0.5h` 至 `12h` 的膨胀曲线：

```bash
$ python3 tools/arith.py mvcc_bloat 5000 1800 256 50
dead tuples 9,000,000, bloat 2.15 GiB, table size 1.04x live
$ python3 tools/arith.py mvcc_bloat 5000 43200 256 50
dead tuples 216,000,000, bloat 51.50 GiB, table size 2.03x live
$ python3 tools/arith.py mvcc_bloat 15000 43200 256 50
dead tuples 648,000,000, bloat 154.50 GiB, table size 4.09x live
```

![5000 TPS 下长事务挂起 12 小时让 50 GiB 表死元组破 51 GiB](assets/02-mvcc-locks-isolation/fig-04.svg)

| 长快照悬停时长 | `5000 TPS` 死元组与膨胀量 | `15000 TPS` 死元组与膨胀量 |
|---|---|---|
| `0.5h (1800s)` | `9,000,000` 行 · `2.15 GiB`（`1.04x`） | `27,000,000` 行 · `6.44 GiB`（`1.13x`） |
| `1h (3600s)` | `18,000,000` 行 · `4.29 GiB`（`1.09x`） | `54,000,000` 行 · `12.87 GiB`（`1.26x`） |
| `2h (7200s)` | `36,000,000` 行 · `8.58 GiB`（`1.17x`） | `108,000,000` 行 · `25.75 GiB`（`1.51x`） |
| `6h (21600s)` | `108,000,000` 行 · `25.75 GiB`（`1.51x`） | `324,000,000` 行 · `77.25 GiB`（`2.54x`） |
| `12h (43200s)` | `216,000,000` 行 · `51.50 GiB`（表总计 `2.03x`） | `648,000,000` 行 · `154.50 GiB`（表总计 `4.09x`） |

当 `50 GiB` 表在 `15000 TPS` 下悬停 `12h` 膨胀出 `154.50 GiB` 死元组（总计 `204.50 GiB`，`4.09x`）时，`64 GiB` 内存缓冲池被死页挤爆，随机读 IOPS 瞬间打穿；且普通 `VACUUM` 一般不会把空间还给 OS，只在表尾整页变空时截断（要缩文件须跑 `VACUUM FULL` 或在线重整工具 `pg_repack`）[[10]](https://www.postgresql.org/docs/17/routine-vacuuming.html)。建议为 OLTP 生产库设置 `idle_in_transaction_session_timeout = '60s'`（默认 `0` 即不启用） [[11]](https://www.postgresql.org/docs/17/runtime-config-client.html)。

## 第 3 章 · 行锁、间隙锁与死锁环：InnoDB Next-Key 锁退化规则与 1213 现场取证

一旦进入 `UPDATE`、`DELETE`、`INSERT` 或 `SELECT ... FOR UPDATE` 的当前读路径，并发控制便移交给悲观锁管理器。线上 MySQL 只查改单表业务主键却成片抛出 `ERROR 1213 (40001)` 死锁 [[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)，根源正是 `REPEATABLE READ` 下间隙锁（Gap Lock）兼容与插入意向锁（Insert Intention Lock）互斥的升级冲突。

### 3.1 四层锁粒度矩阵与唯一索引退化边界

InnoDB 行锁锁定的始终是 B+Tree 索引记录及记录间的开区间空隙（无索引全表扫会锁死整表所有记录与空隙）[[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)。假设索引已有键值 `10`、`20`、`30`，四层锁矩阵如下：

![InnoDB RR 把索引轴切成左开右闭 Next-Key 锁区间拦截幻影插入](assets/02-mvcc-locks-isolation/fig-05.svg)

1. **表级意向锁（`IS` / `IX`）**：加行锁前先打表级意向标记，`IS`/`IX` 彼此兼容，仅用于让全表锁请求（如 `LOCK TABLES ... WRITE`）以 `O(1)` 判别表内是否有活跃行锁；在线 DDL 等待的元数据锁（MDL）是另一套机制（见 [DATA-11](./11-sharding-online-ddl.md)）。
2. **Next-Key 锁（默认左开右闭）**：将索引轴切为 `(-∞, 10]`、`(10, 20]`、`(20, 30]` 及由页内最大伪记录 `supremum` 封顶的 `(30, +∞)` [[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)，兼锁记录与前序空隙防幻读。
3. **唯一索引等值退化规则** [[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html) [[13]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)：唯一索引等值命中已存在键 `id=20` 时，精准退化为单点 Record Lock `[20]`；等值未命中不存在键 `id=15` 时，退化为两侧邻键开区间 Gap Lock `(10, 20)`；而非唯一二级索引查 `age=20` 无法退化，既锁 `(10, 20]` 与聚簇行，又向右追加 Gap Lock `(20, 30)`。
4. **插入意向锁（`Insert Intention`）**：`INSERT` 落盘前申请的特殊间隙锁。不同新键（如 `15` 与 `16`）的插入意向锁互不阻塞，但插入意向锁会被任何已持有的 `Gap S` / `Gap X` 锁阻塞。

### 3.2 间隙锁兼容陷阱：为什么「先查后插」会触发 `ERROR 1213`

普通排他记录锁互斥，后者只能在门外排队而不会成环；偏偏 Gap Lock 仅用于拦截插入，不同事务对同一区间 `(10, 20)` 申请的 `Gap X` 锁完全兼容 [[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)。当表中已有主键 `10` 与 `20`，`T1`（写 `id = 15`）与 `T2`（写 `id = 16`）并发执行「先 `SELECT ... FOR UPDATE` 判重再 `INSERT`」时：

![两笔事务对不存在键先查后插，因间隙锁兼容而升级成死锁](assets/02-mvcc-locks-isolation/fig-06.svg)

阶段一，`T1` 查 `id=15 FOR UPDATE` 未命中，获 `(10, 20)` `Gap X` 锁；`T2` 查 `id=16 FOR UPDATE` 未命中，因 Gap 锁兼容同样获授 `(10, 20)` `Gap X` 锁。阶段二，`T1` 执行 `INSERT id=15` 申请插入意向锁被 `T2` 的 Gap 锁阻塞；`T2` 执行 `INSERT id=16` 申请插入意向锁反过来等 `T1`。等待图随即检出闭环 `T1↔T2`，回滚 `T2` 抛出 `ERROR 1213` 并放行 `T1` [[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)。

### 3.3 现场锁证据链：`INNODB STATUS`、`data_lock_waits` 与 `pg_blocking_pids`

在 MySQL 8.4 执行 `SHOW ENGINE INNODB STATUS\G`（生产开启 `innodb_print_all_deadlocks = ON`）[[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)，上述死锁的关键指纹如下：

```text
*** (1) HOLDS THE LOCK(S):
RECORD LOCKS space id 58 page no 4 n bits 72 index PRIMARY of table `prod`.`orders`
trx id 482910 lock_mode X locks gap before rec
*** (1) WAITING FOR THIS LOCK TO BE GRANTED:
trx id 482910 lock_mode X locks gap before rec insert intention waiting
*** (2) HOLDS THE LOCK(S): ... trx id 482911 lock_mode X locks gap before rec
*** (2) WAITING FOR THIS LOCK TO BE GRANTED: ... lock_mode X locks gap before rec insert intention waiting
*** WE ROLL BACK TRANSACTION (2)
```

认准四组锁模式后缀：`lock_mode X`（无后缀为 Next-Key 锁）、`locks rec but not gap`（单点 Record Lock）、`locks gap before rec`（纯 Gap Lock）与 `insert intention waiting`（插入意向锁等待）。未死锁但连接池被阻塞时，查 `performance_schema.data_lock_waits` 揪出源头线程 [[15]](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-lock-tables.html)：

```sql
SELECT r.trx_id AS wait_trx, b.trx_id AS block_trx, b.trx_mysql_thread_id AS block_thd,
       b.trx_query AS block_sql, dl.LOCK_MODE, dl.INDEX_NAME, dl.LOCK_DATA
FROM performance_schema.data_lock_waits w
JOIN information_schema.innodb_trx b ON b.trx_id = w.BLOCKING_ENGINE_TRANSACTION_ID
JOIN information_schema.innodb_trx r ON r.trx_id = w.REQUESTING_ENGINE_TRANSACTION_ID
JOIN performance_schema.data_locks dl ON dl.ENGINE_LOCK_ID = w.BLOCKING_ENGINE_LOCK_ID;
```

PostgreSQL 17 在 `RC`/`RR` 下无间隙锁（多行反序加锁时，等锁超过 `deadlock_timeout`（默认 `1s`）才触发死锁检测，检出后报 `40P01`），排障直接用 `pg_blocking_pids(pid)` 穿透多层等待链筛出根源头 PID [[16]](https://www.postgresql.org/docs/17/functions-info.html)：

```sql
SELECT a.pid AS blocked_pid, now() - a.query_start AS wait_s, left(a.query, 60) AS blocked_sql,
       b.pid AS root_pid, b.state, now() - b.xact_start AS xact_age, left(b.query, 60) AS root_sql
FROM pg_stat_activity a, LATERAL unnest(pg_blocking_pids(a.pid)) AS bp(pid)
JOIN pg_stat_activity b ON b.pid = bp.pid
WHERE cardinality(pg_blocking_pids(b.pid)) = 0;
```

## 第 4 章 · 写偏序、可串行化快照隔离（SSI）与高并发 OLTP 防护选型

即便规避了单行丢失更新，只要业务约束横跨多行或多表，普通快照隔离依然会被写偏序（Write Skew，`A5B`）击穿。

### 4.1 双人退班写偏序与 `SSI` 双向反依赖拦截

以值班表 `on_call >= 1`（至少 `1` 人在岗）为例 [[4]](https://www.postgresql.org/docs/17/transaction-iso.html) [[17]](https://dl.acm.org/doi/10.1145/1620585.1620587)：初始 `2` 人同时在岗（`Alice=true, Bob=true`），`T1` 与 `T2` 并发退班：

![快照隔离下两笔事务读交集写不相交行，触发双人退班写偏序](assets/02-mvcc-locks-isolation/fig-07.svg)

在普通 `RR / SI` 下，`T1` 与 `T2` 快照读均见 `count = 2 >= 2`，随后 `T1` 改 `Alice`（`SET on_call = false`）、`T2` 改 `Bob`（`SET on_call = false`）。因写集不相交（$`W(T_1) \cap W(T_2) = \emptyset`$），无任何行锁冲突，双双提交导致 `0` 人在岗越界。

Cahill 等人（`TODS 2009`）证明：快照隔离之上的任何不可串行化环，必含至少两条连续的 `rw` 反依赖边 $`T_{\text{in}} \xrightarrow{rw} T_{\text{pivot}} \xrightarrow{rw} T_{\text{out}}`$（此处即 $`T_1 \xrightarrow{rw} T_2 \xrightarrow{rw} T_1`$）[[17]](https://dl.acm.org/doi/10.1145/1620585.1620587)。PostgreSQL `9.1+` SSI（`VLDB 2012`）在共享内存中用非阻塞的 `SIREAD` 谓词锁（`pg_locks` 中 `SIReadLock`，提交后保留至并发事务结束）追踪读写交集，检出两条相邻 `rw` 反依赖构成的「危险结构」时（不等完整成环）中止其中一个事务，报 `SQLSTATE 40001` [[18]](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf)；CockroachDB 默认 `SERIALIZABLE` 则靠 Timestamp Cache 推高写时间戳防反依赖成环 [[19]](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer)（见 [DATA-07](./07-clock-lease-fencing.md)、[DATA-12](./12-newsql-distributed-sql.md)）。*注：MySQL `SERIALIZABLE` 未实现 SSI，而是在关闭 `autocommit` 时把普通 `SELECT` 全改成加共享锁 `FOR SHARE`（开启 `autocommit` 时单条 `SELECT` 自成事务，按一致性读执行），读写互堵，OLTP 慎开 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)。*

### 4.2 OLTP 四象限并发防护选型矩阵

按「同键并发争用度 × 不变量跨度」四象限匹配原语：

![按行竞争强度与不变量跨行范围选定 OLTP 并发防护原语](assets/02-mvcc-locks-isolation/fig-08.svg)

1. **单行约束 × 高争用热点（账户扣款、库存扣减）→ `RC` + 单条原子条件 `UPDATE`**：执行 `UPDATE account SET bal = bal - ? WHERE id = ? AND bal >= ?` 并校验 `affected_rows == 1`，持锁缩至微秒级；`RC` 须配 `binlog_format=ROW`，且只在外键检查与唯一键查重时保留间隙锁 [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) [[13]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)。
2. **单行约束 × 低争用（工单流转、配置编辑）→ `RC` + 乐观版本号 CAS**：`UPDATE tickets SET val=?, ver=ver+1 WHERE id=? AND ver=?`，零读锁开销，校验 `affected_rows == 1`。
3. **跨行多表 × 低至中争用（排班、API 幂等键、多账户授信）→ `PG/CRDB SSI` + `40001` 重试**：开启 `ISOLATION LEVEL SERIALIZABLE`，客户端捕获 `SQLSTATE 40001` 带随机退避重跑整个事务闭包 [[4]](https://www.postgresql.org/docs/17/transaction-iso.html) [[21]](https://brandur.org/idempotency-keys)。
4. **跨行多表 × 高争用（或 MySQL 环境）→ 物化父行悲观锁 + `RC` 隔离**：在额度汇总父行执行 `SELECT ... FOR UPDATE`，将跨行写偏序收敛为单点行锁串行化；多行加锁一律按主键升序排列防死锁。

## 第 5 章 · 三起并发与快照故障复盘

### 5.1 【公开事故】案例一：Poloniex 并发提现竞态超提（2014）与 `SERIALIZABLE + 40001` 幂等键防线

`2014-03-04` Poloniex 交易所被攻击者利用提现代码的并发竞态盗走约 `12.3%` 的平台 BTC [[24]](https://bitcointalk.org/index.php?topic=499580.0)：提现流程依次「校验余额 → 扣减余额 → 写入提现记录」，几乎同一瞬间提交的多笔提现被同时处理，余额被扣成负数，提现记录却全部有效写入并被提现守护进程发出；审计只核对存取流水是否平衡，没有专门检查负余额。运营方公告的整改是把提现与下单改成全局串行队列，并把关键数据库操作改造成事务。对照之下，Brandur Leach 在博文《Implementing Stripe-like Idempotency Keys in Postgres》给出的参考实现把幂等键的每个原子阶段包在 PostgreSQL `SERIALIZABLE` 事务里，遇到序列化失败返回 `409 Conflict`，并建议实际应用直接重试 [[21]](https://brandur.org/idempotency-keys)。

### 5.2 【示意】案例二：高并发先查后插触发 InnoDB `ERROR 1213` 密集死锁耗尽连接池

按 MySQL 官方文档描述的间隙锁机制 [[12]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html) [[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)：业务在非自增唯一键上执行「先 `SELECT ... FOR UPDATE` 再 `INSERT`」或高频 `INSERT ... ON DUPLICATE KEY UPDATE`，流量上升时数百线程同持 `(max_id, +∞)` 或邻键 `Gap X` 锁后并发申请 `Insert Intention` 结成多边形死锁环 [[13]](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)，死锁检测图遍历把 `mysqld` CPU 推至 `100%`，数秒内拖垮上游连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。治理三步：OLTP 切 `READ COMMITTED` + `binlog_format=ROW`、改直接 `INSERT` 捕 `1062` 冲突、极端单行热点短超时配 `innodb_deadlock_detect = OFF`。

### 5.3 【公开事故】案例三：Sentry PostgreSQL XID 回卷停写（2015）

`2015` 年 7 月 Sentry 公开复盘《Transaction ID Wraparound in Postgres》[[22]](https://blog.sentry.io/transaction-id-wraparound-in-postgres/)：Sentry 写入密集、关系表极大，此前 `autovacuum_freeze_max_age` 设得过高、只用默认 `3` 个 autovacuum worker 且清理延迟过大，最终触发 PostgreSQL 拒绝新写入的防回卷保护 [[10]](https://www.postgresql.org/docs/17/routine-vacuuming.html)，服务只读。团队让在跑的 autovacuum 跑完，仍有一张记录事件映射的超大表没清完、数据库依旧不接受写入；近 `3` 小时后决定截断这张表，`5` 分钟后恢复。AWS RDS PostgreSQL 博文 [[23]](https://aws.amazon.com/blogs/database/understanding-autovacuum-in-amazon-rds-for-postgresql-environments/) 补充了另一类会让 autovacuum 跳过死元组的诱因：长事务与 `idle in transaction` 会话持有旧快照，应纳入监控。

汇总线上四路并发与膨胀症状，值班前 `5` 分钟排障决策树如下：

![锁等待冲顶、ERROR 1213 死锁、账务越界与表膨胀四路排障树](assets/02-mvcc-locks-isolation/fig-09.svg)

## 第 6 章 · Runbook：锁阻塞、死锁积压、隔离越界与长事务膨胀 12 步排障清单

- [ ] **1. 5 秒揪出锁阻塞树根源会话（Root Blocker）**：PostgreSQL 跑第 3.3 节 `pg_blocking_pids` 根源查询 [[16]](https://www.postgresql.org/docs/17/functions-info.html)；MySQL 查 `performance_schema.data_lock_waits` 与 `metadata_locks` [[15]](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-lock-tables.html)。判据：阻塞 `> 3 s` 或排队会话 `> 10` 时，核查根源会话幂等性后执行 `pg_terminate_backend(<root_pid>)` 或 `KILL <block_thd>` 解开阻塞树。
- [ ] **2. 收窄锁等待硬超时防连接池耗尽**：核查 PostgreSQL `SHOW lock_timeout;` 与 MySQL `@@innodb_lock_wait_timeout` [[11]](https://www.postgresql.org/docs/17/runtime-config-client.html)。判据：OLTP 应设 `lock_timeout = 3s`（MySQL `3–5 s`），避免默认无限死等或 `50 s` 长等待拖死连接池。
- [ ] **3. 开启死锁落盘并识别锁模式指纹**：开启 `innodb_print_all_deadlocks = ON` 与 PG `log_lock_waits = on`。判据：报 `ERROR 1213` / `40P01` 时读 `SHOW ENGINE INNODB STATUS` 死锁节，区分 `locks gap before rec` + `insert intention waiting`（间隙锁升级）与 `locks rec but not gap`（交叉乱序加锁）[[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)。
- [ ] **4. 治理间隙锁死锁：OLTP 降 `READ COMMITTED` + 核验 `ROW` 复制**：执行 `SELECT @@transaction_isolation, @@binlog_format;` [[3]](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)。判据：确认 `binlog_format=ROW` 后将 OLTP 切为 `READ COMMITTED`，废弃「先 `SELECT FOR UPDATE` 再 `INSERT`」，改直接 `INSERT` 捕 `1062` 唯一冲突。
- [ ] **5. 统一批量更新加锁顺序与热点死锁检测止血**：审计多行更新 SQL。判据：客户端对目标主键集合按升序去重排序后再加锁；单行秒杀热点下若死锁检测占 `mysqld` CPU `> 20%`，压低锁超时至 `1–2 s` 并设 `innodb_deadlock_detect = OFF` [[14]](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)。
- [ ] **6. 清查裸快照「先读后写」，根除丢失更新（`P4`）**：审计扣款、配额与库存代码。判据：不要在不加锁 `SELECT` 后直接 `UPDATE SET bal = <常量>`；统一改为原子条件 `UPDATE ... SET bal = bal - ? WHERE id = ? AND bal >= ?`（验 `affected_rows == 1`）或版本号 CAS `WHERE id = ? AND ver = ?`。
- [ ] **7. 封堵跨行写偏序（`A5B`）并配齐 `40001` 重试**：审计排班、幂等键与共享授信约束。判据：启用 PG/CRDB `SERIALIZABLE`（SSI）或锁汇总父行锚点，客户端捕获 `SQLSTATE 40001` 做 `5–50 ms` 随机退避整事务重试 [[18]](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf) [[21]](https://brandur.org/idempotency-keys)。
- [ ] **8. 巡检清理悬停长事务与孤儿连接**：查 PG `pg_stat_activity`（按 `xact_start` 升序）与 MySQL `information_schema.innodb_trx`。判据：清理超 `60 s` 的 `idle in transaction` 会话；MySQL 强杀前先查 `trx_rows_modified`，若已改百万行需防范同步 Undo 回滚 I/O 冲高。
- [ ] **9. 固化空闲事务自动断连护栏**：核查 PG `idle_in_transaction_session_timeout`（超时断连时日志报 `terminating connection due to idle-in-transaction timeout`）[[11]](https://www.postgresql.org/docs/17/runtime-config-client.html)。判据：设为 `60s`，且不要在 `BEGIN ... COMMIT` 内发起外部 RPC/HTTP 调用。
- [ ] **10. 盯紧 InnoDB `History List Length`（HLL）水位**：采集 `trx_rseg_history_len` [[9]](https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html)。判据：稳态应保持 `HLL < 10万`（`100,000`，理想 `< 10,000`），破 `100` 万（`1,000,000`）立即清长 `ReadView` 并调优 `innodb_purge_threads`（`4–8`）。
- [ ] **11. 清理钉死 `OldestXmin` 的废弃复制槽与悬挂 `2PC`**：查 `pg_replication_slots` 与 `pg_prepared_xacts` [[10]](https://www.postgresql.org/docs/17/routine-vacuuming.html) [[23]](https://aws.amazon.com/blogs/database/understanding-autovacuum-in-amazon-rds-for-postgresql-environments/)。判据：对 `active = false` 且 `xmin` 非空的僵尸槽执行 `pg_drop_replication_slot()`（并配 `max_slot_wal_keep_size`），对超 `5 min` 孤儿预备事务执行 `ROLLBACK PREPARED`。
- [ ] **12. 治理死元组 `n_dead_tup` 与 `fillfactor=80` 保 HOT 更新**：查 `pg_stat_user_tables` 死元组占比与 `n_tup_hot_upd / n_tup_upd` [[8]](https://www.postgresql.org/docs/17/storage-hot.html)。判据：大表死元组率 `> 20%` 时将 `autovacuum_vacuum_scale_factor` 调至 `0.01–0.02`；非索引列高频更新表若 HOT 率 `< 80%`，设 `fillfactor=80` 并用 `pg_repack` 在线重整物理页。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：回溯数据页槽位布局与 WAL 刷盘持久性契约。
- 📎 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：拆解 Purge 抖动、Autovacuum I/O 限流与 `20` 亿 XID 回卷急救流程。
- 📎 [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：核算锁等待如何秒级耗尽连接池，以及死元组导致统计信息失真跳变的治理。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：单机事务边界之外，如何靠 Outbox、Saga 与实时对账守住跨库一致性。
- 📎 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)：剖析未提交长查询如何通过 MDL 锁阻塞 `ALTER TABLE` 并堵死全表读写。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：单机 MVCC 与 SSI 向跨节点 Percolator 2PC 与混合逻辑时钟的演进。
- 📎 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：`mvcc_bloat` 膨胀公式与全书 20 个定量复算脚本汇总。

## 参考文献

[1] Hal Berenson, Phil Bernstein, Jim Gray, Jim Melton, Elizabeth O'Neil & Patrick O'Neil. A Critique of ANSI SQL Isolation Levels. Proceedings of ACM SIGMOD '95 (1995) [https://dl.acm.org/doi/10.1145/223784.223785](https://dl.acm.org/doi/10.1145/223784.223785)

[2] Atul Adya, Barbara Liskov & Patrick O'Neil. Generalized Isolation Level Definitions. Proceedings of IEEE ICDE 2000 (2000) [https://doi.org/10.1109/ICDE.2000.839388](https://doi.org/10.1109/ICDE.2000.839388)

[3] Oracle Corporation. MySQL 8.4 Reference Manual: Section 17.7.2.1 Transaction Isolation Levels (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)

[4] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Section 13.2 Transaction Isolation (2024) [https://www.postgresql.org/docs/17/transaction-iso.html](https://www.postgresql.org/docs/17/transaction-iso.html)

[5] Yingjun Wu, Joy Arulraj, Jiexi Lin, Ran Xian & Andrew Pavlo. An Empirical Evaluation of In-Memory Multi-Version Concurrency Control. Proceedings of the VLDB Endowment, Vol. 10, No. 7 (2017) [https://www.vldb.org/pvldb/vol10/p781-Wu.pdf](https://www.vldb.org/pvldb/vol10/p781-Wu.pdf)

[6] Oracle Corporation. MySQL 8.4 Reference Manual: Section 17.3 InnoDB Multi-Versioning (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html)

[7] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Database Page Layout (2024) [https://www.postgresql.org/docs/17/storage-page-layout.html](https://www.postgresql.org/docs/17/storage-page-layout.html)

[8] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Heap-Only Tuples (HOT) (2024) [https://www.postgresql.org/docs/17/storage-hot.html](https://www.postgresql.org/docs/17/storage-hot.html)

[9] Oracle Corporation. MySQL 8.4 Reference Manual: Section 17.8.9 Purge Configuration (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html)

[10] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Preventing Transaction ID Wraparound Failures & Routine Vacuuming (2024) [https://www.postgresql.org/docs/17/routine-vacuuming.html](https://www.postgresql.org/docs/17/routine-vacuuming.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Client Connection Defaults (2024) [https://www.postgresql.org/docs/17/runtime-config-client.html](https://www.postgresql.org/docs/17/runtime-config-client.html)

[12] Oracle Corporation. MySQL 8.4 Reference Manual: Section 17.7.1 InnoDB Locking (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)

[13] Oracle Corporation. MySQL 8.4 Reference Manual: Section 17.7.3 Locks Set by Different SQL Statements in InnoDB (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)

[14] Oracle Corporation. MySQL 8.4 Reference Manual: Section 17.7.5 Deadlocks in InnoDB (2024) [https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)

[15] Oracle Corporation. MySQL 8.4 Reference Manual: Section 29.12.12 Performance Schema Lock Tables (2024) [https://dev.mysql.com/doc/refman/8.4/en/performance-schema-lock-tables.html](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-lock-tables.html)

[16] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: System Information Functions and Operators (2024) [https://www.postgresql.org/docs/17/functions-info.html](https://www.postgresql.org/docs/17/functions-info.html)

[17] Michael J. Cahill, Uwe Röhm & Alan D. Fekete. Serializable Isolation for Snapshot Databases. ACM Transactions on Database Systems (TODS), Vol. 34, No. 4 (2009) [https://dl.acm.org/doi/10.1145/1620585.1620587](https://dl.acm.org/doi/10.1145/1620585.1620587)

[18] Dan R. K. Ports & Kevin Grittner. Serializable Snapshot Isolation in PostgreSQL. Proceedings of the VLDB Endowment, Vol. 5, No. 12 (2012) [https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf)

[19] Cockroach Labs. CockroachDB Architecture: Transaction Layer (2024) [https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer)

[20] Kyle Kingsbury. Jepsen: Consistency Models (2020) [https://jepsen.io/consistency](https://jepsen.io/consistency)

[21] Brandur Leach. Implementing Stripe-like Idempotency Keys in Postgres (brandur.org, 2017) [https://brandur.org/idempotency-keys](https://brandur.org/idempotency-keys)

[22] David Cramer. Transaction ID Wraparound in Postgres (Sentry Engineering Blog, 2015) [https://blog.sentry.io/transaction-id-wraparound-in-postgres/](https://blog.sentry.io/transaction-id-wraparound-in-postgres/)

[23] Anuraag Deekonda, Domenico di Salvia & Baji Shaik. Understanding Autovacuum in Amazon RDS for PostgreSQL Environments (AWS Database Blog, 2020) [https://aws.amazon.com/blogs/database/understanding-autovacuum-in-amazon-rds-for-postgresql-environments/](https://aws.amazon.com/blogs/database/understanding-autovacuum-in-amazon-rds-for-postgresql-environments/)

[24] busoni (Owner of Poloniex). BTC Stolen from Poloniex (Bitcointalk, 2014-03-04) [https://bitcointalk.org/index.php?topic=499580.0](https://bitcointalk.org/index.php?topic=499580.0)

[25] Oracle Corporation. MySQL 8.4 Reference Manual: Section 10.5.2 Optimizing InnoDB Transaction Management (2024) [https://dev.mysql.com/doc/refman/8.4/en/optimizing-innodb-transaction-management.html](https://dev.mysql.com/doc/refman/8.4/en/optimizing-innodb-transaction-management.html)

---

上一篇：[DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) · [目录](./README.md) · 下一篇：[DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)
