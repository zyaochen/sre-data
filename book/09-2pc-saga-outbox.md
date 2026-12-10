# DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账

> **一句话**：跨微服务与异构存储的一致性无法靠跨网分布式大锁硬扛——XA 两阶段提交（2PC）会把毫秒级本地行锁拉长成数十毫秒跨网持锁，并在协调者失联时把参与者推进孤立悬挂（`In-Doubt`）状态；生产交易底座需用同库 Transactional Outbox 消除双写盲区、靠持久化编排式 Saga 与 `PENDING` 语义锁隔离中间脏态、贯穿 `Idempotency-Key` 去重状态机，并以 `T+0` 流式加 `T+1` 全量双路实时对账守住零差错底线。
>
> 🎯 **这篇文档解决什么问题**：微服务拆分后，线上常见的四类一致性故障是——依赖 XA / 2PC 强同步，跨可用区抖动把 `100` 连接池占满引发排队过载，协调者宕机留下孤立悬挂事务；业务层裸写“先提交 DB 再发 MQ”（或反之），进程崩溃导致静默漏单或幽灵消息；上线 Saga 或 TCC 漏做 `PENDING` 语义锁与防悬挂墓碑，网络慢包乱序致资金长期冻结；重试风暴击穿无幂等写接口引发双扣，且无独立对账兜底。本篇从锁持有算术、WAL 原子发件、补偿状态机到流批对账，给出五层工程防线。
>
> 使用方式：第 1 章用行锁串行上限、MVCC 膨胀与 Erlang-C 量化 2PC 代价；第 2 章拆解双写死局与本地 Outbox 原子契约；第 3 章落地 Debezium CDC、Inbox 去重与编排式 Saga；第 4 章剖析 TCC 防悬挂与 `Idempotency-Key` 五分支协议；第 5 章设计 `T+0`/`T+1` 实时对账并复盘三起工程案例。应急请直翻第 6 章执行 12 步清单。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **XA / 2PC 把单行吞吐压低 `20` 倍，协调者崩溃 `1800 s` 即可攒出 `2.15 GiB` 死元组**。两阶段提交 [[1]](https://doi.org/10.1007/3-540-08755-9_9) 与 X/Open XA [[2]](https://pubs.opengroup.org/onlinepubs/009680699/toc.pdf) 在 `PREPARE` 与 `COMMIT` 间存在同步阻塞窗：本地短事务刷盘 `2.0 ms`（单热行上限 `500.0 TPS`），跨服务 2PC 持锁 `40.0 ms` 时单热行降至 `25.0 TPS`（`45.0 ms` 全程持锁则为 `22.2 TPS`）；协调者失联 `1800 s`，孤立 Prepared 事务 [[6]](https://www.postgresql.org/docs/17/sql-prepare-transaction.html) 将热行锁在 `0 TPS`，并在 `5000 TPS` 实例堆积 `9,000,000` 死元组（`2.15 GiB`）。
- **`2000 QPS`、`100` 连接池下，持锁从 `4.00 ms` 拉长至 `49.5 ms` 令总延迟上升 `23.3` 倍**。按 Little 定律 [[8]](https://doi.org/10.1287/opre.9.3.383) 与 Erlang-C 复算，`4.00 ms` 短事务仅占 `8.0%` 池容量（`8%`）；跨网抖动至 `49.5 ms`（利用率 `99.0%`）时排队升至 `43.70 ms`、总响应达 `93.20 ms`，触及 `50 ms` 即 `100%` 占满连接池。
- **应用层双写存在丢单盲区，Transactional Outbox 借同库 WAL 将其收敛为单写**。业务表与 `outbox_events` 在同一 `4.00 ms` 本地事务共享单次 WAL 刷盘（`RPO = 0`）[[9]](https://microservices.io/patterns/data/transactional-outbox.html)，由 Debezium 尾随解析日志（目标 `< 50 ms`）配 Kafka `acks=all` 与消费端 `event_id` 唯一键判重 [[10]](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)，实现端到端精确一次收敛。
- **4 跳以上交易选持久化编排式 Saga，补齐 `PENDING` 语义锁与 TCC 空回滚墓碑**。事件编舞超 `3` 跳易成事件环路；状态机编排 [[13]](https://microservices.io/patterns/data/saga.html) 显式隔离中间态，TCC 则靠 `CANCELLED` 墓碑行拦截 `500 ms` 超时后 `680 ms` 晚到的乱序 `Try` 悬挂包 [[15]](https://seata.apache.org/blog/seata-tcc-fence/)。
- **写接口 `24 h` 幂等键与 `T+0`（`120 s` 窗口）+ `T+1`（`100%` 覆盖）对账是最后兜底**。按 `(tenant_id, idempotency_key)` 与 `SHA-256` 指纹分流并发（`409`）、篡改（`422`）与快照重放（`200`）[[16]](https://brandur.org/idempotency-keys) [[18]](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header)，叠加流批对账 [[21]](https://shopify.engineering/building-resilient-payment-systems) 与差错自动冻结（容忍度 `0` 单，本文建议），闭合异常缺口。

本文对应全书四个数据维度中的持久与事务（跨服务原子性拆解、WAL 同库发件、语义锁隔离与幂等状态机，衔接 [DATA-01](./01-btree-lsm-wal.md)、[DATA-02](./02-mvcc-locks-isolation.md)）与复制与共识（2PC 阻塞边界与多数派状态机协调对比，衔接 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)），同时受吞吐与放大（连接池排队过载与 CDC 槽位积压放大，见 [DATA-04](./04-pool-slowquery-overload.md)、[DATA-16](./16-kafka-pulsar-log-stream.md)）约束，并为分片与恢复层的分布式 SQL 两阶段提交优化与异地多活跨区对账打底（见 [DATA-12](./12-newsql-distributed-sql.md)、[DATA-13](./13-multi-region-data-reconcile.md)）。

![跨服务一致性靠五层防线收敛，单靠协议无法兜底](assets/09-2pc-saga-outbox/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 2PC 阻塞窗口与排队算术 | 为什么跨服务 XA 事务一遇网络抖动就拖慢全库？ | 2PC 孤立悬挂、热行吞吐界、Erlang-C 排队 | `pg_prepared_xacts`、`XA RECOVER`、`arith.py pool` |
| 第 2 章 · 双写死局与本地发件表 | 先提交库再发 MQ 为什么会漏单或出幽灵消息？ | 异构持久域崩溃窗口、同库 WAL 原子契约 | `outbox_events` 分区表、`DROP PARTITION` |
| 第 3 章 · CDC 管线与 Saga 编排 | 如何零轮询投递事件并在无全局锁下防中间脏读？ | Debezium 逻辑解码、Inbox 去重、编排器语义锁 | `pg_replication_slots`、`PENDING` 状态机 |
| 第 4 章 · TCC 防悬挂与入口幂等 | 超时重试和网络乱序为何导致资源长期冻结或双扣？ | 空回滚墓碑、防悬挂守卫、幂等五分支协议 | `Idempotency-Key`、`SHA-256` 指纹、`409/422` |
| 第 5–6 章 · 实时对账与 Runbook | 前四层仍有极端漏网时多久能检出？告警后怎么止血？ | `120 s` 流式窗口对账、Bloom 初筛、12 步清单 | 对账差错表、账户冻结开关、悬挂锁清理 |

## 第 1 章 · 两阶段提交的物理代价：XA 阻塞窗口、孤立悬挂锁与连接池排队算术

微服务拆分后沿用 `XA START ... XA PREPARE ... XA COMMIT` 维持跨库原子性，一上高峰或遇协调者重启便易引发全站锁等待积压。两阶段提交（2PC）本质是同步阻塞原子提交协议 [[1]](https://doi.org/10.1007/3-540-08755-9_9) [[5]](https://dataintensive.net/)：它用跨网协调往返与两次 `fsync` 换取一致裁决，将本地毫秒级持锁放大一个数量级以上。

### 1.1 XA 两阶段提交的刷盘边界与孤立悬挂（`In-Doubt`）窗口

在 X/Open XA 规范中 [[2]](https://pubs.opengroup.org/onlinepubs/009680699/toc.pdf)，横跨订单库（`RM1`）与库存库（`RM2`）的全局事务 `xid_01` 由协调者 `TM` 驱动，经历两轮 RPC 与三次关键刷盘：

1. **阶段一（`XA PREPARE`）**：`TM` 向 `RM1`、`RM2` 并行发 `XA PREPARE xid_01`。参与者持有目标行排他锁，将 Undo、Redo/WAL 及 `PREPARE` 状态标记 `fsync` 落盘 [[6]](https://www.postgresql.org/docs/17/sql-prepare-transaction.html) [[7]](https://dev.mysql.com/doc/refman/8.0/en/xa.html)，再回 `VOTE_COMMIT`。一旦发出 `VOTE_COMMIT`，未收到 `TM` 裁决前参与者无权单方面提交或回滚 [[5]](https://dataintensive.net/)。
2. **阶段二（`XA COMMIT`）**：`TM` 收齐 `VOTE_COMMIT` 后先将裁决 `fsync` 写入本地日志，再广播 `XA COMMIT xid_01`；参与者刷写 Commit WAL 后释放行锁。

![2PC 协调者崩溃把参与者锁进孤立悬挂窗口](assets/09-2pc-saga-outbox/fig-02.svg)

若 `TM` 在收齐 `VOTE_COMMIT` 后、广播裁决前崩溃失联，所有 Prepared 参与者全部进入孤立悬挂（`In-Doubt`）窗口 [[5]](https://dataintensive.net/) [[6]](https://www.postgresql.org/docs/17/sql-prepare-transaction.html)。Prepared 事务已与会话解耦，TCP 断开后行锁与快照水位继续持有，引发三重后果：

- **热行吞吐归零（`0 TPS`）**：库存或主账户行排他锁被 `xid_01` 持有，后续同键更新全部阻塞在锁队列。
- **钉住 `xmin` 引发全库膨胀**：PostgreSQL 未决 Prepared 事务会卡住所在数据库的回收水位 [[6]](https://www.postgresql.org/docs/17/sql-prepare-transaction.html)，该库所有表（以及实例共享的系统表）里比它新的死元组都无法被 `autovacuum` 回收（见 [DATA-02](./02-mvcc-locks-isolation.md)、[DATA-03](./03-compaction-gc-stall.md)）。
- **MySQL 同样悬挂**：MySQL 未决 `XA PREPARE` 事务要等显式 `XA COMMIT` 或 `XA ROLLBACK` 才结束（8.0.29 起默认 `xa_detach_on_prepare = ON`，与会话分离，可由任意连接收尾），悬挂期间同样持续占锁 [[7]](https://dev.mysql.com/doc/refman/8.0/en/xa.html)。

### 1.2 【示意】2PC 三笔硬算术：热行上限跌 `20` 倍、死元组膨胀与连接池排队陡升

用 `tools/arith.py` 对核心订单库做三组定量复算：

第一组：单热行串行上限（`500.0 TPS` vs `25.0 TPS`）。本地短事务总耗时 `4.00 ms`（最末语句更新热行、NVMe WAL 刷盘持锁 `2.0 ms`）；跨可用区 2PC 热行排他锁跨网持有 `40.0 ms`（单事务连接总占用 `45.0 ms`）：

```bash
$ python3 tools/arith.py wal_sync 2.0 1 512
serial 500.0 TPS, group(x1) 500.0 TPS, WAL 0.24 MiB/s

$ python3 tools/arith.py wal_sync 40.0 1 512
serial 25.0 TPS, group(x1) 25.0 TPS, WAL 0.01 MiB/s
```

排他行锁拉长至 `40.0 ms` 后，单热行上限从 `500.0 TPS` 降至 `25.0 TPS`（降低 `20` 倍；若 `45.0 ms` 全程持锁则仅 `22.2 TPS`）。分布式 NewSQL 需把协调者状态放进 Raft/Paxos 共识组并做并行提交才能规避单点阻塞（见 [DATA-12](./12-newsql-distributed-sql.md)）。

第二组：协调者失联 `1800 s` 的死元组膨胀。设协调者失联 `1800 s`，同一数据库内的无关表维持 `5000 TPS` 更新（元组 `256 B`，基线 `50 GiB`）：

```bash
$ python3 tools/arith.py mvcc_bloat 5000 1800 256 50
dead tuples 9,000,000, bloat 2.15 GiB, table size 1.04x live
```

`1800 s` 悬挂即堆积 `9,000,000` 条死元组、净增 `2.15 GiB` 膨胀（`1.04x`），把单笔悬挂扩散为全库读放大。

第三组：`2000 QPS`、`100` 连接池下的 Erlang-C 排队悬崖。设连接池 $`c = 100`$、到达率 $`\lambda = 2000\text{ QPS}`$。按 Little 定律 $`a = \lambda W_s`$ [[8]](https://doi.org/10.1287/opre.9.3.383)，Outbox 短事务 `4.00 ms` 仅占 `8.0%` 池容量；2PC 稳态 `45.0 ms` 占 `90.0%`，稍抖动至 `48 ms`、`49.5 ms` 即进入非线性排队区：

```bash
$ for ms in 4 15 30 40 45 48 49.5; do
    printf "service=%-4s ms -> " "$ms"
    python3 tools/arith.py pool 2000 "$ms" 100
  done
service=4    ms -> active 8.0, util 8.0%, Erlang-C 0.0%, queue wait 0.00 ms, total 4.00 ms
service=15   ms -> active 30.0, util 30.0%, Erlang-C 0.0%, queue wait 0.00 ms, total 15.00 ms
service=30   ms -> active 60.0, util 60.0%, Erlang-C 0.0%, queue wait 0.00 ms, total 30.00 ms
service=40   ms -> active 80.0, util 80.0%, Erlang-C 2.0%, queue wait 0.04 ms, total 40.04 ms
service=45   ms -> active 90.0, util 90.0%, Erlang-C 21.7%, queue wait 0.98 ms, total 45.98 ms
service=48   ms -> active 96.0, util 96.0%, Erlang-C 58.7%, queue wait 7.05 ms, total 55.05 ms
service=49.5 ms -> active 99.0, util 99.0%, Erlang-C 88.3%, queue wait 43.70 ms, total 93.20 ms
```

![2000 QPS 下跨网持锁逼近 49.5 ms 时排队陡升](assets/09-2pc-saga-outbox/fig-03.svg)

如上图，`service_ms` 在 `4 ms`、`15 ms`、`30 ms`（利用率 `8.0%`、`30.0%`、`60.0%`）时排队均为 `0.00 ms`（总时长 `4.0 ms`、`15.0 ms`、`30.0 ms`）；`40 ms`（`80.0%`）排队 `0.04 ms`（总时长 `40.04 ms`）；`45 ms`（`90.0%`）排队 `0.98 ms`（总时长 `45.98 ms`）；抖动至 `48 ms`（`96.0%`）与 `49.5 ms`（`99.0%`）时，排队升至 `7.05 ms` 与 `43.70 ms`（`43.7 ms`），总响应达 `55.05 ms` 与 `93.20 ms`（`93.2 ms`）；触及 `50 ms` 即 `100%` 占满连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。

### 1.3 线上定位与清理孤立 Prepared 事务的规程

PostgreSQL 默认设 `max_prepared_transactions = 0` [[6]](https://www.postgresql.org/docs/17/sql-prepare-transaction.html)。若开启了 XA，孤立事务已脱离 `pg_stat_activity`，需联查 `pg_prepared_xacts` 与 `pg_locks`（MySQL 8.0 则跑 `XA RECOVER CONVERT XID;` 查十六进制 `gtrid` [[7]](https://dev.mysql.com/doc/refman/8.0/en/xa.html)）：

```sql
SELECT px.gid, px.transaction AS xid, px.database,
       round(EXTRACT(EPOCH FROM (now() - px.prepared))::numeric, 1) AS age_sec,
       count(l.locktype) AS held_locks
FROM pg_prepared_xacts px
LEFT JOIN pg_locks l ON l.transactionid = px.transaction
WHERE now() - px.prepared > interval '60 seconds'
GROUP BY 1, 2, 3, 4 ORDER BY age_sec DESC;
```

手工解挂原则：切勿未经核对直接在单库敲 `ROLLBACK PREPARED 'xid_01'`。协调者可能已裁决 `COMMIT` 并让 `RM1` 提交，仅发往 `RM2` 的消息丢失；盲目回滚会制造人工不一致。应先查协调者裁决表或兄弟参与者库，任一已提交则执行 `COMMIT PREPARED 'xid_01';`，确认全未提交才执行 `ROLLBACK PREPARED 'xid_01';`。

## 第 2 章 · 应用层双写死局与本地发件表契约：为什么先写库和先发消息都会丢单

放弃 2PC 后常见的反模式是应用层裸双写：在同一接口里既改数据库 `orders` 表，又调 Kafka `send()` 发 `OrderPaid` 事件。关系型数据库与 Kafka 分属独立持久域，无论怎么调换顺序都有确定性丢单盲区 [[4]](https://dl.acm.org/doi/10.1145/3012426.3025012) [[9]](https://microservices.io/patterns/data/transactional-outbox.html)。

### 2.1 拆解三种应用层双写反模式

![应用层双写无论先提交库还是先发消息都有丢单盲区](assets/09-2pc-saga-outbox/fig-04.svg)

1. **路径 A（先提交 DB，再发 Kafka）→ 静默漏单**：`COMMIT` 落盘后、调 `send()` 前进程 OOM 或网络闪断，订单已扣款生效但事件未发出，仓库不发货。
2. **路径 B（先发 Kafka，再提交 DB）→ 幽灵消息**：Kafka Broker 已确认接收，紧接着本地 `COMMIT` 因唯一键冲突、死锁或主从切换回滚；已发出的幽灵消息无法撤回，触发未成单误发货。
3. **变体 C（DB 事务内嵌同步发 MQ）→ 连接阻塞叠加幽灵消息**：`send()` 成功后最后一步 `COMMIT` 仍可能因磁盘满或断连回滚产生幽灵消息；同时把远程网络 I/O 塞进活跃事务块，Kafka 尾延迟毛刺会按第 1.2 节公式迅速占满 `100` 连接池。

Pat Helland 指出 [[4]](https://dl.acm.org/doi/10.1145/3012426.3025012)：跨独立实体的状态传递，应把“本地状态变更”与“发件意图”锚定在同一个单机存储引擎的 ACID 事务内。

### 2.2 Transactional Outbox：借同库 WAL 实现同生共死与分区秒删

Transactional Outbox [[9]](https://microservices.io/patterns/data/transactional-outbox.html) [[10]](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html) 让写接口不直接连接 Kafka，而是在同库建 `outbox_events` 表，在 `4.00 ms` 本地短事务内原子写入业务变更与事件记录：

```sql
BEGIN;
UPDATE orders SET status = 'PAID', paid_at = now(), version = version + 1
WHERE order_id = 900481203 AND status = 'CREATED' AND version = 1;

INSERT INTO outbox_events (event_id, aggregate_type, aggregate_id, event_type, payload, created_at)
VALUES ('01938e4a-7c21-7b10-9a32-4f8810c2e901', 'Order', '900481203', 'OrderPaid',
        '{"order_id":900481203,"amount_cents":19900}'::jsonb, now());
COMMIT;
```

两行变更共享同一本地事务 ID 与单次 WAL `fsync`（见 [DATA-01](./01-btree-lsm-wal.md)）：刷盘前崩溃则同回滚，刷盘成功则同时持久化（`RPO = 0`）。高吞吐 Outbox 表需注意三条存储引擎约束：

1. **主键用时间有序 `UUIDv7` 替代随机 UUIDv4**：避免随机插入打散 B+Tree 叶子页引发高频分裂与脏页刷盘。
2. **不用 `UPDATE status='SENT'`，改用按天分区 `DROP PARTITION` 或逻辑日志消息**：`UPDATE` 会在 PG 制造死元组、在 MySQL 带来双倍写放大。生产按 `created_at` 建日分区只做纯追加 `INSERT`，保留 `3–7` 天后直接 `DROP TABLE outbox_events_YYYYMMDD` 秒级回收；或用 PG `pg_logical_emit_message(true, ...)` / 同事务 `INSERT+DELETE` 让表体积恒为 `0` 而事件写入 WAL [[10]](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)。
3. **Payload 尽量控制在约 `2 kB` 以内**：PostgreSQL 行宽超过 `TOAST_TUPLE_THRESHOLD`（通常 `2 kB`）就会触发 TOAST 压缩或行外存储 [[23]](https://www.postgresql.org/docs/17/storage-toast.html)；同一份 Payload 还要依次写进主库 WAL、经 CDC 写入 Kafka，体积越大各环节写入量越大。

```sql
-- PostgreSQL 生产级按天分区 Outbox 表结构范式
CREATE TABLE outbox_events (
    event_id        UUID        NOT NULL,
    aggregate_type  VARCHAR(64) NOT NULL,
    aggregate_id    VARCHAR(64) NOT NULL,
    event_type      VARCHAR(64) NOT NULL,
    payload         JSONB       NOT NULL,
    trace_parent    VARCHAR(64),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (created_at, event_id)
) PARTITION BY RANGE (created_at);

CREATE TABLE outbox_events_20261203 PARTITION OF outbox_events
    FOR VALUES FROM ('2026-12-03 00:00:00+00') TO ('2026-12-04 00:00:00+00');
```

解决了单服务内部“改状态 + 发事件”的原子落盘后，事件如何低延迟、保序且不把主库磁盘撑爆地送到下游，又如何在跨 4–6 个微服务的长链路失败时安全回退？这就进入第 3 章的 CDC 投递管线与编排式 Saga 状态机。

## 第 3 章 · Transactional Outbox 与 Saga 状态机：CDC 日志尾随、Inbox 去重与语义锁隔离

本地 `outbox_events` 表落盘只是半程保证；若用应用线程高频执行 `SELECT ... FOR UPDATE SKIP LOCKED` 轮询扫表，不仅在空转期白烧主库 CPU，还会在大促峰值因批量拉取滞后拖慢事件实时性。生产环境标准架构是用 Debezium CDC 尾随数据库事务日志驱动投递，并在下游叠加 Inbox 判重表与持久化编排式 Saga [[9]](https://microservices.io/patterns/data/transactional-outbox.html) [[10]](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)。

### 3.1 从同库 WAL 到下游精确一次落库：五步流式管线与槽位防爆盘

![Transactional Outbox 借同库 WAL 把双写收敛为单写](assets/09-2pc-saga-outbox/fig-05.svg)

如上图所示，一条跨服务状态变更由五个严密咬合的环节组成端到端可靠通道：

1. **同库原子写入（`4.00 ms`）**：上游服务在单次本地事务内同时更新 `orders` 业务表并写入 `outbox` 事件表。
2. **单次 WAL 刷盘（`RPO = 0`）**：Redo / WAL 一次 `fsync` 落盘，业务变更与事件记录同事务同生共死。
3. **CDC 日志捕获（`< 50 ms`）**：Debezium 通过 PostgreSQL 逻辑解码（`pgoutput`）或 MySQL Binlog 流式订阅，直接从 OS 页缓存热读刚刷下的日志段，免轮询零读放大，借助 Outbox Event Router 单消息转换（SMT）提取 `aggregate_id` 与 `payload` [[10]](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)，捕获延迟目标设为 `< 50 ms`（本文设定的目标值，Debezium 文档没有给出延迟数字）。
4. **分区保序投递（至少一次）**：Debezium 所在 Kafka Connect 的 Producer 开启幂等（`enable.idempotence=true`、`acks=all`），Topic 配 `min.insync.replicas=2`[[12]](https://kafka.apache.org/documentation/#semantics)，以 `aggregate_id`（如 `order_id`）作为 Kafka Partition Key，确保同一订单的 `OrderCreated -> OrderPaid -> OrderCancelled` 严格按 WAL 提交顺序进入同一分区（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）。
5. **消费幂等落库（精确一次）**：由于 Debezium 重启或 Kafka Rebalance 会重放位点最后一批消息（投递层语义为“至少一次”），下游消费者必须在同一个本地事务内先向 `inbox_processed_events(event_id PRIMARY KEY)` 执行唯一插入，再更新下游业务表：

```sql
-- 下游库存服务消费端：Inbox 去重 + 业务扣减同事务精确一次生效
BEGIN;

INSERT INTO inbox_processed_events (event_id, consumer_group, processed_at)
VALUES ('01938e4a-7c21-7b10-9a32-4f8810c2e901', 'inventory-svc', now())
ON CONFLICT (event_id) DO NOTHING;

-- 若受影响行数为 0，说明该事件已消费过，直接 COMMIT 并提交 Kafka offset
-- 仅当受影响行数 == 1 时，执行真实库存扣减：
UPDATE inventory_stock
SET available_qty = available_qty - 1, updated_at = now()
WHERE sku_id = 770192 AND available_qty >= 1;

COMMIT;
```

CDC 运维重要护栏：防止 PostgreSQL 逻辑复制槽积压写满主库磁盘。PostgreSQL 的逻辑复制槽（`pg_replication_slots`）会保留下游尚未确认消费（`confirmed_flush_lsn`）之后的所有物理 WAL 段 [[11]](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html)。一旦 Kafka 集群故障或 Debezium Connector 报错停机而无人值守，主库 `pg_wal` 目录会以每分钟数百 MiB 至数 GiB 的速度持续增长直至写满磁盘触发全库 `PANIC` 停机。生产库应配置 `max_slot_wal_keep_size = '40960MB'`（`40 GiB` 安全上限）熔断兜底，并实时监控槽位延迟字节数：

```sql
-- PostgreSQL：监控 Debezium 逻辑复制槽积压字节与活跃状态
SELECT slot_name,
       plugin,
       active,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS retained_wal,
       wal_status
FROM pg_replication_slots
WHERE slot_type = 'logical';
```

### 3.2 Saga 长事务选型：事件编舞 vs 状态机编排，以及为什么需要补语义锁

当一笔跨国转账或电商履约横跨 `4` 个以上微服务（锁券 $`T_1`$ → 锁库存 $`T_2`$ → 扣账户款 $`T_3`$ → 建运单 $`T_4`$），若第 3 步扣款因余额不足失败，前两步已在各自数据库落盘提交，无法再靠数据库 Undo Log 自动回滚。Hector Garcia-Molina 与 Kenneth Salem 在 1987 年提出的 Saga 模型 [[3]](https://dl.acm.org/doi/10.1145/38714.38742) 将跨节点大事务拆解为一系列本地短事务 $`T_1, T_2, \dots, T_n`$，并为前 $`n-1`$ 步定义语义逆向补偿事务 $`C_{k-1}, \dots, C_1`$——要么正向全部走完，要么从失败点逆向依次执行补偿收敛。

在微服务工程实现上，XA / 2PC、事件编舞（Choreography）与状态机编排（Orchestration）三类路径的边界清晰 [[5]](https://dataintensive.net/) [[13]](https://microservices.io/patterns/data/saga.html)：

![跨服务协调选型：编排式 Saga 兼顾锁隔离与可观测](assets/09-2pc-saga-outbox/fig-06.svg)

- **① XA / 2PC 两阶段提交**：跨网持锁 `40.0 ms` 将单热行上限压至 `25.0 TPS`（若 `45.0 ms` 连接占用全程持锁则为 `22.2 TPS`）（相对本地短事务降低 `20` 倍），协调者挂掉则全局阻塞，仅适合低频同机房遗留异构库迁移。
- **② 事件编舞（Choreography）**：各服务只管发本地 `4.00 ms` Outbox 事件（热行上限恢复 `500.0 TPS`）并互订下游事件，适合 `2–3` 个松耦合服务的简单通知（如注册后发欢迎信与送积分）。但一旦链路超过 `3` 跳，服务间易演化出环形事件依赖，超时重试与逆向补偿散落在五六个代码仓库中，线上卡单时较难定位停留在哪一步。
- **③ 状态机编排（Orchestration，核心交易常用）**：由一个持久化的 Saga 编排器（自研状态表引擎或 Temporal 持久化工作流 [[22]](https://temporal.io/blog/compensating-actions-part-of-a-complete-breakfast-with-sagas)）维护全链路单表进度，驱动 `4.00 ms` 本地短事务与失败补偿（热行上限 `500.0 TPS`，热点账户还可做微批合并），适合 `4` 跳以上支付、履约与跨区转账。

Saga 缺失 ACID 中的“I（隔离性）”与三条工程护栏 [[13]](https://microservices.io/patterns/data/saga.html)：$`T_1`$ 在第 `4.00 ms` 已落盘，在 $`T_3`$ 失败触发 $`C_1`$ 之前，并发事务可读改中间态，诱发脏读、丢失更新与不可重复读。生产级 Saga 需配置三条反制护栏：

1. **语义锁（`PENDING` 显式中间态）**：$`T_1`$ 先将记录置为 `APPROVAL_PENDING` / `FROZEN_IN_SAGA` 并记录 `saga_id`；并发请求遇到 `PENDING` 标记时立即快返冲突或等待编排器释放。
2. **交换律更新（Commutative Updates）**：加减款与库存增减一律写成带唯一 `step_id` 的相对增量指令，使正向扣减与逆向补偿即使与合法充值交错仍准确收敛。
3. **支点事务（Pivot Transaction）排布**：前半段只放可补偿事务（锁券、预占库存），中间放决定成败的支点步（风控扣款），支点通过后只放可重试直至成功的步骤（发通知、开票），规避“支点已过却无法回滚”的困境（可补偿 / 支点 / 可重试三类步骤的划分见 Richardson《Microservices Patterns》第 4 章，[[13]](https://microservices.io/patterns/data/saga.html) 页面指向该章；补偿与正向步骤的排序可参考 [[22]](https://temporal.io/blog/compensating-actions-part-of-a-complete-breakfast-with-sagas)）。

## 第 4 章 · TCC 网络乱序防线与入口幂等协议：空回滚墓碑、晚到悬挂拦截与五分支状态机

在额度预占、秒杀锁库等强隔离场景，常采用应用层两阶段补偿 TCC（Try-Confirm-Cancel） [[14]](https://dl.acm.org/doi/10.1145/2567948.2579221)：`Try` 预占冻结资源，全成功调 `Confirm` 核销，任一失败调 `Cancel` 解冻。但在包交换网络与 GC 停顿下，TCC 若不建分支控制表，上线易遇空回滚与晚到悬挂故障 [[15]](https://seata.apache.org/blog/seata-tcc-fence/)。

### 4.1 【示意】`500 ms` 超时与 `680 ms` 慢包交错：用 `CANCELLED` 墓碑行闭合防悬挂

复现跨可用区乱序时间线（横轴 `0` 至 `800 ms`，经 `100`、`300`、`500`、`680`、`800 ms` 刻度）：

![TCC 网络乱序诱发空回滚与晚到悬挂两条致命交错](assets/09-2pc-saga-outbox/fig-07.svg)

1. **`0–500 ms` 等待超时**：`0 ms` 协调器发出 `Try`（超时阈值 `500 ms`）；慢包 `20 ms` 出发后因 Full GC 或重传滞留网络，协调器在 `500 ms` 判败并在 `500–560 ms` 下发 `Cancel`。
2. **`520–550 ms` 空回滚**：`Cancel` 在 `520 ms` 抢先抵达参与者。此时库内尚无 `Try` 记录：若盲目解冻会凭空多加资金，若直接返回不留痕则会漏放后续慢包。正确动作是在 `tcc_fence_log` 原子插入状态为 `CANCELLED` 的墓碑行（`520–550 ms` 落盘）并返回成功 [[15]](https://seata.apache.org/blog/seata-tcc-fence/)。
3. **`680–740 ms` 防悬挂守卫**：迟到的慢包 `Try` 在 `680 ms` 抵达。因协调器早已结单，后续不会再发第二次 `Cancel`，一旦放行冻结就会造成资金长期锁住。依靠主键约束，`Try` 在 `680–740 ms` 尝试插入 `TRIED` 行时遇到 `CANCELLED` 墓碑触发冲突，当场回滚并拒绝冻结 [[15]](https://seata.apache.org/blog/seata-tcc-fence/)：

```sql
-- TCC 参与者防空回滚、防晚到悬挂、防重复执行控制表（同业务库）
CREATE TABLE tcc_fence_log (
    xid           VARCHAR(128) NOT NULL,
    branch_id     BIGINT       NOT NULL,
    action_name   VARCHAR(64)  NOT NULL,
    status        SMALLINT     NOT NULL, -- 1:TRIED, 2:CONFIRMED, 3:CANCELLED(正常), 4:CANCELLED(空回滚墓碑)
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (xid, branch_id)
);

-- Try 入口守卫：若 Cancel 已抢先写入 status=4 墓碑，INSERT 触发冲突使受影响行数 = 0，直接中止冻结
INSERT INTO tcc_fence_log (xid, branch_id, action_name, status)
VALUES ($1, $2, 'deduct_quota', 1)
ON CONFLICT (xid, branch_id) DO NOTHING;
```

### 4.2 写接口 `Idempotency-Key` 五分支状态机：拦截并发双扣、参数篡改与断点重入

不仅内部 Saga / TCC 补偿需要幂等，暴露给网关、移动端或上游服务的非幂等写接口（下单、扣款、转账、退款）在面对客户端超时重试时，同样应参考 Stripe 工程实践 [[16]](https://brandur.org/idempotency-keys) [[17]](https://stripe.com/blog/idempotency) 与 IETF `Idempotency-Key` 标准草案 [[18]](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header)，由调用方生成 `UUIDv4/v7` 请求头，服务端以 `(tenant_id, idempotency_key)` 复合唯一索引执行五分支状态机裁决：

![幂等键五分支状态机拦截并发重放、篡改与中途崩溃](assets/09-2pc-saga-outbox/fig-08.svg)

若只拿 Redis `SETNX` 拦 `5 s` 并发，一旦 Redis 主从异步复制切换丢键（见 [DATA-14](./14-redis-cache-anomalies.md)）或业务进程在扣款前崩溃未删键，要么漏防双扣，要么把用户阻塞 `24 h`。关系型数据库持久化的五分支协议逐一覆盖各边界：

1. **分支 1 · 首次请求（无记录）**：计算请求关键业务参数的规范化 `SHA-256` 指纹，向 `idempotency_records` 表原子 `INSERT` 状态为 `IN_FLIGHT` 的抢占行（默认保留 `24 h` TTL 窗口），随后推进编排与本地 Outbox 落库。
2. **分支 2 · 并发重放（状态 = `IN_FLIGHT`，指纹一致）**：移动端弱网连点或网关超时发起的第 2 个并发请求命中 `(tenant_id, idempotency_key)` 唯一约束，且首请求尚未跑完；此时不阻塞等待占用连接池，直接快返 `409 Conflict`（附 `Retry-After: 1`），阻断双线程并发双扣 [[16]](https://brandur.org/idempotency-keys)。
3. **分支 3 · 参数篡改（记录存在，`SHA-256` 指纹不同）**：客户端缺陷误将上一笔 `100` 元订单的 `Idempotency-Key` 复用到新一笔 `500` 元订单上；服务端比对 `request_hash` 不匹配，立即拒绝执行并返回 `422 Unprocessable`（HTTP `422 Unprocessable Content`）且记入审计告警（`422` 出自 IETF 草案；Brandur 的 Stripe 式参考实现对参数不一致返回 `409` [[16]](https://brandur.org/idempotency-keys)） [[18]](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header)。
4. **分支 4 · 成功重放（状态 = `COMPLETED`，指纹一致）**：首请求其实早已成功提交，仅响应包在公网丢失；客户端重试命中 `COMPLETED` 行时，服务端零业务副作用，直接反序列化库内保存的原 HTTP 状态码与响应体快照返回 `200 OK`（原快照）。
5. **分支 5 · 失败重试（状态 = `FAILED_RETRYABLE`）**：首请求在调用外部风控时遇瞬时 `503` 未产生不可逆副作用，异常处理器将其标记为 `FAILED_RETRYABLE`（附 `recovery_point` 断点）；下次重试通过 `CAS`（`UPDATE ... WHERE status = 'FAILED_RETRYABLE'`）安全接管并从断点续跑 [[16]](https://brandur.org/idempotency-keys)；而若 `IN_FLIGHT` 因进程崩溃超过 `60 s` 心跳租约未更新，则由后台恢复协程核查本地事务结果后收敛至 `COMPLETED` 或 `FAILED_RETRYABLE`。

## 第 5 章 · 流批双路实时对账与三起工程案例复盘

即便做齐了 Outbox、Saga、TCC 防悬挂与五分支幂等，线上依然可能出现应用代码算错折扣精度、人工订正脚本写漏分表、存储静默位翻转（见 [DATA-05](./05-corruption-backup-pitr.md)）或三方支付渠道异步通知漏发等绕过协议层的逻辑缺陷。因此，独立于业务交易代码运行的实时对账系统是跨服务一致性的最后一道防线 [[20]](https://web.archive.org/web/20240405143922/https://www.uber.com/blog/automated-audit-framework-for-internet-scale-financial-transactions/) [[21]](https://shopify.engineering/building-resilient-payment-systems)。

### 5.1 【示意】`T+0`（`120 s` 飞行窗口）流式核对 + `T+1`（`100%` 覆盖）全量对账算术

生产级对账体系常采用流批双路互补架构，对核心资金与库存差错保持容忍度 `0` 单：

- **`T+0` 准实时流式对账（`120 s` 窗口核对）**：通过 CDC 同时订阅订单库 `orders`、支付库 `payment_records` 与账户库 `account_entries` 三路变更流，按关联单号 `order_id` 进入流计算引擎做双流/多流区间 Join。由于异步 Outbox 与 Saga 正向推进存在正常的毫秒至秒级在途延迟，若立即报警会产生大量假阳性（False Positive）；工程上设置 `120 s` 飞行延迟窗口（In-Flight Grace Window）——仅当某笔订单跨过 `PAID` 满 `120 s` 后，下游账户流水或库存扣减仍未对齐，或两边金额分位出现 `1` 分钱偏差时，才触发 `P0` 对账差错告警。
- **`T+1` 离线全量对账（`100%` 流水覆盖）**：流式作业本身可能因算子状态过期或重放截断漏检；每日日切窗口需拉取上游业务库、内部账务流水表与外部银行/渠道清算账单做 `100%` 双向全外连接（Full Outer Join）核对，检出长尾孤单（上游有下游无）、多单（下游有上游无）与金额不一致单 [[21]](https://shopify.engineering/building-resilient-payment-systems)。

在日交易亿级规模下，若在流式与小时级准全量巡检中直接跨库拉取 `100,000,000` 条订单主键全量比对，网络与临时排序开销较大；可先在两侧分片按时间窗构造最优 Bloom Filter 摘要快速初筛可疑缺失单，再仅对疑似命中集回查明细。用 `tools/arith.py bloom` 复算 `100,000,000`（`1` 亿）键在 `1%` 假阳性率下的内存开销：

```bash
$ python3 tools/arith.py bloom 100000000 0.01
9.59 bits/key, k=7 hashes, 114.3 MiB, actual FP 1.004%
```

仅需 `114.3 MiB` 内存位图（每键 `9.59 bits`、`7` 个哈希函数）即可为 `1` 亿笔流水建存在性摘要：判为不存在的键一定缺失，直接进入回查；但约 `1%` 的真实缺失单会被误判为存在而漏过初筛，这部分要靠 `T+1` 全量对账兜底。

```sql
-- 小时级分片双端核对 SQL 范式：剔除最近 120 s 飞行窗口后，双向检出漏单、幽灵单与金额偏差
WITH ord AS (
    SELECT order_id, amount_cents, status
    FROM orders_replica
    WHERE paid_at >= now() - interval '65 minutes'
      AND paid_at <  now() - interval '120 seconds'
      AND status = 'PAID'
),
pay AS (
    SELECT order_id, settled_cents, tx_status
    FROM payment_entries_replica
    WHERE settled_at >= now() - interval '70 minutes'
      AND settled_at <  now()
      AND tx_status = 'SUCCEEDED'
)
SELECT COALESCE(ord.order_id, pay.order_id) AS diff_order_id,
       ord.amount_cents,
       pay.settled_cents,
       CASE
           WHEN pay.order_id IS NULL THEN 'MISSING_DOWNSTREAM'
           WHEN ord.order_id IS NULL AND pay.settled_at < now() - interval '120 seconds' THEN 'GHOST_DOWNSTREAM'
           WHEN ord.amount_cents <> pay.settled_cents THEN 'AMOUNT_MISMATCH'
       END AS anomaly_type
FROM ord
FULL OUTER JOIN pay ON ord.order_id = pay.order_id
WHERE pay.order_id IS NULL
   OR (ord.order_id IS NULL AND pay.settled_at < now() - interval '120 seconds')
   OR ord.amount_cents <> pay.settled_cents;
```

对账检出差错后的自动止损原则：一旦核实存在真实金额偏差或幽灵加款（容忍度 `0` 单），本文建议自动化处置动作只做冻结隔离（冻结异常账户提现权限、暂停受损发券通道），不运行未经风控与双人审批的“自动补钱 / 自动逆向扣款”脚本，以防从库复制延迟误报假阳性后触发错误的重复赔付；Airbnb 正因从库延迟可能让重试误判为未执行而重复付款，让幂等信息只读写主库，Shopify 则对能自动修复的差错先自动修复并记录异常、修不了的再由开发团队排查 [[19]](https://web.archive.org/web/20201101025931/https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb) [[21]](https://shopify.engineering/building-resilient-payment-systems)。

### 5.2 【公开事故】三起工程架构复盘：Stripe、Airbnb 与 Uber

1. **Stripe 幂等引擎与原子阶段恢复点** [[16]](https://brandur.org/idempotency-keys) [[17]](https://stripe.com/blog/idempotency)：Stripe API 对所有 `POST` 写接口接受 `Idempotency-Key` 请求头，网络出错后用同一个键重试，同一笔扣款只执行一次。原子阶段与 `recovery_point` 出自 Stripe 工程师 Brandur Leach 的 Postgres 参考实现（以演示应用 Rocket Rides 为例，不是 Stripe 内部系统的复盘）：请求生命周期切成由本地 ACID 事务保护的原子阶段，外部调用放在阶段之间，每完成一段记下 `recovery_point`，重试时从断点续跑；同一键的请求仍在执行时返回 `409`。
2. **Airbnb 防双付中间层 Orpheus** [[19]](https://web.archive.org/web/20201101025931/https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb)：用户多次点击或客户端激进重试会让同一笔付款请求多次到达，可能造成竞态与重复付款。Airbnb 的 Orpheus 把请求拆成 Pre-RPC、RPC、Post-RPC 三段，Pre-RPC 与 Post-RPC 各包在一个本地数据库事务里、其中不做网络调用；每个请求先对幂等键行加锁拿到带过期时间的租约；`5XX` 类网络与基础设施异常按可重试处理，校验类 `4XX` 错误按不可重试处理；幂等信息只读写主库，避免从库延迟让重试误判为未执行。
3. **Uber 互联网级金融交易自动审计对账框架** [[20]](https://web.archive.org/web/20240405143922/https://www.uber.com/blog/automated-audit-framework-for-internet-scale-financial-transactions/)：Uber 的财务计算服务每天处理超过 `10` 亿笔交易记录：交易写入不可变、仅追加的交易存储（自研 Schemaless），每写一笔就向安全、无损的 Kafka 主题发一条审计事件并落到 HDFS / Hive；每日批作业用另一套实现的重算函数复算当日数据，核对 Schemaless 中的交易与重算结果是否一致，及早发现规则库回归。

## 第 6 章 · Runbook：跨服务锁悬挂、CDC 积压、补偿卡死与对账差错 12 步应急清单

收到锁等待上升、CDC 停滞、Saga `PENDING` 超时或对账差错告警时，按 `5` 分钟故障树与 12 步清单止血：

![跨服务不一致按悬挂锁、CDC 积压、补偿卡死与对账分流](assets/09-2pc-saga-outbox/fig-09.svg)

- [ ] **1. 排查孤立 Prepared 悬挂事务**：PG 查 `pg_prepared_xacts`（MySQL 跑 `XA RECOVER CONVERT XID;`）。阈值：存活 `> 60 s` 数为 `0`。动作：核实协调者或兄弟库状态，任一已提交则 `COMMIT PREPARED`，全未提交才 `ROLLBACK PREPARED`；常规库设 `max_prepared_transactions = 0`。
- [ ] **2. 剥离事务内同步跨网 RPC**：查持锁 `ClientRead/Sleep` 会话并用 `arith.py pool 2000 <ms> 100` 复算水位。阈值：持锁 `< 10 ms`（目标 `4.00 ms`），池利用率 `<= 75%`（避开 `49.5 ms` 高排队区）。动作：移除事务内远程调用，改本地 Outbox。
- [ ] **3. 监控逻辑复制槽防 WAL 写满磁盘**：查 `pg_replication_slots` 的 `active` 与保留 WAL 差值。阈值：未消费 WAL `< 10 GiB`，配 `max_slot_wal_keep_size = '40960MB'`。动作：重启异常 Debezium 任务；磁盘 `< 10%` 告急时记下 LSN 删死槽保主库，事后按 Outbox 表补发。
- [ ] **4. 核查 Outbox 投递延迟与死信队列**：监控 `now() - created_at` 消费延迟与 DLQ 计数。阈值：CDC 捕获 `< 50 ms`，端到端 `< 5 s`，DLQ 增量为 `0`。动作：毒丸畸形消息转死信隔离表告警，不要手改 offset 跳过整段正常消息。
- [ ] **5. 秒级卸载已投递历史 Outbox 分区**：巡检 `outbox_events` 与 `inbox_processed_events` 体积。阈值：保留 `3–7` 天（大于最大重放窗），不做全表 `DELETE`。动作：确认槽位 LSN 已越过旧分区后，执行 `DROP TABLE outbox_events_YYYYMMDD`。
- [ ] **6. 重驱超时滞留的 Saga `PENDING` 实例**：查 `saga_instances` 中 `RUNNING/COMPENSATING` 滞留单。阈值：卡滞 `> 300 s` 数为 `0`。动作：指数退避重驱正向步或补偿步；超 `10` 次转人工工单并保留 `PENDING` 语义锁防并发脏改。
- [ ] **7. 巡检 TCC 空回滚墓碑与防悬挂守卫**：查 `tcc_fence_log` 中 `status = 4`（墓碑）与超时 `TRIED` 单。阈值：`TRIED > 300 s` 为 `0`，`500 ms` 超时后 `680 ms` 晚到包 `100%` 被拦截。动作：墓碑激增时摘除下游 GC/丢包慢实例。
- [ ] **8. 审计 `Idempotency-Key` 状态与僵尸锁**：统计 `409 Conflict`、`422 Unprocessable` 与超时 `IN_FLIGHT` 键。阈值：`422` 篡改告警为 `0`，`IN_FLIGHT > 60 s` 为 `0`。动作：核对业务表落库状态后将僵尸键收敛为 `COMPLETED` 或 `FAILED_RETRYABLE`。
- [ ] **9. 校验 Kafka 分区保序与持久化护栏**：核对路由键与 Topic 参数。阈值：同 `aggregate_id` 入同分区，开启 `acks=all`、`min.insync.replicas >= 2`、`unclean.leader.election.enable = false`（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）。动作：修正乱序路由键。
- [ ] **10. 剔除 `T+0` 对账 `120 s` 飞行窗与备库延迟假阳性**：核查单据 `paid_at` 年龄与读库复制延迟。阈值：宽限窗 `>= 120 s`，读库延迟 `< 5 s`（见 [DATA-10](./10-mysql-pg-replication-ha.md)）。动作：备库延迟超限先切健康副本，不在延迟期误触发冻结。
- [ ] **11. 差错单零容忍自动冻结隔离**：定性真实漏单、幽灵单或金额偏差单。阈值：核心未闭环差错容忍度 `0` 单。动作：自动冻结异常账户提现或停用受损批次，不跑无审批自动补钱脚本。
- [ ] **12. 幂等冲正留痕与 `T+1` 全量复核**：双人审批根因后执行修复。阈值：重跑分片全量对账差异归 `0`。动作：避免裸 `UPDATE` 余额，统一调带工单幂等键的补偿接口补齐流水，确保 `T+1` `100%` 对齐。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：理解 Transactional Outbox 共享单次 WAL `fsync` 的物理落盘边界，以及随机 UUIDv4 主键为何触发 B+Tree 页分裂风暴。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：深入剖析孤立 Prepared 事务钉住全局 `xmin` / ReadView 引发全库死元组膨胀的底层 MVCC 机制。
- 📎 [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：完整推导当跨网 2PC 或事务内同步 RPC 拉长 `service_ms` 时，数据库连接池跨过 Erlang-C 拐点陷入亚稳态过载的全过程。
- 📎 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：当 Saga 编排器自身做高可用主备切换或超时重驱时，如何借助单调递增 Fencing Token 防止旧编排器僵尸进程并发下发重复指令。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md) 与 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：对比分布式 SQL 引擎内部如何用 Percolator + Raft 共识组改造 2PC 消除单点协调者阻塞，以及跨地域多活下的双向对账防线。
- 📎 [DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md)：补齐 Outbox 下游 Kafka 通道在 `acks=all`、ISR 收缩与消费者 Rebalance 重复投递时的存储层行为。

## 参考文献

[1] Jim Gray. Notes on Data Base Operating Systems (Springer LNCS 60, 1978) [https://doi.org/10.1007/3-540-08755-9_9](https://doi.org/10.1007/3-540-08755-9_9)

[2] The Open Group. Distributed Transaction Processing: The XA Specification (CAE Specification XO/CAE/91/300, 1991) [https://pubs.opengroup.org/onlinepubs/009680699/toc.pdf](https://pubs.opengroup.org/onlinepubs/009680699/toc.pdf)

[3] Hector Garcia-Molina & Kenneth Salem. Sagas (ACM SIGMOD Record, Vol. 16, No. 3, 1987) [https://dl.acm.org/doi/10.1145/38714.38742](https://dl.acm.org/doi/10.1145/38714.38742)

[4] Pat Helland. Life beyond Distributed Transactions: an Apostate's Opinion (ACM Queue, Vol. 14, No. 5, 2016) [https://dl.acm.org/doi/10.1145/3012426.3025012](https://dl.acm.org/doi/10.1145/3012426.3025012)

[5] Martin Kleppmann. Designing Data-Intensive Applications (O'Reilly Media, 2017) [https://dataintensive.net/](https://dataintensive.net/)

[6] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: PREPARE TRANSACTION (2024) [https://www.postgresql.org/docs/17/sql-prepare-transaction.html](https://www.postgresql.org/docs/17/sql-prepare-transaction.html)

[7] Oracle Corporation. MySQL 8.0 Reference Manual: XA Transactions (2024) [https://dev.mysql.com/doc/refman/8.0/en/xa.html](https://dev.mysql.com/doc/refman/8.0/en/xa.html)

[8] John D. C. Little. A Proof for the Queuing Formula: L = λW (Operations Research, 1961) [https://doi.org/10.1287/opre.9.3.383](https://doi.org/10.1287/opre.9.3.383)

[9] Chris Richardson. Pattern: Transactional Outbox (Microservices.io, 2018) [https://microservices.io/patterns/data/transactional-outbox.html](https://microservices.io/patterns/data/transactional-outbox.html)

[10] Debezium Project. Debezium Documentation: Outbox Event Router (Red Hat, 2024) [https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Logical Decoding Concepts (2024) [https://www.postgresql.org/docs/17/logicaldecoding-explanation.html](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html)

[12] Apache Kafka Project. Apache Kafka Documentation: Message Delivery Semantics (2024) [https://kafka.apache.org/documentation/#semantics](https://kafka.apache.org/documentation/#semantics)

[13] Chris Richardson. Pattern: Saga (Microservices.io, 2023) [https://microservices.io/patterns/data/saga.html](https://microservices.io/patterns/data/saga.html)

[14] Guy Pardon & Cesare Pautasso. Atomic Distributed Transactions: a RESTful Design (WWW Companion, 2014) [https://dl.acm.org/doi/10.1145/2567948.2579221](https://dl.acm.org/doi/10.1145/2567948.2579221)

[15] Zhu Jinjun. Alibaba Seata Resolves Idempotence, Dangling, and Empty Rollback Issues in TCC Mode (Apache Seata Blog, 2022-06-25) [https://seata.apache.org/blog/seata-tcc-fence/](https://seata.apache.org/blog/seata-tcc-fence/)

[16] Brandur Leach. Implementing Stripe-like Idempotency Keys in Postgres (2017) [https://brandur.org/idempotency-keys](https://brandur.org/idempotency-keys)

[17] Brandur Leach. Designing robust and predictable APIs with idempotency (Stripe Blog, 2017-02-22) [https://stripe.com/blog/idempotency](https://stripe.com/blog/idempotency)

[18] IETF HTTP Working Group. The Idempotency-Key HTTP Header Field (draft-ietf-httpapi-idempotency-key-header-09, 2026-11-21) [https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header)

[19] Jon Chew & Ninad Khisti. Avoiding Double Payments in a Distributed Payments System (Airbnb Tech Blog, 2019-04-16; Wayback archive) [https://web.archive.org/web/20201101025931/https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb](https://web.archive.org/web/20201101025931/https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb)

[20] Uber Engineering. Automated Audit Framework for Internet-Scale Financial Transactions (Uber Blog, 2023-06-15; Wayback archive) [https://web.archive.org/web/20240405143922/https://www.uber.com/blog/automated-audit-framework-for-internet-scale-financial-transactions/](https://web.archive.org/web/20240405143922/https://www.uber.com/blog/automated-audit-framework-for-internet-scale-financial-transactions/)

[21] Bart de Water. 10 Tips for Building Resilient Payment Systems (Shopify Engineering Blog, 2022-07-28) [https://shopify.engineering/building-resilient-payment-systems](https://shopify.engineering/building-resilient-payment-systems)

[22] Emily Fortuna (Temporal). Compensating Actions: Part of a Complete Breakfast with Sagas (Temporal Blog, 2023-05-02) [https://temporal.io/blog/compensating-actions-part-of-a-complete-breakfast-with-sagas](https://temporal.io/blog/compensating-actions-part-of-a-complete-breakfast-with-sagas)

[23] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: TOAST (2024) [https://www.postgresql.org/docs/17/storage-toast.html](https://www.postgresql.org/docs/17/storage-toast.html)

---

上一篇：[DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md) · [目录](./README.md) · 下一篇：[DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md)
