# DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏

> **一句话**：缓存与关系型数据库横跨两个无共享快照的异构状态机，仅调换应用层「写库与写/删缓存顺序」在并发读写与主从延迟下必留脏读窗口；生产底座须以「先提交主库事务、再失效缓存（Cache-Aside）」为基线，写入侧叠加 `64-bit` Lease 租约令牌或单调版本号 Lua `CAS` 拒写滞后旧值，写路径用按主键哈希分区的 Binlog CDC 异步失效与 `3` 次退避死信队列（`DLQ`）解耦删失败，并以 `5` 分钟准实时对账和 `10%–20%` TTL 随机抖动兜住长尾漂移与回源洪峰。
>
> 🎯 **这篇文档解决什么问题**：引入 Redis / Memcached 加速读流量后，最常见的四类问题是——直接「双写更新缓存」或「先删缓存再更库」，并发下旧值覆写新值常驻 `TTL`（如 `3600 s`）甚至长期滞留（`TTL == -1`）；读写分离下依赖固定 `sleep 500 ms` 延迟双删，从库抖动至 `830 ms` 或大促积压升至 `450 s` 时二次删除沦为空操作；同步删缓存超时丢失且无异步补偿；批量失效或同刻到期令命中率从 `99.5%` 跌至 `95.0%`，制造 `10.00x` 回源洪峰占满连接池。本篇从竞态拆解、延迟算术、Lease 与版本 `CAS`、CDC 有序失效到雪崩防护给出四层收敛体系。
>
> 使用方式：第 1 章拆解四种朴素双写/旁路模式的竞态与驻留上界；第 2 章复算读写分离延迟盲区并落地写后强读路由屏障；第 3 章剖析 Meta `64-bit` Lease 与 Redis 单调版本 Lua `CAS`；第 4 章落地 `ROW` Binlog 有序 CDC、`DLQ` 与 `5` 分钟对账；第 5 章用 `arith.py` 复算回源放大、对比三类架构并复盘工程案例。应急直翻第 6 章执行 12 步清单。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **脱离租约令牌或单调版本号，四种朴素应用层读写顺序均无法闭合并发脏读窗口**。「双写 DB + 更新缓存」在写写网络乱序下易出旧值覆盖；「先删缓存 → 再更新 DB」因查库回填仅需 `1–2 ms` 而写库刷盘耗时 `8 ms`，极易在提交前把旧值回填常驻 `3600 s`；「先更 DB → 再删缓存」虽将单主竞态压入 `< 10 ms` 微窗口，但在读写分离与删缓存丢包下仍会漏出脏数据 [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) [[3]](https://dataintensive.net/)。
- **固定 `sleep 500 ms` 延迟双删在主从复制抖动面前难以奏效**。单次抖动令从库复制延迟达 `830 ms` 时，第 `540 ms` 的二次删除早于从库回放（`850 ms`），并发读仍会把旧值刷回缓存；大促主库 `8000 TPS` 突刺 `10 min`、从库回放 `2000 TPS` 时，按 `tools/arith.py repl_lag` 复算，洪峰结束时延迟已达 `450 s`，第 `40 min` 升到峰值 `1800 s`，洪峰结束后还需 `60.0 min` 追平，百毫秒级固定休眠失去作用。
- **`64-bit` Lease 租约与 `10 s` 租约节流同时阻断滞后回填与缓存击穿**。Meta Memcache [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) 在 Miss 时签发 `64-bit` 令牌，收到 `delete` 立即作废在途令牌拒写旧值；配合同键每 `10 s` 最多签发一枚令牌、其余返回 `Hot-Miss` 短暂退避数毫秒重试，将击穿时数据库峰值查询从 `17k QPS` 压至 `1.3k QPS`。Redis 体系用数据库单调版本号配合 Lua `CAS`（仅 `new_ver > old_ver` 可写）达到同等防护 [[8]](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/) [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)。
- **Binlog CDC 按主键哈希单分区保序失效，实现写路径 `0` 耦合并收敛于秒级乃至 `p99 < 50 ms` 窗口**。写接口仅提交数据库事务，CDC 捕获 `ROW` 模式 Binlog 按主键 Hash 入同一 Kafka 分区保序失效；遇超时 `3` 次退避重试后入死信队列（`DLQ`）防阻塞，辅以 `5` 分钟准实时对账或影子读比对清理长尾漂移 [[13]](https://debezium.io/documentation/reference/stable/connectors/mysql.html) [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)。
- **命中率跌落 `4.5` 个百分点（`99.5% → 95.0%`）会给源库制造 `10.00x` 回源洪峰**。总入口 `100,000 QPS` 下常态回源仅 `500 QPS`；无抖动跌至 `95.0%` 升至 `5000 QPS`（跌至 `90.0%` 达 `10000 QPS`，`20.00x`），突破 `2000 QPS` 安全水位。注入 `10%–20%` `TTL` 随机抖动（`5x–10x` 打散回 `1400 QPS` 或 `950 QPS`）并配 `Singleflight`，才能守住源库连接池 [[15]](https://pkg.go.dev/golang.org/x/sync/singleflight) [[17]](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)。

本文对应四个数据维度中的复制与共识（异构派生同步时序、Lease 租约、单调版本定序与写后强读位点屏障，衔接 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)、[DATA-10](./10-mysql-pg-replication-ha.md)）与持久与事务（本地 WAL 提交边界与异构双写无共享快照约束，见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-02](./02-mvcc-locks-isolation.md)、[DATA-09](./09-2pc-saga-outbox.md)），直面吞吐与放大（失效引发 `10.00x–20.00x` 回源放大与池饱和，见 [DATA-04](./04-pool-slowquery-overload.md)、[DATA-14](./14-redis-cache-anomalies.md)），并在分片与恢复维度依赖主键哈希有序流与准实时对账（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）。

![缓存一致性靠失效时序、租约令牌与 CDC 对账四层收敛](assets/15-cache-db-consistency/fig-01.svg)

如上图所示，四层防线自上而下收敛：读写路由层执行「先更主库再删缓存」Cache-Aside，写后强读路由主库规避复制延迟窗，并加 `10%–20%` `TTL` 抖动防同刻雪崩；并发护栏层用 `64-bit` Lease（`delete` 即作废令牌）、`10 s` 租约签发节流与 `Hot-Miss` 退避或 Lua `CAS`（仅 `new_ver > old_ver` 可写）阻断旧值回填；异步失效层捕获 `ROW` 模式 Binlog、按主键哈希路由同 Kafka 分区保序失效，`3` 次失败落 `DLQ` 防阻塞；持久真值层以 InnoDB / PG 事务 `WAL` 提交为唯一真值，监控 `GTID` 主从复制延迟 `< 500 ms`，并以 `5` 分钟准实时对账闭环清理漂移。

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 四种朴素双写与旁路竞态 | 调换「更库」与「写/删缓存」顺序为何总会漏脏数据？ | 写写乱序、`1–2 ms` vs `8 ms` 读写穿插、微窗口界 | `TTL` 巡检、Cache-Aside 基线 |
| 第 2 章 · 读写分离与延迟双删盲区 | 加了 `sleep 500 ms` 二次删除，为何仍频现旧值？ | `830 ms` 抖动与 `450 s` 积压算术、写后强读屏障 | `arith.py repl_lag`、`WAIT_FOR_EXECUTED_GTID_SET` |
| 第 3 章 · Lease 租约与版本 CAS | 如何从协议层 `100%` 阻止滞后读线程回填旧值？ | `64-bit` Lease、`10 s` 节流、Lua `new_ver > old_ver` | `gets/cas`、`EVALSHA`、`singleflight` |
| 第 4 章 · CDC 异步失效与实时对账 | 删缓存失败怎么兜底？怎样实现写路径 `0` 耦合？ | `ROW` Binlog、主键 Hash 保序、`3` 次入 `DLQ`、`5` 分钟对账 | Debezium 延迟、Kafka Lag、对账器 |
| 第 5–6 章 · 失效洪峰算术与 Runbook | 命中率微跌 `4.5` 个百分点为何压垮主库？`5` 分钟怎么止血？ | `arith.py cache_miss` `10.00x` 放大、TAO 写穿透、12 步清单 | `10%–20%` 抖动、XFetch、三路决策树 |

## 第 1 章 · 双写与旁路更新的四类竞态解剖：网络乱序、事务提交窗口与旧值常驻

把「写关系型数据库」与「写/删 Redis」写成两步普通调用是一致性事故的温床：缺乏跨系统事务快照与定序令牌时，线程调度抢占、TCP 重传或 GC 停顿随时会把并发请求的四步网络 I/O 交织成破坏一致性的乱序序列 [[3]](https://dataintensive.net/) [[4]](https://dl.acm.org/doi/10.1145/2484702.2484709)。

### 1.1 异构状态机的物理鸿沟：为什么不能用 2PC 锁住缓存与数据库

Redis / Memcached 是数据库主表的物化派生视图 [[3]](https://dataintensive.net/)：InnoDB / PostgreSQL 靠 `WAL`、`fsync` 与 `MVCC` 提供原子提交与快照隔离（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-02](./02-mvcc-locks-isolation.md)），而内存缓存既不共享数据库 `ReadView`，也不支持 XA 两阶段提交。若强行用跨网分布式锁包裹「读写库 + 写缓存」，`0.3 ms` 的缓存访问会被拉长至 `15–30 ms`，热键吞吐跌去一个数量级，且持锁进程一旦 Full GC 越界仍会并发覆写（见 [DATA-07](./07-clock-lease-fencing.md)、[DATA-09](./09-2pc-saga-outbox.md)）。因此必须在无全局锁前提下审视四种读写顺序的竞态面。

![四种朴素双写模式在并发与主从延迟下均有脏读窗口](assets/15-cache-db-consistency/fig-02.svg)

### 1.2 【示意】反模式一与二：「双写更新缓存」的写写乱序与「先删缓存再更库」的高频旧值回填

反模式一：双写 DB + 直接更新缓存。并发写 `W1`（改 `v=1`）与 `W2`（改 `v=2`）先后提交数据库，终态为 `v=2`；若 `W1` 提交后因 `15 ms` GC 晚于 `W2` 执行 `SET key=1 EX 3600`，旧值 `v=1` 将覆写 `v=2` 并驻留至 `TTL`（`3600 s`）。此外每次写多出 `1` 次缓存写且污染写多读少冷键，生产严禁裸用。

反模式二：先删缓存（`DEL`）→ 再更新 DB。虽消除了写写覆盖，却在一读一写并发下高频触发旧值回填：

![先删缓存再更库时，并发读会在事务提交前把旧值回填常驻](assets/15-cache-db-consistency/fig-03.svg)

对照上图示意延迟（初始 `v=1`，`TTL=3600 s`）：写线程 `W` 先发 `1. DEL key` 清空缓存；数百微秒后读线程 `R` 执行 `2. GET key` 未命中，`3. SELECT` 读到 `W` 尚未提交的 MVCC 旧值 `v=1`（仅耗时 `1–2 ms`）；随后 `W` 经历刷盘与复制确认完成 `4. UPDATE v=2` 并 `COMMIT`（耗时 `8 ms`）；最后 `R` 执行 `5. SET key=1 EX 3600`，将旧值 `v=1` 锁死在缓存长达 `3600 s`（未设 `TTL` 则永久脏驻留）。

由于数据库写刷盘（`8 ms`）天然比快照点查（`1–2 ms`）慢 `4–8` 倍，设单热键读流量 $`\lambda_r = 500\text{ QPS}`$、写脆弱窗 $`\Delta t_w = 8\text{ ms} = 0.008\text{ s}`$，单次更新撞上并发读 Miss 回填旧值的概率高达：

$$P(\text{race}) = 1 - e^{-\lambda_r \cdot \Delta t_w} = 1 - e^{-500 \times 0.008} = 1 - e^{-4} \approx 98.17\%$$

### 1.3 标准基线「先更 DB 再删缓存」的微窗口边界与代码对照

调转为经典 Cache-Aside 基线（读 `GET -> Miss -> SELECT -> SET EX`；写 `UPDATE DB + COMMIT -> DEL`）[[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) [[4]](https://dl.acm.org/doi/10.1145/2484702.2484709) 后，触发脏回填需同时满足四项苛刻条件：① 缓存键在 `R` 到达瞬间恰好过期；② `R` 在 `W` 提交前读出 `v=1`；③ `W` 完成 `8 ms` 提交并执行完 `DEL`；④ 原本 `1–2 ms` 的 `R` 反常卡顿超 `8–10 ms`，在 `DEL` 之后才执行 `SET key=1`。单主库下该窗口 `< 10 ms`，但生产仍须补齐三大缺口：缺口 A（同步 `DEL` 超时或进程崩溃漏删，第 4 章 CDC 兜底）、缺口 B（主从读写分离撑大窗口，第 2 章详拆）与 缺口 C（极端卡顿慢回填，第 3 章 Lease / `CAS` 清零）。

```bash
# 线上巡检：严禁业务缓存键出现 TTL == -1（永不过期），防止单次竞态演变为永久脏数据
$ redis-cli -h 10.0.12.8 -p 6379 --scan --pattern "item:detail:*" --count 1000 | \
  head -n 200 | xargs -n 1 -I {} sh -c 'ttl=$(redis-cli -h 10.0.12.8 ttl "{}"); \
  if [ "$ttl" -eq -1 ]; then echo "NO_TTL_RISK {}"; fi'
```

```go
// ❌ 错误：在事务提交前 DEL，8 ms 提交窗内并发读必将旧值回填常驻 3600 s
func UpdatePriceWrong(ctx context.Context, db *sql.DB, rdb *redis.Client, id, price int64) error {
    _ = rdb.Del(ctx, fmt.Sprintf("item:detail:%d", id)).Err()
    _, err := db.ExecContext(ctx, "UPDATE items SET price=?, version=version+1 WHERE id=?", price, id)
    return err
}

// ✅ 基线：数据库事务 COMMIT 落盘确认成功后，再执行快速 DEL（失败由第 4 章 CDC 异步兜底）
func UpdatePriceBaseline(ctx context.Context, db *sql.DB, rdb *redis.Client, id, price int64) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    if _, err := tx.ExecContext(ctx,
        "UPDATE items SET price=?, version=version+1 WHERE id=?", price, id); err != nil {
        _ = tx.Rollback()
        return err
    }
    if err := tx.Commit(); err != nil {
        return err
    }
    key := fmt.Sprintf("item:detail:%d", id)
    if err := rdb.Del(ctx, key).Err(); err != nil {
        log.Printf("WARN sync del failed key=%s err=%v, fallback to CDC", key, err)
    }
    return nil
}
```

## 第 2 章 · 主从读写分离放大镜与延迟双删破产算术：从 830 ms 抖动到 450 s 积压

一旦演进为「主库写、从库承接 Miss 回源读」的读写分离架构，单主下的 `< 10 ms` 微窗口立即恶化为无需客户端卡顿即可高频触发的脏写通道；硬编码 `sleep 500 ms` 延迟双删在真实复制积压前同样不堪一击。

### 2.1 【示意】读写分离放大效应与 `sleep 500 ms` 延迟双删破产算术

读写分离下，写线程 `W` 提交主库 `v=2` 并发送 `DEL key`，主动制造了下一次必现的 Cache Miss；紧随其后的读线程 `R` 无需撞上自然过期，只要在从库回放完成前去查从库，就会把从库旧值 `v=1` 重新 `SET` 进缓存常驻 `3600 s`。

民间常用的「延迟双删」（更主库 → 删缓存 → `sleep 500 ms` → 二次 `DEL`）赌的是「从库延迟永远 `< 500 ms` 且期间进程不重启」：

![主从延迟冲上 450 s 时，固定 500 ms 延迟双删彻底失效](assets/15-cache-db-consistency/fig-04.svg)

如上图三泳道时序所示，哪怕单次刷盘或重传抖动令从库在 `20–850 ms` 间出现 `830 ms` 复制延迟：写线程 `W` 在 `0–40 ms` 写主库 `v=2`，`40–540 ms` 执行 `sleep 500 ms`，于 `540 ms` 过早完成二次 `DEL`（`540–560 ms`）；而从库直到 `850 ms` 才追平 `v=2`，导致 `580–640 ms` 到达的读线程 `R` 在二次删除后查从库仍拿到 `v=1` 回填缓存，常驻 `3600 s`。

若遇大促突发流量，用 `tools/arith.py repl_lag` 复算主库 `8000 TPS` 突刺 `10 min`（`600 s`）、单线程从库回放 `2000 TPS`、突刺后回落至 `1000 TPS` 的积压过程（详见 [DATA-10](./10-mysql-pg-replication-ha.md)）：

```bash
$ python3 tools/arith.py repl_lag 8000 2000 10 1000
backlog 3,600,000 tx, lag at burst end 450 s, peak lag 1800 s at 40.0 min, catch-up 60.0 min after burst
```

$$\text{Backlog} = (8000 - 2000) \times 600 = 3{,}600{,}000\text{ tx}, \quad L_{\text{end}} = 600 \times \left(1 - \frac{2000}{8000}\right) = 450\text{ s}, \quad L_{\max} = 600 \times \left(\frac{8000}{2000} - 1\right) = 1800\text{ s}, \quad T_{\text{catchup}} = \frac{3{,}600{,}000}{2000 - 1000} = 60.0\text{ min}$$

洪峰结束时延迟已达 `450 s`，此后继续攀升，在第 `40.0 min` 到达峰值 `1800 s`，洪峰结束后还需 `60.0 min` 才能追平，`sleep 500 ms` 完全打空；同时同步休眠阻塞协程池，异步内存定时又会在滚动发版时丢任务，仅可作遗留系统临时过渡。

### 2.2 写后强读（Read-Your-Writes）路由屏障：GTID 位点等待与短期脏标

阻断主从脏回填的三道路由防线 [[11]](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html) [[19]](https://www.usenix.org/conference/osdi20/presentation/shi)：

1. **Miss 回源直走主库或强同步副本**：缓存已拦截 `99%+` 读流量，高一致域剩余 `< 1%` 的 Miss 回源直接查主库，物理切断滞后从库污染源。
2. **会话 `GTID / WAL LSN` 位点等待屏障**：必须用从库分担读流量时，写后携带提交位点在从库做 `50 ms` 有界等待，超时（返回 `1`）或全局延迟 `> 500 ms` 立即切回主库且禁写旧缓存 [[11]](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html)：

```sql
-- MySQL 8.0 从库有界等待 0.05 s（50 ms）：返回 0 代表已追平可安全回填；返回 1 超时则回退主库
SELECT WAIT_FOR_EXECUTED_GTID_SET('3e11fa47-71ca-11e1-9e33-c80aa9429562:1049281', 0.05) AS timeout_flag;

-- PostgreSQL 17 从库核验回放位点与延迟毫秒数（延迟 > 500 ms 自动摘除缓存回源资格）
SELECT pg_last_wal_replay_lsn() >= '0/18B4F290'::pg_lsn AS replay_done,
       EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) * 1000 AS replay_lag_ms;
```

3. **键级短期脏标粘滞与令牌透传边界**：公共商品页或跨微服务异步链路不便在全部读接口显式传递数据库 `GTID` 时，可在写主库删缓存同事务后顺带写短期路由标记 `SET item:dirty_route:42 1 PX 2000`；`2000 ms` 内任何命中该脏标的缓存未命中请求一律路由至主库，避免将滞后从库旧行写回缓存。而在用户写后立即跳转详情页的会话链路中，工程实践（如 Meta FlightTracker 按用户会话记录近期写入、读请求携带 RYW Ticket [[19]](https://www.usenix.org/conference/osdi20/presentation/shi)，思路相同）通常将主库刚提交的位点（`GTID` 或 WAL `LSN`）编码进轻量级响应头或会话 Cookie 透传至下游读服务：仅当从库当前已回放位点滞后于令牌携带的目标位点时，才触发有界等待或回退主库，从而让 `99%+` 已追平的普通读取继续安全走从库扩展吞吐，同时对刚发生写变更的单个会话严格兑现单调读与写后读语义。

## 第 3 章 · 并发回填的硬护栏：64 位 Lease 租约令牌、10 s 租约节流与 Lua 单调版本 CAS

即便消除主从滞后，单主下的 `< 10 ms` 慢回填微窗口与热键过期的「击穿惊群」仍在：只要缓存服务端对 `SET` 来者不拒，因 GC 或重传掉队的旧读线程随时能覆写新值 [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) [[5]](https://www.usenix.org/legacy/event/osdi10/tech/full_papers/Ports.pdf)。根治之道是赋予缓存服务端识别并拒写滞后请求的定序状态（租约令牌或单调版本号），与分布式存储 Fencing Token 同源（见 [DATA-07](./07-clock-lease-fencing.md)）。

### 3.1 Meta Memcache `lease-get / lease-set`：`64-bit` 令牌作废与 `10 s` 租约节流

Nishtala 等人在 NSDI 2013《Scaling Memcache at Facebook》中提出 Lease（租约）机制 [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)，在服务端维护轻量级未命中租约表，同时闭合滞后脏写与惊群：

![64 位 Lease 令牌与 10 s 节流同时阻断脏回填与惊群](assets/15-cache-db-consistency/fig-05.svg)

1. **首个 Miss 签发 `64-bit` 令牌（步骤 1）**：读线程 `R1` 调 `lease-get(k)` 未命中，Memcache 签发 `64` 位令牌 `L=901` 绑定键 `k`（类似原生 Memcached `gets / cas` 的 `64-bit` 乐观并发令牌 [[9]](https://github.com/memcached/memcached/blob/master/doc/protocol.txt)，但覆盖空键 Miss 状态）。
2. **`10 s` 租约签发窗口抑制惊群（步骤 2–3）**：Memcache 默认对同一键每 `10 s` 最多签发一枚令牌；在首个持牌者尚未回填（或崩溃超时）的 `10 s` 窗口内到达的并发读 `R2` 收到一个让客户端稍候重试的特殊通知（本文记作 `Hot-Miss`），客户端短暂等待后重读缓存；持有租约的 `R1` 通常几毫秒内就已写回，重读多半直接命中，避免并发穿透数据库。在 Meta 生产实测中，`10 s` 租约节流将缓存击穿时的数据库峰值查询从 `17k QPS` 压降至 `1.3k QPS` [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)。
3. **`delete` 即刻作废在途令牌（步骤 4–6）**：`R1` 查库拿到旧值 `v=1` 尚未回填时，写线程 `W` 提交 `v=2` 并发 `delete(k)`，Memcache 立即作废挂起令牌 `901`；滞后的 `R1` 随后调 `lease-set(k, v=1, L=901)` 因令牌失效被当场拒写，`< 10 ms` 竞态窗口清零。此外，当某台 Memcache 宿主机整机宕机导致其承载的热键集中失效时，若直接把流量切向新节点仍可能穿透源库；Meta 配套部署了仅占总容量约 `1%` 的备用 Gutter 池 [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)：客户端连不上主缓存节点时自动改查 Gutter，未命中则回源写入带短 `TTL` 的 Gutter 副本（无需显式 `delete` 路由），以短暂的秒级弱一致换取源库免遭整机故障引发的级联回源冲击。

### 3.2 Redis 生产落地护栏：数据库单调版本号 + `EVALSHA` Lua 原子 `CAS`

开源 Redis 无内置空键 `lease-get`，工程上等价的硬护栏是「数据库单调版本号 + Redis Lua 原子 `CAS`」（对齐 Uber CacheFront [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)、TxCache [[5]](https://www.usenix.org/legacy/event/osdi10/tech/full_papers/Ports.pdf) 与 HydroCache [[7]](https://dl.acm.org/doi/10.1145/3318464.3389710)）[[8]](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/)：

1. **避免用客户端物理时钟当版本**：容器本地时钟存在 NTP 回拨与偏斜（见 [DATA-07](./07-clock-lease-fencing.md)），应取业务表自增列 `version BIGINT`、存储引擎行级提交时间戳、PG `xmin` / WAL `LSN` 或 MySQL `GTID` 序号。
2. **软失效版本墓碑（`TOMB`）防物理 `DEL` 失忆与负缓存污染**：若写路径物理 `DEL` 抹掉键，Redis 便丢失当前最大 `ver` 记忆，随后晚到的旧读 `(v=1, ver=10)` 见键为 `nil` 仍会误回填。因此失效操作须写入带最新 `new_ver` 的短期墓碑，拦截一切 `ver <= cur_ver` 的慢回填；同理，为防止高频点查不存在的主键穿透源库而启用负缓存（Negative Caching）[[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/) 时，空行标记亦须赋予初始 `ver = 0` 与短 `TTL`（如 `30–60 s`），以便后续真实 `INSERT`（`ver >= 1`）通过同一套 `EVALSHA` 脚本原子覆盖负缓存条目：

```lua
-- cache_versioned_cas.lua：Hash 存储 { ver, state="VAL"|"TOMB", data }
-- KEYS[1]=业务键, ARGV[1]=new_ver, ARGV[2]="SET"|"DEL", ARGV[3]=payload, ARGV[4]=ttl_ms(含抖动)
local cur_ver = redis.call('HGET', KEYS[1], 'ver')
local new_ver = tonumber(ARGV[1])

if cur_ver and new_ver <= tonumber(cur_ver) then
    if ARGV[2] == 'DEL' and new_ver == tonumber(cur_ver) then
        redis.call('HMSET', KEYS[1], 'ver', new_ver, 'state', 'TOMB', 'data', '')
        redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]))
        return 1
    end
    return 0 -- 严格拦截 new_ver <= old_ver 的滞后旧值覆写
end

local st = (ARGV[2] == 'DEL') and 'TOMB' or 'VAL'
local val = (ARGV[2] == 'DEL') and '' or ARGV[3]
redis.call('HMSET', KEYS[1], 'ver', new_ver, 'state', st, 'data', val)
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]))
return 2
```

Redis 单线程原子执行 `EVALSHA` 校验 `new_ver > old_ver` [[8]](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/)，无论读线程卡顿多久或消息如何乱序，`ver` 严格单调递增。客户端侧同时标配进程内 `Singleflight` [[15]](https://pkg.go.dev/golang.org/x/sync/singleflight)：单实例 `200` 并发协程遇同键 Miss 仅放行 `1` 个回源（`50` 个 Pod 时，同一热键同一时刻至多 `50` 个回源查询在途，与入口 QPS 无关），回填仍必须过上述 Lua 版本 `CAS`。

## 第 4 章 · 写路径解耦：Binlog CDC 异步有序失效、死信隔离与 5 分钟准实时对账

同步 `tx.Commit() -> rdb.Del()` 在 Redis 切换或 Pod 崩溃时易有漏删，而在写接口内同步重试又会反噬业务连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。核心交易系统的解法是以数据库日志为唯一变更源，构建异步、单键保序、幂等的 CDC 缓存失效管道 [[13]](https://debezium.io/documentation/reference/stable/connectors/mysql.html) [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/) [[20]](https://netflixtechblog.com/delta-a-data-synchronization-and-enrichment-platform-e82c36a79aee)。

### 4.1 `ROW` 模式前后镜像捕获、主键 Hash 单分区保序与 `DLQ` 死信隔离

业务写服务提交本地事务（`WAL` 落盘）即返回成功，写路径对缓存同步耦合降为 `0`：

![CDC 按主键有序消费 Binlog 失效缓存，彻底解耦写路径](assets/15-cache-db-consistency/fig-06.svg)

对照上图四阶段，生产管道须守住四条工程红线：

1. **源库开启完整行镜像**：MySQL 设 `binlog_format = ROW` 与 `binlog_row_image = FULL` [[10]](https://dev.mysql.com/doc/refman/8.0/en/binary-log-formats.html) [[13]](https://debezium.io/documentation/reference/stable/connectors/mysql.html)（`STATEMENT` 范围更新无具体受影响主键，条件批量更新亦无法在无状态查询层预知命中的行集合 [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)）；当唯一索引维度变更（如换绑手机号）时，同时取 Before Image 与 After Image 双侧失效新旧键。PostgreSQL 须开 `wal_level = logical`，含非主键缓存维度表设 `REPLICA IDENTITY FULL` [[12]](https://www.postgresql.org/docs/17/logical-replication.html)。
2. **同主键 Hash 路由同一 Kafka 分区严格保序** [[13]](https://debezium.io/documentation/reference/stable/connectors/mysql.html) [[14]](https://kafka.apache.org/documentation/#producerconfigs)：按业务主键做 `murmur2(pk) % P` 分区，确保同一行的连续变更在单分区内按事务提交序串行消费，再由 Lua 版本 `CAS` 兜底重平衡重复投递。
3. **`3` 次退避重试后落死信队列（`DLQ`），防单键阻塞整分区**：正常端到端失效延迟 `p99 < 50 ms`；遇 Redis 超时做 `3` 次带抖动指数退避重试 [[17]](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)，仍失败立即携 `{pk, key, ver}` 写入 `DLQ` 并推进主消费位点，待缓存恢复后异步重放。
4. **准实时对账与影子读校验闭环自愈**：任何单向流管道都可能因新表漏配、连接器位点重置或短暂序列化缺陷残留尾差 [[6]](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/) [[13]](https://debezium.io/documentation/reference/stable/connectors/mysql.html)。工业界常用两类互补校验手段：其一是旁路影子读采样（如 Uber CacheFront 的 `Compare Cache` 模式 [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/) 与 Meta Polaris 一致性观测服务（收到失效事件后回查各缓存副本）[[6]](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/)），按小比例采样线上真实读请求并行查询缓存与存储引擎，若首次比对出现版本滞后或幽灵孤儿键，等待数秒跳过 CDC 在途飞行窗二次复核以区分正常异步延迟与真实常驻脏数据，将 `40M+ RPS` 线上读取一致性量化守护在 `99.99%`；其二是增量变更表扫描对账器，每 `5` 分钟扫描主库 `[now - 6 min, now - 1 min]` 窗口内发生更新行的 `(id, version)`（主动避开最近 `1 min` 在途同步窗口），用 Redis Pipeline 批量核对 `HMGET key ver state`，凡发现 `redis_ver < db_ver` 立即调用带 `db_ver` 的 Lua `DEL` 拔除并上报指标（稳态漂移率阈值 `< 0.01%`）。
5. **缓存分片与数据库分片正交解耦及节点快速熔断**：在超大规模集群中，还应避免将 Redis 哈希分片规则与底层数据库分片键做成一一同构映射 [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)——若某组 Redis 分片宕机，同构映射会让跌落的所有未命中流量 `100%` 集中冲击单组数据库分片；采用正交哈希种子打散后，单组缓存节点故障产生的回源请求可均匀摊平至后端全部分库节点，显著拓宽单点容灾裕度。同时客户端侧宜对每个缓存分片维护滑动时间窗错误率熔断器：按该节点滑动窗口内的错误数，按比例短路一部分发往它的缓存 `GET/SET`（配合回源限流直接查库），避免故障分片上的网络重试超时反向拖垮在线读请求尾延迟 [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)。

```yaml
# Debezium MySQL Connector 核心配置：捕获 ROW Binlog 并按主键定序路由 Kafka
name: mysql-inventory-cache-cdc
config:
  connector.class: io.debezium.connector.mysql.MySqlConnector
  database.include.list: trade_db
  table.include.list: trade_db.items,trade_db.accounts
  tombstones.on.delete: false
  key.converter: org.apache.kafka.connect.json.JsonConverter
  key.converter.schemas.enable: false
  topic.prefix: cdc_cache_inv
```

## 第 5 章 · 大规模失效回源洪峰算术、三种生产架构选型与工程案例复盘

治理脏缓存时若贸然全量清库、批量跑批引发百万级同刻 CDC `DEL` 或批量 `TTL` 同秒到期，微小的命中率滑坡就会演变为冲击主库的回源洪峰（衔接 [DATA-14](./14-redis-cache-anomalies.md)）。

### 5.1 【示意】失效风暴算术：命中率从 `99.5%` 跌至 `95.0%` 为何制造 `10.00x` 洪峰

设总入口读流量 `100,000 QPS`，稳态命中率 `99.5%`；单分片主库单查耗时 `8 ms`、`20` 连接池，安全承载水位 `2000 QPS`（池利用率 `80.0%`）。用 `tools/arith.py` 复算命中率跌至 `95.0%`（及冷启 `90.0%`）时的源库冲击：

```bash
$ python3 tools/arith.py cache_miss 100000 99.5 95.0 1
origin DB 500 -> 5000 QPS (10.00x load multiplier)

$ python3 tools/arith.py cache_miss 100000 99.5 90.0 1
origin DB 500 -> 10000 QPS (20.00x load multiplier)

$ python3 tools/arith.py cache_miss 100000 99.5 95.0 5
origin DB 500 -> 1400 QPS (2.80x load multiplier)

$ python3 tools/arith.py cache_miss 100000 99.5 95.0 10
origin DB 500 -> 950 QPS (1.90x load multiplier)

$ python3 tools/arith.py pool 2000 8 20
active 16.0, util 80.0%, Erlang-C 25.6%, queue wait 0.51 ms, total 8.51 ms
```

$$Q_{\text{db,0}} = Q_{\text{total}}(1 - h_0) = 500\text{ QPS}, \quad Q_{\text{db,spike}} = Q_{\text{db,0}} + \frac{Q_{\text{total}}(h_0 - h_1)}{J}$$

无抖动（$`J=1`$）跌 `4.5` 个百分点时，回源从 `500 QPS` 升至 `5000 QPS`（`10.00x`），是 `20` 连接池物理上限（`2500 QPS`）的 `2` 倍、安全水位 `2000 QPS` 的 `2.5` 倍，迅速占满连接池（见 [DATA-04](./04-pool-slowquery-overload.md)）。

![命中率从 99.5% 跌至 95.0% 会给源库制造 10 倍回源洪峰](assets/15-cache-db-consistency/fig-07.svg)

三项防雪崩准则：① 全量写入附加 `10%–20%` `TTL` 随机抖动（借用重试退避加抖动的同一思路 [[17]](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)）（如 `3600 + rand(0, 720)`；假设抖动把同批到期打散 $`J = 5\text{x} \sim 10\text{x}`$，回源降到 `1400 QPS` / `2.80x` 或 `950 QPS` / `1.90x`）；② 后台订正限速提交，超高热键由 CDC 带值做 Lua `CAS` 原地更新免 Miss；③ 重计算热键启用 VLDB XFetch 概率提前异步刷新 [[16]](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf)（当 $`t_{\text{now}} - \delta \beta \ln(\text{rand}) \ge t_{\text{expire}}`$ 时单请求异步重算续期）。

### 5.2 三种生产架构选型矩阵与公开工程案例

![CDC 加版本 CAS 兼顾低延迟与防乱序，社交图谱宜选写穿透缓存](assets/15-cache-db-consistency/fig-08.svg)

- **① `Cache-Aside + Lease`（读密集通用基线）** [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)：写 DB + `1` 次 `DEL`，靠 `64-bit` 令牌作废与 `10 s` 租约护栏防脏写与击穿，适合通用 KV 与配置读。
- **② `CDC + Lua 版本 CAS`（核心交易、商品库存与账户读首选）** [[13]](https://debezium.io/documentation/reference/stable/connectors/mysql.html) [[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)：写路径仅写 DB（`0` 耦合），靠主键单分区 CDC + `version` 单调递增 `CAS` 快速收敛。
- **③ `Write-Through 图缓存`（高扇出社交图谱专用）** [[2]](https://www.usenix.org/conference/atc13/technical-sessions/presentation/bronson)：以 Meta TAO 为代表，客户端读写全经缓存层，同分片写请求与 Miss 统一由分片 Leader 节点串行化写穿底层 MySQL 并异步失效 Follower 缓存，实现本区读已写 `0 ms`，专治高频边更新的社交关系流。

公开工程案例印证：① 【公开事故】Meta McSqueal + Lease + remote marker [[1]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)：跨地域复制下若主区 Web 直接远程删从区缓存，从区读会查到尚未复制落盘的旧从库并常驻；Meta 改在从区 MySQL 旁部署 McSqueal 解析本地已回放完成的 Binlog 就近发 `delete`，非主区发起的写入则先设 remote marker，让随后的 Miss 改查主区，以多一次跨区延迟换取更低的旧值回填概率。② 【公开事故】Uber Docstore CacheFront（`2024`）[[18]](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)：在无状态查询引擎侧结合点写同步失效与 Flux MySQL Binlog CDC 覆盖条件更新，用 `EVAL` Lua 脚本比对行级时间戳版本去重读写并发写入，配合 `Compare Cache` 影子读达成 `99.99%` 一致性并支撑超 `40M RPS` 读取；跨地域双活预热时仅跨区复制缓存 Key 而非 Value，由远端地域在未命中时查本区数据库回填以避免双复制流不一致，同时将 Redis 分片键与 Docstore 底层分片解耦正交，防止单组 Redis 故障集中冲击单一数据库分片。③ 【公开事故】GitHub 关系库拆分（`2019–2021`） [[21]](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-scale/)：用 schema domain 做虚拟分区并以 SQL linter 守住跨域查询边界，再借 Vitess 垂直拆分与自研 write-cutover（靠 ProxySQL 快速切换路由）把成组的表迁出 `mysql1`，2021 年这些主机的负载减半。

## 第 6 章 · Runbook：缓存脏数据常驻、CDC 失效积压与回源打满 12 步应急清单

接警后切勿盲敲 `FLUSHALL`（会立即制造 `20.00x` 洪峰冲击主库），按 `5` 分钟三路决策树与 12 步清单定界止血：

![缓存脏读与回源打满按复制延迟、CDC 积压与热键三路定界](assets/15-cache-db-consistency/fig-09.svg)

- [ ] **1. 单键取证核查 `TTL` 与版本差**：并行查主库 `SELECT id, version FROM tbl WHERE id=?` 与 Redis `TTL <key>`、`HGETALL <key>`。阈值：`TTL==-1` 数为 `0`；`redis_ver < db_ver` 超 `60 s` 定性为失效漏损。动作：调带 `db_ver` 的 Lua `DEL` 单点清理并追查写入方。
- [ ] **2. 封杀裸双写与先删后更违规代码**：检索近期发布是否含提交前 `DEL` 或无版本裸 `SET`。阈值：非 `CAS` 覆写代码数为 `0`。动作：回滚违规变更，统一收敛至事务 `COMMIT` 后失效 + Lua `new_ver > old_ver`。
- [ ] **3. 拦截滞后从库脏回填**：查 `Seconds_Behind_Source` 或 `pg_last_xact_replay_timestamp()`。阈值：缓存回源从库延迟 `< 500 ms`（见 [DATA-10](./10-mysql-pg-replication-ha.md)）。动作：延迟 `> 500 ms`（如抖动 `830 ms` 或积压 `450 s`）立即将 Miss 回源切回主库，废除 `sleep 500 ms` 双删。
- [ ] **4. 校验写后强读位点屏障**：监控 `WAIT_FOR_EXECUTED_GTID_SET(..., 0.05)` 超时回退率。阈值：写后强读旧值率为 `0`，等待 `<= 50 ms`。动作：从库积压期调高主库直读占比并启用主库限流保护。
- [ ] **5. 核验日志格式与前后镜像**：查 MySQL `@@binlog_format, @@binlog_row_image`（PG 查 `relreplident`）。阈值：必为 `ROW` + `FULL`（PG 非主键缓存表为 `REPLICA IDENTITY FULL`）。动作：修正配置并补扫窗口内旧唯一键。
- [ ] **6. 压降 CDC 失效积压**：用 `kafka-consumer-groups.sh --describe` 查 `LAG` 与端到端耗时。阈值：稳态 `p99 < 50 ms`，红线 `<= 1 s`。动作：`> 1 s` 时扩容分区与消费者（靠 Lua 版本 `CAS` 防扩容乱序），限速上游跑批 SQL。
- [ ] **7. 审计同主键单分区保序**：抽检同主键多条 Binlog 事件的 Kafka `Partition` 编号。阈值：跨分区乱序为 `0`。动作：修正 Message Key 提取规则，强制按主键做 `murmur2` 哈希。
- [ ] **8. 重放 `DLQ` 死信队列**：监控 `3` 次退避失败入 `DLQ` 速率与 Redis 分片超时。阈值：稳态 `DLQ` 增量为 `0`。动作：Redis 分片恢复后限速幂等重放 `DLQ` 并触发 `5` 分钟对账。
- [ ] **9. 守护 `5` 分钟准实时对账闭环**：巡检 `[now-6m, now-1m]` 增量对账耗时与 `mismatch` 数。阈值：周期 `<= 5 min`，漂移率 `< 0.01%`。动作：漂移突增时按表与操作类型定位漏配链路。
- [ ] **10. 打散批量过期防 `10.00x` 回源雪崩**：用 `arith.py cache_miss` 核算命中率下跌缺口。阈值：源库回源 `<= 2000 QPS`（池利用率 `<= 80%`）。动作：全量注入 `10%–20%` `TTL` 随机抖动，紧急期开微陈旧兜底保主库。
- [ ] **11. 抑制单热 Key 失效击穿**：查 `redis-cli --hotkeys` 与 Top Miss 键。阈值：单键每 Pod 回源并发 `<= 1`。动作：开启进程内 `Singleflight` 与 `10 s` Lease 租约节流或 XFetch 提前刷新。
- [ ] **12. 大面积脏缓存限速渐进清洗**：遇代码缺陷致百万键脏污染时。阈值：清洗新增回源 `<= 500 QPS`。动作：升缓存命名空间版本或 `SCAN` + `1000 keys/s` 限速写高版本墓碑平滑淘汰。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：理解 `1–2 ms` MVCC 快照读穿插进 `8 ms` WAL `fsync` 写窗口的底层机制。
- 📎 [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：复算 `10.00x` 回源洪峰（`500 -> 5000 QPS`）突破 `2000 QPS` 安全水位占满连接池的排队拐点。
- 📎 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：对照 Fencing Token 与 `64-bit` Lease 及单调 `version` 为何不应依赖客户端物理时钟。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：对比 Outbox 与 Binlog CDC 缓存失效在日志捕获、死信隔离与实时对账上的同构设计。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) 与 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：推导主从 `450 s` 积压追赶算术、GTID 屏障与跨区 McSqueal 回放后失效。
- 📎 [DATA-14｜缓存与流存储｜内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移](./14-redis-cache-anomalies.md) 与 [DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md)：衔接 Redis 单线程 Lua 边界及 CDC 下游 Kafka 分区保序与积压追赶。

## 参考文献

[1] Rajesh Nishtala, Hans Fugal, Steven Grimm, Marc Kwiatkowski et al. Scaling Memcache at Facebook (USENIX NSDI, 2013) [https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)

[2] Nathan Bronson, Zach Amsden, George Cabrera, Prasad Chakka et al. TAO: Facebook's Distributed Data Store for the Social Graph (USENIX ATC, 2013) [https://www.usenix.org/conference/atc13/technical-sessions/presentation/bronson](https://www.usenix.org/conference/atc13/technical-sessions/presentation/bronson)

[3] Martin Kleppmann. Designing Data-Intensive Applications (O'Reilly Media, 2017) [https://dataintensive.net/](https://dataintensive.net/)

[4] Shahram Ghandeharizadeh & Jason Yap. Cache Augmented Database Management Systems (ACM SIGMOD DBSocial, 2013) [https://dl.acm.org/doi/10.1145/2484702.2484709](https://dl.acm.org/doi/10.1145/2484702.2484709)

[5] Dan R. K. Ports, Austin T. Clements, Irene Zhang, Samuel Madden & Barbara Liskov. Transactional Consistency and Automatic Management in an Application Data Cache (USENIX OSDI, 2010) [https://www.usenix.org/legacy/event/osdi10/tech/full_papers/Ports.pdf](https://www.usenix.org/legacy/event/osdi10/tech/full_papers/Ports.pdf)

[6] Lu Pan. Cache made consistent (Meta Engineering Blog, 2022-06-08) [https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/)

[7] Chenggang Wu, Vikram Sreekanti & Joseph M. Hellerstein. Transactional Causal Consistency for Serverless Computing (ACM SIGMOD, 2020) [https://dl.acm.org/doi/10.1145/3318464.3389710](https://dl.acm.org/doi/10.1145/3318464.3389710)

[8] Redis Documentation. Scripting with Lua (2024) [https://redis.io/docs/latest/develop/interact/programmability/eval-intro/](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/)

[9] Memcached Project. Memcached protocol (doc/protocol.txt): `gets` and `cas` [https://github.com/memcached/memcached/blob/master/doc/protocol.txt](https://github.com/memcached/memcached/blob/master/doc/protocol.txt)

[10] MySQL 8.0 Reference Manual. Binary Logging Formats (2024) [https://dev.mysql.com/doc/refman/8.0/en/binary-log-formats.html](https://dev.mysql.com/doc/refman/8.0/en/binary-log-formats.html)

[11] MySQL 8.0 Reference Manual. GTID Functions (2024) [https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html)

[12] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Chapter 29 Logical Replication (2024) [https://www.postgresql.org/docs/17/logical-replication.html](https://www.postgresql.org/docs/17/logical-replication.html)

[13] Debezium Project. Debezium Connector for MySQL (2024) [https://debezium.io/documentation/reference/stable/connectors/mysql.html](https://debezium.io/documentation/reference/stable/connectors/mysql.html)

[14] Apache Kafka Documentation. Producer Configurations (2024) [https://kafka.apache.org/documentation/#producerconfigs](https://kafka.apache.org/documentation/#producerconfigs)

[15] Go Authors. Package `golang.org/x/sync/singleflight` (2024) [https://pkg.go.dev/golang.org/x/sync/singleflight](https://pkg.go.dev/golang.org/x/sync/singleflight)

[16] Andrea Vattani, Flavio Chierichetti & Keegan Lowenstein. Optimal Probabilistic Cache Stampede Prevention (PVLDB, Vol. 8, No. 8, 2015) [https://www.vldb.org/pvldb/vol8/p886-vattani.pdf](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf)

[17] Marc Brooker. Exponential Backoff And Jitter (AWS Architecture Blog, 2015) [https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)

[18] Preetham Narayanareddy, Eli Pozniansky, Zurab Kutsia, Afshin Salek & Piyush Patel. How Uber Serves Over 40 Million Reads Per Second from Online Storage Using an Integrated Cache (Uber Blog, 2024-02-15) [https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/](https://web.archive.org/web/20240224233132/https://www.uber.com/blog/how-uber-serves-over-40-million-reads-per-second-using-an-integrated-cache/)

[19] Xiao Shi, Scott Pruett, Kevin Doherty et al. FlightTracker: Consistency across Read-Optimized Online Stores at Facebook (USENIX OSDI, 2020) [https://www.usenix.org/conference/osdi20/presentation/shi](https://www.usenix.org/conference/osdi20/presentation/shi)

[20] Netflix Technology Blog. Delta: A Data Synchronization and Enrichment Platform (Netflix TechBlog, 2019) [https://netflixtechblog.com/delta-a-data-synchronization-and-enrichment-platform-e82c36a79aee](https://netflixtechblog.com/delta-a-data-synchronization-and-enrichment-platform-e82c36a79aee)

[21] Thomas Maurer. Partitioning GitHub's Relational Databases to Handle Scale (GitHub Blog, 2021) [https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-scale/](https://github.blog/engineering/infrastructure/partitioning-githubs-relational-databases-scale/)


---

上一篇：[DATA-14｜缓存与流存储｜内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移](./14-redis-cache-anomalies.md) · [目录](./README.md) · 下一篇：[DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md)