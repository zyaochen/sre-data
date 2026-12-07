# DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断

> **一句话**：把数据库 `max_connections` 调到 `5,000` 并不能增加真实吞吐，反而会在慢查询突袭或计划跳变时，把数千会话推入锁争用、上下文切换与重试放大的亚稳态过载——唯有按 Little 定律收敛物理连接池、以事务级复用隔离前端洪峰、靠多列统计与 Hints 控制基数估算偏差，并配齐服务端硬超时与 SQL 指纹熔断，才能在局部过载下保住核心读写。
>
> 🎯 **这篇文档解决什么问题**：线上数据库过载常见的三类误操作是——见连接池耗尽就盲目上调 `max_connections` 或扩容客户端池，把主库 CPU 推进 `100%` 系统态锁自旋；没发版没涨流量，一条 `5 ms` 核心 SQL 凌晨突变 `45 s`，却看不懂统计失真与绑定变量窥探如何诱发嵌套循环退化；只在微服务侧配 `1000 ms` 超时与 `3` 次重试而漏配服务端硬超时，任由无人接收的幽灵查询占满连接池。本篇从排队论算术、CBO 代价模型到代理层限流卸载，建立全链路容量边界与过载护栏。
>
> 使用方式：第 1 章用 Little 定律、Erlang-C 与 USL 核算黄金池容量及事务级复用边界；第 2 章剖析 CBO 基数估算与四类统计失真；第 3 章给出直方图、多列统计与 Hints 固化实操；第 4 章推导亚稳态失效循环、双端超时与 SQL 指纹熔断算例；第 5 章复盘 GitHub、Figma 与 Cloudflare 三起故障与演进案例。线上应急请直翻第 6 章执行 12 步止血清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **数据库连接池并非越大越快，`32` 连接池跨过 `85%` 利用率拐点后排队延迟陡增**。按 Little 定律 $`L = \lambda W`$ [[1]](https://doi.org/10.1287/opre.9.3.383)，`4000 QPS` × `5.0 ms` 稳态仅占 `20.0` 连接；`32` 连接池在利用率 `62.5%` 时排队 `0.00 ms`，耗时微增至 `7.9 ms`（利用率 `98.8%`）时排队升至 `18.12 ms`、总耗时 `26.02 ms`。物理主库并发池应控在 `2 × CPU 核`（`32–64` 连接）[[2]](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing)。
- **微服务扩容直连易撞连接墙，应用事务级复用将 `5000` 前端并发收敛至 `64` 后端连接**。`100 Pod × 每实例 50 连接` 向主库灌入 `5,000` 常驻会话，PostgreSQL 构建快照时遍历 `ProcArray` 的开销会拖慢活跃连接（Andres Freund 在 PostgreSQL 12 上测得：偶发查询的连接从 `100` 涨到 `5,000`，单个活跃连接 TPS 跌约 `66%`，`48` 个活跃连接的总 TPS 跌约 `33%`；PostgreSQL 14 已改进快照扩展性）[[4]](https://www.citusdata.com/blog/2020/10/08/analyzing-connection-scalability/)。PgBouncer `transaction` 池与 ProxySQL Multiplexing 可把 `5,000–20,000` 前端连接压入 `32–64` 物理连接 [[5]](https://www.pgbouncer.org/config.html) [[23]](https://proxysql.com/documentation/multiplexing/)。
- **多数无预兆慢 SQL 源于基数低估万倍，诱发 `Nested Loop` 百万次随机回表**。多列强相关误按 `0.01×0.01` 连乘、空表 `0` 行旧快照或绑定变量首参窥探，会将真实 `500,000` 行误估为 `50` 行 [[8]](https://www.vldb.org/pvldb/vol9/p204-leis.pdf)，使耗时从 `5 ms` 升至 `45 s`。治本靠 `CREATE STATISTICS` 与直方图 [[10]](https://www.postgresql.org/docs/17/planner-stats.html) [[13]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-statistics.html)，急救靠 `pg_hint_plan` 或 Optimizer Hints [[12]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html) [[14]](https://pg-hint-plan.readthedocs.io/en/latest/)。
- **只设客户端超时不杀服务端查询，叠加无退避重试会把主库锁在亚稳态循环**。上游等满 `1000 ms` 断开并连发 `3` 次重试时，`3000 ms` 幽灵旧查询仍在消耗 CPU，外部流量降至 `30%` 仍维持 `100%` CPU 饱和（示意场景，亚稳态机制见 [[15]](https://dl.acm.org/doi/10.1145/3458336.3465286)）。应对齐阶梯超时：`connectionTimeout 250ms` < 服务端 `statement_timeout 800ms` [[18]](https://www.postgresql.org/docs/17/runtime-config-client.html) < 上游 `1000 ms`。
- **缩池、硬超时与代理层 SQL 指纹熔断组合，在慢查询洪峰示意算例中守住 `99.4%` 成功率**。在代理层按 `digest` 拦截或改道毒性慢查询 [[6]](https://proxysql.com/documentation/main-runtime/)，在存储节点网关按负载指标与查询优先级拒绝低优先级查询 [[19]](https://vitess.io/docs/24.0/reference/features/query-throttler/)，超载时快速报错，可将影响范围拦在引擎门外。

本文对应全书四个数据维度中的吞吐与放大（连接池排队、随机回表读放大、重试放大）与持久与事务（行锁与间隙锁阻塞链、悬挂事务回收，见 [DATA-02](./02-mvcc-locks-isolation.md)），同时衔接后台回收毛刺（见 [DATA-03](./03-compaction-gc-stall.md)）并支撑复制与共识、分片与恢复层的切换防雪崩与在线 DDL 锁治理（见 [DATA-10](./10-mysql-pg-replication-ha.md)、[DATA-11](./11-sharding-online-ddl.md)）。

![一条 SQL 从客户端连接池到存储锁等待，五层任一饱和皆可雪崩](assets/04-pool-slowquery-overload/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 连接池算术与事务复用 | 池配多大最优？`5,000` 前端并发如何安全入库？ | Little 定律、Erlang-C、USL、事务级池化 | `arith.py pool`、`SHOW POOLS`、Thread Pool |
| 第 2 章 · CBO 代价与统计失真 | 没改代码没涨流量，为何 `5 ms` 查询突变 `45 s`？ | System R 代价方程、独立性假设、首参窥探 | `EXPLAIN (ANALYZE, BUFFERS)`、`pg_stats` |
| 第 3 章 · 计划跳变止血与固化 | 如何免发版秒级纠偏错误执行计划？ | 多列扩展统计、等高直方图、计划基线 Hints | `CREATE STATISTICS`、`pg_hint_plan`、ProxySQL |
| 第 4 章 · 亚稳态过载与熔断卸载 | 为何流量降了 DB 仍 `100%` 饱和？如何隔离慢 SQL？ | 亚稳态反馈环、双端硬超时、`digest` 限流 | `statement_timeout`、Retry Budget、VTTablet |
| 第 5–6 章 · 案例复盘与 Runbook | 连接打满或 CPU 冲顶时，前 `5` 分钟按什么顺序止血？ | 三起故障与演进复盘、12 步分流排障决策树 | `pg_stat_activity`、`performance_schema` |

## 第 1 章 · 连接池容量算术与代理复用：Little 定律、Erlang-C 拐点与事务级池化

遇到客户端抛出 `Connection is not available, request timed out after 250ms`，若盲目将应用 `maximumPoolSize` 翻倍并把数据库 `max_connections` 改到 `5,000`，在物理核数不变的前提下只会把局部排队升级为全库吞吐退化。

### 1.1 为什么放任连接数涨到数千反而拖低主库有效吞吐

每个活跃物理连接背后都绑定着内核调度实体、私有内存与全局锁竞争：

1. **进程私有内存开销**：PostgreSQL 采用每连接一进程（Process-per-Connection），单条连接的常驻内存开销在启用 `huge_pages` 等合理配置下低于 `2 MiB`，Andres Freund 据此认为内存不是连接扩展的主要瓶颈；但长连接逐个访问大量表后，系统表缓存（Relcache / Catcache）会持续膨胀（他用 `10` 万张表测到约 `593 MB`）[[4]](https://www.citusdata.com/blog/2020/10/08/analyzing-connection-scalability/)；若 `5,000` 连接并发触发排序或哈希连接，多倍 `work_mem`（如 `5,000 × 16 MiB ≈ 78 GiB`）极易唤醒 OOM Killer。
2. **快照与轻量锁（LWLock）争用**：Andres Freund 在 PostgreSQL 12 上实测 [[4]](https://www.citusdata.com/blog/2020/10/08/analyzing-connection-scalability/)，瓶颈集中在 `GetSnapshotData()` 构建快照时遍历全局 `ProcArray`：偶发查询的连接从 `100` 涨到 `5,000` 时，单个活跃连接的 TPS 从 `29,074` 跌到 `9,807`（约 `−66%`），`48` 个活跃连接的总 TPS 跌约 `33%`；PostgreSQL 14 已针对快照扩展性做了改进。
3. **上下文切换墙与通用可扩展性定律（USL）**：`16` 核机器上千级活跃线程争抢 CPU 会冲刷 L1/L2 缓存（见 [`SRE-System` SYS-02](https://zyaochen.github.io/sre-system/)）。Neil Gunther 的 USL 公式刻画了这一吞吐倒挂 [[3]](https://doi.org/10.1007/978-3-540-31010-5)：

$$C(N) = \frac{N}{1 + \alpha (N - 1) + \beta N (N - 1)}$$

其中 $`\alpha`$ 为串行排队项，$`\beta`$ 为多核缓存一致性与自旋锁回退项。跨过最优并发点 $`N_{\text{opt}} = \lfloor \sqrt{(1 - \alpha)/\beta} \rfloor`$ 后吞吐单调下跌。PostgreSQL 与 HikariCP 给出的黄金池经验准则为 [[2]](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing)：

$$c_{\text{golden}} = (\text{CPU 物理核数} \times 2) + \text{有效磁盘并发度}$$

对 NVMe SSD 承载的 `16–32` 核 OLTP 主库，黄金物理连接池仅 `32–64` 条 [[2]](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing)。MySQL Enterprise Thread Pool（Enterprise Edition 商业版插件）同样将前端数千会话收敛至核数级 Worker 线程组，阻断千级线程冲入 InnoDB 争锁 [[7]](https://dev.mysql.com/doc/refman/8.0/en/thread-pool.html)。

### 1.2 Little 定律与 Erlang-C 排队拐点：`32` 连接池跨过 `85%` 利用率后的排队陡增

主库连接池容量与排队延迟由两条排队论公式严格锁定。第一条是 Little 定律 [[1]](https://doi.org/10.1287/opre.9.3.383)：稳态平均活跃连接数 $`a`$ 等于请求到达率 $`\lambda`$（QPS）乘以单条 SQL 库内平均净耗时 $`W_s`$（秒）：

$$a = \lambda \times W_s, \qquad \rho = \frac{a}{c} = \frac{\lambda \times W_s}{c}$$

例如峰值 $`\lambda = 4000\text{ QPS}`$、净耗时 $`W_s = 5.0\text{ ms}`$，稳态活跃连接仅 $`a = 4000 \times 0.005 = 20.0`$ 条；配 $`c = 32`$ 连接池时利用率 $`\rho = 62.5\%`$。

第二条是 M/M/c 排队模型的 Erlang-C 公式（对应 `tools/arith.py pool`）：泊松到达下全池 $`c`$ 槽占满需排队的概率 $`C(c, a)`$ 与排队均值 $`W_q`$ 为：

$$C(c, a) = \frac{\frac{a^c}{c! (1 - \rho)}}{\sum_{k=0}^{c-1} \frac{a^k}{k!} + \frac{a^c}{c! (1 - \rho)}}, \qquad W_q = \frac{C(c, a) \times W_s}{c (1 - \rho)}, \qquad W_{\text{total}} = W_s + W_q$$

受分母 $`(1 - \rho)`$ 支配，池利用率跨过 `85%` 拐点后排队按 $`1/(1-\rho)`$ 双曲式陡增（不是指数增长）。用 `tools/arith.py pool` 复算 `4000 QPS`、`32` 连接池在七档净耗时下的响应延迟：

```bash
$ for ms in 3.0 5.0 6.5 7.0 7.5 7.8 7.9; do
    printf "service=%s ms -> " "$ms"
    python3 tools/arith.py pool 4000 "$ms" 32
  done
service=3.0 ms -> active 12.0, util 37.5%, Erlang-C 0.0%, queue wait 0.00 ms, total 3.00 ms
service=5.0 ms -> active 20.0, util 62.5%, Erlang-C 0.9%, queue wait 0.00 ms, total 5.00 ms
service=6.5 ms -> active 26.0, util 81.2%, Erlang-C 18.7%, queue wait 0.20 ms, total 6.70 ms
service=7.0 ms -> active 28.0, util 87.5%, Erlang-C 36.3%, queue wait 0.64 ms, total 7.64 ms
service=7.5 ms -> active 30.0, util 93.8%, Erlang-C 63.0%, queue wait 2.36 ms, total 9.86 ms
service=7.8 ms -> active 31.2, util 97.5%, Erlang-C 83.9%, queue wait 8.18 ms, total 15.98 ms
service=7.9 ms -> active 31.6, util 98.8%, Erlang-C 91.7%, queue wait 18.12 ms, total 26.02 ms
```

![32 连接池在利用率跨过 85% 拐点后，排队等待急剧陡增](assets/04-pool-slowquery-overload/fig-02.svg)

从 `3.0 ms`（`37.5%`）升至 `6.5 ms`（`81.2%`），排队仅 `0.20 ms`；跨过 `85%` 后，从 `7.0 ms`（`87.5%`，排队 `0.64 ms`）、`7.5 ms`（`93.8%`，排队 `2.36 ms`）、`7.8 ms`（`97.5%`，排队 `8.18 ms`）到 `7.9 ms`（`98.8%`），满池排队概率达 `91.7%`，池外空等 `18.12 ms`、总耗时升至 `26.02 ms`；一旦触及 `8.0 ms`（$`\rho = 100\%`$）队列便迅速突破 `connectionTimeout = 250 ms`。由此得出两条容量准则：日常峰值池利用率应压在 `60%–75%` 以内；切勿在 `BEGIN ... COMMIT` 事务块内夹杂外部 RPC 调用（夹一次 `50 ms` RPC 会令 $`W_s`$ 涨到原来的 `11` 倍（`55 ms`），`4000 QPS` 并发需求从 `20.0` 升至 `220.0` 迅速占满连接池）。

### 1.3 事务级连接复用（Transaction Pooling）：将 `5,000` 前端并发收敛至 `64` 条后端连接

微服务弹性扩容至 `100` 个 Pod、每实例配 `50` 连接即产生 `5,000` 前端并发（扩至 `400` Pod 达 `20,000`）。要在前端实例与后端 `32–64` 黄金池之间架桥，需要引入事务级连接复用代理（PgBouncer / ProxySQL / Vitess VTGate）[[5]](https://www.pgbouncer.org/config.html) [[6]](https://proxysql.com/documentation/main-runtime/)。

![事务级连接复用将 5000 客户端并发收敛至 64 条后端物理连接](assets/04-pool-slowquery-overload/fig-03.svg)

- **① 微服务大池直连**：`100 Pod × 每实例 50 连接` 在主库常驻 `5,000` 连接，扩容即易触发千级争锁过载。
- **② Session 会话复用**：按客户端生命周期绑定后端连接，仅省握手，主库仍需数千闲置连接兜底 [[5]](https://www.pgbouncer.org/config.html)。
- **③ Transaction 事务级复用（生产推荐）**：前端承载 `5,000–20,000` 轻量连接，后端仅维持 `32–64` 黄金池（契合 `2×CPU` 核）[[5]](https://www.pgbouncer.org/config.html)。代理仅在事务执行的几毫秒间借出后端连接，`COMMIT`/`ROLLBACK` 即刻归还。

启用 Transaction 复用需遵守两条协议边界 [[5]](https://www.pgbouncer.org/config.html) [[23]](https://proxysql.com/documentation/multiplexing/)：一是避免跨事务状态（不用会话级 `SET`、跨事务临时表、会话级 `pg_advisory_lock`；设置用户变量或 `GET_LOCK()` 会触发 ProxySQL `Multiplexing disabled` 退化锁住连接，应改用事务内 `SET LOCAL`）；二是开启协议级预编译映射（PgBouncer `1.21+` 把 `max_prepared_statements` 设为非零即可在 `transaction` 池下透明改写协议级命名预编译语句，`1.24` 起默认 `200`；SQL 级 `PREPARE` / `EXECUTE` 仍原样转发、不在支持范围 [[5]](https://www.pgbouncer.org/config.html)）。

```sql
-- PgBouncer 管理库 (psql -p 6432 pgbouncer) 核查等待队列与后端利用率
SHOW POOLS;
-- 盯紧 cl_waiting (排队客户端数，>0 即饱和) 与 sv_active / default_pool_size 及 maxwait

-- ProxySQL 管理端 (P6032) 核查后端池活跃连接与延迟
SELECT hostgroup, srv_host, status, ConnUsed, ConnFree, Queries, Latency_us
FROM stats_mysql_connection_pool;
```

## 第 2 章 · 查询优化器（CBO）代价模型与四类统计失真机理

即便将物理连接池收敛至 `64` 条，只要库内 SQL 耗时从 `5 ms` 跳变至 `45 s`，`64` 个连接槽也会在 `16 ms` 内被全部占满。线上稳定运行半年的核心查询为何在凌晨突然出现万倍退化？根源在于基于代价的查询优化器（CBO）基数估算偏差。

### 2.1 System R 代价方程与基数估算坍塌：为什么优化器宁选百万次随机回表

自 Selinger 等人在 System R 确立现代 CBO 范式以来 [[9]](https://dl.acm.org/doi/10.1145/582095.582099)，优化器按逻辑重写 → 基数估算（预测算子输出行数）→ I/O 与 CPU 代价动态规划搜索生成物理执行树。PostgreSQL 扫描算子的代价按下式累加 [[27]](https://www.postgresql.org/docs/17/using-explain.html)：

$$\text{Cost} = N_{\text{seq\_page}} \times \text{seq\_page\_cost} + N_{\text{rand\_page}} \times \text{random\_page\_cost} + N_{\text{tuples}} \times \text{cpu\_tuple\_cost}$$

这里有两重陷阱：其一，PostgreSQL 默认 `random_page_cost = 4.0` 源自机械盘时代，NVMe SSD 环境宜调至 `1.1` 并设 `effective_cache_size` 为内存的 `70%`（MySQL 8.0 则在 `mysql.engine_cost` 中区分缓冲池页 `0.25` 与落盘页 `1.0` [[24]](https://dev.mysql.com/doc/refman/8.0/en/cost-model.html)）；其二，Leis 等人在 VLDB 论文 *How Good Are Query Optimizers, Really?* 中实证指出 [[8]](https://www.vldb.org/pvldb/vol9/p204-leis.pdf)，慢查询退化绝大多数源于基数严重低估，多表连接误差常放大 `1,000–10,000` 倍。一旦把真实 `500,000` 行误估为 `50` 行，优化器算出的 `Nested Loop` 代价远低于 `Hash Join`，执行期便在内表 B+Tree 上触发百万次随机回表与 Buffer Latch 争用。

### 2.2 四类典型统计失真源：从 `500,000` 行误判为 `50` 行到耗时升至 `45 s`

![统计信息失真经基数误判放大万倍，诱发嵌套循环全表级灾难](assets/04-pool-slowquery-overload/fig-04.svg)

1. **长尾幂律倾斜大租户**：PostgreSQL 默认 `default_statistics_target = 100` 仅抽样 `30,000` 行，维护 Top `100` 高频值（MCV）与 `100` 桶等频直方图 [[10]](https://www.postgresql.org/docs/17/planner-stats.html)；排名第 `105` 的次头部大租户一旦漏出 MCV，即按长尾均值平坦分摊。MySQL InnoDB 默认 `innodb_stats_persistent_sample_pages = 20` 随机采样 `20` 个索引页 [[25]](https://dev.mysql.com/doc/refman/8.0/en/innodb-persistent-stats.html)，倾斜大表自动重算时基数容易产生大幅波动。
2. **多列强相关条件**：优化器默认只存单列统计，对多列过滤直接套用独立连乘假设 [[8]](https://www.vldb.org/pvldb/vol9/p204-leis.pdf) [[10]](https://www.postgresql.org/docs/17/planner-stats.html)：

   $$\hat{P}(A \land B) = P(A) \times P(B)$$

   在 `50,000,000` 行流水中，强绑定的 `tenant_id = 8801`（占 `1%`）与 `app_id = 'checkout_v2'`（占 `1%`）真实交集为 `500,000` 行，独立假设却按 `0.01×0.01 = 0.0001` 算出 `5,000` 行；再叠一列相关状态条件（`0.01`）即坍塌至 `50` 行，低估整整 `10,000` 倍（万倍）。
3. **空表或新分区突发灌入数据**：零点切新分区或 `TRUNCATE` 后秒级灌入数十万行时，后台 `autovacuum` 尚未运行 `ANALYZE`，新表或新分区还没有列统计，`pg_class.reltuples` 也停在旧值（如 `0`）；规划器虽会按当前物理页数缩放行数 [[10]](https://www.postgresql.org/docs/17/planner-stats.html)，但列分布与多列相关性只能按默认选择率估算，关联查询容易误选 `Nested Loop`。
4. **绑定变量首参窥探与 `LIMIT` 排序索引诱导**：PostgreSQL 预编译语句前 `5` 次执行用定制计划（Custom Plan），随后生成通用计划（Generic Plan），若其估算代价没有明显高于前 `5` 次定制计划的均值，后续执行便改用通用计划 [[11]](https://www.postgresql.org/docs/17/sql-prepare.html)，小客户首查会污染大客户后续执行。而 `WHERE tenant_id = $1 AND status = 'OPEN' ORDER BY id DESC LIMIT 20` 更易诱导优化器为省掉 `Sort` 弃用过滤索引、改扫主键索引倒序凑齐 `20` 行——遇冷门租户便扫描千万级无关行，耗时从 `5 ms` 升至 `45 s` 拖慢全库。

### 2.3 【示意】线上现场解剖：`EXPLAIN (ANALYZE, BUFFERS)` 读图准则

排查跳变切忌只看裸 `EXPLAIN` 静态预测，应在只读或 `BEGIN ... ROLLBACK` 保护下提取估算 `rows` 与实测 `actual rows` 倍率差及 `Buffers` 物理读页数 [[10]](https://www.postgresql.org/docs/17/planner-stats.html)：

```sql
EXPLAIN (ANALYZE, BUFFERS, SETTINGS)
SELECT o.order_id, o.amount, i.sku_id
FROM orders o JOIN order_items i ON o.order_id = i.order_id
WHERE o.tenant_id = 8801 AND o.app_id = 'checkout_v2' AND o.state = 'PENDING';
```

```text
Nested Loop  (cost=1.14..468.25 rows=65 width=36) (actual time=0.082..44892.410 rows=612400 loops=1)
  Buffers: shared hit=1189420 read=312650
  ->  Index Scan using idx_orders_app_state on orders o
        (cost=0.57..89.40 rows=50 width=24) (actual time=0.045..812.330 rows=500000 loops=1)
        Index Cond: (((app_id)::text = 'checkout_v2'::text) AND ((state)::text = 'PENDING'::text))
        Filter: (tenant_id = 8801)
  ->  Index Scan using idx_order_items_order_id on order_items i
        (cost=0.57..7.55 rows=3 width=20) (actual time=0.014..0.086 rows=1 loops=500000)
        Index Cond: (order_id = o.order_id)
Execution Time: 45018.635 ms
```

三处指标立判根因：驱动表 `orders o` 预估 `rows=50` 而实扫 `actual rows=500000`（低估 `10,000` 倍）；内表被 `Nested Loop` 循环调用 `loops=500000` 次；单条 SQL 触发 `shared hit=1,189,420` 与 `read=312,650` 页（`2.39 GiB` 随机读），耗时达 `45 s`。MySQL `8.0.18+` 同理运行 `EXPLAIN ANALYZE` 即可对比各算子的估算行数与实际行数 [[26]](https://dev.mysql.com/doc/refman/8.0/en/explain.html)。

## 第 3 章 · 执行计划跳变在线止血：多列统计、直方图与计划基线固化

当 `EXPLAIN (ANALYZE, BUFFERS)` 证实核心 SQL 因基数低估百倍以上而跌入 `Nested Loop` 时，重启主库只会把热缓冲池冲冷。稳妥的恢复路径是：先在秒级完成统计热修复或免发版 Hint 绑定，再将统计采集策略固化进表级参数。

### 3.1 对症修复四类统计失真：高精度桶、直方图与多列扩展统计

针对四类跳变根因，PostgreSQL 17 与 MySQL 8.0 均支持在线修复、无需停机（PostgreSQL 的 `ANALYZE`、`SET STATISTICS` 与 `CREATE STATISTICS` 取 `SHARE UPDATE EXCLUSIVE` 锁，不阻塞普通读写） [[10]](https://www.postgresql.org/docs/17/planner-stats.html) [[12]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html) [[13]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-statistics.html)：

![四类执行计划跳变根因对应不同统计修复与计划固化手段](assets/04-pool-slowquery-overload/fig-05.svg)

1. **列值严重幂律倾斜（典型恶化 `5 ms → 12 s`）**：PostgreSQL 在线执行 `ALTER COLUMN SET STATISTICS 1000` 并 `ANALYZE`，将采样扩至 `300,000` 行、MCV 与等频桶拉至 `1,000` 个 [[10]](https://www.postgresql.org/docs/17/planner-stats.html)；MySQL 8.0 对过滤倾斜列运行 `ANALYZE TABLE UPDATE HISTOGRAM`（如 `WITH 256 BUCKETS`）补齐等高直方图 [[13]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-statistics.html)。
2. **多列谓词强相关（典型恶化 `8 ms → 35 s`）**：打破 $`P(A \land B)`$ 误按 $`P(A) \times P(B)`$ 相乘，在 PostgreSQL 创建多列扩展统计 `CREATE STATISTICS (dependencies, mcv)` [[10]](https://www.postgresql.org/docs/17/planner-stats.html)：

   ```sql
   CREATE STATISTICS stts_orders_tenant_app_state (dependencies, ndistinct, mcv)
   ON tenant_id, app_id, state FROM orders;
   ANALYZE orders;
   ```

   重跑后优化器直接命中多列 `mcv` 槽位（估算 `rows=498500`），当场切回 `Hash Join`。MySQL 8.0 则通过建立联合索引维护多列前缀基数估计（`n_diff_pfx`，由采样页估算）并调高 `STATS_SAMPLE_PAGES = 100` [[25]](https://dev.mysql.com/doc/refman/8.0/en/innodb-persistent-stats.html)。
3. **空表或新分区刚灌入（典型恶化 `2 ms → 60 s+`）**：批处理灌数后应紧跟显式 `ANALYZE`，消除新分区缺少列统计的真空期，并调低大表自动重算阈值 `autovacuum_analyze_scale_factor = 0.01` [[10]](https://www.postgresql.org/docs/17/planner-stats.html)。
4. **绑定变量首参倾斜（典型恶化 `3 ms → 45 s`）**：针对前 `5` 次后固定通用计划的场景，在 PostgreSQL 下发 `ALTER ROLE app_trade SET plan_cache_mode = 'force_custom_plan'` [[11]](https://www.postgresql.org/docs/17/sql-prepare.html)；MySQL 8.0 则用 `/*+ JOIN_ORDER() USE_INDEX() */` 固化连接顺序 [[12]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html)。

### 3.2 免发版紧急固化：Optimizer Hints、`pg_hint_plan` 与代理层重写

若遇到 `ORDER BY id DESC LIMIT 20` 排序短路诱导等统计重算后仍选错索引的场景，而应用改码发版需半小时以上，可启用免发版计划固化：PostgreSQL 启用 `pg_hint_plan` 扩展 [[14]](https://pg-hint-plan.readthedocs.io/en/latest/)，不仅支持注释 `/*+ Leading((o i)) HashJoin(o i) */`，还支持向 `hint_plan.hints` 表写入指纹规则全局生效 [[14]](https://pg-hint-plan.readthedocs.io/en/latest/)；MySQL 则可在 ProxySQL `mysql_query_rules` 按 `digest` 动态注入 Hint 与 `MAX_EXECUTION_TIME(800)` [[6]](https://proxysql.com/documentation/main-runtime/) [[12]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html)：

```sql
INSERT INTO mysql_query_rules (rule_id, active, digest, match_pattern, replace_pattern, apply)
VALUES (105, 1, '0x9F3B2C814A70E112', '^SELECT o\.order_id',
        'SELECT /*+ MAX_EXECUTION_TIME(800) JOIN_ORDER(o, i) */ o.order_id', 1);
LOAD MYSQL QUERY RULES TO RUNTIME;
```

## 第 4 章 · 亚稳态过载与保护护栏：超时预算对齐、重试退避与 SQL 指纹熔断

为什么仅持续 `30` 秒的局部计划跳变或热点锁抖动，在诱因消失、甚至外部真实用户流量跌回日常水位的 `30%` 之后，数据库仍维持 `100%` CPU 饱和、好功（Goodput）趋近于 `0`？Bronson 等人将其定义为亚稳态失效（Metastable Failure）[[15]](https://dl.acm.org/doi/10.1145/3458336.3465286)，Huang 等人梳理公开事故报告后发现，重试是最常见的维持效应，超过一半的事故由重试维持 [[16]](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)。

### 4.1 亚稳态失效循环（Metastable Failure）：好功归零与幽灵查询叠加

![慢查询占池与客户端重试耦合，把数据库锁死在亚稳态崩溃循环](assets/04-pool-slowquery-overload/fig-06.svg)

六个闭环步骤将系统维持在过载态：① 局部计划跳变或行锁拉长耗时至 `3,000 ms` → ② 活跃连接冲顶 `100%` 占满槽位 → ③ 正常快查询在池外排队越过上游 `1000 ms` 超时断开 → ④ 客户端无退避立即重发，盲目重试放大 `3` 倍 [[17]](https://brooker.co.za/blog/2022/02/28/retries.html) → ⑤ 客户端断开并不会自动杀死数据库内核正在跑的旧 SQL，幽灵旧查询与重试请求并发争抢锁与缓冲池 → ⑥ 即便外部流量回落至 `30%`，每条新请求仍在排队中超时，CPU `100%` 耗在无人接收的超时废功上 [[15]](https://dl.acm.org/doi/10.1145/3458336.3465286) [[16]](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)。

### 4.2 双端超时契约与退避护栏：服务端 `800 ms` 硬斩尾消灭幽灵查询

斩断亚稳态的核心准则：不要让上游已放弃等待的 SQL 继续留在引擎内核消耗资源。

![只设客户端超时不杀服务端查询，重试会让库内并发成倍叠加](assets/04-pool-slowquery-overload/fig-07.svg)

如上图对比：反例无服务端超时，客户端 `1000 ms` 超时后在 `t=0 ms`、`t=1000 ms`、`t=2000 ms` 连发 `#1`、`#2`、`#3` 造成 `3` 倍并发堆积，`t=3000 ms` 算完 `#1` 时早已无人接收；正例按自底向上递增对齐四道阶梯参数：

$$T_{\text{lock}}\ (200\text{ ms}) < T_{\text{pool\_wait}}\ (250\text{ ms}) \le T_{\text{db\_stmt}}\ (800\text{ ms}) < T_{\text{upstream\_rpc}}\ (1000\text{ ms})$$

1. **锁等待快失败**：PostgreSQL `lock_timeout = '200ms'` [[18]](https://www.postgresql.org/docs/17/runtime-config-client.html)（MySQL `innodb_lock_wait_timeout = 1`），撞锁迅速让出连接。
2. **借连接快拒绝**：客户端池 `connectionTimeout = 250 ms`（避免保留默认 `30,000 ms`）。
3. **服务端 `800 ms` 硬斩尾**：PostgreSQL 角色级设 `statement_timeout = '800ms'` 与 `idle_in_transaction_session_timeout = '5000ms'` [[18]](https://www.postgresql.org/docs/17/runtime-config-client.html)；MySQL 8.0 设 `max_execution_time = 800`（只对 `SELECT` 生效）[[12]](https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html)，在 `t=800 ms` 主动中止查询释放锁与连接。
4. **重试预算与全抖动退避**：客户端配置令牌桶重试预算（Retry Budget 限制在正常流量的 `<= 10%`），全池报错令牌耗尽即刻停止重试 [[17]](https://brooker.co.za/blog/2022/02/28/retries.html)，并叠加指数退避全抖动（Full Jitter）。

### 4.3 【示意】SQL 指纹熔断、热点行限流与过载保护四档演进算例

给出一组过载保护四档示意算例（参数与各档成功率均为示意值，未经压测或排队模型推导）：正常快查询 `4000 QPS` × `5.0 ms`（稳态占 `20.0` 连接），突发注入 `200 QPS` 耗时 `5 s`（`5000 ms`）的漏索引慢查询，核心交易降级保护可用性目标定为 `99.0%`：

- **档位 1 · `5000` 直连裸跑无超时（成功率 `4.2%`）**：慢查询需 `1,000` 并发线程，占满 CPU 与 Latch，全池被阻塞。
- **档位 2 · 仅配客户端 `1s` 超时 + `3` 次重试（成功率 `1.5%`）**：重试放大陷入亚稳态，好功倒挂趋零。
- **档位 3 · `64` 事务池 + 服务端 `800ms` 硬超时（成功率 `78.6%`）**：消除幽灵查询，但慢查询 `200 QPS × 0.8 s = 160` 并发需求仍抢走大半 `64` 池槽位，未达 `99.0%` 目标。
- **档位 4 · 叠加 SQL 指纹限流与熔断卸载（成功率 `99.4%`）**：在 ProxySQL 用 `mysql_query_rules` 按归一化 `digest` 把该异常 SQL 改道到 `max_connections = 4` 的专用 hostgroup（或用 `error_msg` 直接快速报错）[[6]](https://proxysql.com/documentation/main-runtime/)，Vitess VTTablet 的 Query Throttler 则按负载指标与 `PRIORITY` 拒绝低优先级查询并返回 `RESOURCE_EXHAUSTED` [[19]](https://vitess.io/docs/24.0/reference/features/query-throttler/)，剩余 `60` 连接承载 `20.0` 并发正常流量，守住 `99.4%`。

![缩池、硬超时与指纹熔断组合，在慢查询洪峰下守住 99.4% 成功率](assets/04-pool-slowquery-overload/fig-08.svg)

```sql
-- ProxySQL 定位总耗时最高的毒性 digest 并秒级下发熔断卸载规则
SELECT digest, count_star, ROUND(sum_time/1000000,2) AS total_s, SUBSTR(digest_text,1,70)
FROM stats_mysql_query_digest ORDER BY sum_time DESC LIMIT 5;

INSERT INTO mysql_query_rules (rule_id, active, digest, error_msg, apply)
VALUES (99, 1, '0x4E81A09C22F7B301', 'Circuit breaker: query shed (503)', 1);
LOAD MYSQL QUERY RULES TO RUNTIME;
```

针对秒杀库存扣减等同一主键行并发 `UPDATE` 排队，Vitess VTTablet 开启 Hot Row Protection（`--enable-hot-row-protection`）后，同一行（范围）的事务在 Tablet 内排队，默认每个热点行只放行 `5` 个并发事务进入 MySQL（`--hot-row-protection-concurrent-transactions`），防止单行热点耗光事务池（本文的 `64` 连接）[[28]](https://vitess.io/docs/24.0/reference/programs/vttablet/)。

## 第 5 章 · 三起连接过载与重试风暴故障复盘

### 5.1 【公开事故】GitHub 2020 年 2 月核心 `mysql1` 与 ProxySQL 连接池级联降级

2020 年 2 月下旬，GitHub 连续遭遇四起围绕核心 `mysql1` 集群的服务降级（前三起与 ProxySQL 连接池有关），累计影响 `8` 小时 `14` 分钟 [[20]](https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/)。首起事件中，本应低频发往只读副本的重查询误打到主库，压垮负责连接复用的 ProxySQL；而在 2 月 25 日事件中，活跃连接数跨过临界水位，叠加进程管理器因系统上限静默将 ProxySQL 节点的 `LimitNOFILE` 从预设值截断至 `65536`，导致主库写入停滞且恢复后连接仍高居临界线之上而反复退化。GitHub 随后修正代理文件描述符上限、补强 ProxySQL 的可观测性，冻结生产部署三天，把 `abilities` 表经 Vitess 迁出 `mysql1`（主库负载降 `20%`），并审计、减少对主库的读 [[20]](https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/)。

### 5.2 【公开事故】Figma 2020 年单库 PostgreSQL 扩容：PgBouncer 连接池与按表垂直拆库

2020 年 Figma 的大部分元数据仍放在单个 Amazon RDS PostgreSQL 上，数据库流量约每年增长 `3` 倍，高峰期 CPU 利用率超过 `65%`；团队先做了几项战术修补：实例从 `r5.12xlarge` 升到 `r5.24xlarge`、加只读副本、新功能用新库，并加上 PgBouncer 连接池，压住已达数千条的连接数增长 [[21]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)。随后按表组垂直拆库：先为待迁的表组建独立的 PgBouncer 服务分流、确认应用路由无误，再借 PgBouncer 暂停新连接、经逻辑复制把数据切到新库，目标是每次切换的可用性影响不超过 `1` 分钟，文中称此后多次执行都达到了最初目标 [[21]](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)。

### 5.3 【公开事故】Cloudflare 2023 年 11 月控制面故障：灾备拉起惊群重试与入口限流止血

Cloudflare 在 2023 年 11 月 2 日俄勒冈 `PDX-04` 数据中心掉电引发的控制面与分析服务复盘中，记录了恢复阶段典型的重试惊群反馈环 [[22]](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)：`11:44 UTC` 核心机房掉电导致未接入高可用集群的组件中断后，团队于 `13:43 UTC` 在灾备站点拉起首批控制面服务；此时此前一直失败的 API 调用形成惊群（Thundering Herd，机制见 [[15]](https://dl.acm.org/doi/10.1145/3458336.3465286)），压垮了刚拉起的服务；团队加上速率限制（Rate Limiting）把请求量压住，到 `17:57 UTC` 迁到灾备站点的服务趋于稳定 [[22]](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)。

## 第 6 章 · Runbook：连接池耗尽、计划跳变与过载保护 12 步应急清单

收到“借连接超时”与“主库连接耗尽 / DB CPU `100%`”告警时，切勿第一反应调大 `max_connections` 或重启主库。按下图 `5` 分钟分流树与 12 步检查项依序止血：

![数据库连接打满与延迟飙升按池耗尽、锁阻塞、计划跳变分流止血](assets/04-pool-slowquery-overload/fig-09.svg)

- [ ] **1. 5 秒定界活跃等待事件分布**：PG 跑 `SELECT state, wait_event_type, wait_event, count(*) FROM pg_stat_activity GROUP BY 1,2,3 ORDER BY 4 DESC;`（MySQL 查 `processlist`）。阈值：`active <= 2 × CPU 核数`。动作：聚在 `Lock` 转第 2–3 步；单类 SQL 烧满 CPU/I/O 转第 4–6 步；大量 `idle` 占槽转第 7–8 步。
- [ ] **2. 斩断 MDL / 表锁阻塞源头与热点行限流**：PG 查 `pg_blocking_pids(pid)`（MySQL 查 `sys.schema_table_lock_waits`）。阈值：锁队列 `> 5` 且持续 `> 3 s`。动作：`pg_terminate_backend` 终止源头 DDL（见 [DATA-11](./11-sharding-online-ddl.md)）；热点行锁排队则在代理层按主键哈希限流止血。
- [ ] **3. 清理 `idle in transaction` 僵尸事务**：查 `pg_stat_activity` 中 `state = 'idle in transaction'` 会话年龄。阈值：`tx_age > 5 s` 数量为 `0`。动作：终止僵尸会话释放行锁与快照（见 [DATA-02](./02-mvcc-locks-isolation.md)），设 `idle_in_transaction_session_timeout = '5000ms'`。
- [ ] **4. 锁定 Top 1 异常 SQL 指纹**：查 `pg_stat_statements`（`total_exec_time DESC`）或 MySQL `events_statements_summary_by_digest`（`SUM_TIMER_WAIT DESC`）。阈值：单 `digest` 耗时占比 `> 40%` 或均值上涨 `> 10` 倍。动作：提取 `digest` 与样本参数转第 5 步或第 9 步。
- [ ] **5. `EXPLAIN (ANALYZE, BUFFERS)` 验基数偏差**：在只读事务与 `SET LOCAL statement_timeout = '5000ms'` 下实测。阈值：估算行数与真实行数差百倍（`>= 100` 倍）或 `Nested Loop` `loops > 10,000`。动作：确认为计划跳变，转第 6 步修复。
- [ ] **6. 在线补统计与绑 Hint 固化**：立即显式 `ANALYZE`。阈值：倾斜列设 `SET STATISTICS 1000` / `UPDATE HISTOGRAM`；多列相关建 `CREATE STATISTICS (dependencies, mcv)`；首参污染设 `plan_cache_mode = 'force_custom_plan'`。动作：未收敛则用 `pg_hint_plan` 或 ProxySQL 免发版绑 `HashJoin` / `USE_INDEX`。
- [ ] **7. 复算池利用率与切事务级复用**：运行 `python3 tools/arith.py pool <QPS> <ms> <c>` 并在 PgBouncer 执行 `SHOW POOLS;`。阈值：稳态利用率 $`\rho \le 75\%`$（避免越过 `85%` 拐点），后端池 `32–64`，`cl_waiting == 0`。动作：收紧客户端 `idleTimeout` 并切入 PgBouncer `transaction` 池。
- [ ] **8. 清退连接复用退化（Pinning）**：核查 ProxySQL `Multiplexing disabled` 与 PgBouncer 预编译报错。阈值：复用退化为 `0`，PgBouncer `1.21+` 设 `max_prepared_statements = 200`。动作：剔除会话级 `SET` 与跨事务临时表，改用 `SET LOCAL`。
- [ ] **9. ProxySQL / VTTablet 按 `digest` 秒级熔断**：面对全表慢查询突袭，操作 `mysql_query_rules` 或 VTTablet Query Throttler。阈值：单一异常 `digest` 并发占用 `<= 4` 连接。动作：下发 `error_msg` 秒级熔断快返 `503`，秒杀更新在 VTTablet 开启 `--enable-hot-row-protection`。
- [ ] **10. 对齐双端阶梯超时硬预算**：巡检连接池、DB 角色与 RPC 参数。阈值：满足 `lock_timeout (200ms) < connectionTimeout (250ms) < statement_timeout (800ms) < RPC 超时 (1000ms)`。动作：清零 `statement_timeout = 0` 裸跑配置，消除幽灵旧查询。
- [ ] **11. 限制客户端重试预算与全抖动退避**：检查 SDK 重试拦截器。阈值：全局重试占比限在 `<= 10%`，避免无退避重试与非幂等写重试（见 [DATA-09](./09-2pc-saga-outbox.md)）。动作：启用令牌桶 Retry Budget 与 Exponential Backoff + Full Jitter。
- [ ] **12. 破除亚稳态循环的临时削流 `50%` 规程**：流量已降但 DB CPU 仍 `100%`、好功趋 `0` 时执行。阈值：排队耗时持续高于客户端超时。动作：网关临时削流 `50%` 持续 `30–60 s` 并降客户端重试、清理积压查询，待 `cl_waiting` 归零后按阶梯回放流量。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：理解优化器误选 `Nested Loop` 时百万次 B+Tree 二级索引回表产生的真实物理页高度与随机 IOPS 放大。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md)：深入拆解连接池被行锁、Next-Key 间隙锁与未提交长事务锁死时的底层锁图与快照水位机制。
- 📎 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：当单次 SQL 净耗时从 `5.0 ms` 抖动至 `7.9 ms` 推翻 Erlang-C 拐点时，排查底层是否正在经历后台 Compaction 或 Vacuum I/O 争抢。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) 与 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)：连接代理层在主从故障切换、读写分离延迟熔断与在线 DDL 防 MDL 锁死中的协同护栏。
- 📎 [DATA-14｜缓存与流存储｜内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移](./14-redis-cache-anomalies.md)：当前置 Redis 缓存命中率从 `99.5%` 跌至 `95.0%` 引发 `10` 倍回源洪峰时，如何联防源数据库不被瞬间打穿。
- 📎 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：汇总 `tools/arith.py pool` 与 `cache_miss` 的完整排队论假设边界、高变异系数修正（Kingman 公式）与容量规划速查表。

## 参考文献

[1] John D. C. Little. A Proof for the Queuing Formula: L = λW (Operations Research, 1961) [https://doi.org/10.1287/opre.9.3.383](https://doi.org/10.1287/opre.9.3.383)

[2] Brett Wooldridge. About Pool Sizing — HikariCP Wiki (2017) [https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing)

[3] Neil J. Gunther. Guerrilla Capacity Planning: A Tactical Approach to Planning for Highly Scalable Applications and Services (Springer, 2007) [https://doi.org/10.1007/978-3-540-31010-5](https://doi.org/10.1007/978-3-540-31010-5)

[4] Andres Freund. Analyzing the Limits of Connection Scalability in Postgres (Citus Data Blog, 2020) [https://www.citusdata.com/blog/2020/10/08/analyzing-connection-scalability/](https://www.citusdata.com/blog/2020/10/08/analyzing-connection-scalability/)

[5] PgBouncer Project. PgBouncer Configuration Documentation (2024) [https://www.pgbouncer.org/config.html](https://www.pgbouncer.org/config.html)

[6] ProxySQL Documentation. Main Runtime: Configuration Tables [https://proxysql.com/documentation/main-runtime/](https://proxysql.com/documentation/main-runtime/)

[7] Oracle Corporation. MySQL 8.0 Reference Manual: MySQL Enterprise Thread Pool (2024) [https://dev.mysql.com/doc/refman/8.0/en/thread-pool.html](https://dev.mysql.com/doc/refman/8.0/en/thread-pool.html)

[8] Viktor Leis, Andrey Gubichev, Atanas Mirchev, Peter Boncz, Alfons Kemper & Thomas Neumann. How Good Are Query Optimizers, Really? (PVLDB, Vol. 9, No. 3, 2015) [https://www.vldb.org/pvldb/vol9/p204-leis.pdf](https://www.vldb.org/pvldb/vol9/p204-leis.pdf)

[9] P. Griffiths Selinger, M. M. Astrahan, D. D. Chamberlin, R. A. Lorie & T. G. Price. Access Path Selection in a Relational Database Management System (ACM SIGMOD, 1979) [https://dl.acm.org/doi/10.1145/582095.582099](https://dl.acm.org/doi/10.1145/582095.582099)

[10] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Statistics Used by the Planner (2024) [https://www.postgresql.org/docs/17/planner-stats.html](https://www.postgresql.org/docs/17/planner-stats.html)

[11] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: PREPARE (2024) [https://www.postgresql.org/docs/17/sql-prepare.html](https://www.postgresql.org/docs/17/sql-prepare.html)

[12] Oracle Corporation. MySQL 8.0 Reference Manual: Optimizer Hints (2024) [https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html](https://dev.mysql.com/doc/refman/8.0/en/optimizer-hints.html)

[13] Oracle Corporation. MySQL 8.0 Reference Manual: Optimizer Statistics (2024) [https://dev.mysql.com/doc/refman/8.0/en/optimizer-statistics.html](https://dev.mysql.com/doc/refman/8.0/en/optimizer-statistics.html)

[14] NTT OSS Center. pg_hint_plan Documentation (2024) [https://pg-hint-plan.readthedocs.io/en/latest/](https://pg-hint-plan.readthedocs.io/en/latest/)

[15] Nathan Bronson, Abutalib Aghayev, Aleksey Charapko & Timothy Zhu. Metastable Failures in Distributed Systems (ACM SIGOPS HotOS XVIII, 2021) [https://dl.acm.org/doi/10.1145/3458336.3465286](https://dl.acm.org/doi/10.1145/3458336.3465286)

[16] Lexiang Huang, Matthew Magnusson, Abishek Bangalore Muralikrishna, Salman Estyak, Rebecca Isaacs, Abutalib Aghayev, Timothy Zhu & Aleksey Charapko. Metastable Failures in the Wild (USENIX OSDI, 2022) [https://www.usenix.org/conference/osdi22/presentation/huang-lexiang](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)

[17] Marc Brooker. Fixing Retries with Token Buckets and Circuit Breakers (Marc's Blog, 2022) [https://brooker.co.za/blog/2022/02/28/retries.html](https://brooker.co.za/blog/2022/02/28/retries.html)

[18] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Client Connection Defaults (2024) [https://www.postgresql.org/docs/17/runtime-config-client.html](https://www.postgresql.org/docs/17/runtime-config-client.html)

[19] Vitess Project. Vitess Documentation v24.0: Query Throttler [https://vitess.io/docs/24.0/reference/features/query-throttler/](https://vitess.io/docs/24.0/reference/features/query-throttler/)

[20] Keith Ballinger. February Service Disruptions Post-Incident Analysis (GitHub Blog, 2020) [https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/](https://github.blog/news-insights/company-news/february-service-disruptions-post-incident-analysis/)

[21] Tim Liang. The Growing Pains of Database Architecture (Figma Blog, 2023) [https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/](https://www.figma.com/blog/how-figma-scaled-to-multiple-databases/)

[22] Matthew Prince. Post Mortem on the Cloudflare Control Plane and Analytics Outage (Cloudflare Blog, 2023) [https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/](https://blog.cloudflare.com/post-mortem-on-cloudflare-control-plane-and-analytics-outage/)

[23] ProxySQL Documentation. Multiplexing [https://proxysql.com/documentation/multiplexing/](https://proxysql.com/documentation/multiplexing/)

[24] Oracle Corporation. MySQL 8.0 Reference Manual: The Optimizer Cost Model [https://dev.mysql.com/doc/refman/8.0/en/cost-model.html](https://dev.mysql.com/doc/refman/8.0/en/cost-model.html)

[25] Oracle Corporation. MySQL 8.0 Reference Manual: Configuring Persistent Optimizer Statistics Parameters [https://dev.mysql.com/doc/refman/8.0/en/innodb-persistent-stats.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-persistent-stats.html)

[26] Oracle Corporation. MySQL 8.0 Reference Manual: EXPLAIN Statement [https://dev.mysql.com/doc/refman/8.0/en/explain.html](https://dev.mysql.com/doc/refman/8.0/en/explain.html)

[27] PostgreSQL Global Development Group. PostgreSQL 17 Documentation: Using EXPLAIN [https://www.postgresql.org/docs/17/using-explain.html](https://www.postgresql.org/docs/17/using-explain.html)

[28] Vitess Project. Vitess Documentation v24.0: vttablet [https://vitess.io/docs/24.0/reference/programs/vttablet/](https://vitess.io/docs/24.0/reference/programs/vttablet/)

---

上一篇：[DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md) · [目录](./README.md) · 下一篇：[DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)
