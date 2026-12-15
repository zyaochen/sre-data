# DATA-23｜共识与协调｜无主复制、仲裁幻觉与一致性谱系：Dynamo/Cassandra 读写修复、版本向量、线性一致与因果序

> **一句话**：无主复制集群配成 $`W + R > N`$ 并不等于线性一致——宽松仲裁写 Hint 丢交集、物理时钟漂移触发 LWW 静默丢写、读写并发制造 `22.22%` 非原子时间倒流、漏跑反熵越过 `10` 天 `gc_grace_seconds` 令墓碑复活，以及局部二级索引向 `128` 分片扇出使 `72.37%` 查询慢于 `15.00 ms`，都要求运维以 PBS 陈旧度量化、受控 Merkle 增量修复、点状版本向量（DVV）或同分区建模，并沿一致性谱系在本地 `3.2 ms` 因果一致与跨区 `143.2 ms` 线性一致间做明确分层。
>
> 🎯 **这篇文档解决什么问题**：运维 Apache Cassandra、ScyllaDB、Riak、DynamoDB 等无主存储时，高频踩中五类故障——盲信 `LOCAL_QUORUM`（`W=2, R=2, N=3`）等于强一致，在节点降级写 Hint 或并发读写瞬间吐出旧值与静默丢写；漏跑 `nodetool repair -pr` 超 `10` 天令已删数据复活，或单分区积压数万墓碑将读延迟从 `1.20 ms` 拖垮至 `251.20 ms` 触发 `TombstoneOverwhelmingException`；沿用过浅 Merkle 树或旧默认 `num_tokens = 256`，把 `9.77 MiB` 差异放大为 `16.83 GiB` 流同步，且令 `48` 节点集群任意双机故障 `100.00%` 丢仲裁；在线热路径使用文档分区局部二级索引触发全环 Scatter-Gather 令 `p99` 放大 `3.52x` 至 `52.82 ms`；混淆线性一致、可串行化与因果一致，要么拿 LWW 扛唯一约束，要么跨区滥用 `4-RTT` Paxos LWT 把单键吞吐锁死在 `7.0 ops/s`。本篇对照《Designing Data-Intensive Applications》（DDIA）Ch.5/6/9，以纯标准库脚本 `calc/23.py` 给出可复算工程护栏。
>
> 使用方式：第 1 章剖析 Dynamo/Cassandra 读写路径、六大仲裁破口与 PBS 陈旧度算术（Model 1）；第 2 章拆解 Read Repair、Merkle 分桶重传（Model 2a）、墓碑扫读（Model 2b）与 DVV 冲突收敛；第 3 章对比三类二级索引、Scatter-Gather 尾延迟（Model 3a）与 `num_tokens` 双宕风险（Model 3b）；第 4 章厘清线性一致、可串行化、CAP/PACELC、会话保证、因果一致与全序广播等价性及跨区延迟矩阵（Model 4）；第 5 章复盘三起公开案例与 `48` 节点复合故障推演（Model 5）。应急请直翻第 6 章执行 12 步清单。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **$`W + R > N`$ 仅保证无并发、无降级时的静态交集，线上存在六大破口**。`N=3, W=2, R=2` 下，宽松仲裁用 `1` 个 Hint 节点替代主副本后，仅落 `1` 主 + `1` Hint 的写入被读主副本漏读的概率达 `33.33%`（瞬态竞争 `t=0 ms` 达 `10.82%`）[[1]](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) [[2]](https://dataintensive.net/)；读写并发且无阻塞读修复时，连续两次 `R=2` 读先见新值后退回旧值的概率为 `22.22%`；部分仲裁 `LOCAL_ONE`（`W=1, R=1`）静态 `k=1` 陈旧概率 `66.67%`，本地 SSD 写后即读仍达 `38.02%` [[3]](https://arxiv.org/abs/1204.6082)。
- **反熵修复是防止墓碑复活的生命线，Merkle 树深与墓碑堆积决定其 I/O 爆炸半径**。`64 GiB` 主令牌段上，早期默认 `d=15`（Cassandra 1.2/2.0 上限 `32,768` 叶桶，单叶 `2.000 MiB`）对 `1` 个 `1 KiB` 坏键放大 `2,048x`，对 `10,000` 个离散差异键（真实增量 `9.77 MiB`）标脏 `26.30%` 叶桶并重传 `16.83 GiB`（`1,765x`）；过浅 `d=10` 更退化为整段 `64.00 GiB` 全传 [[4]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html) [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)。单分区 `100` 活行叠加 `35,000` 墓碑令扫描放大 `351.0x`、读延升至 `88.70 ms`，触及 `100,000` 阈值即抛异常中止 [[5]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html) [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)。
- **物理时钟 LWW 是高危丢写源，精确因果追踪需点状版本向量（DVV）**。Jepsen 实测 Riak 在默认 LWW（`allow-mult = false`）下，甚至无分区的健康集群中并发写即丢失 `71.7%` 已确认写 [[7]](https://aphyr.com/posts/285-call-me-maybe-riak)。DVV 将每个兄弟值的诞生点 `{server_id, counter}` 与全局因果上下文解耦，把元数据锁死在副本数 $`O(N)`$ 内并杜绝虚假兄弟值爆炸 [[8]](https://arxiv.org/abs/1011.5808) [[9]](https://docs.riak.com/riak/kv/latest/learn/concepts/causal-context/index.html)。
- **文档分区局部二级索引与 `num_tokens = 256` 是隐藏的尾延迟与双宕杀手**。单分片 `p50=2.00 ms`、`p99=15.00 ms` 时，向 `128` 分片 Scatter-Gather 令 `72.37%` 查询慢于 `15.00 ms`、P99 升至 `52.82 ms`（`3.52x`），`512` 分片达 `99.42%` 与 `70.42 ms` [[10]](https://research.google/pubs/the-tail-at-scale/)。`RF=3`、`QUORUM` 下 `num_tokens=256` 让 `48` 节点集群任意双机宕机丢仲裁概率高达 `100.00%`，降至 `num_tokens=4` 配预测分配可压回 `28.87%`（`96` 节点 `15.50%`）[[34]](https://cassandra.apache.org/doc/latest/cassandra/getting-started/production.html) [[12]](https://thelastpickle.com/blog/2019/02/21/set-up-a-cluster-with-even-token-distribution.html)。
- **跨区一致性分水岭在 PACELC 延迟税与共识墙**。同城 `1.5 ms`、跨区 `35.0 ms` 下，`LOCAL_QUORUM` 叠因果上下文稳守 `3.2 ms`（P99 `8.5 ms`，单键 `312.5 ops/s`）且分区可写，是不牺牲可用性的理论最强模型 [[13]](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf) [[14]](https://www.cs.utexas.edu/~lorenzo/papers/cac-tr.pdf)；跨过边界追求线性一致时，Cassandra 默认 `4-RTT` Paxos v1 LWT 跨区写 P50 飙至 `143.2 ms`（P99 `192.0 ms`，单键 `7.0 ops/s`），ScyllaDB `3-RTT` 仍达 `107.4 ms`（`9.3 ops/s`）[[15]](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html) [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html) [[16]](https://docs.scylladb.com/manual/stable/features/lwt.html)。共识、全序广播与线性一致 CAS 彼此等价，仅留给唯一约束与锁 [[17]](https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/p225-chandra.pdf)。

本文与强主多数派共识（[DATA-06](./06-raft-paxos-quorum.md)）、物理时钟与租约（[DATA-07](./07-clock-lease-fencing.md)）、多对象事务隔离（[DATA-02](./02-mvcc-locks-isolation.md)）、LSM 回收（[DATA-03](./03-compaction-gc-stall.md)）、水平分片（[DATA-11](./11-sharding-online-ddl.md)）及异地单元化 CRDT（[DATA-13](./13-multi-region-data-reconcile.md)）清晰错位并形成完整数据面闭环。

![无主存储靠仲裁、反熵、版本向量与一致性选型闭合数据面](assets/23-leaderless-quorum-consistency/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 无主复制与仲裁幻觉 | 为何 `W+R>N` 仍会读脏或时间倒流？部分仲裁陈旧率多高？ | Dynamo/Cassandra 读写路径、六大破口、PBS 模型（Model 1） | `LOCAL_QUORUM`、Hints 水位、`calc/23.py` |
| 第 2 章 · 反熵、墓碑与版本向量 | 漏跑 `repair` 为何复活数据？为何 LWW 丢写而 DVV 稳态收敛？ | Read Repair、Merkle 放大（Model 2a）、墓碑扫读（Model 2b）、DVV | `nodetool repair -pr`、`gc_grace_seconds` |
| 第 3 章 · 二级索引与 vnodes 代价 | 无分区键 2i 为何拖垮 p99？旧集群双宕为何必丢仲裁？ | Local 2i vs GSI vs LSI、Scatter-Gather（Model 3a）、vnodes（Model 3b） | LSI / 反查表、`num_tokens=4`、Tablets |
| 第 4 章 · 一致性谱系与工程选型 | 线性一致与可串行化差在哪？跨区用因果一致还是 LWT？ | Herlihy-Wing、CAP/PACELC、会话保证、因果一致、全序广播（Model 4） | `LOCAL_SERIAL` / `SERIAL`、因果上下文 |
| 第 5–6 章 · 案例复盘与 Runbook | 遇 LWT 脑裂、墓碑超时或修复风暴时，前 `5` 分钟怎么止血？ | Jepsen 审计、Discord 迁移公告、`48` 节点推演（Model 5）、12 步清单 | `nodetool status/tpstats`、`cqlsh TRACING` |

## 第 1 章 · 无主复制与仲裁幻觉：为什么 $`W + R > N`$ 依然保证不了线性一致

主从复制（[DATA-10](./10-mysql-pg-replication-ha.md)）与 Raft 强主共识（[DATA-06](./06-raft-paxos-quorum.md)）依赖单一 Leader 为写入排定全序，选主或断网期间分片停写。Amazon Dynamo（SOSP 2007）[[1]](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) 彻底取消主节点：任意协调者将写请求并行发往全部 $`N`$ 个副本，收齐 $`W`$ 个确认即返回成功；读请求收集 $`R`$ 个副本响应按版本选出最新值。Apache Cassandra [[18]](https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf)、ScyllaDB 与 Riak 沿袭这一模型。但 DDIA 第 5 章指出，即使配成 $`W + R > N`$，无主仲裁依然存在六类破口，无法自动兑现线性一致性 [[2]](https://dataintensive.net/)。

### 1.1 Dynamo / Cassandra / ScyllaDB / Riak 的无主读写路径

无主存储通过一致性哈希环将令牌区间按复制因子 $`N`$（常取 `3`）映射到跨机架/可用区的 $`N`$ 台节点 [[19]](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)：

1. **无主写路径**：Token-Aware 驱动优先将请求发往目标键主副本之一充当协调者，协调者并行下发 Mutation 至全部 $`N`$ 副本。各副本按 LSM-Tree 顺序写 Commit Log 与 Memtable，协调者收齐 $`W`$ 个确认即返回，慢副本异步落盘 [[18]](https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf)。
2. **无主读路径（一全量 + 余摘要）**：当 $`R > 1`$ 时，协调者仅向最快 `1` 台副本请求完整数据，向其余 $`R-1`$ 台请求哈希摘要以节省带宽 [[20]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/read_repair.html)。摘要一致即直接返回；失配时向全部 $`R`$ 副本拉取全量行归并最新版本并触发读修复。
3. **跨数据中心档位**：双中心每区 `3` 副本时，`LOCAL_ONE` 仅需本地 `1` 副本；`LOCAL_QUORUM` 需本区 `2/3` 副本；`EACH_QUORUM` 要求各数据中心均凑齐 `2/3` 副本；`ALL` 要求全集群 `6/6` 副本全部确认，任一慢节点即触发超时 [[19]](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)。

### 1.2 六大仲裁破口：为什么 $`W + R > N`$ 依然会脏读、丢写与时间倒流

对照 DDIA 第 5 章 [[2]](https://dataintensive.net/)，以下六条破口彼此独立，触发任一条即击穿仲裁交集假设：

1. **破口一 · 宽松仲裁（Sloppy Quorum）与提示移交（Hinted Handoff）丢交集**：当主副本 `{P1, P2, P3}` 有节点不可达时，Dynamo 与 Riak 默认允许协调者将写入暂存到哈希环下游备用节点 `H1` 并计入 $`W`$ 确认，待主节点恢复后经 Hint 补发 [[1]](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) [[7]](https://aphyr.com/posts/285-call-me-maybe-riak)。此时仅落盘 `{P1, H1}` 的写入，被读 `{P1, P2, P3}` 的 `R=2` 读请求抽中 `{P2, P3}` 漏读的概率精确为 $`\binom{2}{2}/\binom{3}{2} = 33.33\%`$；若写落 `{H1, H2}` 则漏读 `100.00%`。Apache Cassandra 标准 `LOCAL_QUORUM` 不把 Hint 计入 $`W`$（仅 `ANY` 级别计入），但 Hints 仍只保留 `3` 小时（`max_hint_window`），超时丢弃后全靠反熵兜底 [[21]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/hints.html)。
2. **破口二 · 并发写与物理时钟 LWW 静默丢写**：无主写没有全局排号，Cassandra 与 ScyllaDB 默认按墙上时间戳执行最后写入胜出（LWW）[[18]](https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf)。NTP 数毫秒至数十毫秒偏移（见 [DATA-07](./07-clock-lease-fencing.md)）会让快时钟节点的旧写静默覆盖慢时钟节点的新写；同微秒碰撞时按字节序决胜，还会把并发更新的不同列拼成半脏行，破坏行级隔离 [[22]](https://jepsen.io/analyses/scylla-4.2-rc3)。
3. **破口三 · 读写并发非原子可见性（先读新值、再读旧值）**：即使无故障、无时钟偏斜、无宽松仲裁，无主读写并发依然破坏线性一致 [[2]](https://dataintensive.net/)。如图 3 所示，写客户端并发写入 `v=2`，`R1` 先落盘而 `R2, R3` 在途。读客户端 `A`（`R=2`）读 `R1, R2` 拿到 `(v=2, v=1)` 返回新值 `v=2` 并结束；紧随 `A` 之后发起的读客户端 `B`（`R=2`）若命中 `R2, R3` 拿到 `(v=1, v=1)`，向用户返回旧值 `v=1`。在仅 `1/3` 副本落盘且无阻塞读修复的窗口内，连续两次随机 `R=2` 读出现时间倒流的概率为 $`(2/3) \times (1/3) = 22.22\%`$。

![读写并发下 W+R>N 仍会先读新值再读旧值破坏线性一致](assets/23-leaderless-quorum-consistency/fig-03.svg)

4. **破口四 · 部分写失败无回滚留半脏写**：要求 `W=2` 的写入仅在 `R1` 成功而 `R2, R3` 超时，协调者向客户端返回 `WriteTimeoutException`，但已落盘 `R1` 的 `v=2` 不会被回滚 [[2]](https://dataintensive.net/)。后续读命中 `R1` 会让“报错失败的写入”突然生效并经读修复扩散全环。
5. **破口五 · 节点故障空盘重装或冷快照拉起**：持有最新值 `v=2` 的两台副本中若 `R2` 损毁并被误用空盘或旧快照顶回环上，有效新副本数跌至 `1 < W`，命中 `{R2, R3}` 的仲裁读立刻退回旧值 [[11]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/topo_changes.html)。
6. **破口六 · 延迟读修复与墓碑超期引发僵尸复活**：删除以墓碑（Tombstone）落盘；若 `R3` 离线超过 `gc_grace_seconds`（默认 `10` 天），`R1, R2` 在 Compaction 中清掉墓碑后 `R3` 携旧活行回归，全集群会把已删数据重新复活 [[5]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html) [[6]](https://thelastpickle.com/blog/2016/07/27/about-deletes-and-tombstones.html)。

### 1.3 量化算术（Model 1）：PBS 概率有界陈旧度与仲裁延迟分布

Bailis 等人（PVLDB 2012）提出概率有界陈旧度（PBS）[[3]](https://arxiv.org/abs/1204.6082)，用静态 $`k`$-陈旧度闭式解与动态 WARS（写传播 $`W`$、确认 $`A`$、读请求 $`R`$、读响应 $`S`$）$`t`$-可见性模型量化部分仲裁与降级仲裁的真实风险：

$$p_{\text{stale}}(k=1) = \frac{\binom{N - W}{R}}{\binom{N}{R}}, \qquad p_{\text{stale}}(k) = \left(\frac{\binom{N - W}{R}}{\binom{N}{R}}\right)^k \quad (W + R \le N)$$

用 `calc/23.py` 复算 `N=3` 本地 SSD 集群（写落盘中位 `2.0 ms`/p99 `12.0 ms`，确认 `0.6 ms`/`3.0 ms`，读单跳 `1.8 ms`/`10.0 ms`，跨区次近地域 RTT `35.0 ms`/`48.0 ms`，`50,000` 次蒙特卡洛模拟）：

```bash
$ python3 calc/23.py | sed -n '/MODEL 1:/,/MODEL 2a/p'
=== MODEL 1: PBS k-Staleness (N=3, exact closed-form) ===
  ONE / ONE (W=1, R=1)         | k=1:  66.67% | k=2:  44.44% | k=3:  29.63%
  QUORUM / ONE (W=2, R=1)      | k=1:  33.33% | k=2:  11.11% | k=3:   3.70%
  ONE / QUORUM (W=1, R=2)      | k=1:  33.33% | k=2:  11.11% | k=3:   3.70%
  QUORUM / QUORUM (W=2, R=2)   | k=1:   0.00% | k=2:   0.00% | k=3:   0.00%
  ALL / ONE (W=3, R=1)         | k=1:   0.00% | k=2:   0.00% | k=3:   0.00%
  Sloppy Quorum (1 hint replaces 1 primary): stale = 33.33%
  Concurrent non-atomic read-during-write (NEW then OLD): 22.22%

=== MODEL 1b: PBS t-Visibility & Latency (Monte Carlo, 50k trials) ===
  LOCAL_ONE (W=1, R=1)                     | W p50= 1.74 p99= 4.53 ms | R p50= 0.98 p99= 3.20 ms | stale@0ms=38.02% @2ms=14.44% @5ms= 4.23% @10ms= 0.80% @20ms= 0.09%
  LOCAL_QUORUM_W / LOCAL_ONE_R (W=2, R=1)  | W p50= 2.79 p99= 7.56 ms | R p50= 0.98 p99= 3.22 ms | stale@0ms=17.64% @2ms= 7.35% @5ms= 2.41% @10ms= 0.52% @20ms= 0.05%
  LOCAL_QUORUM (W=2, R=2, Strict)          | W p50= 2.80 p99= 7.58 ms | R p50= 1.80 p99= 5.70 ms | stale@0ms= 0.00% @2ms= 0.00% @5ms= 0.00% @10ms= 0.00% @20ms= 0.00%
  LOCAL_QUORUM (W=2, R=2, Sloppy 1-Hint)   | W p50= 2.80 p99= 7.57 ms | R p50= 1.80 p99= 5.61 ms | stale@0ms=10.82% @2ms= 4.52% @5ms= 1.42% @10ms= 0.36% @20ms= 0.02%
  EACH_QUORUM / LOCAL_QUORUM (2-DC)        | W p50=37.59 p99=46.91 ms | R p50= 1.80 p99= 5.68 ms | stale@0ms= 0.00% @2ms= 0.00% @5ms= 0.00% @10ms= 0.00% @20ms= 0.00%
  ALL / LOCAL_ONE (W=3, R=1)               | W p50= 4.62 p99=17.09 ms | R p50= 0.98 p99= 3.21 ms | stale@0ms= 0.00% @2ms= 0.00% @5ms= 0.00% @10ms= 0.00% @20ms= 0.00%
```

![部分仲裁与宽松仲裁在毫秒窗口内仍存高概率陈旧读](assets/23-leaderless-quorum-consistency/fig-02.svg)

四条量化判据由此落地：`LOCAL_ONE` 写后即读（`t=0 ms`）陈旧率达 `38.02%`（静态 `66.67%`），`W=2, R=1` 仍达 `17.64%`，须过 `10–20 ms` 才压入 `0.52%–0.05%`；宽松仲裁 `1` 节点写 Hint 令 `W=2, R=2` 瞬态陈旧率升至 `10.82%`（静态仅落 `1` 主 + `1` Hint 时达 `33.33%`）；`ALL / ONE` 将写 P99 从 `7.58 ms` 推高至 `17.09 ms` 且零故障容忍；双中心 `EACH_QUORUM` 写 P50 跃升至 `37.59 ms`（P99 `46.91 ms`），换取两地本地 `LOCAL_QUORUM` 读（P99 `5.68 ms`）零跨区陈旧。

## 第 2 章 · 反熵修复、墓碑复活与并发冲突收敛：Read Repair、Merkle Tree 与版本向量

无主架构允许副本短暂落队，长期正确性由读修复、Merkle 树反熵、墓碑生命周期管理与因果版本向量四条机制共同托底。

### 2.1 同步与异步 Read Repair：单调仲裁读与分区写原子性取舍

Apache Cassandra 4.0 移除了旧版概率后台读修复（`read_repair_chance`，CASSANDRA-13910），改为表级显式二选一 [[20]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/read_repair.html)：

1. **`BLOCKING`（默认）**：摘要失配时，协调者阻塞当前读，待最新版本回写落后副本并凑齐本次读一致性级别的写确认后才返回。它彻底封住第 `1.2` 节“先新后旧”的时间倒流，保障单调仲裁读（Monotonic Quorum Reads），代价是失配读额外增加 `1` 轮全量拉取与 `1` 轮写盘尾延迟（可通过 Speculative Retry 缓解慢副本），且部分行查询只修复子集会破坏整分区的写原子性。
2. **`NONE`**：仅内存归并返回最新值、不回写副本，保留分区写原子性且免除读路径写盘毛刺，但放弃单调仲裁读。

读修复本质上是机会主义的——长期不被读取的冷键永不触发读修复，绝不可替代主动反熵修复 [[4]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html)。

### 2.2 Merkle Tree 反熵分桶放大与增量修复风暴（Model 2a）

反熵修复分三步：各副本扫描共同令牌段 SSTable，将其均分为 $`2^d`$ 个叶桶构建 Merkle 哈希树（Validation Compaction）；交换数 MiB 的哈希树逐层剪枝定位差异叶桶；将差异叶桶内的完整键区间流式传输（Streaming）对齐 [[1]](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) [[4]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html)。

树深 $`d`$ 直接决定过修复（Over-Streaming）放大倍数。设主令牌段数据量 $`S = 64\text{ GiB}`$、平均键大小 `1 KiB`，离散分布 $`k_{\text{diff}} = 10,000`$ 个差异键（真实增量仅 `9.77 MiB`），脏叶桶占比与流同步量为：

$$p_{\text{dirty}} = 1 - \left(1 - \frac{1}{2^d}\right)^{k_{\text{diff}}}, \qquad V_{\text{stream}} = S \cdot p_{\text{dirty}}$$

用 `calc/23.py` Model 2a 复算 $`d \in \{10, 12, 15, 18, 20\}`$（满二叉树 $`2^{d+1}-1`$ 节点、每节点 `64 B`）：

```bash
$ python3 calc/23.py | sed -n '/MODEL 2a/,/MODEL 2b/p'
=== MODEL 2a: Merkle Tree Leaf Amplification (64 GiB range, 1 KiB key, 10k diff keys) ===
  d=10 | leaves=   1024 | leaf=64.000 MiB | 1-key amp=  65536x | 10k dirty=99.99% | stream=64.00 GiB (  6711x) | tree RAM=  0.12 MiB
  d=12 | leaves=   4096 | leaf=16.000 MiB | 1-key amp=  16384x | 10k dirty=91.30% | stream=58.43 GiB (  6127x) | tree RAM=  0.50 MiB
  d=15 | leaves=  32768 | leaf= 2.000 MiB | 1-key amp=   2048x | 10k dirty=26.30% | stream=16.83 GiB (  1765x) | tree RAM=  4.00 MiB
  d=18 | leaves= 262144 | leaf= 0.250 MiB | 1-key amp=    256x | 10k dirty= 3.74% | stream= 2.40 GiB (   251x) | tree RAM= 32.00 MiB
  d=20 | leaves=1048576 | leaf= 0.062 MiB | 1-key amp=     64x | 10k dirty= 0.95% | stream= 0.61 GiB (    64x) | tree RAM=128.00 MiB
```

![Merkle 树深过浅放大千倍重传，过深则推高内存开销](assets/23-leaderless-quorum-consistency/fig-04.svg)

在早期 Cassandra 1.2/2.0 默认上限 `d=15`（`32,768` 叶桶，单叶 `2.000 MiB`）下，单个坏键放大 `2,048x`，`9.77 MiB` 离散增量标脏 `26.30%` 叶桶并重传 `16.83 GiB`（`1,765x`）；过浅 `d=10` 更令 `99.99%` 叶桶标脏退化为整段 `64.00 GiB` 全量拷贝（`6,711x`）；过深 `d=20` 虽压至 `0.61 GiB`（`64x`），但单树占 `128.00 MiB` 内存，叠加高 vnodes 与并发校验易挤爆堆触发长 STW GC。工程甜点在 `d=18`（Cassandra 3.11 默认 `repair_session_max_tree_depth = 18`，单叶 `0.250 MiB`、重传 `2.40 GiB`、单树 `32.00 MiB`）或 Cassandra 4.0+ 按 `repair_session_space` 动态限深（CASSANDRA-14096）配合增量修复 [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)。操作上全环各节点必须执行 `nodetool repair -pr`（仅修主负责令牌段，消除 `3x` 重复校验），日常增量修复减少 I/O，同时周期性补跑 `nodetool repair --full` 兜底静默盘错 [[4]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html)。

### 2.3 墓碑复活与读扫描放大算术（Model 2b）

`DELETE`、写 `NULL` 与 `TTL` 过期都会向 SSTable 追加墓碑。墓碑彻底清除须同时满足三道门禁：存活时长超过 `gc_grace_seconds`（默认 `864,000 s` = `10` 天）；所有含更旧同分区数据的 SSTable 共同参与本次 Compaction（旧大 SSTable 压底会无限期阻断墓碑清理）；若启用 `only_purge_repaired_tombstones` 则还须已完成增量修复 [[5]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html) [[6]](https://thelastpickle.com/blog/2016/07/27/about-deletes-and-tombstones.html)。

由此立下两条硬红线：全集群 `nodetool repair -pr` 周期必须严控在 `gc_grace_seconds` 以内（如每 `7` 天一轮），离线超 `10` 天节点禁直接重启回归须清盘替换；其次严禁把无主表当单分区高频删改队列。用 `calc/23.py` Model 2b 复算 `100` 条活行叠加 `0..100,000` 墓碑的读扫描放大（基线 `1.20 ms`，单墓碑 `2.5 μs` 与 `128 B` 瞬态堆）：

```bash
$ python3 calc/23.py | sed -n '/MODEL 2b/,/MODEL 3a/p'
=== MODEL 2b: Tombstone Scan Amplification (100 live rows) ===
  T=     0 | scan_amp=   1.0x | read_lat=  1.20 ms | heap= 0.00 MiB | healthy
  T=  1000 | scan_amp=  11.0x | read_lat=  3.70 ms | heap= 0.12 MiB | warn_threshold
  T= 10000 | scan_amp= 101.0x | read_lat= 26.20 ms | heap= 1.22 MiB | degraded
  T= 35000 | scan_amp= 351.0x | read_lat= 88.70 ms | heap= 4.27 MiB | degraded
  T= 50000 | scan_amp= 501.0x | read_lat=126.20 ms | heap= 6.10 MiB | degraded
  T=100000 | scan_amp=1001.0x | read_lat=251.20 ms | heap=12.21 MiB | abort_exception
```

墓碑越过默认告警线 `1,000` 时扫描放大 `11.0x`（`3.70 ms`）；堆至 `35,000` 条时放大 `351.0x`、延迟飙至 `88.70 ms`（`4.27 MiB` 堆分配）；撞上 `100,000` 条熔断线（`1,001.0x`、`251.20 ms`、`12.21 MiB`）引擎直接抛出 `TombstoneOverwhelmingException` 护机 [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)。治本需按时间桶分片并配 `TWCS` 整文件过期丢弃（见 [DATA-03](./03-compaction-gc-stall.md)）。

### 2.4 从 LWW 静默丢写到 Lamport 时钟、版本向量与 Dotted Version Vectors

副本收敛后保留哪一个值，取决于因果元数据能力：

1. **物理时间戳 LWW**：每列仅占 `8 B`、天然收敛，但抹平了因果覆写与并发冲突，时钟偏移或并发写必然静默丢更新；若某节点时钟跳前 `1` 小时写入墓碑，随后整整 `1` 小时内的正常写入全被该未来墓碑吞噬 [[23]](https://aphyr.com/posts/294-call-me-maybe-cassandra)。
2. **Lamport 逻辑时钟**：每节点维护单调对 `(counter, node_id)`，收消息时置 `max(local, remote) + 1` [[24]](https://lamport.azurewebsites.net/pubs/time-clocks.pdf)。若 `a -> b` 必有 `L(a) < L(b)`，可给出与因果一致的全序，但无法从 `L(x) < L(y)` 反推两事件究竟是因果先后还是并发冲突。
3. **版本向量（Version Vectors）与兄弟值（Siblings）**：为每个键记录各副本计数向量 $`V = \{r_1: c_1, \dots, r_N: c_N\}`$ [[1]](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)。若 $`V_b`$ 逐维支配 $`V_a`$ 则安全覆写；若互不包含则保留双份兄弟值交由客户端或 CRDT 合并（多主 CRDT 衔接 [DATA-13](./13-multi-region-data-reconcile.md)）。
4. **点状版本向量（Dotted Version Vectors, DVV）**：经典服务端版本向量让多客户端经同一协调节点并发写时共享单一对象向量，分不清新写看过哪份旧兄弟值，诱发“兄弟值爆炸” [[8]](https://arxiv.org/abs/1011.5808) [[9]](https://docs.riak.com/riak/kv/latest/learn/concepts/causal-context/index.html)。Preguiça 等人（2010）提出的 DVV（Riak 2.0 起引入，新桶类型推荐启用 `dvv_enabled = true`）将每个兄弟值的唯一诞生点 Dot `{server_id, counter}` 与全局已知因果过去（Summary Vector）分离：写入到达时，凡被请求上下文涵盖的旧 Dot 立刻淘汰，仅保留真正并发的 Dot，既杜绝虚假兄弟值爆炸，又将元数据严格锁在副本数 $`O(N)`$ 内 [[8]](https://arxiv.org/abs/1011.5808) [[9]](https://docs.riak.com/riak/kv/latest/learn/concepts/causal-context/index.html)。

## 第 3 章 · 分区二级索引与再平衡的隐藏尾延迟：Local Index vs Global Index 与 vnodes 代价

DDIA 第 6 章指出，分布式分区的两类隐藏尾延迟常在集群从个位数扩至几十上百节点时集中爆发：二级索引的跨分片扇出与虚拟节点再平衡的故障耦合 [[2]](https://dataintensive.net/)。

### 3.1 文档分区局部索引 vs 词项分区全局索引 vs 同分区键 LSI

![局部二级索引拖垮读尾延迟，全局二级索引转嫁异步写滞后](assets/23-leaderless-quorum-consistency/fig-05.svg)

1. **文档分区局部二级索引（Local Index）**：以 Cassandra `2i` [[25]](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/2i/2i-overview.html) 与 Cassandra 5.0 存储附着索引 `SAI` [[26]](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/sai/sai-overview.html) 为代表。每个节点仅为本地主数据分区维护独立索引（SAI 深度集成 Memtable/SSTable，压低磁盘开销并支持组合谓词与向量检索）。写入完全在单分片同步完成；但只要查询未带主表分区键，协调者必须向全部 $`P`$ 个分片执行 Scatter-Gather 广播再归并。
2. **词项分区全局二级索引（Global Index）**：以 ScyllaDB 默认 GSI（基于物化视图，以索引列为分区键、原主键为聚簇键）[[27]](https://docs.scylladb.com/manual/stable/cql/secondary-indexes.html) 与手动反查映射表（见 [DATA-11](./11-sharding-online-ddl.md)）为代表。查询直奔 `1` 个索引分片再回表点查，彻底消除全环广播；代价是跨分片写更新默认异步执行，引入毫秒级索引滞后及异常分区下的基表-视图失步风险 [[27]](https://docs.scylladb.com/manual/stable/cql/secondary-indexes.html) [[22]](https://jepsen.io/analyses/scylla-4.2-rc3)。
3. **同分区键局部二级索引（LSI）**：ScyllaDB 支持用双括号让二级索引共享基表分区键 [[28]](https://docs.scylladb.com/manual/stable/features/local-secondary-indexes.html)。基表与索引视图物理共置同一节点，Token-Aware 驱动实现零跨节点单跳本地读，且写入时同步更新索引（视图写失败即报错），是查询必带业务分区键（如租户/频道）时的最优解。

### 3.2 量化算术（Model 3a）：Scatter-Gather 扇出尾延迟放大

按 Dean & Barroso《The Tail at Scale》[[10]](https://research.google/pubs/the-tail-at-scale/) 极值定律，设单分片查询耗时独立同分布（对数正态 `p50 = 2.00 ms`，`p99 = 15.00 ms`，超 `15.00 ms` 概率 $`p = 0.01`$），向 $`P`$ 个分片扇出等待最慢者返回时：

$$P(L_{\max} > 15.00\text{ ms}) = 1 - (1 - 0.01)^P, \qquad F_{L_{\max}}(x) = [F_L(x)]^P \implies x_q = F_L^{-1}\!\left(q^{1/P}\right)$$

`calc/23.py` Model 3a 复算 $`P \in \{1, 8, 32, 48, 128, 512\}`$：

```bash
$ python3 calc/23.py | sed -n '/MODEL 3a/,/MODEL 3b/p'
=== MODEL 3a: Scatter-Gather Tail Amplification (single-shard p50=2.0ms, p99=15.0ms) ===
  P=  1 | P(>15ms)=  1.00% | p50= 2.00 ms | p99=15.00 ms (1.00x)
  P=  8 | P(>15ms)=  7.73% | p50= 6.64 ms | p99=27.40 ms (1.83x)
  P= 32 | P(>15ms)= 27.50% | p50=11.56 ms | p99=38.65 ms (2.58x)
  P= 48 | P(>15ms)= 38.27% | p50=13.31 ms | p99=42.47 ms (2.83x)
  P=128 | P(>15ms)= 72.37% | p50=18.19 ms | p99=52.82 ms (3.52x)
  P=512 | P(>15ms)= 99.42% | p50=26.87 ms | p99=70.42 ms (4.69x)
```

扇出至 `32` 分片时已有 `27.50%` 请求超 `15.00 ms`（P99 `38.65 ms`，`2.58x`）；至 `128` 分片时连 P50（`18.19 ms`）都超过原单分片 P99，`72.37%` 踩中慢分片、P99 达 `52.82 ms`（`3.52x`）；至 `512` 分片达 `99.42%` 与 `70.42 ms`（`4.69x`）。在线热路径必须禁止大集群无分区键局部索引广播。

### 3.3 虚拟节点（vnodes）再平衡陷阱与双宕不可用概率（Model 3b）

虚拟节点让每台物理节点认领 $`v`$ 个分散令牌段（`num_tokens`），简化扩容并加速并发流恢复 [[11]](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/topo_changes.html)。但历史默认 `num_tokens = 256` 带来两大隐患：一是单机替换或 `repair` 卷入全环节点并拆碎 SSTable [[12]](https://thelastpickle.com/blog/2019/02/21/set-up-a-cluster-with-even-token-distribution.html)；二是把双节点同时故障的不可用概率拉满。

在 `RF=3`、`QUORUM`（`W=2, R=2`）下，任意令牌段只要同时失去 `2/3` 副本即不可用。$`M`$ 节点、每节点 $`v`$ 个令牌时，单令牌（$`v=1`$）每节点仅与 `4` 个近邻共享区间，精确双宕风险为 $`4/(M-1)`$；随机 $`v`$ 令牌全环共 $`M \cdot v`$ 个令牌边界，每处引入 `2` 条新节点相邻配对，落入 $`\binom{M}{2}`$ 对节点中：

$$P_{\text{unavail}}(M, v=1) = \frac{4}{M - 1}, \qquad P_{\text{unavail}}(M, v) \approx 1 - \left(1 - \frac{2}{\binom{M}{2}}\right)^{M \cdot v} \approx 1 - \exp\!\left(-\frac{4v}{M - 1}\right)$$

`calc/23.py` Model 3b 解析值与 `M=48` 的均匀随机令牌环模拟结果（`v=1..16` 各 `2,000` 次、`v=256` `200` 次）绝对偏差小于 `0.5` 个百分点：

```bash
$ python3 calc/23.py | sed -n '/MODEL 3b/,/MODEL 4/p'
=== MODEL 3b: Vnodes Dual-Node Outage Unavailability Probability (RF=3, QUORUM) ===
  M=12 | v=1:  36.36% | v=4:  77.17% | v=8:  94.79% | v=16:  99.73% | v=256: 100.00%
  M=24 | v=1:  17.39% | v=4:  50.25% | v=8:  75.25% | v=16:  93.87% | v=256: 100.00%
  M=48 | v=1:   8.51% | v=4:  28.87% | v=8:  49.41% | v=16:  74.41% | v=256: 100.00%
  M=96 | v=1:   4.21% | v=4:  15.50% | v=8:  28.60% | v=16:  49.02% | v=256: 100.00%
  M=48 Exact Ring Simulation: {1: 8.51, 4: 29.31, 8: 49.84, 16: 74.81, 256: 100.0}
```

![num_tokens=256 让 48 节点集群双宕机必丢仲裁](assets/23-leaderless-quorum-consistency/fig-06.svg)

`num_tokens = 256` 使 `48` 与 `96` 节点集群任意两机同时故障丢仲裁概率恒为 `100.00%`。因此 Cassandra 4.0（CASSANDRA-13701）将默认降至 `16`，并建议超 `50` 节点停用 `16`、超 `30` 节点压至 `num_tokens = 4` 配预测令牌分配（`allocate_tokens_for_local_replication_factor = 3`），将 `48` 节点风险压回 `28.87%`（`96` 节点 `15.50%`）[[34]](https://cassandra.apache.org/doc/latest/cassandra/getting-started/production.html) [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)。存量集群无法原地改 `num_tokens`，须借新数据中心迁环；ScyllaDB 则以 Raft 调度的动态 Tablets 模型从架构层替代静态令牌环 [[29]](https://docs.scylladb.com/manual/stable/architecture/tablets.html)。

## 第 4 章 · 一致性谱系与工程选型：线性一致性、因果一致性、会话保证与全序广播

DDIA 第 9 章将分布式一致性拉成一条清晰坐标轴，让架构评审不再停留在模糊的“强一致/弱一致”口号上 [[2]](https://dataintensive.net/)。

### 4.1 严格区分线性一致性与可串行化

- **线性一致性（Linearizability）**：Herlihy & Wing（1990）定义的单对象实时新鲜度属性 [[30]](https://cs.brown.edu/people/mph/HerlihyW90/p463-herlihy.pdf)。系统对外呈现“单副本且每次读写瞬间生效”错觉：写 `x=2` 返回后或任一读观察到 `x=2` 后，后续所有读都必须看到 `x=2` 或更新值。适用于锁、选主、全局唯一约束与跨通道依赖，但不防多键写偏斜。
- **可串行化（Serializability）**：多对象事务隔离属性（见 [DATA-02](./02-mvcc-locks-isolation.md)），要求并发事务等价于某种串行顺序，但不强求该顺序匹配真实物理时间。
- **严格可串行化（Strict Serializability）**：线性一致 + 可串行化叠加（如 Spanner / CockroachDB，见 [DATA-07](./07-clock-lease-fencing.md)、[DATA-12](./12-newsql-distributed-sql.md)）。

### 4.2 CAP 误读辨析与 PACELC 真实代价

Gilbert & Lynch（2002）证明异步网络分区（P）下线性一致（C）与每非崩溃节点必有非错响应（A）不可兼得 [[31]](https://users.ece.cmu.edu/~adrian/731-sp04/readings/GL-cap.pdf)。工程界常把 CAP 误读为“三选二（选 CA）”，但分区是物理现实无法勾选关闭。Abadi（2012）的 PACELC 更贴近日常运维：发生分区（P）时权衡 A 与 C；平时无分区（E）时权衡延迟（L）与一致性（C）[[13]](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf)。Dynamo / Cassandra / Riak 属 `PA/EL`，跨区 Raft 与 Paxos LWT 属 `PC/EC`——即便全年不断网，线性一致仍必付跨区同步 RTT。

### 4.3 高性价比护栏：会话保证与因果一致性

Terry 等人（1994）在 Bayou 中提出四条可组合会话保证，能在无主副本上以低代价堵住大部分体验漏洞 [[32]](https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/SessionGuaranteesBayou.pdf)：

1. **读己之写（Read-Your-Writes）**：写入后立即可见自身修改（靠会话携带版本号或短窗粘滞副本）。
2. **单调读（Monotonic Reads）**：同一会话不出现版本倒退（按用户粘滞副本或过滤低版本副本）。
3. **写后读传递（Writes Follow Reads）**：基于读到 `Q` 写出的 `A`，任何看见 `A` 的读者必能看见 `Q`（附带因果依赖上下文）。
4. **单调写（Monotonic Writes）**：同一会话写入在所有副本按提交顺序生效。

推广至跨会话全局偏序即因果一致性（Causal Consistency）：凡因果相关操作（`a -> b`）全网同序可见，并发操作（`a || b`）可乱序收敛 [[2]](https://dataintensive.net/)。Mahajan、Alvisi 与 Dahlin（2011）证明，在不牺牲网络分区下永远可用与单向收敛的前提下，实时因果一致性（RTC）是理论上可达到的最强一致性模型 [[14]](https://www.cs.utexas.edu/~lorenzo/papers/cac-tr.pdf)。它无需跨区同步锁即可满足社交、IM、评论与协作场景，唯一越不过的硬边界是跨分区并发唯一性裁决。

### 4.4 全序广播、线性一致存储与共识的等价性

Chandra & Toueg（1996）[[17]](https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/p225-chandra.pdf) 与 DDIA 第 9 章 [[2]](https://dataintensive.net/) 确立了压轴等价定理：共识（Paxos / Raft / ZAB）、全序广播（所有节点可靠同序投递）与线性一致 CAS 寄存器三者在数学上彼此等价——多轮共识构成全序日志；向全序日志追加唯一性声明或读栅栏即可实现线性一致 CAS；反过来，凭线性一致自增 CAS 分配序号即得全序广播，竞争写入首个值即解决共识。因此任何宣称“无共识协调却跨机房零延迟提供线性一致锁”的方案在理论上必有破口。

![共识、全序广播与线性一致存储三者在理论上彼此等价](assets/23-leaderless-quorum-consistency/fig-08.svg)

### 4.5 量化算术（Model 4）：跨区域线性一致 vs 因果一致的延迟与吞吐上限

设同城 RTT `1.5 ms`、本地 Commit Log `fsync` `0.8 ms`、跨三区次近地域仲裁 RTT `35.0 ms`。Cassandra 单分区 LWT（`IF NOT EXISTS`）默认走 `4-RTT` Paxos v1（`Prepare → Read → Propose → Commit`；4.1+/5.0 可选 `paxos_variant: v2` 压至 `2-RTT`）[[15]](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html) [[35]](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)，ScyllaDB 将旧行读搭便车合进 `Prepare` 压至 `3-RTT` 并强制同步刷 Commit Log [[16]](https://docs.scylladb.com/manual/stable/features/lwt.html) [[36]](https://docs.scylladb.com/manual/stable/kb/lwt-differences.html)。用 `calc/23.py` Model 4 复算五档延迟与单热键串行吞吐上限：

```bash
$ python3 calc/23.py | sed -n '/MODEL 4/,/MODEL 5/p'
=== MODEL 4: Consistency Spectrum Latency & Single-Key Throughput ===
  LOCAL_ONE (最终一致)               | Local p50=  2.3 p99=  5.5 ms (434.8 ops/s) | WAN p50=  2.3 p99=  5.5 ms (434.8 ops/s) | 是 (AP)
  LOCAL_QUORUM + 因果上下文           | Local p50=  3.2 p99=  8.5 ms (312.5 ops/s) | WAN p50=  3.2 p99=  8.5 ms (312.5 ops/s) | 是 (AP+因果)
  EACH_QUORUM / 跨区 Raft 写        | Local p50=  3.2 p99=  8.5 ms (312.5 ops/s) | WAN p50= 37.3 p99= 52.0 ms ( 26.8 ops/s) | 否 (CP/停写)
  ScyllaDB LWT (3-RTT Paxos)     | Local p50=  7.7 p99= 18.5 ms (129.9 ops/s) | WAN p50=107.4 p99=145.0 ms (  9.3 ops/s) | 否 (CP/线性一致)
  Cassandra LWT (4-RTT Paxos)    | Local p50= 10.2 p99= 24.0 ms ( 98.0 ops/s) | WAN p50=143.2 p99=192.0 ms (  7.0 ops/s) | 否 (CP/线性一致)
```

![跨区线性一致付出百毫秒延迟，因果一致保本地 3.2 ms](assets/23-leaderless-quorum-consistency/fig-07.svg)

常规热路径应锚定 `LOCAL_QUORUM + 因果上下文`（本地 `3.2 ms`、`312.5 ops/s`、断网可写）；确需跨区强一致写时，强主 Raft（`1-RTT` WAN、`37.3 ms`、`26.8 ops/s`）远优于无主 `3–4 RTT` Paxos LWT（`107.4–143.2 ms`、`9.3–7.0 ops/s`）。且读取 LWT 写入的分区必须显式指定 `SERIAL` / `LOCAL_SERIAL`，禁混用普通 `QUORUM` 读 [[16]](https://docs.scylladb.com/manual/stable/features/lwt.html)。

## 第 5 章 · 三起公开案例与一组示意推演

### 5.1 【公开事件·审计报告】Jepsen 对 Scylla 4.2-rc3 的一致性审计（2020-12-23）

2020 年 12 月 23 日，Jepsen 发布社区版 Scylla `4.2-rc3` 审计报告，披露 `7` 项缺陷 [[22]](https://jepsen.io/analyses/scylla-4.2-rc3)：其一，健康无故障集群中 LWT 仍因行哈希不完整等缺陷出现陈旧读与多时间线脑裂（`4.2` / `4.3.rc1` 修复）；其二，虽 LWT 自身走 Paxos，但集群拓扑仍沿用最终一致的 Gossip 协议，节点变更或 `nodetool remove` 与网络分区并发时各节点对法定人数成员看法分裂引发 LWT 脑裂，直接推动 ScyllaDB 将成员管理全面迁往 Raft；其三，普通非 LWT 并发写哪怕配 `QUORUM` 或 `ALL`，仍因 LWW 时间戳仲裁与碰撞混杂不同操作的列值，不具备原文档宣称的隔离性（审计后文档移除该声明），此外还检出 LWT 中止读（`4.2.1` 修复）与批处理漏返行（`4.3.rc1` 修复）[[22]](https://jepsen.io/analyses/scylla-4.2-rc3)。

### 5.2 【厂商公告】Discord 从 177 节点 Cassandra 迁移至 72 节点 ScyllaDB（2023-03-06）

2023 年 3 月 6 日，Discord 工程团队公布将数万亿消息库从 `177` 台 Cassandra（单机 `4 TB`）迁至 `72` 台 C++ Shard-per-Core ScyllaDB（单机 `9 TB`）的复盘 [[33]](https://discord.com/blog/how-discord-stores-trillions-of-messages)。原集群按 `(channel_id, bucket)` 分区，大频道热分区并发读叠加 JVM GC 停顿与昂贵 Compaction 导致频繁告警与尾延迟抖动；迁移末尾更撞上 Cassandra 中从未合并掉的巨型墓碑令牌段导致迁移器反复超时，手动 Compaction 清理墓碑后数秒内即收官。配合 Rust 数据服务层按一致性哈希路由做同键请求合并（Request Coalescing），历史消息读 `p99` 从 `40–125 ms` 降至平稳 `15 ms`，消息写 `p99` 从 `5–70 ms` 收敛至 `5 ms` [[33]](https://discord.com/blog/how-discord-stores-trillions-of-messages)。

### 5.3 【公开事件·审计报告】Jepsen 对 Riak 宽松仲裁 / LWW 与 Cassandra 2.0 早期 LWT 的审计（2013）

2013 年 Jepsen 故障注入实测留下两条教科书级基线：在 Riak `lww-sloppy-quorum`（默认 `allow-mult = false`）测试中，甚至在无分区的健康集群里并发写入 `2,000` 条全部返回成功确认，最终仅存活 `566` 条、永久丢失 `1,434` 条（`71.7%` 丢写率），改开兄弟值（`allow-mult = true`）并用 CRDT 合并才实现 `100%` 保留 [[7]](https://aphyr.com/posts/285-call-me-maybe-riak)；在 Cassandra 2.0.0 审计中，普通 LWW 集合写丢掉 `285 / 1,009` 条确认写（`28.25%`），而早期 `4-RTT` Paxos LWT 在无分区下即触发死锁并暴露 `#6012`（单轮 Paxos 接受多提案致 `1%–5%` 丢写）与 `#6013`（高假阴性率）两个实现缺陷（后在社区修复）[[23]](https://aphyr.com/posts/294-call-me-maybe-cassandra)。

### 5.4 【示意】48 节点无主 KV 集群复合故障量化推演（Model 5）

设某 `48` 节点无主集群（`RF=3`、`LOCAL_QUORUM`、遗留 `num_tokens=256`、允许 Hint 顶替仲裁、活跃订单表建无分区键局部 `2i`）因凭证过期连续 `14` 天漏跑 `nodetool repair -pr`（越过 `10` 天 `gc_grace_seconds`），叠加定时批删与 `4` 分钟（`240 s`）跨机架端口抖动。按 `calc/23.py` Model 5 对比加固前后：

| 故障维度 | 加固前（高风险组合） | 加固后（工程基线） | 量化改善（`calc/23.py`） |
|---|---|---|---|
| 双机同时故障丢仲裁概率 | `100.00%`（`num_tokens = 256`） | `28.87%`（`num_tokens = 4` + 预测分配） | 风险降 `71.13` 个百分点（Model 3b） |
| `4` 分钟机架抖动期脏读率 | `33.33%`（`1` 主 + `1` Hint） | `0.00%`（严格 `LOCAL_QUORUM` 拒 Hint） | 封堵交集破口（Model 1） |
| 热点批删分区读延迟（`35,000` 墓碑） | `88.70 ms`（`351.0x` 扫描） | `3.70 ms`（`<= 1,000` 墓碑 + `TWCS`） | 延迟降 `95.8%`，防复活（Model 2b） |
| `48` 节点局部 2i 慢查率与 P99 | `38.27%` 超 `15 ms`，P99 `42.47 ms` | `1.00%` 超 `15 ms`，P99 `15.00 ms` | 迁 LSI/反查表，P99 降 `64.7%`（Model 3a） |

## 第 6 章 · Runbook：无主集群仲裁一致性、修复风暴与二级索引排障 12 步清单

遇陈旧读、墓碑报错、`repair` 打满带宽或 LWT 超时告警时，按下图四路定界树分流并逐项执行 12 步清单：

![无主集群陈旧读、修复风暴与索引长尾四路排障定界树](assets/23-leaderless-quorum-consistency/fig-09.svg)

- [ ] **1. 核查集群环拓扑与离线超时节点**：运行 `nodetool status <ks>` 与 `nodetool describecluster`。判据：全部节点 `UN`，Schema Version 全局唯一，零节点离线超 `3 h`（`max_hint_window`）。动作：`DN` 超 `gc_grace_seconds`（`10` 天）节点严禁直启回环，改走清盘 `replace_address` 防僵尸复活。
- [ ] **2. 审计一致性档位与 Hints 积压**：运行 `nodetool tpstats`（盯 `HintsDispatcher`）并查 PromQL `rate(cassandra_storage_hints_total[5m])`。判据：强需求路径为 `LOCAL_QUORUM`（`W=2, R=2`），Hints 目录 `< 1 GiB` 且 `Pending == 0`。动作：排查 `LOCAL_ONE` 写后即读陈旧（可达 `38.02%`）并切回严格仲裁或会话版本粘滞。
- [ ] **3. 核验全环时钟偏移防 LWW 丢写与未来墓碑**：全节点跑 `chronyc tracking`。判据：`System time` 偏移 `< 5 ms`，零时钟前跳。动作：偏移超 `50 ms` 节点立即摘离协调入口并排查未来时间戳墓碑；余额与唯一约束表禁用普通 LWW。
- [ ] **4. 核对 `BLOCKING` 读修复与摘要失配率**：运行 `cqlsh -e "DESCRIBE TABLE <ks>.<table>;"` 及 PromQL `rate(cassandra_client_request_read_repair_blocking_total[5m])`。判据：单调仲裁读表配 `read_repair = 'BLOCKING'`，稳态读修复触发率 `< 0.5%`。动作：超 `5%` 时排查底层网络丢包与节点丢写，勿盲改 `NONE`。
- [ ] **5. 巡检反熵修复新鲜度 vs `gc_grace_seconds`**：比对最近 `nodetool repair -pr` 完成时间与 `cqlsh -e "SELECT table_name, gc_grace_seconds FROM system_schema.tables WHERE keyspace_name='<ks>';"`。判据：最久未修节点距今 `< 0.7 * gc_grace_seconds`（默认 `<= 7` 天）。动作：距红线不足 `48 h` 立即优先补跑 `-pr` 并在必要时临时上调 `gc_grace_seconds`。
- [ ] **6. 限流 Merkle 树修复 I/O 与过修复风暴**：运行 `nodetool netstats`、`nodetool getstreamthroughput` 与 `iostat -xz 1`。判据：修复期网卡 `< 60%`、磁盘 `%util < 75%`、Old Gen `< 75%`。动作：遇数十 GiB 过修复风暴立刻执行 `nodetool setstreamthroughput -m 100`（MiB/s；Cassandra 4.0 及更早版本默认单位为 Mb/s，不带 `-m` 设 `800`）并切分令牌段错峰增量修复。
- [ ] **7. 定位高墓碑表与队列反模式**：运行 `nodetool tablestats <ks>.<table>` 核对 `Maximum tombstones per slice` 及日志 `Read .* tombstone cells`。判据：均值 `< 100`、峰值 `< 1,000`，零 `100,000` 熔断报错。动作：紧急对目标段跑 `nodetool compact <ks> <table>` 清过期墓碑，长期改时间桶分区 + `TWCS`。
- [ ] **8. 拦截无分区键局部二级索引 Scatter-Gather**：在 `cqlsh` 开启 `TRACING ON;` 复现慢查或审 `ALLOW FILTERING` / `2i` 日志。判据：热路径扇出分片数 `P == 1`（硬上限 `<= 4`），P99 偏离单分片 `< 1.5x`。动作：限流或下线全环广播查询，迁至同分区键 LSI 或全局反查表。
- [ ] **9. 治理热点分区与并发读放大**：运行 `nodetool toppartitions <ks> <table> 30000` 与 `nodetool tablehistograms <ks> <table>`。判据：单分区 `< 100 MiB`（红线 `< 1 GiB`），Top-1 热分区占单机 QPS `< 5%`。动作：在无状态数据服务层加一致性哈希与同键请求合并（Request Coalescing），并拆分时间桶。
- [ ] **10. 审计 `num_tokens` 双宕风险与串行维护**：运行 `grep -E "num_tokens|allocate_tokens" /etc/cassandra/cassandra.yaml`。判据：`30+` 节点新集群 `num_tokens <= 4`（或 ScyllaDB Tablets），双宕风险 `< 30%`。动作：存量 `256` 集群维护期严格单台串行重启（等 `UN` + Hints 清零），扩容借新 DC 迁低令牌。
- [ ] **11. 诊断 LWT 争用活锁与 `SERIAL` 读配对**：查 PromQL `histogram_quantile(0.99, rate(cassandra_client_request_cas_write_latency_bucket[5m]))` 与 `rate(cassandra_client_request_cas_contention_total[5m])`。判据：同城 LWT 写 P99 `< 30 ms`，跨区单键 `< 5 ops/s`，冲突重试 `< 2%`，读须配 `SERIAL` / `LOCAL_SERIAL`。动作：高频热键迁出跨区 LWT 至单元化单写或 Raft。
- [ ] **12. 严守成员变更单步串行防 Gossip 视图分裂**：变更前跑 `nodetool gossipinfo` 与 `nodetool status`。判据：全集群任意时刻最多 `1` 项 `bootstrap` / `decommission` / `removenode` 在途且无网络分区。动作：故障期并发变更引发视图分歧时立即冻结后续变更，待 Gossip 收敛并跑完 `nodetool repair -pr` 再恢复。

## 延伸阅读

- 📎 [DATA-02｜存储引擎｜MVCC、锁矩阵与事务隔离：PostgreSQL 快照读、InnoDB 间隙锁死锁与写偏斜防线](./02-mvcc-locks-isolation.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：对照多对象可串行化隔离与 LSM 墓碑覆影回收机制。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：对照强主 Raft `1-RTT` 提交、NTP 频偏击穿 LWW 与 TrueTime / HLC 外部一致。
- 📎 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md) 与 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：反查表两跳寻址、单元化锚定与多主 CRDT 收敛。
- 📎 [DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md) 与 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：速查全书 Runbook 与本篇 `calc/23.py` 算术模型。

## 参考文献

[1] Giuseppe DeCandia et al. Dynamo: Amazon's Highly Available Key-value Store (ACM SOSP, 2007) [https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)

[2] Martin Kleppmann. Designing Data-Intensive Applications (O'Reilly Media, 2017) [https://dataintensive.net/](https://dataintensive.net/)

[3] Peter Bailis, Shivaram Venkataraman, Michael J. Franklin, Joseph M. Hellerstein & Ion Stoica. Probabilistically Bounded Staleness for Practical Partial Quorums (PVLDB, Vol. 5, No. 8, 2012) [https://arxiv.org/abs/1204.6082](https://arxiv.org/abs/1204.6082)

[4] Apache Cassandra Project. Anti-Entropy Repair (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html)

[5] Apache Cassandra Project. Tombstones (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html)

[6] Alain Rodriguez. About Deletes and Tombstones in Cassandra (The Last Pickle, 2016) [https://thelastpickle.com/blog/2016/07/27/about-deletes-and-tombstones.html](https://thelastpickle.com/blog/2016/07/27/about-deletes-and-tombstones.html)

[7] Kyle Kingsbury. Call Me Maybe: Riak (Aphyr, 2013-05-19) [https://aphyr.com/posts/285-call-me-maybe-riak](https://aphyr.com/posts/285-call-me-maybe-riak)

[8] Nuno M. Preguiça, Carlos Baquero, Paulo Sérgio Almeida, Victor Fonte & Ricardo Gonçalves. Dotted Version Vectors: Logical Clocks for Optimistic Replication (arXiv:1011.5808, 2010) [https://arxiv.org/abs/1011.5808](https://arxiv.org/abs/1011.5808)

[9] Riak KV Documentation. Causal Context and Dotted Version Vectors (Riak KV 2.2 Docs) [https://docs.riak.com/riak/kv/latest/learn/concepts/causal-context/index.html](https://docs.riak.com/riak/kv/latest/learn/concepts/causal-context/index.html)

[10] Jeffrey Dean & Luiz André Barroso. The Tail at Scale (Communications of the ACM, Vol. 56, No. 2, 2013) [https://research.google/pubs/the-tail-at-scale/](https://research.google/pubs/the-tail-at-scale/)

[11] Apache Cassandra Project. Adding, Replacing, Moving and Removing Nodes: Vnodes and num_tokens (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/managing/operating/topo_changes.html](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/topo_changes.html)

[12] Anthony Grasso. How To Set Up A Cluster With Even Token Distribution (The Last Pickle, 2019) [https://thelastpickle.com/blog/2019/02/21/set-up-a-cluster-with-even-token-distribution.html](https://thelastpickle.com/blog/2019/02/21/set-up-a-cluster-with-even-token-distribution.html)

[13] Daniel J. Abadi. Consistency Tradeoffs in Modern Distributed Database System Design: CAP is Only Part of the Story (IEEE Computer, Vol. 45, No. 2, 2012) [https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf)

[14] Prince Mahajan, Lorenzo Alvisi & Mike Dahlin. Consistency, Availability, and Convergence (UTCS Technical Report TR-11-22, 2011) [https://www.cs.utexas.edu/~lorenzo/papers/cac-tr.pdf](https://www.cs.utexas.edu/~lorenzo/papers/cac-tr.pdf)

[15] Apache Cassandra Project. Data Manipulation: CQL DML and Lightweight Transactions (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html)

[16] ScyllaDB Documentation. Lightweight Transactions (ScyllaDB Manual) [https://docs.scylladb.com/manual/stable/features/lwt.html](https://docs.scylladb.com/manual/stable/features/lwt.html)

[17] Tushar Deepak Chandra & Sam Toueg. Unreliable Failure Detectors for Reliable Distributed Systems (Journal of the ACM, Vol. 43, No. 2, 1996) [https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/p225-chandra.pdf](https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/p225-chandra.pdf)

[18] Avinash Lakshman & Prashant Malik. Cassandra: A Decentralized Structured Storage System (LADIS 2009 / ACM SIGOPS OSR, 2010) [https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf](https://www.cs.cornell.edu/projects/ladis2009/papers/lakshman-ladis2009.pdf)

[19] Apache Cassandra Project. Dynamo Architecture (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)

[20] Apache Cassandra Project. Read Repair (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/managing/operating/read_repair.html](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/read_repair.html)

[21] Apache Cassandra Project. Hints and Hinted Handoff (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/managing/operating/hints.html](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/hints.html)

[22] Kyle Kingsbury. Jepsen: Scylla 4.2-rc3 (Jepsen.io, 2020-12-23) [https://jepsen.io/analyses/scylla-4.2-rc3](https://jepsen.io/analyses/scylla-4.2-rc3)

[23] Kyle Kingsbury. Call Me Maybe: Cassandra (Aphyr, 2013-09-25) [https://aphyr.com/posts/294-call-me-maybe-cassandra](https://aphyr.com/posts/294-call-me-maybe-cassandra)

[24] Leslie Lamport. Time, Clocks, and the Ordering of Events in a Distributed System (Communications of the ACM, Vol. 21, No. 7, 1978) [https://lamport.azurewebsites.net/pubs/time-clocks.pdf](https://lamport.azurewebsites.net/pubs/time-clocks.pdf)

[25] Apache Cassandra Project. Secondary Indexes (2i) Overview (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/2i/2i-overview.html](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/2i/2i-overview.html)

[26] Apache Cassandra Project. Storage-Attached Indexing (SAI) Overview (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/sai/sai-overview.html](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/sai/sai-overview.html)

[27] ScyllaDB Documentation. Global Secondary Indexes (ScyllaDB Manual) [https://docs.scylladb.com/manual/stable/cql/secondary-indexes.html](https://docs.scylladb.com/manual/stable/cql/secondary-indexes.html)

[28] ScyllaDB Documentation. Local Secondary Indexes (ScyllaDB Manual) [https://docs.scylladb.com/manual/stable/features/local-secondary-indexes.html](https://docs.scylladb.com/manual/stable/features/local-secondary-indexes.html)

[29] ScyllaDB Documentation. Data Distribution with Tablets (ScyllaDB Manual) [https://docs.scylladb.com/manual/stable/architecture/tablets.html](https://docs.scylladb.com/manual/stable/architecture/tablets.html)

[30] Maurice P. Herlihy & Jeannette M. Wing. Linearizability: A Correctness Condition for Concurrent Objects (ACM TOPLAS, Vol. 12, No. 3, 1990) [https://cs.brown.edu/people/mph/HerlihyW90/p463-herlihy.pdf](https://cs.brown.edu/people/mph/HerlihyW90/p463-herlihy.pdf)

[31] Seth Gilbert & Nancy A. Lynch. Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services (ACM SIGACT News, Vol. 33, No. 2, 2002) [https://users.ece.cmu.edu/~adrian/731-sp04/readings/GL-cap.pdf](https://users.ece.cmu.edu/~adrian/731-sp04/readings/GL-cap.pdf)

[32] Douglas B. Terry et al. Session Guarantees for Weakly Consistent Replicated Data (IEEE PDIS, 1994) [https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/SessionGuaranteesBayou.pdf](https://www.cs.utexas.edu/~lorenzo/corsi/cs380d/papers/SessionGuaranteesBayou.pdf)

[33] Bo Ingram. How Discord Stores Trillions of Messages (Discord Engineering Blog, 2023-03-06) [https://discord.com/blog/how-discord-stores-trillions-of-messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)

[34] Apache Cassandra Project. Production Recommendations: Tokens (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/getting-started/production.html](https://cassandra.apache.org/doc/latest/cassandra/getting-started/production.html)

[35] Apache Cassandra Project. The cassandra.yaml Configuration File (Apache Cassandra 5.0 Docs) [https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html](https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html)

[36] ScyllaDB Documentation. How does ScyllaDB LWT Differ from Apache Cassandra? (ScyllaDB Manual) [https://docs.scylladb.com/manual/stable/kb/lwt-differences.html](https://docs.scylladb.com/manual/stable/kb/lwt-differences.html)

---

上一篇：[DATA-20｜AI 数据底座｜向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池](./20-vector-db-kv-store.md) · [目录](./README.md) · 下一篇：[DATA-24｜缓存与流存储｜派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次](./24-derived-data-stream-consistency.md)
