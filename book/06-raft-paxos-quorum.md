# DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为

> **一句话**：把单机存储引擎复制成 `3` 或 `5` 个副本并不自动带来高可用与强一致——唯有守住法定人数交集 $`R + W > N`$ 与跨三故障域摆位、遵守 Raft 本任期提交铁律阻断旧日志覆写、用 `ReadIndex` 心跳屏障替代裸读内存，并开启 `Pre-Vote` 与单步成员变更防御部分网络分区，多数派状态机才能在断网、丢包与宕机下既不丢已提交写入也不吐出脏数据。
>
> 🎯 **这篇文档解决什么问题**：运维 etcd、TiKV、CockroachDB、Consul 等多数派共识集群时，最典型的四类事故是——采购 `4` 节点集群或把 `3` 副本按 `2-1` 摆进两机房，结果坏 `2` 台机器或主机房断电直接停写；误以为“直读 Leader 内存”天然强一致，在网络分区瞬间吐出陈旧脏值；漏开 `Pre-Vote` 导致单向丢包的孤岛节点把任期（Term）空刷上百，网络愈合瞬间逼退健康现主；扩容时一次性切入多节点配置，在过渡窗口裂出双主。本篇从法定人数概率算术、Raft 状态机不变量、强一致读路径到非对称分区活锁，建立可复算、可验证的工程护栏。
>
> 使用方式：第 1 章复算 `(N, W, R)` 容错度、可用率及跨地域 `2-2-1` 延迟裁决；第 2 章拆解 Term 逻辑时钟、日志匹配、复制流控与 Figure 8 本任期提交铁律；第 3 章对比 `Log Read`、`ReadIndex`、`Follower Read` 与 `LeaseRead`；第 4 章剖析 `Pre-Vote`、单步成员变更与 `A-B-C` 桥接分区活锁；第 5 章复盘 Cloudflare、Jepsen 与慢盘切主事故。线上告警请直翻第 6 章执行 12 步排障清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **偶数节点是容量反模式，`N=4` 比 `N=3` 多花 `33%` 硬件成本，容错停在 `1` 台且理论写可用率反降**。按 `tools/arith.py quorum`（`p = 99.9%`）复算：`N=3, W=2, R=2` 容忍 `1` 台故障，写可用率 `99.999700%`；`N=4, W=3, R=3` 仍只容忍 `1` 台故障（挂 `2` 台即停写），写可用率反跌至 `99.999401%`；升至 `N=5, W=3, R=3` 才容忍 `2` 台故障并达 `99.999999%` [[5]](https://dl.acm.org/doi/10.1145/800215.806583) [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/)。
- **跨两机房 `2-1` 摆位防不住大机房断电，跨三区 `2-2-1` 的提交延迟由“次近机房”决定**。双机房 `2-1` 在主机房断电后仅剩 `1/3` 必停摆；跨美西（`2 ms`）、美中（`35 ms`）、美东（`70 ms`）按 `2-2-1` 部署 `5` 副本时，美西主节点凑齐本地 `2` 票加美中 `1` 票（`3/5`）即在 `35 ms` 提交，且任一区全灭仍保 `3` 票存活 [[13]](https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals) [[14]](https://research.google/pubs/spanner-googles-globally-distributed-database/)。
- **复制满多数派不等于已提交，Raft 严禁按副本计数直接提交旧任期日志**。在 Figure 8 序列中 [[3]](https://raft.github.io/raft.pdf)，旧条目 `(index=2, term=2)` 纵使推满 `3/5` 节点，若 `Term 4` 主节点崩溃前未提交本任期条目，持有 `(index=2, term=3)` 的节点仍可赢下 `Term 5` 并覆写全集群。新主上任必须先提交一条本任期 `no-op` 空日志以间接锁定历史 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)。
- **裸读 Leader 内存无法保证线性一致，`ReadIndex` 用 `0` 磁盘写与 `1` 次轻量心跳 RTT 换无时钟假设强一致读**。旧主被隔离进少数派窗口期内直读内存必吐脏值 [[7]](https://dl.acm.org/doi/10.1145/78969.78972) [[18]](https://jepsen.io/analyses/etcd-3.4.3)。`ReadIndex` 记录 `commitIndex`、经一轮多数派心跳验主、待 `appliedIndex >= readIndex` 后返回，并支持 `Follower Read` 由从库就近分担读流量 [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md) [[12]](https://tikv.org/deep-dive/scalability/follower-read/)。
- **生产必须开启 `Pre-Vote` 与 `CheckQuorum`，严禁一次性切入多节点成员配置**。单向断连孤岛若未开 `Pre-Vote` 会把任期空刷至 `104` 并在愈合时逼退 `Term 4` 现主 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[17]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)；`3` 扩 `5` 须先以无投票权 `Learner` 追快照，再拆成两次单节点 `ConfChange` 升格，阻断双多数派脑裂 [[3]](https://raft.github.io/raft.pdf) [[11]](https://etcd.io/docs/v3.5/learning/design-learner/)。

本文是全书**复制与共识**维度的奠基篇：承接单机 `WAL / fsync` 与快照恢复（见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-05](./05-corruption-backup-pitr.md)），并为时钟租约与 Fencing Token（见 [DATA-07](./07-clock-lease-fencing.md)）、etcd / ZooKeeper 控制面治理（见 [DATA-08](./08-etcd-zk-controlplane.md)）及分布式 SQL 多分片共识（见 [DATA-12](./12-newsql-distributed-sql.md)）提供协议底座。底层路由收敛见 [`SRE-Network`](https://zyaochen.github.io/sre-network/)。

![多数派共识靠任期单调、日志匹配、本任期提交与读屏障闭合](assets/06-raft-paxos-quorum/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 法定人数与拓扑算术 | 为什么不建 `4` 节点或双机房共识组？跨三地延迟怎么算？ | 抽屉原理 $`R+W>N`$、二项可用率、`2-2-1` 拓扑 | `arith.py quorum`、Non-Voting 副本 |
| 第 2 章 · 选主复制与 Figure 8 | 如何保证不裂双主、不丢已提交日志？旧任期日志为何不能直提？ | Term 逻辑时钟、日志匹配归纳、本任期 `no-op` | `raft_term`、`Probe/Replicate/Snapshot` |
| 第 3 章 · 线性一致读路径 | 直读主节点为何会脏读？如何零刷盘且跨地域低延迟强一致读？ | Linearizability、`ReadIndex` 合并、`Follower Read` | `read_index_failed`、`committed - applied` |
| 第 4 章 · 分区、Pre-Vote 与扩缩容 | 单向丢包为何引发切主？`3` 扩 `5` 如何防双主？桥接断连怎么破？ | `Pre-Vote`、`CheckQuorum`、`Learner`、主动禅让 | `--enable-prevote`、`member add --learner` |
| 第 5–6 章 · 公开事故与 Runbook | 遇 Term 暴涨、写挂起或读毛刺时，前 `5` 分钟如何定位止血？ | Cloudflare 部分分区复盘、Jepsen 验证、12 步清单 | `etcdctl endpoint status`、WAL 拆盘与限速 |

## 第 1 章 · 法定人数算术与跨机房摆位：为什么 `4` 节点比 `3` 节点更脆弱，双机房永远防不住整区断电

分布式存储建群时最常见的两个误区，是误以为“`4` 节点比 `3` 节点更安全”，或误以为“把 `3` 副本按 `2-1` 摆进两个同城机房就能实现机房级自动容灾”。用抽屉原理与二项分布算清交集后便知，前者降可用性，后者遇主机房断电必停摆。

### 1.1 抽屉原理、严格法定人数交集 $`R + W > N`$ 与非对称法定人数

Gifford 加权投票模型 [[5]](https://dl.acm.org/doi/10.1145/800215.806583) 与 Lamport 的 Paxos 协议 [[1]](https://dl.acm.org/doi/10.1145/279227.279229) [[2]](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf) 共享同一条**抽屉原理**底线。设总副本数为 $`N`$，写确认法定人数为 $`W`$，读或选主拉票法定人数为 $`R`$，只要满足：

$$R + W > N \iff |Q_R \cap Q_W| \ge R + W - N \ge 1$$

任意写集合 $`Q_W`$ 与任意读/选主集合 $`Q_R`$ 至少重叠 $`\text{overlap} = R + W - N`$ 个节点，携带单调递增 `(term, index)` 读取最高版本即可观测最新提交。对称多数派取最小整数解 $`W = R = \lfloor N/2 \rfloor + 1`$，最大容错数 $`f = N - W = \lfloor (N - 1)/2 \rfloor`$。由下取整台阶效应可知，从奇数 $`2f+1`$ 增至偶数 $`2f+2`$ 时，多数派门槛升至 $`f+2`$，容错数 $`f`$ 原地踏步。

Howard 等人在 **Flexible Paxos** 中进一步证明 [[8]](https://arxiv.org/abs/1608.06696)：共识协议仅要求**选主法定人数 $`Q_1`$ 与日志复制法定人数 $`Q_2`$ 满足 $`|Q_1| + |Q_2| > N`$**，同任期连续复制的 $`Q_2`$ 之间无需自交。在非对称配置中，取 $`N = 5, W = 4, R = 2`$（`overlap=1`）可牺牲写容错（`1 台`）换取 `3 台` 读容错；而取 $`N = 5, W = 2, R = 2`$（`overlap=0`）因无交集退化为最终一致。

### 1.2 二项分布可用率复算：为什么 `4` 节点写可用性反而不如 `3` 节点

设 $`N`$ 个节点处于独立故障域，单节点可用率为 $`p`$（不可用率 $`q = 1 - p`$），写不可用概率 $`U_W`$ 为存活节点 $`k < W`$ 的二项尾概率（`tools/arith.py quorum`）：

$$U_W(N, W, p) = \sum_{k=0}^{W-1} \binom{N}{k} p^k (1 - p)^{N - k}, \qquad A_W = 1 - U_W$$

取单节点独立可用率 $`p = 99.9\%`$（年停机约 `8.76 h`），复算五组典型 `(N, W, R)` 配置：

```bash
$ for cfg in "3 2 2" "4 3 3" "5 3 3" "5 4 2" "5 2 2"; do
    printf "cfg=(%s) -> " "$cfg"
    python3 tools/arith.py quorum $cfg 99.9
  done
cfg=(3 2 2) -> strict (overlap=1), fault tol W=1/R=1, write avail 99.999700%, read avail 99.999700%
cfg=(4 3 3) -> strict (overlap=2), fault tol W=1/R=1, write avail 99.999401%, read avail 99.999401%
cfg=(5 3 3) -> strict (overlap=1), fault tol W=2/R=2, write avail 99.999999%, read avail 99.999999%
cfg=(5 4 2) -> strict (overlap=1), fault tol W=1/R=3, write avail 99.999002%, read avail 100.000000%
cfg=(5 2 2) -> eventual (overlap=0), fault tol W=3/R=3, write avail 100.000000%, read avail 100.000000%
```

![4 节点集群比 3 节点多花硬件，容错不变且写可用性反降](assets/06-raft-paxos-quorum/fig-02.svg)

1. **`N=3, W=2, R=2`（同城 `3 AZ` 标准共识组）**：`overlap=1`，写/读容错 `1 台 / 1 台`，主导故障项 $`\binom{3}{1} p q^2 \approx 2.997 \times 10^{-6}`$，理论写可用率 **`99.999700%`**。
2. **`N=4, W=3, R=3`（偶数反模式）**：`overlap=2`，写/读容错仍为 **`1 台 / 1 台`**（挂 `2` 台即停写），但任坏 `2` 台的组合数从 $`\binom{3}{2} = 3`$ 翻倍至 $`\binom{4}{2} = 6`$，写可用率跌至 **`99.999401%`** [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/)。若需第 `4` 节点做异地异步备份或只读分析，必须配为无投票权 **`Learner`** [[11]](https://etcd.io/docs/v3.5/learning/design-learner/)。
3. **`N=5, W=3, R=3`（跨区核心库）**：`overlap=1`，写/读容错升至 **`2 台 / 2 台`**，写可用率达 **`99.999999%`**。其核心运维价值在于**变更维护期仍保留容错**：滚动重启 `1` 台期间，`3` 节点集群处于零容错裸奔，而 `5` 节点集群在剩余 `4` 台中仍允许再死 `1` 台而不停写 [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/)。
4. **`N=5, W=4, R=2` 与 `N=5, W=2, R=2`**：前者写可用率 `99.999002%`（容错 `1 台` / `3 台`），适合读多写少配置中心；后者 `overlap=0`（容错 `3 台 / 3 台`，表面可用率 `100.000000%`），丧失强一致，禁用于锁与元数据。

### 1.3 物理故障域与跨地域 RTT 定律：双机房 `2-1` 死局与三机房 `2-2-1` 次近区裁决

一旦多副本共处同一机房供电网，共因故障便击穿独立性假设。在双机房 **`2-1` 摆位**下（`AZ1` 部署 `2` 副本含主，`AZ2` 仅剩 `1` 副本 `< 2`），只要主力 **`AZ1` 整区断电**，`AZ2` 的 `1/3` 永远凑不够多数派而死锁；强行单节点拉起必丢仅落盘在 `AZ1` 的提交（`RPO > 0`）并埋下供电恢复后的分叉隐患。若企业仅有两个主力机房，必须在第三处独立故障域部署纯投票见证节点（Witness）[[14]](https://research.google/pubs/spanner-googles-globally-distributed-database/) [[21]](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)。

跨地域多活标准方案是 CockroachDB 与 Spanner 采用的**三机房 `2-2-1` 五副本拓扑** [[13]](https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals) [[14]](https://research.google/pubs/spanner-googles-globally-distributed-database/)：

![跨 2 机房 2-1 摆位必败于大机房断电，3 机房 2-2-1 靠次近区定延迟](assets/06-raft-paxos-quorum/fig-03.svg)

将 $`N`$ 个副本到 Leader 的往返加刷盘耗时升序排为 $`d_{(1)} \le d_{(2)} \le \dots \le d_{(N)}`$，写提交延迟由**第 $`W`$ 快的副本**裁决：

$$T_{\text{commit}} = d_{(W)} = \text{第 } W \text{ 小的 } (\text{RTT}_{\text{Leader} \to i} + T_{\text{fsync}, i})$$

设美西 `Region1` 部署 `2` 副本（含主，区内跨 AZ RTT `2 ms`）、美中 `Region2` 部署 `2` 副本（RTT `35 ms`）、美东部署 `1` 副本（RTT `70 ms`）。美西主节点并行复制时，本地 `2` 票加美中较快返回的 `1` 票凑齐 `3/5` 即提交，稳态延迟锚定在次近区的 **`35 ms`**，完全屏蔽 `70 ms` 美东长尾；即便美西整区全灭，美中 `2` 票加美东 `1` 票仍余 `2+1=3` 达成法定人数，秒级自动切主且 `RPO = 0` [[13]](https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals)。

## 第 2 章 · Raft 选主、复制流水线与 Figure 8 铁律：任期逻辑时钟如何锁死脑裂与幽灵回滚

Multi-Paxos 允许日志槽位带空洞乱序提交，成员变更与快照截断极难实现正确 [[2]](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf)；Ongaro 与 Ousterhout 在 2014 年提出 **Raft** [[3]](https://raft.github.io/raft.pdf)，以强主模型（Strong Leader）与连续无空洞日志把共识收敛为选主、复制与安全三条公理。

### 2.1 FLP 不可能定理、Term 逻辑时钟与完备性投票过滤

**FLP 不可能定理**指出 [[6]](https://dl.acm.org/doi/10.1145/3149.214121)：纯异步网络只要允许 `1` 个进程崩溃，不存在确定性算法能同时满足安全性（Safety）与活性（Liveness）。Raft 的工程底线是**无条件死守图 1 右侧的四大安全定理**（`Election Safety` 每任期至多 `1` 主、`Leader Append-Only` 只追加不覆写、`Log Matching` 同位置同任期则前缀全同、`State Machine Safety` 同下标必执行相同命令），而靠随机超时（单机房典型 **`150–300 ms`**，etcd 默认 `[1000 ms, 2000 ms)` [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/)）在网络恢复后恢复活性 [[3]](https://raft.github.io/raft.pdf)。

每次返回 RPC 前，节点必须将 `currentTerm`、`votedFor` 与 `log[]`（etcd 中合称 `HardState` 与 `Entries`）`fsync` 落盘 [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md)。`Candidate` 拉票时，投票人对比自身末尾日志 $`(t_v, i_v)`$ 与候选人末尾日志 $`(t_c, i_c)`$，严格按**先比任期、同任期再比下标**过滤：

$$\text{UpToDate}(t_c, i_c;\; t_v, i_v) \iff (t_c > t_v) \;\lor\; (t_c = t_v \land i_c \ge i_v)$$

### 2.2 前缀一致性归纳、快速冲突回退与 etcd/raft 三态流控机

`AppendEntries` 每次携带锚点 `(prevLogIndex, prevLogTerm)`：若 `Follower` 在该位置任期不匹配则拒收；若匹配，由数学归纳法保证从头至 `prevLogIndex` 的全部前缀与主节点逐字节一致 [[3]](https://raft.github.io/raft.pdf)，随后截断冲突脏尾部并追加新日志。为避免落后数万条日志时逐条回退耗费数十秒，`etcd-io/raft` 在拒绝包中返回 `ConflictTerm` 与 `ConflictIndex`，`1–2` 个 RTT 即可跨任期对齐分叉点，并用三态自动机管理每个副本的发送窗口 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md)：

- **`ProgressStateProbe`（探测态）**：初上任或刚遇拒收时每心跳周期仅发 `1` 条探测包，防盲目灌流；
- **`ProgressStateReplicate`（流水线态）**：探测通过后并发推送最多 `MaxInflightMsgs = 256` 批日志（每批上限 `1 MiB`），并与 Leader 本地 `WAL` 落盘并行流水化，跑满跨 AZ 带宽 [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md)；
- **`ProgressStateSnapshot`（快照态）**：当落后节点所需的 `nextIndex` 已被日志压缩回收时，改走 `InstallSnapshot` 推送全量快照，落盘后再回 `Probe` 追增量。若未给数 `GiB` 快照限速，极易打满网卡挤死心跳。

### 2.3 Raft Figure 8 幽灵覆写陷阱：为什么严禁按副本计数直接提交旧任期日志

“某条日志已在 `5` 节点中的 `3` 台落盘，是否就绝对不会被回滚？”**答案是否定的**——若它是旧任期遗留条目且当前主节点尚未提交本任期日志，仍会被合法新主抹除，这就是论文 §5.4.2 著名的 **Raft Figure 8 陷阱** [[3]](https://raft.github.io/raft.pdf)。

![Raft Figure 8 陷阱：按副本数直接提交旧任期日志会被新主覆盖](assets/06-raft-paxos-quorum/fig-04.svg)

对照上图 `S1`..`S5` 逐步推演：
1. **阶段一（旧任期留下冲突条目）**：`Term 2` 主节点 `S1` 写入 `(index=2, term=2)`（简记 `(idx=2, t=2)`）并复制给 `S2` 后崩溃；`Term 3` 中 `S3, S4, S5` 选出 `S5` 当主，`S5` 在本地写入 `(idx=2, t=3)` 后崩溃。
2. **阶段二（错误分支：按副本数直提旧任期日志遭覆写）**：`Term 4` 中 `S1` 重掌主权，把旧条目 `(idx=2, t=2)` 推给摇摆节点 `S3`，凑满 `S1, S2, S3` 共 **`3` 台**多数派！若此时错误推进 `commitIndex = 2` 并随后崩溃，`S5` 在 `Term 5` 凭末尾 `t=3 > t=2` 合法赢下 `S3, S4` 选票，用 `(idx=2, t=3)` 覆写全集群，已“提交”的 `(idx=2, t=2)` 静默丢失！
3. **阶段三（Raft 正解：本任期 `no-op` 间接锁定）**：Raft 铁律规定，**Leader 只能按副本数提交 `entry.term == currentTerm` 的本任期日志，旧任期日志只能靠前缀匹配被顺带间接提交** [[3]](https://raft.github.io/raft.pdf)。因此 `S1` 在 `Term 4` 当选瞬间立即追加并提交一条 **`(idx=3, t=4)` `no-op`** 空条目 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)：一旦 `t=4` 落满 `3` 台，`S3` 末尾升至 `t=4 > t=3` 彻底封死 `S5` 选票，同时让无写入空闲期的新主迅速推进最新 `commitIndex` 以解锁 `ReadIndex` 读请求 [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md)。

## 第 3 章 · 线性一致读工程权衡：Log Read、ReadIndex 心跳屏障与 Follower Read 备库卸载

线上超过 `80%` 的流量往往是读取。许多研发默认“既然所有写都经 Leader 提交，把读请求直接路由到 Leader 查本地内存或 KV 引擎，读出来的一定是最新值”。这一假设在网络分区的第 `1` 秒就会破产。

### 3.1 为什么“直读 Leader 本地内存”在网络分区下必出陈旧脏读

Herlihy 与 Wing 定义的**线性一致性（Linearizability）**要求 [[7]](https://dl.acm.org/doi/10.1145/78969.78972)：每个读写操作必须在调用与返回之间的实时（Real-time）时间轴上存在原子生效点；一旦写入 $`W(x=2)`$ 向客户端返回成功，此后任何客户端发起的读取都必须看到 $`x=2`$ 或更新值。

在 `3` 节点集群（`S1, S2, S3`）中，设 `S1` 初始为 `Term 4` 主节点且 $`x = 1`$：若机架断连将 `S1` 隔离进少数派孤岛，`{S2, S3}` 选出 `S2` 为 `Term 5` 新主并提交 $`W(x=2)`$；此时孤岛内的 `S1` 因收不到 `Term 5` 报文，内存状态仍是 `StateLeader (Term 4)`。若客户端直读 `S1` 本地内存拿到 $`x = 1`$，便违反实时偏序吐出陈旧脏读，在分布式锁或路由发现中直接导致双主抢锁或流量打黑洞 [[18]](https://jepsen.io/analyses/etcd-3.4.3)。

### 3.2 `Log Read`、`ReadIndex` 与 `LeaseRead`：三种强一致读路径的代价拆解

Ongaro 博士论文 §6.4 梳理了三条线性一致读演进路径 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)：

![ReadIndex 用一次心跳多数派换无时钟假设的线性一致读](assets/06-raft-paxos-quorum/fig-05.svg)

- **① `Log Read`（走日志）**：读请求同写请求追加进 Raft 日志、落盘 `WAL` 并经 **`1` 次日志复制 RTT** 提交。虽零物理时钟假设，但每次读都触发磁盘写入（写放大极高），已被现代引擎淘汰 [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md)。
- **② `ReadIndex`（心跳屏障读，etcd / TiKV 默认方案）**：跳过日志落盘（**`0` 磁盘写**），仅靠 **`1` 次轻量心跳 RTT** 实现零物理时钟假设的线性一致读 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md)：
  1. 若 Leader 在当前 `Term` 尚未提交过日志，先等上任 `no-op` 提交；
  2. 快照记录当前 `commitIndex` 作为本次读取水位 `readIndex`；
  3. 广播携带唯一标识 `rctx` 的轻量心跳 `MsgHeartbeat`，收齐 $`\lfloor N/2 \rfloor + 1`$ 响应即证明记录水位瞬间自己仍是合法主；
  4. 等待本地状态机异步消费追平 **`appliedIndex >= readIndex`**，再查本地存储返回。
- **③ `LeaseRead`（租约读）**：在选举超时衍生的物理时间租约内省去网络往返（**`0` 磁盘写 + `0` 网络 RTT**）直读主内存 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[20]](https://developer.hashicorp.com/consul/docs/architecture/consensus)。但它强依赖物理晶振漂移与 JVM/Go GC 停顿有界，一旦超售虚机卡顿或 GC 越界即发生脏读（精确误差算式见 **`07` 篇** [DATA-07](./07-clock-lease-fencing.md)）。

面对万级读并发，etcd 与 TiKV 通过 **`ReadIndex` 批量合并（Batching）**让同一心跳 RTT 窗口内到达的数百个读请求共享同一个 `rctx` 与单轮心跳 [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md) [[12]](https://tikv.org/deep-dive/scalability/follower-read/)。线上需重点监控第 4 步等待开销：一旦底层 LSM Compaction 停顿（见 [DATA-03](./03-compaction-gc-stall.md)）令 **`committed - applied > 5000`**，即便心跳仅 `1 ms`，客户端强一致读尾延迟也会飙至数百毫秒：

```bash
$ etcdctl --endpoints=10.0.1.11:2379,10.0.2.12:2379,10.0.3.13:2379 endpoint status -w table
+-------------------+------------------+---------+---------+-----------+------------+-----------+------------+--------------------+--------+
|     ENDPOINT      |        ID        | VERSION | DB SIZE | IS LEADER | IS LEARNER | RAFT TERM | RAFT INDEX | RAFT APPLIED INDEX | ERRORS |
+-------------------+------------------+---------+---------+-----------+------------+-----------+------------+--------------------+--------+
| 10.0.1.11:2379    | 8e9e05c52164694d |  3.5.15 |  4.2 GB |      true |      false |         4 |   18459210 |           18459210 |        |
| 10.0.2.12:2379    | 91bc3c398fb3c146 |  3.5.15 |  4.2 GB |     false |      false |         4 |   18459210 |           18452800 |        |
| 10.0.3.13:2379    | fd422379fda50e48 |  3.5.15 |  4.2 GB |     false |      false |         4 |   18459209 |           18459209 |        |
+-------------------+------------------+---------+---------+-----------+------------+-----------+------------+--------------------+--------+
# 注：节点 2 的 RAFT INDEX - RAFT APPLIED INDEX = 6410 (> 5000)，此时路由至该节点的从库读将出现显著 Apply 排队毛刺
```

### 3.3 `Follower Read`（从库强一致读）：卸载主库 CPU 与跨地域读 RTT

`ReadIndex` 将“验主取水位”与“扫描数据”解耦，直接支撑了 **`Follower Read`（从库线性一致读）** [[12]](https://tikv.org/deep-dive/scalability/follower-read/) [[13]](https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals)：客户端请求同 AZ 就近 `Follower`，`Follower` 向远端 `Leader` 发轻量 `MsgReadIndex` 拿回 `8 B` 整数 `readIndex`，在本地等待 `appliedIndex >= readIndex` 后直接扫描本地 RocksDB 返回数 `MiB` 结果。这既把解压与序列化 CPU 均摊到全部副本，又免去了跨美西—美东（RTT `70 ms`）回传大体积业务载荷；对容忍秒级延迟的查询则可显式启用本地 **Stale Read** [[12]](https://tikv.org/deep-dive/scalability/follower-read/)。

## 第 4 章 · 网络分区、Pre-Vote 与成员变更：单向丢包刷爆任期、桥接活锁与双多数派脑裂

生产机房里的网络故障极少是干净的整机拔网线——光模块单向丢包、防火墙非对称拦截与扩缩容配置跳变，专门攻击标准 Raft 的活性盲区与重配置边界。

### 4.1 孤岛节点空刷 Term 逼退健康现主：`Pre-Vote` 与 `CheckQuorum` 双护栏

考察稳定运行在 `Term 4` 的 `3` 节点集群（`Leader S1`、`Follower S2`、`孤岛节点 S3`），当 `S3` 发生入向丢包收不到主心跳时：

![单向断连节点未开 Pre-Vote 会空刷 Term 并在恢复时逼退现主](assets/06-raft-paxos-quorum/fig-06.svg)

- **未开 `Pre-Vote`**：`S3` 连续选主超时 **`100` 次**，本地 Term 空转飙至 **`104`**；网络愈合瞬间 `S3` 发出 `RequestVote(Term=104)`，健康主 `Leader S1` 见 **`104 > 4`** 强制退位成 `Follower`，全站在途写入瞬间中断重选 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[17]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)！
- **开启 `Pre-Vote + CheckQuorum`**（etcd v3.5 默认开启）[[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[9]](https://github.com/etcd-io/raft/blob/main/DESIGN.md) [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/)：`S3` 超时后本地仍保持 Term `4`，先发预选探测 `MsgPreVote(nextTerm=5)`；健康从节点 `Follower S2` 见距上次主心跳 **`< electionTimeout`**，直接拒投预选票；同时 `CheckQuorum` 让失联旧主在选举周期末主动退位拒写。分区愈合后 `Term 4` 心跳送达，`S3` 平滑追平日志实现**零切主**。

### 4.2 成员变更陷阱：为什么 `3` 扩 `5` 一次切全集必裂双主，必须走 `Learner` + 单步变更

将 `3` 节点扩至 `5` 节点时，若直接广播 `5` 节点全集配置，配置传播时间差内会出现 `S1, S2` 按旧配置凑够 **`2/3`** 选主、同时 `S3, S4, S5` 按新配置凑够 **`3/5`** 选主——裂出两个互不相交的多数派造成双主脑裂 [[3]](https://raft.github.io/raft.pdf) [[19]](https://jepsen.io/analyses/mongodb-3-2-6)：

![成员变更一次切入多节点会裂出两个互不相交的多数派](assets/06-raft-paxos-quorum/fig-07.svg)

安全扩缩容必须走**联合共识（Joint Consensus $`C_{\text{old,new}}`$）**或**单步成员变更（每次仅增删 `1` 个投票节点）** [[3]](https://raft.github.io/raft.pdf) [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)：单步从 `3` 扩 `4` 时，旧多数派 **`2/3`** 与新多数派 **`3/4`** 加和 $`2 + 3 = 5 > 4`$ 必有交集。同时为防止空盘新节点拉快照期间拖大法定分母，必须先以无投票权 **`Learner`** 加入 `S4`，待日志差距 **`< 10 MiB`** 后单步 `ConfChange` 升格为 `Voter`，提交落盘后再同理升格第 `5` 节点 `S5` [[11]](https://etcd.io/docs/v3.5/learning/design-learner/)：

```bash
# 第一步：S4 以无投票权 Learner 加入追赶快照，不影响原 2/3 法定人数
$ etcdctl member add s4 --peer-urls=https://10.0.4.14:2380 --learner
# 第二步：核验 S4 的 RAFT APPLIED INDEX 追近 Leader（差距 < 10 MiB）后单步升格 Voter
$ etcdctl member promote 3a57933972cb5131
# 第三步：待 4 节点配置提交稳定后，再重复 add --learner 与 promote 扩容 S5
```

### 4.3 不对称部分分区（Partial Partition）与桥接拓扑连环抢主活锁

Alquraan 等人（OSDI 2018）统计 `136` 起云上分区事故指出 [[15]](https://www.usenix.org/conference/osdi18/presentation/alquraan)，非传递性的**部分网络分区**高频出现：**`节点 A`（原主）通 `桥接节点 B`、`桥接节点 B` 通 `节点 C`（挑战者），唯独 `A` 与 `C` 链路全断**：

![不对称分区 A 通 B、B 通 C、A 断 C 会触发连环抢主活锁](assets/06-raft-paxos-quorum/fig-08.svg)

若无租约拒票护栏，`C` 收不到 `A` 心跳便涨 Term 拉走 `B` 选票凑够 **`2/3` 多数派**抢主；紧接着沦为从节点的 `A` 也收不到 `C` 心跳，1 秒后超时反抢 `B` 夺回主权——两者围绕 `B` 陷入毫秒级**乒乓抢主活锁**，写吞吐暴跌超 `90%` [[16]](https://dl.acm.org/doi/10.1145/3447865.3457967)。破局靠双保险：一是开启 **`Pre-Vote` 租约拒票**（`B` 见原主 `A` 心跳存活直接拒投 `C`）；二是若主落在半断连节点上，通过 `Leader Transfer`（`etcdctl move-leader`）主动将主权**禅让全连通节点 `B`**，使 `B` 同时维持对 `A` 与 `C` 的心跳 [[4]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[16]](https://dl.acm.org/doi/10.1145/3447865.3457967) [[22]](https://www.usenix.org/conference/osdi20/presentation/balakrishnan)。

## 第 5 章 · 公开共识故障复盘：Cloudflare 局部断连活锁、Jepsen 验证与磁盘卡顿级联切主

### 5.1 Cloudflare 2020 年 11 月控制面 `6` 小时故障：交换机局部丢包诱发的 Raft 抢主活锁

2020 年 11 月，Cloudflare 核心交换机线卡故障令承载控制面的 `3` 节点 etcd 集群陷入 `A` 通 `B`、`B` 通 `C`、`A` 断 `C` 的非对称部分分区 [[17]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)。因当时未默认开启 `--enable-prevote=true`，`A` 与 `C` 借桥接节点 `B` 持续递增 Term 乒乓抢主，每当一方刚赢选举尚未完成提交便被对端更高 Term 投票打断，造成控制面长达约 **`6` 小时**间歇性瘫痪，直接推动 etcd v3.5 默认启用 `Pre-Vote` [[16]](https://dl.acm.org/doi/10.1145/3447865.3457967) [[17]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)。

### 5.2 Jepsen 对 MongoDB 早期共识回滚与 etcd v3.4 线性一致读的验证启示

Jepsen 在早期 MongoDB `v3.2.6` 测试中验证了偏离 Raft 本任期提交铁律的后果：连环非对称分区下，即便指定 `w: "majority"`，未按当前任期锁定的旧日志仍在切主中被回滚丢弃 [[19]](https://jepsen.io/analyses/mongodb-3-2-6)。而在 `etcd v3.4.3` 验证中，Jepsen 证实 `ReadIndex` 在分区、进程暂停与时钟跳变下严守线性一致，但警示旁路锁续租若未绑定单调修订号（Revision Fencing，见 [DATA-07](./07-clock-lease-fencing.md)）仍会因客户端 GC 超时失守 [[18]](https://jepsen.io/analyses/etcd-3.4.3)。

### 5.3 WAL `fsync` 抖动与快照网卡打满引发的“伪网络分区”切主风暴

线上七成“无故频繁切主”实为磁盘或网卡过载制造的伪分区 [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/) [[20]](https://developer.hashicorp.com/consul/docs/architecture/consensus)：一是共识节点与日志/监控混用慢盘，后台刷脏把 `WAL fsync p99` 拉高至 **`> 20 ms`** 甚至偶发破秒，卡住主线程发不出心跳引发轮流切主；二是落后节点触发全量 `Snapshot` 重传时未做带宽限速（如 TiKV 默认限 `100 MB/s`），数 `GiB` 数据流塞满网卡队列挤丢微小心跳包，把健康分片拖入重选风暴 [[12]](https://tikv.org/deep-dive/scalability/follower-read/) [[22]](https://www.usenix.org/conference/osdi20/presentation/balakrishnan)。

## 第 6 章 · Runbook：多数派共识选主风暴、提交停滞与一致读异常 12 步应急清单

收到无主、`leader_changes` 激增或读写挂起告警时，**严禁未明存活态前盲目执行 `force-new-cluster` 或批量重启**。按下图三路决策树与 12 步清单在 `5` 分钟内止血：

![按选主风暴、提交停滞与读路径异常三路收敛 Raft 排障](assets/06-raft-paxos-quorum/fig-09.svg)

- [ ] **1. 10 秒核验主状态与 Term 增速**：跑 `etcdctl endpoint status -w table` 并查 `min(etcd_server_has_leader)` 与 `increase(etcd_server_leader_changes_seen_total[1h])`。**阈值**：`has_leader == 1` 且 **`leader_changes <= 1 次/h`**（**`> 1 次/h`** 告警）。**动作**：无主转第 5–6 步；`term` 飙升频繁切主转第 2–4 步。
- [ ] **2. 排查 WAL `fsync` 慢盘伪分区**：查 `etcd_disk_wal_fsync_duration_seconds` p99 与 `iostat -xz 1`。**阈值**：同城 **`fsync p99 <= 10 ms`**（**`> 20 ms` 需拆盘**）。**动作**：迁走混部重 I/O 进程，将 WAL 挂载至独立本地 NVMe 并设 `ionice -c1 -n0` [[10]](https://etcd.io/docs/v3.5/op-guide/configuration/)。
- [ ] **3. 核查 `PreVote` 与 `CheckQuorum` 开关**：审计启动标志 `--enable-prevote=true` 与 `CheckQuorum`。**阈值**：生产 `100%` 启用 **`PreVote` 与 `CheckQuorum`**。**动作**：遇单向丢包节点愈合刷高 Term 逼退现主时，滚动开启预投票拦截。
- [ ] **4. 破除 `A-B-C` 桥接部分分区抢主活锁**：各节点双向 `ping -c 20 -i 0.1` 排查非对称断连。**阈值**：双向丢包率 `== 0%`。**动作**：执行 `etcdctl move-leader <bridge_B_id>` 主动禅让全连通桥接节点止血，再摘除故障链路 [[17]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)。
- [ ] **5. 复算存活法定人数与机房摆位**：运行 `python3 tools/arith.py quorum <N> <W> <R> 99.9` 核对 `etcdctl member list`。**阈值**：存活 Voter $`\ge \lfloor N/2 \rfloor + 1`$，禁建 `N=4` 或双机房 **`2-1`** 无见证拓扑（防 **`N=3` 挂 `2` 台或 `2-1` 主机房断**停写）。**动作**：优先拉起磁盘完好的宕机进程恢复多数派。
- [ ] **6. 疏通在途提案堆积（`proposals_pending`）**：查 `etcd_server_proposals_pending` 与 `proposals_failed_total`。**阈值**：`proposals_pending < 50`，失败为 `0`。**动作**：跨区切换（如切至 `35 ms` 次近区）时调优 `MaxInflightMsgs` 并限流超大 Value 写入。
- [ ] **7. 限速 `Snapshot` 传输保心跳通道**：查 `snapshot_send_inflights_total` 与网卡吞吐。**阈值**：快照带宽 `<= 30%` 网卡上限（万兆限 `100–200 MB/s`）。**动作**：**限速 `Snapshot` 优先保心跳**，开启心跳独立高优队列 [[12]](https://tikv.org/deep-dive/scalability/follower-read/)。
- [ ] **8. 执行 `Learner` 预追赶与单步成员变更**：扩容先跑 `etcdctl member add --learner`。**阈值**：Learner 与主日志差距 **`< 10 MiB`**。**动作**：达标后再 `member promote` 单步升 Voter，`3` 扩 `5` 严禁跳步并发提交 [[11]](https://etcd.io/docs/v3.5/learning/design-learner/)。
- [ ] **9. 排查 `ReadIndex` 尾延迟与状态机 Apply 滞后**：监控 `read_index_failed_total` 与 **`committed - applied`** 差值。**阈值**：失败为 `0` 且 **`committed - applied <= 5000`**（**`> 5000`** 告警）。**动作**：差值超限即排查底层 RocksDB Compaction 或 BoltDB 大事务锁（见 [DATA-03](./03-compaction-gc-stall.md)、[DATA-08](./08-etcd-zk-controlplane.md)）。
- [ ] **10. 拦截 `LeaseRead` 越界风险**：核查 `chronyc tracking` 时钟偏移与 GC STW 暂停。**阈值**：漂移 + RTT + GC 严格小于租约保护窗。**动作**：**GC/漂移超限必改 `ReadIndex`**，禁在超售云主机裸开无界租约读（见 [DATA-07](./07-clock-lease-fencing.md)）。
- [ ] **11. 启用 `Follower Read` 分担读热点**：监控主从 CPU 偏斜与跨区流量。**阈值**：主从 CPU 比 `< 1.5x`。**动作**：开启从库强一致读就近扫盘，非实时报表走显式 `Stale Read` [[12]](https://tikv.org/deep-dive/scalability/follower-read/)。
- [ ] **12. 多数派物理永毁后的快照重建与业务对账**：仅在 `N=3` 永久焚毁 `2` 盘时启用。**阈值**：确认接受 `RPO > 0` 并停写上游。**动作**：用 `etcdutl snapshot restore` 重建新 `cluster-id` 集群，随后与关联业务库执行全量数据**对账**修复不一致（见 [DATA-05](./05-corruption-backup-pitr.md)、[DATA-09](./09-2pc-saga-outbox.md)）。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：拆解 Raft 每次返回投票与 `AppendEntries` 前必须跨越的单机 `WAL fsync` 组提交与块设备写缓存持久性边界。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：多数派共识只能防御单点或少数派故障，却会把主节点上的逻辑 `DROP / DELETE` 误操作毫秒级同步复制到全体副本，必须搭配物理快照与 PITR 兜底。
- 📎 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：严格推导本篇第 3 章留下的 `LeaseRead` 物理时钟漂移率、GC 停顿越界算式，以及锁服务对外部存储下发写请求时为何必须携带单调递增的 Fencing Token。
- 📎 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：深入 Raft 状态机下层的 BoltDB MVCC `8 GiB` 配额耗尽（`NOSPACE`）、在线 Defrag 停顿与 ZooKeeper Zab 协议运维实战。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) 与 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：对比传统主从半同步复制（退化异步）与原生 Multi-Raft 分布式数据库在切换 `RPO = 0` 及跨分片两阶段提交上的架构差异。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：当单个 Raft 共识组无法容纳全量数据、事务跨越多个独立微服务与异构数据库时，如何衔接单分片多数派共识与跨服务原子提交及实时对账。

## 参考文献

[1] Leslie Lamport. The Part-Time Parliament (ACM Transactions on Computer Systems, Vol. 16, No. 2, 1998) [https://dl.acm.org/doi/10.1145/279227.279229](https://dl.acm.org/doi/10.1145/279227.279229)

[2] Leslie Lamport. Paxos Made Simple (ACM SIGACT News, Vol. 32, No. 4, 2001) [https://lamport.azurewebsites.net/pubs/paxos-simple.pdf](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf)

[3] Diego Ongaro & John Ousterhout. In Search of an Understandable Consensus Algorithm (Extended Version) (USENIX ATC, 2014) [https://raft.github.io/raft.pdf](https://raft.github.io/raft.pdf)

[4] Diego Ongaro. Consensus: Bridging Theory and Practice — Ph.D. Dissertation (Stanford University, 2014) [https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)

[5] David K. Gifford. Weighted Voting for Replicated Data (ACM SOSP, 1979) [https://dl.acm.org/doi/10.1145/800215.806583](https://dl.acm.org/doi/10.1145/800215.806583)

[6] Michael J. Fischer, Nancy A. Lynch & Michael S. Paterson. Impossibility of Distributed Consensus with One Faulty Process (Journal of the ACM, Vol. 32, No. 2, 1985) [https://dl.acm.org/doi/10.1145/3149.214121](https://dl.acm.org/doi/10.1145/3149.214121)

[7] Maurice P. Herlihy & Jeannette M. Wing. Linearizability: A Correctness Condition for Concurrent Objects (ACM TOPLAS, Vol. 12, No. 3, 1990) [https://dl.acm.org/doi/10.1145/78969.78972](https://dl.acm.org/doi/10.1145/78969.78972)

[8] Heidi Howard, Dahlia Malkhi & Alexander Spiegelman. Flexible Paxos: Quorum Intersection Revisited (OPODIS, 2016) [https://arxiv.org/abs/1608.06696](https://arxiv.org/abs/1608.06696)

[9] etcd Authors. etcd/raft Library Design & Implementation — Progress State Machine, ReadIndex, PreVote & CheckQuorum (CNCF, 2024) [https://github.com/etcd-io/raft/blob/main/DESIGN.md](https://github.com/etcd-io/raft/blob/main/DESIGN.md)

[10] etcd Documentation. etcd Tuning, Hardware Recommendations & Operations Configuration Guide (v3.5, 2024) [https://etcd.io/docs/v3.5/op-guide/configuration/](https://etcd.io/docs/v3.5/op-guide/configuration/)

[11] etcd Documentation. Runtime Reconfiguration & Raft Learner Design (v3.5, 2024) [https://etcd.io/docs/v3.5/learning/design-learner/](https://etcd.io/docs/v3.5/learning/design-learner/)

[12] PingCAP Engineering. TiKV Deep Dive — Follower Read, ReadIndex Batching & Raft Snapshot Throttling (TiKV Documentation, 2024) [https://tikv.org/deep-dive/scalability/follower-read/](https://tikv.org/deep-dive/scalability/follower-read/)

[13] Cockroach Labs Documentation. Multi-Region Survival Goals, Quorum Topologies & Non-Voting Replicas (2024) [https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals](https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals)

[14] James C. Corbett et al. Spanner: Google's Globally-Distributed Database (USENIX OSDI, 2012) [https://research.google/pubs/spanner-googles-globally-distributed-database/](https://research.google/pubs/spanner-googles-globally-distributed-database/)

[15] Ahmed Alquraan, Hatem Takruri, Mohammed Alfatafta & Samer Al-Kiswany. An Analysis of Network-Partitioning Failures in Cloud Systems (USENIX OSDI, 2018) [https://www.usenix.org/conference/osdi18/presentation/alquraan](https://www.usenix.org/conference/osdi18/presentation/alquraan)

[16] Chris Jensen, Heidi Howard & Richard Mortier. Examining Raft's Behaviour during Partial Network Failures (ACM EuroSys PaPoC Workshop, 2021) [https://dl.acm.org/doi/10.1145/3447865.3457967](https://dl.acm.org/doi/10.1145/3447865.3457967)

[17] Cloudflare Engineering (Chriscenzo & Liskov). A Byzantine Failure in the Real World — Switch Partial Partition & etcd Raft Term Inflation Postmortem (Cloudflare Blog, 2020) [https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)

[18] Kyle Kingsbury (Aphyr). Jepsen: etcd 3.4.3 — Linearizable Reads, Watch Streams & Consensus Safety Analysis (Jepsen Report, 2020) [https://jepsen.io/analyses/etcd-3.4.3](https://jepsen.io/analyses/etcd-3.4.3)

[19] Kyle Kingsbury (Aphyr). Jepsen: MongoDB 3.2.6 — Replication Protocol v1 Rollback & Majority Concern Verification (Jepsen Report, 2016) [https://jepsen.io/analyses/mongodb-3-2-6](https://jepsen.io/analyses/mongodb-3-2-6)

[20] HashiCorp Consul Engineering. Consensus Protocol Architecture — Raft Leader Lease, Autopilot & Peering (HashiCorp Developer Docs, 2024) [https://developer.hashicorp.com/consul/docs/architecture/consensus](https://developer.hashicorp.com/consul/docs/architecture/consensus)

[21] Apache ZooKeeper Documentation. ZooKeeper Internals — Zab Atomic Broadcast, Quorum Topologies & Observers (Apache Software Foundation, 2024) [https://zookeeper.apache.org/doc/current/zookeeperInternals.html](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)

[22] Mahesh Balakrishnan et al. Virtual Consensus in Delos — Shared Log Disaggregation & Consensus Liveness Isolation (USENIX OSDI, 2020) [https://www.usenix.org/conference/osdi20/presentation/balakrishnan](https://www.usenix.org/conference/osdi20/presentation/balakrishnan)

---

上一篇：[DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md) · [目录](./README.md) · 下一篇：[DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)
