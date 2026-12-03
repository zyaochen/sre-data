# DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断

> **一句话**：元数据协调器承载选主租约、配置拓扑与集群状态——在 etcd 中未压缩写入会在 `0.93` 小时打满 `8 GiB` 配额把集群锁入 `NOSPACE` 只读，绕过缓存并发 `LIST` 会将内存推爆 `48.83 GiB`；在 ZooKeeper 中 `15 s` JVM Full GC 越过 `10 s` 会话阈值会引爆千级客户端 $`O(N^2)`$ 惊群风暴，唯有严控磁盘尾延迟、自动压缩整理、流式缓存隔离与低停顿 GC，才能守住控制面生命线。
>
> 🎯 **这篇文档解决什么问题**：线上控制面瘫痪最常见的四类反模式是——把高频事件塞进 etcd 直至抛出 `mvcc: database space exceeded` 全站禁写，执行 `compact` 后磁盘文件丝毫不减、告警无法解除；DaemonSet 以 `resourceVersion=""` 并发全量 `LIST` 穿透 Watch Cache，瞬间把 `kube-apiserver` 与 etcd 送进 OOM Killer；etcd WAL 混部在慢盘上因 `fdatasync` 抖动频繁切主；ZooKeeper 单目录挂载上千临时节点，单机 `15 s` Full GC 触发两轮全网 `getChildren` 洪峰。本篇从引擎物理布局、容量放大算术到无损恢复规程，建立控制面高可用防线。
>
> 使用方式：第 1 章拆解 etcd Raft WAL、`bbolt` CoW B+Tree、配额算术与 `Compact → Defrag → Disarm` 闭环；第 2 章量化 Watch 双流、全量 `LIST` `2.5x` 内存放大与流式限流；第 3 章剖析 ZooKeeper ZAB 内存树、`zxid` 与一次性 Watcher 惊群；第 4 章对比两代协调器与六项黄金 SLI；第 5 章复盘四起公开故障。线上应急请直翻第 6 章执行 12 步清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **etcd 写延迟受制于多数派 WAL `fdatasync` 与 `bbolt` 页提交，慢盘混部必触发假阳性切主**。`Put`/`Txn` 须串行完成 Leader 与多数派 Follower WAL 刷盘后才更新内存 `treeIndex` [[1]](https://etcd.io/docs/v3.5/learning/data_model/)。稳态要求 `wal_fsync_duration` p99 `< 10 ms`、`backend_commit_duration` p99 `< 25 ms` [[2]](https://etcd.io/docs/v3.5/op-guide/hardware/)，超限会直接饿死默认 `100 ms` 心跳与 `1000 ms` 选举超时 [[5]](https://etcd.io/docs/v3.5/tuning/)。
- **未开启自动压缩时，`2000 QPS × 1024 B` 写入仅 `0.93` 小时即打满 `8 GiB` 配额并锁死全站写入**。经 `tools/arith.py etcd_quota` 复算（`1.25x` 页开销），增速达 `146.5 MiB/min`；若保留默认 `2 GiB` 配额，仅 `0.23` 小时（`13.8` 分钟）即触发 `NOSPACE` 只读保护 [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。
- **`Compact` 仅将旧版本移入 `bbolt` 内部 `freelist`，须按“先从后主”逐台 `Defrag` 才归还配额空间**。`Compact` 后 `db_size_in_use` 回落但物理文件 `db_total_size` 不变 [[3]](https://github.com/etcd-io/bbolt) [[18]](https://etcd.io/blog/2023/how_to_debug_large_db_size/)；严禁并发 `defrag --cluster`，否则全员独占文件写锁会导致控制面断流 [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。
- **绕过 Watch Cache 并发全量 `LIST` 产生 `2.5x` 序列化放大，`100` 并发即冲破 `48.83 GiB` 触发 OOM**。`5,000` 节点集群（Pod 原始状态 `200 MiB`）下，`resourceVersion=""` 直穿 etcd 单路占约 `500 MiB`（`0.49 GiB`）；改走 `resourceVersion="0"` Watch Cache 复用可将 `100` 并发压至 `3.90 GiB` [[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/)，配合 APF [[9]](https://kubernetes.io/docs/concepts/cluster-administration/flow-control/) 与 K8s `1.27+` `SendInitialEvents` [[10]](https://github.com/kubernetes/enhancements/tree/master/keps/sig-api-machinery/3157-watch-list) 根治。
- **ZooKeeper 一次性 Watcher 叠加 `15 s` Full GC 会话闪断，数秒内引爆两波 $`O(N^2)`$ 全量拉取风暴**。`1000` 订阅端监听同一目录时，单节点超时（`Timeout = 10 s`）与 `5 s` 后重注册触发两轮千端并发 `getChildren` [[11]](https://www.usenix.org/legacy/event/atc10/tech/full_papers/Hunt.pdf) [[13]](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)，还须严防突破 `jute.maxbuffer` 默认 `1 MiB` 硬顶 [[14]](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html) 与 `zxid` 低 `32` 位 `0xFFFFFFFF`（约 `42.9` 亿次）溢出 [[20]](https://issues.apache.org/jira/browse/ZOOKEEPER-1277)。

本文对应全书四个数据维度中的**复制与共识**（Raft/ZAB 法定人数落盘与会话存活，见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)）、**持久与事务**（`bbolt` CoW B+Tree 与 MVCC `revision` 水位，见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-02](./02-mvcc-locks-isolation.md)）及**吞吐与放大**（多版本空间放大、Compaction/Defrag 停顿与 `LIST`/Watcher 扇出放大，见 [DATA-03](./03-compaction-gc-stall.md)），并衔接跨服务协调与流元数据演进（见 [DATA-09](./09-2pc-saga-outbox.md)、[DATA-16](./16-kafka-pulsar-log-stream.md)）。

![etcd 写请求须串行穿越多数派 WAL 落盘与 bbolt 提交](assets/08-etcd-zk-controlplane/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · etcd 存储与配额锁死 | 为何 `8 GiB` 不到一小时写满？为何 `compact` 后磁盘不减？ | Raft WAL + `bbolt` CoW B+Tree、`etcd_quota`、`freelist` | `arith.py etcd_quota`、`compact`、滚动 `defrag` |
| 第 2 章 · Watch 流与 LIST 风暴 | DaemonSet 重启为何把控制面内存推爆数十 GiB？ | `synced`/`unsynced` 双流、`2.5x` 序列化放大、流式 `LIST` | `resourceVersion="0"`、APF、`SendInitialEvents` |
| 第 3 章 · ZooKeeper 闪断与惊群 | 单机 `15 s` GC 为何打满整个 ZK 集群网卡与队列？ | ZAB 管线、内存 `DataTree`、一次性 Watcher $`O(N^2)`$ 放大 | ZGC/G1、哈希分桶、`Observer`、`jute.maxbuffer` |
| 第 4 章 · 架构选型与黄金 SLI | 选 etcd 还是 ZK？哪六个指标跨红线预示雪崩？ | 五维边界对照、KIP-500 启示、六项黄金 SLI | Prometheus 尾延迟分位数、ZK `mntr` |
| 第 5–6 章 · 公开故障与 Runbook | 控制面只读、频繁切主或 OOM 时，前 `5` 分钟怎么止血？ | 四起公开事故复盘、四路定界树与 12 步清单 | `etcdctl endpoint status`、`alarm disarm` |

## 第 1 章 · etcd 存储解剖与配额锁死：Raft WAL、bbolt CoW B+Tree 与碎片回收闭环

当 Kubernetes 报出 `etcdserver: mvcc: database space exceeded` 时，控制面立即退化为只读僵死态：无法创建 Pod、无法更新 Endpoint，连 `kubectl delete` 也会因需追加墓碑版本而被拒绝 [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。无损拆弹的前提是看清 etcd v3 从共识日志到磁盘页的物理链路。

### 1.1 一次 `Put`/`Txn` 写请求的物理生命周期：WAL `fdatasync`、内存 `treeIndex` 与 `bbolt` 页提交

如导读图所示，`kube-apiserver` 发起 gRPC `Put` 或 `Txn` 后，请求在引擎内串行穿越四个阶段 [[1]](https://etcd.io/docs/v3.5/learning/data_model/) [[3]](https://github.com/etcd-io/bbolt)：

1. **Raft 共识落盘（Leader WAL + Follower 多数派）**：Leader 将日志追加至预分配 `64 MiB` WAL 段并 `fdatasync` 刷盘，同时广播 `MsgApp` 给 Follower；多数派各自完成本地 WAL `fdatasync` 后返回确认 [[2]](https://etcd.io/docs/v3.5/op-guide/hardware/)（法定人数算术见 [DATA-06](./06-raft-paxos-quorum.md)）。
2. **全局 `revision` 分配与内存 `treeIndex`**：多数派确认后，Apply 协程分配严格递增的 `64` 位主版本号 `main`（事务内子操作记 `{main, sub}`）[[1]](https://etcd.io/docs/v3.5/learning/data_model/)，并在内存 B-tree **`treeIndex`** 中将用户键映射至记录历次修改与墓碑版本链的 `keyIndex` [[18]](https://etcd.io/blog/2023/how_to_debug_large_db_size/)。
3. **`bbolt` 后端引擎（CoW B+Tree 批量刷脏页）**：键值载荷以 `revision` 字节序为物理主键写入磁盘 **`bbolt`** [[3]](https://github.com/etcd-io/bbolt)。顺序递增键令写入聚在最右侧叶子页，规避随机页分裂（见 [DATA-01](./01-btree-lsm-wal.md)）。为摊薄写时拷贝（CoW）重写 `4 KiB` 路径页与双 `meta` 页的开销，etcd 默认按 `--backend-batch-interval=100ms` 或 `--backend-batch-limit=10000` 批量合并提交 [[5]](https://etcd.io/docs/v3.5/tuning/)，崩溃时靠重放 WAL 补齐最近批次。
4. **`watchableStore` 分发**：提交事件同步匹配 `synced` 实时流或唤醒 `unsynced` 追赶流推送给订阅池 [[1]](https://etcd.io/docs/v3.5/learning/data_model/)。

这决定了两条硬件铁律 [[2]](https://etcd.io/docs/v3.5/op-guide/hardware/) [[5]](https://etcd.io/docs/v3.5/tuning/)：**`wal_fsync_duration` p99 须 `< 10 ms`**，**`backend_commit_duration` p99 须 `< 25 ms`**。单线程 Raft 默认心跳 `100 ms`、选举超时 `1000 ms`；慢盘阻塞 `fdatasync` 或 `bbolt` 写锁会直接引发无故切主。生产必须为 WAL 挂载独占本地 NVMe SSD 并拉满 I/O 优先级 [[5]](https://etcd.io/docs/v3.5/tuning/)：

```bash
sudo ionice -c2 -n0 -p "$(pgrep -x etcd)"
```

### 1.2 BoltDB 配额耗尽算术：从多版本堆积到 `mvcc: database space exceeded` 只读锁死

每次 `Put` 都追加新 `revision` 记录而不原地覆写 [[1]](https://etcd.io/docs/v3.5/learning/data_model/)。为防写穿根分区，etcd 以 `--quota-backend-bytes` 限制库体积：**默认配额仅 `2 GiB`**，官方推荐生产上限 **`8 GiB`**，单笔请求 `--max-request-bytes` 默认 **`1.5 MiB`** [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/) [[5]](https://etcd.io/docs/v3.5/tuning/)。

设写入速率为 $`\lambda_w`$（QPS），单条有效载荷为 $`B_{\text{entry}}`$（字节），页内碎片与元数据开销系数为 $`\gamma_{\text{page}} \ge 1.0`$（稳态 `1.25x`，高碎页 `1.50x`），配额为 $`Q_{\text{GiB}}`$。单版本物理占用 $`B_{\text{eff}}`$、每分钟增速 $`G_{\text{min}}`$（`MiB/min`）、最大版本数 $`R_{\max}`$ 与触发 `NOSPACE` 的耗尽时长 $`T_{\text{NOSPACE}}`$（小时）对应 `tools/arith.py etcd_quota`：

$$B_{\text{eff}} = B_{\text{entry}} \times \gamma_{\text{page}}, \qquad G_{\text{min}} = \frac{\lambda_w \times B_{\text{eff}} \times 60}{1024^2}$$

$$R_{\max} = \left\lfloor \frac{Q_{\text{GiB}} \times 1024^3}{B_{\text{eff}}} \right\rfloor, \qquad T_{\text{NOSPACE}} = \frac{Q_{\text{GiB}} \times 1024^3}{\lambda_w \times B_{\text{eff}} \times 3600}$$

用 `tools/arith.py etcd_quota` 复算五组线上典型工况：

```bash
$ python3 tools/arith.py etcd_quota 500 1024 8 1.25
growth 36.6 MiB/min, max revisions 6,710,886, NOSPACE in 3.73 h
$ python3 tools/arith.py etcd_quota 500 2048 8 1.25
growth 73.2 MiB/min, max revisions 3,355,443, NOSPACE in 1.86 h
$ python3 tools/arith.py etcd_quota 2000 1024 8 1.25
growth 146.5 MiB/min, max revisions 6,710,886, NOSPACE in 0.93 h
$ python3 tools/arith.py etcd_quota 5000 1024 8 1.50
growth 439.5 MiB/min, max revisions 5,592,405, NOSPACE in 0.31 h
$ python3 tools/arith.py etcd_quota 2000 1024 2 1.25
growth 146.5 MiB/min, max revisions 1,677,721, NOSPACE in 0.23 h
```

![2000 QPS 写入未配自动压缩会在 0.93 小时打满 8 GiB 配额](assets/08-etcd-zk-controlplane/fig-02.svg)

对照 `1.0` 小时人工应急响应线：
1. **常规负载（`500 QPS × 1024 B`，`8 GiB` 配额，`1.25x` 开销）**：增速 `36.6 MiB/min`，最多容纳 `6,710,886` 个版本，**`3.73` 小时**写满；载荷翻倍至 `2048 B` 时增速达 `73.2 MiB/min`（最多容纳 `3,355,443` 个版本），缩至 **`1.86` 小时**。
2. **高频状态刷写（`2000 QPS × 1024 B`，`8 GiB` 配额，`1.25x` 开销）**：Operator 死循环覆写 `Status` 或狂刷 Event 时增速达 `146.5 MiB/min`（`6,710,886` 个版本），仅 **`0.93` 小时**（不到 `56` 分钟）即触发全集群只读。
3. **写风暴或漏改默认配额**：`5000 QPS × 1024 B`（`1.50x` 开销，最多 `5,592,405` 个版本）增速达 `439.5 MiB/min`，约 **`0.31` 小时**（`18.6` 分钟）锁死控制面；若漏配参数停留在 **`2 GiB` 默认配额**，`2000 QPS × 1024 B`（`1.25x` 开销，`1,677,721` 个版本）仅 **`0.23` 小时**（`13.8` 分钟）即爆满。

任一节点 `db_total_size` 撞上配额，便通过 Raft 广播 `AlarmRequest(ACTIVATE, NOSPACE)`，拦截所有 `Put`/写 `Txn`，仅放行 `Range`、`Compact`、`DeleteRange` 与 `Alarm` [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。

### 1.3 为什么 `Compact` 后磁盘一字节没少：内部 `freelist` 空洞与滚动 `Defrag` 恢复序列

遭遇 `NOSPACE` 后仅跑 `compact` + `alarm disarm`，下一笔写入仍会瞬间重触发告警，原因在于混淆了逻辑压缩与物理整理 [[3]](https://github.com/etcd-io/bbolt) [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/) [[18]](https://etcd.io/blog/2023/how_to_debug_large_db_size/)。

![压缩仅释放内部空闲页，须逐台碎片整理才归还配额空间](assets/08-etcd-zk-controlplane/fig-03.svg)

守住 `< 8 GiB` 配额红线须区分两个指标 [[6]](https://etcd.io/docs/v3.5/op-guide/monitoring/)：`etcd_mvcc_db_total_size_in_bytes`（`DB SIZE`，即 `member/snap/db` 物理文件总大小，**配额检查直接比对它**）与 `etcd_mvcc_db_total_size_in_use_in_bytes`（`IN USE`，活跃数据与元数据页实际占用）：

- **`Compaction`**：清理 `treeIndex` 旧版本并将 `bbolt` 空闲 `4 KiB` 页挂入内部 **`freelist`**（etcd `3.5+` 默认 `--backend-bbolt-freelist-type=map` 规避了线性扫描卡顿 [[5]](https://etcd.io/docs/v3.5/tuning/)）。`db_size_in_use` 回落供新写入复用，但物理文件尺寸 `db_total_size` **丝毫不减**。
- **`Defragmentation`**：将活跃键值按序重写进紧凑新文件并原子替换原 `db`，才真正归还磁盘空洞使 `db_total_size` 逼近 `db_size_in_use` [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。

**操作铁律**：`defrag` 重写文件期间独占锁死该节点读写，**严禁执行 `etcdctl defrag --cluster`** 导致全集群冻结 `10–60 s` [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。必须严格按“查修订号 → 全局压缩 → 逐台 Follower 整理 → `move-leader` 切主 → 整理原 Leader → `alarm disarm`”顺序执行：

```bash
export ETCDCTL_API=3
EP="https://10.0.1.11:2379,https://10.0.1.12:2379,https://10.0.1.13:2379"
TLS="--cacert=/etc/kubernetes/pki/etcd/ca.crt --cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt --key=/etc/kubernetes/pki/etcd/healthcheck-client.key"

# 1. 核查 DB SIZE、IN USE、Leader 节点与 NOSPACE 告警
etcdctl --endpoints="$EP" $TLS endpoint status -w table && etcdctl --endpoints="$EP" $TLS alarm list

# 2. 提取最新 revision 执行全局物理压缩
REV=$(etcdctl --endpoints="https://10.0.1.11:2379" $TLS endpoint status -w json | python3 -c 'import sys,json; print(json.load(sys.stdin)[0]["Status"]["header"]["revision"])')
etcdctl --endpoints="https://10.0.1.11:2379" $TLS compact "$REV" --physical=true

# 3. 先逐台整理 Follower (10.0.1.12, 10.0.1.13)，再切走 Leader (10.0.1.11) 并整理原主
etcdctl --endpoints="https://10.0.1.12:2379" $TLS defrag --command-timeout=60s
etcdctl --endpoints="https://10.0.1.13:2379" $TLS defrag --command-timeout=60s
TARGET_ID=$(etcdctl --endpoints="https://10.0.1.12:2379" $TLS endpoint status -w json | python3 -c 'import sys,json; print(format(json.load(sys.stdin)[0]["Status"]["header"]["member_id"], "x"))')
etcdctl --endpoints="https://10.0.1.11:2379" $TLS move-leader "$TARGET_ID"
etcdctl --endpoints="https://10.0.1.11:2379" $TLS defrag --command-timeout=60s

# 4. 确认全员 DB SIZE 回落至配额 60% 以下后解除告警
etcdctl --endpoints="$EP" $TLS alarm disarm
```

生产集群务必常开 `--auto-compaction-mode=periodic --auto-compaction-retention=5m` 与 `--quota-backend-bytes=8589934592` [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/)。

## 第 2 章 · Watch 流与全量 LIST 内存风暴：缓存穿透、序列化放大与流式限流

即便 `bbolt` 文件仅 `2 GiB`，`64 GiB` 内存的控制面宿主机仍可能在 `30 s` 内被 OOM Killer 强杀，根源在于断线重连与绕过缓存的并发全量 `LIST` [[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/) [[21]](https://openai.com/index/scaling-kubernetes-to-7500-nodes/)。

### 2.1 `watchableStore` 双队列机制：`synced` 与 `unsynced` 追赶流及 `ErrCompacted` 断链陷阱

etcd v3 通过单条 HTTP/2 gRPC 连接多路复用成百上千条 `WatchStream`，并在 `watchableStore` 内维护两组隔离队列 [[1]](https://etcd.io/docs/v3.5/learning/data_model/) [[17]](https://jepsen.io/analyses/etcd-3.4.3)：
- **`synced` 同步组**：已追平最新 `current_revision` 的健康流，提交时直接从内存匹配推送，**零磁盘 I/O**。
- **`unsynced` 追赶组**：携带旧 `start_revision` 重连或消费阻塞的慢流，由后台协程每 `100 ms` 批量扫描 `bbolt` 历史区间补发事件，追平后再晋升回 `synced`。

若客户端断网或 GC 时长跨过 `5 min` 自动压缩窗口，重连携带的 `start_revision < compact_revision`，etcd 会立即返回 `mvcc: required revision has been compacted`（K8s 映射为 HTTP `410 Gone`）[[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/)。客户端 Informer 收到 `410 Gone` 后被迫丢弃游标发起全量 `LIST`（Relist），将千路轻量增量流瞬间放大为全量拉取风暴。

### 2.2 全量 `LIST` 内存爆炸算术：`resourceVersion=""` 直穿 etcd 与 `2.5x` 序列化放大

`kube-apiserver` 内置内存 **Watch Cache（`cacher`）** [[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/) [[23]](https://kubernetes.io/docs/setup/best-practices/cluster-large/)，但客户端传入的 `resourceVersion` 决定了是否命中缓存：
- **`resourceVersion=""`（强一致读）**：默认绕过 Watch Cache 直穿 etcd，经 `ReadIndex` 后全范围扫描序列化 `bbolt` 数据。
- **`resourceVersion="0"`（缓存读）**：直接从 API Server 内存 Watch Cache 零拷贝共享只读对象指针返回，完全不触碰 etcd [[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/) [[21]](https://openai.com/index/scaling-kubernetes-to-7500-nodes/)。

设 **`5,000` 节点**集群运行 `100,000` 个 Pod（平均 `2 KiB`），Pod 原始状态为 **`200 MiB`**。单路 `resourceVersion=""` 直穿 etcd 时，gRPC `RangeResponse` 切片、Go 结构体反序列化与 JSON/Protobuf 重编码在 GC 回收前产生约 **`2.5x` 序列化放大**，单路瞬时驻留约 **`500 MiB`**（$`500 / 1024 \approx 0.4883\text{ GiB}`$，即 **`0.49 GiB`**）：

$$M_{\text{direct}}(C) = C \times \frac{D_{\text{raw}} \times \alpha_{\text{serde}}}{1024} = C \times \frac{200\text{ MiB} \times 2.5}{1024} \approx 0.4883 \times C\text{ (GiB)}$$

对比 DaemonSet 重启风暴下 `1, 10, 50, 100, 250, 500` 并发全量 `LIST` 的瞬时内存占用：

![并发绕过缓存全量 LIST 会将控制面内存瞬间推爆数十 GiB](assets/08-etcd-zk-controlplane/fig-04.svg)

- **`resourceVersion=""` 直穿 etcd**：`1` 并发 `0.49 GiB`、`10` 并发 `4.88 GiB`、`50` 并发 `24.41 GiB`，**`100` 并发即冲破 `48.83 GiB`** 直接打爆 `32–64 GiB` 控制面触发 etcd OOM；`250` 与 `500` 并发更飙至 `122.07 GiB` 与 `244.14 GiB`，诱发重启后重试二次打爆的亚稳态循环（见 [DATA-04](./04-pool-slowquery-overload.md)）。
- **`resourceVersion="0"` 走 Watch Cache 零拷贝复用**：在 `1, 10, 50, 100, 250, 500` 并发下仅占 `0.35 GiB`、`0.80 GiB`、`2.20 GiB`、`3.90 GiB`、`8.50 GiB` 与 `16.00 GiB`，`100` 并发点削减逾 `92%` 堆内存。

### 2.3 三道控制面防内存雪崩护栏：Watch Cache 约束、APF 席位隔离与流式 `SendInitialEvents`

1. **禁止节点 Agent 无过滤全量轮询**：DaemonSet 严禁调 `resourceVersion=""` 拉全集群对象，须加索引过滤 `fieldSelector=spec.nodeName=$(NODE_NAME)`；全局控制器统一用 `SharedInformerFactory` + Protobuf 编码，仅需拓扑时改拉 `PartialObjectMetadata` 砍掉 `70%` 体积 [[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/) [[23]](https://kubernetes.io/docs/setup/best-practices/cluster-large/)（注意未命中缓存的 `limit=500` 分页若跨过 `5 min` 压缩窗口，续传 `continue` 仍会报 `410 Gone`）。
2. **APF 重请求多席位限流**：API Priority and Fairness 按预估对象数给重型 `LIST` 计最高 `10` 个并发席位 [[9]](https://kubernetes.io/docs/concepts/cluster-administration/flow-control/)。将非核心 Operator 与采集器锁进窄席位 `FlowSchema`（超限快返 HTTP `429`），保住 `leader-election` 心跳通道：

```bash
kubectl get --raw /metrics | grep -E 'apiserver_flowcontrol_(nominal_limit_seats|current_executing_seats|rejected_requests_total)'
```

3. **K8s `1.27+` 流式 `LIST`（`KEP-3157` `SendInitialEvents`）**：用 `Watch(sendInitialEvents=true)` 流式逐批推送存量 `ADDED` 事件并以 `k8s.io/initial-events-end: "true"` 的 `BOOKMARK` 收尾，彻底消灭数 `100 MiB` 连续快照块分配 [[10]](https://github.com/kubernetes/enhancements/tree/master/keps/sig-api-machinery/3157-watch-list)。

## 第 3 章 · ZooKeeper 会话闪断与惊群风暴：ZAB 内存树、JVM GC 越界与一次性 Watcher

在 Hadoop、HBase、ClickHouse 与早期 Kafka 中，ZooKeeper 承担协调中枢 [[11]](https://www.usenix.org/legacy/event/atc10/tech/full_papers/Hunt.pdf)。由于状态树全量常驻 JVM 堆内存且采用一次性通知，最致命的雪崩常始于一次越过会话阈值的 GC 停顿。

### 3.1 ZAB 协议管线、全内存 `DataTree`、`64` 位 `zxid` 与 `1 MiB` 包长硬顶

ZooKeeper 基于层级 `znode` 目录与 **ZAB** 主备原子广播构建 [[11]](https://www.usenix.org/legacy/event/atc10/tech/full_papers/Hunt.pdf) [[12]](https://doi.org/10.1109/DSN.2011.5958223)：写请求（含会话建断）在 Leader 上穿过 `PrepRequestProcessor → ProposalRequestProcessor（并发刷 64 MiB 预分配事务日志与 Follower 多数派 ACK）→ CommitProcessor → FinalRequestProcessor`，直接更新常驻 JVM 堆的 **`DataTree`** 并定期落盘模糊快照 [[13]](https://zookeeper.apache.org/doc/current/zookeeperInternals.html) [[14]](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html)。运维须死守两道结构边界：

1. **`64` 位 `zxid` 双段边界**：高 `32` 位为 Leader 纪元 `epoch`，低 `32` 位为纪元内事务计数器 [[12]](https://doi.org/10.1109/DSN.2011.5958223)。当累计写入触及 `0xFFFFFFFF`（约 **`42.9` 亿次**，`1,000 TPS` 下仅需 `49.7` 天）时，Leader 强制触发重选主使 `epoch` 进位归零计数器 [[20]](https://issues.apache.org/jira/browse/ZOOKEEPER-1277)。
2. **`jute.maxbuffer` 默认 `1 MiB` 硬顶**：Jute 序列化包长上限 `-Djute.maxbuffer` 默认硬卡在 `0xfffff`（约 **`1 MiB`**）[[14]](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html)。**`getChildren` 将同一父节点下所有子节点名拼成单包返回**：一旦单目录堆积 `20,000` 个长名节点超过 `1 MiB`，全网客户端反序列化即抛 `IOException: Packet len ... is out of range!` 集体断连重连。

### 3.2 `15 s` JVM Full GC 如何击穿 `10 s` 会话阈值并引爆 $`O(N^2)`$ 惊群风暴

客户端按 `Timeout = 10 s`（典型 `tickTime = 2000 ms`）每 `3.3 s` 发 Ping 心跳，Leader 用分桶 `SessionTracker` 判定超时 [[13]](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)。传统 Watcher 为**一次性触发（One-shot）**：状态变更仅发一条不含数据的轻量 `WatcherEvent` 并立即销毁服务端订阅，客户端须回调读取并重绑 Watch，中间往返窗口还存在事件漏窗 [[13]](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)。

![JVM 15 s Full GC 超越会话阈值会引爆千级客户端惊群风暴](assets/08-etcd-zk-controlplane/fig-05.svg)

如上图，设 $`N = 1000`$ 订阅端在 `/svc` 注册 `getChildren`，Leader `Timeout = 10 s`。仅 `1` 台 `服务节点 A` 陷入 **`15 s` JVM STW Full GC**（GC 越界算术见 [DATA-07](./07-clock-lease-fencing.md)），数秒内连炸两波风暴：
1. **第一波冲击（`t = 10 s`）**：心跳断满 `10 s`，ZK Leader 提议删除 `/svc/node-A`，向 `1000` 订阅端广播 `NodeChildrenChanged`；`1000` 客户端同时调 `getChildren` 重绑 Watch，Leader 瞬间将剩余 **`999` 个节点列表**全量序列化发送 `1000` 次！
2. **第二波冲击（`t = 15 s`）**：`服务节点 A` 苏醒收到 `SessionExpired`，重建会话重注册 `/svc/node-A`，立刻二次触发 `1000` 路通知与第二轮 `1000 × 1000` 全量拉取！

设节点名平均 $`B_{\text{name}} = 64\text{ B}`$，单次闪断两轮总序列化项数 $`E_{\text{herd}}`$ 与瞬时流量 $`V_{\text{herd}}`$ 呈平方级 $`O(N^2)`$ 放大：

$$E_{\text{herd}} = N (N - 1) + N^2 = N (2N - 1), \qquad V_{\text{herd}} = \frac{E_{\text{herd}} \times B_{\text{name}}}{1024^2}$$

$`N = 1000`$ 时 $`E_{\text{herd}} = 1,999,000`$ 项，单机闪断一次即打出 `122.0 MiB`（约 `1.0 Gbps`）突发流量！治理四板斧：切 **ZGC / G1GC** 并将事务日志 `dataLogDir` 独立挂载 NVMe [[14]](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html)；按哈希拆 `32` 个子目录将扇出砍掉 $`32^2 = 1,024`$ 倍；扩容无投票权 **`Observer`** 节点 [[15]](https://zookeeper.apache.org/doc/current/zookeeperObservers.html) 或启用 `3.6+` 持久递归 Watch；客户端重连注入随机退避并保留本地旧路由兜底。

## 第 4 章 · 架构选型与黄金 SLI：etcd 与 ZooKeeper 边界对比及六项监控红线

### 4.1 etcd v3 与 ZooKeeper 五维工程取舍及 Kafka `KIP-500` 演进启示

![etcd 与 ZooKeeper 在存储引擎、观察机制与容量边界上的取舍](assets/08-etcd-zk-controlplane/fig-06.svg)

- **存储与容量边界**：etcd 用扁平键空间 + `mmap` `bbolt` B+Tree，默认配额 `2 GiB`（上限 **`8 GiB`**）、单请求 **`1.5 MiB`** [[4]](https://etcd.io/docs/v3.5/op-guide/maintenance/) [[5]](https://etcd.io/docs/v3.5/tuning/)；ZooKeeper 将层级 `DataTree` 全驻留 JVM 堆，`jute.maxbuffer` 默认硬卡 **`1 MiB`** [[14]](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html)。
- **版本与订阅语义**：etcd 靠 `64` 位单调 `revision` 支持多键事务与按版本无损续订 gRPC 流 [[1]](https://etcd.io/docs/v3.5/learning/data_model/)；ZooKeeper 靠 `64` 位 `zxid`（高 `32` 位 `epoch` + 低 `32` 位计数器）维护最新态，一次性通知在重绑前有空窗 [[12]](https://doi.org/10.1109/DSN.2011.5958223) [[13]](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)。
- **读扩展与演进**：ZooKeeper 靠无投票权 **`Observer`** 扩展监听 [[15]](https://zookeeper.apache.org/doc/current/zookeeperObservers.html)；etcd 靠前置 **Watch Cache** 卸载读流量并用 **`Learner`** 安全扩容成员 [[7]](https://etcd.io/docs/v3.5/learning/design-learner/) [[8]](https://kubernetes.io/docs/reference/using-api/api-concepts/)。Kafka **`KIP-500`（KRaft）** 移除 ZooKeeper 正是为了突破 `200,000+` 分区下逐个拉取 `znode` 的分钟级切主瓶颈，改用流式 Raft 元数据日志实现百毫秒热备切换 [[16]](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)（见 [DATA-16](./16-kafka-pulsar-log-stream.md)）。

### 4.2 控制面六项黄金 SLI、观测原语与告警红线

控制面连续数次百毫秒毛刺即会引发选主震荡 [[2]](https://etcd.io/docs/v3.5/op-guide/hardware/) [[6]](https://etcd.io/docs/v3.5/op-guide/monitoring/)，必须死守以下六项黄金 SLI 红线：

![控制面六项黄金 SLI 的生产健康目标、告警红线与失守后果](assets/08-etcd-zk-controlplane/fig-07.svg)

```promql
# 1. WAL 刷盘 p99（目标 < 10 ms，红线 > 25 ms）与 2. bbolt 提交 p99（目标 < 25 ms，红线 > 50 ms）
histogram_quantile(0.99, sum(rate(etcd_disk_wal_fsync_duration_seconds_bucket[5m])) by (instance, le)) > 0.025
histogram_quantile(0.99, sum(rate(etcd_disk_backend_commit_duration_seconds_bucket[5m])) by (instance, le)) > 0.050
# 3. 配额占用比（目标 < 60% 开启每 5 min 压缩，红线 > 85%，触 100% 锁死）与 4. Peer RTT p99（目标 < 10 ms，跨区 > 50 ms 调优心跳）
(etcd_mvcc_db_total_size_in_bytes / etcd_server_quota_backend_bytes) > 0.85
histogram_quantile(0.99, sum(rate(etcd_network_peer_round_trip_time_seconds_bucket[5m])) by (instance, To, le)) > 0.050
# 5. 非变更期 1h 切主次数（目标 0 次，红线 >= 1 次）
increase(etcd_server_leader_changes_seen_total[1h]) >= 1
```

ZooKeeper 则监控 `:8080/commands/monitor` 中的队列积压 `zk_outstanding_requests`（稳态 **`< 10`**，红线 **`> 100`**）[[14]](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html)；跨区部署若 Peer RTT `> 50 ms`，须将 etcd 默认 `100 ms` 心跳 / `1000 ms` 选举超时同步放大至 `200–500 ms` / `2500–5000 ms` [[5]](https://etcd.io/docs/v3.5/tuning/)。

## 第 5 章 · 公开控制面事故复盘：纪元溢出、7500 节点过载与重试风暴

控制面重大事故极少源于共识算法缺陷 [[17]](https://jepsen.io/analyses/etcd-3.4.3)，高度集中于计数器溢出、配额/内存越界与重连风暴。

![四起公开控制面故障揭示配额锁死、全量拉取与纪元溢出的破坏力](assets/08-etcd-zk-controlplane/fig-08.svg)

- **ZooKeeper `ZOOKEEPER-1277` 纪元溢出（`2014–2018`）**：多套长周期集群累计写事务触及 `zxid` 低 `32` 位 **`0xFFFFFFFF`**（约 **`42.9` 亿次**）触发强制切主进位时，因早期版本边界缺陷导致 Follower 同步卡死停服 [[20]](https://issues.apache.org/jira/browse/ZOOKEEPER-1277)，警示 `32` 位子计数器必须纳入水位巡检（类比 [DATA-03](./03-compaction-gc-stall.md) XID 回卷）。
- **OpenAI K8s 扩至 `7,500` 节点控制面过载（`2018–2021`）**：集群从 **`2,500` 扩至 `7,500` 节点**期间，高频 `Event`/心跳写满配额且监控组件穿透缓存全量 `LIST` 撑爆内存；最终靠**独立拆分 `/events` etcd 集群**、改用轻量 `Lease` 心跳并强制走 `resourceVersion="0"` **Watch Cache** 稳住底座 [[21]](https://openai.com/index/scaling-kubernetes-to-7500-nodes/)。
- **Cloudflare `2020-11` 控制面延迟连锁故障**：`2020` 年 `11` 月 `2` 日内部网络拥塞与 I/O 抖动拉慢控制面同步，大批守护进程超时后无退避并发重拉全量配置，将主节点锁死在过载态，最终靠主动限流削峰恢复 [[22]](https://blog.cloudflare.com/cloudflare-outage-on-november-2-2020/)。
- **K8s `1.27+` 流式 `LIST` 与 etcd `3.5+` 腐败巡检（`2023+`）**：社区落地 `KEP-3157` **`SendInitialEvents`** 流式初始化根除巨型快照块 [[10]](https://github.com/kubernetes/enhancements/tree/master/keps/sig-api-machinery/3157-watch-list)，并在 etcd `3.5.3+` 引入启动与周期性 CRC32 对账 **`CorruptCheck`**（`--experimental-corrupt-check-time=12h`）拦截断电窗口副本分叉与静默损坏 [[19]](https://etcd.io/docs/v3.5/op-guide/recovery/)（见 [DATA-05](./05-corruption-backup-pitr.md)）。

## 第 6 章 · Runbook：etcd 配额锁死、Watch 内存风暴与 ZooKeeper 闪断 12 步应急清单

收到“`kube-apiserver` `5xx` 激增”、“etcd 报 `database space exceeded` / 切主”或“ZooKeeper 临时节点集体掉线”告警时，**严禁盲目全量重启或敲 `defrag --cluster`**。按下图四路定界树与 12 步清单依序止血：

![元数据控制面异常按配额锁死、落盘毛刺、查询内存、会话闪断四路定界](assets/08-etcd-zk-controlplane/fig-09.svg)

- [ ] **1. 10 秒定界成员角色、库水位与告警**：执行 `etcdctl endpoint status -w table && etcdctl alarm list`。**阈值**：Leader 唯一稳定，`DB SIZE < 85% × quota`，告警为空。**动作**：见 `alarm:NOSPACE`（`mvcc: database space exceeded`）转第 2–3 步；频繁切主转第 4–5 步；OOM 重启转第 6–8 步。
- [ ] **2. 全局历史版本压缩（`Compact`）**：取最新 `revision` 执行 `etcdctl compact "$REV" --physical=true`。**阈值**：压缩后 `IN USE`（`db_size_in_use`）回落至 `< 50% × quota`。**动作**：若 `IN USE` 仍近 `8 GiB`，待恢复可写后分批清理残留 Job/Pod/CRD 并核查 `--auto-compaction-retention=5m`。
- [ ] **3. “先从后主”逐台滚动 `Defrag` 并 `Disarm`**：逐台对 Follower 执行 `etcdctl defrag --command-timeout=60s`，再用 `move-leader` 切走主节点后整理原 Leader，最后跑 `etcdctl alarm disarm`。**阈值**：全员 `DB SIZE < 60% × quota`，禁 `--cluster` 并发整理。**动作**：用 `python3 tools/arith.py etcd_quota <QPS> <bytes> 8 1.25` 核算安全窗口。
- [ ] **4. 核查磁盘 `wal_fsync` 与 `backend_commit` 尾延迟**：查 `etcd_disk_wal_fsync_duration_seconds` 与 `etcd_disk_backend_commit_duration_seconds` p99。**阈值**：`wal_fsync p99 < 10 ms`（红线 `> 25 ms`），`backend_commit p99 < 25 ms`（红线 `> 50 ms`）。**动作**：用 `iostat -xz 1` 排抢盘，跑 `ionice -c2 -n0` 提权并迁独占本地 NVMe。
- [ ] **5. 核查节点间 `Peer RTT` 与心跳参数**：查 `etcd_network_peer_round_trip_time_seconds` p99。**阈值**：同城 `< 10 ms`；跨区 `Peer RTT > 50 ms` 时，`--election-timeout` 须 `>= 5 × RTT` 且为心跳 `5–10` 倍。**动作**：调高心跳/选举参数（如 `250ms / 2500ms`），确保非变更期 `1h` `leader_changes == 0`。
- [ ] **6. 封堵绕过缓存的并发全量 `LIST`**：查 `apiserver_request_total{verb="LIST"}` 按 User-Agent 分组与 `resourceVersion=""` 占比。**阈值**：DaemonSet 无过滤全集群 `LIST` 为 `0`，控制面 RSS `< 70%`。**动作**：缩容异常组件，改用 `resourceVersion=0`、`SharedInformer` 或 `spec.nodeName` 过滤。
- [ ] **7. 收紧 APF 并发席位隔离慢查询**：查 `apiserver_flowcontrol_current_executing_seats` 与被拒计数。**阈值**：`leader-election` 与 `system` 队列 `0` 丢弃。**动作**：下发临时 `FlowSchema` 将肇事账号锁入低席位池（如 `nominalConcurrencyShares: 5`）快返 `429`。
- [ ] **8. 拆分高频 `/events` 库并开流式 `LIST`**：`> 2,000` 节点集群核查各前缀写占比。**阈值**：Event 写占比 `< 30%`，单请求 `< 1.5 MiB`。**动作**：配 `--etcd-servers-overrides=/events#...` 物理拆库，在 K8s `1.27+` 开启 `SendInitialEvents`。
- [ ] **9. 定时快照备份与开启 `CorruptCheck`**：跑 `etcdctl snapshot save snap.db && etcdutl snapshot status snap.db -w table`。**阈值**：快照 RPO `<= 15 min`，开启 `--experimental-initial-corrupt-check=true` 与 `--experimental-corrupt-check-time=12h`，`CORRUPT` 告警为 `0`。**动作**：季度演练 `snapshot restore` 校验真实 RTO。
- [ ] **10. 排查 ZooKeeper 队列积压与 JVM STW GC**：查 `:8080/commands/monitor` 与 GC Safepoint 日志。**阈值**：`zk_outstanding_requests < 10`（红线 `> 100`），STW GC `< 200 ms`（远小于 `Timeout = 10 s` 的 `1/3`）。**动作**：`dataLogDir` 迁独占 NVMe，切换 ZGC/G1GC 并按需放宽会话超时。
- [ ] **11. 拆解大目录 `getChildren` 惊群与 `jute.maxbuffer` 越界**：扫描各父节点子项数与包体大小。**阈值**：单目录活跃临时子节点 `< 500` 个，单包 `< 512 KiB`（禁碰默认 `1 MiB` 硬顶）。**动作**：按哈希拆分子目录，扩容无投票权 `Observer` 或升 `3.6+` 持久递归 Watch。
- [ ] **12. 巡检 ZK 快照清理与 `zxid` 低 `32` 位余量**：核查 `zoo.cfg` 与当前 `zxid` 低 `32` 位值。**阈值**：必开 `autopurge.purgeInterval=1`；`zxid & 0xFFFFFFFF < 0xE0000000`（距 `0xFFFFFFFF` 留逾 `5` 亿次裕量）。**动作**：高水位时在变更窗口受控切主滚动纪元。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md)：理解 `bbolt` Copy-on-Write B+Tree 双 `meta` 页原子切换与页碎片的底层机制。
- 📎 [DATA-02｜存储引擎｜事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：对比 etcd `revision` 压缩、ZK `zxid` 溢出与数据库 Vacuum / XID 回卷。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md)：补齐 etcd `ReadIndex`、`Pre-Vote` 与法定人数容错算术。
- 📎 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：用单调 `revision` / `zxid` 充当 Fencing Token 拦截 GC 越界后的僵尸写入。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：跨微服务数据状态的 Outbox 与 Saga 最终一致协调。
- 📎 [DATA-16｜缓存与流存储｜分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md) 与 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：Kafka KRaft 元数据演进与 `etcd_quota` 复算公式表。

## 参考文献

[1] etcd Authors. etcd v3.5 Documentation — Data Model & MVCC Revision Semantics (CNCF, 2024) [https://etcd.io/docs/v3.5/learning/data_model/](https://etcd.io/docs/v3.5/learning/data_model/)

[2] etcd Authors. etcd v3.5 Operations Guide — Hardware Recommendations & Disk I/O Latency Bounds (CNCF, 2024) [https://etcd.io/docs/v3.5/op-guide/hardware/](https://etcd.io/docs/v3.5/op-guide/hardware/)

[3] etcd-io/bbolt Maintainers. bbolt Documentation — Embedded Copy-on-Write B+Tree, mmap & Freelist Internals (CNCF, 2024) [https://github.com/etcd-io/bbolt](https://github.com/etcd-io/bbolt)

[4] etcd Authors. etcd v3.5 Operations Guide — Maintenance: Space Quota, Auto-Compaction & Defragmentation (CNCF, 2024) [https://etcd.io/docs/v3.5/op-guide/maintenance/](https://etcd.io/docs/v3.5/op-guide/maintenance/)

[5] etcd Authors. etcd v3.5 Tuning Guide — Time Parameters, Snapshots, Disk Priority & Request Size Limits (CNCF, 2024) [https://etcd.io/docs/v3.5/tuning/](https://etcd.io/docs/v3.5/tuning/)

[6] etcd Authors. etcd v3.5 Operations Guide — Monitoring & Prometheus Metrics Reference (CNCF, 2024) [https://etcd.io/docs/v3.5/op-guide/monitoring/](https://etcd.io/docs/v3.5/op-guide/monitoring/)

[7] etcd Authors. etcd v3.5 Learner Design — Non-Voting Member for Safe Cluster Membership & Read Offload (CNCF, 2024) [https://etcd.io/docs/v3.5/learning/design-learner/](https://etcd.io/docs/v3.5/learning/design-learner/)

[8] Kubernetes Authors. Kubernetes API Concepts — Resource Versions, Watch Semantics & Consistent Reads from Cache (CNCF, 2024) [https://kubernetes.io/docs/reference/using-api/api-concepts/](https://kubernetes.io/docs/reference/using-api/api-concepts/)

[9] Kubernetes Authors. API Priority and Fairness (APF) — FlowSchema, PriorityLevelConfiguration & Watch Initialization Seat Sizing (CNCF, 2024) [https://kubernetes.io/docs/concepts/cluster-administration/flow-control/](https://kubernetes.io/docs/concepts/cluster-administration/flow-control/)

[10] Lukasz Szaszkiewicz & Wojciech Tyczynski. KEP-3157: Allow Informers for Getting a Stream of Data Instead of Chunking — Streaming LIST (Kubernetes SIG API Machinery, 2023) [https://github.com/kubernetes/enhancements/tree/master/keps/sig-api-machinery/3157-watch-list](https://github.com/kubernetes/enhancements/tree/master/keps/sig-api-machinery/3157-watch-list)

[11] Patrick Hunt, Mahadev Konar, Flavio P. Junqueira & Benjamin Reed. ZooKeeper: Wait-Free Coordination for Internet-Scale Systems (USENIX ATC, 2010) [https://www.usenix.org/legacy/event/atc10/tech/full_papers/Hunt.pdf](https://www.usenix.org/legacy/event/atc10/tech/full_papers/Hunt.pdf)

[12] Flavio P. Junqueira, Benjamin C. Reed & Marco Serafini. Zab: High-Performance Broadcast for Primary-Backup Systems (IEEE/IFIP DSN, 2011) [https://doi.org/10.1109/DSN.2011.5958223](https://doi.org/10.1109/DSN.2011.5958223)

[13] Apache ZooKeeper Project. ZooKeeper Internals — Watches, Ephemeral Nodes, Session Expiration & Request Pipelines (Apache Software Foundation, 2024) [https://zookeeper.apache.org/doc/current/zookeeperInternals.html](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)

[14] Apache ZooKeeper Project. ZooKeeper Administrator's Guide — Configuration Parameters, jute.maxbuffer, Autopurge & Monitoring (Apache Software Foundation, 2024) [https://zookeeper.apache.org/doc/current/zookeeperAdmin.html](https://zookeeper.apache.org/doc/current/zookeeperAdmin.html)

[15] Apache ZooKeeper Project. ZooKeeper Observers Guide — Scaling Read Traffic Without Hurting Write Quorum (Apache Software Foundation, 2024) [https://zookeeper.apache.org/doc/current/zookeeperObservers.html](https://zookeeper.apache.org/doc/current/zookeeperObservers.html)

[16] Colin McCabe et al. KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum (Apache Kafka KRaft Architecture, 2019) [https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)

[17] Kyle Kingsbury. Jepsen: etcd 3.4.3 — Linearizability, Watch Streams, Locks & Lease Analysis (Jepsen Report, 2020) [https://jepsen.io/analyses/etcd-3.4.3](https://jepsen.io/analyses/etcd-3.4.3)

[18] Benjamin Wang & Marek Siarkowicz. How to Debug Large DB Size Issue in etcd (etcd Official Blog, 2023) [https://etcd.io/blog/2023/how_to_debug_large_db_size/](https://etcd.io/blog/2023/how_to_debug_large_db_size/)

[19] etcd Authors. etcd v3.5 Operations Guide — Disaster Recovery & Data Corruption Detection (CNCF, 2024) [https://etcd.io/docs/v3.5/op-guide/recovery/](https://etcd.io/docs/v3.5/op-guide/recovery/)

[20] Apache ZooKeeper Jira. ZOOKEEPER-1277: Servers Stop Serving When Lower 32 Bits of zxid Roll Over at 0xFFFFFFFF (Apache Software Foundation, 2014) [https://issues.apache.org/jira/browse/ZOOKEEPER-1277](https://issues.apache.org/jira/browse/ZOOKEEPER-1277)

[21] Christopher Berner. Scaling Kubernetes to 7,500 Nodes (OpenAI Engineering Blog, 2021) [https://openai.com/index/scaling-kubernetes-to-7500-nodes/](https://openai.com/index/scaling-kubernetes-to-7500-nodes/)

[22] John Graham-Cumming. Cloudflare Outage on November 2, 2020 — Control Plane Congestion & Retry Amplification (Cloudflare Blog, 2020) [https://blog.cloudflare.com/cloudflare-outage-on-november-2-2020/](https://blog.cloudflare.com/cloudflare-outage-on-november-2-2020/)

[23] Kubernetes SIG Scalability. Considerations for Large Clusters & etcd Operational Limits (CNCF, 2024) [https://kubernetes.io/docs/setup/best-practices/cluster-large/](https://kubernetes.io/docs/setup/best-practices/cluster-large/)

---

上一篇：[DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md) · [目录](./README.md) · 下一篇：[DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)