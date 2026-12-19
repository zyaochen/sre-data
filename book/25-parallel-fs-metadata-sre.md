# DATA-25｜AI 数据基础设施｜大规模分布式并行文件系统：MDS 元数据瓶颈、小文件放大与 AI 训练混合负载

> 万卡 AI 训练集群与高性能计算作业把对象存储难以直接承接的随机读、POSIX 目录语义与千节点并发写交给了分布式并行文件系统（Lustre、CephFS、HDFS、GPFS、DeepSeek 3FS 与 JuiceFS）。然而，单目录百万文件的元数据锁风暴、未打包小文件造成的百 GB/s 带宽塌缩、2 TiB 同步 Checkpoint 写对 DataLoader 连续读的介质争抢，以及 MDS 日志积压和 OST 驱逐诱发的进程 `D` 状态挂起，经常让昂贵的 GPU 集群在低利用率下停摆。
> 本文围绕元数据扩展、小文件大块化、混合负载隔离与故障切换韧性四条工程主线，配合可复算脚本 `calc/25.py`（5 组定量算例），系统拆解并行文件系统的底层机理、容量边界与 12 步值班 Runbook。公开资料核对于 2026 年 12 月。

## 核心结论

- **元数据服务器的内存墙与单目录锁争用最先触发上限**。按公开结构估算算例，HDFS NameNode 每份单块小文件占约 300 B 堆内存（叠 1.35x GC 余量后，10 亿文件需 377.19 GiB JVM 堆）[[8]](https://doi.org/10.1109/MSST.2010.5496972) [[9]](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)；CephFS MDS 每个活跃缓存 inode 连同 Caps 占约 3.0 KiB，128 GiB `mds_cache_memory_limit` 仅容 44.74M 活跃文件，扫描 1 亿文件即超限 2.24x 诱发权限召回风暴 [[3]](https://docs.ceph.com/en/latest/cephfs/cache-configuration/)。单目录 100 万文件在并发创建与 `stat` 锁撤销下，4,096 进程（需求 81,920 ops/s）令单 MDS 过载 32.77x，全量 `ls -l` 耗 400.00 s；拆为 64 桶两级哈希并固定 Pin 至 16 MDS 后，纯只读负载降至 0.22x，遍历缩至 2.72 s [[2]](https://doi.org/10.1109/SC.2004.22) [[4]](https://docs.ceph.com/en/latest/cephfs/multimds/) [[7]](https://doc.lustre.org/lustre_manual.xhtml)。
- **未打包小文件的元数据 RPC 放大可把 100 GB/s 存储池压塌至不足 2 GB/s**。聚合 OST 带宽 100 GB/s、MDS 上限 80,000 RPC/s、冷缓存单文件 4 次元数据 RPC 算例下，4 / 16 / 64 KiB 裸小文件的元数据 RPC 占比均达 80.0%，有效读带宽分别跌至 0.08 / 0.33 / 1.31 GB/s（仅占 1.3%），扫完 1 亿样本需 83.33 min。改用 64–256 MiB WebDataset TAR 或 Parquet 分片后，元占比降至 5.9%–1.5%，NVMe OST 池跑满 100.00 GB/s（提速 76.3x），扫描压至 0.27 min [[16]](https://github.com/webdataset/webdataset) [[17]](https://arxiv.org/abs/2001.01858)。
- **2 TiB 同步 Checkpoint 突发写会经后端写放大饿死 DataLoader 连续读**。4,096 卡（512 节点）、DataLoader 稳态读 24.0 GB/s、共享裸介质 120.0 GB/s 算例下，30 s 窗口落盘 2.0 TiB（2,199.02 GB）需 73.30 GB/s 逻辑写。无 QoS 的 3 副本池（WA 3.0x）产生 2.03x 过载，叠脏页刷盘停顿达 72.98 s，DataLoader 腰斩至 11.81 GB/s（饥饿 50.8%），每小时浪费 166.1 GPU-h；非对齐 `RS(8+2)`/RAID-6（WA 2.5x）停顿 61.81 s、读饥饿 42.1%。对齐条带加 QoS 预留读可将读饥饿归零（停顿 36.00 s）；本地 NVMe Burst Buffer（1,536 GB/s）叠 24.0 GB/s 异步回刷，可把同步停顿压至 1.43 s（缩减 51.0x，GPU 浪费 0.08%）[[18]](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html) [[19]](https://arxiv.org/abs/2407.21783)。
- **绕过页缓存与解耦元数据成为 AI 原生并行文件新范式**。DeepSeek 3FS 将元数据托管至 FoundationDB，数据面以 CRAQ 链式复制叠 RDMA 与 `io_uring` Direct I/O，在强一致写同时令 3 副本全量承接随机读并消除脏页抖动（算例 30 s 目标写耗时 30.54 s、零刷盘停顿、零读饥饿）[[12]](https://github.com/deepseek-ai/3FS) [[13]](https://www.usenix.org/conference/usenix-09/object-storage-craq-high-throughput-chain-replication-read-mostly-workloads) [[20]](https://dl.acm.org/doi/10.1145/3448016.3457559)。
- **故障切换超时或恢复窗击穿会诱发全作业终止与 `D` 状态扩散**。CephFS MDS 检出 15 s、回放 40 MiB/s、重连 20 s 算例下，Standby-Replay 将 POSIX 冻结压在 36.0 s；日志积压至 2,048 段（8 GiB）时冷备耗时达 239.8 s，越过 180 s 训练超时红线 [[5]](https://docs.ceph.com/en/latest/cephfs/health-messages/)。Lustre OST 按 25 clients/s 重连，4,096 节点在 163.8 s 恢复，而 8,192 节点需 327.7 s 越过 300 s 硬窗，导致 692 客户端（8.4%）被驱逐丢脏页并返回 `EIO` [[7]](https://doc.lustre.org/lustre_manual.xhtml)。

本文承接单机引擎（[DATA-01](./01-btree-lsm-wal.md)）、共识与 Fencing（[DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)）、元数据控制面（[DATA-08](./08-etcd-zk-controlplane.md)），并与对象存储纠删码（[DATA-18](./18-object-storage-ec-cache.md)）、湖仓语料（[DATA-19](./19-lakehouse-training-data.md)）及向量/KV 池（[DATA-20](./20-vector-db-kv-store.md)）构成 AI 数据基础设施体系。

![并行文件系统靠元数据分片、大块化与隔离四层稳态](assets/25-parallel-fs-metadata-sre/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 谱系与元数据墙 | 为何单目录百万文件卡死全集群？NameNode 堆与 MDS 缓存极限在哪？ | 内存墙算术（Model 1a）、锁争用与分片（Model 1b） | `mds_cache_memory_limit`、`ceph.dir.pin`、`lfs setdirstripe` |
| 第 2 章 · 小文件放大算术 | 标称 100 GB/s 的集群为何读 64 KiB 图片跌破 2 GB/s？ | 三约束吞吐公式（Model 2）、WebDataset/Parquet 打包 | `iostat`、元数据 RPC 占比、`lfs getstripe` |
| 第 3 章 · 混合负载干扰 | 4,096 卡存 2 TiB Checkpoint 为何饿死 DataLoader 并拖慢训练？ | 写放大与队列争抢（Model 3）、3FS CRAQ 与 Burst Buffer | `vm.dirty_ratio`、OST QoS、`USRBIO`/Direct I/O |
| 第 4 章 · 故障恢复与 `D` 状态 | MDS 切换为何杀掉训练作业？为何 `kill -9` 杀不掉僵死进程？ | 日志回放（Model 4a）、OST 恢复驱逐（Model 4b）、内核栈 | `standby-replay`、`recovery_time_hard`、`/proc/<pid>/stack` |
| 第 5–6 章 · 实践与 Runbook | 业界如何演进？值班前 5 分钟怎样定位并安全止血？ | Tectonic / 3FS / Llama 3 实践、治理推演（Model 5） | 12 步排障清单、四路定界树、`calc/25.py` |

## 第 1 章 · 并行文件系统架构谱系与元数据服务器内存、IOPS 与锁风暴算术

当训练集群从几十张卡扩张到数千乃至上万张卡，单机本地盘早已装不下百 TB 级语料与数 TiB 级模型权重，而纯 HTTP 对象存储在随机小范围寻址、细粒度目录重命名与微秒级共享写入方面又难以直接替代 POSIX 语义。并行分布式文件系统通过把“命名空间元数据（路径解析、权限、目录锁与数据块布局）”从“对象/条带数据面（高带宽并行读写）”中物理拆离，让数千台计算节点绕过元数据节点直连数十至数百台存储服务器，从而把聚合吞吐推向百 GB/s 乃至 TB/s 量级 [[1]](https://www.usenix.org/legacy/events/osdi06/tech/weil.html) [[6]](https://arxiv.org/abs/1903.01955)。

### 1.1 POSIX 语义、元数据与数据解耦及五大系统架构谱系

并行文件系统的运维复杂度，根源在于它必须在跨百节点分布式环境下维护强一致 POSIX 语义：目录内文件名唯一性、跨目录 `rename` 原子性、严格的 `mtime`/`size` 可见性，以及多客户端并发写同一文件区间的字节级互斥。为满足这些语义，不同代际的并行文件系统在元数据组织与数据面路径上分化出清晰谱系：

![主流并行文件系统在元数据与 AI 负载上的取舍](assets/25-parallel-fs-metadata-sre/fig-02.svg)

1. **Lustre（HPC 并行 POSIX 标杆）**：由 MGS、MDS/MDT 与 OSS/OST 组成，经 LNet（支持 IB/RoCE RDMA）与分布式锁管理器 LDLM 协调数千内核客户端 [[6]](https://arxiv.org/abs/1903.01955)。文件按条带（`stripe_count`/`stripe_size`）横跨多 OST 并发流读，元数据借 DNE 分布到多 MDT [[7]](https://doc.lustre.org/lustre_manual.xhtml)。
2. **GPFS / IBM Storage Scale（共享磁盘与分布式令牌）**：Schmuck 与 Haskin（FAST 2002）取消单点元数据服务器，借共享磁盘（或 NSD）与分布式令牌管理器（Token Manager）按需获取字节范围锁并直写目录与数据块 [[11]](https://www.usenix.org/conference/fast-02/gpfs-shared-disk-file-system-large-computing-clusters)，但在小文件高并发创建下仍受跨节点令牌撤销与日志同步制约。
3. **CephFS（RADOS 对象存储之上的多活 POSIX 层）**：依托 CRUSH 与 RADOS 强一致对象池 [[1]](https://www.usenix.org/legacy/events/osdi06/tech/weil.html)，由多活 MDS 集群管理命名空间与 RADOS 元数据日志，并借能力权限（Caps）控制客户端缓存授权，但高并发易触发 Cap 召回风暴 [[3]](https://docs.ceph.com/en/latest/cephfs/cache-configuration/) [[4]](https://docs.ceph.com/en/latest/cephfs/multimds/)。
4. **HDFS（放宽 POSIX 的大数据吞吐引擎）**：Shvachko 等（MSST 2010）放弃随机修改与完整锁语义，以追加写、128 MiB 大块和单 NameNode 内存树换取高吞吐 [[8]](https://doi.org/10.1109/MSST.2010.5496972) [[9]](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)；亿级文件以上需 HDFS Federation 拆命名空间 [[10]](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/Federation.html)，Meta Tectonic 则进一步将元数据重构为 Exascale 分片 KV [[14]](https://www.usenix.org/conference/fast21/presentation/pan)。
5. **DeepSeek 3FS 与 JuiceFS（事务 KV 解耦的新一代 AI 存储）**：JuiceFS 将元数据托付 Redis/TiKV/FoundationDB，数据按 64 MiB Chunk 与 4 MiB Block 落对象存储配本地 NVMe 缓存 [[15]](https://juicefs.com/docs/community/architecture/)；DeepSeek 3FS 以 FoundationDB + 无状态 Meta 承接元数据，数据面走 RDMA + NVMe Direct I/O 与 CRAQ 链式复制榨干集群随机读 [[12]](https://github.com/deepseek-ai/3FS) [[13]](https://www.usenix.org/conference/usenix-09/object-storage-craq-high-throughput-chain-replication-read-mostly-workloads) [[20]](https://dl.acm.org/doi/10.1145/3448016.3457559)。

### 1.2 元数据内存墙（Model 1a）：NameNode JVM 堆、CephFS `mds_cache_memory_limit` 与 Lustre MDT

在所有面向海量文件的生产事故中，元数据内存耗尽是最隐蔽也最致命的一类。以下以透明算例量化三类代表性系统在 1,000 万（10M）至 10 亿（1B）文件规模下的内存占用（算例前提：HDFS 按官方与 MSST 2010 经验值取每 inode 150 B 加每块 150 B，单块小文件合计 300 B/文件，并乘以 1.35x JVM GC 安全余量防长时间 Full GC；CephFS MDS 每个活跃缓存 inode 连同 dentry 与客户端 Caps 取 3.0 KiB，落在生产实测 2–4 KiB 典型区间；Lustre MDT 每个内核 slab 缓存 inode 与 LDLM 锁结构取 1.5 KiB）：

$$M_{\text{HDFS\_JVM}} = N_{\text{files}} \cdot (150 + 150 \cdot b) \cdot 1.35, \qquad N_{\text{Ceph\_max}} = \frac{M_{\text{limit}}}{3{,}072\text{ B}}$$

运行 `calc/25.py` 复算 Model 1a 的分档数值：

```bash
$ python3 calc/25.py | sed -n '/MODEL 1a:/,/MODEL 1b:/p'
=== MODEL 1a: Metadata Memory Footprint (HDFS 300 B/file * 1.35 GC, CephFS 3 KiB, Lustre 1.5 KiB) ===
  10M 文件     | HDFS raw=   2.79 GiB (JVM=   3.77 GiB) | CephFS full=   28.61 GiB | Lustre full=   14.31 GiB
  100M 文件    | HDFS raw=  27.94 GiB (JVM=  37.72 GiB) | CephFS full=  286.10 GiB | Lustre full=  143.05 GiB
  500M 文件    | HDFS raw= 139.70 GiB (JVM= 188.59 GiB) | CephFS full= 1430.51 GiB | Lustre full=  715.26 GiB
  1B 文件      | HDFS raw= 279.40 GiB (JVM= 377.19 GiB) | CephFS full= 2861.02 GiB | Lustre full= 1430.51 GiB
  --- CephFS mds_cache_memory_limit Capacity vs 100M Active Files ---
  limit=   16 GiB | max_inodes=  5.59M | 100M_ratio=17.88x | CAP_RECALL_STORM
  limit=   64 GiB | max_inodes= 22.37M | 100M_ratio= 4.47x | CAP_RECALL_STORM
  limit=  128 GiB | max_inodes= 44.74M | 100M_ratio= 2.24x | CAP_RECALL_STORM
```

这组算例揭示了三道不可逾越的容量红线：

1. **HDFS 单 NameNode 的全量常驻约束**：HDFS 要求命名空间与块映射全量驻留 JVM 堆。1 亿单块文件净占 27.94 GiB（JVM 建议 37.72 GiB）；膨胀至 5 亿（139.70 GiB / JVM 188.59 GiB）与 10 亿文件（279.40 GiB / JVM 377.19 GiB）后，Full GC 与重启全量块汇报将把切换拖长至数十分钟，超 2–3 亿对象须上 HDFS Federation 拆分命名空间 [[10]](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/Federation.html)。
2. **CephFS MDS 的软缓存上限与权限召回失控**：CephFS MDS 仅缓存活跃工作集，由 `mds_cache_memory_limit`（默认 4 GiB）软控 [[3]](https://docs.ceph.com/en/latest/cephfs/cache-configuration/)：为防死锁始终允许新元数据入缓存，仅靠每 1 s 修剪周期发 Cap Recall 试图压回 95%（预留 `mds_cache_reservation = 0.05`）以下，越过 150% 报 `MDS_CACHE_OVERSIZED`。按 3.0 KiB/inode 算例，16 / 64 / 128 GiB 上限仅能容纳 5.59M / 22.37M / 44.74M 活跃 inode；扫描 1 亿裸小图即超限 17.88x / 4.47x / 2.24x，一旦客户端响应 Recall 迟缓，MDS 将越界 OOMKill 并震荡 [[5]](https://docs.ceph.com/en/latest/cephfs/health-messages/)。
3. **Lustre MDT 的内核 slab 与 LDLM 膨胀**：Lustre MDT 在内核维护活跃 inode、dentry 与 LDLM 锁，1 亿活跃文件全量常驻需 143.05 GiB（10 亿需 1,430.51 GiB），千客户端持有数百万未释放锁时会触发锁 LRU 回收风暴并推高 RPC 排队。

### 1.3 热目录锁争用、动态子树分区 vs 固定 Pin 与 Lustre DNE 条带权衡（Model 1b）

比内存总量更早爆发的线上故障是单目录锁争用。许多团队习惯把百万份训练样本、推理日志或每步 Checkpoint 临时文件直接平铺在同一个扁平目录（如 `/mnt/fs/dataset/images/`）下。从 POSIX 协议看，目录本身是一个共享可变对象：每次 `create`、`unlink` 或 `rename` 都需要获取父目录的排他写锁并更新其 `mtime`/`nlink`；而并发执行的 `ls -l`（等价于 `readdir` 加百万次 `stat`）需要读取一致的目录项与文件属性。

在 CephFS 中，这会导致 MDS 频繁在多客户端之间撤销并重授 `authlock`/`filelock`/`linklock`；在 Lustre 中，则会触发 LDLM 目录锁撤销乒乓（即便开启并行目录操作 PDO，单目录的父 inode 属性与同哈希桶冲突仍会形成热点）。在 Model 1b 的算例设定下，取单目录无写冲突的纯只读 `stat`/`lookup` 上限为 25,000 ops/s；当并发创建、写入与 `stat` 混合出现时，客户端锁撤销往返（约 0.4 ms）把单目录有效吞吐串行压缩至 2,500 ops/s。面对 4,096 个 DataLoader 工作进程（每进程 20 ops/s，总需求 81,920 ops/s）以及运维排障时误敲的一次 100 万文件 `ls -l`，不同元数据拓扑的表现如下：

```bash
$ python3 calc/25.py | sed -n '/MODEL 1b:/,/MODEL 2:/p'
=== MODEL 1b: Hot-Directory Lock Contention (1,000,000 files, 4,096 workers = 81,920 ops/s demand) ===
  单目录单 MDS                 | read_cap=   25000/s (ov=3.28x, ls=40.00 s) | mix_cap=   2500/s (ov=32.77x, ls=400.00 s)
  4 MDT DNE 条带目录           | read_cap=   88000/s (ov=0.93x, ls=11.36 s) | mix_cap=   8800/s (ov= 9.31x, ls=113.64 s)
  16 固定子树 Pin / DNE        | read_cap=  340000/s (ov=0.24x, ls= 2.94 s) | mix_cap=  34000/s (ov= 2.41x, ls= 29.41 s)
  64 桶哈希分片 × 16 MDS        | read_cap=  368000/s (ov=0.22x, ls= 2.72 s) | mix_cap=  36800/s (ov= 2.23x, ls= 27.17 s)
```

![单目录锁争用令 MDS 过载 33 倍，分片破瓶颈](assets/25-parallel-fs-metadata-sre/fig-03.svg)

从算例数据可以直接提炼出多活元数据治理的三条工程铁律：

1. **单目录百万文件绝不可混跑写与遍历**：纯只读下 81,920 ops/s 已令单 MDS 过载 3.28x（`ls -l` 需 40.00 s）；叠加写入或未关 `atime` 时，混合上限跌至 2,500 ops/s、过载 32.77x，一次 `ls -l` 耗 400.00 s（6.67 min）卡死全挂载点。生产须挂 `noatime`（或 `relatime`），排障改用不排序不 `stat` 的 `ls -f` 或清单文件。
2. **CephFS 优先显式 Pin / Ephemeral Pinning，慎用动态子树均衡**：Weil 等（SC 2004）提出的动态子树分区按热度迁移子树 [[2]](https://doi.org/10.1109/SC.2004.22)，但在多租户脉冲下易引发迁移振荡，故多活模式默认关闭 [[4]](https://docs.ceph.com/en/latest/cephfs/multimds/)。生产宜按 `00..ff` 两级哈希切桶并配 `setfattr -n ceph.dir.pin -v <rank>` 或开启 Ephemeral Pinning 分散至 16 MDS，将纯只读负载压至 0.22x（368,000 ops/s）、扫描缩至 2.72 s。
3. **Lustre DNE 条带目录须控继承边界**：DNE Phase 1（远端目录）整棵切分局部性最优；Phase 2（条带目录 `lfs setdirstripe -c <N>`，布局存 `trusted.lmv`）可把单目录推至 4 MDT（88,000 / 8,800 ops/s，效率 0.88）乃至 16 MDT（340,000 / 34,000 ops/s，效率 0.85）[[7]](https://doc.lustre.org/lustre_manual.xhtml)，但跨 MDT `rename`/硬链接与 `readdir` 引入 1.0–1.2x 额外 RPC。须按手册仅在顶层大目录开启并设 `--max-inherit 0` 禁递归继承。

## 第 2 章 · 小文件元数据放大与流式吞吐塌缩算术

存储采购验收时，厂商用 `ior` 或 `fio` 跑出 100 GB/s 的大块顺序读写报告；而模型团队把 1 亿张 16–64 KiB 的图片原样解包进并行文件系统，拉起训练后监控却显示总吞吐死死钉在 1 GB/s 上下，GPU 利用率跌破 10%。这种“百 GB/s 硬件跑出 1 GB/s 实测”的断崖现象，背后是一条非常简单的三约束吞吐方程。

### 2.1 为何 100 GB/s 并行存储池在未打包小文件下跌破 2 GB/s（Model 2）

一次完整的 POSIX 冷缓存文件读取，在数据真正流过 OST 网卡之前，客户端必须先完成路径解析与权限/布局获取：按常规两级目录冷缓存估算，每个文件至少消耗 $`r_{\text{meta}} = 4`$ 次元数据 RPC（目录 `lookup` + `open` + `getattr`/`stat` + `close`），随后向 OST 发起 $`r_{\text{io}}(S) = \lceil S / B_{\text{io}} \rceil`$ 次数据读 I/O（取单次流读块上限 $`B_{\text{io}} = 1\text{ MiB}`$）。

设并行文件系统具备聚合 OST 顺序带宽 $`B_{\text{agg}} = 100.0\text{ GB/s}`$（十进制 `10^9 B/s`，如 40 个 OST × 2.5 GB/s）、活跃 MDS 集群总元数据 RPC 上限 $`R_{\text{mds}} = 80{,}000\text{ RPC/s}`$（如 4 个活跃 MDT 各 20,000 RPC/s）、NVMe OST 集群随机读 IOPS 上限 $`I_{\text{nvme}} = 800{,}000\text{ IOPS}`$（40 OST × 20,000 IOPS），并对照同带宽机械盘 RAID OST 池 $`I_{\text{hdd}} = 40{,}000\text{ IOPS}`$（40 OST × 1,000 IOPS）。任意粒度 $`S`$ 下的有效数据吞吐 $`B_{\text{eff}}(S)`$ 严格受限于“聚合带宽、MDS RPC 折算吞吐、OST IOPS 折算吞吐”三者之最小者：

$$B_{\text{eff}}(S) = \min\!\left(B_{\text{agg}},\; \frac{R_{\text{mds}}}{r_{\text{meta}}} \cdot S,\; \frac{I_{\text{ost}}}{\lceil S / B_{\text{io}} \rceil} \cdot S\right), \qquad \eta_{\text{meta}}(S) = \frac{r_{\text{meta}}}{r_{\text{meta}} + \lceil S / B_{\text{io}} \rceil}$$

调用 `calc/25.py` 复算 4 KiB 裸小文件直至 256 MiB 大分片的全谱系数值（算例取 1 亿样本，打包分片按每样本 16 KiB 合计 1.64 TB 语料核算单轮扫描时间）：

```bash
$ python3 calc/25.py | sed -n '/MODEL 2:/,/MODEL 3:/p'
=== MODEL 2: Small-File Amplification vs Packed Shards (B_agg=100 GB/s, R_mds=80k RPC/s, 4 meta RPC/file) ===
  4 KiB 裸小文件               | meta_ratio= 80.0% | NVMe_eff=  0.08 GB/s (  0.1%, MDS_RPC  ) | HDD_eff=  0.08 GB/s (MDS_RPC ) | scan= 83.33 min (0.41 TB)
  16 KiB 裸小文件              | meta_ratio= 80.0% | NVMe_eff=  0.33 GB/s (  0.3%, MDS_RPC  ) | HDD_eff=  0.33 GB/s (MDS_RPC ) | scan= 83.33 min (1.64 TB)
  64 KiB 裸小文件              | meta_ratio= 80.0% | NVMe_eff=  1.31 GB/s (  1.3%, MDS_RPC  ) | HDD_eff=  1.31 GB/s (MDS_RPC ) | scan= 83.33 min (6.55 TB)
  256 KiB 中小文件             | meta_ratio= 80.0% | NVMe_eff=  5.24 GB/s (  5.2%, MDS_RPC  ) | HDD_eff=  5.24 GB/s (MDS_RPC ) | scan= 83.33 min (26.21 TB)
  4 MiB 迷你分片               | meta_ratio= 50.0% | NVMe_eff= 83.89 GB/s ( 83.9%, MDS_RPC  ) | HDD_eff= 41.94 GB/s (HDD_IOPS) | scan=  0.33 min (1.64 TB)
  64 MiB WebDataset 分片     | meta_ratio=  5.9% | NVMe_eff=100.00 GB/s (100.0%, OST_BW   ) | HDD_eff= 41.94 GB/s (HDD_IOPS) | scan=  0.27 min (1.64 TB)
  256 MiB Parquet/TAR 分片   | meta_ratio=  1.5% | NVMe_eff=100.00 GB/s (100.0%, OST_BW   ) | HDD_eff= 41.94 GB/s (HDD_IOPS) | scan=  0.27 min (1.64 TB)
```

![未打包 64 KiB 文件令集群带宽跌至 1.3%](assets/25-parallel-fs-metadata-sre/fig-04.svg)

图 4 把“小文件吞吐塌缩”的物理根因展示得非常直观：

1. **80% RPC 浪费在元数据握手，百 GB/s 硬件闲置 98.7%**：4 / 16 / 64 KiB 裸小文件每读 1 次数据块伴随 4 次元数据往返（元占 80.0%），80,000 RPC/s 的 MDS 最多服务 20,000 文件/s，将有效吞吐死锁在 0.08 / 0.33 / 1.31 GB/s（利用率 0.1%–1.3%，严格低于 2 GB/s），读完 1 亿样本耗时 83.33 min，瓶颈 100% 落在 `MDS_RPC`。
2. **4 MiB 仍未彻底解绑，64–256 MiB 是 NVMe 与 HDD 共同分水岭**：4 MiB 迷你分片元占 50.0%，NVMe 升至 83.89 GB/s（仍略受 MDS 限幅），HDD 因 40,000 IOPS 上限卡在 41.94 GB/s。升至 64 MiB（WebDataset/TFRecord）或 256 MiB（Parquet/TAR）后，元占压至 5.9% 与 1.5%，1.64 TB 语料从 1 亿文件减至 24,415 / 6,104 个，NVMe 跑满 100.00 GB/s（较 64 KiB 提速 76.3x），扫描由 83.33 min 缩至 0.27 min（16.4 s）。
3. **机械盘池大块化仍需调大客户端预读**：HDD 池在 1 MiB 块下卡在 41.94 GB/s；须调大 `llite.*.max_read_ahead_mb` 与 `max_pages_per_rpc`（4–16 MiB）并对齐 RAID 条带，拉高单次磁头寻道载荷。

### 2.2 小文件大块化工程落地：WebDataset、TFRecord、Parquet 与元数据内联

治理小文件放大有两条路线：数据格式层大块化（治本）与文件系统层小文件优化（治标）。工程上必须以数据格式大块化为主：

| 方案 | 典型分片粒度 | 适用训练场景 | 元数据减负倍数 | 工程边界与代价 |
|---|---|---|---|---|
| WebDataset（POSIX TAR） | 64–256 MiB / 1 GiB | 图像、视频、图文对顺序流读 | 1,000x–16,000x | 依赖分片级 Shuffle + 内存缓冲区洗牌，不支持单样本随机寻址 [[16]](https://github.com/webdataset/webdataset) [[17]](https://arxiv.org/abs/2001.01858) |
| TFRecord / ArrayRecord | 64–256 MiB | TensorFlow / JAX / 多模态流水线 | 1,000x–16,000x | ArrayRecord 附带随机索引支持 O(1) 点查，写入前需离线打包 |
| Apache Parquet / Lance | 128–512 MiB | 结构化特征、文本预训练与随机抽样 | 4,000x–30,000x | Parquet 随机点查多模态大列存在整页读放大，随机抽样转 Lance（见 [DATA-19](./19-lakehouse-training-data.md)） |
| Lustre DoM（Data-on-MDT） | `< 64 KiB`–`1 MiB` | 源码编译、配置、无法改格式的历史作业 | 减少 1 次 OST RPC | 挤占 MDT 昂贵 NVMe 容量与元数据 IOPS，严禁存入千万级训练样本 [[7]](https://doc.lustre.org/lustre_manual.xhtml) |
| JuiceFS Chunk 聚合 + 本地缓存 | 64 MiB Chunk / 4 MiB Block | 对象存储之上提供 POSIX 兼容加速 | 写合并对象请求 | 元数据仍需独立高可用 KV（TiKV/FDB）扛住 `open`/`stat` 并发 [[15]](https://juicefs.com/docs/community/architecture/) |

数据平台应在入库准入阶段设定明确规约：任何超过 100 万样本的训练数据集禁止以裸小文件形式挂载进共享并行文件系统，必须经 ETL 离线打包为 64–256 MiB 不可变分片；只有在无法改造遗留软件（如基因序列工具或编译工作区）时，才辅以 Lustre DoM 或独立隔离的元数据/小文件专用子池，防止小文件污染万卡主训练存储池。

## 第 3 章 · 万卡 AI 训练混合负载干扰：DataLoader 连续读与同步 Checkpoint 突发写

解决了元数据锁与小文件打包后，AI 训练集群会立刻撞上第三道高墙——混合读写干扰。LLM 与多模态预训练的 I/O 具备极强的周期性脉冲特征：训练稳态阶段，数千张 GPU 的 DataLoader 以平稳速率（如 24 GB/s）持续顺序读取语料分片；每隔 15–60 分钟到达 Checkpoint 步数时，全部计算节点在同一秒进入同步保存屏障，把数 TiB 模型参数与优化器状态瞬间砸向同一套并行文件系统 [[18]](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html) [[19]](https://arxiv.org/abs/2407.21783)。

### 3.1 4,096 卡集群 2 TiB Checkpoint 碰撞算术与介质写放大（Model 3）

构造一套贴近生产比例的 4,096 GPU（512 台 8 卡节点）训练算例：

- **业务负载**：DataLoader 稳态读需求 $`B_{\text{dl}} = 24.0\text{ GB/s}`$；单次模型与优化器 Checkpoint 净体积 $`V_{\text{ckpt}} = 2.0\text{ TiB} = 2{,}048\text{ GiB} = 2{,}199.02\text{ GB}`$（十进制），每 30 min（1,800 s）触发一次。若要求在 30 s 激进窗口内落盘，集群逻辑写峰达 $`73.30\text{ GB/s}`$；放宽至 60 s 缓释窗口，逻辑写峰仍达 $`36.65\text{ GB/s}`$。
- **物理介质与写放大**：共享 Lustre/CephFS 池聚合裸 NVMe 介质能力取 $`B_{\text{media}} = 120.0\text{ GB/s}`$。不同持久冗余与条带对齐方式决定真实介质写放大 $`WA`$：3 副本写入需落盘 3 份，$`WA = 3.0\text{x}`$；RAID-6 或 `RS(8+2)` 纠删码若文件条带宽度（`stripe_size`）未对齐底层校验条带宽度，部分写会触发“读旧数据 + 读旧校验 + 算新校验 + 写新数据 + 写新校验”的读改写（RMW），算例取 $`WA = 2.5\text{x}`$；严格整条带对齐的 `RS(8+2)` 仅需写 1.25 倍数据，$`WA = 1.25\text{x}`$。
- **客户端页缓存刷盘停顿**：标准 POSIX 缓冲写模式下，512 台节点把数据快速写入主机内核页缓存，直至撞上 `vm.dirty_ratio`（常见默认 20%）或调用 `fsync()` 时集体触发 `balance_dirty_pages` 阻塞与齐步刷盘，在共享池高拥塞下引入 6–12 s 的尾延迟同步停顿。

当无 QoS 的共享池进入 FIFO 队列争抢且总裸需求 $`D_{\text{raw}} = B_{\text{dl}} + W_{\text{target}} \cdot WA > B_{\text{media}}`$ 时，读写按提交队列比例瓜分介质带宽，同时触发写入拖慢与 DataLoader 读饥饿：

$$B_{\text{dl,act}} = B_{\text{media}} \cdot \frac{B_{\text{dl}}}{D_{\text{raw}}}, \qquad W_{\text{log,act}} = \frac{B_{\text{media}}}{WA} \cdot \frac{W_{\text{target}} \cdot WA}{D_{\text{raw}}}, \qquad T_{\text{stall}} = \frac{V_{\text{ckpt}}}{W_{\text{log,act}}} + T_{\text{flush}}$$

执行 `calc/25.py` 复算 5 种存储架构在 30 s 与 60 s 两个目标窗口下的定量对比（其中 DeepSeek 3FS 专用 RDMA NVMe 池取 240.0 GB/s 裸介质能力、零页缓存停顿；本地 NVMe Burst Buffer 取 512 节点 × 单机 3.0 GB/s 写入 = 1,536.0 GB/s，后台按 24.0 GB/s 异步回刷至对齐共享池）：

```bash
$ python3 calc/25.py | sed -n '/MODEL 3:/,/MODEL 4a:/p'
=== MODEL 3: 4,096-GPU Mixed Workload (DataLoader 24 GB/s + 2 TiB = 2199.02 GB Checkpoint) ===
  Burst targets: 30 s = 73.30 GB/s logical | 60 s = 36.65 GB/s logical
  共享池 3 副本无 QoS                      | WA=3.00x | @30s: W=  36.06 GB/s, DL=11.81 GB/s (starve=50.8%), stall=72.98 s (4.05%) | @60s: DL=21.50 GB/s (starve=10.4%), stall=78.98 s
  共享池非对齐条带 EC/RAID6                  | WA=2.50x | @30s: W=  42.44 GB/s, DL=13.90 GB/s (starve=42.1%), stall=61.81 s (3.43%) | @60s: DL=24.00 GB/s (starve= 0.0%), stall=70.00 s
  对齐条带 RS(8+2) + QoS 预留读             | WA=1.25x | @30s: W=  73.30 GB/s, DL=24.00 GB/s (starve= 0.0%), stall=36.00 s (2.00%) | @60s: DL=24.00 GB/s (starve= 0.0%), stall=66.00 s
  3FS 架构（CRAQ+RDMA+Direct I/O）       | WA=3.00x | @30s: W=  72.00 GB/s, DL=24.00 GB/s (starve= 0.0%), stall=30.54 s (1.70%) | @60s: DL=24.00 GB/s (starve= 0.0%), stall=60.00 s
  本地 NVMe Burst Buffer + 异步回刷        | WA=1.00x | @30s: W=1536.00 GB/s, DL=24.00 GB/s (starve= 0.0%), stall= 1.43 s (0.08%) | @60s: DL=24.00 GB/s (starve= 0.0%), stall= 1.43 s
```

![2 TiB 检查点让三副本写过载，读带宽遭腰斩](assets/25-parallel-fs-metadata-sre/fig-05.svg)

这组数据解释了为什么许多训练集群明明“算力跑得很快”，最终端到端有效算力利用率（Goodput）却上不去：

1. **三副本共享池无 QoS 是最昂贵的静默损耗**：30 s 目标下，73.30 GB/s 逻辑写经 3.0x 放大成 219.90 GB/s 裸压，叠 24.0 GB/s 读令 120.0 GB/s 介质过载 2.03x。有效写跌至 36.06 GB/s，叠 12.0 s 脏页刷盘停顿达 72.98 s（每 30 min 吃掉 4.05% 算力，合 166.1 GPU-h/h），同时 DataLoader 腰斩至 11.81 GB/s（饥饿 50.8%）；放宽至 60 s 仍过载 1.12x，存 10.4% 读饥饿与 78.98 s 停顿。
2. **条带未对齐让纠删码白交空间税**：未对齐 `RS(8+2)`/RAID-6 的部分条带 RMW 将写放大推至 2.50x，30 s 目标下过载 1.73x、停顿 61.81 s（140.7 GPU-h/h）、读跌至 13.90 GB/s（饥饿 42.1%）。只有整条带对齐（`stripe_size` 对齐 RAID 边界 / Ceph 4 MiB 对齐写）叠 QoS（Lustre TBF / Ceph `mClock` 硬预留 24.0 GB/s 读），才将读饥饿归零，30 s 目标停顿压回 36.00 s（含 6.00 s 刷盘屏障）。
3. **本地 NVMe Burst Buffer 把同步路径剥离共享网络**：512 节点按单机 3.0 GB/s 合计 1,536.0 GB/s，2,199.02 GB 同步落盘仅 1.43 s，GPU 浪费降至 0.08%（3.3 GPU-h/h，停顿缩 51.0x）。训练继续推进，后台以 24.0 GB/s 异步回刷对齐共享池（91.63 s 完成），共享池总裸盘负载仅 54.0 GB/s（利用率 45.0%），DataLoader 稳守 24.00 GB/s。

### 3.2 架构解耦两条路线：DeepSeek 3FS（CRAQ + RDMA + Direct I/O）vs Lustre/CephFS Burst Buffer

面对混合负载争抢，工业界演化出两条代表性架构路线，各自对应不同的硬件禀赋与运维边界：

![3FS 借 CRAQ 与直通 I/O 消除页缓存抖动](assets/25-parallel-fs-metadata-sre/fig-06.svg)

1. **路线 A · DeepSeek 3FS（无页缓存直通 + CRAQ 链式强一致 + FoundationDB 元数据）**：针对具备 200–400 Gbps RDMA 与高密度 NVMe 的 AI 集群，3FS 做了三项取舍 [[12]](https://github.com/deepseek-ai/3FS)：元数据全入 FoundationDB（SIGMOD 2021）[[20]](https://dl.acm.org/doi/10.1145/3448016.3457559) 配无状态 Meta 服务，消灭单 MDS 内存上限与 Cap 召回风暴；数据块采用 CRAQ（USENIX ATC 2009）三副本链式复制 [[13]](https://www.usenix.org/conference/usenix-09/object-storage-craq-high-throughput-chain-replication-read-mostly-workloads)，写沿 `Head -> Mid -> Tail` 顺序落盘标 `Dirty`，`Tail` 提交后反向标 `Clean`，读可均衡打散至全链任意节点直读 `Clean` 版本（仅遇 `Dirty` 问 `Tail` 版本），把 NVMe 随机读放大 3 倍；同时禁用读缓存，借 `USRBIO` + `io_uring` + RDMA Direct I/O 绕开内核页缓存污染与脏页突刺（算例 240 GB/s 专用池下 30 s 目标耗时 30.54 s、零刷盘停顿、零读饥饿）。其前提是充足 RDMA 带宽、全闪存节点及对 FoundationDB 事务冲突的精细治理。
2. **路线 B · Lustre/CephFS + 本地 NVMe Burst Buffer + 异步两阶段保存**：存量混合池无需推翻底层存储，配合 PyTorch DCP 异步保存 [[18]](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html)，先同步将权重拷贝至主机锁页内存或本地 NVMe（1.43 s）解除训练屏障，再由后台按每节点 47 MB/s（512 节点合计 24 GB/s）限速回刷共享并行池或对象存储（见 [DATA-18](./18-object-storage-ec-cache.md)）。运维红线是本地 NVMe 仅具单机持久性，远端 `_SUCCESS` 原子落盘前严禁删除上一版远端 Checkpoint。

## 第 4 章 · 典型故障模式、日志回放恢复算术与不可中断睡眠（D 状态）

在稳态吞吐之外，并行文件系统对万卡集群杀伤力最大的往往是“看似短暂的局部组件故障”，因为 POSIX 同步语义与训练框架的全局集合通信（AllReduce）具有强耦合：只要 512 台节点中有 1 台卡在元数据切换、OST 驱逐或内核 `D` 状态超过训练超时阈值（常见 PyTorch NCCL / DataLoader 超时 180 s），整座 4,096 卡作业就会全军覆没并被迫回退重算。

### 4.1 CephFS MDS 缓存召回风暴、日志积压与故障切换时长算术（Model 4a）

CephFS Active MDS 的所有元数据变更先顺序追加写入 RADOS 上的元数据日志（MDLog），默认按 4 MiB 分段（`mds_log_max_segments` 默认 128 段，即 512 MiB），后台异步把脏目录分片刷回元数据对象池后再修剪过期日志段 [[3]](https://docs.ceph.com/en/latest/cephfs/cache-configuration/) [[5]](https://docs.ceph.com/en/latest/cephfs/health-messages/)。线上常见的级联恶化链路是：元数据池所在的 NVMe/SSD 出现慢盘或 OSD 后台恢复挤占写入 IOPS -> MDS 刷脏目录变慢 -> MDLog 修剪停滞，段数从 128 暴涨至 512、2,048 甚至 4,096 段（触发 `MDS_TRIM` 告警）-> 同时客户端 Cap 召回滞后引发 MDS 内存越过 150% 触发 OOMKill 或心跳超时。

当主 MDS 崩溃，备 MDS 接管期间客户端所有新建与未缓存路径解析全部冻结。冻结总时长由故障检出（`mds_beacon_grace` 算例取 15.0 s）、日志回放重建内存树（按有效回放速率 40.0 MiB/s 核算）及全集群客户端重连恢复会话（`T_reconn = 20.0 s`）三段相加构成：

$$T_{\text{freeze}} = T_{\text{detect}} + \frac{S_{\text{journal}}}{R_{\text{replay}}} + T_{\text{reconn}}$$

若部署了热备（`standby-replay` 模式），备 MDS 持续实时尾随回放主节点的 MDLog，切换时仅需追平最后约 1.0 s 的尾部日志。运行 `calc/25.py` 复算 Model 4a：

```bash
$ python3 calc/25.py | sed -n '/MODEL 4a:/,/MODEL 4b:/p'
=== MODEL 4a: CephFS MDS Failover & Journal Replay (detect=15 s, replay=40 MiB/s, reconn=20 s, timeout=180 s) ===
  Standby-Replay 热备（默认 128 段）            | journal=    512 MiB | replay=   1.0 s | total_freeze=  36.0 s | SURVIVES
  冷备接管（健康 128 段 / 512 MiB）               | journal=    512 MiB | replay=  12.8 s | total_freeze=  47.8 s | SURVIVES
  冷备接管（轻度积压 512 段 / 2 GiB）               | journal=   2048 MiB | replay=  51.2 s | total_freeze=  86.2 s | SURVIVES
  冷备接管（重度积压 2,048 段 / 8 GiB）             | journal=   8192 MiB | replay= 204.8 s | total_freeze= 239.8 s | KILLS_TRAINING
  冷备接管（失控积压 4,096 段 / 16 GiB）            | journal=  16384 MiB | replay= 409.6 s | total_freeze= 444.6 s | KILLS_TRAINING
```

结论非常明确：日志修剪健康的集群，冷备接管需 47.8 s、Standby-Replay 热备仅需 36.0 s，均可平稳跨过 180 s 的训练容忍线；但一旦忽视 `MDS_TRIM` 告警放任日志积压至 2,048 段（8 GiB），仅日志回放就需要 204.8 s，总冻结达 239.8 s（4,096 段更飙升至 444.6 s / 7.41 min），直接触发全集群训练任务超时终止。因此生产 CephFS 必须为每个活跃 MDS 配 1:1 Standby-Replay 守护进程（按 `allow_standby_replay=true` 启用），并将元数据池物理隔离在独立低延迟 NVMe 盘组上，严禁与大容量纠删码数据池混用物理磁盘。

### 4.2 Lustre OST 驱逐、恢复窗口超时级联与脑裂防护（Model 4b）

Lustre 的数据高可用依赖双机共享盘 Active-Standby 故障切换与客户端事务重放协议 [[7]](https://doc.lustre.org/lustre_manual.xhtml)。每个客户端对每个 OST/MDT 维护一份 Import 状态，保存已发未确认的在途 RPC 与持有的 LDLM 锁。当一台 OSS 宕机并由备机接管 OST 后，新 OST 进入 Recovery 阶段，按事务序列号顺序等待全部存量客户端重新连接并重放锁与未提交写操作，在恢复结束前拒绝新客户端的常规并发修改。

恢复阶段受一对窗口参数约束：软窗口 `recovery_time_soft`（算例取 200 s）与硬上限 `recovery_time_hard`（算例取 300 s）。在千节点以下集群，客户端能迅速重连；但当集群规模扩至数千台计算节点，假设受限于单 OST 恢复线程池与锁重建 CPU 消耗，有效重连处理速率为 25 clients/s，复算 `calc/25.py` Model 4b：

```bash
$ python3 calc/25.py | sed -n '/MODEL 4b:/,/MODEL 5:/p'
=== MODEL 4b: Lustre OST Failover Client Reconnect & Eviction (rate=25 cli/s, soft=200 s, hard=300 s) ===
  clients=  512 | needed=  20.5 s | evicted=   0 ( 0.0%) | SAFE
  clients= 2048 | needed=  81.9 s | evicted=   0 ( 0.0%) | SAFE
  clients= 4096 | needed= 163.8 s | evicted=   0 ( 0.0%) | SAFE
  clients= 8192 | needed= 327.7 s | evicted= 692 ( 8.4%) | EVICTED(692)
```

![MDS 日志积压与节点重连令切换突破训练超时红线](assets/25-parallel-fs-metadata-sre/fig-07.svg)

当客户端数从 4,096（重连 163.8 s，安全落在 200 s 软窗内）跨入 8,192（需 327.7 s，越过 300 s 硬窗），最后未能抢进窗口的 692 台节点（8.4%）将被 OST 强制驱逐（Eviction）。被驱逐客户端面临三重连锁打击：其一，本地内核页缓存中尚未落盘的脏页被强制丢弃，进程在 `write()` 或 `close()` 时收到 `EIO`；其二，上层训练框架触发大规模重试与文件重开，瞬间把 692 台节点的重连加 `open` 压力反弹至 MDS，演变为元数据次生雪崩；其三，如果主备 OSS 切换期间未配置严格的硬件级电源隔离（STONITH / SCSI-3 Persistent Reservation Fencing，机制见 [DATA-07](./07-clock-lease-fencing.md)），旧主假死复活后并发写同一共享块设备，将直接破坏后端 `ldiskfs` 或 ZFS 结构，迫使停机执行耗时数小时的 `LFSCK` 元数据-对象一致性扫描 [[7]](https://doc.lustre.org/lustre_manual.xhtml)。

### 4.3 僵尸挂载与内核不可中断睡眠（D 状态）的隔离与安全处置

值班中最棘手的现象莫过于节点看似在线，执行 `df -h`、`ls` 或容器优雅退出却永久卡死，`ps aux` 显示大量进程处于 `D` 状态（`TASK_UNINTERRUPTIBLE`，不可中断睡眠），即使用 `kill -9` 也纹丝不动。

根源在于 POSIX 内核文件系统客户端（Lustre 内核模块、CephFS kernel client、NFS `hard` 挂载）为了守住“不静默丢数据、不返回伪造成功”的语义，在向失联的 MDS/OST 发出同步页回写或锁等待 RPC 时，把调用线程挂起在内核不可中断等待队列中，屏蔽所有用户态信号（包括 `SIGKILL`）。在 Kubernetes GPU 节点上，一旦共享存储池故障，`kubelet` 的卷容量采集、节点监控 Exporter 以及 Pod 停止流程会依次踩进挂载点集体陷入 `D` 状态，导致节点失联、`NotReady` 扩散，甚至连正常业务容器都无法调度驱逐。

处置 `D` 状态挂起必须严守四条操作边界：

1. **先查内核调用栈定界后端目标，不盲目重启存储**：通过 `cat /proc/<pid>/stack` 确认阻塞函数（如 Ceph 的 `ceph_mdsc_do_request`、Lustre 的 `ptlrpc_queue_wait` 或 NFS 的 `rpc_wait_bit_killable`），快速区分是单台 OST 故障、网络 LNet/RoCE 丢包还是全集群 MDS 僵死。
2. **禁止在故障期间用常规巡检脚本扫挂载点**：立即暂停或熔断调用 `statfs`/`df` 遍历故障挂载点的监控探针，防止每分钟衍生出一批新的 `D` 状态僵尸进程耗尽内核 PID 与内存。
3. **存储端先声明不可恢复，客户端再做懒卸载或隔离重启**：若确认单个 Lustre OST 永久损坏且无需等待其恢复，应按手册在管理面将其标记为 Failout/停用，令挂起 RPC 立即返回 `EIO` 解锁内核线程 [[7]](https://doc.lustre.org/lustre_manual.xhtml)；对于确认后端已彻底失联的陈旧挂载，严禁直接强杀进程，应先 `kubectl cordon` 摘除节点调度，尝试 `umount -l`（lazy unmount 切断新路径进入），对仍持有旧挂载内核引用的残余 `D` 状态进程，唯一干净的彻底回收手段是有序隔离后重启受影响的计算节点。
4. **在挂载参数与架构层提前切断爆炸半径**：非关键只读配置或日志路径优先分离独立挂载点或改走对象存储 HTTP API，不在同一根挂载点下混挂系统核心路径与高风险临时共享盘；为 CephFS/Lustre 客户端明确配置超时熔断或按租户隔离挂载命名空间。

## 第 5 章 · 公开体系工程实践与 4,096 卡集群治理推演

### 5.1 【公开论文】Meta Tectonic Exascale 文件系统：面向异构混合负载的分层与元数据解耦（2021）

2021 年 2 月，Satadru Pan 等人在 USENIX FAST '21 发表论文，披露了支撑 Meta Exabyte 级基础设施的分布式文件系统 Tectonic [[14]](https://www.usenix.org/conference/fast21/presentation/pan)。早期 Meta 将不同业务拆分为多个独立 HDFS 集群，不仅面临单 NameNode 内存与吞吐瓶颈，更造成各集群容量与峰谷带宽无法错峰共享。Tectonic 将元数据层拆解为水平分片的分布式键值存储（按目录与文件命名空间分片存储块列表与属性），打破了单机全内存树上限；数据面在统一底层存储池上支持可配置的纠删码与多副本策略，并通过客户端侧细粒度配额与多租户流量整形，让离线数仓批处理、实时流存储与 AI 训练数据在同一共享池中共存，显著压低了跨集群冗余容量浪费。

### 5.2 【公开开源】DeepSeek 3FS：以 FoundationDB + CRAQ + RDMA 直通重构万卡 AI 存储（2025）

2025 年 2 月，DeepSeek 开源了面向大模型训练与推理的高性能并行文件系统 3FS（Fire-Flyer File System）[[12]](https://github.com/deepseek-ai/3FS)。公开仓库与架构说明指出，3FS 在 180 节点集群（每节点配双 200 Gbps InfiniBand 网卡与 16 块 14 TiB NVMe SSD）上跑出了 6.6 TiB/s 聚合读吞吐，并在 25 节点灰犀牛测试集群上验证了 3.66 TiB/min 的 GraySort 排序能力。其架构实践直接印证了本文前三章的核心判断：用 FoundationDB [[20]](https://dl.acm.org/doi/10.1145/3448016.3457559) 与无状态 Meta 服务取代传统单机内存 MDS 缓存树；用 CRAQ [[13]](https://www.usenix.org/conference/usenix-09/object-storage-craq-high-throughput-chain-replication-read-mostly-workloads) 把全部副本转化为并发读算力；用 `USRBIO` + `io_uring` + Direct I/O 绕开 Linux 页缓存，彻底消除 AI 训练随机读与脉冲 Checkpoint 写之间相互污染的宿疾。

### 5.3 【公开实践】Meta Llama 3 万卡预训练的存储检查点与数据供给工程边界（2024）

2024 年 7 月，Meta 在 Llama 3 技术报告（arXiv:2407.21783）中详述了 16,384 张 H100 GPU 上持续 54 天预训练的基础设施实战数据 [[19]](https://arxiv.org/abs/2407.21783)。在大规模集群上，硬件故障每数小时就会发生一次，团队将底层通用分布式文件系统 Tectonic 与高性能训练存储分层配合，并采用高频率低开销的分布式检查点方案（配合 PyTorch DCP 异步写与局部缓冲机制）[[18]](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html)，将单次 Checkpoint 对有效训练吞吐的停顿压缩至秒级，同时保障中断重启后快速从最近一致性切面恢复，使 54 天内的有效训练时间占比保持在 90% 以上。这印证了万卡时代的核心架构原则：共享并行文件系统负责高耐久与高并发读，秒级同步 Checkpoint 屏障必须由计算节点内存/本地 NVMe 异步缓冲承接。

### 5.4 【示意】4,096 卡多模态训练集群并行文件系统综合治理推演（Model 5）

将前四章四组独立算例汇总至同一套 4,096 卡（512 节点）多模态训练集群治理场景（以下数值为按 `calc/25.py` Model 5 复算的示意对照）：治理前，团队把 1 亿张 64 KiB 裸小图平铺在单目录下供 4,096 进程读写，共享 3 副本并行池无 QoS 直接承接 2 TiB 同步 Checkpoint，且 CephFS MDS 仅配冷备并长期忽视 2,048 段日志积压；治理后，落实 64 桶两级哈希目录配 16 活跃固定 Pin MDS、64 MiB WebDataset 打包、本地 NVMe Burst Buffer + 异步匀速回刷对齐 `RS(8+2)` 池，以及 1:1 Standby-Replay 热备与独立 NVMe 元数据池。

| 治理维度 | 治理前（高危组合） | 治理后（工程基线） | 量化改善（`calc/25.py`） |
|---|---|---|---|
| 100 万文件热目录过载与遍历 | 混合锁过载 32.77x，`ls -l` 400.0 s | 64 桶 × 16 固定 Pin 只读 0.22x，遍历 2.72 s | 过载消除，遍历快 147.1x（Model 1b） |
| 100 GB/s 集群小文件有效读带宽 | 64 KiB 裸小文件 1.31 GB/s（元占 80.0%） | 64 MiB WebDataset 100.00 GB/s（元占 5.9%） | 吞吐提速 76.3x（Model 2） |
| 2 TiB 同步 Checkpoint 停顿与读饥饿 | 停顿 72.98 s，DataLoader 饥饿 50.8% | 本地 NVMe 1.43 s + 异步回刷，饥饿 0.0% | 停顿缩减 51.0x，读饥饿归零（Model 3） |
| MDS 故障切换 POSIX 冻结时长 | 2,048 段冷备回放 239.8 s（杀全作业） | Standby-Replay 热备 36.0 s（< 180 s 线） | 冻结压缩 85.0%，作业无中断（Model 4a） |

## 第 6 章 · 值班 Runbook 检查清单

遇训练 DataLoader 吞吐骤降、Checkpoint 写入超时、`ls` 卡死或节点涌现 `D` 状态进程时，先按四路定界树在 5 分钟内锁定问题域，再逐条执行以下 12 项检查与止血动作：

![元数据卡死、带宽塌缩与 D 状态挂起四路定界树](assets/25-parallel-fs-metadata-sre/fig-08.svg)

- [ ] **1. 核查 MDS 缓存、Cap Recall 与 NameNode 堆**：跑 `ceph health detail`、`ceph tell mds.<id> perf dump | jq '.mds_mem, .mds_cache'` 或 HDFS NameNode JMX。判据：CephFS 缓存 < 95% `mds_cache_memory_limit`、无 `MDS_CLIENT_RECALL` / `MDS_CACHE_OVERSIZED`；HDFS JVM 堆 < 75%、GC < 1 s。动作：驱逐滞留 Caps 客户端或调大上限，超 2 亿文件迁 HDFS Federation。
- [ ] **2. 排查百万文件热目录与单 MDS/MDT 锁倾斜**：跑 `ceph tell mds.<id> dump_ops_in_flight` 或 `lctl get_param mdt.*.md_stats`。判据：单目录文件 < 100,000、跨 MDS QPS 极差 < 2x、挂载启 `noatime`。动作：中止 `ls -l`/`find`，按两级哈希拆桶并配 `ceph.dir.pin` 或 `lfs setdirstripe --max-inherit 0`。
- [ ] **3. 核查元数据 RPC 占比与平均 I/O 块粒度**：采存储元数据/数据 RPC 比并跑 `iostat -xm 1 3` 查 `rareq-sz`。判据：训练读元占比 < 10%、平均读块 >= 1 MiB、无百 GB/s 池跌破 5 GB/s 现象。动作：叫停 4–64 KiB 裸小文件作业，离线打包为 64–256 MiB WebDataset 或 Parquet。
- [ ] **4. 审计 OST/OSD 条带对齐度与写放大**：跑 `lfs getstripe <ckpt_dir>` 或查 Ceph EC 池 `k+m` 与 4 MiB 对象对齐。判据：物理写字节与逻辑写字节之比贴近理论冗余（对齐 `RS(8+2)` 约 1.25x，3 副本约 3.0x），无部分条带 RMW 翻倍。动作：调 `lfs setstripe` 对齐 RAID 边界并分散至多 OST。
- [ ] **5. 定界 Checkpoint 期间的 DataLoader 读饥饿与 QoS**：对照 Checkpoint 前后 `data_time`、OST 读延迟 p99 与读带宽。判据：写峰期 DataLoader 读波动 < 10%、p99 < 30 ms。动作：启 Lustre TBF 或 Ceph `mClock` 硬预留读带宽，限速后台修复回填（见 [DATA-18](./18-object-storage-ec-cache.md)）。
- [ ] **6. 检查计算节点页缓存脏页积压与刷盘停顿**：跑 `grep -E "Dirty|Writeback" /proc/meminfo` 与 `sysctl vm.dirty_ratio`。判据：`Dirty` 未撞击 `vm.dirty_ratio` 引发全局阻塞，`fsync()` 尾延迟 < 5 s。动作：顺序大块写切 `O_DIRECT`（3FS `USRBIO`）或本地 NVMe Burst Buffer，必要时按字节收紧 `vm.dirty_bytes`。
- [ ] **7. 校验本地 NVMe Burst Buffer 回刷与远端保留**：查本地 NVMe 空间、异步队列与远端 `_SUCCESS` 标记。判据：NVMe 占用 < 75%，回刷在下一周期前（如 100 s 内）清零，远端至少留 2 份已校验 Checkpoint。动作：积压超 2 周期即降频或扩回刷通道，远端未落盘前禁删旧备份。
- [ ] **8. 审计 CephFS MDS 日志段数与 Standby-Replay 热备**：跑 `ceph fs status` 与 `ceph tell mds.<id> perf dump | jq '.mds_log'`。判据：1:1 `standby-replay` 热备在线，MDLog 段数 <= 128（< 512 MiB），无 `MDS_TRIM` 告警，元数据池独享 NVMe。动作：日志暴涨立即查元数据慢盘与 OSD 恢复限速，恢复修剪后再切主备。
- [ ] **9. 核算 Lustre OST 恢复窗口与客户端驱逐**：跑 `lctl get_param obdfilter.*.recovery_status obdfilter.*.recovery_time_hard` 并查 `evicting` 日志。判据：`recovery_time_hard` 大于全集群客户端数除以重连速率的 1.5 倍，24 h 非计划驱逐 == 0。动作：超 4,096 节点提前调宽恢复窗并分批维护 OSS，先验 STONITH Fencing 再切备机。
- [ ] **10. 隔离 `D` 状态不可中断睡眠进程与僵尸挂载**：跑 `ps -eo pid,stat,wchan:32,comm | awk '$2 ~ /D/'` 与 `cat /proc/<pid>/stack`。判据：零训练进程或 `kubelet` 持续 `D` 状态超 30 s。动作：停扫该挂载点的 `df`/探针并 `kubectl cordon` 节点；确认后端永久失效则存储侧标 Failout、客户端 `umount -l`，残余 `D` 态经排空重启节点回收。
- [ ] **11. 监控 3FS / JuiceFS 外部 KV 元数据延迟与冲突**：跑 `fdbcli --exec status` 或 `juicefs stats` 查 GRV 延迟、`meta.lat` 与冲突率。判据：GRV < 5 ms、元数据 p99 < 10 ms、冲突率 < 1%。动作：热点目录按前缀打散，确保 FoundationDB TLog 独享低延迟 NVMe（见 [DATA-08](./08-etcd-zk-controlplane.md)）。
- [ ] **12. 季度执行元数据切换与混合负载压测演练**：以 `mdtest` + `ior` 叠模拟 2 TiB Checkpoint 脉冲并注入 MDS/OST 切换。判据：POSIX 冻结 < 60 s、DataLoader 波动 < 10%、零客户端驱逐与 `D` 态残留。动作：将实测重连速率、回放速度与写放大回填 `calc/25.py` 更新容量红线。

## 延伸阅读

- [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性约定与写放大](./01-btree-lsm-wal.md)：对照单机 `fsync` 持久性边界、页缓存脏页回写机制与写放大算术。
- [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：深入理解元数据主备切换、STONITH Fencing 与租约安全界。
- [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：对照协调型控制面存储与并行文件系统元数据服务的内存与写放大共性。
- [DATA-18｜AI 数据基础设施｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md) 与 [DATA-19｜AI 数据基础设施｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md)：打通并行文件系统下层的对象存储纠删码重建、JuiceFS 缓存预热与上层 Parquet/Lance/WebDataset 训练语料格式。
- [DATA-20｜AI 数据基础设施｜向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池](./20-vector-db-kv-store.md) 与 [DATA-24｜缓存与流存储｜派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次](./24-derived-data-stream-consistency.md)：延伸至大模型推理跨机 KV 存储池与流式检查点背压算术。

## 参考文献

[1] Sage A. Weil, Scott A. Brandt, Ethan L. Miller, Darrell D. E. Long & Carlos Maltzahn. Ceph: A Scalable, High-Performance Distributed File System (USENIX OSDI, 2006) [https://www.usenix.org/legacy/events/osdi06/tech/weil.html](https://www.usenix.org/legacy/events/osdi06/tech/weil.html)

[2] Sage A. Weil, Kristal T. Pollack, Scott A. Brandt & Ethan L. Miller. Dynamic Metadata Management for Petabyte-Scale File Systems (ACM/IEEE SC, 2004) [https://doi.org/10.1109/SC.2004.22](https://doi.org/10.1109/SC.2004.22)

[3] Ceph Documentation. MDS Cache Configuration (`mds_cache_memory_limit` & Client Recall) [https://docs.ceph.com/en/latest/cephfs/cache-configuration/](https://docs.ceph.com/en/latest/cephfs/cache-configuration/)

[4] Ceph Documentation. Configuring Multiple Active MDS Daemons (`max_mds`, Dynamic & Ephemeral Pinning) [https://docs.ceph.com/en/latest/cephfs/multimds/](https://docs.ceph.com/en/latest/cephfs/multimds/)

[5] Ceph Documentation. CephFS Health Messages (`MDS_CLIENT_RECALL`, `MDS_CACHE_OVERSIZED`, `MDS_TRIM`) [https://docs.ceph.com/en/latest/cephfs/health-messages/](https://docs.ceph.com/en/latest/cephfs/health-messages/)

[6] Peter J. Braam. The Lustre Storage Architecture (arXiv:1903.01955, 2019) [https://arxiv.org/abs/1903.01955](https://arxiv.org/abs/1903.01955)

[7] Lustre Project. Lustre Operations Manual: DNE Distributed Namespace & Recovery [https://doc.lustre.org/lustre_manual.xhtml](https://doc.lustre.org/lustre_manual.xhtml)

[8] Konstantin Shvachko, Hairong Kuang, Sanjay Radia & Robert Chansler. The Hadoop Distributed File System (IEEE MSST, 2010) [https://doi.org/10.1109/MSST.2010.5496972](https://doi.org/10.1109/MSST.2010.5496972)

[9] Apache Hadoop Documentation. HDFS Architecture Guide [https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

[10] Apache Hadoop Documentation. HDFS Federation [https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/Federation.html](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/Federation.html)

[11] Frank Schmuck & Roger Haskin. GPFS: A Shared-Disk File System for Large Computing Clusters (USENIX FAST, 2002) [https://www.usenix.org/conference/fast-02/gpfs-shared-disk-file-system-large-computing-clusters](https://www.usenix.org/conference/fast-02/gpfs-shared-disk-file-system-large-computing-clusters)

[12] DeepSeek AI. 3FS: Fire-Flyer File System (GitHub, 2025) [https://github.com/deepseek-ai/3FS](https://github.com/deepseek-ai/3FS)

[13] Jeff Terrace & Michael J. Freedman. Object Storage on CRAQ: High-Throughput Chain Replication for Read-Mostly Workloads (USENIX ATC, 2009) [https://www.usenix.org/conference/usenix-09/object-storage-craq-high-throughput-chain-replication-read-mostly-workloads](https://www.usenix.org/conference/usenix-09/object-storage-craq-high-throughput-chain-replication-read-mostly-workloads)

[14] Satadru Pan, Theano Stavrinos, Yunqiao Zhang et al. Facebook's Tectonic Filesystem: Efficiency from Exascale (USENIX FAST, 2021) [https://www.usenix.org/conference/fast21/presentation/pan](https://www.usenix.org/conference/fast21/presentation/pan)

[15] JuiceData. JuiceFS Architecture (Metadata Engine & Chunk/Slice Layout) [https://juicefs.com/docs/community/architecture/](https://juicefs.com/docs/community/architecture/)

[16] WebDataset Project. WebDataset: High-Performance I/O for Large-Scale Deep Learning (GitHub) [https://github.com/webdataset/webdataset](https://github.com/webdataset/webdataset)

[17] Alex Aizman, Gavin Maltby & Thomas Breuel. High Performance I/O For Large Scale Deep Learning (IEEE Big Data, 2019; arXiv:2001.01858) [https://arxiv.org/abs/2001.01858](https://arxiv.org/abs/2001.01858)

[18] PyTorch Contributors. `torch.distributed.checkpoint` Documentation [https://docs.pytorch.org/docs/stable/distributed.checkpoint.html](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html)

[19] Aaron Grattafiori, Abhimanyu Dubey et al. The Llama 3 Herd of Models (arXiv:2407.21783, 2024) [https://arxiv.org/abs/2407.21783](https://arxiv.org/abs/2407.21783)

[20] Jingyu Zhou, Meng Xu, Alexander Shraer et al. FoundationDB: A Distributed Unbundled Transactional Key Value Store (ACM SIGMOD, 2021) [https://dl.acm.org/doi/10.1145/3448016.3457559](https://dl.acm.org/doi/10.1145/3448016.3457559)

---

上一篇：[DATA-24｜缓存与流存储｜派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次](./24-derived-data-stream-consistency.md) · [目录](./README.md) · 下一篇：[DATA-21｜索引｜数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md)
