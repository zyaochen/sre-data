# DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热

> **一句话**：百 PB 级对象存储能兼顾高于 `11` 个 `9` 的持久性与写后读强一致，靠的是将「Raft 强一致键值元数据面」与「跨机架不可变纠删码（Erasure Coding）数据面」解耦；但在万卡训练场景下，忽视单前缀 `3,500 PUT/s` 限流红线、单盘 `16 TB` 重建拉起的 `71.11 Gbps` 跨架流量或本地 LRU 缓存循环驱逐，会让 GPU 集群瞬间陷入 `503 SlowDown` 与 I/O 断流。
>
> 🎯 **这篇文档解决什么问题**：大模型预训练底座最常踩中四类存储事故——`4,096` 张 GPU 同秒向同一前缀写 Checkpoint，撞穿单索引分区 `3,500 PUT/s` 上限触发 `503 SlowDown`；高阶纠删码池在坏盘或机架闪断后全速重建，瞬时拉起数十 `Gbps` 跨架读流挤垮前台吞吐；`14.0 TiB` 训练集塞进 `10.0 TiB` 本地 NVMe 缓存池，顺序扫描引发 LRU 循环驱逐使次轮命中率跌至 `0%`；千万级散装小文件撑爆 JuiceFS 元数据内存并诱发 FUSE 进程被 cgroups OOM Kill。本篇从纠删码与修复带宽算术出发，拆解强一致元数据协议、前缀哈希散列与分布式缓存预热护栏。
>
> 使用方式：第 1 章推导 Reed-Solomon 与局部重建码（LRC），并用 `arith.py ec_rebuild` 复算冗余倍数、跨架修复带宽与位衰减概率；第 2 章拆解 S3 ShardStore 与 Ceph RGW 强一致元数据架构及 Multipart 原子可见协议；第 3 章剖析 `4,096` 卡 Checkpoint 前缀散列与分段传输算术；第 4 章给出 JuiceFS / Alluxio 块缓存、防循环驱逐准则与 Mountpoint 选型；第 5 章复盘 S3 US-EAST-1 索引故障等生产案例。线上告警请直翻第 6 章执行 12 步清单。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **对象存储用控制面与数据面物理解耦打破「低成本海量容量」与「写后读强一致」的冲突**。底层数据块采用追加写不可变条带（`RS(8+4)` 或 `RS(12+4)`，冗余仅 `1.33x–1.50x`），上层对象键到条带清单的映射沉入按字典序范围分片的 Raft 强一致键值引擎（如 AWS S3 ShardStore [[1]](https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html) [[2]](https://dl.acm.org/doi/10.1145/3477132.3483540)），靠 `CompleteMultipartUpload` 单点切换版本指针实现写后读强一致 [[6]](https://aws.amazon.com/s3/consistency/)。
- **标准纠删码 `RS(8+4)` 将空间冗余从 `3.00x` 压至 `1.50x`，但单盘故障会引发 `8` 倍跨机架修复读放大**。单块 `16 TB` 硬盘故障若要求 `4` 小时内全速重建，`RS(8+4)` 必须跨机架读取 `128.0 TB` 存活块，瞬时拉起 **`71.11 Gbps`** 重建流；将修复窗口放宽至 `24` 小时可将跨架带宽压回 **`11.85 Gbps`**（低于 `25 Gbps` 机架后台限速红线），持久性依然高达约 **`15.8` 个 `9`**；百 `PB` 温冷池则可借局部重建码 `LRC(12,2,2)` 将单盘修复读取减半 [[4]](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)。
- **字典序元数据分区决定了单前缀存在硬吞吐上限（`3,500 PUT/s` · `5,500 GET/s`），`2` 位十六进制盐值即可扩出百倍并发**。`4,096` 张 GPU 齐写 `ckpt/step_1000/rank_*` 会打爆单一元数据分区返回 `HTTP 503 SlowDown` [[7]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)；首层注入 `00..ff` 共 `256` 桶哈希前缀后，聚合上限跃升至 **`896,000 PUT/s`**（每桶仅 `16 PUT/s`），配合节点内内存聚合大文件与 `8–16 MiB` 分段并发传输可彻底消除限流抖动 [[8]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html) [[20]](https://pytorch.org/docs/stable/distributed.checkpoint.html)。
- **AI 多轮训练靠本地 NVMe 块缓存吸收重复读，但缓存池小于数据集（如 `14.0 TiB` 塞进 `10.0 TiB`）会触发 LRU 循环驱逐使命中率归零**。JuiceFS 将文件切为 `64 MiB` Chunk 与 `4 MiB` 对齐缓存块 [[15]](https://juicefs.com/docs/community/architecture/)，训练前执行 `juicefs warmup -p 32` 预热可消除首轮冷抖动 [[16]](https://juicefs.com/docs/community/cache/)；当数据集超出单机盘容量时，必须组建分布式一致性哈希共享缓存池（总有效容量 `>= 1.2x` 数据集）或启用静态分片锁驻 [[18]](https://docs.alluxio.io/os/user/stable/en/Overview.html)，并为 FUSE 容器预留 `>= 8–16 GiB` 内存严防 OOM 断挂。
- **元数据子系统冷启动全量校验与高并发 `LIST` 扫描是超大规模存储池最隐蔽的放大器**。2017 年 AWS S3 US-EAST-1 事故因摘流命令参数手误击穿索引法定容量，重启阶段强制完整性校验将恢复拖长至 `4` 小时 `17` 分钟 [[21]](https://aws.amazon.com/message/41926/)；业务侧则严禁用千卡并发 `LIST` 轮询目录，须统一改用单键 `_SUCCESS` 标记文件点查。

本文对应全书四个数据维度中的**分片与恢复**（纠删码跨故障域条带放置、坏盘重建带宽流控、前缀哈希分区打散）与**吞吐与放大**（`k` 倍修复读放大、小文件元数据膨胀、NVMe 缓存循环驱逐与 FUSE 预读缓冲），同时衔接**持久与事务**（端到端 `CRC32C` 校验、Multipart 原子指针切换）与**复制与共识**（ShardStore / TiKV 元数据多数派线性一致读，见 [DATA-06](./06-raft-paxos-quorum.md)）。本文上承列式检索存储的冷热分层（见 [DATA-17](./17-olap-search-engines.md)），并为下一篇 Parquet/Lance/Iceberg 湖仓表格式与训练语料供给（见 [DATA-19](./19-lakehouse-training-data.md)）提供底层字节存储底座。

![超大规模对象存储拆分强一致元数据与不可变纠删码数据面](assets/18-object-storage-ec-cache/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 纠删码与重建算术 | `RS(8+4)` 省一半盘，坏盘修复为何打爆机架上联？ | Galois 域编码、`LRC`、`arith.py ec_rebuild` | `ceph -s`、`mClock`、`osd_max_backfills` |
| 第 2 章 · 强一致元数据架构 | 不可变块池如何做到写后读强一致且不漏孤儿块？ | ShardStore Raft KV、Multipart 原子切换 | `list-multipart-uploads`、Lifecycle 回收 |
| 第 3 章 · 前缀限流与并发写 | `4,096` 卡保存 Checkpoint 为何全报 `503 SlowDown`？ | 字典序分区阈值、`256` 桶散列、`16 MiB` 分片 | `503` 监控、前缀盐值、`_SUCCESS` 单键点查 |
| 第 4 章 · 训练缓存与预热 | 为何挂了 NVMe 缓存，第 2 个 Epoch 吞吐反而归零？ | `64 MiB`/`4 MiB` 切片、LRU 循环驱逐、一致性哈希 | `juicefs stats`、`warmup -p 32`、FUSE RSS |
| 第 5–6 章 · 事故复盘与 Runbook | 训练断流、网卡打满或 `ENOTCONN` 时前 `5` 分钟查哪？ | S3 索引雪崩复盘、FUSE OOM、四路 12 步清单 | 访问日志状态码、跨架流量、缓存命中率 |

## 第 1 章 · 纠删码（Erasure Coding）数学与重建风暴算术：冗余率、跨架带宽与静默位衰减

当 AI 语料湖与模型权重仓库跨入 `100 PB` 量级时，沿用块存储时代的 `3` 副本（`3.00x` 空间开销）意味着存 `100 PB` 有效数据需采购 `300 PB` 裸盘与配套机柜电力。超大规模对象存储（AWS S3 [[1]](https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html)、Azure Storage [[4]](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)、Meta f4 [[14]](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/muralidhar)、Ceph RADOS [[10]](https://www.usenix.org/legacy/events/osdi06/tech/weil.html) [[11]](https://docs.ceph.com/en/latest/rados/operations/erasure-code/) 与 MinIO [[12]](https://min.io/docs/minio/linux/operations/concepts/erasure-coding.html)）全面转向**纠删码（Erasure Coding, EC）**，用可控的代数编码算力换取 `50%` 以上的硬件空间节省。

### 1.1 从 3 副本到 Reed-Solomon 与局部重建码（LRC）：Galois 域编码与 ISA-L 硬件加速

标准里德-所罗门码 **`RS(k+m)`** [[3]](https://epubs.siam.org/doi/10.1137/0108018) 将对象条带（Stripe）等分为 $`k`$ 个数据块 $`D_1, \dots, D_k`$，在伽罗瓦域 $`\text{GF}(2^8)`$（加法为 `XOR`，乘法经查表或 SIMD 洗牌指令完成）上左乘 $`(k+m) \times k`$ 生成矩阵 $`\mathbf{G}`$（上半为 $`k \times k`$ 单位阵 $`\mathbf{I}_k`$，下半为 $`m \times k`$ 柯西矩阵），算出 $`m`$ 个校验块 $`P_1, \dots, P_m`$：

$$\begin{bmatrix} \mathbf{I}_k \\ \mathbf{C}_{m \times k} \end{bmatrix} \begin{bmatrix} D_1 \\ \vdots \\ D_k \end{bmatrix} = \begin{bmatrix} D_1 \\ \vdots \\ D_k \\ P_1 \\ \vdots \\ P_m \end{bmatrix}, \qquad \text{空间冗余倍数 } R_{\text{space}} = \frac{k + m}{k}$$

柯西矩阵保证了 $`\mathbf{G}`$ 的**任意 $`k`$ 行子矩阵均满秩可逆**（MDS 性质）。系统将 $`n = k + m`$ 个块打散至 $`n`$ 个独立机架故障域；只要存活块不少于 $`k`$ 个（**容忍任意 $`m`$ 块故障**），拉取任意 $`k`$ 块左乘逆矩阵 $`\mathbf{G}_{\text{survive}}^{-1}`$ 即可还原全量数据。借助 Intel `ISA-L` 的 `AVX2` / `AVX-512` 向量化指令 [[13]](https://github.com/intel/isa-l)，单核即可跑出 `10–25 GB/s` 的 `RS(8+4)` 编码吞吐；真正的线上代价藏在**坏盘修复时的跨机架网络读放大**里。

![RS(8+4) 将冗余从 3.00x 压至 1.50x，代价是 8 倍修复读放大](assets/18-object-storage-ec-cache/fig-02.svg)

如图 2 所示，以单盘 **`16 TB`**、年化故障率（AFR）**`1.5%`** [[22]](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data)、**`4` 小时**修复窗口为统一标尺，三类架构对比鲜明：

1. **`3` 副本复制（`1+2`）**：冗余 **`3.00x`**（净容量率 **`33.3%`**），同组容忍 **`2` 块盘故障**，持久性约 **`11.7` 个 `9`**。修复仅需单存活副本 **`1` 倍直拷**（读取 **`16.0 TB`**，`4h` 带宽 **`8.89 Gbps`**），专用于元数据分片与低延迟热块池。
2. **标准纠删码 `RS(8+4)`**：通用对象存储主力配置，冗余压至 **`1.50x`**（净容量率 **`66.7%`**），容忍**任意 `4` 块盘故障**，理论持久性约 **`18.9` 个 `9`**。但面对占 `99%+` 比例的单盘故障 [[4]](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang) [[5]](https://www.vldb.org/pvldb/vol6/p325-sathiamoorthy.pdf)，解码器必须跨机架读齐 **`8` 块**存活分片——单盘 `16 TB` 故障放大为 **`128.0 TB`** 跨架读取，`4h` 内拉起 **`71.11 Gbps`** 读流；若用 **`RS(12+4)`**（冗余 **`1.33x`**）则放大至 `12` 倍读取。
3. **局部重建码 `LRC(12,2,2)`** [[4]](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)：Azure Storage 与 Ceph LRC（及 Meta `f4` 局部异或码 [[14]](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/muralidhar)）将 `12` 个数据块分为两组（每组 `6` 块）各算 `1` 个局部校验块，再算 `2` 个全局校验块（`12+2+2` 条带，冗余 **`1.33x`**），容忍**任意 `3` 块及 `86%` 四块故障**，持久性**高于 `14` 个 `9`**。单盘故障时仅读同组剩余 **`6` 块**异或还原，修复读取减半至 **`96.0 TB`**（`4h` 带宽 **`53.33 Gbps`**）。

### 1.2 坏盘重建风暴与持久性算术：为什么 `16 TB` 单盘 `4` 小时修复会拉起 `71.11 Gbps` 跨架流量

为什么很多团队在百节点对象存储上线初期风平浪静，运行一年进入硬盘故障高发期后，每逢坏盘或单台存储服务器重启，前端 PyTorch DataLoader 的读取延迟就集体飙高十倍？用连续时间马尔可夫链（CTMC）与带宽公式把重建流算清楚，答案一目了然。

设条带参数为 $`(k, m)`$，总块数 $`n = k + m`$，单块大容量硬盘承载的数据量为 $`S_{\text{drive}}`$（十进制 `TB`），单盘年化故障率为 $`\lambda`$（如 `AFR = 1.5%`，即 $`\lambda = 0.015\text{ yr}^{-1}`$），坏盘检出加数据重建的平均窗口为 $`T_{\text{repair}}`$（小时），则年化修复率 $`\mu = 8760 / T_{\text{repair}}`$（$`\mu \gg \lambda`$）。修复单块故障盘需跨机架读取的存活数据总量 $`V_{\text{read}}`$ 与持续跨架网络带宽 $`B_{\text{rebuild}}`$ 为：

$$V_{\text{read}} = k \cdot S_{\text{drive}}, \qquad B_{\text{rebuild}} = \frac{V_{\text{read}} \times 1000 \times 8}{T_{\text{repair}} \times 3600} \;\text{ (Gbps)}$$

而在马尔可夫状态转移链 $`m+1 \text{ 块损坏}`$ 吸收态下，单个条带一年内因连续坏穿 $`m+1`$ 块盘导致不可恢复数据丢失的年化速率 $`\lambda_{\text{stripe}}`$ 与持久性「`9` 的个数」$`N_{\text{nines}}`$ 为：

$$\lambda_{\text{stripe}} \approx (m + 1) \binom{n}{m + 1} \frac{\lambda^{m + 1}}{\mu^m}, \qquad N_{\text{nines}} = -\log_{10}(\lambda_{\text{stripe}})$$

直接调用仓库配套脚本 `tools/arith.py ec_rebuild` 复算图 2 与图 3 中的五组典型配置（参数依次为 `k`、`m`、`盘容量 TB`、`修复小时数`、`AFR%`）：

```bash
# 1) RS(8+4)，16 TB 盘，4h 全速修复 vs 24h 限速修复
$ python3 tools/arith.py ec_rebuild 8 4 16 4 1.5
overhead 1.50x, repair read 128.0 TB, bandwidth 71.11 Gbps, ~18.9 nines durability
$ python3 tools/arith.py ec_rebuild 8 4 16 24 1.5
overhead 1.50x, repair read 128.0 TB, bandwidth 11.85 Gbps, ~15.8 nines durability

# 2) 3 副本(1+2) 与 RS(6+3)，16 TB 盘，4h 修复（注：LRC(12,2,2) 单盘局部读 6 块同为 96.0 TB / 53.33 Gbps）
$ python3 tools/arith.py ec_rebuild 1 2 16 4 1.5
overhead 3.00x, repair read 16.0 TB, bandwidth 8.89 Gbps, ~11.7 nines durability
$ python3 tools/arith.py ec_rebuild 6 3 16 4 1.5
overhead 1.50x, repair read 96.0 TB, bandwidth 53.33 Gbps, ~14.6 nines durability

# 3) 高密度大容量盘：RS(12+4)，20 TB 盘，6h 修复
$ python3 tools/arith.py ec_rebuild 12 4 20 6 1.5
overhead 1.33x, repair read 240.0 TB, bandwidth 88.89 Gbps, ~17.4 nines durability
```

![单块 16 TB 硬盘 4 小时重建，RS(8+4) 瞬时拉起 71.11 Gbps 跨架读流](assets/18-object-storage-ec-cache/fig-03.svg)

对照图 3 中 **`25 Gbps` 机架后台限速红线**（双 `100 Gbps` 上联 ToR 为后台修复预留约 `25%` 带宽，网络拓扑见 [`SRE-Network`](https://zyaochen.github.io/sre-network/)），两条工程定律清晰可见：

- **强求极短修复窗口会自造网络雪崩**。`16 TB` 盘在 `RS(8+4)` 下 `4h` 全速重建需拉满 **`71.11 Gbps`**；`20 TB` 盘配 `RS(12+4)` 在 `6h` 修复需读取 **`240.0 TB`**、带宽冲上 **`88.89 Gbps`**；即便 `RS(6+3)` 全速 `4h` 修复（读取 **`96.0 TB`**）也达 **`53.33 Gbps`**，全部击穿单机架后台配额。若整机 `36` 块盘离线立即并发重建，流量更会放大数十倍。
- **`m=4` 的容错裕度足以「以时间换带宽」**。将 `RS(8+4)` 修复窗从 `4h` 放宽至 **`24h` 限速修复**（仍读取 `128.0 TB`），跨架带宽从 `71.11 Gbps` 骤降至 **`11.85 Gbps`**，持久性仍高达 **`15.8` 个 `9`**，远超 `3` 副本 `4h` 修复的 `11.7` 个 `9`。

大跨度修复读取还会撞上硬盘**不可恢复读取错误（URE / 位衰减，见 [DATA-05](./05-corruption-backup-pitr.md)）**。按 $`\text{BER} = 10^{-14}`$ 调用 `tools/arith.py bitrot` 复算：

```bash
$ python3 tools/arith.py bitrot 128 14
expected UREs 10.240, P(>=1 URE) 100.00%
$ python3 tools/arith.py bitrot 240 14
expected UREs 19.200, P(>=1 URE) 100.00%
```

读取 `128.0 TB` 期望撞上 **`10.24`** 次扇区 URE（概率 **`100.00%`**），读取 `240.0 TB` 期望撞上 **`19.20`** 次。因此生产对象池严禁用 `m=1` 或大容量盘配 `m=2`；唯有 `m >= 3`（如 `RS(8+4)`），重建中撞上单扇区坏块时才能拉取第 `9` 个存活块无缝绕过。

### 1.3 后台修复流控与端到端校验和：Ceph `mClock` 限速、故障延迟摘除与 Bitrot 巡检

自建 Ceph RGW 或 MinIO 必须通过三项配置锁死重建爆炸半径 [[11]](https://docs.ceph.com/en/latest/rados/operations/erasure-code/) [[12]](https://min.io/docs/minio/linux/operations/concepts/erasure-coding.html)：

1. **强制机架级 CRUSH 故障域隔离**：显式绑定 `crush-failure-domain=rack` 与 `plugin=isa`，防止单台 ToR 交换机重启同时离线同一条带的多个分片：

```bash
$ ceph osd erasure-code-profile set ec-84-rack plugin=isa k=8 m=4 crush-failure-domain=rack crush-device-class=hdd
$ ceph -s
  cluster:
    health: HEALTH_WARN
            Degraded data redundancy: 142850/98400000 objects degraded (0.145%), 48 pgs degraded, 12 pgs recovering
  io:
    client:   18 GiB/s rd, 4.2 GiB/s wr, 24.50k op/s rd, 3.10k op/s wr
    recovery: 1.4 GiB/s, 368 objects/s
```

上面 `recovery: 1.4 GiB/s` 折合网络流量约 `12.0 Gbps`；若突破 `3.0 GiB/s`（约 `25.8 Gbps`）须立即压低并发。
2. **启用 `mClock` 队列并拉长整机离线容忍窗**：切至 `high_client_ops` 保障前台训练，锁 `osd_max_backfills = 1`，并将 `mon_osd_down_out_interval` 从 `600 s` 延至 `1800 s`（短暂重启靠增量日志追平，免搬数百 `TB` 数据）：

```bash
$ ceph config set osd osd_mclock_profile high_client_ops
$ ceph config set osd osd_max_backfills 1
$ ceph config set mon mon_osd_down_out_interval 1800
```

3. **端到端校验和与后台 Deep Scrub**：AWS S3 全链路核验 **`CRC32C`** [[9]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html)，MinIO 分片内嵌 HighwayHash 读时自愈 [[12]](https://min.io/docs/minio/linux/operations/concepts/erasure-coding.html)；冷归档池须按月执行后台 `deep-scrub`，在坏块超 $`m`$ 前静默修复。

## 第 2 章 · 强一致元数据控制面与不可变数据面：ShardStore、Multipart 原子可见与孤儿块回收

早期对象存储曾采用最终一致性，刚 `PUT` 完新 Checkpoint 紧接着 `GET` 或 `LIST` 可能读到 `404` 或旧权重。2020 年底 AWS S3 全面切换为**写后读与列表（LIST）强一致性** [[6]](https://aws.amazon.com/s3/consistency/)，核心范式正是**不可变追加数据面 + Raft/Paxos 强一致键值元数据面**。

### 2.1 控制面与数据面物理解耦：为什么百 PB 对象存储绝不走原地覆写（In-place Overwrite）

若原地修改 `RS(8+4)` 条带中的 `4 KiB`，引擎必须加跨机架分布式锁、读旧数据与 `4` 个校验块重算差量再同步覆写 `5` 台节点，既产生严重读改写放大，断连还会留下撕裂条带。因此对象存储在块层严守**不可变追加契约** [[2]](https://dl.acm.org/doi/10.1145/3477132.3483540)：
- **数据面（EC 存储池）只认不可变块 ID**：每次 `PUT` 或覆写同名对象均分配全新块位置写入 $`k+m`$ 分片；元数据提交前新分片对外隐身，全程无读锁。
- **元数据面（ShardStore）维护 `ObjectKey -> 条带清单` 强一致映射**：AWS S3 **ShardStore** [[2]](https://dl.acm.org/doi/10.1145/3477132.3483540) 按字典序分片并运行 Raft/Multi-Paxos 共识，单机底层采用定制 LSM-Tree 引擎（键存 LSM 树，块清单按 Extent 追加以压低写放大，见 [DATA-01](./01-btree-lsm-wal.md)），经轻量级形式化验证保障崩溃恢复正确性。同名覆写仅在共识组内原子切换指针，旧块交由后台 GC 异步回收。

### 2.2 Multipart Upload 两阶段原子可见协议：并发写纠删条带与 `Complete` 单点指针切换

单个大模型分片文件常达 `4–64 GiB`，生产传输超过 `100 MiB` 一律走 **Multipart Upload（分段上传）** [[8]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html)，两阶段原子提交流程如图 4 所示：

![大对象先并发写纠删条带，再由 Complete 原子提交强一致元数据](assets/18-object-storage-ec-cache/fig-04.svg)

1. **阶段一：数据面并行编码落盘（对外不可见）**。客户端调 `InitiateMultipartUpload` 拿到 `UploadId` 后，按 **`8–16 MiB`** 切分并开启 **`64` 路并发 `UploadPart`（每片 `16 MiB`）** 附带 `CRC32C` 摘要 [[9]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html)。网关即时完成 **`RS(8+4)`** 编码直写 **`12` 个故障域块节点**，核验 **`CRC32C`** 落盘后返回块位置与 **`ETag`**。期间外部读取该键绝不会见到半成品。
2. **阶段二：控制面 Raft 原子提交与线性一致读**。全部分片传完后，客户端发 `CompleteMultipartUpload` 提交 `(PartNumber, ETag)` 清单。网关向**元数据 ShardStore** 发起 Raft 提案绑定 `ObjectKey -> 条带清单指针`，**多数派持久化成功返回 `200 OK`** 后，后续 **`GET` / `LIST`** 走 Leader 租约或 `ReadIndex` 线性一致读立即命中新版本（见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-07](./07-clock-lease-fencing.md)）[[6]](https://aws.amazon.com/s3/consistency/)。并发同名写入由 Raft 日志严格串行化，亦可加 `If-None-Match: "*"` 实现原子互斥创建。

### 2.3 未完成分段垃圾回收（Lifecycle Abort）与删除墓碑边界

训练作业若因 NCCL 超时或抢占在 `UploadPart` 中途退出，未调 `Complete` 也未 `Abort` 的分片会沦为 `ls` 不可见却实占物理空间的**孤儿分片（Orphaned Parts）**。线上必须强制下发生命周期自动回收规则：

```bash
# 1) 审计桶内悬挂未完成的 Multipart 会话（若输出成千上万条说明存在严重孤儿块泄漏）
$ aws s3api list-multipart-uploads --bucket ai-ckpt-prod --max-uploads 20

# 2) 强制下发 Bucket Lifecycle 策略：自动清理超过 3 天仍未 Complete 的分段上传块与过期非当前版本
$ aws s3api put-bucket-lifecycle-configuration \
    --bucket ai-ckpt-prod \
    --lifecycle-configuration '{
      "Rules": [{
        "ID": "abort-stale-mpu-and-expire-noncurrent",
        "Status": "Enabled",
        "Filter": {"Prefix": ""},
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 3},
        "NoncurrentVersionExpiration": {"NoncurrentDays": 7}
      }]
    }'
```

同理，在 Ceph RGW 自建集群中，用户执行大规模 `DELETE` 删除千万级历史临时对象时，前端控制面只是在元数据索引里秒级写入删除墓碑并返回 `204 No Content`，底层 RADOS 不可变尾块（Tail Objects）则排队进入 `rgw gc list` 异步回收队列。若训练任务每天生成并删除上亿个对象，而 `rgw_gc_max_objs` 与回收并发线程保持过小默认值，GC 队列积压会导致底层 `ceph df` 物理空间持续飙向 `85%` 满盘只读红线，这也是巡检清单必须对账逻辑对象量与底层物理池水位的根本原因。

## 第 3 章 · 万卡 Checkpoint 并发写与前缀限流：`503 SlowDown` 机理、哈希散列与分段并发算术

训练规模扩至 **`4,096` 张 GPU** 时，首次全局 Checkpoint 常在 `3` 秒内触发大批 `HTTP 503 SlowDown` 拖死同步屏障。根源在于对象存储元数据索引同样受制于**字典序范围分片（Range Partitioning）的热点边界**（与 [DATA-11](./11-sharding-online-ddl.md)、[DATA-12](./12-newsql-distributed-sql.md) 同源）。

### 3.1 字典序索引分区与单前缀 `3,500 PUT/s` · `5,500 GET/s` 限流边界

为支撑前缀 `LIST`，AWS S3 Index 与 Ceph RGW Bucket Index 均按 `ObjectKey` 字节字典序切分元数据分区。AWS S3 规范明确**单前缀突发速率基线为 `3,500 PUT/s`（含 `COPY`/`POST`/`DELETE`）与 `5,500 GET/s`（含 `HEAD`）** [[7]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)。后台自动分区重切分需数分钟采样搬迁，而万卡 Checkpoint 是典型毫秒级同步脉冲——平时 `30` 分钟零写入，到第 `1,000` 步屏障同秒倾泻请求，瞬间打满单分区 Raft 通道并返回 `503 SlowDown`。

### 3.2 万卡大模型 Checkpoint 并发风暴：`2` 位十六进制前缀散列与异步分片聚合

如图 5 所示，根治限流须将「前缀哈希打散」与「节点内内存聚合并发传输」配对落地 [[20]](https://pytorch.org/docs/stable/distributed.checkpoint.html)：

![4096 卡齐写同一前缀撞穿 3500 PUT/s，哈希散列扩出百倍吞吐](assets/18-object-storage-ec-cache/fig-05.svg)

1. **首层注入 `2` 位十六进制盐值（`256` 桶散列）**：反模式将全部分片写入单一前缀 `ckpt/step_1000/rank_*`，`4,096` 张卡同秒并发直穿 **`3,500 PUT/s`**（`3500 PUT/s`）红线。对 `step_id + rank_id` 取哈希前 **`2` 位十六进制字符（`00..ff`）**前置为 `00..ff/ckpt/step_1000/*` 后，写入从第 `1` 秒即均匀铺开 **`256` 个分区**：聚合写入上限跃升至 $`256 \times 3,500 = \mathbf{896,000\text{ PUT/s}}`$，`4,096` 卡单文件模型下**每桶仅 `16 PUT/s`**。
2. **宿主机内存聚合大包 + `8–16 MiB` 分段异步落盘**：用 `torch.distributed.checkpoint` [[20]](https://pytorch.org/docs/stable/distributed.checkpoint.html) 先在每台 `8` 卡节点的 Pinned Host RAM 内 `< 1 s` 快照状态立即放行训练，后台线程将碎张量合并为数 `GB` 分片文件，再按 **`16 MiB` 分段上传**（恢复时按 **`8–16 MiB` Range 并行拉取**）。以 `4,096` 卡共 `8.0 TiB`（`512` 台节点每台 `17.18 GB`）计，单机后台 `1.5 GB/s`（`12 Gbps`）异步上传约 **`11.5 s`** 即可无感落盘，并须开启 SDK 自适应退避重试（`AWS_RETRY_MODE=adaptive`）。

### 3.3 消灭高频 `LIST` 反模式：单键 `_SUCCESS` 原子屏障

严禁 `4,096` 个 Worker 每秒调 `ListObjectsV2` 轮询目录（每秒数百万索引项扫描会打满元数据 CPU）。规范做法是由 `Rank 0` 在全部分片 `Complete` 后写入含 `256` 桶路径清单的单键标记 `ckpt/step_1000/_SUCCESS`，下游仅按指数退避 `HEAD/GET` 点查该单键再精确拉取分片。

## 第 4 章 · AI 训练缓存加速层：JuiceFS / Alluxio 数据布局、循环驱逐颠簸与 Mountpoint 取舍

多模态与大模型多轮（Multi-Epoch）训练需对数十 `TiB` 样本反复执行 POSIX 随机切片读。若全程跨网络回源对象存储，既承受 `15–50 ms` 首字节延迟又榨干核心网带宽；在 GPU 节点本地 NVMe 阵列上架设分布式块缓存层是标准工程解法。

### 4.1 POSIX 语义桥接与三级数据切片：`64 MiB` Chunk、Slice 与 `4 MiB` 对齐缓存块

**JuiceFS** [[15]](https://juicefs.com/docs/community/architecture/) 在对象存储之上叠加独立低延迟元数据引擎与本地 NVMe 块缓存，读路径如图 6 所示：

![JuiceFS 将文件切为 64 MiB Chunk 与 4 MiB Block，借本地 NVMe 扛住重读](assets/18-object-storage-ec-cache/fig-06.svg)

1. **三级切块（Chunk / Slice / Block）** [[15]](https://juicefs.com/docs/community/architecture/)：文件逻辑按 **`64 MiB` Chunk** 寻址，连续写入生成不可变 **Slice** 并按 **`4 MiB` Block** 对齐落入对象存储，兼顾底层大块吞吐与小切片读取零放大。
2. **微秒级寻址与本地 RAID0 直返**：开训前先跑 **`juicefs warmup -p 32`** 并发预热消除首轮冷读 [[16]](https://juicefs.com/docs/community/cache/)。训练时 `DataLoader` 调 `read()` 经 **FUSE** 或 SDK 转发，查 **Redis / TiKV 元数据集群**解析 Chunk 与 Slice（**`< 0.5 ms`**），命中本地 NVMe **RAID0** 缓存目录后以 **`3.5–12.0 GB/s`** 直返（稳态**命中率 `> 98%`**）；未命中才发起 **`4 MiB` 对齐** `Range GET` 回源并异步回填。
3. **元数据容量与 FUSE 容器 OOM 护栏**：单机 Redis 仅适于文件数 `< 1` 亿（约 `30–50 GiB` 内存），亿级以上须用 **TiKV**（见 [DATA-12](./12-newsql-distributed-sql.md)）。FUSE 挂载容器必须预留充足内存（**`>= 8–16 GiB`**），读场景加 `--read-only`（小文件写场景开 `--writeback`），严防高并发预读缓冲触发 cgroups OOM Kill（见 [`SRE-System`](https://zyaochen.github.io/sre-system/)）报 `Transport endpoint is not connected (ENOTCONN)`。

### 4.2 LRU 循环扫描颠簸（Cyclic Scan Thrashing）算术与分布式一致性哈希缓存池

线上典型悬崖：上周训练 **`8.0 TiB`** 数据集配单机 **`10.0 TiB`** NVMe 缓存池，命中率稳在 **`99%`**；本周数据集扩至 **`14.0 TiB`**，结果第 2 个 Epoch 起命中率直接**跌至 `0%`**！

根源在于 **LRU 循环扫描颠簸**：设全集 $`D`$、缓存容量 $`C`$。当 $`D \le C`$（工程留裕量要求 $`C \ge 1.2 D`$）时全集常驻不驱逐；一旦 $`D > C`$（$`14.0\text{ TiB} > 10.0\text{ TiB}`$）且每轮全量扫描，Warmup 先装入前 `10.0 TiB`（**`71%`**），Epoch 1 扫尾部 `4.0 TiB` 时顺次驱逐最早读过的头部块，Epoch 2 从头读 `0–4.0 TiB` 全 Miss 又顺次驱逐后续块——每块数据都在即将重读前一刻被淘汰，命中率沿 Warmup **`71%`** → Epoch 1 中 **`45%`** → Epoch 1 末 **`5%`** → Epoch 2 中 **`0%`** 归零，还白耗 NVMe 擦写寿命。

![14 TiB 训练集塞进 10 TiB 缓存池触发循环驱逐，次轮命中率跌至 0%](assets/18-object-storage-ec-cache/fig-07.svg)

如图 7 所示，工程破局路径有二：
1. **分布式一致性哈希共享缓存池（首选）**：启用 **Alluxio DORA** [[17]](https://dl.acm.org/doi/10.1145/2670979.2670985) [[18]](https://docs.alluxio.io/os/user/stable/en/Overview.html) 或 **JuiceFS `--cache-group`** [[16]](https://juicefs.com/docs/community/cache/)，将 `64` 台 GPU 节点的 `10.0 TiB` 本地盘聚合成 **`640 TiB` 共享缓存环**（远超 **`>= 1.2x` 数据集**即 `16.8 TiB` 底线），`4 MiB` 块按一致性哈希唯一定位并经机房东西向网络对等拉取，全局命中率重回 `99%`：

```bash
$ juicefs mount redis://10.0.10.12:6379/1 /mnt/jfs \
    --cache-dir /nvme0/jfs:/nvme1/jfs --cache-size 10485760 \
    --free-space-ratio 0.15 --cache-group ai-train-cluster-a \
    --prefetch 4 --buffer-size 2048 --read-only -d
$ juicefs warmup -p 32 /mnt/jfs/datasets/multimodal_14t/ && juicefs stats /mnt/jfs
```

2. **静态分片锁驻（Cache Pinning）**：无跨机缓存网时关闭动态替换，锁死前 **`70%` 静态分片**常驻本地盘、后 `30%` 流式直通，稳拿 **`71%`** 命中率（图 7 蓝线），或按节点固定绑定数据分片使单机工作集 `< 80%` 盘容量。

### 4.3 缓存客户端选型矩阵：JuiceFS、Alluxio DORA 与 Mountpoint for S3 边界对比

并非所有训练负载都需要重型分布式文件系统缓存。AWS 开源的 **Mountpoint for Amazon S3** [[19]](https://github.com/awslabs/mountpoint-s3) 代表了另一极简路线：用 Rust 直接将 S3 桶挂载为只读/顺序追加本地目录，不依赖外部元数据引擎，默认甚至不落盘缓存，靠大块异步预读直通内存交付超高单流带宽。三者线上选型边界对比如下：

| 维度 | JuiceFS（社区版 / 企业版） | Alluxio DORA 架构 | Mountpoint for S3 |
|---|---|---|---|
| 核心定位 | 完整 POSIX 分布式文件系统 + 本地/对等块缓存 [[15]](https://juicefs.com/docs/community/architecture/) | 去中心化一致性哈希缓存环 + 多数据源联邦加速 [[18]](https://docs.alluxio.io/os/user/stable/en/Overview.html) | 零外部状态极简高吞吐 S3 流式客户端 [[19]](https://github.com/awslabs/mountpoint-s3) |
| 元数据依赖 | 需独立部署 Redis / TiKV / PostgreSQL | 无中心 Master，一致性哈希 Worker 本地托管元数据 | 零外部元数据组件，直接实时映射 S3 API |
| POSIX 兼容度 | 完整 POSIX（随机写、原子 `rename`、文件锁、权限） | 面向读多写少湖仓与训练优化，弱化随机原地改写 | 严格受限：不支持随机修改已有文件与目录原子 `rename` |
| 最佳适用场景 | 多轮随机切片重读、代码库共享挂载、混合读写任务 | 百 `TiB` 级 Iceberg/Parquet/多模态大池跨机共享缓存 | 单轮顺序流式大文件预训练（WebDataset/Tar）与模型高速加载 |
| 关键运维护栏 | 严控小文件膨胀 Inode 内存；FUSE 容器预留 `8–16 GiB` | 哈希环节点扩缩容平滑迁移限速；Page Store 磁盘水位 | 只读单遍流场景免双份页缓存拷贝，防高频 `ls` 放大 |

一句话选型准则：**单遍顺序流读大包（如百 `TB` 预打包 `.tar` 流只读 1 个 Epoch）选 Mountpoint 直通免除双倍磁盘缓存开销 [[19]](https://github.com/awslabs/mountpoint-s3)（详见下一篇 [DATA-19](./19-lakehouse-training-data.md)）；多轮 Epoch 反复切片读取或需完整 POSIX 语义选 JuiceFS / Alluxio 共享缓存环**。

## 第 5 章 · 公开数据事故复盘：S3 US-EAST-1 索引雪崩、训练 FUSE OOM 与坏盘修复连环抖动

### 5.1 AWS S3 US-EAST-1 索引子系统误摘节点与 `4` 小时 `17` 分钟冷启动复盘（2017）

`2017` 年 `2` 月 `28` 日（`2017-03-02` 复盘发布），AWS S3 `US-EAST-1` 发生重大中断 [[21]](https://aws.amazon.com/message/41926/)，时间线如图 8 所示：

![AWS S3 US-EAST-1 索引子系统误摘超量节点，重启全量校验拖长恢复至 4 小时](assets/18-object-storage-ec-cache/fig-08.svg)

- **`09:37 PST`（命令参数输错）**：排查计费延迟时本意摘除少量慢节点，因参数手误摘掉大批 **Index 子系统**实例。
- **`09:40 PST`（跌破容量水线）**：残存索引实例被打穿，读写返回 `5xx`；官方状态大盘因图标静态托管在本区 S3 上而无法刷新（自依赖反模式，见 [`SRE-RunBook`](https://zyaochen.github.io/sre-runbook/)）。
- **`11:15 PST`（冷重启撞上校验墙）**：Index 子系统全量冷重启，但对象规模较上次重启暴涨，启动强制元数据完整性校验耗时漫长。
- **`13:18 PST`–`13:54 PST`（分级恢复，历时 `4h 17m`）**：关闭部分后台重平衡腾出算力后，`13:18 PST` `GET`/`LIST`/`DELETE` 先恢复，`13:54 PST` `PUT` 全面恢复（共 `4` 小时 `17` 分钟）。事后 AWS 硬锁单次摘机上限、推进 Cell 微单元隔离并剥离状态页自依赖 [[1]](https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html) [[21]](https://aws.amazon.com/message/41926/)。

### 5.2 千卡多模态训练小文件撑爆元数据内存与 FUSE 守护进程 OOM 断挂

某 `1,024` 卡多模态集群将 `2.4` 亿散装小图直存 JuiceFS（单机 `64 GiB` Redis），FUSE Pod 设 `4 GiB` 内存 Limit。开训后 `2.4` 亿 Inode 吃满 Redis 报 OOM、元数据 `p99` 破 `80 ms`；迁至 `6` 节点 TiKV 后，`64` 路 Worker 并发读又撑爆 FUSE 预读缓冲触发 cgroups OOM Kill，抛出 `Errno 107 (ENOTCONN)`。最终将小文件归档为 `512 MiB` WebDataset / Lance 大包（见 [DATA-19](./19-lakehouse-training-data.md)）并将 FUSE 内存提至 `16 GiB` 根治。

### 5.3 Ceph RGW 对象池机架断电叠加全速 Backfill 挤垮在线训练吞吐

某 `40 PB` Ceph `RS(8+4)` 集群误配 `osd_max_backfills = 8` 与 `mon_osd_down_out_interval = 180 s`。单机架 PDU 断电 `6` 分钟，第 `3` 分钟整架 `288` 块 `16 TB` 盘被标 `out`，全网拉起 `8` 倍纠删跨架重建冲破 `400 Gbps`（单架远超 `25 Gbps` 红线），训练读带宽跌 `85%`。紧急置 `norebalance` + `nobackfill` 止血，供电恢复后 `4` 分钟增量日志追平，随后固化 `osd_max_backfills = 1` 与 `mClock` `high_client_ops`。

## 第 6 章 · Runbook：对象存储 `503` 限流、纠删重建拥塞与训练缓存颠簸 12 步应急清单

收到 **`503` 超时**、**训练 I/O 跌零**或**跨架带宽打满**告警时，严禁盲删缓存或强踢存活节点。按下图四路定界树与 12 步清单收敛：

![对象存储与缓存异常按前缀限流、重建拥塞、元数据热点、缓存颠簸四路收敛](assets/18-object-storage-ec-cache/fig-09.svg)

- [ ] **1. 60 秒定界故障层**：查网关状态码（`503 SlowDown` / `500`）与本地挂载日志（`Errno 107`）。**阈值**：`503 > 0.1%` 转 2–4 步；网关慢无 `503` 转 5–6 步；挂载慢或断连转 7–11 步。**动作**：先定界，禁盲目重启活跃 FUSE 进程。
- [ ] **2. 排查单前缀速率超限**：聚合访问日志 Top 10 前缀 QPS。**阈值**：单前缀写 `< 3,500 PUT/s`（`3500 PUT/s`）、读 `< 5,500 GET/s`。**动作**：开启 `AWS_RETRY_MODE=adaptive`，键首层加 **`2` 位十六进制盐值（`00..ff`）** 打散 `256` 分区。
- [ ] **3. 斩断高频 `LIST` 扫目录**：查 `ListObjectsV2` QPS。**阈值**：训练期 `< 50 req/s`。**动作**：改由 `Rank 0` 写单键 **`_SUCCESS`** 清单文件，Worker 单键 `HEAD/GET` 点查。
- [ ] **4. 聚合小张量与校正分段尺寸**：审计 Checkpoint 单对象与分片大小。**阈值**：单文件 `>= 1 GiB`，Multipart 单片 **`8–16 MiB`**。**动作**：启用 `torch.distributed.checkpoint` 宿主机内存聚合并异步上传。
- [ ] **5. 压降纠删码跨架重建带宽**：跑 `ceph -s` 核查 `recovery io` 与 ToR 上联。**阈值**：单机架修复流 **`< 25 Gbps`**（修复窗 **`12–24h`**）。**动作**：设 `osd_mclock_profile high_client_ops`、`osd_max_backfills 1`；维护前先置 `noout`。
- [ ] **6. 巡检静默位衰减与孤儿分片**：查 `scrub errors` 并跑 `aws s3api list-multipart-uploads` 对账物理与逻辑容量。**阈值**：CRC 报错为 `0`，超 `3` 天未完成分段为 `0`。**动作**：隔离坏盘触发 Scrub 修复；配 `AbortIncompleteMultipartUpload: 3d` 与端到端 `CRC32C`。
- [ ] **7. 治理小文件与元数据引擎卡顿**：查 `juicefs status` 及 Redis/TiKV 延迟。**阈值**：元数据事务 **`p99 <= 10 ms`**（常态 `< 0.5 ms`），单 Redis 文件数 `< 8,000 万`。**动作**：千万小文件打包为 **WebDataset / Lance**，超规模平滑拆迁多分区 **TiKV**。
- [ ] **8. 根治本地缓存 LRU 循环驱逐**：跑 `juicefs stats` 核对数据集 $`D`$ 与缓存池 $`C`$。**阈值**：Epoch 2+ 命中率 **`> 95%`**，共享池容量 **`>= 1.2x` 数据集**。**动作**：次轮命中率跌近 **`0%`** 时立即组分布式缓存池（`--cache-group` / Alluxio DORA）或开静态分片锁驻。
- [ ] **9. 强制开训前并发预热**：查 Init 阶段预热完成度。**阈值**：开训前预热率 `> 95%`。**动作**：执行 `juicefs warmup -p 32 <dir>` 消除千卡首轮冷回源冲击。
- [ ] **10. 守护 FUSE 容器内存防 OOM 断挂**：查容器 RSS 与 `dmesg | grep -i oom`。**阈值**：FUSE 容器内存上限 **`>= 8–16 GiB`**，使用率 `< 70%`。**动作**：调高内存 Limit、收敛 `--prefetch` 并发，只读训练强制加 `--read-only`。
- [ ] **11. 单遍顺序流切换直通客户端**：识别只读 `1` 轮的百 `TB` 顺序流任务。**阈值**：单遍流本地 NVMe 擦写接近 `0`。**动作**：改挂载 **Mountpoint for S3** 免除双份页缓存与无效落盘。
- [ ] **12. 锁死控制面摘机比例与解除自依赖**：审计摘机脚本与状态页底座。**阈值**：单批摘除索引/OSD 节点 **`< 5%`**，监控对本区 S3 依赖为 **`0`**。**动作**：硬编码法定人数熔断锁，Runbook 与状态页异地独立托管。

## 延伸阅读

- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：深入对照磁盘扇区误码率（BER）、端到端校验和与对象存储版本化防误删体系。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：理解 ShardStore 与 JuiceFS TiKV 元数据底座的线性一致读及字典序前缀打散算术。
- 📎 [DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md)：查看日志与 OLAP 引擎如何借对象存储构建零拷贝冷热分层存储。
- 📎 [DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md) 与 [DATA-20｜AI 数据底座｜向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池](./20-vector-db-kv-store.md)：在对象存储与缓存底座之上，进一步拆解训练语料列式表格式以及大模型推理阶段的分布式 KV 池。

## 参考文献

[1] Andy Warfield. Building and Operating a Pretty Big Storage System Called S3 (USENIX FAST Keynote / All Things Distributed, 2023) [https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html](https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html)

[2] James Bornholt, Rajeev Joshi, Vytautas Astrauskas et al. Using Lightweight Formal Methods to Validate a Key-Value Storage Node in Amazon S3 — ShardStore (ACM SOSP, 2021) [https://dl.acm.org/doi/10.1145/3477132.3483540](https://dl.acm.org/doi/10.1145/3477132.3483540)

[3] Irving S. Reed & Gustave Solomon. Polynomial Codes Over Certain Finite Fields (Journal of the Society for Industrial and Applied Mathematics, 1960) [https://epubs.siam.org/doi/10.1137/0108018](https://epubs.siam.org/doi/10.1137/0108018)

[4] Cheng Huang, Huseyin Simitci, Yikang Xu et al. Erasure Coding in Windows Azure Storage — Local Reconstruction Codes (USENIX ATC, 2012) [https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)

[5] Maheswaran Sathiamoorthy, Megasthenis Asteris, Alexandros G. Dimakis et al. XORing Elephants: Novel Erasure Codes for Big Data (PVLDB, Vol. 6, No. 5, 2013) [https://www.vldb.org/pvldb/vol6/p325-sathiamoorthy.pdf](https://www.vldb.org/pvldb/vol6/p325-sathiamoorthy.pdf)

[6] Amazon Web Services. Amazon S3 Strong Read-After-Write Consistency Architecture & Documentation (AWS Documentation, 2024) [https://aws.amazon.com/s3/consistency/](https://aws.amazon.com/s3/consistency/)

[7] Amazon Web Services. Best Practices Design Patterns: Optimizing Amazon S3 Performance — Request Rates (3,500 PUT/s & 5,500 GET/s) and Prefixes (AWS Documentation, 2024) [https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)

[8] Amazon Web Services. Uploading and Copying Objects Using Multipart Upload in Amazon S3 (AWS Documentation, 2024) [https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html)

[9] Amazon Web Services. Checking Object Integrity in Amazon S3 — CRC32C & Trailing Checksums (AWS Documentation, 2024) [https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html)

[10] Sage A. Weil, Scott A. Brandt, Ethan L. Miller et al. Ceph: A Scalable, High-Performance Distributed File System (USENIX OSDI, 2006) [https://www.usenix.org/legacy/events/osdi06/tech/weil.html](https://www.usenix.org/legacy/events/osdi06/tech/weil.html)

[11] Ceph Documentation. Erasure Code Profiles, ISA-L Plugins & OSD Recovery (`osd_max_backfills` / `mClock`) Reference (Ceph Docs, 2024) [https://docs.ceph.com/en/latest/rados/operations/erasure-code/](https://docs.ceph.com/en/latest/rados/operations/erasure-code/)

[12] MinIO Documentation. MinIO Erasure Coding, Bitrot Protection (HighwayHash) & Reed-Solomon Layout (MinIO Docs, 2024) [https://min.io/docs/minio/linux/operations/concepts/erasure-coding.html](https://min.io/docs/minio/linux/operations/concepts/erasure-coding.html)

[13] Intel Corporation. Intel Intelligent Storage Acceleration Library (ISA-L) — AVX2/AVX-512 Galois Field Erasure Coding (Intel GitHub, 2024) [https://github.com/intel/isa-l](https://github.com/intel/isa-l)

[14] Subramanian Muralidhar, Wyatt Lloyd, Sabyasachi Roy et al. f4: Facebook's Warm BLOB Storage System (USENIX OSDI, 2014) [https://www.usenix.org/conference/osdi14/technical-sessions/presentation/muralidhar](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/muralidhar)

[15] JuiceData. JuiceFS Architecture — Chunk (64 MiB), Slice, Block (4 MiB) & Metadata Engine Design (JuiceFS Official Docs, 2024) [https://juicefs.com/docs/community/architecture/](https://juicefs.com/docs/community/architecture/)

[16] JuiceData. JuiceFS Cache Architecture, `juicefs warmup` & Distributed Cache Sharing (JuiceFS Official Docs, 2024) [https://juicefs.com/docs/community/cache/](https://juicefs.com/docs/community/cache/)

[17] Haoyuan Li, Ali Ghodsi, Matei Zaharia et al. Tachyon / Alluxio: Reliable, Memory Speed Storage for Cluster Computing Frameworks (ACM SoCC, 2014) [https://dl.acm.org/doi/10.1145/2670979.2670985](https://dl.acm.org/doi/10.1145/2670979.2670985)

[18] Alluxio Documentation. Alluxio DORA Architecture — Consistent Hashing Ring & NVMe Paged Block Store for AI Training (Alluxio Docs, 2024) [https://docs.alluxio.io/os/user/stable/en/Overview.html](https://docs.alluxio.io/os/user/stable/en/Overview.html)

[19] Amazon Web Services. Mountpoint for Amazon S3 — High-Throughput Open-Source File Client for S3 (AWS GitHub, 2024) [https://github.com/awslabs/mountpoint-s3](https://github.com/awslabs/mountpoint-s3)

[20] PyTorch Team. PyTorch Distributed Checkpoint (`torch.distributed.checkpoint`) — Asynchronous Multi-Rank Sharded Saving (PyTorch Docs, 2024) [https://pytorch.org/docs/stable/distributed.checkpoint.html](https://pytorch.org/docs/stable/distributed.checkpoint.html)

[21] Amazon Web Services. Summary of the Amazon S3 Service Disruption in the Northern Virginia (US-EAST-1) Region (AWS Post-Event Summary, 2017) [https://aws.amazon.com/message/41926/](https://aws.amazon.com/message/41926/)

[22] Backblaze Engineering. Hard Drive Annualized Failure Rates (AFR) & Enterprise Storage Reliability Stats (Backblaze Drive Stats, 2024) [https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data)

---

上一篇：[DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md) · [目录](./README.md) · 下一篇：[DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md)