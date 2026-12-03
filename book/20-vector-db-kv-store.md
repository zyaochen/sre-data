# DATA-20｜AI 数据底座｜向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池

> **一句话**：在线 AI 推理热路径由近似最近邻（ANN）向量索引与跨机分布式 KV 缓存池共同承载——`1` 亿条 `1536` 维 FP32 HNSW 常驻内存峰值高达 `642.5 GiB`，`0.2%` 稀有标量过滤会把后置过滤推入 `81.8%` 空集率并把前置掩码切成平均 `0.064` 个有效邻居的断连孤岛，而在 `25 Gbps` 拥塞 TCP 下拉取 `3.66 GiB` 前缀 KV 耗时 `1,850 ms` 反慢于 `1,150 ms` 的 GPU 全量重算；唯有卡死量化/盘驻内存界、子图连通护栏、链式前缀哈希租约与 RDMA 带宽熔断线，才能守住召回率与首字延迟（TTFT）。
>
> 🎯 **这篇文档解决什么问题**：RAG 与长上下文推理最频发的四类数据面事故是——按裸向量体积拍脑袋给 HNSW 定容，因邻接表与分配器碎片冲破 `512 GiB` 红线连环 OOM，或开慢盘 `mmap` 把点查拖成秒级抖动；套上 `tenant_id` 低选择率谓词后 `Recall@10` 跌至个位数甚至返回空集；流式 `Growing` 段与墓碑堆积抢核，或 `pgvector` 因 `maintenance_work_mem` 过小落盘锁死主库 IOPS；跨机 KV 缓存池漏算父块哈希引发串台乱码，或在网络拥塞期拉取慢于重算导致 TTFT 倒挂。本篇从内存与闪存扇区布局出发给出可复算护栏。
>
> 使用方式：第 1 章拆解 HNSW 内存算术、SQ8/PQ 量化与 DiskANN `4 KiB` 扇区共置；第 2 章推导稀有过滤双杀模型、`Growing` 段合并与 `pgvector` 构建护栏；第 3 章剖析跨机 KV 池链式哈希、`Pin` 租约、树形驱逐与 RDMA 盈亏平衡；第 4 章汇总选择率切换线、四类注意力架构（MHA/GQA/MLA）池容量表与六项黄金 SLI；第 5 章复盘四起公开故障。应急请直翻第 6 章执行 12 步清单。公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **HNSW 常驻内存远超裸向量体积，亿级高维场景须靠 SQ8 量化或 DiskANN 盘驻图守住单机红线**。经 `tools/arith.py hnsw_mem` 复算，`1` 亿条（`N=100,000,000`）`1536` 维 FP32 向量在 `M=16` 下理论裸下界达 **`584.13 GiB`**（向量 `572.20 GiB` + 图 `11.92 GiB`）[[1]](https://arxiv.org/abs/1603.09320)，计入高层指针与分配器碎片后常驻峰值达 **`642.5 GiB`**，击穿 **`512 GiB`** 节点；切换 **`SQ8` 标量量化**配合重排可压至 **`154.97 GiB`**（降 `73.5%`，`Recall@10` `0.98+`）[[10]](https://qdrant.tech/documentation/guides/quantization/)，采用 **`DiskANN`** 共置本地 NVMe `4 KiB` 扇区更可压至 **`9.6 GiB`**（压降逾 `90%`）[[2]](https://papers.nips.cc/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html)。
- **谓词选择率跌破 `1%` 时，朴素后置截断与前置位图掩码双双失效**。在 `s = 0.2%`、`M = 16`、`k' = 100` 下，后置过滤有 **`81.8%`** 概率返回空集（`Recall@10` 仅 **`8%`**），朴素前置掩码将第 `0` 层有效邻居砍至 **`0.064` 个**（`< 1`）切成孤岛。生产须按选择率路由至 **`Partition Key` 子图** [[8]](https://milvus.io/docs/multi_tenancy.md) [[9]](https://qdrant.tech/documentation/concepts/filtering/)、**`ACORN` 双跳展开**（全区间守住 **`94%+`**）[[11]](https://arxiv.org/abs/2403.04871) 或 `pgvector 0.8.0+` 迭代扫描 [[13]](https://www.postgresql.org/about/news/pgvector-080-released-2952/)。
- **图索引不支持零代价原地删改，流式段积压与建图内存不足是长尾毛刺主因**。Milvus / Qdrant 采用 `Growing → Sealed → Indexed` 不可变分段 [[6]](https://dl.acm.org/doi/10.1145/3448016.3457550) [[7]](https://milvus.io/docs/architecture_overview.md)，`IndexNode` 饱和或墓碑超 `20%` 会迫使在线查询暴力扫段；`pgvector` 建图超出 `maintenance_work_mem`（默认 `64 MiB`）会落盘随机读写使耗时劣化数十倍 [[12]](https://github.com/pgvector/pgvector) [[24]](https://supabase.com/docs/guides/ai/vector-indexes/hnsw-indexes)。
- **跨机 KV 池须遵守“链式前缀块哈希 + `Pin` 租约 + 树形驱逐”三项契约**。按 **`256 tokens`** 分块时，寻址键须递归纳入模型规格与**父块哈希**防错位 [[17]](https://arxiv.org/abs/2407.00079) [[21]](https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html)，单边 RDMA 读持 `Pin` 租约防脏读，并自叶向根淘汰防孤儿废块 [[18]](https://arxiv.org/abs/2312.07104)。同样 **`512 GiB`** 池在 MHA 70B 仅存 **`819` 块**，在 GQA `128 KiB/token` 档存 **`16,384` 块** [[19]](https://arxiv.org/abs/2305.13245)，在 DeepSeek MLA 下跃升至 **`30,547` 块** [[20]](https://arxiv.org/abs/2412.19437)。
- **跨机拉取 KV 须围绕“重算盈亏平衡线”做带宽水位熔断**。`32K` Prompt 命中前 `30K`（**`3.66 GiB` / `3.93 GB`**）时，**`200 Gbps` RDMA** 以 `180 ms` 拉取 + `70 ms` 增量算将 TTFT 从 **`1,150 ms`** 压至 **`250 ms`**（**省 `78%`**）[[16]](https://www.usenix.org/conference/osdi24/presentation/zhong-yinmin) [[17]](https://arxiv.org/abs/2407.00079)；而拥塞 **`25 Gbps` TCP** 拉取达 **`1,850 ms`**（总 **`1,920 ms`**），须在逼近本地重算耗时前熔断回退。

本文横跨全书四个数据维度：**吞吐与放大**（HNSW 空间放大、DiskANN 跳读、段合并与 KV 传输带宽，见 [DATA-01](./01-btree-lsm-wal.md)、[DATA-03](./03-compaction-gc-stall.md)）、**分片与恢复**（租户子图拆分、前缀亲和路由与快照冷启动，见 [DATA-11](./11-sharding-online-ddl.md)、[DATA-18](./18-object-storage-ec-cache.md)）、**持久与事务**（流式 WAL、墓碑位图可见性与链式哈希校验，见 [DATA-02](./02-mvcc-locks-isolation.md)、[DATA-05](./05-corruption-backup-pitr.md)）及**复制与共识**（`Pin` 租约安全界与元数据一致，见 [DATA-07](./07-clock-lease-fencing.md)、[DATA-14](./14-redis-cache-anomalies.md)）。GPU 注意力算子、单机 PagedAttention、RoCEv2 无损网络与 NVMe 块层详见 [`从 0 开始 vLLM`](https://zyaochen.github.io/zero-to-vllm/)、[`从 0 开始 SGLang`](https://zyaochen.github.io/zero-to-sglang/)、[`从 0 开始 GPU 优化`](https://zyaochen.github.io/zero-to-gpu/)、[`SRE-Network`](https://zyaochen.github.io/sre-network/) 与 [`SRE-System`](https://zyaochen.github.io/sre-system/)。

![向量检索与推理 KV 池共享内存、闪存与 RDMA 底座](assets/20-vector-db-kv-store/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 向量索引物理布局与内存 | 为何 `1` 亿向量 HNSW 在 `512 GiB` 节点必 OOM？DiskANN 怎样省 `90%+` 内存？ | HNSW 邻接表、`arith.py hnsw_mem`、SQ8/PQ、Vamana `4 KiB` 共置 | `arith.py hnsw_mem`、`SQ8` 重排、NVMe `O_DIRECT` |
| 第 2 章 · 标量过滤退化与流式合并 | 为何加租户过滤后召回跌至 `8%`？导数据时点查 p99 为何飙升百倍？ | 前后置过滤概率与度数模型、`Growing` 段合并、`pgvector` 构建内存 | `Partition Key`、ACORN、`maintenance_work_mem` |
| 第 3 章 · 跨机分布式 KV 存储池 | 长上下文 Prefill 怎样跨机零拷贝复用？何时拉取反慢于重算？ | `256-token` 链式哈希、`Pin` 租约、树形淘汰、RDMA 盈亏方程 | 前缀亲和路由、RDMA `rkey`、带宽水位熔断 |
| 第 4 章 · 选型护栏、定容与 SLI | 不同选择率与模型架构（MHA/GQA/MLA）怎么定容？盯哪六项指标？ | 选择率三档路由、四类注意力 KV 容量表、六项黄金 SLI | 选择率探针、池块数核算、Prometheus 分位数 |
| 第 5–6 章 · 公开案例与 Runbook | 遭遇 OOM、召回归零或 TTFT 倒挂时，前 `5` 分钟怎么止血？ | 四起公开故障复盘、四路定界树与 12 步应急清单 | `pg_stat_progress_create_index`、回退护栏 |

## 第 1 章 · 向量索引物理布局与内存算术：HNSW 多层导航图、量化压缩与 DiskANN 盘驻跳读

向量检索集群上线最典型的崩溃现场，是按“条数 × 维度 × `4 B`”拍脑袋给定容器内存，结果加载至 `85%` 即触发宿主 `OOM Killer`；若强开慢盘 `mmap` 保活，点查 p99 又从 `1.5 ms` 暴涨至数百毫秒。看清 ANN 图索引的物理排布是容量规划的前提。

### 1.1 HNSW 多层可导航小世界图的物理内存结构：0 层双倍度数与随机跨页跳转

HNSW [[1]](https://arxiv.org/abs/1603.09320) 将跳表分层跨步机制引入可导航小世界图：新节点按指数分布 $`l = \lfloor -\ln(\text{uniform}(0,1)) \cdot m_L \rfloor`$（$`m_L = 1 / \ln(M)`$）随机抽样最高层，高层稀疏边做远距粗导航，第 `0` 层含全量 $`N`$ 个顶点做精细贪心搜索。进程常驻内存由四部分拼成 [[1]](https://arxiv.org/abs/1603.09320) [[12]](https://github.com/pgvector/pgvector)：

1. **平坦原向量区（Raw Vector Arena）**：连续存储 $`N \times d`$ 元素（FP32 占 $`4d`$ B，FP16 占 $`2d`$ B），供 AVX-512 / NEON SIMD 扫描算距离。
2. **第 `0` 层固定槽位邻接表**：为抗高维枢纽点（Hubness）偏斜，第 `0` 层最大出度固定为 **`2M`**（高层为 **`M`**）[[1]](https://arxiv.org/abs/1603.09320)。`hnswlib` / Faiss / Knowhere 按上限预分配 `4 B` `uint32` 内部 ID 槽位，仅第 `0` 层边即耗 $`2M \times 4 = 8M`$ B/节点。
3. **高层跳表指针与节点头**：层 $`l \ge 1`$ 额外摊销约 $`\frac{4M}{M - 1}`$ B/节点（`M=16` 约 `4.27 B`），外加邻居计数、`8 B` 外部主键映射与墓碑位图（Bitset）。
4. **分配器碎片与构建工作集**：动态插入下 `jemalloc`/`glibc` 页碎片与预留段带来 **`8%–12%`** RSS 膨胀，建图线程还须维护宽度 `ef_construction`（`128–400`）的候选堆与访问位图。

这决定了**裸 HNSW 严禁靠慢盘 `mmap` 兜底内存缺口**：一次 `ef_search = 64` 的点查需算 **`300–800` 次**距离，语义近邻在数百 GiB 地址空间内物理跨页随机分布；一旦热页换出，仅 `15%` 跳转触发主缺页（`50–120` 次随机 I/O），在 `100 μs` 本地 NVMe 上就增加 `5–12 ms`，在受 IOPS 限制的云盘上直接酿成 **`40–240 ms`** 尾延迟雪崩。

### 1.2 HNSW 容量算术与 OOM 边界：从 `arith.py` 裸下界到进程 RSS 膨胀

设向量数为 $`N`$、维度为 $`d`$、半度参数为 $`M`$、单维字节数为 $`b_{\text{elem}}`$（FP32 为 `4`，SQ8 为 `1`）。原向量体积 $`M_{\text{vec}}`$、第 `0` 层图体积 $`M_{\text{graph}}`$、HNSW 裸下界 $`M_{\text{HNSW}}`$ 与 `SQ8` 下界 $`M_{\text{SQ8}}`$（单位 `GiB`）对应 `tools/arith.py hnsw_mem`：

$$M_{\text{vec}} = \frac{N \times d \times b_{\text{elem}}}{1024^3}, \qquad M_{\text{graph}} = \frac{N \times 2M \times 4}{1024^3}$$

$$M_{\text{HNSW}} = M_{\text{vec}} + M_{\text{graph}}, \qquad M_{\text{SQ8}} = \frac{N \times (d \times 1 + 2M \times 4)}{1024^3}$$

线上定容须乘以碎片与元数据膨胀系数 $`\gamma_{\text{rss}} \approx 1.10`$，并留足 `15%–20%` 系统与并发水位。用 `tools/arith.py hnsw_mem` 复算 `1` 亿条（`N=100,000,000`）`768` 维与 `1536` 维在 `M=16` 下的开销：

```bash
$ python3 tools/arith.py hnsw_mem 100000000 768 16 4 512 32
vectors 286.10 GiB + graph 11.92 GiB = 298.02 GiB (SQ8 83.45 GiB), KV pool 16,384 entries
$ python3 tools/arith.py hnsw_mem 100000000 1536 16 4 512 32
vectors 572.20 GiB + graph 11.92 GiB = 584.13 GiB (SQ8 154.97 GiB), KV pool 16,384 entries
```

![1 亿条 1536 维向量下，量化与盘驻索引压降 90% 内存](assets/20-vector-db-kv-store/fig-02.svg)

对照 **`512 GiB`** 单机物理内存红线审视上图五档方案（`N=100,000,000`，`d=1536`，`M=16`）：

1. **HNSW FP32 裸下界与常驻峰值（`584.13 GiB` → `642.5 GiB`）**：裸向量 **`572.20 GiB`** 加邻接图 **`11.92 GiB`** 合 **`584.13 GiB`**，乘 `1.10x` 碎片开销后常驻峰值达 **`642.5 GiB`**，直接击穿 `512 GiB` 节点触发 OOM。
2. **HNSW SQ8 标量量化（`154.97 GiB`）**：将 `float32` 线性量化为 `1 B` `uint8` [[10]](https://qdrant.tech/documentation/guides/quantization/)，向量缩至 `143.05 GiB`，加图合 **`154.97 GiB`**，内存**立降 `73.5%`**，单台 `512 GiB` 节点可承载双副本并利用系统页缓存（Pagecache）留存原向量做最终重排。
3. **IVF-PQ 乘积量化（`11.92 GiB`）**：粗聚类分桶配合 `m=64` 子空间乘积量化（`64 B` PQ 码 + 倒排桶 ID/残差元数据合 `128 B`/条）[[3]](https://arxiv.org/abs/1702.08734) [[4]](https://lear.inrialpes.fr/pubs/2011/JDS11/jegou_searching_with_quantization.pdf)，压至 **`11.92 GiB`**，但无原向量重排时有损 `Recall@10` 约 **`0.86`**。
4. **DiskANN 盘驻图（`9.6 GiB`）**：内存仅驻留 `PQ64` 导航码（`5.96 GiB`）与入口热节点缓存（`3.64 GiB`），合 **`9.6 GiB`**，原向量与边表全驻本地 NVMe，内存较 FP32 压降逾 **`90%`**（`98.4%`）[[2]](https://papers.nips.cc/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html)。

### 1.3 量化重排与 DiskANN/SPANN 盘驻架构：4 KiB 同页共置与 Beam Search 并发跳读

兼顾低内存与 `Recall@10 >= 0.95` 有两条主流路径。其一是 **`SQ8` 过采样重排** [[10]](https://qdrant.tech/documentation/guides/quantization/)：先在纯内存 `SQ8` 图上按 `2x–4x` 过采样取出前 `30` 个候选点，再按偏移读原向量精确重算 Top-10，图遍历零缺页、末尾仅 `<= 30` 次读页，守住 **`0.98+`** 召回与 **`0.8–3.0 ms`** 点查 p99。

迈入十亿级（`N >= 10^9`）时，**DiskANN** [[2]](https://papers.nips.cc/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html) 专为 NVMe 重构了磁盘布局：
1. **单层 Vamana 图与长程边（$`\alpha = 1.2`$）**：松弛剪枝保留跨簇长程边，从固定入口点（Medoid）仅需 **`4–6` 轮**即可收敛。
2. **`4 KiB` 扇区同页共置**：将**单条全精度原向量 + `R` 个 `uint32` 邻居列表**打包进同一 **`4 KiB`**（超长维用 `8 KiB`）NVMe 扇区，一次 `O_DIRECT` 随机读同时拿回精排向量与下一跳出边。
3. **内存 PQ 导航 + Beam Search 并发跳读**：用内存 `PQ64` 码挑出最优 $`W`$（`4` 或 `8`）个未访节点，经 `io_uring` 并发下发 $`W`$ 个 `4 KiB` 异步读；整次查询仅 **`24–32` 次**跳读，在本地 NVMe 上实现 **`3.0–10.0 ms`** p99 与 **`0.95+`** 召回 [[2]](https://papers.nips.cc/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html)（同类盘驻方案 **SPANN** [[14]](https://arxiv.org/abs/2111.08566) 则用内存质心导航配合磁盘大块倒排簇顺序聚合读）。

![三类 ANN 索引在内存成本、NVMe 依赖与召回间的取舍](assets/20-vector-db-kv-store/fig-03.svg)

对照百毫秒级服务预算：**`IVF-PQ`** 占原向量 **`2%–5%`** 内存、p99 **`2–8 ms`**，受限于 **`0.82–0.90`** 有损召回，仅作低成本粗筛 [[3]](https://arxiv.org/abs/1702.08734)；**`HNSW（含 SQ8）`** 占 **`FP32 > 1.05x / SQ8 0.27x`**，以 **`0.98+`** 召回与 **`0.8–3.0 ms`** p99 成为千万至亿级在线首选，前提是锁死内存防缺页 [[10]](https://qdrant.tech/documentation/guides/quantization/)；**`DiskANN Vamana`** 占 **`2%–4%`** 内存、Recall@10 **`0.95+`**、p99 **`3.0–10.0 ms`**，但单查 **`24–32` 次**跳读（`2,000 QPS` 需约 `5` 万–`6.4` 万随机读 IOPS）强依赖本地直连 NVMe（块层细节见 [`SRE-System`](https://zyaochen.github.io/sre-system/)）。

## 第 2 章 · 混合标量过滤断连与流式段合并：前后置双杀、Growing 段积压与 pgvector 构建护栏

线上 RAG 查询几乎全带租户、权限或时间窗标量谓词。当业务扩至数千长尾租户时，全局指标看似正常，小租户检索却大面积返回空集或无关噪声。

### 2.1 稀有谓词下的前后置过滤双杀算术：81.8% 空集率与 0.064 度孤岛

设全库 $`N = 10^8`$ 条向量求 `Top-10`，中小租户谓词选择率跌至 **`s = 0.2%`**（$`s = 0.002`$），传统**后置过滤**与**朴素前置掩码**同时崩盘 [[9]](https://qdrant.tech/documentation/concepts/filtering/) [[11]](https://arxiv.org/abs/2403.04871)：

1. **后置过滤（先取全局 `Top-100` 再丢弃）**：设候选池 $`k' = 100`$，存活条数服从二项分布，期望命中与返回**空集**的概率为：

$$\mathbb{E}[X] = k' \cdot s = 100 \times 0.002 = 0.2\text{ 条}, \qquad P(X = 0) = (1 - s)^{k'} = 0.998^{100} \approx 0.8186 \text{（81.8\%）}$$

逾八成请求直接空集，`Recall@10` 跌至 **`8%`**；若强扩 $`k' = 5,000`$ 则单查退化为数十毫秒算力黑洞。

2. **朴素前置掩码（位图拦截非命中边）**：在 `M = 16`（第 `0` 层最大度数 $`2M = 32`$）图上只允许踏入位图为 `1` 的顶点时，存活节点的平均有效邻居数为：

$$d_{\text{eff}} = 2M \cdot s = 32 \times 0.002 = 0.064\text{ 个}$$

因有效度数 **`< 1`** 跌破随机图逾渗连通阈值，小世界图碎裂为死胡同孤岛，搜索刚下第 `0` 层即断边停机或退化全扫。

![稀有标量过滤切断 HNSW 边连通性，引发前后置双杀](assets/20-vector-db-kv-store/fig-04.svg)

生产引擎用三类机制重建连通导航：**租户子图**（Qdrant `is_tenant` 载荷局部边 [[9]](https://qdrant.tech/documentation/concepts/filtering/) 与 Milvus `partition_key_field` 物理聚簇 [[8]](https://milvus.io/docs/multi_tenancy.md)，使同租户子图局部度数保持 `16–32`）、**ACORN 双跳展开**（SIGMOD 2024 [[11]](https://arxiv.org/abs/2403.04871)，借道非命中跳板展开二跳邻域将有效度抬回 $`O(M^2 s)`$，在 `s = 0.2%` 稳守 **`95%`** 召回）以及 **`pgvector 0.8.0+` 迭代扫描**（`SET hnsw.iterative_scan = 'relaxed_order'` [[13]](https://www.postgresql.org/about/news/pgvector-080-released-2952/)，结果不足 `K` 时沿图自动外扩直至 `max_scan_tuples`）。

### 2.2 流式写入、墓碑膨胀与索引构建停顿：Growing 段积压与 pgvector 落盘抖动

图顶点原地摘除会切断入边破坏可达性（FreshDiskANN 需后台 `DeleteConsolidate` 缝合断边 [[5]](https://arxiv.org/abs/2105.09613)），故 Milvus 与 Qdrant 采用类 LSM 的**不可变分段 + 删除位图**架构 [[6]](https://dl.acm.org/doi/10.1145/3448016.3457550) [[7]](https://milvus.io/docs/architecture_overview.md)（类比 [DATA-03](./03-compaction-gc-stall.md)、[DATA-17](./17-olap-search-engines.md)）：实时写入经 WAL 落入内存 `Growing Segment`，封口转为只读 `Sealed` 后交 `IndexNode` 异步建图落存对象存储（见 [DATA-18](./18-object-storage-ec-cache.md)），删改仅置位内存 Delete Bitset 墓碑。一旦导入洪峰压垮 `IndexNode` 或建图线程与 `QueryNode` 混部抢占 AVX-512 核，数十 GiB 未建图的 `Growing` 段被迫每次做 SIMD 暴力全扫，点查 p99 从 `2 ms` 飙至 `200 ms+`；而每日全量重刷文档若令墓碑率超 **`20%–30%`**，等效于叠加劣化前置掩码，须及时触发 Compaction 回收。

在 PostgreSQL **`pgvector`** 中，最大陷阱是 `CREATE INDEX CONCURRENTLY ... USING hnsw` 越过默认仅 **`64 MiB`** 的 `maintenance_work_mem` 触发磁盘溢出（Disk Spill）[[12]](https://github.com/pgvector/pgvector) [[24]](https://supabase.com/docs/guides/ai/vector-indexes/hnsw-indexes)：

```sql
-- 1. 巡检 pgvector HNSW 建图进度（若日志报 hnsw graph no longer fits into maintenance_work_mem 则已落盘慢构建）
SELECT p.pid, a.query_start, p.phase, p.tuples_total, p.tuples_done,
       ROUND(100.0 * p.tuples_done / NULLIF(p.tuples_total, 0), 1) AS pct_done
FROM pg_stat_progress_create_index p JOIN pg_stat_activity a ON a.pid = p.pid;

-- 2. 会话级调高构建内存（大于 1.2 节图工作集）与并行度后再执行无锁并发建图
SET maintenance_work_mem = '32GB';
SET max_parallel_maintenance_workers = 7;
CREATE INDEX CONCURRENTLY idx_doc_chunks_emb_hnsw
    ON doc_chunks USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 128);
```

落盘建图会使千万条 `1536` 维索引耗时从 `25` 分钟恶化至 **`18` 小时以上**并打满云盘 IOPS，拖垮主库事务与复制延迟（见 [DATA-04](./04-pool-slowquery-overload.md)、[DATA-10](./10-mysql-pg-replication-ha.md)）；建图前须先按 `arith.py` 算足 `maintenance_work_mem` 或改用 `halfvec` 半精度类型减半内存 [[12]](https://github.com/pgvector/pgvector)。

## 第 3 章 · 跨机分布式 KV 存储池：链式前缀哈希、三级卸载架构与 RDMA 传输盈亏算术

当 RAG 召回的长文档拼入 `32K–128K` 上下文送入推理集群时，瓶颈转向 **KV Cache 存储池**。单机 PagedAttention [[15]](https://arxiv.org/abs/2309.06180) 与 RadixAttention [[18]](https://arxiv.org/abs/2312.07104) 解决了单卡碎片与进程内前缀复用，但在跨实例多轮调度与 **PD 分离架构** [[16]](https://www.usenix.org/conference/osdi24/presentation/zhong-yinmin) 下，单卡扣除模型权重后仅余 `20–40 GiB` HBM，数秒即驱逐非活跃会话 KV。Mooncake [[17]](https://arxiv.org/abs/2407.00079)、vLLM `KVConnector` [[21]](https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html)、LMCache/CacheGen [[22]](https://dl.acm.org/doi/10.1145/3651890.3672274) 与 NVIDIA Dynamo NIXL [[23]](https://github.com/ai-dynamo/dynamo) 因此将空闲主机 DRAM 与本地 NVMe 池化为跨机分布式 KV 存储层。

### 3.1 L1/L2/L3 三级 KV 卸载层级与主机锁页内存（Pinned DRAM）物理约束

不同于存百字节字符串的 Redis（见 [DATA-14](./14-redis-cache-anomalies.md)），KV 块单块体积达数十至数百 MiB，直接卡在首字生成关键路径上。生产级 KV 池分三级构建 [[17]](https://arxiv.org/abs/2407.00079) [[23]](https://github.com/ai-dynamo/dynamo)：

1. **L1 GPU HBM 块表（`3–8 TB/s`）**：驻留活跃 Decode 会话与最热系统提示词块，算子零拷贝直读（见 [`从 0 开始 vLLM`](https://zyaochen.github.io/zero-to-vllm/)、[`从 0 开始 SGLang`](https://zyaochen.github.io/zero-to-sglang/)）。
2. **L2 本机锁页 DRAM 池（`PCIe Gen5 x16` 约 `64 GB/s`，单机 `256 GiB–1 TiB`）**：承接 L1 换出块并注册为 RDMA `MR`。**L2 必须用 `cudaHostAlloc` / `mmap(MAP_LOCKED)` 或大页预锁页（Pinned）**：可换页内存无法供 GPU DMA 与 RoCEv2 网卡（`lkey`/`rkey`）直读，回退内核 Bounce Buffer 会令带宽腰斩；同时锁页池须 `< 70%` 物理 RAM，防挤死宿主内核（见 [`SRE-System`](https://zyaochen.github.io/sre-system/)）。
3. **L3 跨机 DRAM + 本地 NVMe 共享池（`200–400 Gbps` RDMA / `6–14 GB/s` NVMe GDS，数十至数百 TiB）**：由全局目录聚合多机锁页内存与本地 NVMe（GPUDirect Storage 免页缓存），支撑跨轮次长文档共享 [[17]](https://arxiv.org/abs/2407.00079)。

### 3.2 链式前缀块哈希、Pin 引用租约与树形级联驱逐协议

跨机共享池一旦键碰撞或并发淘汰失控，会导致跨租户串台乱码或 RDMA 远端访问违例，必须执行三项协议 [[17]](https://arxiv.org/abs/2407.00079) [[21]](https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html)：

1. **链式前缀块哈希**：自注意力中第 $`i`$ 块的 KV 数值依赖前序 $`0 \dots i-1`$ 全部上下文与 RoPE 位置编码，绝不能对单块 `256 tokens` 独立算哈希。全局键 $`H_i`$ 须按默克尔链递归生成：

$$H_0 = \operatorname{SHA256}\bigl(\text{ModelID} \parallel \text{QuantSpec} \parallel \text{TP\_Rank} \parallel \text{Tokens}_{0}\bigr), \qquad H_i = \operatorname{SHA256}\bigl(H_{i-1} \parallel \text{Tokens}_{i}\bigr)$$

权重升级、量化精度（FP16/FP8）切换、`TP_Rank` 变更或前文任一 Token 变动都会令后续块哈希分叉（多租户可再拼入 `cache_salt` 硬隔离 [[21]](https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html)）。

2. **`Pin` 引用计数租约防单边 RDMA 脏读**：单边 `RDMA READ` 绕过远端 CPU [[17]](https://arxiv.org/abs/2407.00079) [[23]](https://github.com/ai-dynamo/dynamo)；若读取途中远端槽位被 LRU 淘汰覆写，网卡会拼入半新半旧脏张量（类比 [DATA-05](./05-corruption-backup-pitr.md)、[DATA-07](./07-clock-lease-fencing.md)）。目录命中时须原子递增 **`Pin` 计数并下发带 TTL（如 `5,000 ms`）租约**，读毕校验 CRC32 后显式 `Unpin`，异常断连靠超时自动回收。
3. **自叶向根树形级联驱逐**：因 $`H_i`$ 依赖完整前缀链，若先淘汰中间块 $`H_2`$，后续 $`H_3 \dots H_{120}`$ 将永远无法跨越缺口匹配，沦为白占空间的**孤儿废块**；淘汰器须维护基数树，强制从引用为 `0` 的**最深叶子块**向上回收 [[18]](https://arxiv.org/abs/2312.07104)。

![链式前缀哈希与单边 RDMA 协同拉取跨机 KV 缓存块](assets/20-vector-db-kv-store/fig-06.svg)

如上图所示，`32K`（`32,000 tokens`）请求经前缀亲和路由到达推理实例后，按 **`256 tokens`** 切块查全局目录，命中前 **`30K`**（单 Token `128 KiB` 下共 **`3.66 GiB`**）并加 **`Pin` 租约**拿回地址与 **`rkey`**；Worker 经 **`200 Gbps` `RDMA READ`** 拉取 **`3.66 GiB`** 张量校验后释放租约，仅增量算末尾 **`2K`**（**`70 ms`**），最后异步推送新增 **`8` 个块**入池。

### 3.3 跨机拉取与本地重算的盈亏平衡算术：200 Gbps RDMA 削峰与 25G 拥塞 TCP 倒挂

KV Cache 存的是可重算激活态——一旦跨机拉取慢于本地 GPU 重算，缓存便沦为负收益负担。设命中长度 $`L_{\text{hit}}`$、单 Token 体积 $`B_{\text{tok}}`$、有效吞吐 $`BW_{\text{eff}}`$（`GB/s`）、元数据耗时 $`T_{\text{meta}}`$，拉取耗时 $`T_{\text{pull}}`$ 加增量计算耗时 $`T_{\text{inc}}`$ 须严小于全量重算耗时 $`T_{\text{recomp}}`$：

$$V_{\text{hit}} = L_{\text{hit}} \times B_{\text{tok}}, \qquad T_{\text{pull}} = T_{\text{meta}} + \frac{V_{\text{hit}}}{BW_{\text{eff}}}, \qquad T_{\text{pull}} + T_{\text{inc}}(L - L_{\text{hit}}) < T_{\text{recomp}}(L)$$

代入主流模型实测工况（$`B_{\text{tok}} = 128\text{ KiB}`$，总长 `32K` = `32,000 tokens`，命中 `30K` = `30,000 tokens`，增量 `2K` = `2,000 tokens`）：

- **命中载荷**：二进制 $`30,000 \times 128\text{ KiB} = 3,750\text{ MiB} \approx \mathbf{3.66\text{ GiB}}`$，十进制网络口径为 **`3.93 GB`**。
- **无缓存全量重算**：本地 GPU 全量 Prefill `32K` 耗时 **`1,150 ms`**（重算盈亏平衡线）。
- **`200 Gbps` RDMA 命中池**：有效吞吐约 `22.4 GB/s`，拉取 **`180 ms`** + 算末尾 `2K` **`70 ms`** = **`TTFT 250 ms`**，较 `1,150 ms` **省 `78%`** [[17]](https://arxiv.org/abs/2407.00079)。
- **`25 Gbps` 拥塞 TCP 倒挂**：内核拷贝与丢包重传使单流有效吞吐跌至约 `2.12 GB/s`（未启用 CacheGen 流式压缩 [[22]](https://dl.acm.org/doi/10.1145/3651890.3672274) 直传裸张量），拉取耗时长达 **`1,850 ms`**，加 `70 ms` 增量算总计 **`1,920 ms`**，比本地重算反慢 **`770 ms`**！

![32K 上下文 RDMA 拉取 KV 比全量重算省 78% 首字延迟](assets/20-vector-db-kv-store/fig-07.svg)

对照上图刻度（`0, 250, 500, 1000, 1150, 1500, 1920 ms`），客户端须内置**实时带宽水位熔断** [[17]](https://arxiv.org/abs/2407.00079)：依据网卡在途队列估算 $`\hat{T}_{\text{pull}} + T_{\text{inc}} \ge 0.85 \times T_{\text{recomp}}`$ 时立即放弃拉取、回退本地 GPU Prefill（RoCEv2 PFC/ECN 调优见 [`SRE-Network`](https://zyaochen.github.io/sre-network/)）。

## 第 4 章 · 生产选型护栏、容量规划与黄金 SLI：自适应过滤切换线、四类架构 KV 定容与六项指标

前文算术落地为变更准入时，须固化**标量过滤路由曲线**与**注意力架构 KV 池容量表**。

### 4.1 标量过滤全选择率区间召回曲线与查询优化器切换阈值

延续第 `2.1` 节 `M = 16`、`k' = 100` 基准，谓词选择率 $`s`$ 从 `50%` 收紧至 `0.05%` 时三类路径的 `Recall@10` 如下 [[9]](https://qdrant.tech/documentation/concepts/filtering/) [[11]](https://arxiv.org/abs/2403.04871)：

![谓词选择率跌破 1% 时，传统前后置过滤召回双双跳水](assets/20-vector-db-kv-store/fig-05.svg)

按横轴七档选择率（`50%`、`20%`、`10%`、`5%`、`1%`、`0.2%`、`0.05%`）划分三条路由护栏：
1. **高选择率（`s >= 20%`）**：`50%`、`20%` 处后置过滤为 **`98%`、`97%`**，朴素前置为 **`98%`、`96%`**，ACORN / 子图为 **`98%`、`98%`**；直接走轻量过采样或内联位图即可。
2. **过渡带（`5% <= s < 20%`）**：`10%`、`5%` 处后置滑至 **`95%`、`86%`**，朴素前置跌至 **`91%`、`78%`**，ACORN / 子图守住 **`97%`、`97%`**；未拆子图时须动态放大 `ef_search` 或开 `pgvector` `iterative_scan` [[13]](https://www.postgresql.org/about/news/pgvector-080-released-2952/)。
3. **低选择率悬崖（`s <= 1%`）**：`1%`、`0.2%`、`0.05%` 处朴素前置跳水至 **`49%`、`24%`、`11%`**，后置崩至 **`42%`、`8%`、`2%`**；而 **ACORN / `Partition Key` 子图**录得 **`96%`、`95%`、`94%`**，全区间稳守 **`94%+`**。此外当满足条件总条数 $`N \cdot s \le 2,000`$ 时，优化器可直接走倒排 ID 精确扫，`< 1 ms` 拿回 `100%` 召回 [[9]](https://qdrant.tech/documentation/concepts/filtering/)。

### 4.2 四类注意力架构单 Token KV 体积与 512 GiB 存储池容量核算

层数 $`L`$、KV 头数 $`n_{\text{kv}}`$、头维 $`d_h`$、元素字节 $`b_{\text{elem}}`$ 的 MHA/GQA [[19]](https://arxiv.org/abs/2305.13245) 存 K/V 双张量，而 DeepSeek MLA [[20]](https://arxiv.org/abs/2412.19437) 每层仅存 `512` 维潜向量加 `64` 维解耦位置键（合 `576` 维）：

$$B_{\text{tok}}^{\text{MHA/GQA}} = 2 \times L \times n_{\text{kv}} \times d_h \times b_{\text{elem}}, \qquad B_{\text{tok}}^{\text{MLA}} = L \times (d_c + d_r) \times b_{\text{elem}}$$

按 **`256 tokens`** 分块核算 **`512 GiB`** 锁页池容量（高亮行与 `tools/arith.py hnsw_mem` 一致）：

![四类注意力架构单 Token KV 体积与 512 GiB 池容量](assets/20-vector-db-kv-store/fig-08.svg)

1. **MHA 70B（`80 × 64 × 128`，FP16）**：单 Token **`2.50 MiB`**、单块 **`640.0 MiB`**，`512 GiB` 池仅存 **`819` 块**（约 `6` 个 `32K` 会话）。
2. **GQA 70B（`80 × 8 × 128`，FP16）**：单 Token 缩 `8` 倍至 **`320 KiB`**、单块 **`80.0 MiB`**，可存 **`6,553` 块** [[19]](https://arxiv.org/abs/2305.13245)。
3. **GQA 8B / 32B FP8 档（`32 × 8 × 128`，FP16）**：单 Token **`128 KiB`**、单块 **`32.0 MiB`**，恰存 **`16,384` 块**（约 `131` 个 `32K` 会话）。
4. **MLA 压缩潜向量（`61 × 576` 维，BF16）**：单 Token **`68.6 KiB`**、单块含块头对齐 **`17.16 MiB`**，可存高达 **`30,547` 块**（MHA 70B 的 `37.3` 倍）[[20]](https://arxiv.org/abs/2412.19437)，瓶颈随之转向高频小块目录寻址与聚合读取。

### 4.3 向量检索引擎与推理 KV 存储池六项黄金 SLI

将两套有状态底座的运行水位收拢为六项核心 SLI（采集管线见 [`SRE-Observability`](https://zyaochen.github.io/sre-observability/)）：

| 黄金 SLI 指标 | 采集来源与含义 | 健康水位 | 告警与熔断红线 |
|---|---|---|---|
| **1. 向量节点 RSS 比与主缺页** | 容器 WorkingSet 与 `pgmajfault/s` | RSS `< 80%`，HNSW `majflt == 0` | RSS `> 88%` 或主缺页 `> 50/s` |
| **2. 未索引流式段与墓碑率** | `Growing/Unindexed` 字节数与墓碑比 | 未索引 `< 2 GiB`，墓碑 `< 10%` | 未索引 `> 8 GiB` 或墓碑 `> 25%` |
| **3. 分选择率桶召回与空集率** | 影子精确 Top-K 核对与空结果率 | 全分桶 `Recall@10 >= 0.94` | `s < 1%` 桶召回 `< 0.85` 或空集突增 |
| **4. DiskANN NVMe 读尾延迟** | 本地盘 `r_await` p99 与 IOPS 利用率 | `r_await` p99 `< 300 μs` | `r_await` p99 `> 1.5 ms`（GC 或慢盘） |
| **5. KV 前缀命中率与孤儿块比** | `hit_tokens / prompt_tokens` 与悬空块 | 命中率 `40%–85%`，孤儿块 `0%` | 命中骤降 `> 30%`（路由或盐漂移） |
| **6. KV 拉取与重算盈亏比** | $`\eta = (T_{\text{pull}} + T_{\text{inc}}) / T_{\text{recomp}}`$ | $`\eta < 0.50`$，`Pin` 泄漏 `== 0` | $`\eta >= 0.85`$ 立即熔断回退本地重算 |

## 第 5 章 · 公开生产案例与故障复盘：PostgreSQL 建图锁死、多租户过滤黑洞与 KV 倒挂错位

- **PostgreSQL `pgvector` 越过默认 `64 MiB` 构建内存锁死主库 IOPS（`2023–2024`）**：多支团队对千万级 `1536` 维表跑 `CREATE INDEX CONCURRENTLY ... USING hnsw` 时漏调默认 `maintenance_work_mem = 64MB`，不到 `20` 万行便溢出落盘随机读写 [[12]](https://github.com/pgvector/pgvector) [[24]](https://supabase.com/docs/guides/ai/vector-indexes/hnsw-indexes)，云盘 IOPS 打满十余小时拖垮在线事务与复制。止血方案是取消后台进程，转 `halfvec` 半精度并在会话级设 `maintenance_work_mem = '32GB'` 纯内存 `20` 分钟建完。
- **SaaS 多租户知识库长尾租户 `Recall@10` 跌穿 `10%`（`2023–2024`）**：将数千租户混入单一全局 HNSW 仅靠 `Top-100` 后置截断或朴素前置位图隔离时，占比 `0.05%–0.2%` 的小租户大面积返回空集 [[8]](https://milvus.io/docs/multi_tenancy.md) [[9]](https://qdrant.tech/documentation/concepts/filtering/) [[11]](https://arxiv.org/abs/2403.04871)；迁至 Milvus `Partition Key` / Qdrant 租户子图及 `pgvector 0.8.0+` `iterative_scan` [[13]](https://www.postgresql.org/about/news/pgvector-080-released-2952/) 后召回恢复至 `95%+`。
- **Mooncake 突发热点致 KV 排队倒挂与早期拒绝（FAST `2025`）**：线上长文档并发集中拉取同组节点锁页 DRAM 时，网卡与 PCIe 排队使拉取反慢于本地重算 [[17]](https://arxiv.org/abs/2407.00079)；靠负载感知早期拒绝（Early Rejection）即时切回本地 Prefill 并对热块多副本扩散根治。
- **前缀块漏拼父哈希与量化版本致跨会话乱码（vLLM / SGLang 社区修复）**：仅对单块 `256 tokens` 独立算哈希或灰度更新 FP8 缩放因子未刷命名空间时，不同前文误复用错误注意力状态 [[21]](https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html)；补齐父块哈希、模型量化规格、`cache_salt` 与块头 CRC32 校验后消除（见 [DATA-05](./05-corruption-backup-pitr.md)）。

## 第 6 章 · Runbook：向量检索引擎与跨机推理 KV 缓存池 12 步应急清单

收到“向量节点 OOM”、“检索空结果激增 / p99 破百毫秒”或“TTFT 倒挂 / 输出乱码”告警时，按下图四路定界树与 12 步清单止血：

![向量检索引擎与推理 KV 缓存池线上异常四路定界树](assets/20-vector-db-kv-store/fig-09.svg)

- [ ] **1. 复算 HNSW 内存水位拦截裸 FP32 越界**：跑 `python3 tools/arith.py hnsw_mem <N> <dim> <M> 4` 乘 `1.10x` 核对容器 Limit。**阈值**：峰值 `< 80%` 内存且 `sar -B 1` 中 `majflt/s == 0`。**动作**：超界禁开慢盘 `mmap`，切 `SQ8`（省 `73.5%`）或本地 NVMe `DiskANN`。
- [ ] **2. 处置 `pgvector` HNSW 落盘慢构建**：查 `pg_stat_progress_create_index` 与日志。**阈值**：零 `no longer fits into maintenance_work_mem` 告警，吞吐 `> 5,000 rows/s`。**动作**：已落盘则 `pg_cancel_backend(pid)`，设 `SET maintenance_work_mem = '32GB'`（或转 `halfvec`）重跑。
- [ ] **3. 定界标量过滤选择率双杀**：统计零结果请求的选择率 $`s`$。**阈值**：各租户 `Recall@10 >= 0.94`，非空库空集率 `< 0.5%`。**动作**：`s < 1%` 字段开启 Milvus `partition_key_field` / Qdrant `is_tenant: true` 子图或 `pgvector` `hnsw.iterative_scan = 'relaxed_order'`。
- [ ] **4. 校准 `ef_search` 与量化过采样重排**：核对近似结果与暴力 Top-K 重合度。**阈值**：`SQ8` 必开 `rescore = true` 且 `oversampling >= 2.0`，`ef_search >= max(64, 2 * K)`。**动作**：召回偏低时分档上调 `ef_search`（`64 → 128 → 256`）。
- [ ] **5. 隔离流式 `Growing` 段积压与建图抢核**：查 `QueryNode` 未索引段大小与宿主核负载。**阈值**：`Growing + Unindexed < 2 GiB`，建图核占比 `<= 25%`。**动作**：导入限流，独立扩容 `IndexNode` 并 `cpuset` 绑核隔离。
- [ ] **6. 回收高墓碑膨胀段**：查 `Sealed` 段 `deleted_rows / total_rows`。**阈值**：墓碑率 `< 20%`。**动作**：手动触发 `compact` 重写，业务侧将全删全插改为按内容哈希增量 `Upsert`。
- [ ] **7. 排查 DiskANN 本地 NVMe 尾延迟与 GC**：跑 `iostat -xz 1` 与 `nvme smart-log`。**阈值**：`r_await` p99 `< 300 μs`，`%util < 75%`，余量空间 `> 20%`。**动作**：迁走同盘高写负载，摘除老化慢盘。
- [ ] **8. 核查 KV 传输盈亏比并触发重算熔断**：比对 `kv_transfer_ms + inc_prefill_ms` 与本地 `full_prefill_ms`。**阈值**：比值 `< 0.85`，无持续 PFC 或 TCP 重传风暴。**动作**：倒挂（如 `1,920 ms > 1,150 ms`）时立即熔断远端拉取回退本地 GPU 重算。
- [ ] **9. 审计链式前缀哈希签名防串台**：核查 Key 拼装字段与块头 CRC 报错数。**阈值**：必含 `ParentHash + ModelID + QuantSpec + TP_Rank + CacheSalt`，CRC 失败 `== 0`。**动作**：权重或量化 Scale 变更时强制滚动哈希命名空间。
- [ ] **10. 清理 RDMA `Pin` 租约泄漏与锁页超限**：查 `pinned_blocks_count` 与宿主 `Locked` 内存。**阈值**：锁页池 `< 70%` 物理 RAM，超时强解租约 `< 0.01%`。**动作**：补齐异常 Worker 断连 `Unpin` 回收逻辑。
- [ ] **11. 校验树形级联驱逐与亲和路由**：查非根悬空块占比与实例间命中率方差。**阈值**：孤儿块 `== 0`，实例命中偏差 `< 15%`。**动作**：切前缀感知亲和路由 [[17]](https://arxiv.org/abs/2407.00079) [[23]](https://github.com/ai-dynamo/dynamo) 并启用自叶向根淘汰。
- [ ] **12. 演练向量索引对象存储快照冷启动**：核查预构建图快照与挂载 RTO。**阈值**：段索引持久化至对象存储（见 [DATA-18](./18-object-storage-ec-cache.md)），分片恢复直接挂载免重建 RTO `< 5 min`。**动作**：月度演练分片替换并抽样核对 Top-K。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：对比 `Growing → Sealed` 段合并与 LSM Compaction 尾延迟隔离。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：单边 RDMA `Pin` 租约安全界与块头 CRC 防脏读原理。
- 📎 [DATA-14｜缓存与流存储｜内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移](./14-redis-cache-anomalies.md) 与 [DATA-17｜缓存与流存储｜列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md)：倒排分片治理与热点块多副本扩散。
- 📎 [DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md) 与 [DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md)：Lance/Parquet 向量湖仓供给与对象存储索引快照冷启动。
- 📎 [DATA-21｜索引｜数据面排障 Runbook 总表与公开数据事故案例库](./21-data-runbook-index.md) 与 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：速查 `hnsw_mem` 复算公式及跨组件排障总表。

## 参考文献

[1] Yu. A. Malkov & D. A. Yashunin. Efficient and Robust Approximate Nearest Neighbor Search Using Hierarchical Navigable Small World Graphs (IEEE TPAMI, 2020) [https://arxiv.org/abs/1603.09320](https://arxiv.org/abs/1603.09320)

[2] Suhas Jayaram Subramanya, Fnu Devvrit, Harsha Vardhan Simhadri, Ravishankar Krishnawamy & Rohan Kadekodi. DiskANN: Fast Accurate Billion-point Nearest Neighbor Search on a Single Node (NeurIPS, 2019) [https://papers.nips.cc/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html](https://papers.nips.cc/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html)

[3] Jeff Johnson, Matthijs Douze & Hervé Jégou. Billion-Scale Similarity Search with GPUs — Faiss Architecture, IVF & Product Quantization (IEEE Transactions on Big Data, 2019) [https://arxiv.org/abs/1702.08734](https://arxiv.org/abs/1702.08734)

[4] Hervé Jégou, Matthijs Douze & Cordelia Schmid. Product Quantization for Nearest Neighbor Search (IEEE TPAMI, 2011) [https://lear.inrialpes.fr/pubs/2011/JDS11/jegou_searching_with_quantization.pdf](https://lear.inrialpes.fr/pubs/2011/JDS11/jegou_searching_with_quantization.pdf)

[5] Aditi Singh, Suhas Jayaram Subramanya, Ravishankar Krishnaswamy & Harsha Vardhan Simhadri. FreshDiskANN: A Fast and Accurate Graph-Based ANN Index for Streaming Similarity Search (arXiv, 2021) [https://arxiv.org/abs/2105.09613](https://arxiv.org/abs/2105.09613)

[6] Jianguo Wang et al. Milvus: A Purpose-Built Vector Data Management System (ACM SIGMOD, 2021) [https://dl.acm.org/doi/10.1145/3448016.3457550](https://dl.acm.org/doi/10.1145/3448016.3457550)

[7] Milvus Project. Milvus System Architecture — QueryNode, IndexNode, Growing & Sealed Segments and Memory Sizing (LF AI & Data, 2025) [https://milvus.io/docs/architecture_overview.md](https://milvus.io/docs/architecture_overview.md)

[8] Milvus Project. Multi-Tenancy & Partition Key Routing Guide — Sub-Index Isolation for Filtered Search (LF AI & Data, 2025) [https://milvus.io/docs/multi_tenancy.md](https://milvus.io/docs/multi_tenancy.md)

[9] Qdrant Team. Qdrant Documentation — Filtrable HNSW, Payload Indexing & Cardinality-Aware Query Planner (Qdrant, 2025) [https://qdrant.tech/documentation/concepts/filtering/](https://qdrant.tech/documentation/concepts/filtering/)

[10] Qdrant Team. Vector Quantization in Qdrant — Scalar Quantization (SQ8), Binary Quantization & Oversampling Rescoring (Qdrant, 2025) [https://qdrant.tech/documentation/guides/quantization/](https://qdrant.tech/documentation/guides/quantization/)

[11] Liana Patel, Peter Kraft, Carlos Guestrin & Matei Zaharia. ACORN: Performant and Predicate-Agnostic Search Over Vector Embeddings and Structured Data (ACM SIGMOD, 2024) [https://arxiv.org/abs/2403.04871](https://arxiv.org/abs/2403.04871)

[12] pgvector Maintainers. pgvector — Open-Source Vector Similarity Search for Postgres: HNSW Build Memory, Iterative Index Scans & Halfvec Quantization (GitHub, 2025) [https://github.com/pgvector/pgvector](https://github.com/pgvector/pgvector)

[13] Jonathan Katz. pgvector 0.8.0 Release Notes — Iterative Index Scans for Filtered Vector Queries in PostgreSQL (PostgreSQL News, 2024) [https://www.postgresql.org/about/news/pgvector-080-released-2952/](https://www.postgresql.org/about/news/pgvector-080-released-2952/)

[14] Qi Chen et al. SPANN: Highly-Efficient Billion-Scale Approximate Nearest Neighbor Search (NeurIPS, 2021) [https://arxiv.org/abs/2111.08566](https://arxiv.org/abs/2111.08566)

[15] Woosuk Kwon et al. Efficient Memory Management for Large Language Model Serving with PagedAttention (ACM SOSP, 2023) [https://arxiv.org/abs/2309.06180](https://arxiv.org/abs/2309.06180)

[16] Yinmin Zhong et al. DistServe: Disaggregating Prefill and Decoding for Goodput-Optimized Large Language Model Serving (USENIX OSDI, 2024) [https://www.usenix.org/conference/osdi24/presentation/zhong-yinmin](https://www.usenix.org/conference/osdi24/presentation/zhong-yinmin)

[17] Ruoyu Qin et al. Mooncake: A KVCache-centric Disaggregated Architecture for LLM Serving (USENIX FAST, 2025) [https://arxiv.org/abs/2407.00079](https://arxiv.org/abs/2407.00079)

[18] Lianmin Zheng et al. SGLang: Efficient Execution of Structured Language Model Programs with RadixAttention (NeurIPS, 2024) [https://arxiv.org/abs/2312.07104](https://arxiv.org/abs/2312.07104)

[19] Joshua Ainslie et al. GQA: Training Generalized Multi-Query Transformer Models from Multi-Head Checkpoints (EMNLP, 2023) [https://arxiv.org/abs/2305.13245](https://arxiv.org/abs/2305.13245)

[20] DeepSeek-AI. DeepSeek-V3 Technical Report — Multi-Head Latent Attention (MLA) & KV Cache Compression (arXiv, 2024) [https://arxiv.org/abs/2412.19437](https://arxiv.org/abs/2412.19437)

[21] vLLM Project. vLLM Automatic Prefix Caching & Disaggregated KVConnector Architecture (vLLM Docs, 2025) [https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html](https://docs.vllm.ai/en/latest/design/automatic_prefix_caching.html)

[22] Yuhan Liu et al. CacheGen: KV Cache Compression and Streaming for Fast Large Language Model Serving (ACM SIGCOMM, 2024) [https://dl.acm.org/doi/10.1145/3651890.3672274](https://dl.acm.org/doi/10.1145/3651890.3672274)

[23] NVIDIA AI Dynamo Team. NVIDIA Dynamo — Distributed Inference Framework, KV Cache Aware Router & NIXL RDMA Transfer Engine (NVIDIA GitHub, 2025) [https://github.com/ai-dynamo/dynamo](https://github.com/ai-dynamo/dynamo)

[24] Supabase Engineering. HNSW Indexes in pgvector — Build Memory Sizing, Maintenance Workers & Disk Spill Prevention (Supabase Docs, 2025) [https://supabase.com/docs/guides/ai/vector-indexes/hnsw-indexes](https://supabase.com/docs/guides/ai/vector-indexes/hnsw-indexes)

---

上一篇：[DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md) · [目录](./README.md) · 下一篇：[DATA-21｜索引｜数据面排障 Runbook 总表与公开数据事故案例库](./21-data-runbook-index.md)