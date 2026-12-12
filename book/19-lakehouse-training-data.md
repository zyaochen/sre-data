# DATA-19｜AI 数据底座｜数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现

> **一句话**：千卡 GPU 集群算力跌破 `40%` MFU 往往卡在上游语料湖与加载管线——用 Parquet 随机抽样多模态图像触发 `102x` 读放大、Flink `60 s` 微批日积约 `1,180 万` 碎文件占满 Iceberg 清单层、`100 TB` MinHash 去重触发 `1 亿` 个 `1.0 MB` 本地随机 Shuffle 小块风暴，以及故障重启后预取游标错位导致重复喂入旧样本诱发 Loss 尖刺。
>
> 🎯 **这篇文档解决什么问题**：大模型预训练与多模态后训练常触发四类数据面故障——拿面向全扫的 Parquet 做图文动态重采样，单取 `256 KiB` 图像被迫整页拉取解压 `25.6 MiB`，网卡占满而样本断流；流式入湖以 `60 s` 间隔提交 `1.5 MiB` 碎文件，堆积 `4,800` 个 Manifest 令 Driver 计划超 `32 s` OOM 并触发对象存储 `503 SlowDown`；`100 TB` 语料 LSH 去重时，传统拉式 Shuffle 切出 `1 亿` 随机小块引发寻道拥塞与重算死循环；训练在 `step=42,000` 重启或从 `DP 128→96` 缩容时，无状态 DataLoader 漏算预取残留破坏样本确定性。本篇拆解列存布局、Iceberg 快照合并、推式 Shuffle 与有状态游标协议，给出全链路算术与止血规程。
>
> 使用方式：第 1 章拆解 Parquet、WebDataset、MDS 与 Lance 布局并复算 `102x` 读放大；第 2 章剖析 Iceberg 四级元数据树、千万小文件算术、OCC 合并与 `72 h` 孤儿清理窗；第 3 章推导 MinHash LSH 波段拐点、Celeborn 推式 Shuffle 与 Ray Data 背压；第 4 章给出 Feistel $`O(1)`$ 置换与 DCP 协同断点续训；第 5–6 章复盘三类典型故障场景并给出 12 步排障清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **列存扫描与多模态随机抽样存在物理布局冲突，Lance 偏移直跳可将 `256 KiB` 样本点查读放大从 `102x` 压回 `1.0x`**。Parquet 靠粗粒度行组（Spark/parquet-java 默认 `128 MiB`，规范推荐 `512 MB–1 GB`）与 `1 MiB` 默认数据页换取高压缩率 [[1]](https://parquet.apache.org/docs/file-format/)，但在第 1.2 节示意算例下，随机点查单张 `256 KiB`（`0.25 MiB`）图像被迫整页拉取解压 `25.6 MiB`（`102x` 放大），对象存储延迟常达数十至数百毫秒。顺序预训练宜选 `1 GB` WebDataset TAR [[4]](https://arxiv.org/abs/2001.01858)，动态重采样宜选无行组、按偏移直跳的 Lance [[5]](https://lance.org/format/file/) 或本地分块缓存的 MDS [[6]](https://docs.mosaicml.com/projects/streaming/en/stable/)。
- **Iceberg 靠四级不可变树实现无锁快照隔离，但高频微批会让清单层先于存储容量触顶**。`60 s` 微批在 `8,192` 并发槽位下单日制造约 `1,180 万` 个约 `1.54 MiB` 碎文件（示意参数），堆积 `4,800` 个 Manifest 时 Driver 解析耗时可达数十秒甚至 OOM [[7]](https://iceberg.apache.org/spec/) [[8]](https://iceberg.apache.org/docs/latest/maintenance/)。后台须常驻 Binpack 重写至 `512 MiB`，且孤儿文件清理保留期守住官方默认的 `3 天`（`72 h`）安全窗。
- **`100 TB` 语料去重效率取决于 MinHash LSH 波段拐点与远端推式 Shuffle 合并**。`128` 维签名下 `b=16, r=8` 将阶跃拐点定在 `0.707`（`s=0.8` 捕获率 `94.7%`，`s=0.4` 误入仅 `1.0%`），误配 `b=32, r=4`（拐点 `0.420`）会使 `s=0.4` 误入率升至 `56.4%` [[13]](http://www.mmds.org/)。`10,000 Map × 10,000 Reduce` 洗牌 `100 TB` 时，Celeborn [[17]](https://celeborn.apache.org/docs/latest/developers/overview/) 推式聚合将 `1 亿` 个 `1.0 MB` 随机块合并为 `10,000` 个 `10 GB` 顺序文件。
- **可复现续训要求 $`O(1)`$ 算术置换且数据游标随模型权重同目录原子提交**。广义 Feistel 置换以 $`O(1)`$ 内存定位分片与样本 [[20]](https://web.cs.ucdavis.edu/~rogaway/papers/subset.pdf)；`StatefulDataLoader` 聚合单 Rank 多进程 Worker 游标并隔离预取残留 [[21]](https://meta-pytorch.org/data/main/torchdata.stateful_dataloader.html)，配合支持按全局样本偏移重分片的数据集（如 `StreamingDataset` 或 Feistel 索引集）并将游标随权重写入同一 DCP 目录 [[22]](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html)，可在 `DP 128→96` 变轨时快进衔接第 `42,001` 步，做到 `0` 重复与 `0` 遗漏。

本文对应全书四个数据维度中的吞吐与放大（列存点查读放大、小文件清单放大、Shuffle 随机 I/O 放大）与持久与事务（`metadata.json` CAS 提交、快照隔离、权重与游标协同快照），联动分片与恢复（倾斜桶拆分、变轨重分片、`72 h` 安全回收）与复制与共识（Shuffle 双副本与目录锁，见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-08](./08-etcd-zk-controlplane.md)），上承 [DATA-18](./18-object-storage-ec-cache.md)，下启 [DATA-20](./20-vector-db-kv-store.md)。

![从对象存储块到确定性批次，四层关卡决定训练供给](assets/19-lakehouse-training-data/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 物理文件布局 | 多模态随机抽样为何把带宽跑满却喂不饱 GPU？ | Parquet 页解压、`102x` 点查放大、Lance 偏移直跳 | `pyarrow.parquet`、迁 Lance / MDS |
| 第 2 章 · 湖仓快照与小文件 | Flink 微批入湖几天后查询为何卡死 `32 s+` 甚至误删文件？ | Iceberg 四级树、千万碎文件算术、OCC 与 `72 h` 窗口 | `files` 元数据表、`rewrite_data_files` |
| 第 3 章 · 百 TB 清洗与 Shuffle | 百 `TB` 语料去重为何频繁 FetchFailed 与节点 OOM？ | MinHash LSH `b×r` 拐点、Celeborn 推式合并、流式背压 | `b=16, r=8`、Celeborn、Ray Data 限额 |
| 第 4 章 · 确定性洗牌与续训 | `step=42,000` 重启或缩容后为何出现 Loss 尖刺？ | Feistel $`O(1)`$ 置换、预取隔离、DCP 游标协同快照 | `StatefulDataLoader`、`state_dict()` |
| 第 5–6 章 · 场景复盘与 Runbook | GPU 等待数据掉零或 S3 报 `503` 时前 `5` 分钟查哪？ | 孤儿误删/Shuffle 倾斜/游标漂移场景、四象限定界矩阵 | 12 步排障清单、`rewrite_manifests` |

## 第 1 章 · 训练语料的物理文件布局：Parquet 列存全扫、WebDataset 顺序流与 Lance/MDS 随机点查

大模型语料管线的上下游有着截然相反的 I/O 画像：上游清洗、质量打分与合规过滤需要在百 `TB` 文本上只读 `url`、`lang`、`perplexity` 等少数字段做全量扫描；下游多模态预训练、SFT 混训与动态课程学习（Curriculum Learning）则需要按实时调整的领域权重，跨数亿条图文音视频记录做高并发随机抽样与按步长跳跃恢复。把同一种物理文件格式套在两类负载上，易在一端触发百倍读放大或元数据拥塞。

### 1.1 Parquet 行组、列块与页结构：Dremel 嵌套编码、字典压缩与 Bloom 过滤器算术

Apache Parquet [[1]](https://parquet.apache.org/docs/file-format/) 源自 Google Dremel 列式嵌套存储模型 [[2]](https://research.google/pubs/dremel-interactive-analysis-of-web-scale-datasets/)，采用“水平切行组、垂直切列块、块内分页压缩、尾部集中写 Footer”的四层物理布局：

1. **Row Group（行组，常见 `128 MiB`–`512 MiB`，Parquet 配置指南推荐 `512 MB–1 GB`）**：水平切分的批量并行扫描单元。
2. **Column Chunk（列块）**：同列数据在行组内连续存放。宽表含 `32` 列时，过滤只读 `quality_score` 与 `lang` 两列仅需发起 HTTP `Range` 拉取对应列块，跳过 `95%+` 无关字节。
3. **Page（数据页，默认 `1 MiB`）**：列块内的最小压缩与校验单元，用 Dremel Repetition / Definition Level 表示任意嵌套结构并配字典与 RLE 编码。压缩作用于整页，无法不解压整页而单取第 `k` 行。
4. **Footer 与 Page Index**：尾部存放 `FileMetaData`（Schema、偏移、列级 `min`/`max`）与魔数 `PAR1`；`parquet-mr` 1.11+ 外置页级 `ColumnIndex`/`OffsetIndex`，1.12+ 支持按列块写入 Split Block Bloom Filter 加速高基数 `doc_id` 等值裁剪 [[3]](https://parquet.apache.org/docs/file-format/bloomfilter/)。

高基数哈希串无法靠 `min`/`max` 裁剪。若单 `128 MiB` 行组含 `1,000,000` 条唯一文档、目标误判率 `1%`（`0.01`），用 `tools/arith.py bloom` 复算单行组与 `1 亿` 键开销：

```bash
$ python3 tools/arith.py bloom 1000000 0.01
9.59 bits/key, k=7 hashes, 1.1 MiB, actual FP 1.004%
$ python3 tools/arith.py bloom 100000000 0.01
9.59 bits/key, k=7 hashes, 114.3 MiB, actual FP 1.004%
```

每个 `128 MiB` 行组仅需追加 `1.1 MiB`（占比 `< 0.9%`）的 Bloom 位图，就能在扫描前以 `98.996%` 的概率直接跳过不含目标 `doc_id` 的行组，省去拉取百兆正文列块的无效带宽。线上拿到一份疑似性能退化的 Parquet 语料分片时，切忌直接起分布式任务硬跑，应先用 `pyarrow.parquet` 检查其行组粒度、压缩比与大列页偏移分布：

```python
import pyarrow.parquet as pq

meta = pq.read_metadata("s3://lake-prod/corpus/multimodal/part-00042.parquet")
print(f"rows={meta.num_rows:,}, row_groups={meta.num_row_groups}, serialized_meta={meta.serialized_size/1024:.1f} KiB")
rg0 = meta.row_group(0)
for idx in range(rg0.num_columns):
    col = rg0.column(idx)
    print(
        f"col={col.path_in_schema:<16} enc={str(col.encodings):<30} "
        f"comp={col.compression:<6} comp_mib={col.total_compressed_size/1048576:6.2f} "
        f"uncomp_mib={col.total_uncompressed_size/1048576:6.2f}"
    )
```

若输出显示 `num_row_groups` 高达数百、单行组仅 `1–2 MiB`，说明上游写出时内存缓冲过小导致行组碎片化；反之若 `image_bytes` 单列 `uncomp_mib` 高达数百 `MiB` 且单页塞入上百张二进制大图，随机读取该文件就会立即掉进读放大深渊。

### 1.2 多模态随机抽样的读放大陷阱：单张 256 KiB 图像为何在 Parquet 触发 102x 读放大

进入多模态大模型训练（如图文对对比学习、视觉指令微调或视频帧抽样）后，训练引擎常需根据实时域损失动态调整数据配比，或按全局随机排列下标 `idx` 点查单条样本 `(caption, image_bytes)`。此时，Parquet、WebDataset TAR 与面向 AI 训练的 Lance / MDS 在物理 I/O 路径上呈现出数量级差异 [[4]](https://arxiv.org/abs/2001.01858) [[5]](https://lance.org/format/file/) [[6]](https://docs.mosaicml.com/projects/streaming/en/stable/)：

![多模态随机点查下，Lance 将读放大从百倍压回 1.0x](assets/19-lakehouse-training-data/fig-02.svg)

为什么 Parquet 在随机读取二进制大列（BLOB，如 `256 KiB` 的 JPEG 图像或音频片段）时会发生严重退化？根源在于其变长字节编码与粗粒度压缩页耦合：
1. **无行号到字节偏移的 $`O(1)`$ 映射**：Parquet 页头只记录本页起始行号（通过 `OffsetIndex`），页内变长 `BYTE_ARRAY` 按 `4 B 长度前缀 + 原始字节` 紧挨排列并整体做 Zstd/Snappy 块压缩。要取页内第 `73` 行图像，必须把整张压缩页从对象存储拉回内存，从头流式解压并逐行累加长度跳过前 `72` 行。
2. **大值撑大单页批次**：Parquet 写入器按行批检查页大小阈值——`parquet-java`（Spark）默认在 `100` 至 `10,000` 行之间动态调整检查间隔（下限 `100` 行），Arrow C++ 默认写批大小为 `1,024` 行。以单行 `image_bytes` 平均 `256 KiB`（`0.25 MiB`）的算例计，写入器攒够 `100` 行才切分一次页边界时，单张物理数据页（`25.0 MiB` 图像叠加同批次文本与索引元数据）落盘体积可达 `25.6 MiB`。

我们可以建立多模态单样本随机点查的物理读放大系数（Read Amplification Factor, RAF）算式：设有效样本净载荷为 $`S_{\text{payload}}`$，定位并解码该样本需从存储介质实际读取的物理字节数为 $`B_{\text{read}}`$，则：

$$\text{RAF}_{\text{point}} = \frac{B_{\text{read}}}{S_{\text{payload}}}$$

以单条有效载荷 $`S_{\text{payload}} = 256\text{ KiB} = 0.25\text{ MiB}`$ 的多模态图文样本为基准，对比四种典型物理布局配置下的实际拉取字节数与读放大倍数：

![Parquet 随机抽样单张 256 KiB 图像触发 102x 读放大](assets/19-lakehouse-training-data/fig-03.svg)

1. **Parquet 默认大页块（`102x` 放大，示意算例）**：每批 `100` 条图像打入同一页块，随机点查 `1` 条被迫拉取并解压整块 `25.6 MiB`，读放大达 $`25.6 / 0.25 = 102.4\text{x}`$（约 `102x`），对象存储点查耗时常达 `50–200 ms`。若 `8` 卡节点每秒需喂入 `1,600` 张图（净流量 `400 MiB/s`），网卡将承受约 $`400 \times 102.4 \approx 40.0\text{ GiB/s}`$ 无效带宽而迅速饱和。
2. **MDS 未命中本地分片缓存（`64x` 放大）**：MosaicML MDS 按压缩分块（如 `16.0 MiB` Shard）打包；冷随机点查未命中本地 NVMe 缓存时整块拉取 `16.0 MiB`，放大 $`16.0 / 0.25 = 64\text{x}`$ [[6]](https://docs.mosaicml.com/projects/streaming/en/stable/)（顺序流式消费时摊销趋近 `1.0x`）。
3. **Parquet 调小页尺寸（`16x` 放大）**：收紧页阈值至 `4.0 MiB` 仍有 `16x` 放大；若强压至每行一页，亿行文件的 Page Header 与 `OffsetIndex` 会膨胀至数 `GiB` 占满内存。
4. **Lance 偏移索引直读（`1.0x` 零放大）**：JPEG/MP4 本属高熵编码，Lance 避免对大对象做无效整页二次压缩，按 `uint64` 偏移与长度定位载荷（文件层记录 `buffer_offsets`，Blob v2 记录 `[position, position + size)`）[[5]](https://lance.org/format/file/)，精准发起 `256 KiB`（`0.25 MiB`）Range 读，放大压回 `1.0x`，本地 NVMe `< 1 ms`，对象存储仅 `1–2 RTT`。

### 1.3 WebDataset、MosaicML MDS 与 Lance 选型边界：固定顺序预训练 vs 动态重采样与课程学习

按语料生命周期与访问模式分层选型：
- **原始入湖与纯文本清洗 → Parquet（`128 MiB`–`512 MiB` 行组 + Zstd）**：文本压缩率 `4x–8x`，Spark/Ray/DuckDB 原生列裁剪最高效。
- **固定配比流式预训练 → WebDataset（`1 GB` POSIX TAR 分片）** [[4]](https://arxiv.org/abs/2001.01858)：将图文同名文件紧邻打入 `1 GB` 连续 TAR 包，Worker 顺序流读取并在内存窗口局部打乱，顺序吞吐满载，但不支持列过滤与跨片随机寻址。
- **多源动态配比流式训练 → MosaicML MDS** [[6]](https://docs.mosaicml.com/projects/streaming/en/stable/)：靠紧凑 `index.json` 支持按步调整混合权重与本地 NVMe 环形缓存淘汰。
- **多模态过滤、重采样与课程学习 → Lance** [[5]](https://lance.org/format/file/)：标量列先过滤行号，再延迟物化（Late Materialization）精准拉取图像列：

```python
import lance

ds = lance.dataset("s3://lake-prod/multimodal/laion_curated.lance")
# 1) 仅扫描标量列过滤出高质量样本的 _rowid，零图像字节读取
tbl_ids = ds.to_table(columns=[], filter="aesthetic_score >= 6.2 AND width >= 1024", with_row_id=True)
# 2) 按抽样后的 _rowid 精准 1.0x Range 拉取对应图像载荷（注意用 take_row_ids 而非按位置取行的 take）
batch = ds.take_row_ids(tbl_ids["_rowid"].to_pylist()[:64], columns=["caption", "image_bytes"])
```

## 第 2 章 · Apache Iceberg 元数据树与小文件风暴：原子快照隔离、清单膨胀与后台并发合并

当数十条爬虫流、合成数据生成管线、人工标注回流与清洗任务并发向同一个百 `PB` 对象存储桶增删改语料时，传统的“Hive 分区目录 + `LIST` 对象前缀”模式会遭遇两个致命缺陷：第一，跨多个文件与分区的写入不具备原子性，下游训练作业读到写了一半的残缺批次；第二，对象存储按前缀列举百万级文件耗时数分钟且极易撞上请求速率上限 [[9]](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf) [[11]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)。Apache Iceberg 通过在不可变数据文件之上架设四级元数据树，把目录扫描替换为确定性的快照文件寻址 [[7]](https://iceberg.apache.org/spec/)。

### 2.1 Iceberg 四级元数据树与乐观并发：Catalog CAS 切换、Manifest List 与列级裁剪

Iceberg Table Spec v2 [[7]](https://iceberg.apache.org/spec/) 将表的每次变更固化为四级不可变树：
1. **Iceberg Catalog（原子目录指针）**：维护表名到最新 `v*.metadata.json` 的唯一映射，事务提交收敛为顶层指针的一次 CAS 原子切换。
2. **Metadata File（`v*.metadata.json`）**：记录 Schema 演进、分区规则（支持隐藏分区演进）及全部存活快照列表与 `current-snapshot-id`。
3. **Manifest List（`snap-*.avro`）**：每个快照对应一份清单列表，指向子层各 Manifest 并保存分区上下界，供计划阶段整批裁剪。
4. **Manifest File（`*-m*.avro`）与 Data / Delete Files**：列出物理数据文件或行级删除文件（v2 含按路径+行号的 Position Delete 与按列值的 Equality Delete），并持久化单文件行数、字节数及各列 `lower_bounds`/`upper_bounds` [[7]](https://iceberg.apache.org/spec/)。

该结构带来两项训练级保障：一是零 `LIST` 确定性寻址，绕开对象存储目录枚举；二是快照时间旅行，训练启动固定 `VERSION AS OF <snapshot_id>`（如快照 `s10`），持续数周读取字节级恒定视图。

### 2.2 流式微批小文件算术：日增约 1,180 万碎文件与 4,800 个 Manifest 如何让 Driver 计划超 32 s OOM

Iceberg 消除了目录 `LIST`，却将小文件代价转嫁到了清单层。典型诱因是 Flink 实时入湖把 Checkpoint 设为 `60 s` 高频提交：

![Iceberg 四级元数据树隔离快照，小文件撑爆清单层](assets/19-lakehouse-training-data/fig-04.svg)

复算膨胀速率（示意参数）：
- `256` 个 Flink Subtask 写入 `32` 个业务哈希桶且上游未按分区键预洗牌，每轮微批并发打开 $`256 \times 32 = 8,192`$ 个写入槽；单日 $`86,400 / 60 = 1,440`$ 个微批共落盘碎文件：

$$N_{\text{files/day}} = 1,440 \times 8,192 = 11,796,480 \approx 1,180\text{ 万个}$$

- 日增 `17.3 TiB` 语料摊至约 `1,180 万` 个文件，均值约 `1.54 MiB`（远低于 `512 MiB` 目标水位）；连续运行 `80 h` 未合并清单时，快照 `s11`（`snap-11.avro`）下堆积 `4,800` 个 Manifest（含大量碎 Position Delete 清单）。
- 下游读取 `s11` 时先遇 Driver 计划停滞与 OOM：在示意负载下，反序列化千万条 `DataFile` 统计可占去 `14–22 GiB` 堆内存，解析 `4,800` 个清单耗时可达数十秒直至 OOM（清单聚合维护机制见 [[8]](https://iceberg.apache.org/docs/latest/maintenance/)）；继而遇 S3 `503 SlowDown`：千卡并发拉取 `1.5 MiB` 碎文件瞬间冲高单前缀请求率、超出自动扩展前的初始承载水位（AWS S3 现行文档为每分区前缀至少 `11,000 GET/HEAD/s` 且自动扩展 [[11]](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)），扩展完成前大批返回 HTTP `503`。

值班 SRE 可查 Iceberg 的 Spark 隐藏元数据表（`.manifests` 与 `.files`，见 Iceberg Spark Queries 文档）快速完成碎片体检：

```sql
-- 1) 检查当前快照活跃 Manifest 清单数量（健康线 < 200，告警线 > 1,000）
SELECT count(*) AS manifest_cnt,
       round(sum(length) / 1048576.0, 2) AS total_manifest_mib
FROM prod_catalog.ai_corpus.web_raw.manifests;

-- 2) 检查数据文件与删除文件（content: 0=Data, 1=PositionDelete, 2=EqualityDelete）粒度分布
SELECT content,
       count(*) AS file_cnt,
       round(avg(file_size_in_bytes) / 1048576.0, 2) AS avg_mib,
       sum(CASE WHEN file_size_in_bytes < 33554432 THEN 1 ELSE 0 END) AS under_32mib_cnt
FROM prod_catalog.ai_corpus.web_raw.files
GROUP BY content;
```

一旦发现 `manifest_cnt` 破千、`avg_mib` 跌至个位数（如 `1.5 MiB`）或 `content = 1` 的 Position Delete 文件大量堆积，必须立即启动后台合并流水线，将其收敛至图中快照 `s12` 的稳态（目标文件 `512 MiB`，查询计划耗时压回 `< 0.5 s`）。

### 2.3 流式微批并发合并与孤儿文件清理：乐观并发 OCC 与 72 h 安全保留窗

治理千万级碎文件绝不能停掉上游 `60 s` 实时入湖链路。Iceberg 依靠快照级乐观并发控制（Optimistic Concurrency Control, OCC），让后台异步 Binpack 合并器与前台 Flink 写入器无锁并行运行 [[7]](https://iceberg.apache.org/spec/) [[8]](https://iceberg.apache.org/docs/latest/maintenance/)：

![流式微批写入与后台合并靠乐观并发和保留窗协同](assets/19-lakehouse-training-data/fig-05.svg)

完整的无锁协同与回收分两阶段：
1. **并发重写与 OCC 提交**：Flink 持续写出 `1.5 MiB` 碎文件并 CAS 提交 `s10 → s11`；后台合并器基于 `s10` 读取旧碎文件重写为 `512 MiB` 大文件，期间 Flink 又提交 `s11 → s12`。合并器提交 `s13` 时校验 `s10..s12` 未对被重写文件追加行级删除，即原子生效 `s13`（旧碎文件逻辑退役，仅保留供历史快照时间旅行读取）。
2. **快照过期与逾 `72 h` 孤儿清理**：先调 `expire_snapshots` 摘除超期快照，再调 `remove_orphan_files` 物理删除无主孤儿文件 [[8]](https://iceberg.apache.org/docs/latest/maintenance/) [[10]](https://iceberg.apache.org/docs/latest/spark-procedures/)。硬红线：`remove_orphan_files` 的 `older_than` 严禁小于 `72 h`——新文件先写对象存储、数小时后才随快照提交进 Manifest；若误设为 `1 h`，清理器会直接抹除在途长作业的未提交文件，导致提交后整表报 `FileNotFoundException`。

标准 Iceberg 定时维护 Spark SQL 存储过程如下 [[10]](https://iceberg.apache.org/docs/latest/spark-procedures/)：

```sql
-- 1) 按分区渐进执行 Binpack 合并，目标文件 512 MiB (536870912 B)，并消除关联 Position Delete
CALL prod_catalog.system.rewrite_data_files(
  table => 'ai_corpus.web_raw',
  strategy => 'binpack',
  where => 'dt >= current_date() - INTERVAL 2 DAYS',
  options => map(
    'target-file-size-bytes', '536870912',
    'min-input-files', '10',
    'partial-progress.enabled', 'true',
    'delete-file-threshold', '1'
  )
);

-- 2) 聚合碎片化的 Manifest 清单，将查询计划耗时压回 < 0.5 s
CALL prod_catalog.system.rewrite_manifests('ai_corpus.web_raw');

-- 3) 淘汰 7 天前历史快照，随后仅物理清理早于 72 h 安全窗的孤儿文件
CALL prod_catalog.system.expire_snapshots(
  table => 'ai_corpus.web_raw',
  older_than => current_timestamp() - INTERVAL 7 DAYS,
  retain_last => 10
);
CALL prod_catalog.system.remove_orphan_files(
  table => 'ai_corpus.web_raw',
  older_than => current_timestamp() - INTERVAL 72 HOURS
);
```

## 第 3 章 · 百 TB 级分布式语料清洗与 Shuffle：MinHash LSH 近似去重、Celeborn 推式聚合与流式背压

原始网页语料（如 CommonCrawl）中含有大量近似重复文本（转载新闻、爬虫镜像站、导航栏变体）：ACL 2022 测得 C4 与 RealNews 的近似重复样本分别占 `3.04%` 与 `13.63%` [[14]](https://aclanthology.org/2022.acl-long.577/)，而 FineWeb 对 `96` 份 CommonCrawl 快照按单份做 MinHash 去重将基础过滤后的约 `36 T` token 压至 `20 T`（全局跨快照去重在最旧快照上可删去高达 `90%`）[[15]](https://arxiv.org/abs/2406.17557)。直接喂入预训练不仅白烧算力，还会显著放大模型逐字背诵（Memorization）风险并压低评测泛化分 [[14]](https://aclanthology.org/2022.acl-long.577/)。而在 `100 TB` 规模上对百亿文档做全局近似去重，本质上是一场针对高基数分桶倾斜与跨万核网络/磁盘 Shuffle 放大的硬仗。

### 3.1 MinHash LSH 近似去重算术：128 维签名波段划分与召回阶跃拐点

两两计算百亿文档 `5-gram` Jaccard 相似度具 $`O(N^2)`$ 复杂度，物理上不可行。标准管线（如 FineWeb [[15]](https://arxiv.org/abs/2406.17557)）用 Broder MinHash [[12]](https://ieeexplore.ieee.org/document/666900) 结合 LSH [[13]](http://www.mmds.org/) 压至近线性：
1. 对每篇文档 `5-gram` 集合用 $`K`$ 个独立哈希取最小值（下文算例取常见的 $`K = 128`$；FineWeb 实际采用 `112` 个哈希、`14` 桶 × `8` 行 [[15]](https://arxiv.org/abs/2406.17557)），压成定长签名；单维相等概率等于真实 Jaccard 相似度 $`s`$。
2. 将 `128` 维切为 $`b`$ 个波段（Bands）、每波段 $`r`$ 行（$`b \times r = 128`$），以 `(band_id, band_hash)` 做 Shuffle Key；只要任一波段内 $`r`$ 行全相等，即落入同一候选桶裁剪。

设真实 Jaccard 相似度为 $`s \in [0, 1]`$，单波段全等概率为 $`s^r`$，进入同一候选桶概率遵循 S 型阶跃曲线 [[13]](http://www.mmds.org/)：

$$P_{\text{cand}}(s) = 1 - \left(1 - s^r\right)^b, \qquad s^* \approx \left(\frac{1}{b}\right)^{1/r}$$

固定 $`K = 128`$ 个哈希签名，对比 `(b=16, r=8)` 与 `(b=32, r=4)` 碰撞入桶概率：

![MinHash LSH 波段参数决定语料去重召回的陡峭拐点](assets/19-lakehouse-training-data/fig-07.svg)

| 真实 Jaccard 相似度 $`s`$ | `0.2` | `0.4` | `0.6` | `0.7` | `0.8` | `0.9` | `1.0` | 阶跃拐点 $`s^*`$ |
|---|---|---|---|---|---|---|---|---|
| `b=16, r=8` 入桶概率 | `0.0%` | `1.0%` | `23.7%` | `61.3%` | `94.7%` | `100.0%` | `100.0%` | `0.707` |
| `b=32, r=4` 入桶概率 | `5.0%` | `56.4%` | `98.8%` | `100.0%` | `100.0%` | `100.0%` | `100.0%` | `0.420` |

- **`b=16, r=8`** 将拐点定在 `0.707`：$`s=0.8`$ 捕获率达 `94.7%`，低相似文档对（$`s=0.4`$）误入率仅 `1.0%`，候选桶紧致可控。
- 误配 `b=32, r=4` 使每文档 Shuffle 记录翻倍，且拐点降至 `0.420`——海量 `s=0.4` 普通网页对以 `56.4%` 概率涌入同桶（$`s=0.2`$ 也有 `5.0%`），导致连通图边数百倍膨胀。

### 3.2 百 TB 洗牌退化与远端推式 Shuffle：从 1 亿随机小块到 Celeborn 万路顺序流

即便选对了 `b=16, r=8`，当 `100 TB` 中间签名与文档 ID 在 `10,000` Map × `10,000` Reduce 规模的 Spark 作业中执行全局分组时，传统引擎内置的拉式外部洗牌（Pull-Based External Shuffle）仍会撞上物理 I/O 瓶颈 [[16]](https://www.vldb.org/pvldb/vol13/p3382-shen.pdf) [[18]](https://www.cs.princeton.edu/~mfreed/docs/riffle-eurosys18.pdf)：

![远端推式 Shuffle 将 1 亿随机小块合并为万路顺序流](assets/19-lakehouse-training-data/fig-06.svg)

1. **本地盘 `1 亿` 随机小块寻道风暴**：传统拉式 Shuffle 下，每个 Mapper 按 `10,000` 个分区切块落本地盘，全集群产生 $`10,000 \times 10,000 = 10^8`$（`1 亿`）个小块，平均单块仅 $`100\text{ TB} / 10^8 = 1.0\text{ MB}`$。Reduce 并发拉取触发全盘随机寻道拥塞，频报 `FetchFailedException` 迫使上游 Stage 级联重算。
2. **模板页幂律热点压满单桶**：数百万份相同的“404 错误页”或隐私弹窗若未前置精确去重，会 `100%` 落入同一分桶。用 `tools/arith.py shard_hotspot` 复算 `10,000` 分片、`1,000,000` 键速率、`1,000 万` 键基数下幂律倾斜（`zipf_s = 1.2`）与均匀哈希（`zipf_s = 0.0`）的差距：

```bash
$ python3 tools/arith.py shard_hotspot 10000 1000000 1.2 10000000
mean 100.0 QPS/shard, hottest 185523.2 QPS/shard (1855.23x skew)
$ python3 tools/arith.py shard_hotspot 10000 1000000 0.0 10000000
mean 100.0 QPS/shard, hottest 142.9 QPS/shard (1.43x skew)
```

单一热桶高达均值 `1,855.23x`。治本须前置 URL + SHA256 精确去重并开启 Spark AQE 倾斜拆分 [[24]](https://spark.apache.org/docs/latest/sql-performance-tuning.html)，同时切换至 LinkedIn Magnet [[16]](https://www.vldb.org/pvldb/vol13/p3382-shen.pdf)、Meta Riffle [[18]](https://www.cs.princeton.edu/~mfreed/docs/riffle-eurosys18.pdf) / Cosco [[25]](https://web.archive.org/web/20230315022637/https://www.databricks.com/session/cosco-an-efficient-facebook-scale-shuffle-service) 或 Apache Celeborn [[17]](https://celeborn.apache.org/docs/latest/developers/overview/) 等远端合并/推式 Shuffle 服务——Mapper 按分区攒批网络推送至 Celeborn Worker 服务端实时合并追加，将 `1 亿` 个 `1.0 MB` 碎片收敛为 `10,000` 个顺序文件（每分区 `10 GB` 追加写），超限自动触发 Partition Split 且支持双副本免重算。

### 3.3 异构 CPU/GPU 流式清洗背压：Ray Data 内存硬限与算子解耦

多模态清洗常混排对象存储读取、CPU 图像解码与 GPU 打分推理。全量批处理物化 RGB 张量会令中间体积放大 `10x` 占满内存。Ray Data 采用分块流执行 [[19]](https://docs.ray.io/en/latest/data/internals.html)：CPU 解码与 GPU Actor 池并发流转受控块（`target_max_block_size = 128 MiB`）；当待消费队列逼近 `object_store_memory` 硬限时，调度器凭反压机制暂停派发上游读取任务，把峰值内存锁在常数窗口内。

## 第 4 章 · 样本级确定性可复现与断点续训：Feistel O(1) 置换、预取隔离与原子游标

万卡预训练中硬件中断属常态（Llama 3 在 `16,384` 张 H100 上 `54` 天经历 `419` 次意外中断，约每 `3` 小时恢复一次 [[23]](https://arxiv.org/abs/2407.21783)）。重启时加载器若不能快速对准下一批次，易引发前段样本重复导致的 Loss 尖刺或尾部高价值语料漏训。

### 4.1 十亿样本 O(1) 全局洗牌：为什么抛弃 `randperm` 改用广义 Feistel 网络

十亿样本（$`N = 10^9`$）下调用 `torch.randperm(N)` 生成 `int64` 数组单份即占 `7.45 GiB`，`8` 卡多进程经 Python 引用计数修改触发 `fork()` 写时拷贝后会吞噬数百 `GiB` 主存。工程上改用循环行走广义 Feistel 置换[[20]](https://web.cs.ucdavis.edu/~rogaway/papers/subset.pdf)：取最小 $`k`$ 使 $`2^{2k} \ge N`$，对下标高 $`k`$ 位与低 $`k`$ 位结合 `(seed, epoch)` 执行 `4` 轮可逆异或混淆，越界则原地继续迭代直至落回 $`[0, N)`$（期望 `< 4` 次）：

```python
import hashlib
import struct

def feistel_permute(idx: int, n: int, seed: int, epoch: int, rounds: int = 4) -> int:
    """O(1) 内存、严格双射无碰撞的全局样本置换：将逻辑步号 idx in [0, n) 映射至物理样本号."""
    if not (0 <= idx < n):
        raise ValueError(f"idx {idx} out of [0, {n})")
    if n == 1:
        return 0
    k = max(1, ((n - 1).bit_length() + 1) // 2)
    mask = (1 << k) - 1
    x = idx
    while True:
        left, right = (x >> k) & mask, x & mask
        for r in range(rounds):
            digest = hashlib.blake2b(
                struct.pack("<QQII", seed, epoch, r, right), digest_size=8
            ).digest()
            prf = struct.unpack("<Q", digest)[0] & mask
            left, right = right, left ^ prf
        x = (left << k) | right
        if x < n:
            return x
```

Feistel 结构在 $`[0, 2^{2k})`$ 上为严格双射，循环行走限制在 $`[0, N)`$ 上仍保持 `100%` 无碰撞双射——内存恒为 `O(1)`，微秒级即可快进到第 `42,000` 步。大文件块场景（如 MosaicML StreamingDataset [[6]](https://docs.mosaicml.com/projects/streaming/en/stable/)）常采用两级洗牌：先打乱分片顺序并划分到逻辑节点桶（Canonical Nodes）保顺序吞吐，再在桶内做局部样本洗牌；需要极低内存开销的全局映射时，可将外层置换替换为 Feistel 算法。

### 4.2 多进程异步预取隔离与 DCP 原子协同快照：在 `step=42,000` 续训零重零漏

断点续训极易踩中多进程预取队列（Prefetch Queue）污染游标陷阱：开启 `num_workers = 8, prefetch_factor = 4` 时，Worker 始终超前拉取多达 `32` 个批次驻留在 IPC 队列中；若保存拉取侧游标，重启就会漏训这 `32` 批样本。`StatefulDataLoader` [[21]](https://meta-pytorch.org/data/main/torchdata.stateful_dataloader.html) 与 `StreamingDataset` [[6]](https://docs.mosaicml.com/projects/streaming/en/stable/) 用消费端游标提交协议消除该问题：

![有状态加载器随权重原子落盘游标，续训零重训零漏训](assets/19-lakehouse-training-data/fig-08.svg)

1. **确定性置换与预取隔离**：Worker 按 `seed + epoch` 与 Feistel $`O(1)`$ 块映射异步拉取，IPC 队列残留批次不计入已提交游标，仅统计主循环实际消费步数。
2. **DCP 权重与游标同目录原子提交**：在 `step=42,000` 将模型分片、优化器与数据游标写入同一 `torch.distributed.checkpoint`（DCP）目录，由 DCP 在收尾阶段将临时 `.metadata.tmp` 原子重命名为 `.metadata` 提交生效 [[22]](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html)，避免权重与游标步数撕裂。
3. **配合全局偏移实现弹性变轨（`DP 128→96`）**：`StatefulDataLoader` 自身只聚合单 Rank 多 Worker 状态、不负责跨 Rank 重分片 [[21]](https://meta-pytorch.org/data/main/torchdata.stateful_dataloader.html)；要在 `DP 128→96` 缩容时直接衔接，须持久化全局已消费样本数 $`S_{\text{done}} = 42,000 \times B_{\text{global}}`$（或使用支持弹性重分片的 `StreamingDataset`），恢复时由各 Rank 按新并行度重算下标并快进衔接第 `42,001` 步，实现 `0` 重复样本 / `0` 遗漏：

```python
import torch.distributed.checkpoint as dcp
from torchdata.stateful_dataloader import StatefulDataLoader

loader = StatefulDataLoader(dataset, batch_size=micro_bs, num_workers=8, prefetch_factor=4)

# 保存点 (step = 42,000)：按 Rank 区分 DataLoader 键名防 DCP 跨 Rank 去重，同时记录全局已消费样本数供变轨重算
dl_key = f"dl_rank_{rank}"
state = {"model": model.state_dict(), "optim": optim.state_dict(), dl_key: loader.state_dict(), "step": 42000, "samples_done": 42000 * global_bs}
dcp.save(state, checkpoint_id="s3://ckpt-prod/run-09/step-00042000")

# 崩溃恢复：同拓扑直接按 Rank 恢复游标；若 DP 变轨则按 samples_done 重算各 Rank 起始下标
dcp.load(state, checkpoint_id="s3://ckpt-prod/run-09/step-00042000")
model.load_state_dict(state["model"])
loader.load_state_dict(state[dl_key])
```

## 第 5 章 · 典型故障场景复盘：孤儿清理误删、去重倾斜拥塞与续训样本漂移

### 5.1 【示意】Iceberg 孤儿清理窗口误设为 1 小时物理抹除在途合并文件场景

某语料湖团队为压缩对象存储成本，上线每小时调度的 `remove_orphan_files` 并将 `older_than` 设为 `INTERVAL 1 HOUR`（此为示意参数，机制见官方维护文档 [[8]](https://iceberg.apache.org/docs/latest/maintenance/)，官方默认保留 3 天）。当晚重写 `20 TiB` 分区的 `rewrite_data_files` 作业耗时 `2.5` 小时：第 `1` 小时落盘的新 `512 MiB` Parquet 文件尚未随快照提交进 Manifest，在第 `2` 小时被当作“超 `1` 小时无主孤儿”直接 `DELETE`。合并提交后读取端报 `FileNotFoundException`，执行 `rollback_to_snapshot` 回退至 `s10` 才止血（见 [DATA-05](./05-corruption-backup-pitr.md)）。生产 SQL 网关须拦截 `older_than < 72 h` 的清理调用。

### 5.2 【示意】百 TB 网页近似去重未剥离高频模板页触发拉式 Shuffle 单桶倾斜场景

某团队复现 CommonCrawl 百 `TB` 级 MinHash 去重管线时 [[14]](https://aclanthology.org/2022.acl-long.577/) [[15]](https://arxiv.org/abs/2406.17557)，跳过精确去重且误配 `b=32, r=4` 跑在本地拉式 Shuffle 上。数千万份相同拦截页涌入 `0.05%` 长尾 Reducer 触发 OOM，上亿个随机小块拉取占满本地 NVMe 并频报 `FetchFailedException` 级联重算，运行 `18` 小时无有效产出。改为“前置 SHA256 去重 + `b=16, r=8`（拐点 `0.707`）+ Celeborn 推式合并与大桶切分”[[17]](https://celeborn.apache.org/docs/latest/developers/overview/) 后，可在 `3.2` 小时内零重试完成。

### 5.3 【示意】千卡预训练高频中断下无状态加载器重复喂入前段语料场景

万卡训练每数小时即遇硬件重排 [[23]](https://arxiv.org/abs/2407.21783)。某千卡多模态预训练初期采用无状态流式加载器且未隔离预取队列；一周 `11` 次中断叠加一次 `DP 128→96` 缩容后，前段分片被重复喂入 `3` 次以上而中断点附近样本漏训，在 `step=42,000` 诱发梯度与 Loss 尖刺。接入 Feistel $`O(1)`$ 映射与 DCP 原子 `StatefulDataLoader` 游标后，变轨续训即可与无中断基准 Loss 曲线对齐。

## 第 6 章 · Runbook：数据湖仓小文件膨胀、Shuffle 拥塞与训练断流 12 步应急清单

收到 GPU 利用率下降（Data Stall）、Spark/Ray Driver OOM 或对象存储 `503 SlowDown` 告警时，先按下图四象限定界矩阵在 `3` 分钟内锁定瓶颈层，再逐项执行 12 步止血清单：

![训练语料与湖仓异常按计划耗时与读放大四象限定界](assets/19-lakehouse-training-data/fig-09.svg)

- [ ] **1. 区分计算等待与数据供给断流**：采训练循环日志中的 `data_time / step_time` 占比及节点网卡 `rx_bytes/s`。阈值：`data_time` 占比严格 `< 5%`，稳态 GPU 利用率 `> 95%`。动作：若网卡跑满但样本吞吐极低，转第 2–3 步查读放大；若启动前卡死在元数据枚举，转第 4–5 步查湖仓清单。
- [ ] **2. 排查 Parquet 多模态随机点查读放大**：用 `pyarrow.parquet.read_metadata` 核查目标文件是否包含图像/音视频大列及单页压缩前体积，比对物理拉取字节与有效样本载荷之比。阈值：随机抽样点查读放大应 `< 2.0x`（严禁出现 `> 50x` 乃至 `102x` 整页拉取）。动作：将需随机重采样的多模态语料转存为 `Lance`（`1.0x` 偏移直跳）或带本地 NVMe 缓存的 `MDS` 格式；纯固定顺序预训练转 `1 GB` WebDataset TAR。
- [ ] **3. 核查 Parquet 行组粒度与高基数过滤索引**：检查清洗底表平均行组大小与等值过滤列（`doc_id`、`sha256`）的 Bloom 配置。阈值：单行组 `128 MiB`–`512 MiB`，高基数检索列开启 `1%` 误判率 Bloom 过滤器（`9.59 bits/key`）。动作：重写小行组碎片文件并在写入参数启用 `parquet.bloom.filter.enabled#<col>=true`。
- [ ] **4. 体检 Iceberg 活跃快照的 Manifest 清单膨胀度**：执行 `SELECT count(*) FROM <table>.manifests`。阈值：单快照 Manifest 数量 `< 200`，查询计划与分片枚举耗时 `< 1 s`（最优 `< 0.5 s`）；若堆积达数千（如 `4,800` 个）且计划卡死 `> 30 s`（如 `32 s+`），立判清单膨胀。动作：立即执行 `CALL system.rewrite_manifests('<table>')` 聚合清单。
- [ ] **5. 治理流式微批碎数据文件与 Position Delete 堆积**：查询 `SELECT content, count(*), avg(file_size_in_bytes)/1048576 FROM <table>.files GROUP BY content`。阈值：数据文件均值在 `256 MiB`–`512 MiB`，`< 32 MiB` 碎文件占比 `< 10%`。动作：上游 Flink 入湖前加按分区键 `keyBy/distributeBy` 并将 Checkpoint 放宽至 `3–5 min`；后台按最近分区滚动跑 `rewrite_data_files`（`binpack` 至 `512 MiB`）。
- [ ] **6. 严守 `72 h` 孤儿清理安全保留窗**：审计所有定时调度的 `remove_orphan_files` 与 `expire_snapshots` 参数。阈值：`remove_orphan_files` 的 `older_than` 必须 `>= 72 h`。动作：立即熔断任何 `< 24 h` 的激进清理脚本；若已发生误删报错，立即执行 `CALL system.rollback_to_snapshot('<table>', <last_healthy_snap_id>)` 止血。
- [ ] **7. 消除对象存储单前缀 `503 SlowDown` 限流**：监控网关 HTTP `503` 比例与每前缀 `GET/PUT` QPS（见 [DATA-18](./18-object-storage-ec-cache.md)）。阈值：`503` 错误率 `= 0%`。动作：开启 Iceberg `write.object-storage.enabled=true`（注入哈希前缀打散路径），合并小文件并在训练侧启用本地 NVMe 分片缓存预热。
- [ ] **8. 校准 MinHash LSH 波段参数防候选桶爆炸**：核查近似去重管线的 `(b, r)` 配置与单桶最大文档数。阈值：拐点 $`(1/b)^{1/r}`$ 落在 `0.70–0.80`（推荐 `b=16, r=8`，拐点 `0.707`），单桶文档上限 `< 100,000`。动作：严禁误配低拐点 `b=32, r=4`；在 LSH 前置 SHA256 精确哈希去重剥离百万级相同模板页，并对超大黑洞桶设置度数截断保护。
- [ ] **9. 切换百 TB 洗牌至远端推式 Shuffle（Celeborn）**：检查大规模清洗作业 Shuffle Stage 的平均块大小与 `FetchFailedException` 次数。阈值：杜绝单块 `< 2 MB` 的亿级本地盘随机拉取，Stage 重算次数 `= 0`。动作：启用 Apache Celeborn 推式合并（开启大分区自动 `Partition Split`）与 Spark AQE `coalescePartitions` / `skewJoin`。
- [ ] **10. 收紧异构流式清洗内存硬限与背压**：在 Ray Data 混排管线监控 `ray memory --stats-only` 的 Plasma 对象存储使用率。阈值：对象存储占用率 `< 80%`，零磁盘 Spill 抖动。动作：锁定 `DataContext.target_max_block_size = 128 MiB` 并配置消费端 GPU Actor 并发配比，让流式背压在源头限速读取。
- [ ] **11. 替换全量内存下标数组为 $`O(1)`$ 确定性置换**：检查训练节点主存 RSS 是否在每个 Epoch 切换时阶跃上升。阈值：洗牌索引结构单进程内存开销 `< 10 MiB`（避免对亿级样本调 `torch.randperm`）。动作：改用基于 `(seed, epoch)` 的广义 Feistel $`O(1)`$ 双射置换算术定位样本。
- [ ] **12. 验证权重与数据游标同目录原子续训对齐**：每次上线新训练框架前注入一次强制重启与变轨（如 `DP 128→96`）混沌演练，打印恢复前最后 `3` 步与恢复后前 `3` 步的全局 `sample_id` 列表。阈值：恢复快进耗时 `< 1 s`，崩溃点（如 `step=42,000` 与 `42,001`）前后样本集合交集为 `0` 且并集与不中断基准 `100%` 一致。动作：接入 `StatefulDataLoader`（跨 Rank 按 `dl_rank_<rank>` 区分键名防 DCP 去重，弹性变轨场景同时持久化全局已消费样本数并配合支持重分片的数据集）纳入 DCP 同一 Checkpoint 目录提交。

## 延伸阅读

- 📎 [DATA-01｜存储引擎｜B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性契约与写放大](./01-btree-lsm-wal.md) 与 [DATA-03｜存储引擎｜后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md)：对比单机 LSM-Tree SSTable 分层 Compaction 与数据湖 Iceberg Binpack 小文件合并在读写放大与空间回收上的同构算术。
- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md)：结合端到端校验和与时间点快照回滚，设计百 PB 语料湖的防误删护栏与恢复演练。
- 📎 [DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md)：深入本篇下层的对象存储 RS 纠删码条带、前缀请求限流机理与分布式训练缓存预热拓扑。
- 📎 [DATA-20｜AI 数据底座｜向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池](./20-vector-db-kv-store.md)：从离线训练语料供给走向在线 RAG 向量检索索引（Lance/Milvus/Qdrant）与大模型推理分布式 KV 缓存池。

## 参考文献

[1] Apache Parquet Documentation. Parquet File Format (2024) [https://parquet.apache.org/docs/file-format/](https://parquet.apache.org/docs/file-format/)

[2] Sergey Melnik, Andrey Gubarev et al. Dremel: Interactive Analysis of Web-Scale Datasets (PVLDB, Vol. 3, No. 1, 2010) [https://research.google/pubs/dremel-interactive-analysis-of-web-scale-datasets/](https://research.google/pubs/dremel-interactive-analysis-of-web-scale-datasets/)

[3] Apache Parquet Documentation. Parquet Bloom Filter Specification (2024) [https://parquet.apache.org/docs/file-format/bloomfilter/](https://parquet.apache.org/docs/file-format/bloomfilter/)

[4] Alex Aizman, Gavin Maltby & Thomas Breuel. High Performance I/O For Large Scale Deep Learning (IEEE Big Data, 2019) [https://arxiv.org/abs/2001.01858](https://arxiv.org/abs/2001.01858)

[5] Lance Project. Lance File Format Specification (2024) [https://lance.org/format/file/](https://lance.org/format/file/)

[6] MosaicML Documentation. StreamingDataset Documentation (2024) [https://docs.mosaicml.com/projects/streaming/en/stable/](https://docs.mosaicml.com/projects/streaming/en/stable/)

[7] Apache Iceberg Documentation. Iceberg Table Spec (2024) [https://iceberg.apache.org/spec/](https://iceberg.apache.org/spec/)

[8] Apache Iceberg Documentation. Table Maintenance (2024) [https://iceberg.apache.org/docs/latest/maintenance/](https://iceberg.apache.org/docs/latest/maintenance/)

[9] Michael Armbrust, Ali Ghodsi, Reynold Xin & Matei Zaharia. Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics (CIDR, 2021) [https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf)

[10] Apache Iceberg Documentation. Spark Procedures (2024) [https://iceberg.apache.org/docs/latest/spark-procedures/](https://iceberg.apache.org/docs/latest/spark-procedures/)

[11] Amazon Web Services. Best Practices Design Patterns: Optimizing Amazon S3 Performance (2024) [https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)

[12] Andrei Z. Broder. On the Resemblance and Containment of Documents (IEEE Compression and Complexity of Sequences, 1997) [https://ieeexplore.ieee.org/document/666900](https://ieeexplore.ieee.org/document/666900)

[13] Jure Leskovec, Anand Rajaraman & Jeffrey D. Ullman. Mining of Massive Datasets (Cambridge University Press, 3rd Ed., 2020) [http://www.mmds.org/](http://www.mmds.org/)

[14] Katherine Lee, Daphne Ippolito et al. Deduplicating Training Data Makes Language Models Better (ACL, 2022) [https://aclanthology.org/2022.acl-long.577/](https://aclanthology.org/2022.acl-long.577/)

[15] Guilherme Penedo, Hynek Kydlíček et al. The FineWeb Datasets: Decanting the Web for the Finest Text Data at Scale (NeurIPS Datasets and Benchmarks, 2024) [https://arxiv.org/abs/2406.17557](https://arxiv.org/abs/2406.17557)

[16] Min Shen, Ye Zhou & Chandni Singh. Magnet: Push-Based Shuffle Service for Large-Scale Data Processing (PVLDB, Vol. 13, No. 12, 2020) [https://www.vldb.org/pvldb/vol13/p3382-shen.pdf](https://www.vldb.org/pvldb/vol13/p3382-shen.pdf)

[17] Apache Celeborn Documentation. Apache Celeborn Overview (2024) [https://celeborn.apache.org/docs/latest/developers/overview/](https://celeborn.apache.org/docs/latest/developers/overview/)

[18] Haoyu Zhang, Brian Cho, Ergin Seyfe, Avery Ching & Michael J. Freedman. Riffle: Optimized Shuffle Service for Large-Scale Data Analytics (ACM EuroSys, 2018) [https://www.cs.princeton.edu/~mfreed/docs/riffle-eurosys18.pdf](https://www.cs.princeton.edu/~mfreed/docs/riffle-eurosys18.pdf)

[19] Ray Documentation. Ray Data Internals (2024) [https://docs.ray.io/en/latest/data/internals.html](https://docs.ray.io/en/latest/data/internals.html)

[20] John Black & Phillip Rogaway. Ciphers with Arbitrary Finite Domains (CT-RSA, LNCS Vol. 2271, 2002) [https://web.cs.ucdavis.edu/~rogaway/papers/subset.pdf](https://web.cs.ucdavis.edu/~rogaway/papers/subset.pdf)

[21] PyTorch TorchData Documentation. `torchdata.stateful_dataloader` Reference (2024) [https://meta-pytorch.org/data/main/torchdata.stateful_dataloader.html](https://meta-pytorch.org/data/main/torchdata.stateful_dataloader.html)

[22] PyTorch Contributors. `torch.distributed.checkpoint` Documentation (2024) [https://docs.pytorch.org/docs/stable/distributed.checkpoint.html](https://docs.pytorch.org/docs/stable/distributed.checkpoint.html)

[23] Aaron Grattafiori, Abhimanyu Dubey et al. The Llama 3 Herd of Models (arXiv, 2024) [https://arxiv.org/abs/2407.21783](https://arxiv.org/abs/2407.21783)

[24] Apache Spark Documentation. Performance Tuning and Adaptive Query Execution (2024) [https://spark.apache.org/docs/latest/sql-performance-tuning.html](https://spark.apache.org/docs/latest/sql-performance-tuning.html)

[25] Brian Cho & Dmitry Borovsky. Cosco: An Efficient Facebook-Scale Shuffle Service (Spark + AI Summit, 2019) [https://web.archive.org/web/20230315022637/https://www.databricks.com/session/cosco-an-efficient-facebook-scale-shuffle-service](https://web.archive.org/web/20230315022637/https://www.databricks.com/session/cosco-an-efficient-facebook-scale-shuffle-service)

---

上一篇：[DATA-18｜AI 数据底座｜超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md) · [目录](./README.md) · 下一篇：[DATA-20｜AI 数据底座｜向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池](./20-vector-db-kv-store.md)