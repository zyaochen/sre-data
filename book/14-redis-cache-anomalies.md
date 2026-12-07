# DATA-14｜缓存与流存储｜内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移

> **一句话**：把热数据放进亚毫秒级内存缓存并不会天然获得高可用——Redis 与 Valkey 的内存状态机修改始终锚定在单线程事件循环上，一条百万字段 `HGETALL`、一个 `500,000 QPS` 极热单键、一次命中率从 `99.5%` 跌至 `95%` 的集中过期，或开启 `2 MiB` 透明大页下的一轮 `BGSAVE` `fork()` 写时拷贝，都可能在数秒内阻塞缓存集群或将后端关系数据库回源流量放大十倍。
>
> 🎯 **这篇文档解决什么问题**：内存缓存生产运行中常见的四类高危故障往往在流量高峰叠加出现——客户端塞入百万字段 Hash 或 `5 MiB` 大 String，同步遍历与 `DEL` 将微秒级主线程拖入百毫秒停顿，即便开启 `io-threads 4` 也无济于事；`100` 分片集群整体 CPU 不足 `5%`，单个 `500,000 QPS` 热键却把承载分片单核推到 `100%`；随机 ID 穿透、极热键到期击穿或大批 `TTL` 同秒失效雪崩，令源库承受 `10.00` 倍回源洪峰；未关透明大页（THP）导致 `32 GiB` 实例在 `60 s` 快照期内存翻倍至 `64.00 GiB` OOM，以及 `16384` 槽在线迁移在 `MIGRATE` `64 MiB` 大键时同步阻塞源目双主核 `95 ms`。本篇从内核结构、网络与内存算术到协议护栏逐层拆解，给出可复算防线与止血规程。
>
> 使用方式：第 1 章拆解单线程事件循环与 I/O 多线程边界、`lazyfree` 异步释放及大/热 Key 四层防线；第 2 章定界穿透、击穿、雪崩机理并用 `arith.py bloom` 复算亿级键布隆内存；第 3 章用 `arith.py cache_miss` 推导源库十倍放大曲线，拆解 `Singleflight` + 分布式租约锁与回源熔断；第 4 章用 `arith.py redis_cow` 复算 `fork()` 写时拷贝膨胀与 `16384` 槽迁移阻塞；第 5 章复盘 Meta、GitLab、GitHub 与 Discord 案例与故障报告。线上告警请直翻第 6 章执行 12 步排障清单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **Redis 6.0+ / Valkey 8.0 的 I/O 多线程仅并行化 Socket 收发与协议解析，内存字典变更仍在主线程严格串行**。哪怕开启 `io-threads 4` 跑出 `300,000+ QPS`，只要主线程遇上 `O(N)` 全量读取（百万字段 `HGETALL` `420,000 μs`）、同步 `DEL`（`180,000 μs`）、慢 Lua 或慢盘 `fsync`，全实例连接都会在同一入口排队超时 [[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/) [[11]](https://github.com/valkey-io/valkey/blob/8.0/00-RELEASENOTES)。
- **大 Key 治理准则是「拆桶分页 + 全链路 `lazyfree`」，极热 Key 准则是「多副本加盐 + 客户端本地 `L1`」**。单个 `5 MiB` 大 String 仅 `250 QPS` 即占满 `10 Gbps` 网卡，宜控制 String `<= 10 KiB`、集合 `<= 5,000` 项，用 `UNLINK` 将释放耗时从 `180 ms` 压至 `15 μs` [[10]](https://redis.io/docs/latest/develop/reference/eviction/) [[12]](https://antirez.com/news/93)；超过单核上限的 `500,000 QPS` 极热读宜靠 `key#0..15` 副本加盐或进程内 `TinyLFU` 配合 `RESP3 CLIENT TRACKING` 就地吸收 [[8]](https://dl.acm.org/doi/10.1145/3149371) [[9]](https://redis.io/docs/latest/develop/reference/client-side-caching/)。
- **穿透、击穿与雪崩成因不同，命中率从 `99.5%` 跌至 `95.0%` 即可把源库 QPS 放大 `10.00` 倍**。防随机空查穿透靠布隆过滤器（`1` 亿键 `1%` 误判率仅占 `114.3 MiB`）与 `30–60 s` 空值短缓存 [[5]](https://dl.acm.org/doi/10.1145/362686.362692)；防极热键击穿靠进程内 `Singleflight` 叠加互斥租约锁收敛为全局 `1` 次回源 [[4]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) [[13]](https://pkg.go.dev/golang.org/x/sync/singleflight)；防雪崩靠 `10%–20%` 随机 `TTL` 抖动（`5` 倍窗口可将源库峰值压回 `2.80` 倍）与回源令牌桶熔断 [[6]](https://www.usenix.org/conference/osdi20/presentation/yang)。
- **在 Linux 5.8 之前的内核上开启 `2 MiB` 透明大页（THP），按整页写时拷贝模型推算，`32 GiB` 实例在 `BGSAVE` 期间仅 `5,000 ops/s` 写入就 `100.0%` 标脏翻倍至 `64.00 GiB` OOM**。关闭 THP 切回标准 `4 KiB` 页后，即便承受 `50,000 ops/s` 随机写，`60 s` 快照期仅标脏 `30.1%` 页（CoW `+9.62 GiB`，峰值 RSS `41.62 GiB`）[[2]](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) [[16]](https://docs.kernel.org/admin-guide/mm/transhuge.html)；AWS ElastiCache 建议把 `reserved-memory-percent` 设为 `25%` 为后台写留内存 [[17]](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/BestPractices.BGSAVE.html)，本文另建议单实例数据集 `<= 25 GiB`、预留 `30%–35%`。
- **Redis Cluster 原生 `16384` 槽迁移按单键同步序列化，遇 `64 MiB` 大键会同时阻塞源分片与目标分片 `95 ms`**。扩缩容前须拆解大键或采用流式快照/增量槽迁移，集群规模控制在官方规范建议的约 `1000` 节点以内，规模越大 Gossip 心跳占用的 CPU 与东西向带宽越多 [[23]](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)。

本文聚焦全书四个数据维度中的吞吐与放大（单核慢指令排队、回源十倍负载放大、`fork()` CoW 内存放大）与分片与恢复（热键倾斜打散、`16384` 槽在线迁移、主从全量重同步风暴），联动数据库连接池保护（见 [DATA-04](./04-pool-slowquery-overload.md)）、静态与动态分片路由（见 [DATA-11](./11-sharding-online-ddl.md)、[DATA-12](./12-newsql-distributed-sql.md)）及异地多活单元化与跨地域对账（见 [DATA-13](./13-multi-region-data-reconcile.md)），并为下一篇缓存与数据库双写一致性及租约失效护栏（见 [DATA-15](./15-cache-db-consistency.md)）奠定高可用运行时底座。

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 单线程阻塞与大热键治理 | 开启 I/O 多线程为何仍毛刺？单热键如何打满单核？ | `aeEventLoop`、`bio` 异步释放、四层消峰架构 | `SLOWLOG`、`UNLINK`、`CLIENT TRACKING` |
| 第 2 章 · 失效定界与防穿透工程 | 恶意随机 ID 如何绕过缓存直击磁盘？布隆占多少内存？ | 穿透/击穿/雪崩定界、`arith.py bloom` | `BF.RESERVE`、`30–60 s` 空值缓存、Cuckoo |
| 第 3 章 · 击穿合并与防雪崩算术 | 命中率掉 `4.5%` 为何压垮源库？万级并发如何变 `1` 次回源？ | `arith.py cache_miss`、`Singleflight` + 租约锁 | 随机 `TTL`、`SET NX PX`、回源令牌桶熔断 |
| 第 4 章 · `fork` CoW 与在线迁槽 | 为何凌晨 `BGSAVE` 突发 OOM？迁槽为何报超时断联？ | `arith.py redis_cow`、THP 页表机制、`MIGRATE` | 禁 `THP`、留 `35%` 内存、清理大键再迁槽 |
| 第 5–6 章 · 案例复盘与 Runbook | 线上 P99 升高或回源告警前 `5` 分钟如何止血？ | Meta / GitLab / GitHub 复盘、12 步四路定界树 | `LATENCY DOCTOR`、`--hotkeys`、`INFO memory` |

## 第 1 章 · 单线程事件循环、大 Key 阻塞与热 Key 倾斜治理：I/O 多线程边界、`UNLINK` 异步摘除与客户端 L1 消峰

内存缓存稳态响应处于百微秒量级，一旦单条命令越过亚毫秒预算或单键流量突破单核物理天花板，局部毛刺会立刻演变为全调用链雪崩 [[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/) [[6]](https://www.usenix.org/conference/osdi20/presentation/yang)。

### 1.1 事件循环解剖：为什么开启 `io-threads 4` 依然救不了慢命令与系统调用卡顿

Redis 采用 `aeEventLoop` 单线程 Reactor 模型（封装 `epoll_wait` / `kqueue`），将哈希查找、跳表更新与过期淘汰收敛在单核无锁内存中执行 [[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)。万兆网卡普及后，单核超 `60%` CPU 消耗在 `read()` / `write()` 拷贝与 RESP 协议解析上；Redis 6.0+ 引入多线程 I/O，Redis 7.2 与 Valkey 8.0 [[11]](https://github.com/valkey-io/valkey/blob/8.0/00-RELEASENOTES) 进一步增强了异步收发调度，但并发边界严格受限：

![Redis I/O 多线程仅卸载收发包，命令执行一旦阻塞仍卡死全核](assets/14-redis-cache-anomalies/fig-01.svg)

如图 1 所示，实例内部由四级阶段串联：
1. **并发连接接入**：万级客户端长连接由内核 `epoll_wait` 多路复用监听就绪事件。
2. **I/O 读写线程池**：开启 `io-threads 4` 与 `io-threads-do-reads yes` 后，I/O 线程并行读取 Socket 并解析 RESP 请求，命令执行后再并行写回包，分担大流量 Socket 写。
3. **单线程串行入口**：解析后的命令队列仍汇入唯一的主线程执行器逐条修改内存状态机。无论是 `O(N)` 慢命令、长 Lua 脚本、同步 `DEL`，还是主线程触发的系统调用阻塞（`fork` 拷页表、慢盘 `write`），只要主线程卡住 $`\Delta t`$ 毫秒，全实例吞吐暂时归零 [[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)。
4. **`bio` 异步卸载池**：独立后台线程队列（`bio_close_file`、`bio_aof_fsync`、`bio_lazy_free`）承接句柄关闭、`everysec` `fsync` 刷盘与 `UNLINK` 惰性内存回收 [[12]](https://antirez.com/news/93)。

排障推论很直接：仅看宿主机 `32` 核总 CPU 利用率容易漏判；只要 `top -H -p <pid>` 中 `redis-server` 主线程单核触及 `100%` 或陷入 `D` 态，该分片即处于阻塞状态。

### 1.2 大 Key 物理解剖：编码退化、跨越 `5` 个数量级的阻塞耗时与 `lazyfree` 全链路卸载

常见的工程规范（多为云厂商与团队开发规范，Redis 官方没有统一定义）把 String `> 10 KiB`（高危 `1 MiB`）或集合/哈希元素 `> 5,000` 项（高危 `100,000` 项）视为大 Key，本文沿用这组经验阈值。大 Key 从内存编码、主线程耗时与网卡带宽三路发起冲击：

第一，紧凑编码不可逆膨胀。Redis 7.0+ 小型 Hash / ZSet 采用连续内存编码 `listpack`（默认 `hash-max-listpack-entries 512`、单值 `<= 64 B`）；一旦塞入第 `513` 个字段即退化为 `hashtable`（`dict`），每个节点背负 `dictEntry` 指针与 `robj` / `sds` 头，内存放大 `2–4` 倍且释放时需逐个遍历回收离散堆块 [[10]](https://redis.io/docs/latest/develop/reference/eviction/) [[12]](https://antirez.com/news/93)。

第二，同步读写与释放将微秒级主线程拖入百毫秒停顿。以在线慢查询红线 `1,000 μs`（`1 ms`）为标尺，下面是按机制估算的示意量级（不是实测基准，实际耗时随硬件、编码和元素大小变化；antirez 给出的公开量级是含 `5,000 万` 个对象的键 DEL 会阻塞数秒），横跨 `5` 个数量级：

![百万字段大 Key 同步遍历或删除可将微秒级主线程拖入百毫秒冻结](assets/14-redis-cache-anomalies/fig-02.svg)

如图 2 所示（对数轴）：
- **`GET 256 B` 普通小键**：`2 μs`，稳态亚毫秒基线。
- **`UNLINK 100 万字段 Hash`**：`15 μs`，主线程仅 `O(1)` 摘除全局字典指针并推入 `bio` 异步队列 [[12]](https://antirez.com/news/93)。
- **`GET 5 MiB` 大 String**：`850 μs`，虽低于 `1,000 μs` 易漏过 `SLOWLOG`，但仅 `250 QPS`（$`250 \times 5\text{ MiB} \times 8 \approx 10.49\text{ Gbps}`$）即占满 `10 Gbps` 网卡。
- **`MIGRATE 64 MiB` 大键迁槽**：`95,000 μs`（`95 ms`），序列化恢复期间同步阻塞源目双分片 [[23]](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)。
- **`DEL 100 万字段 Hash`**：`180,000 μs`（`180 ms`），主线程同步逐个 `free` 百万节点 [[12]](https://antirez.com/news/93)。
- **`HGETALL 100 万字段 Hash`**：`420,000 μs`（`420 ms`），全表扫描加拼装输出缓冲区，在 `100,000 QPS` 入口流量下积压 `42,000` 个超时请求。

第三，`lazyfree` 四项开关宜全部开启。Redis 中被动过期、内存驱逐与隐式覆盖默认仍走同步释放，`redis.conf` 可统一改为异步（Valkey 8.0 起这四项默认已是 `yes`） [[10]](https://redis.io/docs/latest/develop/reference/eviction/) [[12]](https://antirez.com/news/93)：

```conf
lazyfree-lazy-eviction yes    # maxmemory 驱逐走 bio 异步释放
lazyfree-lazy-expire yes      # TTL 过期清理走 bio 异步释放
lazyfree-lazy-server-del yes  # RENAME 等隐式覆盖旧键走异步释放
replica-lazy-flush yes        # 从库全量同步清空旧库走异步释放
```

### 1.3 `500,000 QPS` 热 Key 倾斜算术与四层消峰防线：拆桶加盐、`CLIENT TRACKING` 与旁路 Top-K

假设 `100` 分片集群承载总流量 `1,000,000 QPS`，均匀分布时每分片仅 `10,000 QPS`（CPU 约 `5%`）；若突发单个 `500,000 QPS` 热键，因 `CRC16(key) mod 16384` 映射至唯一槽位，流量将 `100%` 砸向单一分片把单核顶满 `100%` [[3]](https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/) [[6]](https://www.usenix.org/conference/osdi20/presentation/yang)。用 `tools/arith.py shard_hotspot` 复算强幂律倾斜（$`s = 1.2`$）：

```bash
$ python3 tools/arith.py shard_hotspot 100 1000000 1.2 100000
mean 10000.0 QPS/shard, hottest 204438.5 QPS/shard (20.44x skew)
```

盲目增加分片数无法拆散单键热点，必须建立从应用堆内到旁路观测的四层消峰防线：

![大 Key 与 500,000 QPS 热 Key 靠拆分加盐与客户端 L1 逐层消峰](assets/14-redis-cache-anomalies/fig-03.svg)

如图 3 所示：
1. **客户端本地 `L1`（吸收极热读）**：在应用进程内挂载 `TinyLFU` 本地缓存（Caffeine / Ristretto [[8]](https://dl.acm.org/doi/10.1145/3149371)），由百台实例内存并发就地消化 `500,000 QPS`；配合 Redis 6.0+ `CLIENT TRACKING`（`RESP3` `BCAST` 前缀广播模式毫秒级推送失效帧 [[9]](https://redis.io/docs/latest/develop/reference/client-side-caching/)）与 `2–5 s` 短 `TTL` 硬兜底防失联陈旧读。
2. **分桶与加盐层（打散单槽热点）**：写入热键时扇出 `16` 份无 Hash Tag 后缀副本 `key#0..15` 摊至 `16` 分片，随机挑副本读使单分片负载降 `16` 倍；`100` 万字段大 Hash 按字段哈希拆 `1,000` 桶，遍历强制改用 `HSCAN` 游标分页（每次 `100` 项）。
3. **Redis 分片层（`100` 分片池护栏）**：严守 String `<= 10 KiB`（超限压缩或拆分存储）、集合 `<= 5,000` 项与 `lazyfree` 四项全开。
4. **旁路观测护栏（秒级定位倾斜）**：严禁在线对主库跑 `KEYS *` 或高频 `MONITOR` [[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)。大键在从库低速抽样巡检：
   ```bash
   $ redis-cli -h 10.0.4.12 -p 6379 --bigkeys -i 0.01
   $ redis-cli -h 10.0.4.12 -p 6379 MEMORY USAGE user:profile:88412 SAMPLES 5
   (integer) 148291040
   ```
   热键一方面在 `allkeys-lfu` 策略下用 `OBJECT FREQ` / `--hotkeys` 读取对数频次 [[10]](https://redis.io/docs/latest/develop/reference/eviction/)，另一方面由旁路网卡抓包运行 `Count-Min Sketch` 流摘要 [[15]](https://doi.org/10.1016/j.jalgor.2003.12.001) 秒级识别 Top-K 并自动推送至客户端 `L1`。

## 第 2 章 · 缓存失效三类风暴定界与防穿透工程：恶意空查拦截、最优布隆过滤器算术与空值短缓存

后端数据库的连接池与磁盘 IOPS 通常仅按承载总流量 `0.5%–2%` 的未命中率规划（见 [DATA-04](./04-pool-slowquery-overload.md)）。「穿透」「击穿」「雪崩」三类失灵的请求分布与止血原语彼此正交，混淆成因会导致防线失灵 [[4]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)。

### 2.1 穿透、击穿与雪崩三类缓存失灵机制严格定界

![穿透、击穿与雪崩故障成因迥异，防线必须按请求特征对号入座](assets/14-redis-cache-anomalies/fig-04.svg)

如图 4 所示，工程防线须按请求特征精准匹配：
1. **① 缓存穿透（查缓存与源库均不存在的键）**：爬虫随机遍历 ID 或脏参数回放，缓存与源库均返回空，每秒数万请求 `100%` 直穿磁盘洗空缓冲池 [[5]](https://dl.acm.org/doi/10.1145/362686.362692) [[6]](https://www.usenix.org/conference/osdi20/presentation/yang)。防线：布隆过滤（`1` 亿键 `1%` 误判率仅占 `114.3 MiB`）+ 空值缓存（空值 `TTL` `30–60 s`）。
2. **② 缓存击穿（单个极热键在同毫秒到期）**：平时承载 `100,000 QPS` 的真实热键 `TTL` 归零瞬间，万级并发同时 Miss 触发惊群压垮源库行锁与连接池 [[4]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) [[14]](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf)。防线：进程内 `Singleflight` + 分布式租约锁（互斥租约 `3,000 ms`，收敛回源至全局 `1` 次）+ 核心热键物理不设过期后台刷新。
3. **③ 缓存雪崩（大批键同秒过期或集群宕机）**：固定 `TTL` 批量预热键同时到期或机房掉电，命中率哪怕仅从 `99.5% → 95%`，源库负载也会瞬间放大 `10.00` 倍。防线：写入附加 `10%–20%` `TTL` 抖动（`5` 倍窗口抖动可将源库峰值压回 `2.80` 倍）+ 回源令牌桶限流与熔断。

### 2.2 最优布隆过滤器（Bloom Filter）空间推导与 `arith.py bloom` 复算

若攻击者每秒构造互不重复的随机 `64 bit` ID，单纯「查空写空键」会在数分钟内塞爆 `maxmemory` 驱逐真实热数据。布隆过滤器 [[5]](https://dl.acm.org/doi/10.1145/362686.362692) 将源库全部 $`n`$ 个真实主键用 $`k`$ 个哈希函数映射进 $`m`$ 比特位图：查询时只要任意一位为 `0`，即 `100%` 判定源库不存在并直接拦截。设每键比特数 $`b = m/n`$，插入 $`n`$ 键后某位仍为 `0` 的概率 $`p_0 \approx e^{-k/b}`$，假阳性误判率 $`\varepsilon \approx (1 - e^{-k/b})^k`$。对 $`k`$ 求极值得最优哈希数与最小每键比特数：

$$b = \frac{m}{n} = -\frac{\ln \varepsilon}{(\ln 2)^2} \approx -2.0814 \ln \varepsilon, \qquad k_{\text{opt}} = \text{round}(b \ln 2)$$

用 `tools/arith.py bloom` 复算 `1` 亿（`100,000,000`） 键在 `1%` 与 `0.1%` 误判率下的开销：

```bash
$ python3 tools/arith.py bloom 100000000 0.01
9.59 bits/key, k=7 hashes, 114.3 MiB, actual FP 1.004%
$ python3 tools/arith.py bloom 100000000 0.001
14.38 bits/key, k=10 hashes, 171.4 MiB, actual FP 0.100%
```

存 `1` 亿主键若用 Redis Set 需 `6.5–8.0 GiB`，而 `1%` 误判率布隆仅需 `9.59 bits/key`、`k = 7` 次哈希，总内存 `114.3 MiB` 即可挡掉 `99%` 随机穿透。

### 2.3 空值短缓存协同、分片布隆桶与 Cuckoo Filter 动态删除

工程落地须补齐三环：
1. **布隆 + 空值短缓存联动**：对漏过布隆 `1.004%` 假阳性的定点重放 ID，查库为空后写入带特殊标记 `"\x00NULL"` 的空值短缓存（`TTL` `30–60 s`） [[6]](https://www.usenix.org/conference/osdi20/presentation/yang)，后续新建该 ID 时通过写事务或 CDC 主动 `UNLINK`（见 [DATA-15](./15-cache-db-consistency.md)）。
2. **避免单键大位图热点**：`114.3 MiB` 可直接作为只读镜像加载进各应用实例堆内存（`0` 网络 RTT 拦截），或在 Redis Cluster 按哈希拆为 `64` 个子桶（每桶约 `156` 万键、理论位图约 `1.79 MiB`；下面按 `160` 万容量预留约 `1.83 MiB`）：
   ```bash
   $ redis-cli -c BF.RESERVE bf:users:00 0.01 1600000 NONSCALING
   OK
   $ redis-cli -c BF.EXISTS bf:users:00 999999999
   (integer) 0
   ```
3. **支持物理删除**：标准布隆置 `0` 会误伤其他键，高频删号场景可每日离线双缓冲重建切换，或改用支持原生 `CF.DEL` 紧凑指纹删除的布谷鸟过滤器（Cuckoo Filter） [[7]](https://dl.acm.org/doi/10.1145/2674005.2674994)。

## 第 3 章 · 缓存击穿与雪崩防控：回源十倍放大算术、Singleflight 合并、分布式租约锁与回源熔断

监控大盘上缓存命中率从 `99.5%` 滑落到 `95.0%` 看似仍高达九成五，后端数据库集群却往往在数秒内因连接池排队饱和（见 [DATA-04](./04-pool-slowquery-overload.md)）全线雪崩。

### 3.1 命中率微跌 `4.5` 个百分点为何压垮源库：回源放大公式与 `TTL` 抖动消峰

设总读流量为 $`Q_{\text{total}}`$，稳态命中率 $`h_0`$ 下稳态回源为 $`Q_{\text{db}, 0} = Q_{\text{total}}(1 - h_0)`$。当命中率跌至 $`h_1 < h_0`$ 时，若用随机 `TTL` 将失效流量摊平至 $`J`$ 倍时间窗口（集中失效 $`J = 1`$），峰值回源吞吐与放大倍率满足：

$$Q_{\text{db}, \text{spike}} = Q_{\text{total}}(1 - h_0) + \frac{Q_{\text{total}}(h_0 - h_1)}{J}, \qquad M_{\text{load}} = 1 + \frac{h_0 - h_1}{J(1 - h_0)}$$

用 `tools/arith.py cache_miss` 复算总流量 `100,000 QPS`、稳态命中率 `99.5%`（稳态回源 `500 QPS`）下集中失效（`jitter = 1`）与 `5` 倍窗口抖动（`jitter = 5`）的冲击：

```bash
$ python3 tools/arith.py cache_miss 100000 99.5 95.0 1
origin DB 500 -> 5000 QPS (10.00x load multiplier)
$ python3 tools/arith.py cache_miss 100000 99.5 95.0 5
origin DB 500 -> 1400 QPS (2.80x load multiplier)
```

![缓存命中率从 99.5% 跌至 95% 即可将源库负载瞬间放大 10 倍](assets/14-redis-cache-anomalies/fig-05.svg)

如图 5 所示：
- **集中失效（`jitter = 1`）**：命中率退化至 `99.5%`、`99.0%`、`98.0%`、`95.0%`、`90.0%`、`80.0%` 时，回源 QPS 阶跃升至 `500`、`1,000`、`2,000`、`5,000`（跌 `4.5` 个百分点即 `10.00x`）、`10,000` 与 `20,000 QPS`。
- **均匀抖动打散（`jitter = 5`）**：批量写入附加 `10%–20%` 随机 `TTL` 抖动将失效洪峰摊至 `5` 倍时间窗后，同刻度峰值压回 `500`、`600`、`800`、`1,400`（`2.80x`）、`2,400` 与 `4,400 QPS` [[6]](https://www.usenix.org/conference/osdi20/presentation/yang)。

### 3.2 万级并发极热键击穿收敛：`Singleflight` + 分布式互斥租约锁 + 逻辑过期

面对单个 `100,000 QPS` 极热键到期瞬间的 `10,000` 读请求并发击穿，工程上用两级漏斗收敛为全局唯 `1` 次回源 [[4]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) [[13]](https://pkg.go.dev/golang.org/x/sync/singleflight) [[21]](https://discord.com/blog/how-discord-stores-trillions-of-messages)：

![Singleflight 叠加分布式租约锁将万级并发击穿收敛为 1 次回源](assets/14-redis-cache-anomalies/fig-06.svg)

如图 6 所示：
1. **进程内 `Singleflight`**：当 `10,000` 协程并发读 `hot_key` 未命中时，应用内 `singleflight.Group` [[13]](https://pkg.go.dev/golang.org/x/sync/singleflight) 按 `key` 挂起 `9,999` 协程，每实例仅放行 `1` 个代表（务必配超时控制）。
2. **分布式互斥租约锁**：代表协程抢占 `SET lock:hot_key token NX PX 3000`（租约 `3,000 ms`），获锁者执行全局唯 `1` 次主键 SQL 回源查询（`2 ms` 返回数据行），回填带随机 `TTL` 的新值并用 Lua 校验 `token` 解锁，最后内存扇出唤醒全部挂起协程；其余实例短暂退避重读缓存 [[4]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)。
3. **逻辑过期与 XFetch 提前刷新**：顶级热键可物理不设 `TTL`、在 JSON 内嵌逻辑到期戳，过期后立即返回旧值并异步抢锁刷新；或采用 XFetch 概率早期重算 [[14]](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf) 在到期前平滑更新。

### 3.3 整机房缓存宕机最后防线：回源令牌桶与 Stale-if-Error 降级

当整组 Redis 宕机不可达时，必须在数据库访问层启用进程内回源令牌桶限流与熔断：超配额请求直接返回本地 `L1` 陈旧兜底值（`Stale-if-Error`）或静态降级页；空集群恢复前须先预热 Top 热键再按 `5% → 20% → 50% → 100%` 阶梯切流。

## 第 4 章 · 持久化写时拷贝（CoW）与集群槽迁移陷阱：`fork()` 页表拷贝、透明大页 OOM 与无损扩缩容

即使流量平稳，Redis 仍常在凌晨 `BGSAVE` 备份或在线扩缩容时突发百毫秒卡死乃至被 OOM Killer 强杀，根源在于虚拟内存页表管理与同步迁槽机制 [[2]](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) [[3]](https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/)。

### 4.1 `BGSAVE` 两重陷阱：主线程页表拷贝阻塞与 `2 MiB` 透明大页（THP）翻倍 OOM 算术

RDB 快照（`BGSAVE`）与 AOF 重写调用 `fork()` 派生子进程序列化内存镜像 [[2]](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)，存在两项定量风险：

第一，`fork()` 同步拷贝页表阻塞主线程：标准 `4 KiB` 页下 `32 GiB` 实例拥有 `8,388,608` 个页（`64 MiB` 页表），按 Redis 延迟文档的实测表，物理机与 VMware 虚拟机约 `9–13 ms/GB`（`32 GiB` 约 `0.3–0.4 s`），老式 Xen 虚拟机达 `239–424 ms/GB`（`32 GiB` 可达数秒到十余秒），以 `latest_fork_usec` 为准[[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)。

第二，写时拷贝（CoW）遇上 `2 MiB` 透明大页（THP）引发内存翻倍 OOM [[16]](https://docs.kernel.org/admin-guide/mm/transhuge.html)。设数据集为 $`D`$（总页数 $`N_p = D / P_{\text{page}}`$），在 $`T_{\text{save}}`$ 秒快照窗口内每秒随机写 $`W`$ 次，脏页比例与峰值物理内存满足：

$$f_{\text{dirty}} = 1 - \left(1 - \frac{1}{N_p}\right)^{W \cdot T_{\text{save}}} \approx 1 - e^{-W \cdot T_{\text{save}} / N_p}, \qquad \text{RSS}_{\text{peak}} = D \cdot (1 + f_{\text{dirty}})$$

关闭 THP 时 `4 KiB` 细粒度页数高达 `838` 万；一旦开启 `2 MiB` THP，页数缩减 `512` 倍至 `16,384` 个巨页；在 Linux 5.8 之前的内核上，匿名巨页写时拷贝会分配新巨页，改 `1` 字节即拷贝整页 `2 MiB`（2020 年 6 月合入主线的 `thp: change CoW semantics for anon-THP` 改为拆分 PMD、只拷 `4 KiB`，下面 `2048` 一行按旧语义建模）。用 `tools/arith.py redis_cow` 复算 `32 GiB` 实例在 `60 s` 快照窗口下的峰值 RSS：

```bash
$ python3 tools/arith.py redis_cow 32 50000 60 4
dirtied 30.1% pages, CoW +9.62 GiB, peak RSS 41.62 GiB
$ python3 tools/arith.py redis_cow 32 5000 60 2048
dirtied 100.0% pages, CoW +32.00 GiB, peak RSS 64.00 GiB
```

![开启 2 MiB 透明大页会让 32 GiB 实例在 BGSAVE 期间内存翻倍 OOM](assets/14-redis-cache-anomalies/fig-07.svg)

如图 7 所示：在 `200`、`1,000`、`5,000`、`20,000`、`50,000`、`100,000 ops/s` 随机写下，开启 `2 MiB` THP 的峰值 RSS 分别为 `48.62`、`63.18`、`64.00`、`64.00`、`64.00`、`64.00 GiB`（仅 `5,000 ops/s` 即 `100.0%` 标脏翻倍至 `64.00 GiB` 触发 OOM [[16]](https://docs.kernel.org/admin-guide/mm/transhuge.html) [[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)）；而标准 `4 KiB` 页（关 THP）仅温和处于 `32.05`、`32.23`、`33.12`、`36.27`、`41.62`（`50,000 ops/s` 仅标脏 `30.1%`，CoW `+9.62 GiB`）与 `48.35 GiB`。宿主机须永久禁用 THP、设 `vm.overcommit_memory = 1`，并预留 `30%–35%` 内存（本文建议；AWS ElastiCache 建议的 `reserved-memory-percent` 是 `25%` [[17]](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/BestPractices.BGSAVE.html)）。

### 4.2 AOF `everysec` 慢盘阻塞链与主从复制缓冲区溢出风暴

1. **AOF `everysec` 反向阻塞**：后台 `bio_aof_fsync` 遇磁盘繁忙卡超 `2 s` 未完时，主线程下一次 `write()` 会主动阻塞等待（`aof_delayed_fsync` 递增）[[1]](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/) [[2]](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)；重写期间可开 `no-appendfsync-on-rewrite yes` 削峰。
2. **复制缓冲区死循环**：`repl-backlog-size` 过小触发全量同步时，主库 `BGSAVE` 期间增量写若突破 `client-output-buffer-limit replica` 会掐断从库连接，引发反复重同步风暴 [[2]](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)；Valkey 8.0 引入的双通道复制（默认关闭，需 `dual-channel-replication-enabled yes`）并行传 RDB 与增量流，进一步压低了缓冲峰值 [[11]](https://github.com/valkey-io/valkey/blob/8.0/00-RELEASENOTES)。

### 4.3 Redis Cluster `16384` 槽在线迁移：大键双端冻结、`-ASK` 重定向与 Gossip 规模上限

![Redis Cluster 16384 槽在线迁移遇大 Key 会在 MIGRATE 处同步卡死](assets/14-redis-cache-anomalies/fig-08.svg)

如图 8 所示，原生 `16384` 槽在线迁移经历四步 [[23]](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)：① 源标 `MIGRATING`、目标标 `IMPORTING`；② 调 `MIGRATE` 同步序列化并等待目标端恢复——遇 `64 MiB` 大键会同步阻塞源目双主核 `95 ms`；③ 在途键返回临时重定向 `-ASK`（`+1 RTT`，跨迁槽多键报 `-TRYAGAIN`），迁完返回永久重定向 `-MOVED`；④ 刷写纪元经 Gossip 收敛（默认超时 `15 s`），官方规范建议的集群规模上限约 `1000` 节点 [[23]](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)，超大规模宜拆分集群或采用 Kvrocks 等槽级快照批次迁移 [[22]](https://kvrocks.apache.org/docs/cluster/)。

## 第 5 章 · 案例与故障复盘：Meta 惊群节流、GitLab 驱逐毛刺与异步复制脑裂

### 5.1 【公开事故】Meta（Facebook）Memcached 惊群与级联失效复盘：Lease 租约与区域池隔离

Meta 在 NSDI 2013 论文《Scaling Memcache at Facebook》[[4]](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala) 中讨论了两类会把流量推向后端存储的问题：一是 Thundering Herd（惊群）——某个键同时承受大量读写，写操作反复使刚回填的值失效，大批读请求落到代价更高的回源路径；二是少量 memcached 服务器故障时失败请求直接打到后端，论文为此另设约占集群 `1%` 机器的 Gutter 池接管，与 Lease 是两套机制。针对惊群，Meta 在 `64 bit` Lease（租约令牌）上做了限速：每台 memcached 默认每 `10 s` 针对同一键只发 `1` 张令牌，其间其他请求收到「稍等片刻」的特殊通知，持牌客户端通常几毫秒内完成回填，等待者重试时多半已能命中；论文对一组易发惊群的键统计一周，Lease 把源库峰值查询率从每秒 `17,000 QPS` 压降至 `1,300 QPS`（削峰逾 `13` 倍），并同步解决了并发读写乱序回填脏数据问题（后一点将在 [DATA-15](./15-cache-db-consistency.md) 深入推导）。

### 5.2 【公开事故】GitLab 驱逐毛刺排障与异步复制脑裂边界：BPF 剖析自放大循环与分区丢写

- **GitLab 生产 Redis 驱逐毛刺与缓冲自放大循环（2022）** [[19]](https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/)：GitLab.com 在诊断承载 LRU 缓存的 Redis 集群时发现，每隔数分钟就会爆发一次瞬时回收 `300–500 MB` 内存的驱逐毛刺，每个工作日造成约 `200` 万次超过 `1 s` 的慢请求。团队结合 `perf`、`flamescope` 与 `bpftrace` 揭示了三阶段自放大闭环：Redis 的 `maxmemory` 同时计入键值存储与客户端连接收发缓冲区；当内存触及 `maxmemory` 触发前台主线程 `performEvictions` 时，单核 CPU 饱和使响应速率低于请求到达率，成百上千活跃连接的待处理请求积压在输入缓冲区进一步推高内存占用，反过来迫使主线程驱逐更多键值，直到足够多客户端被阻塞、请求到达率降到与响应率持平，驱逐才停止，随后积压被消化、内存回落。GitLab 将默认缓存 `TTL` 从 `2` 周逐步下调至 `8` 小时、将非共享键迁往客户端本地缓存并按功能拆分实例，使内存水位稳定低于 `maxmemory` 饱和点，消除了周期性秒级毛刺 [[19]](https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/)。
- **【公开事件·审计报告】+【公开事故】异步复制与网络分区丢写边界（Jepsen 2020、GitHub 2018）** [[18]](https://jepsen.io/analyses/redis-raft-1b3fbf6) [[20]](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/)：Redis 主从复制默认纯异步。Jepsen 2020 年的 Redis-Raft 报告 [[18]](https://jepsen.io/analyses/redis-raft-1b3fbf6) 在背景部分引用 Redis 官方说明：Sentinel 与 Cluster 都基于异步复制，故障切换遵循「最后一次切主获胜」，旧主上的数据会被丢弃以复制新主，因此总存在丢失已确认写入的窗口（报告本身测的是 Redis-Raft，发现的分裂与丢写来自其开发版的实现缺陷，Jepsen 写明近年没有重新测试 Sentinel）。GitHub 2018 年 10 月 21 日事故 [[20]](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/) 是 MySQL 上的同类机理：美东网络枢纽与美东主机房断连 `43 s`，Orchestrator 把主库切到美西，美东主库上有几秒写入没有复制到美西；GitHub 没有丢弃这些写入，而是从 binlog 中捕获后人工对账，复盘称没有用户数据丢失。若将 Redis 用于锁或状态存储，可配置 `min-replicas-to-write 1` 与 `min-replicas-max-lag 10` 收窄孤岛写窗口（强一致协调仍应交由 etcd / Raft，见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-08](./08-etcd-zk-controlplane.md)）。

### 5.3 【公开事故】Twitter 与 Discord 超大规模缓存启示：小对象紧凑开销与请求合并护栏

Twitter 在 OSDI 2020 对数百个线上内存缓存集群的追踪分析 [[6]](https://www.usenix.org/conference/osdi20/presentation/yang) 发现：`153` 个 Twemcache 集群里约 `85%` 的平均键小于 `50 B`，平均值大小的中位数约 `230 B`、`25%` 的集群小于 `100 B`，小对象下每对象元数据（Twemcache 为 `49 B`）占比很高；论文还指出 `TTL` 限定了有效工作集，及时清除过期对象应优先于驱逐；Discord 在介绍万亿消息存储架构的文章中 [[21]](https://discord.com/blog/how-discord-stores-trillions-of-messages) 描述了 Rust 编写的数据服务层内置的请求合并（Request Coalescing，同构于 `Singleflight`）：多个用户同时请求同一行时只查一次数据库，后续请求订阅首个请求起的工作任务；再按频道 ID 做一致性哈希路由，让同一频道的请求落到同一服务实例以提高合并率，用来削平大服务器 `@everyone` 公告引发的热分区流量尖峰。

## 第 6 章 · Runbook：Redis 延迟毛刺、分片倾斜、回源雪崩与 OOM 12 步应急清单

收到 Redis P99 升至百毫秒、单分片 CPU `100%`、后端源库 QPS 十倍放大或实例内存逼近 `90%` OOM 告警时，切勿不查根因直接执行 `FLUSHALL` 或重启主节点（会诱发全站缓存雪崩压垮源库）。按下图四路定界树在 `5` 分钟内完成定位与止血：

![Redis 尾延迟毛刺与内存暴涨按单核、倾斜、穿透雪崩、持久化四路定界](assets/14-redis-cache-anomalies/fig-09.svg)

- [ ] **1. 30 秒定界客户端网络延迟与服务端内核阻塞**：在同可用区跳板机跑 `redis-cli -h <host> --intrinsic-latency 5` 与 `redis-cli LATENCY DOCTOR`（查 `latest` 峰值事件）。阈值：服务端内部延迟事件 `<= 2 ms`，连接数 `< maxclients × 80%`。动作：若服务端 `SLOWLOG` 与 `LATENCY LATEST` 均为空而应用报超时，优先排查客户端连接池耗尽、宿主机万兆网卡丢包或跨可用区路由抖动。
- [ ] **2. 揪出并封禁阻塞主线程的 `O(N)` 慢指令**：执行 `redis-cli SLOWLOG GET 20` 检查微秒级执行耗时（严禁在线跑 `KEYS *` 或长时 `MONITOR`）。阈值：`slowlog-log-slower-than` 设为 `1,000 μs`，零出现 `KEYS *`、百万级 `HGETALL` / `SMEMBERS` 或超 `5 ms` Lua 脚本。动作：利用 Redis 7.0+ ACL `ACL SETUSER app -keys -flushall -flushdb -hgetall` 热封禁危险命令，业务侧降级为 `HSCAN`（`COUNT 100`）分批游标读取。
- [ ] **3. 解除慢盘 AOF `fsync` 对主线程的反向阻塞**：跑 `redis-cli INFO persistence | grep -E "aof_delayed_fsync|aof_pending_bio_fsync|rdb_bgsave_in_progress"` 并配合 `iostat -xz 1` 看磁盘 `%util` 与 `await`。阈值：`aof_delayed_fsync` 增量为 `0`，磁盘 `await < 5 ms`。动作：若重写或同机 I/O 争抢导致 `aof_delayed_fsync` 持续上涨，在线执行 `CONFIG SET no-appendfsync-on-rewrite yes` 立刻解除主线程写阻塞，随后迁移同机高 I/O 混部进程。
- [ ] **4. 开启 `lazyfree` 四项异步释放并无损清理 `5 MiB+` 大键**：在从库执行 `redis-cli --bigkeys -i 0.01` 与 `MEMORY USAGE <key> SAMPLES 5` 定位大键。阈值：String `<= 10 KiB`（严禁出现 `5 MiB` 级打满 `10 Gbps` 网卡的巨型键值），集合元素 `<= 5,000` 项。动作：在线执行 `CONFIG SET lazyfree-lazy-eviction yes`、`lazyfree-lazy-expire yes`、`lazyfree-lazy-server-del yes`，删除大键一律用 `UNLINK`（`15 μs`），并将大集合按哈希拆成 `1,000` 个子桶。
- [ ] **5. 秒级消峰单核 `100%` 的 `500,000 QPS` 极热键**：对比各分片 `INFO stats` 中 `instantaneous_ops_per_sec`（典型症状：单分片单核 `100%`，其余 `99` 分片仅 `5%`），在 `allkeys-lfu` 下跑 `OBJECT FREQ` 或旁路网卡采样定位 Top 热键。阈值：单分片 `<= 80,000 QPS`，单核 CPU `< 75%`。动作：通过动态配置中心将该键推入应用进程内 `TinyLFU` 本地 `L1` 缓存（配 `RESP3 CLIENT TRACKING` + `2–5 s` 短 `TTL`），或启用 `key#0..15` 加盐多副本分摊至 `16` 分片。
- [ ] **6. 拦截恶意随机 ID 引发的缓存穿透**：核查 `INFO stats` 中 `keyspace_misses / (keyspace_hits + keyspace_misses)` 突增且源库慢日志充斥 `0 rows` 返回。阈值：源库空查询占比 `< 5%`。动作：网关层前置参数范围与签名校验，对漏检空键写入 `30–60 s` 空值短缓存，并加载 `114.3 MiB`（`1` 亿键 `1%` 误判率）分片布隆过滤器拦截随机扫号。
- [ ] **7. 合并万级并发热键击穿与雪崩失效洪峰**：核查源库同一主键 SQL 并发执行数与缓存集中过期波峰（`expired_keys` 每秒阶跃上升）。阈值：同一热键并发回源全局 `= 1` 次，批量写入 `TTL` 离散度 `>= 15%`。动作：应用读路径启用 `Singleflight` + `SET lock:<key> token NX PX 3000` 互斥租约锁；核心热键改为逻辑过期后台异步刷新，批量缓存写入叠加 `10%–20%` 随机 `TTL`。
- [ ] **8. 触发源库过载保护熔断器防止级联宕机**：当缓存集群大面积故障导致命中率跌破 `95%`（回源放大 `>= 10.00` 倍）、源库活跃连接数逼近 `85%` 时。阈值：源库回源总 QPS 锁在设计安全水位内（如 `<= 2,000 QPS`）。动作：立即收紧应用侧回源令牌桶配额，开启 `Stale-if-Error` 返回本地旧缓存或静态降级默认值，恢复后先预热热键再阶梯放量。
- [ ] **9. 永久禁用宿主机透明大页（THP）并守住 `35%` CoW 内存余量**：跑 `cat /sys/kernel/mm/transparent_hugepage/enabled`、`INFO memory`（查 `used_memory_rss_human`、`mem_fragmentation_ratio`）与 `INFO persistence`（查 `latest_fork_usec`）。阈值：THP 设为 `[never]`，`maxmemory <= 物理/容器内存 × 65%`（留足 `35%` 内存），`latest_fork_usec < 50,000`（`50 ms`）。动作：在线执行 `echo never > /sys/kernel/mm/transparent_hugepage/enabled`（新生成的页生效，择机滚动切主消除旧巨页），单实例容量拆小至 `<= 25 GiB`。
- [ ] **10. 阻断主从无限全量重同步死循环**：查 `INFO stats` 中 `sync_full`、`sync_partial_err` 与 `CLIENT LIST TYPE replica` 的 `omem` 缓冲占用。阈值：稳态 `sync_full` 增量为 `0`，`repl-backlog-size >= 256 MiB`。动作：若因缓冲区打满反复断连，立即在线调大 `CONFIG SET client-output-buffer-limit "replica 2gb 512mb 120"` 与 `repl-backlog-size 512mb`，并错开多个从库同时重同步。
- [ ] **11. 解锁卡死的 Cluster `16384` 槽在线迁移**：跑 `redis-cli --cluster check <host:port>` 检查停留在 `MIGRATING` / `IMPORTING` 未收敛的半开槽位。阈值：迁槽前待迁槽内无 `> 1 MiB` 大键，集群总规模不超过官方建议的约 `1000` 节点。动作：若 `MIGRATE` 因 `64 MiB` 大键超时中断留有半开槽，先拆解或 `UNLINK` 可重建大键，再用 `redis-cli --cluster fix <host:port>` 修复槽位归属，禁止高峰期在线重分片。
- [ ] **12. 收敛内存碎片与孤岛脑裂写窗口**：查 `mem_fragmentation_ratio` 与主库 `connected_replicas`。阈值：碎片率处于 `1.0–1.4` 之间（`> 1.5` 说明大量大小不一键值频繁删改留空洞，`< 1.0` 说明已极其危险地发生 Swap 换页）。动作：若 `< 1.0` 立即排空切换该节点并禁 Swap；若 `> 1.5` 在低峰期开启 `CONFIG SET activedefrag yes` 自动渐进整理 `jemalloc` 碎片 [[10]](https://redis.io/docs/latest/develop/reference/eviction/)；对锁与状态类集群配置 `min-replicas-to-write 1` 与 `min-replicas-max-lag 10` 封堵孤岛脑裂脏写。

## 延伸阅读

- 📎 [DATA-04｜存储引擎｜连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md)：结合 Erlang-C 排队曲线理解为什么缓存命中率跌 `4.5` 个百分点放大的 `10` 倍 QPS 会在数秒内锁死数据库连接池。
- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：辨析 Redis `SET NX PX` 异步复制锁的安全边界，以及强一致场景为何必须配合单调递增 Fencing Token 或 etcd 租约。
- 📎 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md) 与 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：对比静态一致性哈希环、Redis `16384` 槽与跨地域多活单元下缓存跨区失效与对账策略。
- 📎 [DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏](./15-cache-db-consistency.md)：紧接本篇高可用底座，深入拆解「先改库还是先删缓存」的并发时序竞态、延迟双删盲区与 Binlog CDC 异步失效保障。

## 参考文献

[1] Redis Documentation. Redis Latency Problems Troubleshooting (2024) [https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)

[2] Redis Documentation. Redis Persistence (2024) [https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

[3] Redis Documentation. Scale with Redis Cluster (2024) [https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/](https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/)

[4] Rajesh Nishtala, Hans Fugal et al. Scaling Memcache at Facebook (USENIX NSDI, 2013) [https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)

[5] Burton H. Bloom. Space/Time Trade-offs in Hash Coding with Allowable Errors (Communications of the ACM, Vol. 13, No. 7, 1970) [https://dl.acm.org/doi/10.1145/362686.362692](https://dl.acm.org/doi/10.1145/362686.362692)

[6] Juncheng Yang, Yao Yue & K. V. Rashmi. A Large Scale Analysis of Hundreds of In-Memory Cache Clusters at Twitter (USENIX OSDI, 2020) [https://www.usenix.org/conference/osdi20/presentation/yang](https://www.usenix.org/conference/osdi20/presentation/yang)

[7] Bin Fan, Dave G. Andersen, Michael Kaminsky & Michael D. Mitzenmacher. Cuckoo Filter: Practically Better Than Bloom (ACM CoNEXT, 2014) [https://dl.acm.org/doi/10.1145/2674005.2674994](https://dl.acm.org/doi/10.1145/2674005.2674994)

[8] Gil Einziger, Roy Friedman & Ben Manes. TinyLFU: A Highly Efficient Cache Admission Policy (ACM Transactions on Storage, Vol. 13, No. 4, 2017) [https://dl.acm.org/doi/10.1145/3149371](https://dl.acm.org/doi/10.1145/3149371)

[9] Redis Documentation. Client-side Caching in Redis (2024) [https://redis.io/docs/latest/develop/reference/client-side-caching/](https://redis.io/docs/latest/develop/reference/client-side-caching/)

[10] Redis Documentation. Key Eviction (2024) [https://redis.io/docs/latest/develop/reference/eviction/](https://redis.io/docs/latest/develop/reference/eviction/)

[11] Valkey Project. Valkey 8.0 Release Notes (8.0.0 GA, 2024-09-15) [https://github.com/valkey-io/valkey/blob/8.0/00-RELEASENOTES](https://github.com/valkey-io/valkey/blob/8.0/00-RELEASENOTES)

[12] Salvatore Sanfilippo. Lazy Redis is Better Redis (antirez Weblog, 2015) [https://antirez.com/news/93](https://antirez.com/news/93)

[13] Go Authors. Package `golang.org/x/sync/singleflight` (2024) [https://pkg.go.dev/golang.org/x/sync/singleflight](https://pkg.go.dev/golang.org/x/sync/singleflight)

[14] Andrea Vattani, Flavio Chierichetti & Keegan Lowenstein. Optimal Probabilistic Cache Stampede Prevention (PVLDB, Vol. 8, No. 8, 2015) [https://www.vldb.org/pvldb/vol8/p886-vattani.pdf](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf)

[15] Graham Cormode & S. Muthukrishnan. An Improved Data Stream Summary: The Count-Min Sketch and Its Applications (Journal of Algorithms, Vol. 55, No. 1, 2005) [https://doi.org/10.1016/j.jalgor.2003.12.001](https://doi.org/10.1016/j.jalgor.2003.12.001)

[16] Linux Kernel Documentation. Transparent Hugepage Support (2024) [https://docs.kernel.org/admin-guide/mm/transhuge.html](https://docs.kernel.org/admin-guide/mm/transhuge.html)

[17] AWS ElastiCache Documentation. Ensuring you have enough memory to make a Valkey or Redis OSS snapshot (2024) [https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/BestPractices.BGSAVE.html](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/BestPractices.BGSAVE.html)

[18] Kyle Kingsbury. Jepsen: Redis-Raft 1b3fbf6 (Jepsen Report, 2020) [https://jepsen.io/analyses/redis-raft-1b3fbf6](https://jepsen.io/analyses/redis-raft-1b3fbf6)

[19] Matt Smiley. How We Diagnosed and Resolved Redis Latency Spikes with BPF and Other Tools (GitLab Blog, 2022) [https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/](https://about.gitlab.com/blog/how-we-diagnosed-and-resolved-redis-latency-spikes/)

[20] Jason Warner. October 21 Post-Incident Analysis (GitHub Blog, 2018) [https://github.blog/news-insights/company-news/oct21-post-incident-analysis/](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/)

[21] Bo Ingram. How Discord Stores Trillions of Messages (Discord Blog, 2023) [https://discord.com/blog/how-discord-stores-trillions-of-messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)

[22] Apache Kvrocks Documentation. Cluster (2024) [https://kvrocks.apache.org/docs/cluster/](https://kvrocks.apache.org/docs/cluster/)

[23] Redis Documentation. Redis Cluster Specification (2024) [https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)

---

上一篇：[DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md) · [目录](./README.md) · 下一篇：[DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏](./15-cache-db-consistency.md)