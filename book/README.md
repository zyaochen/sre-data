# DATA-00｜索引｜SRE-Data：地图、篇目与阅读路径

> 🎯 **这本书解决什么问题**：SRE 最怕的事故往往出在有状态数据面——无状态服务重启就能自愈，而一次未刷盘的崩溃、一个阻塞回收的小时级长事务、一场时钟跃变诱发的双主脑裂、一条锁住元数据队列的在线 DDL、一波把源库压垮的缓存雪崩，或者一次未做恢复演练的逻辑误删与静默位衰减，轻则让全站吞吐归零，重则造成不可逆的数据损坏与跨机房账务不一致。从单机 B+Tree/LSM 引擎到万卡 AI 集群背后的百 PB 对象存储与分布式 KV 池，组件换了五轮，底层约束却高度统一。本书把有状态数据工程串成一套完整体系，每篇配齐存储与协议机制、定量算例、故障案例复盘和一份可直接执行的排障清单。
>
> 使用方式：想系统打通有状态系统底层原理，从 DATA-01 按顺序读；带着线上告警、切换评审或容量核算问题来的，直接按下面的 5 分钟症状路径跳读，或先翻 DATA-21（数据面排障 Runbook 总表与数据故障案例库）和 DATA-22（七组数据工程算术公式与复算脚本）。文中公开数据核对于 2026 年 12 月。

## 一句话主张

从单机存储引擎到多数派共识集群、跨地域数据库多活、高并发缓存与消息流，再到百 PB 级 AI 数据湖与分布式 KV 池，有状态数据基础设施换了五轮，SRE 始终死守四个数据维度：守持久与事务（写入何时真正落盘不丢、MVCC 隔离边界在哪）、控复制与共识（副本怎样同步、时钟漂移与分区下怎样防脑裂与脏读）、压吞吐与放大（读写放大、Compaction/Vacuum 停顿、连接池与慢查询何时拖垮全站）、做分片与恢复（热 Key 与倾斜怎样拆、误删与静默损坏后 PITR 恢复与跨机房对账多久跑完）。

![有状态数据基础设施换了五轮，SRE 始终死守四个数据维度](assets/00-overview/fig-01.svg)

| 维度 | 回答的核心问题 | 典型指标与工具 | 首次重点展开 |
|---|---|---|---|
| 持久与事务 | 一次提交何时跨过刷盘边界真正不丢，MVCC 快照、锁与跨服务补偿怎样守住隔离语义 | WAL/Redo LSN、`fsync` 延迟、MVCC 快照水位、死锁图、端到端校验和、Outbox/Saga | DATA-01、DATA-02、DATA-05、DATA-09 |
| 复制与共识 | 多副本按什么法定人数提交，网络分区、GC 停顿与时钟跃变下怎样阻断脑裂与脏读 | 法定人数 $`R+W>N`$、Raft Term/ReadIndex、Fencing Token、TrueTime $`\epsilon`$、GTID/ISR | DATA-06、DATA-07、DATA-10、DATA-15、DATA-16 |
| 吞吐与放大 | 读写放大、后台合并回收、连接池排队与缓存穿透击穿何时把尾延迟推向雪崩 | WAF/RAF/SAF、Compaction 待合并字节、XID 年龄、活跃连接数、`fork` CoW、小文件数 | DATA-01、DATA-03、DATA-04、DATA-14、DATA-17、DATA-19 |
| 分片与恢复 | 热点分片怎样在线无锁拆分，逻辑误删、位衰减或跨区冲突后多久完成 PITR 与全量对账 | 分片倾斜度、`gh-ost` 延迟、2PC 尾延迟、PITR RTO/RPO、纠删码重建带宽、跨机房对账时长 | DATA-05、DATA-11、DATA-12、DATA-13、DATA-18、DATA-20 |

## 篇目

全书共 26 篇（24 篇正文分 5 层：存储引擎层 01–05 共 5 篇、共识与协调层 06–09 与 23 共 5 篇、数据库与多活层 10–13 与 26 共 5 篇、缓存与流存储层 14–17 与 24 共 5 篇、AI 数据基础设施层 18–20 与 25 共 4 篇，外加 DATA-21、DATA-22 两篇索引卷），合计约 88 万字符、234 张配图（含总览 2 张与各篇 8–9 张）。每篇末尾附一份可检验的 Runbook 清单，26 篇共 312 项检查（其中正文 24 篇为 288 项），DATA-21 按值班定界顺序重排并汇总数据级故障案例；DATA-22 收录七组核心数据工程公式，配套标准库脚本 `tools/arith.py`（21 个公式子命令 + `run NN/all` 逐章脚本）可逐条复算。

| # | 层 | 篇目 | 图 | 字符 |
|---|---|---|---|---|
| 01 | 存储引擎 | [B+Tree 与 LSM-Tree 物理解剖：页分裂、WAL/fsync 持久性约定与写放大](./01-btree-lsm-wal.md) | 9 | 3.1 万 |
| 02 | 存储引擎 | [事务隔离与并发控制：MVCC 快照、间隙锁死锁、写偏序与长事务膨胀](./02-mvcc-locks-isolation.md) | 9 | 3.2 万 |
| 03 | 存储引擎 | [后台回收与尾延迟雪崩：RocksDB Compaction 写停顿、PostgreSQL XID 回卷与 InnoDB Purge](./03-compaction-gc-stall.md) | 9 | 3.1 万 |
| 04 | 存储引擎 | [连接池、执行计划与雪崩保护：Little 定律算池容量、统计失真、计划跳变与 SQL 熔断](./04-pool-slowquery-overload.md) | 9 | 3.1 万 |
| 05 | 存储引擎 | [静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md) | 9 | 3.0 万 |
| 06 | 共识与协调 | [多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) | 9 | 3.0 万 |
| 07 | 共识与协调 | [物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md) | 9 | 3.0 万 |
| 08 | 共识与协调 | [元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md) | 9 | 3.3 万 |
| 09 | 共识与协调 | [跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md) | 9 | 3.3 万 |
| 10 | 数据库与多活 | [主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) | 9 | 3.0 万 |
| 11 | 数据库与多活 | [水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md) | 9 | 3.3 万 |
| 12 | 数据库与多活 | [分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md) | 9 | 3.0 万 |
| 13 | 数据库与多活 | [异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟保护机制与跨地域对账](./13-multi-region-data-reconcile.md) | 9 | 3.2 万 |
| 14 | 缓存与流存储 | [内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移](./14-redis-cache-anomalies.md) | 9 | 3.2 万 |
| 15 | 缓存与流存储 | [缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约保护机制](./15-cache-db-consistency.md) | 9 | 3.0 万 |
| 16 | 缓存与流存储 | [分布式消息与流存储：Kafka ISR 水位与 Unclean 选主、页缓存污染、Rebalance 风暴与积压追赶](./16-kafka-pulsar-log-stream.md) | 9 | 2.9 万 |
| 17 | 缓存与流存储 | [列式分析与检索存储运维：ClickHouse MergeTree 合并超限、Elasticsearch 分片膨胀与冷热分层](./17-olap-search-engines.md) | 9 | 2.9 万 |
| 18 | AI 数据基础设施 | [超大规模对象存储与缓存加速：纠删码重建带宽、强一致元数据、前缀限流与 JuiceFS/Alluxio 预热](./18-object-storage-ec-cache.md) | 9 | 3.2 万 |
| 19 | AI 数据基础设施 | [数据湖仓与训练语料供给：Parquet/Lance 列式布局、Iceberg 小文件合并、百 TB Shuffle 与样本可复现](./19-lakehouse-training-data.md) | 9 | 3.3 万 |
| 20 | AI 数据基础设施 | [向量检索索引与推理 KV 存储池：HNSW/DiskANN 内存算术、过滤召回退化与跨机分布式 KV 缓存池](./20-vector-db-kv-store.md) | 9 | 3.2 万 |
| 23 | 共识与协调 | [无主复制、仲裁幻觉与一致性谱系：Dynamo/Cassandra 读写修复、版本向量、线性一致与因果序](./23-leaderless-quorum-consistency.md) | 9 | 4.2 万 |
| 24 | 缓存与流存储 | [派生数据与有状态流处理：CDC 物化视图、Chandy-Lamport 检查点、Watermark 迟到数据与端到端精确一次](./24-derived-data-stream-consistency.md) | 9 | 4.1 万 |
| 25 | AI 数据基础设施 | [大规模分布式并行文件系统：MDS 元数据瓶颈、小文件放大与 AI 训练混合负载](./25-parallel-fs-metadata-sre.md) | 8 | 3.8 万 |
| 26 | 数据库与多活 | [生产数据库大版本跨代升级与云块存储突发积分耗尽限速](./26-major-db-upgrade-cloud-disk-burst.md) | 8 | 3.5 万 |
| 21 | 索引 | [数据面排障 Runbook 总表与数据故障案例库](./21-data-runbook-index.md) | 9 | 3.8 万 |
| 22 | 索引 | [数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md) | 9 | 3.9 万 |

## 阅读路径

![按线上数据面症状五分钟定位到对应篇目与排障清单](assets/00-overview/fig-02.svg)

| 你手上的问题 | 先读 | 再读 |
|---|---|---|
| 磁盘 IOPS 没满但周期性出现秒级写停顿，或表体积翻倍、PostgreSQL 报 XID 回卷预警 | DATA-02、DATA-03 | DATA-01、DATA-22 第 1 组 |
| 数据库活跃连接瞬间冲顶、P99 上升，一条慢 SQL 或执行计划跳变拖垮整个服务池 | DATA-04 | DATA-02、DATA-22 第 2 组 |
| 遭遇人为误删表、存储固件静默损坏，需要核算备份快照回放速度与真实 PITR 恢复时长 | DATA-05 | DATA-10、DATA-18 |
| 网络抖动或 NTP 跃变后出现双主写入、脏读，或需要评审 Raft 多数派与租约安全界 | DATA-06、DATA-07 | DATA-12、DATA-23 |
| Cassandra/ScyllaDB 设了 `QUORUM` 仍读到旧值或墓碑复活，或局部二级索引扇出拉爆 P99 | DATA-23 | DATA-06、DATA-13 |
| PostgreSQL 逻辑复制槽撑爆主库磁盘、Flink 检查点因背压超时、Watermark 卡死或派生视图漂移 | DATA-24 | DATA-09、DATA-16 |
| Kubernetes 集群 etcd 报 `NOSPACE` 锁死只读，或跨微服务订单与转账状态出现悬挂不一致 | DATA-08、DATA-09 | DATA-06、DATA-13 |
| 主从复制延迟雪崩不敢切主，或执行 `ALTER TABLE` 触发 MDL 元数据锁把线上读写全堵死 | DATA-10、DATA-11 | DATA-12、DATA-22 第 4 组 |
| 数据库大版本跨代升级遇回滚悬崖、`glibc` 索引损坏、复制槽爆盘，或 EBS `gp2`/实例突发积分归零延迟跳百倍 | DATA-26 | DATA-04、DATA-10、DATA-24 |
| 设计异地多活单元化路由、双向 CDC 防回环，或排查分布式数据库热点分片与 2PC 尾延迟 | DATA-12、DATA-13 | DATA-07、DATA-09 |
| Redis 偶发百毫秒毛刺、`BGSAVE` 期间内存翻倍 OOM，或缓存失效导致源库被打挂与脏数据常驻 | DATA-14、DATA-15 | DATA-04、DATA-22 第 5 组 |
| Kafka 消费者积压跌出页缓存引发磁盘读风暴，或 ClickHouse `Too many parts`、ES 分片过多 OOM | DATA-16、DATA-17 | DATA-01、DATA-22 第 6 组 |
| 百 PB 对象存储坏盘重建挤占带宽、训练小文件卡死 GPU，或 HNSW 向量索引与推理 KV 池内存失控 | DATA-18、DATA-19、DATA-20 | DATA-25、DATA-22 第 7 组 |
| CephFS / Lustre / 3FS 元数据 MDS 锁风暴、小文件把 100 GB/s OST 打成 1 GB/s 或 Checkpoint 饿死 DataLoader | DATA-25 | DATA-18、DATA-19 |
| 值班被叫醒需要在 5 分钟内完成数据面止血定界，或设计数据库切换、恢复与对账混沌演练 | DATA-21 | 对应篇目的最后一章 |

## 与我其他系列的分工

| 主题 | 在这里（[SRE-Data](https://zyaochen.github.io/sre-data/)） | 在别处 |
|---|---|---|
| SLO 错误预算、On-call 事故指挥、变更灰度校验与容灾演练组织框架 | 落到有状态存储的 RPO/RTO 核算、选主防脑裂、PITR 演练与跨机房数据对账 | [SRE-RunBook](https://zyaochen.github.io/sre-runbook/) |
| 网卡收发包协议栈、机房 Clos/eBGP、跨洋骨干、Anycast 与 RDMA 无损网络 | 只讲网络分区、跨区 RTT 与带宽对共识法定人数、复制追赶、纠删码重建与 KV 传输的约束 | [SRE-Network](https://zyaochen.github.io/sre-network/) |
| Linux 内核调度、虚拟内存与页缓存回写、NVMe 块层、cgroups v2 与 GPU 节点硬件自愈 | 从存储引擎文件布局（B+Tree 页、LSM SSTable、WAL 段、Direct I/O 与 mmap）往上讲 | [SRE-System](https://zyaochen.github.io/sre-system/) |
| 零信任身份认证、mTLS 证书轮换、KMS 信封加密、数据库脱敏审计与供应链安全 | 只讲存储校验和、租约 Fencing 与逻辑误删恢复，认证授权与密钥防线直接外链 | [SRE-Security](https://zyaochen.github.io/sre-security/) |
| 指标/日志/链路采集管线、OpenTelemetry 采样、告警降噪与根因定位平台 | DATA-17 专讲 ClickHouse 与 Elasticsearch 作为列式与倒排引擎本身的合并、分片与冷热分层 | [SRE-Observability](https://zyaochen.github.io/sre-observability/) |
| 限流、弃载、重试、熔断、自动扩缩、配置推送、渐进发布、功率封顶与全局切流的运行时控制 | DATA-04、DATA-08 只讲连接池与元数据控制面的过载保护，通用限流、重试预算、熔断与扩缩控制环外链 | [SRE-Control](https://zyaochen.github.io/sre-control/) |
| 供电链、UPS 与柴发、制冷与热余量、物理故障域、硬件故障率与维修完整链路 | DATA-05、DATA-18 只讲介质损坏在存储层的校验、修复与纠删码重建，磁盘故障率、机房故障域与供电制冷外链 | [SRE-Facility](https://zyaochen.github.io/sre-facility/) |
| GPU 算力池化、万卡训练容错与检查点、在线推理显存与 PD 分离、模型网关与 Agent 防失控 | DATA-18–20 聚焦对象存储、湖仓语料与向量/KV 存储引擎，上层 AI 平台编排外链 | [SRE-AI Infra](https://zyaochen.github.io/sre-ai-infra/) |
| JVM/Go/Python/Node.js 运行时、应用消费端背压、异步任务幂等与持久化工作流 | DATA-04、DATA-09、DATA-16 聚焦数据库/消息队列服务端引擎，应用进程内并发与客户端外链 | [SRE-Runtime](https://zyaochen.github.io/sre-runtime/) |
| IaC 状态与漂移、CI/CD 交付流水线、GitOps 多集群治理、容量压测与区域级冷启动 | DATA-08、DATA-11 只讲 etcd 存储与在线 DDL，平台交付与全栈冷启动自举外链 | [SRE-Platform](https://zyaochen.github.io/sre-platform/) |
| 全球 CDN 多级缓存、Origin Shield、边缘最终一致性 KV、端侧离线同步与 95 计费 FinOps | DATA-14、DATA-15 讲机房内 Redis 缓存与数据库一致性，机房外边缘缓存与端侧同步外链 | [SRE-Edge](https://zyaochen.github.io/sre-edge/) |
| 1978–2026 分布式共识、复制、事务、锁与形式化验证（TLA+/DST/Jepsen）的理论推演与 Python 仿真 | 本书聚焦线上存储引擎排障、参数算术与值班 Runbook，算法代际起源、反例推导与企业源码级分叉外链姊妹卷 | [分布式算法演进录](https://zyaochen.github.io/distributed-algorithms/) |
| 22 起跨层大停机逐分钟解剖、50 道开放架构推演题与 TLA+/DES 形式化验证仿真 | 本书聚焦线上排障、定量算术与值班 Runbook，跨层全栈事故、评审推演与可执行形式化仿真外链其余四卷编外体系 | [世界级生产事故解剖录](https://zyaochen.github.io/outage-anatomy/)、[SRE 架构评审与故障推演](https://zyaochen.github.io/sre-review-drills/)、[可靠性形式化验证与故障仿真](https://zyaochen.github.io/reliability-verification/)、[生产故障现场取证与排障实录](https://zyaochen.github.io/sre-debugging-labs/) |
| GPU 算子核函数与 vLLM / SGLang 推理引擎内部注意力页表、调度器实现 | DATA-18 至 DATA-20 专讲对象存储纠删码、湖仓训练语料供给、HNSW/DiskANN 与跨机分布式 KV 存储池 | [从 0 开始 GPU 优化](https://zyaochen.github.io/zero-to-gpu/)、[从 0 开始 vLLM](https://zyaochen.github.io/zero-to-vllm/)、[从 0 开始 SGLang](https://zyaochen.github.io/zero-to-sglang/) |

## 限制

- **事实与数字全部来自公开资料**：数据库与存储系统官方文档、SIGMOD / VLDB / SOSP / OSDI / FAST 论文、Jepsen 一致性测试报告，以及公开发布的故障复盘报告；每处事实带内联引用，可直接核查。各篇案例章节多数按公开文档描述的机制构造，场景与数字为示意，章首注明哪些是公开事故。
- **算例是理论模型与示意参数**：可由仓库内的 `tools/arith.py` 逐条复算，正文写明适用前提与失效边界，不替代目标硬件与真实业务分布下的压测。
- **排障与运维命令上线前需演练**：不同引擎版本、隔离级别、复制拓扑与云厂商托管基础设施的行为存在差异，涉及主从切换、参数调整、压缩回收、在线 DDL 与快照恢复的写操作请先在演练环境验证。
