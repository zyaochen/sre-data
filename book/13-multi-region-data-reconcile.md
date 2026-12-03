# DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账

> **一句话**：跨越 `1,000–3,000 km` 骨干网的 `30–150 ms` 光速往返时延无法靠软件消除——高并发异地多活的本质是将用户读写按单元（Cell）分片锚定在本地域 `< 2 ms` 内独占闭环，以异步 CDC 承担跨区容灾复制，并用因果合并原语、切流水位门禁与准实时流式对账守住最终一致性底线。
>
> 🎯 **这篇文档解决什么问题**：推进异地双活或多活时，团队最常踩中五类数据面事故——异地应用跨专线直连远端主库或照搬跨三区强同步，把事务拖慢至百毫秒并撑爆连接池；双向 CDC 漏做起源过滤引发回环风暴，或对余额与库存套用物理时钟 LWW，在 `80 ms` 偏斜下静默吞掉扣款；大促 `8,000 TPS` 突增压垮 `2,000 TPS` 回放端，留下需 `60.0 min` 排空的积压并卡死切流；源机房断网逃逸后旧主重连未做纪元隔离引发脑裂；流式对账缺延迟复核把在途复制误判为差异甚至全自动反向覆盖。本篇从单元化路由、冲突裁决、CDC 护栏到准实时对账与灾难逃逸逐一给出解法。
>
> 使用方式：第 1 章确立光速约束下的单元化四层治理与四类数据分治；第 2 章拆解计划内 `RPO = 0` 切流状态机并用 `arith.py repl_lag` 复算积压排空耗时；第 3 章剖析双向防回环、LWW 丢写与 CRDT / Saga 选型；第 4 章给出流式准实时对账、Merkle 树巡检与 `270 s` 灾难逃逸剧本；第 5 章复盘三起公开事故。线上告警请直翻第 6 章执行 12 步检查单。文中公开资料核对于 2026 年 12 月。

## 导读 · 先给结论

- **跨 `1,000–3,000 km` 广域网的 `30–150 ms` RTT 决定了高并发交易库只能走异地单元化（Cell-Based）分片锚定**。异地主备在灾难切换时 `RPO > 0` 且爆炸半径为 `100%` 全局；跨三地域多数派（`3 Region` Raft / Paxos）虽具灾难 `RPO = 0` [[2]](https://research.google/pubs/spanner-googles-globally-distributed-database/)，但每次写提交都须付 `30–150 ms` 跨区落盘代价。异地单元化按 `uid` 哈希把用户读写锚定在归属单元本地 `< 2 ms` 闭环，爆炸半径压至 `1/N` 单单元 [[1]](https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html)。
- **计划内单元切流靠「先禁写、等 CDC 水位归零、再递增纪元开放新主」实现秒级冻结下的 `RPO = 0`**。源单元短暂返回 `503` 禁写并注入 `Watermark` 位点，待目标单元确认 `Watermark` 落盘（`lag = 0 ms`）后递增 `epoch` 晋升新主；一旦源端 `8,000 TPS` 突增持续 `10 min` 压过 `2,000 TPS` 回放上限，峰值复制延迟达 `450 s`（`7.5 min`），即便突增后回落至 `1,000 TPS`，排空 `3,600,000` 条积压仍需 `60.0 min`。
- **双向同步靠 `ClusterID` 过滤破除死循环，但严禁对金融余额与库存套用物理时钟 LWW**。若 Region A 时钟偏快 `80 ms`，先发生的旧写会静默覆盖 Region B 后发生的新写；多活冲突须按代数属性选型——订单与余额走单元独占单写，可交换加减计数走 `PN-Counter`，并发增删集合走 `OR-Set` [[3]](https://inria.hal.science/inria-00609399/document)，跨单元转账走 Saga / TCC 补偿。
- **跨地域异步复制须配齐「流式准实时对账 + 低峰 Merkle 树巡检」，真差异容忍阈值为 `0 行`**。双流 CDC 计算 `XXH64` 指纹后静默等待 `T_wait = 5 s` 二次复核可滤除 `99.9%` 在途复制假阳性，辅以 `< 15 min` 的 `1 亿行` 分块校验 [[15]](https://docs.percona.com/percona-toolkit/pt-table-checksum.html) 兜底漏传事件；真差异立即报 `P1` 审批订正，禁无上限自动覆盖。
- **源机房失联灾难逃逸（Dirty Switch）以秒级 `RPO` 缺口换取 `270 s` 内业务恢复**。断电断网无法等 CDC 追平时，须在 `60 s` 拍板递增 `epoch` 封死旧区，`150 s` 开放目标单元写入、`270 s` 完成网关与 DNS 排空；灾后旧主严禁自动追平，须提取未传日志离线对账核销 [[18]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)。

本文聚焦全书四个数据维度中的**分片与恢复**（单元化分片路由、跨地域准实时对账、灾难逃逸差异核销）与**复制与共识**（CDC 双向防回环、Fencing `epoch` 防脑裂、LWW / CRDT 冲突收敛），并联动**持久与事务**（Outbox / Saga 跨单元补偿，见 [DATA-09](./09-2pc-saga-outbox.md)）与**吞吐与放大**（并行回放与积压排空，见 [DATA-10](./10-mysql-pg-replication-ha.md)）。本文上承单机房高可用切换与分布式 SQL 多副本底座（见 [DATA-10](./10-mysql-pg-replication-ha.md)、[DATA-12](./12-newsql-distributed-sql.md)），并为下一阶段跨地域缓存一致性（见 `DATA-14`、`DATA-15`）奠定数据面基线。

![异地单元化将用户写时延压回 2 ms 内并消除跨区同步锁](assets/13-multi-region-data-reconcile/fig-01.svg)

| 章节 | 回答的线上问题 | 核心机制与算术模型 | 首选观测与处置原语 |
|---|---|---|---|
| 第 1 章 · 光速约束与单元化架构 | 为何异地应用连远端主库或跨三区强同步扛不住高并发？ | RTT 锁持有放大、四层单元治理与四类数据分治 | `uid_hash` 归属表、`cell_id` 染色、跨区 SQL 审计 |
| 第 2 章 · 计划切流与 CDC 积压算术 | 计划内切流如何做到 `RPO = 0`？突增积压多久排空？ | `Watermark` 门禁、Fencing `epoch`、`arith.py repl_lag` | `super_read_only`、`WRITESET` 并行回放、切流熔断 |
| 第 3 章 · 双向防回环与冲突裁决 | 双写为何死循环或静默丢单？何时用 CRDT 与 Saga？ | `ClusterID` 过滤、LWW 时钟偏斜、`PN-Counter` / `OR-Set` | `server_id` / `origin = none`、`chronyc`、代数选型表 |
| 第 4 章 · 准实时对账与灾难逃逸 | 在途复制怎防误报？源机房全黑如何在 `270 s` 内逃逸？ | `XXH64` + `5 s` 复核、Merkle 树、Dirty Switch 剧本 | `sync-diff-inspector`、`epoch` 强隔离、离线差异单 |
| 第 5–6 章 · 事故复盘与 Runbook | 分区双主、复制槽撑爆、LWW 丢写如何快速止血？ | GitHub `43 s` 分区复盘、12 步四路排障决策树 | 跨区拦截告警、复制槽推进、对账 `P1` 审批订正 |

## 第 1 章 · 物理光速约束与异地单元化架构：为什么高并发交易库绕不开按用户分片锚定

光纤中电磁波折射率约为 `1.47`，传播速度约 `200 km/ms`，叠加骨干网光放中继、路由跳数与协议栈开销后，相距 `1,000–3,000 km` 的两座核心城市（如上海至深圳、美东弗吉尼亚至美西俄勒冈）往返时延（RTT）稳定落在 `30–150 ms` 区间。这一硬物理边界直接决定了跨地域有状态数据架构的生死线。

### 1.1 光速与锁持有时间的乘法效应：异地主备、跨三地域多数派与异地单元化对比

在单机房同可用区环境内，一次包含 `BEGIN`、两三条 `SELECT ... FOR UPDATE` 与 `COMMIT` 的核心交易事务仅耗时 `1.5–2 ms`。若在保留异地单主的前提下将无状态应用双活部署到两地，让备地域应用跨专线远程连接主地域数据库，每条交互式 SQL 都要多付一次 `30–150 ms` 跨区 RTT：一个包含 `4` 次往返的事务耗时瞬间膨胀至 `120–600 ms`。按 Little 定律 $`L = \lambda W`$（见 [DATA-04](./04-pool-slowquery-overload.md)），相同吞吐 $`\lambda`$ 下数据库连接池活跃占用数与行锁持有时长同步放大 `60–300` 倍，不仅瞬间打满连接池上限，还会把热门商品或商户行的悲观锁冲突率推入雪崩区。

倘若换用跨三地域同步多数派（`3 Region` Raft / Multi-Paxos，见 [DATA-06](./06-raft-paxos-quorum.md)、[DATA-12](./12-newsql-distributed-sql.md)），虽然消除了单地域主点故障并在单区全毁时保持灾难 `RPO = 0` [[2]](https://research.google/pubs/spanner-googles-globally-distributed-database/)，但每次写提交仍须等待至少一个异地副本落盘确认，写时延依然焊死在 `30–150 ms`；且一旦两条跨区骨干专线同时中断导致双区失联，多数派法定人数丧失，全局写入将陷入 `100%` 停摆。

如图 1 所示，面对高并发核心交易与亿级用户库，工程上唯一能同时保住 `< 2 ms` 本地写时延与地域级容灾隔离的方案是**异地单元化多活（Cell-Based Geo-Active Architecture）** [[1]](https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html)：

1. **异地主备（Active-Passive）**：单地域主库承载全部写入，异地部署异步备库。远端写时延 `30–150 ms`，机房突发全毁时异步复制带来 `RPO > 0`，且单主库异常或误删的爆炸半径为 `100%` 全局，仅适合容忍分钟级切换的常规业务库。
2. **跨三地域多数派（3-Region Raft / Paxos）**：三个地域对等投票，每次写提交跨区耗时 `30–150 ms`，灾难 `RPO = 0`，但双区断连即全站停写，适合低频高价值的全局路由表、租户元数据与密钥配置。
3. **异地单元化多活（Cell-Based Sharding + CDC）**：按用户标识（`uid`）一致性哈希或分桶映射，将全量流量切分为 $`N`$ 个逻辑封闭的自包含单元（如 `Cell-00` .. `Cell-15`），每个单元在任一时刻严格锚定在某一个地域机房内独占读写。用户的网关接入、应用计算、缓存命中与数据库事务全部在本单元 `< 2 ms` 闭环完成；跨地域之间仅通过异步变更数据捕获（CDC）流实时同步互备镜像。计划内切流可做到 `RPO = 0`，单单元数据库故障或变更翻车的爆炸半径被严格锁死在 `1/N` 单单元内 [[1]](https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html)。

### 1.2 单元化数据面四层治理：从七层网关染色代转到底层跨区防穿回

单元化最忌讳「入口切了单元，下游 RPC 或连接池又偷偷跨区连回老机房」，这种隐式跨区穿回会在专线抖动时把原本独立的两个地域拖入级联超时。生产级单元化数据面必须按四层垂直收口治理：

![单元化数据面分四层治理路由归属与跨区数据分类](assets/13-multi-region-data-reconcile/fig-02.svg)

如图 2 所示，四层职责与护栏从上至下闭合 [[1]](https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html) [[6]](https://debezium.io/documentation/reference/stable/architecture.html)：

- **第一层 · 七层单元网关（路由与染色）**：全地域网关常驻支持秒级热更新版本号的 `uid_hash` 归属表。当移动切网或 DNS 缓存滞后使请求落错地域时，入口网关立即经专线执行**跑偏代转 `1 RTT`**（付一次 `30–150 ms` 跨区归位），并在请求头透传不可篡改的 `cell_id` 与版本号，防下游跨区折返。
- **第二层 · 单元应用服务（本区闭环）**：无状态业务实例受数据库 SDK 强约束**强制只连本单元库**，跨区直连远端主库直接抛错阻断；商品类目、汇率等公共字典读本机房**本地配置只读池**毫秒级命中；实例内嵌**单元禁写阀门**供切流窗口秒级冻结写入。
- **第三层 · 四类数据分治（按写模式隔离）**：按读写拓扑拆分为**单元私有表**（`< 2 ms` 本地独占写）、**全局广播配置表**（单中心写异步分发）与**跨单元交互状态**（Outbox 异步投递），从根源消除跨区分布式锁。
- **第四层 · 复制与对账层（CDC 与兜底）**：**CDC 双向增量流**凭 `ClusterID` 防回环；**水位探针门禁**在计划切流前校验 `RPO = 0`；**准实时流式对账**以 `5 s` 复核加树校验兜底一致性。

工程上在本地库维护单元归属纪元表，配合代理层拦截跨区跑偏 SQL：

```sql
-- 单元本地路由归属护栏表：代理层与切流控制器共享同一份 cell_epoch 状态
CREATE TABLE IF NOT EXISTS _sre_cell_ownership (
    cell_id       SMALLINT     NOT NULL PRIMARY KEY,
    owner_region  VARCHAR(32)  NOT NULL,
    epoch         BIGINT       NOT NULL,
    writable      TINYINT(1)   NOT NULL DEFAULT 1,
    updated_at_ms BIGINT       NOT NULL
) ENGINE=InnoDB;

-- 核查是否存在偏离本地域归属的异常写入连接（指标跨区 SQL 必须恒等于 0）
SELECT processlist_host, current_schema, count(*) AS conn_cnt
FROM performance_schema.threads
WHERE type = 'FOREGROUND'
  AND processlist_host NOT LIKE '10.24.%' -- 非本单元所属 VPC 网段连接立即告警
GROUP BY processlist_host, current_schema;
```

### 1.3 四类数据分治模型：单元私有数据、全局广播配置、跨单元异构交互与全域共享状态

任何有状态表都必须归入以下四类数据分治模型之一 [[1]](https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html) [[10]](https://www.uber.com/blog/storagetapper/)：

1. **单元私有数据（占比 `80%–90%`）**：与单一 `uid` 绑定的资料、地址、买家订单与钱包明细。按 `uid_hash` 路由至归属单元 `< 2 ms` 独占读写，经 CDC 同步至异地备单元（平时严禁写，仅切流后接管）。
2. **全局广播配置数据**：费率、区划、风控规则等读多写少公共表。固定单中心地域写入，经 CDC 秒级广播至各地域本地只读库 [[10]](https://www.uber.com/blog/storagetapper/)；需准点生效的活动规则提前写入 `effective_at` 时间戳落盘解锁。
3. **跨单元交互状态**：用户 `A`（`Cell-02`）向用户 `B`（`Cell-09`）转账，或买家购买卖家商品。严禁跨广域网 `2PC`，统一走**发起方本地落库 + Transactional Outbox / Saga 异步接力**（见 [DATA-09](./09-2pc-saga-outbox.md)）：`Cell-02` 在 `< 2 ms` 本地事务内扣减 `A` 余额并写 Outbox，中继投递至 `Cell-09` 凭幂等键 `transfer_id` 给 `B` 账户加款，失败则反向投递冲正退回；买卖家双边订单同理按买家主表异步投递生成卖家视图表。
4. **全域强一致低频元数据**：单元归属路由表、租户注册表与 Fencing `epoch` 控制表，托管在跨三地域 etcd / Spanner / CockroachDB 多数派集群上（见 [DATA-08](./08-etcd-zk-controlplane.md)、[DATA-12](./12-newsql-distributed-sql.md)），用 `30–150 ms` 写时延换取线性一致。

## 第 2 章 · 计划内单元切流与 CDC 延迟雪崩算术：Watermark 零丢数门禁、Fencing 纪元与回放积压复算

单元化架构真正展现韧性的时刻，是在机房例行断电演练、光纤割接或容量腾挪时能够以单元（Cell）为最小粒度平滑迁走流量。但异步 CDC 天然存在毫秒至秒级的在途复制窗口——若未等增量日志追平就贸然把流量切往目标地域，刚提交的订单会在新单元查无此单，旧单元残留的未传写入还会在后续反向同步中制造数据覆盖。

### 2.1 计划内单元切流三阶段状态机：秒级禁写、Watermark 水位归零与 `epoch` 防脑裂

要同时在异步复制链路上实现计划内 **`RPO = 0`** 与**零双主脑裂**，切流控制器（部署在跨三地域多数派控制面上 [[20]](https://docs.aws.amazon.com/r53recovery/latest/dg/what-is-route53-recovery.html)）必须严格按「先关旧门、排空管道、再开新门」的三阶段原子状态机推进：

![计划内单元切流靠禁写等 CDC 追平实现 RPO=0 与防脑裂](assets/13-multi-region-data-reconcile/fig-03.svg)

如图 3 所示，以将 **`Cell-07`** 切往目标地域为例，全流程控制在 **`3.0 s`** 冻结窗口内 [[5]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) [[11]](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b)：

1. **阶段一 · 冻结旧单元写入（`t = 0 ~ 0.5 s`）**：预检确认 CDC 延迟 `< 500 ms` 后，向源单元网关下发 `Cell-07` 禁写令（写请求短暂返回 `503` 重试，幂等读放行）；随后杀掉超 `200 ms` 活跃长事务，由管理通道向 `_sre_switch_watermark` 插入唯一切流 **`Watermark` 位点**后开启 `super_read_only = ON` [[11]](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b)。
2. **阶段二 · 等待 CDC 水位追平（`t = 0.5 ~ 2.5 s`）**：CDC 管道抽取尾部 Binlog 直至该 `Watermark` 事务并跨区并行回放落盘。目标端必须显式查到对应 `Watermark` 任务号落盘（勿单信易虚报的 `Seconds_Behind_Source = 0`，见 [DATA-10](./10-mysql-pg-replication-ha.md)），才回报 `lag = 0 ms`（确证 **`RPO = 0`**）；超时未达则立即在源单元解除禁写无损回滚。
3. **阶段三 · Fencing 晋升与切流（`t = 2.5 ~ 3.0 s`）**：控制器在共识层原子递增 **`epoch = 42`** [[5]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)，锁死旧库 `super_read_only` 并吊销旧 `epoch` 写令牌，再于目标库挂载 `epoch = 42` 开放写入并推送全局路由表。

### 2.2 异地 CDC 管道解剖：Binlog / WAL 抽取、复制槽膨胀风险与端到端延迟构成

异地多活依赖基于事务日志的 CDC（Log-Based CDC）管道 [[6]](https://debezium.io/documentation/reference/stable/architecture.html) [[10]](https://www.uber.com/blog/storagetapper/)。基于 MySQL Row-Format Binlog [[7]](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html) 或 PostgreSQL Logical Decoding WAL [[8]](https://www.postgresql.org/docs/16/logical-replication.html) 的抽取具备严格提交序且零锁竞争，端到端延迟由四段构成：

$$T_{\text{e2e\_lag}} = T_{\text{capture}} + T_{\text{broker\_wan}} + T_{\text{conflict\_serialize}} + T_{\text{apply\_fsync}}$$

- **源端日志抽取（$`T_{\text{capture}}`$，`5–30 ms`）**：MySQL 设 `binlog_format = ROW` 与 `binlog_row_image = FULL`（保留前后像供冲突裁决与对账）[[6]](https://debezium.io/documentation/reference/stable/architecture.html)；PG 设 `wal_level = logical` 与逻辑复制槽 [[8]](https://www.postgresql.org/docs/16/logical-replication.html)。**高危红线**：PG 复制槽若因专线断连或消费端僵死停止推进 `confirmed_flush_lsn`，不仅会撑爆 `pg_wal` 磁盘引发停机，还会锁死 `catalog_xmin` 阻碍 `VACUUM`（见 [DATA-03](./03-compaction-gc-stall.md)），必须设 `max_slot_wal_keep_size` 硬上限！
- **跨广域网流传输（$`T_{\text{broker\_wan}}`$，`30–100 ms`）**：按主键哈希投递至 Kafka / Pulsar 同一分区保序（见 `DATA-16`），经批量压缩流水线跑满专线带宽。
- **目标端并行回放（$`T_{\text{conflict\_serialize}} + T_{\text{apply\_fsync}}`$）**：源库数百线程并发写入，若目标端 Applier 退化为低并发串行回放，大促洪峰下速率瞬间被甩开数倍。

### 2.3 复制积压雪崩算术：为什么 `10 分钟` 写入突增需要 `60 分钟` 才能排空追平

线上值班最常见的误判是：「洪峰只持续了 `10 min` 就恢复平稳，CDC 延迟几分钟便能归零。」用确定性流模型与 `tools/arith.py repl_lag` 可算清真实排空窗口。设源库在 $`T_{\text{burst}}`$（秒）内以 $`R_{\text{primary}}`$ 写入，目标端回放上限为 $`R_{\text{apply}}`$（$`R_{\text{primary}} > R_{\text{apply}}`$），洪峰结束时的积压事务数 $`B_{\text{tx}}`$ 与峰值复制延迟 $`L_{\text{peak}}`$ 为：

$$B_{\text{tx}} = (R_{\text{primary}} - R_{\text{apply}}) \times T_{\text{burst}}, \qquad L_{\text{peak}} = T_{\text{burst}} \times \left(1 - \frac{R_{\text{apply}}}{R_{\text{primary}}}\right)$$

洪峰后源库仍以稳态 $`R_{\text{post}}`$ 写入，回放端每秒净追赶带宽仅剩 $`(R_{\text{apply}} - R_{\text{post}})`$，排空积压所需追平耗时 $`T_{\text{catchup}}`$ 为：

$$T_{\text{catchup}} = \frac{B_{\text{tx}}}{R_{\text{apply}} - R_{\text{post}}} = \frac{R_{\text{primary}} - R_{\text{apply}}}{R_{\text{apply}} - R_{\text{post}}} \times T_{\text{burst}}$$

代入源库洪峰 **`8,000 TPS`**（`8000 TPS`）、回放上限 **`2,000 TPS`**（`2000 TPS`）、洪峰后稳态 **`1,000 TPS`**，复算 **`2 min`** 至 **`10 min`** 五档工况：

```bash
$ python3 tools/arith.py repl_lag 8000 2000 2 1000
backlog 720,000 tx, peak lag 90 s, catch-up 12.0 min
$ python3 tools/arith.py repl_lag 8000 2000 4 1000
backlog 1,440,000 tx, peak lag 180 s, catch-up 24.0 min
$ python3 tools/arith.py repl_lag 8000 2000 6 1000
backlog 2,160,000 tx, peak lag 270 s, catch-up 36.0 min
$ python3 tools/arith.py repl_lag 8000 2000 8 1000
backlog 2,880,000 tx, peak lag 360 s, catch-up 48.0 min
$ python3 tools/arith.py repl_lag 8000 2000 10 1000
backlog 3,600,000 tx, peak lag 450 s, catch-up 60.0 min
```

![源库 8000 TPS 突增压垮 2000 TPS 回放端后追平需 60 分钟](assets/13-multi-region-data-reconcile/fig-04.svg)

如图 4 所示，算术揭示了两条硬规律：
1. **排空耗时呈 `6` 倍放大**：洪峰每秒净积压 `6,000` 条，平峰每秒仅净消化 `1,000` 条！`2 min` 突增（`720,000` 条，峰值延迟 `90 s` = `1.5 min`）需 `12.0 min` 追平；`4 min`（`1,440,000` 条，`180 s` = `3.0 min`）需 `24.0 min`；`6 min`（`2,160,000` 条，`270 s` = `4.5 min`）需 `36.0 min`；`8 min`（`2,880,000` 条，`360 s` = `6.0 min`）需 `48.0 min`；`10 min` 突增峰值延迟达 **`450 s`**（**`7.5 min`**），**`360 万`**（`3,600,000`）条积压需整整 **`60.0 min`**（**`60 分钟`**）排空！期间强行切流必卡死在阶段二。
2. **提速与熔断护栏**：目标端开启 `binlog_transaction_dependency_tracking = WRITESET` 配合 `16~32` 并行线程 [[9]](https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html) 或按主键分桶合并回放；源端将大批量变更拆为 `<= 500` 行微事务；控制器在延迟 `> 5 s` 时自动熔断计划切流。

## 第 3 章 · 双向同步防回环与并发写冲突裁决：从 ClusterID 破环、LWW 时钟丢写到 CRDT 代数收敛

在切流过渡期双向常驻通道、无法按单 `uid` 切分的计数器/购物车以及网络抖动双端并发更新三类场景下，系统必须开启双向同步：先破复制死循环，再解并发覆盖。

### 3.1 双向复制乒乓死循环与 `ClusterID` 起源过滤机制

若 A→B 回放产生的本地日志又被 B→A 抓回 A，单次更新就会引爆跨洲无限乒乓回环。

![双向复制靠 ClusterID 破除死循环但 LWW 在时钟偏斜下静默丢写](assets/13-multi-region-data-reconcile/fig-05.svg)

如图 5 所示，铁律是**全链路携带不可变起源标识 `ClusterID` 并在抽取侧过滤** [[7]](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html) [[8]](https://www.postgresql.org/docs/16/logical-replication.html)：
- **MySQL 外置 CDC 破环**：原生复制靠 `server_id` 与 GTID 过滤 [[7]](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html)；外置 Applier 写入会生成目标库 `server_id`，须在事务内写起源表 `_cdc_tx_origin(tx_gtid, cid)`：A→B 网关**丢弃 `cid == B` 事件**，B→A 网关**丢弃 `cid == A` 事件**。
- **PostgreSQL 16 `origin = none` 破环**：回放会话调用 `pg_replication_origin_session_setup('region_a')` 打标，双端订阅声明 `WITH (origin = none)` 仅抽取本地原生 WAL [[8]](https://www.postgresql.org/docs/16/logical-replication.html)：

```sql
-- PostgreSQL 16+ 双向逻辑复制：仅发布与拉取各地域本地原生写入（origin = none）
CREATE PUBLICATION pub_cell_active FOR TABLE user_profile, cart_items;

-- 在 Region B 上订阅 Region A，过滤掉由其他复制通道回放产生的二传手 WAL
CREATE SUBSCRIPTION sub_from_region_a
    CONNECTION 'host=pg-region-a.internal port=5432 dbname=core user=repl'
    PUBLICATION pub_cell_active
    WITH (origin = none, streaming = parallel);
```

### 3.2 物理时钟 LWW（Last-Write-Wins）的静默丢写陷阱

不少团队直接加 `updated_at_us` 列按 **LWW（最后写胜出）** 规则覆盖同键并发写入。如图 5 右上侧所示，LWW 把正确性完全赌在物理时钟同步上 [[4]](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) [[13]](https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events)：真实时刻 $`t = 1000\text{ ms}`$ 用户在 **Region A 库**先写 **`v=100, cid=A`**，因 **A 钟快 `80 ms`**（见 [DATA-07](./07-clock-lease-fencing.md)），打出 `ts_A = 1080 ms`；`30 ms` 后用户在时钟准确的 **Region B 库**后写新值 **`v=200, cid=B`**（`ts_B = 1030 ms`）。合并时因 `ts_A > ts_B`，早发生的旧写反而把后发生的新值 **`v=200` 静默覆盖回 `v=100`**！对余额或库存做增量更新更致命：初始 `100` 元在 A 区 `+50`（`150`）、B 区 `-30`（`70`），LWW 无论选哪边都会静默吞掉另一笔交易。即便用 `chronyc tracking` 把偏斜压进 `< 10 ms` [[21]](https://chrony-project.org/doc/4.5/chronyc.html)，LWW 也仅限用于幂等个人资料与心跳快照 [[13]](https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events)。

### 3.3 无冲突复制数据类型（CRDT）：`PN-Counter` 与 `OR-Set` 的确定性收敛

要求多区并发无锁写入且零丢意图时，须改用满足结合律、交换律与幂等律的 **CRDT** [[3]](https://inria.hal.science/inria-00609399/document) [[12]](https://redis.io/docs/latest/operate/rs/databases/active-active/)，使乱序重传合并必收敛至半格最小上界：

1. **`PN-Counter`（正负分槽计数器）**：针对点赞数、阅读量与配额统计，按 $`N`$ 个地域拆分为正向向量 $`P[1..N]`$ 与负向向量 $`N_{\text{dec}}[1..N]`$（共 **`2×N 个 64-bit 槽`**）[[3]](https://inria.hal.science/inria-00609399/document)。第 $`i`$ 区加减只递增本地槽 $`P[i]`$ 或 $`N_{\text{dec}}[i]`$，跨区合并按槽取最大值并求差：

$$\text{Merge}(C^{(1)}, C^{(2)}): \quad P[k] = \max\bigl(P^{(1)}[k],\, P^{(2)}[k]\bigr), \quad N_{\text{dec}}[k] = \max\bigl(N_{\text{dec}}^{(1)}[k],\, N_{\text{dec}}^{(2)}[k]\bigr), \qquad \text{Value} = \sum_{k=1}^{N} \bigl(P[k] - N_{\text{dec}}[k]\bigr)$$

2. **`OR-Set`（观测移除集合）**：针对购物车、收藏夹与群成员表，每次 `ADD(e)` 附带全局唯一因果 Tag 插入 $`(e, \text{tag}_{\text{new}})`$，`REMOVE(e)` 仅移除本区当时已观测到的 Tag 集合 [[3]](https://inria.hal.science/inria-00609399/document) [[12]](https://redis.io/docs/latest/operate/rs/databases/active-active/)；并发增删因远端新 Tag 未被观测而保留元素，确定性达成 **Add-Wins** 收敛。

### 3.4 五类多活冲突治理与选型矩阵：严禁把 CRDT 当成万能扣款引擎

`PN-Counter` 无法在无跨区协调下守住非负下界（$`\text{Value} \ge 0`$，`100` 元余额两地并发扣 `80` 元会收敛出 `-60` 元透支），故资金与实物库存只能走**单元独占单写**或 **Saga / TCC 补偿** [[14]](https://dl.acm.org/doi/10.1145/38713.38742)（见 [DATA-09](./09-2pc-saga-outbox.md)）。

![按业务代数属性选型多活冲突合并策略，禁对余额套用 LWW](assets/13-multi-region-data-reconcile/fig-06.svg)

如图 6 所示，架构评审须对照五类机制边界拍板：单元独占单写凭 `uid` 归属表 + `epoch` 零冲突闭环（路由版本号 **`8 B`**），承接核心订单与支付余额；LWW 增每行 **`8 B`** 时间戳，限幂等资料快照；`PN-Counter` 占 **`2×N`** 个 `64-bit` 槽，承接计数统计；`OR-Set` 附唯一 Tag 按 **Add-Wins** 收敛 [[12]](https://redis.io/docs/latest/operate/rs/databases/active-active/)，承接购物车与集合；**Saga / TCC** 凭幂等键与状态表异步冲正 [[14]](https://dl.acm.org/doi/10.1145/38713.38742)，承接跨单元转账与全局库存扣减。

## 第 4 章 · 跨地域准实时对账与灾难逃逸：延迟复核滤噪、Merkle 树巡检与 `270 秒` 脏切剧本

任何跨地域异步 CDC 管道在长周期运行中都可能因为过滤规则 Bug、回放端手工跳过报错事务（`sql_slave_skip_counter`）、目标库本地误运维写入或极端网络分区而产生静默数据漂移（Silent Drift）。不配独立跨区对账的多活系统，等同于蒙眼走钢丝。

### 4.1 流式准实时对账流水线：`XXH64` 指纹初筛与 `5 秒` 延迟二次复核滤噪

传统全表离线对账只在凌晨跑批，一旦白天的路由或 CDC Bug 导致双区数据劈叉，发现时往往已扩散成数万笔资损。现代异地多活普遍建设**流式准实时对账（Streaming Near-Real-Time Reconciliation）**引擎，但它的头号技术难点是**在途复制假阳性（In-Flight False Positives）**：源端 A 刚在 $`t = 0`$ 改完某行，目标端 B 因跨区 `80 ms` 延迟尚未回放，此刻直接比对 A、B 两端必然不相等！

![流式准实时对账经 5 秒延迟复核滤除在途复制假阳性](assets/13-multi-region-data-reconcile/fig-07.svg)

如图 7 所示，工业级对账采用「流式双阶段复核 + 低峰树巡检」四步流水线 [[15]](https://docs.percona.com/percona-toolkit/pt-table-checksum.html) [[16]](https://docs.pingcap.com/tidb/stable/sync-diff-inspector-overview)：

1. **步骤 ① · 双流 CDC 接入（`50k 行/s`，即 `50,000 行/s`）**：同时订阅 A/B 区增量流，按主键哈希路由至同一分片对齐。
2. **步骤 ② · 行级指纹初筛（`< 1 s`）**：全列按标准类型序列化计算 **`XXH64`**，滑动窗口求差；一致主键当场销号，疑似不等主键入延迟队列。
3. **步骤 ③ · 延迟二次复核（`T_wait = 5 s`）**：放入时间轮静默等待 **`5 s`**（取日常 CDC `p999` 延迟的 `3~5` 倍并支持动态上调）后回查两端重算指纹，精准**滤除 `99.9%` 在途差**。
4. **步骤 ④ · Merkle 树巡检（`1 亿行` 表 `< 15 min`）**：若异常写入绕过了 Binlog（如误设 `sql_log_bin = 0`），流式对账无触发信号；每日低峰须跑分块哈希 / **Merkle 树**快照巡检兜底 [[16]](https://docs.pingcap.com/tidb/stable/sync-diff-inspector-overview) [[17]](https://cassandra.apache.org/doc/stable/cassandra/operating/repair.html)。

**修复红线**：二次复核后仍不平的**真差异（容忍阈值 = `0 行`）**立即报 **`P1`** 走审批订正，**严禁无上限全自动覆盖**，以防单侧误删或脏写瞬间污染健康机房！

### 4.2 百吉字节大表低峰巡检：分块动态切分与 Merkle 树二分下钻

校验 **`1 亿行`**（约 `40 GiB`）大表无需跨洋拉取明细。参考 `pt-table-checksum` [[15]](https://docs.percona.com/percona-toolkit/pt-table-checksum.html)、`sync-diff-inspector` [[16]](https://docs.pingcap.com/tidb/stable/sync-diff-inspector-overview) 与 Cassandra **Merkle 树** [[17]](https://cassandra.apache.org/doc/stable/cassandra/operating/repair.html)，按主键切分为 `10,000` 个万行 Chunk，两端本地从库并行下推聚合每块 `16 B` 摘要（`COUNT(*)` + `BIT_XOR`）并构建哈希树。全表一致仅交换根哈希，存在漂移则沿分支二分下钻，跨区流量仅 `~160 KiB`，`16` 线程在 **`< 15 min`** 内即可跑完：

```sql
-- 分块下推聚合校验（MySQL 8.0 / PostgreSQL 通用模式，单 Chunk 仅返回 16 B 摘要）
SELECT COUNT(*) AS chunk_cnt,
       BIT_XOR(CAST(CONV(SUBSTR(MD5(CONCAT_WS('#', id, uid, status, amount_cents, version)), 1, 16), 16, 10) AS UNSIGNED)) AS chunk_crc
FROM orders
WHERE id >= 10040000 AND id < 10050000;
```

```bash
# 使用 TiDB sync-diff-inspector 执行跨地域分块哈希巡检并仅导出修复建议 SQL（不自动执行）
sync_diff_inspector --config=./reconcile_region_ab.toml
# 输出摘要示例：A total of 1 tables need to be compared, chunk-size = 10000, check-thread-count = 16
# 若发现不平，检查 ./output/fix-on-target/*.sql 经人工审批后订正
```

### 4.3 源机房彻底失联时的灾难逃逸（Dirty Switch）：`270 秒` 恢复时序与事后差异核销

第 2 章的计划内切流依赖源机房存活配合排空尾部 Binlog。但当源 Region 遭遇城市级光缆被挖断、核心变电站起火或云厂商单地域控制面与数据面全黑时 [[20]](https://docs.aws.amazon.com/r53recovery/latest/dg/what-is-route53-recovery.html) [[22]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)，源库彻底失联，CDC 管道中断在半途——此时若死守 `Watermark` 归零门禁，归属在该地域的所有单元将无限期停摆。

此时必须启动**灾难逃逸（Dirty Switch / Unclean Failover）**：果断接受异步复制管道中尚未传出的最后数秒钟 `RPO > 0` 缺口，在 **`300 秒`** 应急窗口内于 **`270 秒`** 前把业务抢救回在线可读写状态！

![源机房失联灾难逃逸以秒级 RPO 缺口换取 270 秒内业务恢复](assets/13-multi-region-data-reconcile/fig-08.svg)

如图 8 所示，灾难逃逸五泳道剧本按秒级刻度推进（`0`、`60`、`120`、`180`、`240`、`300 s`）：

1. **探测与指挥拍板（`0 ~ 60 s`，`60 s` 拍板逃逸）**：多地域探针确认源机房公网、专线心跳与带外全断，排除光纤瞬时闪断后，指挥官在 **`60 s`** 拍板逃逸 [[20]](https://docs.aws.amazon.com/r53recovery/latest/dg/what-is-route53-recovery.html)。
2. **全局纪元强隔离（`60 ~ 90 s`）**：存活两地域凑齐 `2/3` 控制面多数派，原子**递增 `epoch = 43`** 封禁旧区路由与反向 CDC 通道，严防孤岛旧主诈尸。
3. **目标单元脏切晋升（`90 ~ 150 s`，`150 s` 目标可写）**：目标备单元重放完本地已收 Relay Log，**跳过 CDC 追平**挂载 `epoch = 43` 开启读写。
4. **网关与 DNS 排空（`120 ~ 270 s`）**：存活机房 L7 网关 **`0.5 s`** 热切代转，配合权威 DNS **`150 s`** TTL 排空，至 **`270 s`**（**`270 秒`**）全量恢复。
5. **旧区恢复差异核销（`240 ~ 300 s` 及灾后）**：旧机房恢复后**严禁直接重连同步**！保持旧主 `super_read_only = ON` 离线提取未传尾部 Binlog 与新主比对补偿 [[18]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)，核销完毕再用新主快照重建备库。

## 第 5 章 · 公开生产事故复盘：跨区 `43 秒` 分区脑裂、复制槽锁死磁盘与 LWW 时钟回退丢写

### 5.1 GitHub 2018 年 10 月 21 日事故：`43 秒` 跨洋网络分区引发双数据中心 MySQL 分叉与 `24 小时` 对账

2018 年 10 月 21 日，GitHub 美东至美西骨干链路发生持续 **`43 s`** 的网络分区 [[18]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)。Orchestrator 判定美东主库失联后自动将美西备库晋升为新主开放写入；因跨洋异步复制存在数秒延迟，美东旧主残留未传出的已提交 Binlog（Webhook、Issue 与 Pages 构建记录），`43 s` 后网络恢复时两地已发生数据分叉。为避免静默丢弃用户提交，GitHub 主动降级陈旧读达 **`24 小时 11 分钟`**，从旧主 Binlog 捞出分叉记录编写定制对账脚本合并校验并重搭拓扑才恢复 [[18]](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)。教训极其深刻：跨广域网严禁靠几十秒心跳超时无脑自动脏切 [[22]](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)，且必须常备自动化分叉日志提取与差异核销工具。

### 5.2 GitLab 2017 年 1 月 31 日数据库故障：写入洪峰撑爆复制延迟与 WAL 清理死锁

2017 年 1 月 31 日，GitLab PostgreSQL 主库遭遇垃圾流量与批量删除洪峰导致备库严重滞后，主库提前回收 `pg_wal` 使同步断链，重搭期间误操作引发 `18 小时` 停机与约 `6 小时` 数据丢失 [[19]](https://about.gitlab.com/blog/2017/02/10/postmortem-of-database-outage-of-january-31/)。在跨区逻辑 CDC 下 [[8]](https://www.postgresql.org/docs/16/logical-replication.html)，不设复制槽断网即丢 WAL，设槽不限容则下游僵死会撑满主库磁盘；必须将 WAL 实时归档对象存储（见 [DATA-05](./05-corruption-backup-pitr.md)）并锁死 `max_slot_wal_keep_size` 上限。

### 5.3 跨区双写状态存储中的 NTP 时钟漂移与 LWW 静默吃单

SoundCloud Roshi [[13]](https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events) 等双活实践记录：单台节点 `ntpd` 僵死使本地时钟超前 `1.2 s`，导致落入该节点的 LWW 写入在此后 `1.2 s` 内静默吞掉用户在正常节点发起的取消关注或删购操作。根治须双管齐下：`chronyd` 强控时钟偏斜 `< 10 ms` 超限摘流 [[21]](https://chrony-project.org/doc/4.5/chronyc.html)，并将集合与计数表彻底迁往 `OR-Set` / `PN-Counter` [[3]](https://inria.hal.science/inria-00609399/document)。

## 第 6 章 · Runbook：异地多活跨区跑偏、CDC 积压、冲突漂移与灾难逃逸 12 步应急清单

收到异地多活数据面告警（跨区延迟突增、切流门禁红灯、流式对账 `P1` 差异或单地域失联）时，严格按下图四路排障树与 **12 项**量化检查单依序处置：

![异地多活异常按路由跑偏、复制积压、冲突漂移、逃逸护栏四路排障](assets/13-multi-region-data-reconcile/fig-09.svg)

- [ ] **1. 核查跨地域 SQL 穿回与归属一致性**：查代理指标 `cross_region_sql_total` 及 `performance_schema.threads`。**阈值**：**`跨区 SQL > 0`**。**动作**：对齐网关与存储代理 `uid_hash` 归属表版本号，阻断非本地域 VPC 写连接。
- [ ] **2. 校验旧主 Fencing 纪元与只读锁**：在备单元执行 `SELECT @@global.super_read_only, @@global.read_only;` 并核对 `_sre_cell_ownership.epoch`。**阈值**：备库 `read_only = 1` 且无旧 `epoch` 残留写。**动作**：立即锁死 `super_read_only = ON` 并 `KILL` 旧会话，导出残留 Binlog 对账。
- [ ] **3. 监控 CDC 延迟并联动切流熔断门禁**：查心跳表 `NOW(3) - heartbeat_src_ts`。**阈值**：延迟破 **`5 s`** 护栏。**动作**：自动熔断计划切流，拆解大事务并开启目标端 `WRITESET`（`16~32` 线程）并行回放。
- [ ] **4. 复算洪峰积压排空耗时**：执行 `python3 tools/arith.py repl_lag <peak_tps> <apply_tps> <burst_min> <post_tps>`。**阈值**：排空耗时 `> 维护窗口`。**动作**：推迟非紧急切流，限流非核心批处理写入以扩大净追赶带宽。
- [ ] **5. 守护 PG 逻辑复制槽磁盘水位**：查 `pg_replication_slots` 中 `pg_wal_lsn_diff`。**阈值**：滞留 WAL `> 32 GiB` 或盘满 `> 80%`。**动作**：锁死 `max_slot_wal_keep_size`；消费僵死超 `15 min` 时确认归档后删槽保主库。
- [ ] **6. 截断双向 CDC 乒乓回环**：核对双区抽取 QPS 与业务 TPS 比值。**阈值**：回放事务再次进入反向抽取流。**动作**：核查 **ClusterID** 过滤规则（MySQL `_cdc_tx_origin` / PG `origin = none`）。
- [ ] **7. 压制节点物理时钟偏斜**：执行 `chronyc tracking`。**阈值**：时钟偏斜 **`< 10 ms`**（`50 ms` 熔断）。**动作**：超标节点摘除 LWW 写流量并重启 `chronyd` 对齐 PTP 上游。
- [ ] **8. 清退资金与库存表违规 LWW**：审计双向同步白名单 DDL。**阈值**：余额/库存套用 LWW `> 0`。**动作**：核心交易迁回单元单写或 Saga，计数迁 **`PN-Counter`**，集合迁 **`OR-Set`**。
- [ ] **9. 动态校准流式对账复核窗口**：对比初筛差异率与二次复核消除率。**阈值**：假阳性激增且 CDC `p999` 逼近 `T_wait`（`5 s`）。**动作**：动态上调 **`T_wait > p999` 复制延迟**滤噪。
- [ ] **10. 闭环处置真差异告警**：核查二次复核与 `sync-diff-inspector` 树巡检结果。**阈值**：真差异 **`> 0 行`**。**动作**：升 **`P1`** 双人审批执行幂等订正 SQL，严禁全自动覆盖。
- [ ] **11. 按 `270 秒` 剧本执行灾难逃逸**：确认源机房全断非闪断达 **`60 s`**。**阈值**：失联 `>= 60 s`。**动作**：`60~90 s` 递增 `epoch` 封死旧区，`90~150 s` 目标脏切可写，`120~270 s` 网关 `0.5 s` 代转与 DNS 排空。
- [ ] **12. 灾后旧主重连离线核销**：源机房重连且本地 `epoch` 落后全局。**阈值**：经历过有损脏切。**动作**：**严禁自动追平**，离线提取分叉尾部 Binlog 导出差异核销单，补偿完毕再重做备库。

## 延伸阅读

- 📎 [DATA-05｜存储引擎｜静默损坏、逻辑误删与 PITR 恢复：端到端校验和、物理快照、日志回放速度与恢复演练算术](./05-corruption-backup-pitr.md) 与 [DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界](./07-clock-lease-fencing.md)：深入理解 WAL 归档恢复算术、物理时钟漂移边界以及存储层 Fencing Token 的数学证明。
- 📎 [DATA-09｜共识与协调｜跨服务数据一致性：2PC 阻塞窗口、Transactional Outbox、Saga 补偿、幂等键与实时对账](./09-2pc-saga-outbox.md)：详解跨单元转账与库存扣减所依赖的本地事务 Outbox 投递、Saga 正反向状态机与全局幂等键设计。
- 📎 [DATA-10｜数据库与多活｜主从复制与高可用切换：半同步退化、复制延迟雪崩、GTID 无损选主与代理层防脑裂](./10-mysql-pg-replication-ha.md) 与 [DATA-11｜数据库与多活｜水平分片与无锁变更：一致性哈希与双写迁移、gh-ost 在线 DDL 与元数据锁（MDL）阻塞链](./11-sharding-online-ddl.md)：掌握单单元内部同城高可用选主、GTID 位点对齐以及单元拆分扩缩容时的无锁迁移底功。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：对比承载全局路由表与强一致低频元数据的跨三地域 Multi-Raft / Paxos 分布式 SQL 集群架构。

## 参考文献

[1] AWS Well-Architected Framework. Reducing Fault Scope with Cell-Based Architectures (2023) [https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html](https://docs.aws.amazon.com/wellarchitected/latest/reducing-fault-scope-with-cell-based-architectures/reducing-fault-scope-with-cell-based-architectures.html)

[2] James C. Corbett, Jeffrey Dean et al. Spanner: Google's Globally-Distributed Database (USENIX OSDI, 2012) [https://research.google/pubs/spanner-googles-globally-distributed-database/](https://research.google/pubs/spanner-googles-globally-distributed-database/)

[3] Marc Shapiro, Nuno Preguiça, Carlos Baquero, Marek Zawirski. Conflict-Free Replicated Data Types (SSS, LNCS Vol. 6976, 2011) [https://inria.hal.science/inria-00609399/document](https://inria.hal.science/inria-00609399/document)

[4] Giuseppe DeCandia, Deniz Hastorun et al. Dynamo: Amazon's Highly Available Key-Value Store (ACM SOSP, 2007) [https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)

[5] Martin Kleppmann. How to Do Distributed Locking — Fencing Tokens & Storage-Layer Monotonic Checks (2016) [https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)

[6] Debezium Documentation. Debezium Architecture — Log-Based Change Data Capture & Incremental Snapshots (v2.7, 2024) [https://debezium.io/documentation/reference/stable/architecture.html](https://debezium.io/documentation/reference/stable/architecture.html)

[7] MySQL 8.0 Reference Manual. Replication with Global Transaction Identifiers (GTIDs) & server_id Loop Filtering (2024) [https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids.html)

[8] PostgreSQL 16 Documentation. Chapter 31: Logical Replication — Replication Slots, Origins & origin = none (2024) [https://www.postgresql.org/docs/16/logical-replication.html](https://www.postgresql.org/docs/16/logical-replication.html)

[9] MySQL 8.0 Reference Manual. Binary Log Transaction Dependency Tracking (WRITESET) & Multi-Threaded Applier (2024) [https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html](https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html)

[10] Uber Engineering. Storagetapper: Scalable Change Data Capture & Multi-Datacenter Replication at Uber (Uber Blog, 2018) [https://www.uber.com/blog/storagetapper/](https://www.uber.com/blog/storagetapper/)

[11] Andreas Andreakis, Ioannis Papapanagiotou. DBLog: A Generic Change-Data-Capture Framework for Watermark-Based Snapshots (Netflix TechBlog, 2019) [https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b)

[12] Redis Documentation. Active-Active Geo-Distribution (CRDBs) — Conflict-Free Replicated Data Types & Observed-Remove Sets (2024) [https://redis.io/docs/latest/operate/rs/databases/active-active/](https://redis.io/docs/latest/operate/rs/databases/active-active/)

[13] Peter Bourgon. Roshi: A Large-Scale CRDT System for Timestamped Events & LWW Clock Drift Pitfalls (SoundCloud Blog, 2014) [https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events](https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events)

[14] Hector Garcia-Molina & Kenneth Salem. Sagas (ACM SIGMOD, 1987) [https://dl.acm.org/doi/10.1145/38713.38742](https://dl.acm.org/doi/10.1145/38713.38742)

[15] Percona Toolkit Documentation. pt-table-checksum & pt-table-sync — Online Chunked Checksum Verification (2024) [https://docs.percona.com/percona-toolkit/pt-table-checksum.html](https://docs.percona.com/percona-toolkit/pt-table-checksum.html)

[16] PingCAP TiDB Documentation. sync-diff-inspector — Chunked Hash Comparison & Incremental Diff Verification (v8.1, 2024) [https://docs.pingcap.com/tidb/stable/sync-diff-inspector-overview](https://docs.pingcap.com/tidb/stable/sync-diff-inspector-overview)

[17] Apache Cassandra Documentation. Anti-Entropy Repair & Merkle Trees for Cross-Datacenter Synchronization (v5.0, 2024) [https://cassandra.apache.org/doc/stable/cassandra/operating/repair.html](https://cassandra.apache.org/doc/stable/cassandra/operating/repair.html)

[18] Jason Warner. October 21 Post-Incident Analysis — 43-Second Partition, MySQL Failover & 24-Hour Reconciliation (GitHub Blog, 2018) [https://github.blog/news-insights/company-news/october-21-post-incident-analysis/](https://github.blog/news-insights/company-news/october-21-post-incident-analysis/)

[19] GitLab Engineering. Postmortem of Database Outage of January 31 — Replication Lag Surge & WAL Retention (GitLab Blog, 2017) [https://about.gitlab.com/blog/2017/02/10/postmortem-of-database-outage-of-january-31/](https://about.gitlab.com/blog/2017/02/10/postmortem-of-database-outage-of-january-31/)

[20] AWS Route 53 Documentation. Application Recovery Controller (ARC) — Routing Control Data Plane & Cell Failover (2024) [https://docs.aws.amazon.com/r53recovery/latest/dg/what-is-route53-recovery.html](https://docs.aws.amazon.com/r53recovery/latest/dg/what-is-route53-recovery.html)

[21] Chrony Documentation. chronyc tracking & Sub-Millisecond NTP/PTP Clock Discipline (v4.5, 2024) [https://chrony-project.org/doc/4.5/chronyc.html](https://chrony-project.org/doc/4.5/chronyc.html)

[22] Cloudflare Engineering. A Byzantine Failure in the Real World & Multi-Region Control/Data Plane Isolation (Cloudflare Blog, 2020) [https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/](https://blog.cloudflare.com/a-byzantine-failure-in-the-real-world/)

---

上一篇：[DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md) · [目录](./README.md) · 下一篇：[DATA-14｜缓存与流存储｜内存缓存高可用：Redis 单线程阻塞、大 Key/热 Key、穿透击穿雪崩、fork 写时拷贝与槽迁移](./14-redis-cache-anomalies.md)
