# DATA-07｜共识与协调｜物理时钟、租约与脑裂防护：NTP/PTP 跃变、GC 停顿越界、Fencing Token 与 TrueTime 误差界

> **一句话**：石英晶振随温漂移、NTP 步进让墙上时间倒流、STW GC 与虚拟机热迁移冻结进程数秒——在异步网络与非同步硬件之上，任何把「本机时钟读数」直接等同于全局真实先后的分布式锁、主节点租约与最后写入胜出（LWW）策略，都会在停顿或跳变瞬间退化为静默覆盖与双主脑裂。
>
> 🎯 **这篇文档解决什么问题**：线上有状态系统常遇到四类难复现的故障——「NTP 校准或 UTC 闰秒插入瞬间，DNS 与网关耗时算出负数触发崩溃，或连接因超时错乱集中断开」、「接了高可用分布式锁，却在大促 Full GC 后出现双节点同时改写同一行数据的静默脏写」、「Raft 开启 Leader Lease 免网络本地读后，跨区抖动叠加百毫秒停顿导致读到过期旧主数据」、「分布式数据库在云宿主机热迁移后打印 `clock synchronization error` 主动退出」。本篇从晶振频偏与 POSIX 时钟源出发，把单调时钟契约、Fencing Token 存储拦截、租约安全算术、Spanner TrueTime $`2\epsilon`$ 提交等待与混合逻辑时钟（HLC）还原成可复算、可核查的工程防线。
>
> 使用方式：第 1 章拆解晶振频偏、`CLOCK_REALTIME` 与 `CLOCK_MONOTONIC`、NTP `Slew/Step`、PTP 硬件时间戳及虚拟化冻结；第 2 章剖析进程停顿越界盲区与存储端 Fencing Token 原子拦截；第 3 章推导 Leader Lease 上界并用 `tools/arith.py raft_lease` 复算余量；第 4 章对比 TrueTime $`2\epsilon`$ 与 HLC 全局事务定序代价；第 5 章复盘四起时钟与停顿故障案例。值班排障可直接翻至第 6 章执行 12 步量化 Runbook。文中公开数据核对于 2026 年 12 月。

## 导读 · 先给结论

- **超时、心跳与租约计时应绑定单调时钟（`CLOCK_MONOTONIC`），切勿读取可回拨墙上时钟（`CLOCK_REALTIME`）**。普通服务器石英晶振存在随温度变化的频偏（RFC 5905 按 `15 ppm` 估算频率容差，以 `500 ppm` 为可纠正频偏上限）[[2]](https://datatracker.ietf.org/doc/html/rfc5905)；`CLOCK_REALTIME` 在 NTP 步进（Step）或闰秒调整时可瞬间回跳数毫秒至 `1 s`，诱发负耗时崩溃（如 2017 年元旦闰秒时 Cloudflare 峰值约 `0.2%` 的 DNS 查询受影响 [[22]](https://blog.cloudflare.com/how-and-why-the-leap-second-affected-cloudflare-dns/)）；`CLOCK_MONOTONIC` 仅通过 `adjtimex` 微调斜率（Slew）保证采样恒满足 `t2 >= t1` [[3]](https://man7.org/linux/man-pages/man2/clock_gettime.2.html) [[5]](https://go.googlesource.com/proposal/+/master/design/12914-monotonic.md)。
- **客户端自以为持有锁无法抵御 STW GC 与调度冻结，正确性排他需靠存储层校验单调递增 Fencing Token**。持有 `10 s` TTL 锁的客户端若陷入 `12 s` Full GC 停顿，锁已在服务端过期易主，旧主苏醒发出的滞留写请求会静默覆盖新主结果 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)；唯有锁服务签发单调序号（ZooKeeper `zxid` 或 etcd `ModRevision`）且存储引擎原子拒收低序号写入（如 `#33 < #34`），才能阻断僵尸写。
- **Raft Leader Lease 免网络本地读依赖两侧单调时钟速率有界，重度 GC 停顿会迅速吃光安全余量** [[14]](https://doi.org/10.1145/74850.74870)。在 `500 ppm` 频偏、RTT `10 ms` 下，`1000 ms` 租约遇 `200 ms` GC 时有效窗口为 `789.0 ms`（漂移护栏 `1.00 ms`）；GC 升至 `750 ms` 时余量跌至 `239.0 ms` 逼近 `200 ms` 红线；`500 ms` 短租约遇 `50 ms` RTT 与 `400 ms` GC 仅剩 `49.5 ms`，随时跌破零界酿成脏读。
- **跨地域外部一致性没有免费午餐：要么靠 GPS + 原子钟把误差压进 $`\epsilon = 1\text{–}7\text{ ms}`$ 并付出 `2ε` 提交等待，要么用 HLC 换取不确定窗读重启与越界退出**。Spanner 选定提交时间戳后阻塞 `2ε`（$`\epsilon = 7\text{ ms}`$ 时等 `14 ms`）保证因果先后单调一致 [[17]](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)；CockroachDB 等采用混合逻辑时钟（HLC）[[18]](https://cse.buffalo.edu/tech-reports/2014-04.pdf)，靠不确定窗读重启消化偏移，并在本机偏移超 `max_offset`（典型 `500 ms`）时主动退出进程以守住线性一致。
- **墙上时钟 LWW（最后写入胜出）是高风险反模式**。通用 NTP 在长轮询间隔下误差可达数十毫秒 [[2]](https://datatracker.ietf.org/doc/html/rfc5905)，时钟偏快节点的写入会在偏差窗口内静默覆盖其他节点的合法新写。

本篇把四个数据维度压实到物理时间与进程活性边界：复制与共识推导 Leader Lease 频偏上界、Fencing Token 护栏与 TrueTime/HLC 定序；持久与事务剖析提交等待（Commit-Wait）与读重启怎样守住外部一致与快照隔离；吞吐与放大量化免 RTT 本地读收益、`2ε` 写延迟税与 STW GC / KVM Steal Time 对超时窗的侵蚀；分片与恢复确立时钟失步熔断退出、闰秒抹平与脑裂后版本核查基线。

![石英晶振漂移经四层放大后直接击穿分布式排他保证](assets/07-clock-lease-fencing/fig-01.svg)

| 章节 | 回答的线上问题 | 核心协议机制与内核接口 | 首选排障与复算工具 |
|---|---|---|---|
| 第 1 章 · 物理与单调时钟 | 为何 NTP 校准引发崩溃？VM 热迁移如何偷走时间？ | `±20–500 ppm` 晶振、`CLOCK_MONOTONIC`、chrony Slew/Step、PTP | `chronyc tracking`、`clocksource` |
| 第 2 章 · 分布式锁与令牌 | 为何加了锁仍双写覆盖？Redlock 争议核心在哪？ | STW GC 停顿越界、Fencing Token、etcd `ModRevision` | `etcdctl txn`、存储 CAS 条件写 |
| 第 3 章 · 租约读安全算术 | Leader Lease 多大不脏读？何时退回 ReadIndex？ | 相对频偏 $`\frac{1-\rho}{1+\rho}`$、RTT 扣减、CheckQuorum | `tools/arith.py raft_lease` |
| 第 4 章 · 全局事务定序 | 无原子钟怎么做跨区事务？偏移超 `500 ms` 为何退出？ | TrueTime `2ε`、HLC `(l, c)`、HLC 偏移熔断与读重启 | 系统表时钟监控、`ptp4l` |
| 第 5–6 章 · 案例与 Runbook | 撞见闰秒、负耗时或脑裂告警怎样五分钟定界止血？ | 四起时钟与停顿复盘 + 三路定界树 + 6 章 12 步核查表 | `vmstat`、`journalctl`、`dmesg` |

## 第 1 章 · 物理时钟与单调时钟：晶振温漂、NTP Slew/Step 校准、PTP 硬件时间戳与虚拟化冻结

服务器主板上不存在绝对匀速的理想时间，只有随温度、电压与老化改变振荡频率的石英晶体 [[2]](https://datatracker.ietf.org/doc/html/rfc5905)。从硬件计数器往上至事务层，时间不确定性逐层放大。

### 1.1 石英晶振温漂（ppm）、Linux `clocksource` 与虚拟化时间偷取

工业界用百万分比（ppm，$`1\text{ ppm} = 10^{-6}`$）度量晶振频偏。普通服务器石英晶振的频偏随温度波动：RFC 5905 按 `15 ppm` 估算频率容差（PHI），并在参考实现中把可纠正的频偏上限 `MAXFREQ` 设为 `500 ppm` [[2]](https://datatracker.ietf.org/doc/html/rfc5905)；Sundial 论文给出的生产网络振荡器频偏量级为 `±100 ppm` [[7]](https://www.usenix.org/conference/osdi20/presentation/li-yuliang)：`20 ppm` 常态温漂自由运行一天累计偏移 `1.73 s`；`500 ppm` 极端频偏每秒偏差 `0.5 ms`，一天累计偏移达 `43.2 s`。

Linux 内核通过硬件时钟源（`clocksource`）将晶振脉冲换算为纳秒 [[9]](https://docs.kernel.org/virt/kvm/x86/timekeeping.html)。x86_64 裸机首选恒定速率 `tsc`（Invariant TSC），经用户态 `vDSO` 零系统调用直读寄存器，单次 `clock_gettime()` 仅需 `15–25 ns`；一旦多路 CPU 插槽间 TSC 同步校验失败被标为 `unstable`，内核自动退化至 `hpet` 或 `acpi_pm`，每次读取陷入内核态读 I/O 端口耗时 `600–1500 ns`，高并发数据库的 CPU `sys%` 会随之上升 `20%` 以上（`15–25 ns`、`600–1500 ns` 与 `20%` 为经验量级，内核 KVM 计时文档没有这些数字，按自身环境实测为准）。

在云与虚拟化环境下，物理时间还会叠加两类瞬态冻结：

1. **VM 热迁移冻结**：KVM 跨宿主机热迁移最后一轮预拷贝须挂起全部 vCPU 传输剩余脏页，停机窗通常达 `50–500 ms`（写密集型大内存实例可达 `1–3 s`），客户机进程感知为时间跳跃。
2. **KVM Steal Time（`%st`）**：宿主机超卖时 vCPU 被剥夺物理核时间片。`vmstat` 中 `%st` 持续偏高时（本文按 `5%` 作告警线，属经验值），半虚拟化时钟 `kvm-clock` 虽与宿主机对齐，进程内的心跳与租约续期线程却会拿不到 CPU 而延迟；内核 KVM 计时文档讲的是另一面：热迁移期间中断无法投递，之后客户机时间需要追赶 [[9]](https://docs.kernel.org/virt/kvm/x86/timekeeping.html)。

```bash
# 核查当前硬件时钟源（裸机应为 tsc，KVM 虚机应为 kvm-clock）、退化日志与 Steal Time
$ cat /sys/devices/system/clocksource/clocksource0/current_clocksource
tsc
$ cat /sys/devices/system/clocksource/clocksource0/available_clocksource
tsc hpet acpi_pm
$ dmesg -T | grep -iE 'clocksource|tsc'
[Thu Dec  3 02:14:09 2026] clocksource: Switched to clocksource tsc
$ vmstat 1 2
procs -----------memory---------- ---swap-- -----io---- -system-- ------cpu-----
 r  b   swpd   free   buff  cache   si   so    bi    bo   in   cs us sy id wa st
 4  0      0 8421040 214320 4192800  0    0     0   128 4120 8310 22  4 74  0  0
```

### 1.2 POSIX 双时钟契约：`CLOCK_REALTIME` vs `CLOCK_MONOTONIC`

外部校时要求把跑快的日历表拨回来，而超时测量要求时间绝不倒流。POSIX `clock_gettime(2)` 为此拆分为两套正交接口 [[3]](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)：

![超时与耗时测量必须绑定单调时钟而非可回拨墙上时钟](assets/07-clock-lease-fencing/fig-02.svg)

- **`CLOCK_REALTIME`（墙上时钟）**：对齐 UTC 日历时间。执行 `settimeofday`、NTP 步进（Step）或 UTC 在 `23:59:59` 插入正闰秒（STEP 模式下重播该秒或时钟回退 `1 s`）时，读数会瞬时前跳或回拨 [[3]](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)。它仅用于日志时间戳与证书有效期，切勿用于超时判定、RTT 测量与租约计时（典型旧接口如 `gettimeofday()` 及 Go 1.9 前纯墙上时钟）。
- **`CLOCK_MONOTONIC`（单调时钟）**：自系统启动单调递增，不回拨，保证任意先后两次采样 `t2 >= t1` [[3]](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)。工程实现中还需辨析另外两个 Linux 近似时钟源：`CLOCK_MONOTONIC_RAW` 直读未受 NTP `adjtimex` 频偏补偿的裸硬件晶振计数（会以 `±20–500 ppm` 原始速率持续偏离真实秒长，不宜直接度量长周期分布式租约）；`CLOCK_MONOTONIC` 在宿主机或虚机挂起休眠（Suspend）期间会暂停走字，需跨休眠计时的守护进程应改读 `CLOCK_BOOTTIME` [[3]](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)。此外跨机器单调时钟起点不同，不可直接跨机比较。自 Go 1.9+ 起，`time.Now()` 在 `time.Time` 内同时封装墙上时间与 `clock_gettime(MONOTONIC)` 读数，`time.Since()` 自动走单调钟相减，但序列化为 JSON 或落库后单调尾标即被剥离 [[5]](https://go.googlesource.com/proposal/+/master/design/12914-monotonic.md)。Java 需区分 `System.nanoTime()`（单调）与 `currentTimeMillis()`（墙上）。

### 1.3 `chrony Slew/Step` 校准与 PTP（IEEE 1588）亚微秒硬件同步

现代 Linux 默认以 `chrony` 取代 `ntpd` 修正时钟偏移 [[4]](https://chrony-project.org/doc/4.5/chrony.conf.html)，包含两种模式：

1. **Slew（渐进微调）**：通过 `adjtimex()` 微调内核时钟频率，零回拨。传统 `ntpd` 限速 `500 ppm`（追平 `1 s` 需 `2000 s`）[[2]](https://datatracker.ietf.org/doc/html/rfc5905)；`chrony` 默认最大斜率为 `83333 ppm`（1/12），收敛快得多：`leapsecmode slew` 在 Linux 默认 `maxslewrate` 下约 `12 s` 消化 `1 s` 闰秒；要把闰秒平摊到全天，需要上游提供闰秒抹平（Leap Smearing：Google 为正午到正午的 24 小时线性抹平，AWS Time Sync 也自动抹平），并且不要混用抹平与不抹平的源，避免 `1 s` 撕裂 [[4]](https://chrony-project.org/doc/4.5/chrony.conf.html) [[8]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/set-time.html)。
2. **Step（瞬时步进）**：硬改 `CLOCK_REALTIME`。生产库应在 `/etc/chrony.conf` 限定 `makestep 1.0 3`——仅允许启动前 `3` 次轮询步进修正超 `1.0 s` 偏差，运行期全程采用 Slew [[4]](https://chrony-project.org/doc/4.5/chrony.conf.html)。

通用 NTP 因内核软中断排队与往返路径不对称，误差上界受 $`\epsilon \ge \delta/2 + \rho \Delta t`$ 限制（RFC 5905：快速局域网上数百微秒，轮询间隔拉长到 36 小时时为数十毫秒）[[2]](https://datatracker.ietf.org/doc/html/rfc5905)：NTP 用四戳公式 $`\theta = [(T_2 - T_1) + (T_3 - T_4)] / 2`$ 估算偏移时隐含去程与回程延迟相等的假设，一旦单向微突发拥塞令去程 ToR 交换机多排队 `8 ms` 而回程空闲，客户端便会产生 `4 ms` 的系统性校时偏差。为将误差压入微秒级，现代数据中心部署 PTP（IEEE 1588v2）[[6]](https://doi.org/10.1109/IEEESTD.2020.9120376)：网卡内置 PHC（PTP 硬件时钟）在 MAC/PHY 层锁存收发时间戳绕开内核协议栈抖动，配合透明时钟（Transparent Clock）交换机在报文头硬件累减每一跳队列驻留耗时，从物理层消除不对称排队偏差。Google Sundial 借硬件快速故障切换把跨机不确定界压至 `~100 ns` [[7]](https://www.usenix.org/conference/osdi20/presentation/li-yuliang)；AWS Time Sync 则通过 Nitro 向 EC2 暴露 `/dev/ptp0` PHC 设备提供微秒级硬件时钟界 [[8]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/set-time.html)。

```bash
$ chronyc tracking
Reference ID    : A9FEA97B (169.254.169.123)
Stratum         : 3
System time     : 0.000014892 seconds fast of NTP time
Frequency       : 14.628 ppm slow
Root delay      : 0.000412000 seconds
Root dispersion : 0.000318500 seconds
Leap status     : Normal
```

上述输出中晶振天然偏慢 `14.628 ppm` 已被锁相环补偿，残余偏移 `14.9 μs`，保守物理误差上界 `Root dispersion + 0.5 × Root delay = 0.525 ms`。若 `Leap status` 变为 `Not synchronised` 或偏移超 `100 ms`，应立即摘除该节点流量。

## 第 2 章 · 分布式锁、STW 停顿越界与 Fencing Token：进程暂停盲区与存储层单调拦截

就算全站换上 `CLOCK_MONOTONIC` 与 PTP 同步，应用仍无法仅靠本地计时守住排他锁安全性——时钟准时走字，不等于持锁线程仍在连续执行 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)。

### 2.1 效率锁 vs 正确性锁：12 s GC 停顿如何击穿 10 s TTL 排他锁

Kleppmann 指出使用分布式锁前应先分清效率（Efficiency）与正确性（Correctness）[[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)：若只为免做重复定时任务（效率锁），单点 Redis `SET key rand NX PX 10000` 足够；若为防止双节点并发写坏共享存储、造成账务错乱或元数据回滚（正确性锁），哪怕锁服务本身完全线性一致，无令牌校验的自动过期锁在进程停顿面前依然会失效：

![无令牌分布式锁遇 12 s GC 停顿必然引发晚到脏写覆盖](assets/07-clock-lease-fencing/fig-03.svg)

1. **获锁组装写入**：客户端 1 申请排他锁（`TTL = 10 s`）成功，组装写请求 `v1` 准备发往网络。
2. **陷入 `12 s` 冻结**：发包前一刻，客户端 1 触发 `12 s` STW Full GC（非 GC 语言同样会因缺页 Swap 换入、容器 CPU 节流、VM 热迁移或网络延迟陷入秒级挂起），续期线程同步冻结。
3. **`t = 10 s` 租约到期易主**：锁服务计满 `t = 10 s` 自动释放锁；客户端 2 合法获锁，向存储引擎写入最新状态 `v2` 并落盘成功。
4. **`t = 12 s` 苏醒脏写覆盖**：`t = 12 s` 时客户端 1 苏醒，发出滞留旧写 `v1`；无令牌校验的存储引擎直接接受覆盖，`v2` 静默丢失。在发包前检查本地 `System.nanoTime()` 剩余租约同样无法根治：即便检查通过瞬间租约尚余 `50 ms`，线程仍可在 `write()` 系统调用入核前被调度器抢占，或报文在交换机拥塞与 TCP 超时重传队列中滞留数秒，抵达存储层时锁早已易主 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)。

### 2.2 Redlock 争议剖析：为何五节点独立 Redis 锁进退失据

2016 年 Kleppmann 与 Redis 作者 antirez 围绕 Redlock（向 `5` 台独立 Redis 并发 `SET NX PX`，拿齐 `3` 台多数派且扣减耗时后视为获锁）展开讨论 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) [[11]](https://antirez.com/news/101)。从工程视角看，Redlock 存在三处硬伤：

1. **无单调递增 Fencing Token**：`5` 台互不通信的独立实例只存随机值，无法生成单调递增序号（`INCR` 重启即归零），遇到 `12 s` 停顿后下游存储无据拦截旧写 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)。
2. **持久化与重启违背多数派交集**：默认 `appendfsync everysec` 下节点掉电丢 `1 s` 锁状态，重启后立即重复授锁击穿多数派；若全开每次 `fsync` 落盘加延迟 `TTL` 重启（Delayed Restart），开销已不亚于标准 Raft 集群。
3. **安全性押注同步定时假设**：Raft/Paxos 把安全性与时钟解耦（停顿只影响活性而不裂双主），Redlock 则把安全性绑在网络延迟与停顿有界假设上。因此做效率去重用单主 Redis 即可，做正确性互斥应选用 etcd / ZooKeeper / Chubby 加存储层 Fencing Token [[12]](https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows.pdf)。

### 2.3 Fencing Token 闭环与 etcd / SQL 原子拦截实战

Google Chubby 的 Sequencer 与 Kleppmann 的 Fencing Token 将排他校验下沉至存储引擎原子比较 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) [[12]](https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows.pdf)：

![存储端拒绝低序号令牌可彻底阻断过期锁持有者脏写](assets/07-clock-lease-fencing/fig-04.svg)

锁服务每次授锁递增签发全局序号——客户端 1 获锁拿 `#33`（如 ZooKeeper `zxid` 或 etcd `ModRevision=33` [[13]](https://etcd.io/docs/v3.5/learning/api/)）后陷入 `12 s` GC 超越 `10 s` TTL；客户端 2 获锁拿 `#34` 写入 `v2`，存储引擎原子登记 `max_seen=34`；客户端 1 苏醒携旧号 `#33` 递交 `v1` 时，存储引擎校验 `33 < 34` 当场拒收。需要注意，客户端侧锁丢失监听回调（如 ZooKeeper Curator 的 `ConnectionState.LOST` 或 etcd `Session.Done()` 通道关闭）不能替代存储端校验：即便后台保活协程第一时间感知租约断连并取消上下文，工作线程在停顿前一刻已构造完毕塞入内核 TCP 发送缓冲区的写请求报文，或者刚通过本地布尔标志检查但尚未调 `send()` 的线程，仍会在网络重连瞬间抵达下游数据库；唯有把单调令牌比对放进目标存储引擎的同笔事务原子谓词内，才能闭合检查与执行之间的竞态窗口（TOCTOU）。

生产落盘拦截无需改存储内核，直接用事务 CAS 一步完成：

```bash
# 场景 A：etcd v3 租约锁 + Txn 校验锁键 CreateRevision = 33 仍未易主才准落盘
$ LEASE_ID=$(etcdctl lease grant 10 | awk '{print $2}')
$ etcdctl txn <<<'mod("/locks/shard-07") = "0"

put /locks/shard-07 "worker-1" --lease='"$LEASE_ID"'

'
$ etcdctl txn <<<'create("/locks/shard-07") = "33"

put /meta/shard-07/owner "worker-1-payload-v1"

'
```

```sql
-- 场景 B：PostgreSQL / MySQL 业务表内嵌 fencing_token 水位，单条原子 SQL 拒收旧号
UPDATE shard_allocation
SET payload = 'v1', owner_id = 'worker-1', fencing_token = 33, updated_at = NOW()
WHERE shard_id = 7 AND fencing_token < 33; -- 若已写入 #34，受影响行数 = 0，旧主立刻中止让位
```

HDFS QJM 的 `epoch`、Kafka 的 `controller_epoch`、Ceph 的 `osdmap epoch` 与 Raft 的 `Term`，本质都是存储端验号的 Fencing Token。

## 第 3 章 · 共识租约读（Leader Lease）安全算术：时钟频偏、网络 RTT 与 GC 停顿余量复算

上一篇 [`DATA-06`](./06-raft-paxos-quorum.md) 剖析了 Raft `ReadIndex` 线性一致读：虽省掉写日志，每次读仍需向多数派发起 `1` 次心跳 RTT 确认主身份 [[15]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)。跨可用区部署（RTT `2–50 ms`）且读 QPS 达十万级时，为省去这一次网络往返，工程界引入主节点租约（Leader Lease / LeaseRead）[[14]](https://doi.org/10.1145/74850.74870) [[16]](https://tikv.org/blog/lease-read/)——代价则是将线性一致安全边界重新绑定到两侧单调时钟的速率误差上。

### 3.1 租约相对频偏上界推导：为何双方单调钟误差按 $`(1-\rho)/(1+\rho)`$ 折算

Leader Lease 契约规定：Follower 回复心跳确认 Leader 身份后，在本地单调时钟走满名义租约时长 $`L`$（小于或等于最小 `ElectionTimeout`）前，不发起新选举也不投票给其他节点 [[15]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)。设单机单调时钟最大频偏为 $`\rho`$（内核上限 `500 ppm` 即 $`\rho = 5 \times 10^{-4}`$）[[2]](https://datatracker.ietf.org/doc/html/rfc5905)，考虑最坏对向偏离：

- **Follower 单调钟按最快上限 $`1 + \rho`$ 运转**：名义 $`L`$ 毫秒租约在真实物理时间中仅持续 $`\Delta t_{\text{real}} = \frac{L}{1 + \rho}`$ 即告期满并开始选新主。
- **旧 Leader 单调钟按最慢下限 $`1 - \rho`$ 运转**：在 $`\Delta t_{\text{real}}`$ 内旧主本地单调钟仅推进 $`L_{\text{eff}} = L \cdot \frac{1 - \rho}{1 + \rho}`$。名义租约与折算有效租约之差即为时钟漂移护栏 $`\Delta_{\text{drift}} = L - L_{\text{eff}} = L \cdot \frac{2\rho}{1 + \rho} \approx 2\rho L`$。

此外，Leader 通常以发出心跳广播时刻作为租约起点 [[15]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf) [[16]](https://tikv.org/blog/lease-read/)，须扣除心跳确认往返延迟 $`\text{RTT}`$；且旧主在判定租约未过期后、真正读本地状态机返回前随时可能遭遇时长 $`T_{\text{GC}}`$ 的 STW GC 或调度挂起。扣除三项损耗后，免通信本地读的真实安全窗口 $`W_{\text{safe}}`$ 为：

$$
W_{\text{safe}} = L \cdot \frac{1 - \rho}{1 + \rho} - \text{RTT} - T_{\text{GC}}
$$

一旦 $`W_{\text{safe}} \le 0`$，远端多数派已选出更高 Term 的新主承接新写入，而停顿中的旧主仍自认持有租约，直接向客户端返回过期脏数据（Stale Read）。

### 3.2 `tools/arith.py raft_lease` 生产余量复算：GC 停顿是主要损耗项

用 `tools/arith.py raft_lease <lease_ms> <max_drift_ppm> <rtt_ms> <gc_pause_ms>` 复算五组生产工况与一组越界脑裂对照：

```bash
$ python3 tools/arith.py raft_lease 1000 200 2 50     # 同城低停顿稳态
drift guard 0.40 ms, safe window +947.60 ms -> SAFE
$ python3 tools/arith.py raft_lease 1000 500 10 200   # 常规生产安全配置
drift guard 1.00 ms, safe window +789.00 ms -> SAFE
$ python3 tools/arith.py raft_lease 1000 500 50 500   # 跨区 RTT 叠加中等 GC
drift guard 1.00 ms, safe window +449.00 ms -> SAFE
$ python3 tools/arith.py raft_lease 1000 500 10 750   # 重度 GC 逼近红线
drift guard 1.00 ms, safe window +239.00 ms -> SAFE
$ python3 tools/arith.py raft_lease 500 500 50 400    # 短租约高危配置
drift guard 0.50 ms, safe window +49.50 ms -> SAFE
$ python3 tools/arith.py raft_lease 500 500 50 500    # 停顿越界触发脑裂脏读
drift guard 0.50 ms, safe window -50.50 ms -> UNSAFE (split-brain risk)
```

![GC 停顿升至 750 ms 会将 1000 ms 租约余量压近警戒线](assets/07-clock-lease-fencing/fig-05.svg)

1. **纯晶振频偏仅耗毫厘，进程停顿占去九成余量**：即便按 `500 ppm` 极值折算，`1000 ms` 租约的漂移护栏仅 `1.00 ms`（`200 ppm` 下为 `0.40 ms`，`500 ms` 租约下为 `0.50 ms`）；把有效窗口从 `947.6 ms` 压到 `789.0 ms`、`449.0 ms` 直至 `239.0 ms` 的主要是网络 `RTT` 与 `750 ms` 级进程停顿。
2. **生产最小安全窗口红线应守住 `200 ms`（`200.0 ms`）**：第 5 组将租约缩至 `500 ms` 叠加 `50 ms` RTT 与 `400 ms` GC 后仅余 `49.5 ms`，GC 稍涨至 `500 ms` 即跌为 `-50.50 ms` 越过安全边界。
3. **重 GC 运行时应回退批量 `ReadIndex`**：TiKV（Rust 无 GC）采用 LeaseRead [[16]](https://tikv.org/blog/lease-read/)——它在提议写入时记下时刻 `start`，等该写入应用后把租约续到 `start` 加 `9 s`，低于默认 `10 s` 选举超时，保证脑裂时新主选出前旧主租约已过期；Raft 论文也要求主动禅让前旧主先让租约失效 [[15]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)。反之，运行在大堆 JVM 或超卖云虚机上的共识组件应关闭纯时钟 LeaseRead，改用合并批次的 `ReadIndex`（千次并发读共享 `1 次心跳 RTT`），将安全性与时钟解耦 [[13]](https://etcd.io/docs/v3.5/learning/api/) [[15]](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)。

## 第 4 章 · 全局事务定序：Spanner TrueTime 2ε 提交等待、混合逻辑时钟（HLC）与读重启

当分布式数据库（Spanner、CockroachDB、TiDB）拆分为上万个跨地域分片后，客户端在美东提交事务 $`T_1`$ 成功后立即在美西发起事务 $`T_2`$——怎样在不设单点授时器（TSO）跨洋 RTT 瓶颈的前提下，保证 $`T_2`$ 的时间戳严格大于 $`T_1`$（即外部一致性 External Consistency）[[17]](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)？

### 4.1 Spanner TrueTime API 与 `2ε` 提交等待（Commit-Wait）数学证明

Google Spanner 用机房专有硬件把时钟误差的绝对上界 $`\epsilon`$ 显式暴露给事务引擎 [[17]](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)：每个数据中心配置一组 Time Master：多数接带专用天线的 GPS 接收机，其余（Armageddon master）配原子钟，两类时间参考故障模式不同；存储节点每 `30 s` 校时一次，校时间隔内按最坏 `200 ppm` 漂移率张开不确定锯齿，使常规 `ε = 1–7 ms`（多数时间约 `4 ms`）；Sundial 论文在 500 余台机器的测试床上把数据中心内的不确定界做到约 `100 ns`，并演示可把数据中心内 Spanner 的提交等待缩短 3–4 倍 [[7]](https://www.usenix.org/conference/osdi20/presentation/li-yuliang)。

TrueTime API 直接返回包络真实绝对时间 $`t_{\text{abs}}`$ 的闭区间 `TT.now() = [earliest, latest]`（半宽 $`\epsilon`$），并提供 `TT.after(t)`（仅当 `TT.now().earliest > t` 时为真）。Spanner 借两条规则保证全球外部一致 [[17]](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)：

1. **Start 选号**：事务 $`T_1`$ 发起提交（物理时刻 $`t_{\text{start\_commit}}(T_1)`$）时，取区间右端点定下提交戳 $`s_1 \ge \text{TT.now().latest} \ge t_{\text{start\_commit}}(T_1)`$。
2. **Commit-Wait 阻塞**：协调者阻塞等待至 `TT.after(s1)` 为真才释放锁并向客户端返回成功（解锁物理时刻满足 $`t_{\text{abs\_commit}}(T_1) > s_1`$）。

对任意在 $`T_1`$ 提交完成后才启动的事务 $`T_2`$（$`t_{\text{abs\_start}}(T_2) > t_{\text{abs\_commit}}(T_1)`$），其选号时刻必满足：

$$
s_1 < t_{\text{abs\_commit}}(T_1) < t_{\text{abs\_start}}(T_2) \le \text{TT.now().latest} \le s_2 \implies s_1 < s_2
$$

以 `ε = 7 ms` 推演为何需要等待 `2ε = 14 ms`：

![Spanner 提交等待 2ε 使时间戳顺序严格对齐真实先后](assets/07-clock-lease-fencing/fig-06.svg)

物理 `7 ms` 处 $`T_1`$ 发起提交，本机 `TT.now() = [0, 14]`，协调者取右端点 `s1 = 14 ms`；为等到 `TT.after(14)`（左端点越过 `14 ms`），在 $`\epsilon = 7\text{ ms}`$ 恒定时需从物理 `7 ms` 阻塞 `2ε = 14 ms` 至物理 `21 ms` 解锁（该等待与跨区 Paxos 复制并行重叠 [[17]](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)）。此后 $`T_2`$ 在 `[21, 28]` 启动并于 `[21, 32]` 选号，即便 $`T_2`$ 所在节点慢足 $`\epsilon = 7\text{ ms}`$，其 `TT.now().latest` 仍满足 `>= 21 ms`，必有 `s2 > s1 = 14 ms`。论文写的剔除条件是：机器时钟频率偏移超出按元器件规格与运行环境推出的最坏上界时被剔除；时间主节点不可用等故障则会让整个机房的 $`\epsilon`$ 上升 [[17]](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)。

### 4.2 混合逻辑时钟（HLC）、不确定区间读重启与 `500 ms` 越界熔断

缺乏原子钟的通用云环境只能在普通 NTP（配置 `max_offset = 250–500 ms`）上运行，若每次写事务等待 `2 × 500 ms = 1 s` 则延迟过高。Kulkarni 等人提出的混合逻辑时钟（HLC）[[18]](https://cse.buffalo.edu/tech-reports/2014-04.pdf) 被 CockroachDB 用作事务时间戳 [[19]](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer)。

HLC 用二元组 `(l, c)` 表示时间戳：`l` 记录迄今见过的最大物理时间（本机 `pt` 或收到的 RPC 消息 `l_msg`），逻辑分量 `c` 在物理时间未推进或遇回拨时递增追赶——具体而言，收到携带 `(l_msg, c_msg)` 的消息时先置 `l' = max(l, l_msg, pt)`，若 `l'` 同时等于 `l` 与 `l_msg` 则取 `c' = max(c, c_msg) + 1`，若仅等于 `l`（或 `l_msg`）则令对应计数器加 `1`，而一旦本机物理时间 `pt` 严格超越旧水位则重置 `c' = 0` [[18]](https://cse.buffalo.edu/tech-reports/2014-04.pdf)。HLC 零硬件开销即可保证单调递增与跨 RPC 因果传递，但无法感知经数据库外部传递的因果关系。CockroachDB 为此用「读侧重试」替代「写侧等待」[[19]](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer) [[20]](https://jepsen.io/analyses/cockroachdb-beta-20160829)：

1. **不确定窗读重启（Read Restart）**：设 `max_offset = 500 ms`。读事务 $`T_2`$ 以 $`t_{\text{read}}`$ 扫描时，若遇到版本时间戳落在不确定区间 `(t_read, t_read + max_offset]` 内，无法分辨真实先后，当场触发 `ReadWithinUncertaintyIntervalError` 推高读时间戳重试。时钟越飘，热点冲突读尾延迟越高。
2. **越界主动退出熔断**：读重启成立的前提是任意两节点偏差不超 `max_offset`。CockroachDB 持续向对端采样物理时钟差，当本机与至少半数节点的偏移达到 `80% × max_offset`（默认 `500 ms` 时即 `400 ms`）时，节点立即崩溃退出 [[19]](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer)。Jepsen 指出这一保护并不完美：从偏移越界到节点自停之间仍有数秒窗口可能出现事务异常 [[20]](https://jepsen.io/analyses/cockroachdb-beta-20160829)。

### 4.3 四种分布式时间与定序方案全景取舍

![四种分布式时间与定序方案在硬件依赖与尾延迟上的取舍](assets/07-clock-lease-fencing/fig-07.svg)

表中最需规避的是第 1 行 NTP + 墙上时钟 LWW：在通用 NTP `10–100 ms` 误差下，时钟偏快节点的旧写会静默覆盖偏慢节点的新写且零报错。除满足交换结合幂等的原生 CRDT 外（见 [`DATA-13`](./13-multi-region-data-reconcile.md)），不要在核心业务表裸用物理时间戳 LWW [[1]](https://doi.org/10.1145/359545.359563) [[20]](https://jepsen.io/analyses/cockroachdb-beta-20160829)。

## 第 5 章 · 四起时钟跃变与停顿越界故障复盘

时钟与停顿故障平时很少在常规压测中暴露，一旦全球闰秒或云宿主机批量热迁移触发，往往同步波及整片集群：

![闰秒事故与停顿越界场景印证单调钟与误差熔断的必要性](assets/07-clock-lease-fencing/fig-08.svg)

- **【公开事故·媒体报道】2012-06 Reddit 等站点闰秒 CPU 空转**：UTC 插入正闰秒时，Linux 内核（2.6.22–3.3 部分版本）回拨 `CLOCK_REALTIME` `1 s` 却漏调 `clock_was_set()` 更新高精度定时器 `hrtimer` 基线 [[21]](https://lwn.net/Articles/504744/)。结果 hrtimer 整体超前 `1 s`，不足 `1 s` 的定时器一设即到期，周期定时器反复到期重设，表现为负载骤升 [[21]](https://lwn.net/Articles/504744/)；据 Wired 采访，Reddit 运行在 Java 上的 Cassandra 进程陷入空转耗尽 CPU，站点约 `30–40` 分钟基本不可用、完全离线约 `1.5` 小时，重启服务器后恢复 [[23]](https://www.wired.com/2012/07/leap-second-glitch-explained/)。此后生产普遍改用 `chrony` `leapsecmode slew` 或 `24 h` 闰秒抹平源 [[4]](https://chrony-project.org/doc/4.5/chrony.conf.html)。
- **【公开事故】2017-01 Cloudflare RRDNS 闰秒崩溃**：2017 年元旦正闰秒期间，用 Go 编写的 DNS 服务 RRDNS 因当时 `time.Now()` 不保证单调，闰秒回拨让测得的上游解析器 RTT 为负，多次平滑后的值变负并传给 `rand.Int63n`（入参为负即 `panic`），部分 CNAME 解析失败，峰值约 `0.2%` 的 DNS 查询受影响 [[22]](https://blog.cloudflare.com/how-and-why-the-leap-second-affected-cloudflare-dns/)。复盘发出时 Go 的单调时钟提案已在 issue 12914 中讨论，复盘也引用了它；该设计随后在 Go 1.9 落地，`time.Time` 开始内嵌单调钟读数 [[5]](https://go.googlesource.com/proposal/+/master/design/12914-monotonic.md)。
- **【公开事件·审计报告】2016-02 Kleppmann 的 Redlock 安全性分析 +【示意】云虚机热迁移触发 HLC 偏移自停**：Kleppmann 在 2016-02 论证无 Fencing Token 的时钟锁无法抵御 Full GC 停顿 [[10]](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)，原文举的真实例子是 HBase 曾因 GC 停顿超过租约出过这类问题。示意场景：某云虚机热迁移冻结较久，恢复后与其他节点的时钟偏移超过 HLC 数据库允许的上限，节点按 4.2 节的偏移保护崩溃退出 [[19]](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer)；收窄这类窗口的手段包括 AWS Time Sync 的本地 PTP 硬件时钟，以及 Sundial 在数据中心测试床上做到的约 `100 ns` 不确定界 [[7]](https://www.usenix.org/conference/osdi20/presentation/li-yuliang) [[8]](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/set-time.html)。

## 第 6 章 · Runbook：时钟漂移、租约越界与脑裂防护 12 步量化排障清单

线上出现疑似双主脏写、分布式数据库节点因时钟偏移退出或负耗时崩溃时，按三路定界树与 12 步清单快速止血：

![时钟漂移与脑裂排障按本机时钟、租约余量、存储令牌三路定界](assets/07-clock-lease-fencing/fig-09.svg)

- [ ] **1. 秒级核查本机 NTP 偏移与物理误差上界**：执行 `chronyc tracking` 与 `chronyc sources -v`。判据：`Leap status` 为 `Normal`，`System time` 偏移 `< 5 ms`，误差上界 `Root dispersion + 0.5 * Root delay < 10 ms`；超 `100 ms` 立即摘除节点读流量，待 Slew 追平后再恢复。
- [ ] **2. 封堵运行期 NTP Step 回拨与混部闰秒源**：检查 `/etc/chrony.conf`。判据：设为 `makestep 1.0 3` 并清退定时 `ntpdate` 脚本；全集群统一采用 `leapsecmode slew` 或同一云厂商 Smear 源，避免混部产生 `1 s` 偏移撕裂。
- [ ] **3. 审计硬件 `clocksource` 防止 TSC 退化为 `hpet`**：执行 `cat /sys/devices/system/clocksource/clocksource0/current_clocksource`。判据：裸机应为 `tsc`（或核查 TSC 同步标志），KVM 虚机应为 `kvm-clock`；若退化为 `hpet` 导致 `sys%` 上升，排查多路 NUMA BIOS 设置并迁移主机。
- [ ] **4. 监控虚拟化 Steal Time 与热迁移停顿**：执行 `vmstat 1 10` 检查末列 `st`。判据：共识与存储节点常态 `%st < 1%`；一旦持续 `%st > 5%` 或遇热迁移百毫秒冻结，立即迁出超卖宿主机并配置跨物理机强反亲和。
- [ ] **5. 接入云内硬件 PTP 时钟（PHC）压窄不确定窗**：核查 `/dev/ptp0` 与 `ethtool -T eth0`。判据：对 CockroachDB 或金融定序集群启用 `chrony` `refclock PHC /dev/ptp0`，把本机误差界压入 `< 100 μs`。
- [ ] **6. 清退业务代码中的墙上时钟差值计算**：扫描 `gettimeofday()`、Java `currentTimeMillis()`、Python `time.time()` 及反序列化时间戳相减逻辑。判据：超时与延迟测量一律改绑 `CLOCK_MONOTONIC`（Go 1.9+ `time.Since`、Java `System.nanoTime()`、Rust `Instant::now()`），跨节点展示耗时差加 `max(0, delta)` 钳位。
- [ ] **7. 用 `arith.py raft_lease` 复算共识租约真实安全余量**：采集跨区 p999 `RTT` 与进程 p9999 `GC` 停顿，运行 `python3 tools/arith.py raft_lease <lease_ms> 500 <rtt_ms> <gc_ms>`。判据：安全窗口应 `>= 200 ms`；若因 `750 ms` 重度 GC 或短租约跌破红线（如仅剩 `49.5 ms`），立即关停 `LeaseRead` 切回 `ReadIndex`。
- [ ] **8. 校验 Raft 选举超时与 `CheckQuorum` 联动护栏**：核对 etcd / TiKV 配置。判据：满足 `ElectionTimeout >= 10x RTT`（且 `>= 5x HeartbeatInterval`），开启 `CheckQuorum = true` 与 `PreVote = true`（见 [`DATA-06`](./06-raft-paxos-quorum.md)），确保孤岛旧主按期退位。
- [ ] **9. 补齐正确性分布式锁的存储端 Fencing Token 校验**：审计资金、库存与分片主控加锁链路。判据：清退无序号随机字符串锁（含 Redlock），统一接入 etcd `ModRevision` / `CreateRevision` 或 ZooKeeper `zxid`，并在存储写事务内执行 `WHERE fencing_token < :token` 原子拦截。
- [ ] **10. 消除持锁与持租约进程的 Swap 与秒级 GC 毛刺**：检查 `vm.swappiness` 与 JVM Safepoint 日志。判据：执行 `swapoff -a`，JVM 升级低停顿 ZGC/G1 并将 p9999 STW 压在租约 TTL 的 `1/5` 以内。
- [ ] **11. 规范处置 HLC 越界退出（`> 500 ms`）告警**：当 CockroachDB 节点因偏移越界（默认达到 `max_offset` `500 ms` 的 80%，即 `400 ms`）退出时，核查 `clock_offset_meannanos`。判据：不要调大 `--max-offset` 强拉进程；应先修复本机 NTP/PTP 使偏移稳定 `< 10 ms` 后再拉起入群。
- [ ] **12. 清查多活链路中的物理墙上时钟 LWW 静默丢写**：审计 Cassandra 与双向同步写入规则。判据：核心表避免裸用 `CLOCK_REALTIME` 做 LWW 覆盖，统一改为单主定序、版本号 CAS 或原生 CRDT。

## 延伸阅读

- 📎 [DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md)：对照本篇 Leader Lease 的时钟速率假设，掌握与物理时钟解耦的多数派提交与 `ReadIndex` 协议。
- 📎 [DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)：深入签发 `ModRevision` 与 `zxid` 的 etcd / ZooKeeper 内部，排查磁盘慢写与会话闪断风暴。
- 📎 [DATA-12｜数据库与多活｜分布式数据库架构与运维：Spanner/TiDB/CockroachDB 分片分裂、两阶段提交尾延迟与热点打散](./12-newsql-distributed-sql.md)：横向对比 TrueTime `2ε`、中心化 PD TSO 与 HLC 在跨分片两阶段提交中的尾延迟表现。
- 📎 [DATA-13｜数据库与多活｜异地多活数据面：单元化分片路由、CRDT/LWW 双向同步冲突、CDC 延迟护栏与跨地域对账](./13-multi-region-data-reconcile.md)：拆解跨区双写下 LWW 丢数机理、CRDT 收敛边界与准实时对账修复。
- 📎 [DATA-15｜缓存与流存储｜缓存与数据库一致性：Cache-Aside 并发脏写、延迟双删盲区、CDC 异步失效与 Lease 租约护栏](./15-cache-db-consistency.md)：看缓存层如何借 Lease 租约令牌消除读写并发回填脏数据。
- 📎 [DATA-22｜索引｜数据工程算术速查：七组公式、适用条件与复算脚本](./22-data-arithmetic.md)：汇总 `raft_lease` 公式适用前提及全书核心算术速查。
- 📎 兄弟系列 [`SRE-System`](https://zyaochen.github.io/sre-system/) 与 [`SRE-Network`](https://zyaochen.github.io/sre-network/)：Linux `vDSO` 与 KVM 调度细节见 `SRE-System`；数据中心 PTP 硬件时间戳交换网络见 `SRE-Network`。

## 参考文献

[1] Leslie Lamport. Time, Clocks, and the Ordering of Events in a Distributed System (Communications of the ACM, 1978) [https://doi.org/10.1145/359545.359563](https://doi.org/10.1145/359545.359563)

[2] David L. Mills, Jim Martin, Jack Burbank & William Kasch. IETF RFC 5905: Network Time Protocol Version 4: Protocol and Algorithms Specification (2010) [https://datatracker.ietf.org/doc/html/rfc5905](https://datatracker.ietf.org/doc/html/rfc5905)

[3] Linux man-pages Project. clock_gettime(2) — Linux Manual Page (2024) [https://man7.org/linux/man-pages/man2/clock_gettime.2.html](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)

[4] Miroslav Lichvar. chrony.conf(5) — chrony Configuration File Documentation (2024) [https://chrony-project.org/doc/4.5/chrony.conf.html](https://chrony-project.org/doc/4.5/chrony.conf.html)

[5] Russ Cox. Proposal: Monotonic Elapsed Time Measurements in Go (Go Design Document, 2017) [https://go.googlesource.com/proposal/+/master/design/12914-monotonic.md](https://go.googlesource.com/proposal/+/master/design/12914-monotonic.md)

[6] IEEE Instrumentation and Measurement Society. IEEE Std 1588-2019: IEEE Standard for a Precision Clock Synchronization Protocol for Networked Measurement and Control Systems (2019) [https://doi.org/10.1109/IEEESTD.2020.9120376](https://doi.org/10.1109/IEEESTD.2020.9120376)

[7] Yuliang Li, Gautam Kumar, Hema Hariharan, Hassan Wassel, Peter Hochschild, Dave Platt, Simon Sabato, Minlan Yu, Nandita Dukkipati, Prashant Chandra & Amin Vahdat. Sundial: Fault-tolerant Clock Synchronization for Datacenters (USENIX OSDI, 2020) [https://www.usenix.org/conference/osdi20/presentation/li-yuliang](https://www.usenix.org/conference/osdi20/presentation/li-yuliang)

[8] Amazon Web Services. Amazon EC2 User Guide: Set the Time for Your Linux Instance (2024) [https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/set-time.html](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/set-time.html)

[9] Linux Kernel Documentation. KVM x86 Timekeeping (2024) [https://docs.kernel.org/virt/kvm/x86/timekeeping.html](https://docs.kernel.org/virt/kvm/x86/timekeeping.html)

[10] Martin Kleppmann. How to do distributed locking (2016) [https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)

[11] Salvatore Sanfilippo (antirez). Is Redlock safe? (2016) [https://antirez.com/news/101](https://antirez.com/news/101)

[12] Mike Burrows. The Chubby Lock Service for Loosely-Coupled Distributed Systems (USENIX OSDI, 2006) [https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows.pdf](https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows.pdf)

[13] etcd Authors. etcd v3.5 Documentation: Interacting with etcd (CNCF, 2024) [https://etcd.io/docs/v3.5/learning/api/](https://etcd.io/docs/v3.5/learning/api/)

[14] Cary G. Gray & David R. Cheriton. Leases: An Efficient Fault-Tolerant Mechanism for Distributed File Cache Consistency (ACM SOSP, 1989) [https://doi.org/10.1145/74850.74870](https://doi.org/10.1145/74850.74870)

[15] Diego Ongaro. Consensus: Bridging Theory and Practice (Stanford University Ph.D. Dissertation, 2014) [https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)

[16] Siddon Tang. How TiKV Uses "Lease Read" to Guarantee High Performances, Strong Consistency and Linearizability (TiKV Blog, 2020) [https://tikv.org/blog/lease-read/](https://tikv.org/blog/lease-read/)

[17] James C. Corbett et al. Spanner: Google's Globally-Distributed Database (USENIX OSDI, 2012) [https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett](https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett)

[18] Sandeep S. Kulkarni, Murat Demirbas, Deepak Madeppa, Bharadwaj Avva & Marcelo Leone. Logical Physical Clocks and Consistent Snapshots in Globally Distributed Databases (Technical Report, 2014) [https://cse.buffalo.edu/tech-reports/2014-04.pdf](https://cse.buffalo.edu/tech-reports/2014-04.pdf)

[19] Cockroach Labs. CockroachDB Architecture: Transaction Layer (2024) [https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer)

[20] Kyle Kingsbury. Jepsen: CockroachDB beta-20160829 (Jepsen.io, 2017) [https://jepsen.io/analyses/cockroachdb-beta-20160829](https://jepsen.io/analyses/cockroachdb-beta-20160829)

[21] Jonathan Corbet. Leaping seconds and looping servers (LWN.net, 2012) [https://lwn.net/Articles/504744/](https://lwn.net/Articles/504744/)

[22] John Graham-Cumming. How and why the leap second affected Cloudflare DNS (Cloudflare Blog, 2017) [https://blog.cloudflare.com/how-and-why-the-leap-second-affected-cloudflare-dns/](https://blog.cloudflare.com/how-and-why-the-leap-second-affected-cloudflare-dns/)

[23] Robert McMillan & Cade Metz. The Inside Story of the Extra Second That Crashed the Web (WIRED, 2012) [https://www.wired.com/2012/07/leap-second-glitch-explained/](https://www.wired.com/2012/07/leap-second-glitch-explained/)

---

上一篇：[DATA-06｜共识与协调｜多数派共识算术：Raft 选主与日志提交、ReadIndex 线性一致读、Pre-Vote 与网络分区行为](./06-raft-paxos-quorum.md) · [目录](./README.md) · 下一篇：[DATA-08｜共识与协调｜元数据控制面高可用：etcd BoltDB 配额锁死、碎片压缩、Watch 内存风暴与 ZooKeeper 会话闪断](./08-etcd-zk-controlplane.md)