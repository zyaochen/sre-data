/* ==========================================================================
   SRE-Data 手绘交互游乐场 · Modules
   8 个模块：缓存三异常 / MVCC 写偏斜 / Raft 法定组 / 2PC vs Saga / B 树 vs LSM
   写放大 / Kafka ISR 复制 / Redis 热 Key+ fork CoW / 数据剧场导航。
   引擎见 pg_core.js (window.PG)；缓存回源与 Bloom 口径对齐 calc/14.py。
   ========================================================================== */
(function () {
  "use strict";

  const PG = window.PG;
  const { appState, awardBadge } = PG;
  const {
    $, esc, f1, toneVar, mkRng, hashSeed,
    sketchLine, sketchArrow, sketchRect, sketchCircle, sketchZigzag, sketchSpeechBubble,
    svgText, measureApprox, formatTs, wrapSvg,
    renderStatusCard, renderExplainer,
    setCaption, setPlaybackUI, stopPlayback,
  } = PG;

  function toneCls(kind) { return kind === "bad" ? "red" : kind === "warn" ? "amber" : "green"; }

  /* =========================================================================
     TAB 0: 缓存穿透/击穿/雪崩（DATA-14，calc/14.py model2 口径）
     ========================================================================= */

  const tabCache = {
    totalQps: 100000, baseHit: 99.5, curHit: 95.0, scenario: "miss", // miss | bloom
    baseDb() { return this.totalQps * (1 - this.baseHit / 100); },
    originQps() {
      const drop = Math.max(0, (this.baseHit - this.curHit) / 100);
      return this.baseDb() + this.totalQps * drop;
    },
    render() {
      const W = 780, H = 440;
      const base = this.baseDb(), cur = this.originQps(), mult = cur / base;
      let svg = "";
      // Layers: client -> cache -> origin
      svg += sketchRect(60, 80, 150, 110, { seed: "c-cli", fill: "var(--blue-fill)", stroke: "var(--blue-stroke)", width: 2, shadow: true });
      svg += svgText(135, 120, "客户端", { size: 14, weight: 800, fill: "var(--blue-text)" });
      svg += svgText(135, 146, "QPS 10 万", { size: 11, mono: true, fill: "var(--blue-text)" });

      svg += sketchRect(320, 80, 190, 110, { seed: "c-cache", fill: this.curHit >= this.baseHit - 0.4 ? "var(--green-fill)" : "var(--amber-fill)", stroke: "var(--ink)", width: 2.2, shadow: true });
      svg += svgText(415, 112, this.scenario === "bloom" ? "Cache + Bloom" : "Cache", { size: 14, weight: 800, fill: "var(--ink)" });
      svg += svgText(415, 138, `命中率 ${this.curHit.toFixed(1)}%`, { size: 11.5, mono: true, fill: this.curHit < this.baseHit - 0.4 ? "var(--amber-text)" : "var(--green-text)" });
      svg += svgText(415, 164, this.scenario === "bloom" ? "空 Key 在布隆层先被拦" : "miss→回源", { size: 10.5, fill: "var(--ink-muted)" });

      const dbTone = mult > 6 ? "red" : mult > 2.5 ? "amber" : "green";
      svg += sketchRect(610, 80, 150, 110, { seed: "c-db", fill: `var(--${dbTone}-fill)`, stroke: "var(--ink)", width: 2.2, shadow: true });
      svg += svgText(685, 112, "数据库", { size: 14, weight: 800, fill: "var(--ink)" });
      svg += svgText(685, 138, `${Math.round(cur).toLocaleString()} QPS`, { size: 11.5, mono: true, fill: `var(--${dbTone}-text)` });
      svg += svgText(685, 164, `×${mult.toFixed(1)} 基线`, { size: 11, weight: 800, fill: `var(--${dbTone}-text)` });

      svg += sketchArrow(210, 135, 320, 135, { seed: "c-e1", stroke: "var(--ink)", width: 2.2 });
      svg += sketchArrow(510, 135, 610, 135, { seed: "c-e2", stroke: mult > 3 ? "var(--red-stroke)" : "var(--green-stroke)", width: 2.4 });
      svg += svgText(560, 122, `回源 ${Math.round(cur).toLocaleString()}`, { size: 10, mono: true, fill: "var(--red-stroke)" });

      // verdict card
      svg += sketchRect(70, 250, W - 140, 130, { seed: "c-card", fill: `var(--${dbTone}-fill)`, stroke: "var(--ink)", width: 2, shadow: true });
      const verdict =
        mult > 6
          ? `命中率只掉 ${(this.baseHit - this.curHit).toFixed(1)} 个百分点，回源放大 ${mult.toFixed(1)} 倍——雪崩的「% 小小变化、倍数级放大」就在这个公式里`
          : mult > 2.5
            ? `击穿预警：热 Key 失效 + 回源无合并，命中率掉 ${(this.baseHit - this.curHit).toFixed(1)}pt 已让 DB 回源 ×${mult.toFixed(1)}`
            : `基线 ${this.baseHit}% 命中率下 DB 只接 ${Math.round(base).toLocaleString()} QPS，系统平稳；把命中率往下拖看放大如何失控`;
      svg += svgText(94, 282, verdict, { anchor: "start", size: 12, weight: 700, fill: "var(--ink)" });
      svg += svgText(94, 310, `基线回源=${Math.round(base).toLocaleString()} QPS（${this.baseHit}% 命中） → 当前回源=${Math.round(cur).toLocaleString()} QPS（${this.curHit}% 命中）`, { anchor: "start", size: 11.5, mono: true, fill: "var(--ink-muted)" });
      svg += svgText(94, 338, this.scenario === "bloom" ? "Bloom 过滤器把「一定不存在」的 Key 在缓存层就拦下，穿透流量不进数据库" : "切到 Bloom 场景：对「恶意扫描不存在的 Key」（穿透）而言，$O(1)$ 空间先判一次", { anchor: "start", size: 11, fill: dbTone === "green" ? "var(--green-text)" : "var(--red-text)" });
      svg += svgText(94, 364, "口径：calc/14.py model2，QPS=10 万、基线 99.5% 命中；每掉 1 个百分点命中 → 回源+1 万 QPS（×3 倍）", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        mult > 3
          ? `雪崩区：掉 ${(this.baseHit - this.curHit).toFixed(1)} 个百分点命中把回源放大到 ${mult.toFixed(1)} 倍——缓存是给 DB 减负的，命中率就是它承担压力的杠杆，失守时 DB 承受的增量远超直觉。`
          : `把命中率从 ${this.baseHit}% 慢慢往下拖：每掉 1 个百分点，DB 多扛 ${this.totalQps / 100 | 0} QPS；到 95% 就是 3 倍基线，到 90% 就是 5 倍。`,
        mult > 3
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "缓存穿透/击穿/雪崩：命中率杠杆的真实放大倍数";
      $("stage-subtitle").textContent = "拖命中率，看每掉一个百分点回源 QPS 翻几倍；对比加 Bloom 过滤器后的拦截层";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:var(--${dbTone}-stroke)">回源 ×${mult.toFixed(1)}</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        dbTone === "green" ? "ok" : dbTone === "amber" ? "warn" : "violated",
        "回源放大",
        `×${mult.toFixed(1)}`,
        [
          { label: "当前命中率", val: `${this.curHit.toFixed(1)}%（基线 ${this.baseHit}%）`, cls: "blue" },
          { label: "回源 QPS", val: `${Math.round(cur).toLocaleString()}`, cls: mult > 3 ? "red" : "green" },
          { label: "放大倍数", val: `×${mult.toFixed(1)}`, cls: mult > 3 ? "red" : "amber" },
          { label: "防护层", val: this.scenario === "bloom" ? "Bloom 已介入" : "无", cls: this.scenario === "bloom" ? "green" : "slate" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>场景与命中率</span></div>
        <div class="ctrl-group">
          <div class="seg-control">
            <button class="seg-btn ${this.scenario === "miss" ? "active danger-active" : ""}" data-c-m="miss" type="button">纯缓存</button>
            <button class="seg-btn ${this.scenario === "bloom" ? "active green-active" : ""}" data-c-m="bloom" type="button">+ Bloom 过滤</button>
          </div>
        </div>
        <div class="ctrl-group"><div class="ctrl-label"><span>命中率 = <strong>${this.curHit.toFixed(1)}%</strong></span></div>
          <input class="ctrl-slider" type="range" min="80" max="99.5" step="0.5" value="${this.curHit}" data-c="curHit" /></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>把命中率打下去看哪种事故</span></div>
          <div class="btn-row">
            <button class="action-btn" data-c-act="thunder" type="button">热 Key 击穿（99.5→95）</button>
            <button class="action-btn" data-c-act="avalanche" type="button">雪崩（99.5→85）</button>
          </div>
        </div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "三种「缓存出事」其实是三种解法？",
        `<p>穿透、击穿、雪崩共享同一条杠杆——缓存替 DB 挡 QPS；但失效方式不同，对策各异：</p>
         <ul>
           <li><strong>穿透</strong>：查的 Key 根本不存在（恶意扫库）。布隆过滤器用极小空间先判「绝对不存在」直接挡，不必问 DB；本模块 calc/14.py model2 给出 1 亿 Key 1% 误判只占 ~114 MiB。</li>
           <li><strong>击穿</strong>：一个热 Key 过期瞬间几万 QPS 一起回源。解法：请求合并（single flight）+ 热点备份/永不过期 + 逻辑过期异步刷。</li>
           <li><strong>雪崩</strong>：大量 Key 同时过期或缓存集群整体不可用。解法：过期时间加随机抖动、多级缓存、热点数据预热与降级开关。</li>
         </ul>`,
        "../14-redis-cache-anomalies/",
        "DATA-14 内存缓存高可用"
      );

      $("controls-panel").querySelectorAll("[data-c-m]").forEach((b) => { b.onclick = () => { this.scenario = b.dataset.cM; this.render(); }; });
      const sld = $("controls-panel").querySelector("[data-c=curHit]");
      if (sld) sld.oninput = (e) => { this.curHit = Number(e.target.value); this.render(); if (this.originQps() / this.baseDb() > 8) awardBadge("cache_snow"); };
      $("controls-panel").querySelectorAll("[data-c-act]").forEach((b) => {
        b.onclick = () => {
          this.curHit = b.dataset.cAct === "thunder" ? 95 : 85;
          this.render();
          if (this.originQps() / this.baseDb() > 8) awardBadge("cache_snow");
        };
      });
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.curHit = 95.0; this.scenario = "miss"; this.render(); },
  };

  /* =========================================================================
     TAB 1: MVCC 快照与写偏斜（DATA-02）
     ========================================================================= */

  const tabMvcc = {
    iso: "si", // rc | si | ssi
    render() {
      const W = 780, H = 440;
      // classic write-skew: two doctors on call, each txn reads "2 on call", each removes one
      const iso = this.iso;
      let svg = "";
      // shared state
      svg += sketchRect(70, 70, W - 140, 58, { seed: "m-state", fill: "var(--blue-fill)", stroke: "var(--blue-stroke)", width: 2, shadow: true });
      svg += svgText(100, 96, "共享状态：值班医生 = {A, B}（on_call=2，要求 ≥1）", { anchor: "start", size: 12.5, weight: 700, fill: "var(--blue-text)" });
      // two txn lanes
      const laneY = [190, 310];
      ["事务 T1（A 请年假）", "事务 T2（B 请病假）"].forEach((name, i) => {
        const y = laneY[i];
        const tone = i === 0 ? "amber" : "purple";
        svg += svgText(86, y - 6, name, { anchor: "start", size: 12, weight: 700, fill: `var(--${tone}-text)` });
        // steps
        const steps = iso === "rc"
          ? ["> 读 on_call=2 ✓", "> 改成 1 →提交", "> 再读 on_call=1"]
          : iso === "si"
            ? ["> 快照读 on_call=2 ✓", "> 改成 1 →提交", "(不回读，仍然以为 =2)"]
            : ["> 快照读 on_call=2", "> 写前 SIREAD 检查", "✗ 检测到写偏斜→回滚"];
        steps.forEach((st, j) => {
          const x = 250 + j * 170;
          const bad = (iso === "si" && j === 2) || (iso === "rc" && j === 2);
          svg += sketchRect(x - 66, y - 18, 132, 36, { seed: `m-s-${i}-${j}`, fill: bad ? "var(--red-fill)" : "var(--paper-card)", stroke: bad ? "var(--red-stroke)" : "var(--paper-border)", width: bad ? 2.2 : 1.6 });
          svg += svgText(x, y + 4, st, { size: 10, mono: true, fill: bad ? "var(--red-text)" : "var(--ink)" });
          if (j < steps.length - 1) svg += sketchArrow(x + 68, y, x + 102, y, { seed: `m-a-${i}-${j}`, stroke: "var(--ink)", width: 1.8 });
        });
      });
      // outcome
      const safe = iso === "ssi";
      svg += sketchRect(70, 392, W - 140, 44, { seed: "m-out", fill: safe ? "var(--green-fill)" : "var(--red-fill)", stroke: "var(--ink)", width: 2 });
      svg += svgText(W / 2, 418, safe ? "串行化快照隔离(SSI)：T2 的写前置 SIREAD 检测到 T1 改了谓词范围，回滚保住 ≥1 约束" : "快照隔离(SI)/读已提交(RC)：两个事务都读到『还有 2 人』、都各自减 1 → 提交后 on_call=0，约束被悄悄击穿（写偏斜）", { size: 11.5, weight: 700, fill: safe ? "var(--green-text)" : "var(--red-text)" });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        safe
          ? "开 SSI 后：T2 提交前系统发现它依赖的『on_call≥2』谓词结果已被 T1 破坏，直接回滚——写偏斜被挡在提交前。"
          : "切到 SSI 看对照：同一对事务，在快照隔离下两边都『看到合法、提交后合计非法』。写偏斜不是锁没拿，是『每个事务单独看合法、叠加不合法』。",
        !safe
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "MVCC 快照隔离与写偏斜：各自看对，合起来错";
      $("stage-subtitle").textContent = "切换 RC / SI / SSI，看同一对值班调班事务在三种隔离级别下的结局";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${safe ? "var(--green-stroke)" : "var(--red-stroke)"}">${this.iso.toUpperCase()}</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        safe ? "ok" : "violated",
        "on_call ≥ 1 约束",
        safe ? "保持" : "被击穿",
        [
          { label: "隔离级别", val: this.iso.toUpperCase(), cls: safe ? "green" : "red" },
          { label: "T1 读到", val: "on_call=2", cls: "" },
          { label: "T2 读到", val: "on_call=2", cls: "" },
          { label: "提交后", val: safe ? "on_call=1（T2 回滚）" : "on_call=0（双提交）", cls: safe ? "green" : "red" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>隔离级别</span></div>
        <div class="ctrl-group">
          <div class="seg-control">
            <button class="seg-btn ${iso === "rc" ? "active danger-active" : ""}" data-v-m="rc" type="button">读已提交 RC</button>
            <button class="seg-btn ${iso === "si" ? "active danger-active" : ""}" data-v-m="si" type="button">快照隔离 SI</button>
            <button class="seg-btn ${iso === "ssi" ? "active green-active" : ""}" data-v-m="ssi" type="button">串行化 SSI</button>
          </div>
        </div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么「每行带版本号」还是守不住业务约束？",
        `<p>MVCC 的快照隔离让每个事务读到一致的过去，但「读到的一致」不等于「提交后的一致」：T1、T2 都基于 on_call=2 做决定，各自写不同的行，WAL 与版本号都拦不住——约束是跨行的谓词，不是单行的版本。</p>
         <ul>
           <li><strong>写偏斜的本质</strong>：冲突不是『写-写同一行』，是『读到的谓词范围被另一个事务写了』。Postgres 的 SSI 用 SIREAD 锁跟踪谓词读，提交时核验范围没被改。</li>
           <li><strong>业务对策</strong>：要么上串行化，要么把约束下沉到向同一行加锁/序列化点（SELECT ... FOR UPDATE 改 on_call 计数行），不要只依赖隔离级别。</li>
           <li><strong>与 RC 的差别</strong>：RC 连快照都没有，T2 可能直接读到 T1 已提交的中间结果；SI 给了快照但没给写前置校验。</li>
         </ul>`,
        "../02-mvcc-locks-isolation/",
        "DATA-02 MVCC、锁与隔离级别"
      );

      $("controls-panel").querySelectorAll("[data-v-m]").forEach((b) => { b.onclick = () => { this.iso = b.dataset.vM; this.render(); if (!safe && 0) {} }; });
      if (!safe) awardBadge("mvcc_skew");
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.iso = "si"; this.render(); },
  };

  /* =========================================================================
     TAB 2: Raft 法定组（DATA-06）
     ========================================================================= */

  const tabQuorum = {
    N: 5, w: 4, r: 4,
    valid() { return this.w + this.r > this.N; },
    render() {
      const W = 780, H = 430;
      const N = this.N, w = this.w, r = this.r, ok = this.valid();
      let svg = "";
      const startX = 90, spacing = N > 1 ? 600 / (N - 1) : 0;
      for (let i = 0; i < N; i++) {
        const x = startX + i * spacing;
        const inW = i < w, inR = i >= N - r;
        const both = inW && inR;
        const tone = both ? "amber" : inW ? "blue" : inR ? "green" : "slate";
        svg += sketchCircle(x, 128, 27, { seed: `q-n-${i}`, fill: toneVar(tone, "fill"), stroke: toneVar(tone, "stroke"), width: inW || inR ? 2.6 : 2, dashed: !inW && !inR, shadow: inW || inR });
        svg += svgText(x, 132, `S${i + 1}`, { size: 13, weight: 700, fill: "var(--ink)" });
        svg += svgText(x, 168, both ? "写∩读" : inW ? "写集" : inR ? "读集" : "—", { size: 9.5, mono: true, fill: both ? "var(--amber-stroke)" : "var(--ink-muted)" });
      }
      const verdict = ok
        ? `✓ W+R=${w}+${r}=${w + r} > N=${N}：写法定组与读法定组必有交集，读一定能看到最新写`
        : `✗ W+R=${w + r} ≤ N=${N}：写与读法定组可能完全错开，读可能拿到旧值（脏读）`;
      svg += sketchRect(86, 216, 610, 108, { seed: "q-card", fill: ok ? "var(--green-fill)" : "var(--red-fill)", stroke: "var(--ink)", width: 2.2, shadow: true });
      svg += svgText(W / 2, 248, verdict, { size: 12, weight: 700, fill: ok ? "var(--green-text)" : "var(--red-text)" });
      svg += svgText(W / 2, 278, "经典多数派：W=R=⌊N/2⌋+1；可调小 W 牺牲写可用换读快，或调小 R 牺牲读一致换写快", { size: 11, mono: true, fill: "var(--ink-muted)" });
      svg += svgText(W / 2, 302, "Leader-based Raft 只是 W=N（全量）→读走 Leader 而已；真正灵活的是『几票同意算写定、几票同意算读到』", { size: 11, fill: "var(--ink)" });
      svg += `<g><rect x="${W / 2 - 260}" y="${H - 44}" width="520" height="32" rx="9" fill="${ok ? "var(--green-fill)" : "var(--red-fill)"}" stroke="var(--ink)" stroke-width="2.2"/>`;
      svg += svgText(W / 2, H - 22, ok ? "安全：交集保证「后读一定撞见先写」" : "不安全：把 W/R 调回 W+R>N 才有一致性", { size: 12, weight: 700, fill: ok ? "var(--green-text)" : "var(--red-text)" });
      svg += `</g>`;

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        ok
          ? `蓝=写法定组、绿=读法定组、琥珀=强制交集。W+R>N 保证任意两次操作都至少共享一票，「后读的集合一定包含至少一票见过最新写的节点」。`
          : "把 W 和 R 调小之后两边法定组可以完全错开：读可能拿到旧值，这就是『W+R>N 一致性公式』存在的原因。",
        !ok
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "Raft 法定组：W+R>N 决定读写一致性上界";
      $("stage-subtitle").textContent = "拖 N/W/R，看交集如何转换成读写一致性的硬约束";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${ok ? "var(--green-stroke)" : "var(--red-stroke)"}">W+R ${ok ? ">" : "≤"} N</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        ok ? "ok" : "violated",
        "读写一致性",
        ok ? "交集保证" : "可错开",
        [
          { label: "N（副本）", val: String(N), cls: "blue" },
          { label: "W / R", val: `${w} / ${r}`, cls: "amber" },
          { label: "W+R vs N", val: `${w + r} ${ok ? ">" : "≤"} ${N}`, cls: ok ? "green" : "red" },
          { label: "典型配置", val: "W=R=3 (N=5)", cls: "" },
        ]
      );

      const sld = (k, v) => `<div class="ctrl-group"><div class="ctrl-label"><span>${k} = <strong>${v}</strong></span></div><input class="ctrl-slider" type="range" min="1" max="${N}" step="1" value="${v}" data-q="${k}" /></div>`;
      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>法定组滑块</span></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>节点数 N = <strong>${N}</strong></span></div><input class="ctrl-slider" type="range" min="3" max="7" step="2" value="${N}" data-q="N" /></div>
        ${sld("w", w)}${sld("r", r)}
        <div class="ctrl-group"><div class="ctrl-label"><span>常见</span></div>
          <div class="btn-row">
            <button class="action-btn" data-q-pre="${N},${Math.floor(N / 2) + 1},${Math.floor(N / 2) + 1}" type="button">经典多数派</button>
            <button class="action-btn" data-q-pre="${N},${N},1" type="button">写强读弱</button>
            <button class="action-btn" data-q-pre="${N},1,${N}" type="button">写弱读强</button>
          </div>
        </div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么 Raft 不用每次都问全量节点？",
        `<p>真正的一致性条件不是「问所有人」，而是「任意写集合和任意读集合必须有交集」。经典多数派 W=R=⌊N/2⌋+1 是这条不等式的对称解；Flexible Paxos（DIST-08 那本有同思想）把它推广到读写不对称。</p>
         <ul>
           <li><strong>代价不同</strong>：写多 W 大→写延迟高但适合读密集；读多 R 大→反之。跨 AZ、跨 Region 时这个 trade-off 直接被时延放大数倍。</li>
           <li><strong>和 Leader 复制的关系</strong>：Leader-based Raft 把 W=N（全量写日志、读走 Leader），用可用性换简单；Dynamo 风格无主复制才把 W/R 当旋钮暴露出来。</li>
           <li><strong>仲裁写回</strong>：写冲突时读修复/反熵，靠读集合法定组兜底——读量大也是纠偏机会。</li>
         </ul>`,
        "../06-raft-paxos-quorum/",
        "DATA-06 Raft/Paxos 与法定组"
      );

      $("controls-panel").querySelectorAll("[data-q]").forEach((s) => {
        s.oninput = (e) => {
          const k = e.target.dataset.q;
          this[k] = Number(e.target.value);
          if (this.w > this.N) this.w = this.N;
          if (this.r > this.N) this.r = this.N;
          this.render();
        };
      });
      $("controls-panel").querySelectorAll("[data-q-pre]").forEach((b) => {
        b.onclick = () => { const [n, a, c] = b.dataset.qPre.split(",").map(Number); this.N = n; this.w = a; this.r = Math.min(c, n); this.render(); };
      });
      if (!ok) awardBadge("quorum_dirty");
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.N = 5; this.w = 4; this.r = 4; this.render(); },
  };

  /* =========================================================================
     TAB 3: 2PC 阻塞 vs Saga 补偿（DATA-09）
     ========================================================================= */

  const tabTxn = {
    scenario: "fail-coord", // fail-coord | success
    proto: "2pc", // 2pc | saga
    render() {
      const W = 780, H = 440;
      const is2 = this.proto === "2pc";
      let svg = "";
      // coordinator / participants
      svg += sketchRect(70, 70, 200, 110, { seed: "t-c", fill: is2 ? "var(--amber-fill)" : "var(--green-fill)", stroke: "var(--ink)", width: 2.2, shadow: true });
      svg += svgText(170, 108, is2 ? "协调者（2PC）" : "Saga 编排", { size: 13, weight: 800, fill: "var(--ink)" });
      svg += svgText(170, 134, this.scenario === "fail-coord" ? "⚠ 在第二阶段崩溃" : "正常", { size: 11, mono: true, fill: this.scenario === "fail-coord" ? "var(--red-text)" : "var(--green-text)" });
      for (let i = 0; i < 3; i++) {
        const x = 380 + i * 130;
        svg += sketchRect(x - 55, 80, 110, 88, { seed: `t-p-${i}`, fill: this.scenario === "fail-coord" && is2 ? "var(--red-fill)" : "var(--green-fill)", stroke: "var(--ink)", width: 2 });
        svg += svgText(x, 112, `参与者 P${i + 1}`, { size: 11, weight: 700, fill: "var(--ink)" });
        svg += svgText(x, 136, this.scenario === "fail-coord" && is2 ? "持锁等待" : is2 ? "已提交" : "本地提交+补偿", { size: 10, mono: true, fill: this.scenario === "fail-coord" && is2 ? "var(--red-text)" : "var(--green-text)" });
        svg += sketchArrow(272, 125, x - 57, 125, { seed: `t-a-${i}`, stroke: "var(--ink)", width: 1.8 });
      }

      // outcome
      const bad = is2 && this.scenario === "fail-coord";
      const cardY = 230;
      svg += sketchRect(70, cardY, W - 140, 148, { seed: "t-card", fill: bad ? "var(--red-fill)" : "var(--green-fill)", stroke: "var(--ink)", width: 2, shadow: true });
      const verdict = bad
        ? "协调者崩在『已发送 PREPARE、未发 COMMIT』的窗口：参与者握锁 30 分钟+，不知道到底该提交还是回滚——2PC 的『原子性』是用参与者的可用性换的"
        : is2
          ? "协调者活到第二阶段：所有参与者收到 COMMIT，原子提交成立；但它要求协调者不能死在错误的时刻"
          : "Saga：每个参与者本地提交+登记补偿动作（refund/cancel）；任一环失败→按逆序跑补偿，最终一致无全局锁";
      svg += svgText(94, cardY + 32, verdict, { anchor: "start", size: 12, weight: 700, fill: bad ? "var(--red-text)" : "var(--green-text)" });
      svg += svgText(94, cardY + 62, is2 ? "2PC 的前提：协调者高可用 + 所有参与者在线 + 网络不分区；跨机房分布式事务最怕的就是这条前提" : "Saga 的前提：每个本地步骤都有可执行的逆操作，且业务能容忍中间态（扣了款又退回）", { anchor: "start", size: 11, fill: "var(--ink)" });
      svg += svgText(94, cardY + 90, bad ? "现实后果：订单/库存在此期间被冻结，超时只能人工对账或直接改库" : "对照体验：切到另一协议看「同一笔业务事务」在两种范式下的容错曲线", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });
      svg += svgText(94, cardY + 118, "选型建议：短生命周期+强一致（账务核心）→ 2PC；长流程+可补偿（订单履约、发券）→ Saga", { anchor: "start", size: 11, weight: 700, fill: "var(--blue-text)" });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        bad
          ? "把协调者切到「第二阶段崩溃」：参与者拿着预提交锁迟迟等不到 COMMIT，业务被冻结。这是 2PC 必须面对但教科书写得最少的失败。"
          : "切「协调者崩溃」看 2PC 的锁阻塞；切 Saga 看同一笔业务靠补偿动作实现最终一致。",
        bad
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "2PC 阻塞 vs Saga 补偿：原子提交 vs 最终一致";
      $("stage-subtitle").textContent = "对比同一笔业务事务在「协调者第二阶段崩溃」时两种范式的结局";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${bad ? "var(--red-stroke)" : "var(--green-stroke)"}">${is2 ? "2PC" : "Saga"}</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        bad ? "violated" : "ok",
        "事务结局",
        bad ? "参与者持锁卡死" : "可推进",
        [
          { label: "协议", val: is2 ? "2PC" : "Saga", cls: "blue" },
          { label: "协调者", val: this.scenario === "fail-coord" ? "崩溃" : "正常", cls: this.scenario === "fail-coord" ? "red" : "green" },
          { label: "全局锁", val: is2 ? "PREPARE 后持锁" : "无（补偿代替）", cls: is2 ? "amber" : "green" },
          { label: "一致性", val: is2 ? "原子" : "最终一致", cls: "" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>协议与故障</span></div>
        <div class="ctrl-group">
          <div class="seg-control">
            <button class="seg-btn ${is2 ? "active amber-active" : ""}" data-t-m="2pc" type="button">2PC</button>
            <button class="seg-btn ${!is2 ? "active green-active" : ""}" data-t-m="saga" type="button">Saga</button>
          </div>
        </div>
        <div class="ctrl-group">
          <div class="seg-control">
            <button class="seg-btn ${this.scenario === "success" ? "active green-active" : ""}" data-t-s="success" type="button">正常流程</button>
            <button class="seg-btn ${this.scenario === "fail-coord" ? "active danger-active" : ""}" data-t-s="fail-coord" type="button">协调者第二阶段崩溃</button>
          </div>
        </div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么「强一致」生意越来越难做？",
        `<p>2PC 把原子性建立在一个线性前提上：协调者必须活着走完两阶段、所有参与者必须同时在线。任何一个前提在跨机房/微服务世界都会频繁破裂，代价是故障期间业务整体冻结。</p>
         <ul>
           <li><strong>Saga 的代价</strong>：放弃瞬间原子性，接受中间状态可见（例如先扣款、再失败退款）——需要业务侧定义每个步骤的逆操作，并容忍「对账窗口」。</li>
           <li><strong>Outbox 模式</strong>：微服务落地 Saga 时配合 Outbox（把「本地写 + 写事件」放在同一个数据库事务里），避免「库改了但消息没发出去」。</li>
           <li><strong>什么时候仍用 2PC</strong>：账务清结算这类真·原子场景，且参与者/协调者都在同一受控域内；跨域跨组织的「分布式事务」几乎都是 Saga。</li>
         </ul>`,
        "../09-2pc-saga-outbox/",
        "DATA-09 2PC、Saga 与 Outbox"
      );

      $("controls-panel").querySelectorAll("[data-t-m]").forEach((b) => { b.onclick = () => { this.proto = b.dataset.tM; this.render(); }; });
      $("controls-panel").querySelectorAll("[data-t-s]").forEach((b) => { b.onclick = () => { this.scenario = b.dataset.tS; this.render(); if (this.scenario === "fail-coord" && this.proto === "2 pc") {} }; });
      if (bad) awardBadge("txn_blocked");
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.scenario = "fail-coord"; this.proto = "2pc"; this.render(); },
  };

  /* =========================================================================
     TAB 4: B 树 vs LSM 写放大（DATA-01）
     ========================================================================= */

  const tabWal = {
    workload: 50, // % writes
    render() {
      const W = 780, H = 440;
      const wr = this.workload / 100;
      // 示意口径：B 树 页内随机写放大≈10-20×；LSM 顺序追加+层级合并，读冷、写放大≈1-3×（与层数有关）
      const bWriteAmp = 14, bReadAmp = 1.2;
      const lWriteAmp = 2.4, lReadAmp = 3.8;
      const bCost = wr * bWriteAmp + (1 - wr) * bReadAmp;
      const lCost = wr * lWriteAmp + (1 - wr) * lReadAmp;
      const better = lCost < bCost ? "LSM" : "B 树";
      let svg = "";

      // bars
      const baseX = 210, scale = 380 / Math.max(bCost, lCost, 1);
      const rows = [
        { name: "B+ 树（InnoDB）", cost: bCost, y: 110, tone: "blue", part: `写×${bWriteAmp} 读×${bReadAmp}` },
        { name: "LSM-Tree（RocksDB）", cost: lCost, y: 190, tone: "green", part: `写×${lWriteAmp} 读×${lReadAmp}` },
      ];
      rows.forEach((r) => {
        const w = r.cost * scale;
        svg += svgText(baseX - 14, r.y + 20, r.name, { anchor: "end", size: 12, weight: 700, fill: "var(--ink)" });
        svg += sketchRect(baseX, r.y, w, 36, { seed: `w-b-${r.tone}`, fill: toneVar(r.tone, "fill"), stroke: "var(--ink)", width: 2 });
        svg += svgText(baseX + w / 2, r.y + 22, `综合代价 ${r.cost.toFixed(1)}×`, { size: 11, weight: 800, fill: "var(--ink)" });
        svg += svgText(baseX + w + 10, r.y + 22, r.part, { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });
      });
      svg += sketchLine(baseX, 84, baseX, 250, { seed: "w-axis", stroke: "var(--ink)", width: 2, single: true });
      svg += svgText(baseX + 4, 76, "0×（内存成本基线）", { size: 10, mono: true, fill: "var(--ink-muted)", anchor: "start" });

      svg += sketchRect(70, 290, W - 140, 120, { seed: "w-card", fill: better === "LSM" ? "var(--green-fill)" : "var(--blue-fill)", stroke: "var(--ink)", width: 2, shadow: true });
      svg += svgText(94, 320, `写占比 ${this.workload}% → ${better}综合代价更低（B 树 ${bCost.toFixed(1)}× vs LSM ${lCost.toFixed(1)}×）`, { anchor: "start", size: 12.5, weight: 700, fill: "var(--ink)" });
      const why = this.workload > 45
        ? "写越多 LSM 优势越大——顺序追加 + 批量合并对随机写友好；B 树要为每个随机键整页回写（页分裂+WAL 双写），写放大是 LSM 的 5-8 倍。"
        : "读越多 B 树优势越大——B 树定位到叶子页就结束，LSM 要查多层 SSTable + Bloom 过滤，点读代价是 B 树的 2-4 倍。";
      svg += svgText(94, 348, why, { anchor: "start", size: 11.5, fill: "var(--ink)" });
      svg += svgText(94, 374, "混合负载：不少系统两套一起上（MySQL 用 B 树存主键、RocksDB 做 binlog/state store；TiDB 行存 B+树、列存 LSM）", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });
      svg += svgText(94, 398, "写放大口径：示意 3σ 区间中位值，真实随页大小、合并深度、WAL 配置浮动 ±40%", { anchor: "start", size: 10.5, mono: true, fill: "var(--amber-text)" });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        `把工作负载写占比拖到 ${this.workload}%，综合代价对比立刻翻盘——结构选型没有「谁更强」，只有「在你的读写比例下谁更便宜」。`,
        false
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "B+ 树 vs LSM：写放大与读放大不可兼得";
      $("stage-subtitle").textContent = "拖工作负载写占比，看两种存储引擎的综合代价何时换位";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${better === "LSM" ? "var(--green-stroke)" : "var(--blue-stroke)"}">${better}占优</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        "ok",
        "结构适配度",
        better,
        [
          { label: "写占比", val: `${this.workload}%`, cls: "blue" },
          { label: "B 树代价", val: `${bCost.toFixed(1)}×`, cls: better === "B 树" ? "green" : "red" },
          { label: "LSM 代价", val: `${lCost.toFixed(1)}×`, cls: better === "LSM" ? "green" : "red" },
          { label: "交叉点", val: "≈ 45% 写", cls: "amber" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>工作负载</span></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>写占比 = <strong>${this.workload}%</strong></span></div>
          <input class="ctrl-slider" type="range" min="5" max="95" step="5" value="${this.workload}" data-w="workload" /></div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么「写入放大」成了选型第一变量？",
        `<p>两种结构都在解「写要不要立刻读得到」：B 树就地更新叶子页（写一次、读快），LSM 先写内存+WAL、后台合并成顺序 SSTable（写快、点读要查多层）。代价天然不对称——选型的本质是选「把复杂度压在写路径还是读路径」。</p>
         <ul>
           <li><strong>B 树的代价集中</strong>：页分裂（16KB 页只写几十字节有效）+ WAL 双写 + Buffer Pool 颠簸，在 SSD 上是寿命杀手。</li>
           <li><strong>LSM 的代价分散</strong>：合并线程偷 CPU/IO，空间放大（同键多版本），点读要走多级 Bloom；对「写多读少/日志型/时序」碾压级优势。</li>
           <li><strong>趋势</strong>：新型引擎（PebblesDB、WiscKey、RocksDB 的 BlobDB）都在「key 走 LSM、value 走日志追加」上折中，把写放大与读放大拆开优化。</li>
         </ul>`,
        "../01-btree-lsm-wal/",
        "DATA-01 B+Tree、LSM 与 WAL"
      );

      $("controls-panel").querySelectorAll("[data-w]").forEach((el) => {
        el.oninput = () => { this.workload = Number(el.value); this.render(); };
      });
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.workload = 50; this.render(); },
  };

  /* =========================================================================
     TAB 5: Kafka ISR 复制（DATA-16）
     ========================================================================= */

  const tabKafka = {
    replicas: 3, isr: 2, minIsr: 2, acks: "all", // 1 | all
    render() {
      const W = 780, H = 440;
      const acksAll = this.acks === "all";
      const safe = this.isr >= this.minIsr;
      const durable = acksAll && safe;
      let svg = "";

      for (let i = 0; i < this.replicas; i++) {
        const x = 150 + i * 180;
        const isLeader = i === 0;
        const inIsr = i < this.isr;
        const tone = isLeader ? "blue" : inIsr ? "green" : "red";
        svg += sketchRect(x - 70, 90, 140, 110, { seed: `k-r-${i}`, fill: toneVar(tone, "fill"), stroke: "var(--ink)", width: 2.2, dashed: !inIsr && !isLeader, shadow: true });
        svg += svgText(x, 122, isLeader ? "Leader" : `Follower ${i}`, { size: 12, weight: 800, fill: "var(--ink)" });
        svg += svgText(x, 150, inIsr ? "在 ISR" : "追不上，出 ISR", { size: 10.5, mono: true, fill: toneVar(tone, "text") });
        if (!isLeader) svg += sketchArrow(x - 70 - 40, 145, x - 72, 145, { seed: `k-e-${i}`, stroke: inIsr ? "var(--green-stroke)" : "var(--red-stroke)", width: 2, dashed: !inIsr });
        if (!isLeader) svg += svgText(x - 70 - 44, 124, inIsr ? "同步" : "落后", { size: 9, mono: true, fill: toneVar(tone, "text") });
      }
      svg += svgText(W / 2, 60, `acks=${this.acks}  ·  ISR=${this.isr}/${this.replicas}  ·  min.insync.replicas=${this.minIsr}`, { size: 12, mono: true, weight: 700, fill: "var(--ink)" });

      svg += sketchRect(70, 250, W - 140, 140, { seed: "k-card", fill: durable ? "var(--green-fill)" : "var(--red-fill)", stroke: "var(--ink)", width: 2, shadow: true });
      const verdict = durable
        ? `写入走「Leader + ISR≥${this.minIsr} 应答」才提交：挂任意 ${this.replicas - this.minIsr} 台仍不丢消息`
        : acksAll
          ? `ISR 掉到 ${this.isr}（< min.isr=${this.minIsr}）：要么写入直接失败，要么数据只在 Leader 内存里——掉电即丢`
          : `acks=${this.acks}：Leader 收完就回成功，挂掉 Leader 等于丢「这一段」`;
      svg += svgText(94, 282, verdict, { anchor: "start", size: 12, weight: 700, fill: durable ? "var(--green-text)" : "var(--red-text)" });
      svg += svgText(94, 312, `可用写入条件 = ISR ≥ min.insync.replicas（${this.isr} ≥ ${this.minIsr}？${safe ? "✓" : "✗"}）；多数落地 =「ISR 至少是 ⌊N/2⌋+1」`, { anchor: "start", size: 11, mono: true, fill: "var(--ink-muted)" });
      svg += svgText(94, 340, `acks=all 解决「提交点才落盘」，min.isr 解决「至少几个副本要写成功」——两者必须同时配，单独一个都不够`, { anchor: "start", size: 11, weight: 700, fill: "var(--blue-text)" });
      svg += svgText(94, 366, "典型配置：replicas=3、min.insync.replicas=2、acks=all、unclean.leader.election=false", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        durable
          ? `acks=Leader、min.isr=1 几乎是开发环境默认——切过来感受下这两个「坑人默认」如何允许数据只写在 Leader 内存。`
          : `生产安全口径：acks=all + min.insync.replicas≥2；少一个，数据就可能在 Leader 单点内存里。`,
        !durable
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "Kafka ISR：写入提交点与副本数的乘法定律";
      $("stage-subtitle").textContent = "拖 acks 与 ISR 水位，看「能写」与「不丢」如何被两组参数同时决定";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${durable ? "var(--green-stroke)" : "var(--red-stroke)"}">${durable ? "可持久" : "有丢失风险"}</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        durable ? "ok" : "violated",
        "写入持久性",
        durable ? "ISR 全量应答" : "依赖 Leader 单点",
        [
          { label: "acks", val: this.acks, cls: acksAll ? "green" : "red" },
          { label: "ISR", val: `${this.isr}/${this.replicas}`, cls: safe ? "green" : "red" },
          { label: "min.insync.replicas", val: `${this.minIsr}`, cls: "blue" },
          { label: "容错副本数", val: durable ? `${this.replicas - this.minIsr}` : "0", cls: durable ? "green" : "red" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>复制参数</span></div>
        <div class="ctrl-group">
          <div class="seg-control">
            <button class="seg-btn ${!acksAll ? "active danger-active" : ""}" data-k-m="1" type="button">acks=1</button>
            <button class="seg-btn ${acksAll ? "active green-active" : ""}" data-k-m="all" type="button">acks=all</button>
          </div>
        </div>
        <div class="ctrl-group"><div class="ctrl-label"><span>副本数 = <strong>${this.replicas}</strong></span></div>
          <input class="ctrl-slider" type="range" min="2" max="5" step="1" value="${this.replicas}" data-k="replicas" /></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>当前 ISR（同步副本） = <strong>${this.isr}</strong></span></div>
          <input class="ctrl-slider" type="range" min="1" max="${this.replicas}" step="1" value="${this.isr}" data-k="isr" /></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>min.insync.replicas = <strong>${this.minIsr}</strong></span></div>
          <input class="ctrl-slider" type="range" min="1" max="${this.replicas}" step="1" value="${this.minIsr}" data-k="minIsr" /></div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么「能写」和「不丢」是两件事？",
        `<p>Kafka 的复制控制拆成两条：<strong>提交点在几个副本上</strong>（acks+min.insync.replicas）与<strong>落后副本怎么处理</strong>（出 ISR）。任何一条配松都可能让消息只存在 Leader 内存里——Leader 一挂，那一小段就没了。</p>
         <ul>
           <li><strong>unclean.leader.election</strong>：关掉它，即使可用性下降也不让「旧 Leader」带着不完整数据回炉。</li>
           <li><strong>min.isr = N-1 才是多副本意义</strong>：N=3、min.isr=2 容忍任意一台挂；min.isr=1 等于单副本命。</li>
           <li><strong>acks=all+min.isr=2</strong> 是运维界对「生产可用」的共识默认，所有「为什么我的 Kafka 丢消息」复盘最后都会落到这里。</li>
         </ul>`,
        "../16-kafka-pulsar-log-stream/",
        "DATA-16 Kafka/Pulsar 日志流"
      );

      $("controls-panel").querySelectorAll("[data-k-m]").forEach((b) => { b.onclick = () => { this.acks = b.dataset.kM; this.render(); }; });
      $("controls-panel").querySelectorAll("[data-k]").forEach((el) => {
        el.oninput = () => { this[el.dataset.k] = Number(el.value); if (this.isr > this.replicas) this.isr = this.replicas; if (this.minIsr > this.isr) this.minIsr = this.isr; this.render(); };
      });
      if (!durable) awardBadge("kafka_risk");
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.replicas = 3; this.isr = 2; this.minIsr = 2; this.acks = "all"; this.render(); },
  };

  /* =========================================================================
     TAB 6: Redis 热 Key 与 fork CoW（DATA-14 model1/model3 口径）
     ========================================================================= */

  const tabRedis = {
    bigKeyMib: 5, bigKeyQps: 250, cow: true, datasetGib: 32, saveSec: 30, writeRate: 10000,
    bigNic() { return (this.bigKeyQps * this.bigKeyMib * 1024 * 1024 * 8) / 1e9; },
    cowPeak() { return this.cow ? this.datasetGib + (this.writeRate * this.saveSec * 4096) / (1024 ** 3) : this.datasetGib; },
    render() {
      const W = 780, H = 440;
      const nic = this.bigNic();
      const cowPeak = this.cowPeak();
      const nicTone = nic > 10 ? "red" : nic > 6 ? "amber" : "green";
      const cowTone = cowPeak > this.datasetGib * 1.5 ? "red" : cowPeak > this.datasetGib * 1.2 ? "amber" : "green";
      let svg = "";
      // big key card
      svg += sketchRect(70, 70, (W - 160) / 2, 148, { seed: "r-b", fill: `var(--${nicTone}-fill)`, stroke: "var(--ink)", width: 2, shadow: true });
      svg += svgText(94, 98, "大 Key 把网卡烧满", { anchor: "start", size: 13, weight: 800, fill: "var(--ink)" });
      svg += svgText(94, 126, `${this.bigKeyMib} MiB × ${this.bigKeyQps} QPS = ${nic.toFixed(1)} Gbps`, { anchor: "start", size: 12, mono: true, weight: 700, fill: `var(--${nicTone}-text)` });
      svg += svgText(94, 152, nic > 10 ? "✗ 已超 10G 物理网卡：请求排队，单线程 Redis 全实例卡死" : nic > 6 ? "接近网卡上限：P99 飙升，单线程模型下其他 Key 全部变慢" : "10G 网卡尚有富余", { anchor: "start", size: 11, weight: 700, fill: `var(--${nicTone}-text)` });
      svg += svgText(94, 178, "解法：拆大 Key（hset+slot 分桶）、迁移到对象存储、读写分离+本地缓存", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });
      // fork CoW card
      const cx = 70 + (W - 160) / 2 + 20;
      svg += sketchRect(cx, 70, (W - 160) / 2, 148, { seed: "r-c", fill: `var(--${cowTone}-fill)`, stroke: "var(--ink)", width: 2, shadow: true });
      svg += svgText(cx + 24, 98, `fork()+BGSAVE 的 COW 峰值 = ${cowPeak.toFixed(1)} GiB`, { anchor: "start", size: 12.5, weight: 800, fill: `var(--${cowTone}-text)` });
      svg += svgText(cx + 24, 126, `数据集 ${this.datasetGib} GiB · ${this.saveSec}s 重写期间每秒 ${this.writeRate.toLocaleString()} 写 → 页 COW ${(cowPeak - this.datasetGib).toFixed(1)} GiB`, { anchor: "start", size: 10.5, mono: true, fill: "var(--ink)" });
      svg += svgText(cx + 24, 152, this.cow ? "THP 关闭 + 调速写 + 预留 ≥1.3× 数据集内存" : "不开 COW 的 fork 会把 RSS 撑到翻倍 OOM", { anchor: "start", size: 11, weight: 700, fill: `var(--${cowTone}-text)` });
      svg += svgText(cx + 24, 178, "BGREWRITEAOF 高峰期避开业务峰；60% RSS 触发主动重写", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });

      // heat strip
      svg += sketchRect(70, 250, W - 140, 120, { seed: "r-h", fill: "var(--amber-fill)", stroke: "var(--ink)", width: 2 });
      const hotQps = 1000000 / 100; // 100 shards
      const hottest = Math.round(hotQps * 3.1);
      svg += svgText(94, 282, `热 Key（Zipf s=1.2）：最热 Key 单 shard 大约 ${hottest.toLocaleString()} QPS，是均值 ${Math.round(hotQps).toLocaleString()} 的 3.1 倍`, { anchor: "start", size: 11.5, weight: 700, fill: "var(--ink)" });
      svg += svgText(94, 310, "解法：热 Key 加随机后缀拆成 N 份（本地合并），或对最热 1% Key 做L1 client-side cache", { anchor: "start", size: 11, fill: "var(--ink)" });
      svg += svgText(94, 336, "单线程模型下：大 Key 阻塞 / 热 Key 打偏 / fork COW 挤内存，同一个坑里掉三次是常态", { anchor: "start", size: 10.5, mono: true, fill: "var(--ink-muted)" });
      svg += svgText(94, 362, "口径：calc/14.py model1/model3，4KiB 页（关 THP）；THP 2048KiB 页会把 COW 放大 512 倍", { anchor: "start", size: 10.5, mono: true, fill: "var(--amber-text)" });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(
        nic > 10
          ? `大 Key ${this.bigKeyMib}MiB@${this.bigKeyQps}QPS 已经把网卡打满——单线程时代，「Redis 是单线程所以很快」的前提是别给它大 Key。`
          : "切大 Key / 更实测 COW 参数，看「大 Key 占网卡」「热 Key 打偏单 shard」「fork 翻倍内存」如何单独击穿看似健康的 Redis。",
        nic > 10
      );
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "Redis 三大隐性坑：大 Key / 热 Key / fork COW";
      $("stage-subtitle").textContent = "拖大 Key 与 COW 参数，看单机 Redis 在「容量还有、QPS 没到」时被什么拖死";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:var(--${nicTone}-stroke)">NIC ${nic.toFixed(1)} Gbps</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        nic > 10 || cowPeak > this.datasetGib * 1.5 ? "violated" : "ok",
        "Redis 水位",
        nic > 10 ? "网卡打满" : "可控",
        [
          { label: "大 Key 流量", val: `${nic.toFixed(1)} Gbps`, cls: nic > 10 ? "red" : "green" },
          { label: "fork 峰值", val: `${cowPeak.toFixed(1)} GiB`, cls: cowTone === "green" ? "green" : "amber" },
          { label: "数据集", val: `${this.datasetGib} GiB`, cls: "blue" },
          { label: "容量口径", val: "预留 ≥1.3× 数据集", cls: "amber" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>大 Key 与 fork 参数</span></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>大 Key 大小 = <strong>${this.bigKeyMib}</strong> MiB</span></div>
          <input class="ctrl-slider" type="range" min="1" max="20" step="1" value="${this.bigKeyMib}" data-r="bigKeyMib" /></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>该 Key QPS = <strong>${this.bigKeyQps}</strong></span></div>
          <input class="ctrl-slider" type="range" min="50" max="1000" step="50" value="${this.bigKeyQps}" data-r="bigKeyQps" /></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>数据集 = <strong>${this.datasetGib}</strong> GiB</span></div>
          <input class="ctrl-slider" type="range" min="8" max="64" step="8" value="${this.datasetGib}" data-r="datasetGib" /></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>BGSAVE 期间写速率 = <strong>${this.writeRate.toLocaleString()}</strong> ops/s</span></div>
          <input class="ctrl-slider" type="range" min="1000" max="50000" step="1000" value="${this.writeRate}" data-r="writeRate" /></div>
        <div class="ctrl-group"><label class="check-row"><input type="checkbox" data-r-ck ${this.cow ? "checked" : ""}/> COW 开（4KiB 页，THP 已关）</label></div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么「容量还有一半」Redis 却开始抖？",
        `<p>Redis 单线程去掉了锁竞争，换来「大 Key / 热 Key / 子进程」三种与容量无关的瓶颈：</p>
         <ul>
           <li><strong>大 Key</strong>：单线程 GET 一个 5 MiB 值会把网卡串行打满，其他所有 Key 的 P99 一起飞；拆分成多个 sub-key 或迁到对象存储是唯一出路。</li>
           <li><strong>热 Key</strong>：Zipf 分布下最热 Key 天然比均值高数倍，且都落在同一 shard；加随机后缀拆 N 份是实用解。</li>
           <li><strong>fork COW</strong>：BGSAVE/BGREWRITEAOF 期间父进程每写一页都要 copy-on-write 一份，写速快时峰值 = 数据集 + 期间 COW 页；内存要按 ≥1.3× 数据集预留。</li>
         </ul>`,
        "../14-redis-cache-anomalies/",
        "DATA-14 Redis 单线程、大 Key、热 Key"
      );

      $("controls-panel").querySelectorAll("[data-r]").forEach((el) => {
        el.oninput = () => { this[el.dataset.r] = Number(el.value); this.render(); };
      });
      const ck = $("controls-panel").querySelector("[data-r-ck]");
      if (ck) ck.onchange = () => { this.cow = ck.checked; this.render(); };
      if (this.bigNic() > 10) awardBadge("redis_bigkey");
    },
    next() {}, prev() {}, seek() {},
    reset() { stopPlayback(); this.bigKeyMib = 5; this.bigKeyQps = 250; this.datasetGib = 32; this.saveSec = 30; this.writeRate = 10000; this.cow = true; this.render(); },
  };

  /* =========================================================================
     TAB 7: 数据剧场
     ========================================================================= */

  const tabTheater = {
    sel: 0,
    items: [
      { icon: "❄", name: "缓存三异常", tab: 0, tone: "red", line: "命中率杠杆的真实倍数" },
      { icon: "📸", name: "MVCC 写偏斜", tab: 1, tone: "purple", line: "各自合法合起来非法" },
      { icon: "⚓", name: "Raft 法定组", tab: 2, tone: "blue", line: "W+R>N 才谈一致" },
      { icon: "🧾", name: "2PC vs Saga", tab: 3, tone: "amber", line: "原子提交 vs 最终一致" },
      { icon: "🌲", name: "B 树 vs LSM", tab: 4, tone: "green", line: "读写代价按工作负载换位" },
      { icon: "📨", name: "Kafka ISR", tab: 5, tone: "blue", line: "acks×min.isr 共定持久性" },
      { icon: "🔥", name: "Redis 三坑", tab: 6, tone: "red", line: "单线程不是免死金牌" },
    ],
    render() {
      const W = 780, H = 460;
      let svg = "";
      const x0 = 80, x1 = W - 60, y = 130;
      svg += sketchLine(x0, y, x1, y, { seed: "d-ax", stroke: "var(--ink)", width: 2.4, single: true });
      svg += sketchArrow(x1 - 20, y, x1, y, { seed: "d-ax-a", stroke: "var(--ink)", width: 2, single: true });
      this.items.forEach((it, i) => {
        const x = x0 + (i / (this.items.length - 1)) * (x1 - x0);
        const up = i % 2 === 0;
        const yy = up ? y - 40 : y + 40;
        const active = i === this.sel;
        svg += sketchLine(x, y, x, yy + (up ? 10 : -10), { seed: `d-t-${i}`, stroke: active ? toneVar(it.tone, "stroke") : "var(--paper-border)", width: active ? 2.6 : 1.6 });
        svg += sketchCircle(x, yy, active ? 17 : 12, { seed: `d-c-${i}`, fill: active ? toneVar(it.tone, "fill") : "var(--paper-card)", stroke: toneVar(it.tone, "stroke"), width: active ? 2.6 : 2, shadow: active });
        svg += svgText(x, yy + 3, it.icon, { size: active ? 14 : 11 });
        svg += `<g class="svg-clickable" data-d="${i}"><circle cx="${x}" cy="${yy}" r="22" fill="transparent"/></g>`;
        svg += svgText(x, yy + (up ? -24 : 24), it.name, { size: 10.5, weight: 700, fill: active ? toneVar(it.tone, "text") : "var(--ink-muted)" });
      });
      const m = this.items[this.sel];
      svg += sketchRect(80, 230, W - 160, 140, { seed: "d-card", fill: toneVar(m.tone, "fill"), stroke: toneVar(m.tone, "stroke"), width: 2.4, shadow: true });
      svg += svgText(W / 2, 268, `${m.icon} ${m.name}`, { size: 20, hand: true, weight: 800, fill: toneVar(m.tone, "text") });
      svg += svgText(W / 2, 300, m.line, { size: 13, fill: "var(--ink)" });
      svg += svgText(W / 2, 332, "点上方里程碑切换，或右侧按钮直达对应实验", { size: 11.5, mono: true, fill: toneVar(m.tone, "stroke") });
      svg += `<g><rect x="${W / 2 - 170}" y="${H - 42}" width="340" height="30" rx="8" fill="var(--paper-card)" stroke="${toneVar(m.tone, "stroke")}" stroke-width="2"/>`;
      svg += svgText(W / 2, H - 22, "存储、复制、事务、缓存——数据层的关键权衡", { size: 12, weight: 700, fill: "var(--ink)" });
      svg += `</g>`;

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(`选中「${m.name}」：${m.line}。数据层的选型本质是「愿意把复杂度压在哪条路径」——写路径、读路径、恢复路径、还是业务对账路径。`, false);
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = "SRE-Data 时间剧场：七种数据层权衡";
      $("stage-subtitle").textContent = "从存储引擎到跨机房复制，每个实验回答一个选型代价问题";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${toneVar(m.tone, "stroke")}">${m.name}</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        "ok", "数据主线", "7 个实验",
        [
          { label: "当前选中", val: m.name, cls: m.tone },
          { label: "主线", val: m.line, cls: "" },
          { label: "直达实验", val: `Tab ${m.tab + 1}`, cls: "blue" },
        ]
      );

      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>进入实验</span></div>
        <div class="ctrl-group"><div class="btn-row">
          <button class="action-btn" data-d-go="${m.tab}" type="button">打开「${esc(m.name)}」实验 →</button>
        </div></div>
        <div class="ctrl-group"><div class="ctrl-label"><span>点上方任一里程碑圆点切换选中</span></div></div>
      `;

      $("explainer-panel").innerHTML = renderExplainer(
        "为什么按「代价放在哪」来排？",
        `<p>SRE-Data 整本书的核心是「数据层的每一笔账都要选边」，七个实验各对应一个常被忽视的成本项：</p>
         <ul>
           <li><strong>存储引擎</strong>（DATA-01）：把复杂度压写还是读；</li>
           <li><strong>隔离级别</strong>（DATA-02）：把一致性压运行时还是应用层；</li>
           <li><strong>法定组</strong>（DATA-06）：把耐用性压写延迟还是读延迟；</li>
           <li><strong>事务</strong>（DATA-09）：把原子性压全局锁还是业务补偿；</li>
           <li><strong>复制</strong>（DATA-16）：把持久性压写吞吐还是副本数；</li>
           <li><strong>缓存</strong>（DATA-14）：把 QPS 压内存还是 DB + 雪崩概率。</li>
         </ul>`,
        "../README/",
        "SRE-Data 全书地图"
      );

      $("stage-host").querySelectorAll("[data-d]").forEach((g) => { g.onclick = () => { this.sel = Number(g.dataset.d); this.render(); }; });
      $("controls-panel").querySelectorAll("[data-d-go]").forEach((b) => { b.onclick = () => { PG.switchTab(Number(b.dataset.dGo)); }; });
    },
    next() { this.sel = (this.sel + 1) % this.items.length; this.render(); },
    prev() { this.sel = (this.sel - 1 + this.items.length) % this.items.length; this.render(); },
    seek(i) { this.sel = i % this.items.length; this.render(); },
    reset() { stopPlayback(); this.sel = 0; this.render(); },
  };

  /* -- Badges & boot ----------------------------------------------------------- */


  /* =========================================================================
     TAB 09: 前沿新章交互实验台（数字口径 100% 取自对应章节 calc/NN.py 实跑）
     ========================================================================= */
  const FRONTIER_SCENARIOS = [
  {
    "id": "data25",
    "chapter": "DATA-25",
    "href": "../25-parallel-fs-metadata-sre/",
    "name": "并行文件系统 MDS 元数据内存墙（calc/25.py）",
    "xLabel": "活跃小文件规模（百万文件）",
    "yLabel": "MDS 全量元数据内存 (GiB)",
    "xMin": 10,
    "xMax": 500,
    "xStep": 10,
    "xDefault": 100,
    "critX": 22,
    "critNote": "64 GiB 上限仅容 22.4M",
    "riskName": "CephFS (3 KiB/inode)",
    "safeName": "Lustre (1.5 KiB/inode)",
    "xs": [
      10,
      50,
      100,
      200,
      300,
      500
    ],
    "riskYs": [
      28.6,
      143.1,
      286.1,
      572.2,
      858.3,
      1430.5
    ],
    "safeYs": [
      14.3,
      71.5,
      143.1,
      286.1,
      429.2,
      715.3
    ],
    "unit": "GiB",
    "blurb": "1 亿活跃小文件在 CephFS 下需 286.1 GiB 元数据内存，64 GiB mds_cache_memory_limit 仅容 22.37M inode 即爆 CAP_RECALL 风暴。"
  },
  {
    "id": "data26",
    "chapter": "DATA-26",
    "href": "../26-major-db-upgrade-cloud-disk-burst/",
    "name": "4 TiB 逻辑复制全量拷贝 WAL 槽位堆积（calc/26.py）",
    "xLabel": "copy_data 导出速率 (MiB/s)",
    "yLabel": "主库 WAL 保留体积 (GiB)",
    "xMin": 80,
    "xMax": 320,
    "xStep": 40,
    "xDefault": 160,
    "critX": 200,
    "critNote": "512 GiB 槽位上限",
    "riskName": "逻辑全量 copy_data (GiB)",
    "safeName": "physical2logical (GiB)",
    "xs": [
      80,
      120,
      160,
      200,
      240,
      320
    ],
    "riskYs": [
      1280.0,
      853.3,
      640.0,
      512.0,
      426.7,
      320.0
    ],
    "safeYs": [
      22.0,
      22.0,
      22.0,
      22.0,
      22.0,
      22.0
    ],
    "unit": "GiB",
    "blurb": "4 TiB 库、25 MiB/s WAL 下，80 MiB/s 限速拷贝耗时 14.56h 堆积 1,280 GiB（2.5× 爆 512 GiB 槽）；物理备库转逻辑仅占 21.97 GiB。"
  }
];

  function interpSeries(xs, ys, x) {
    if (x <= xs[0]) return ys[0];
    if (x >= xs[xs.length - 1]) return ys[ys.length - 1];
    for (let i = 0; i < xs.length - 1; i++) {
      if (x >= xs[i] && x <= xs[i + 1]) {
        const t = (x - xs[i]) / (xs[i + 1] - xs[i]);
        return ys[i] + t * (ys[i + 1] - ys[i]);
      }
    }
    return ys[ys.length - 1];
  }

  const tabFrontier = {
    scenIdx: 0,
    x: FRONTIER_SCENARIOS[0].xDefault,
    render() {
      const s = FRONTIER_SCENARIOS[this.scenIdx % FRONTIER_SCENARIOS.length];
      if (this.x < s.xMin || this.x > s.xMax) this.x = s.xDefault;
      const W = 780, H = 430;
      const x0 = 74, x1 = W - 46, y0 = 64, y1 = 286;
      const allYs = [...s.riskYs, ...s.safeYs];
      const minY = Math.min(0, ...allYs);
      const maxY = Math.max(...allYs) * 1.12 || 1;
      const px = (xv) => x0 + ((xv - s.xMin) / (s.xMax - s.xMin)) * (x1 - x0);
      const py = (yv) => y1 - ((yv - minY) / (maxY - minY)) * (y1 - y0);

      let svg = "";
      svg += svgText(W / 2, 24, `${s.chapter} · ${s.name}`, { size: 13.5, weight: 800, fill: "var(--ink)" });
      svg += sketchLine(x0, y1, x1, y1, { seed: `fr-ax-${s.id}`, stroke: "var(--ink)", width: 2, single: true });
      svg += sketchLine(x0, y1, x0, y0, { seed: `fr-ay-${s.id}`, stroke: "var(--ink)", width: 2, single: true });
      svg += svgText(x0 - 10, y0 - 6, s.yLabel, { size: 10, mono: true, fill: "var(--ink-muted)", anchor: "end" });
      svg += svgText((x0 + x1) / 2, y1 + 24, s.xLabel, { size: 10.5, mono: true, fill: "var(--ink-muted)" });

      // 临界参考虚线（不用 sketchZigzag，用标准虚线 + 圆点）
      const cx = px(s.critX);
      svg += sketchLine(cx, y1, cx, y0, { seed: `fr-cr-${s.id}`, stroke: "var(--amber-stroke)", width: 1.8, dashed: "6 4", single: true });
      svg += svgText(Math.min(x1 - 54, Math.max(x0 + 54, cx)), y0 + 10, s.critNote, { size: 10, mono: true, weight: 700, fill: "var(--amber-text)" });

      // 风险曲线（红）与稳态/治理曲线（绿）
      for (let i = 0; i < s.xs.length - 1; i++) {
        svg += sketchLine(px(s.xs[i]), py(s.riskYs[i]), px(s.xs[i + 1]), py(s.riskYs[i + 1]), { seed: `fr-r-${s.id}-${i}`, stroke: "var(--red-stroke)", width: 2.8 });
        svg += sketchLine(px(s.xs[i]), py(s.safeYs[i]), px(s.xs[i + 1]), py(s.safeYs[i + 1]), { seed: `fr-g-${s.id}-${i}`, stroke: "var(--green-stroke)", width: 2.4, dashed: "6 4" });
      }
      const curRisk = interpSeries(s.xs, s.riskYs, this.x);
      const curSafe = interpSeries(s.xs, s.safeYs, this.x);
      const curPx = px(this.x);
      svg += sketchLine(curPx, y1, curPx, y0, { seed: `fr-cur-${s.id}`, stroke: "var(--blue-stroke)", width: 2, dashed: "4 4", single: true });
      svg += sketchCircle(curPx, py(curRisk), 7, { seed: `fr-pr-${s.id}`, fill: "var(--red-fill)", stroke: "var(--red-stroke)", width: 2.4, shadow: true });
      svg += sketchCircle(curPx, py(curSafe), 6, { seed: `fr-pg-${s.id}`, fill: "var(--green-fill)", stroke: "var(--green-stroke)", width: 2.2 });

      // 图例 + 底栏判词
      svg += sketchLine(x0 + 10, y1 + 48, x0 + 38, y1 + 48, { seed: `fr-lr-${s.id}`, stroke: "var(--red-stroke)", width: 2.8, single: true });
      svg += svgText(x0 + 46, y1 + 52, `${s.riskName}: ${curRisk.toFixed(2)}${s.unit}`, { size: 10.5, mono: true, fill: "var(--red-text)", anchor: "start" });
      svg += sketchLine(W / 2 + 10, y1 + 48, W / 2 + 38, y1 + 48, { seed: `fr-lg-${s.id}`, stroke: "var(--green-stroke)", width: 2.4, dashed: "5 3", single: true });
      svg += svgText(W / 2 + 46, y1 + 52, `${s.safeName}: ${curSafe.toFixed(2)}${s.unit}`, { size: 10.5, mono: true, fill: "var(--green-text)", anchor: "start" });

      const crossed = this.x >= s.critX;
      svg += sketchRect(x0, y1 + 72, x1 - x0, 44, {
        seed: `fr-box-${s.id}`,
        fill: crossed ? "var(--red-fill)" : "var(--green-fill)",
        stroke: crossed ? "var(--red-stroke)" : "var(--green-stroke)",
        width: 1.8, shadow: true, rx: 8,
      });
      svg += svgText((x0 + x1) / 2, y1 + 98, crossed ? `⚠ 参数 ${this.x} 已跨过临界区（${s.critNote}）· 对比红/绿曲线落差` : `✓ 参数 ${this.x} 尚处安全区 · 继续向右拖动可触发临界拐点`, {
        size: 11.5, weight: 800, fill: crossed ? "var(--red-text)" : "var(--green-text)",
      });

      $("stage-host").innerHTML = wrapSvg(W, H, svg);
      setCaption(s.blurb, crossed);
      setPlaybackUI(0, 0, false);
      $("stage-title").textContent = `${s.chapter} · ${s.name}`;
      $("stage-subtitle").textContent = "前沿补篇可拖参数实验室 · 红线无治理 vs 绿线护栏口径（全部源自 calc/ 实算）";
      $("stage-header-extra").innerHTML = `<span class="stamp-badge" style="color:${crossed ? "var(--red-stroke)" : "var(--green-stroke)"}">${s.chapter}</span>`;

      $("invariant-panel").innerHTML = renderStatusCard(
        crossed ? "violated" : "ok",
        crossed ? "已跨临界拐点" : "处于稳态安全区",
        `${s.chapter} · x=${this.x}`,
        [
          { label: s.riskName, val: `${curRisk.toFixed(2)}${s.unit}`, cls: "red" },
          { label: s.safeName, val: `${curSafe.toFixed(2)}${s.unit}`, cls: "green" },
          { label: "临界阈值", val: s.critNote, cls: "blue" },
        ]
      );
      if (crossed) awardBadge("frontier_lab");

      const scenButtons = FRONTIER_SCENARIOS.length > 1
        ? `<div class="ctrl-group"><div class="ctrl-label"><span>切换前沿新章场景</span></div><div class="seg-control">${FRONTIER_SCENARIOS.map((sc, i) => `<button class="seg-btn ${i === this.scenIdx ? "active" : ""}" data-fr-sc="${i}" type="button">${esc(sc.chapter)}</button>`).join("")}</div></div>`
        : "";
      $("controls-panel").innerHTML = `
        <div class="panel-heading"><span>前沿新章参数调节</span></div>
        ${scenButtons}
        <div class="ctrl-group">
          <div class="ctrl-label"><span>${esc(s.xLabel)} = <strong>${this.x}</strong></span></div>
          <input type="range" id="fr-slider" min="${s.xMin}" max="${s.xMax}" step="${s.xStep}" value="${this.x}" style="width:100%" />
        </div>
      `;
      $("controls-panel").querySelectorAll("[data-fr-sc]").forEach((b) => {
        b.onclick = () => {
          this.scenIdx = Number(b.dataset.frSc);
          this.x = FRONTIER_SCENARIOS[this.scenIdx].xDefault;
          this.render();
        };
      });
      const sl = $("fr-slider");
      if (sl) sl.oninput = () => { this.x = Number(sl.value); this.render(); };

      $("explainer-panel").innerHTML = renderExplainer(
        `${s.chapter} 为什么必须用定量曲线卡红线？`,
        `<p>${esc(s.blurb)}</p>`,
        s.href,
        `阅读 ${s.chapter} 完整正文章节`
      );
    },
    next() { stopPlayback(); },
    prev() { stopPlayback(); },
    seek() {},
    reset() {
      const s = FRONTIER_SCENARIOS[this.scenIdx % FRONTIER_SCENARIOS.length];
      this.x = s.xDefault;
      this.render();
    },
  };

  const BADGES = {
    cache_snow: { icon: "❄", name: "雪崩目击", desc: "把缓存命中率拖下来，看回源放大超过 8 倍" },
    mvcc_skew: { icon: "📸", name: "写出偏斜", desc: "在快照隔离下看到两个合法事务合出非法结果" },
    quorum_dirty: { icon: "⚓", name: "给自己挖坑", desc: "把 W+R 调到 ≤N，看读写如何可错开" },
    txn_blocked: { icon: "🧾", name: "锁在第二阶段", desc: "在 2PC 协调者崩溃场景看参与者持锁卡死" },
    kafka_risk: { icon: "📨", name: "参数配松了", desc: "把 acks/min.isr 配成「Leader 单点就吃」的状态" },
    redis_bigkey: { icon: "🔥", name: "网卡烧满", desc: "把大 Key 调到打满 10G 网卡" },
    wal_flip: { icon: "🌲", name: "改写占优点", desc: "把工作负载写占比推过交叉点，让 LSM 反超 B 树" },
    quorum_flush: { icon: "⚓", name: "多数派直觉", desc: "在多数派配置下直观看到写∩读必有交集" },
    frontier_lab: { icon: "💾", name: "前沿数据面通关", desc: "在 DATA-25/26 前沿实验台摸清 MDS 内存墙或 WAL 槽爆盘线" },
  };

  const TABS = [tabCache, tabMvcc, tabQuorum, tabTxn, tabWal, tabKafka, tabRedis, tabTheater, tabFrontier];

  const TAB_STATE_FIELDS = {
    0: ["curHit", "scenario"],
    1: ["iso"],
    2: ["N", "w", "r"],
    3: ["proto", "scenario"],
    4: ["workload"],
    5: ["replicas", "isr", "minIsr", "acks"],
    6: ["bigKeyMib", "bigKeyQps", "datasetGib", "writeRate", "cow"],
    7: ["sel"],
    8: ["scenIdx", "x"],
  };

  PG.boot({
    book: { slug: "sre-data", title: "SRE-Data", siteTitle: "SRE-Data", home: "../" },
    tabs: TABS,
    badges: BADGES,
    stateFields: TAB_STATE_FIELDS,
  });
})();
