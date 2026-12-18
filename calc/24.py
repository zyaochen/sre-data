#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-24: Derived Data & Stateful Stream Processing.

Covers five models cited in book/24-derived-data-stream-consistency.md:
  1. CDC initial snapshot vs DBLog watermark incremental snapshot: PostgreSQL
     logical replication slot WAL retention & disk-exhaustion horizon.
  2. Apache Flink RocksDB stream-stream join state growth across retention
     windows (15m..30d), full vs incremental checkpoint upload duration, and
     cold state recovery time.
  3. Chandy-Lamport Aligned Checkpoint backpressure barrier-alignment stall vs
     FLIP-76 Unaligned Checkpoint + Buffer Debloating size/recovery trade-off.
  4. Event-time heavy-tailed out-of-orderness: Watermark delay vs late-event
     drop rate & open-window state overhead (Model 4a), plus 2PC KafkaSink
     transaction.timeout.ms vs failover recovery data-loss boundary (Model 4b).
  5. Illustrative 50,000 events/s order-payment CDC + Flink derived-view
     composite incident scenario (before vs after governance).

Standard library only. Run directly:
  python3 calc/24.py
  python3 calc/24.py --selftest
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, Tuple


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def lognormal_params(median: float, p99: float) -> Tuple[float, float]:
    """Return (mu, sigma) of log-normal with given median and 99th percentile."""
    z99 = 2.3263478740408408
    mu = math.log(median)
    sigma = (math.log(p99) - mu) / z99
    return mu, sigma


def lognormal_sf(x: float, mu: float, sigma: float) -> float:
    """Survival function P(X > x) for log-normal(mu, sigma)."""
    if x <= 0.0:
        return 1.0
    z = (math.log(x) - mu) / (sigma * math.sqrt(2.0))
    return 0.5 * math.erfc(z)


# ---------------------------------------------------------------------------
# Model 1: CDC Initial Snapshot WAL Retention vs DBLog Watermark Incremental
# ---------------------------------------------------------------------------


def model1_cdc_wal_retention() -> Dict[str, object]:
    """PostgreSQL logical replication slot WAL pinning during snapshot.

    Source table size: 1.2 TiB = 1,228.8 GiB = 1,258,291.2 MiB.
    WAL disk capacity: 500.0 GiB; max_slot_wal_keep_size guard: 350.0 GiB (70%).
    """
    table_gib = 1228.8  # 1.2 TiB
    table_mib = table_gib * 1024.0
    wal_disk_gib = 500.0
    wal_guard_gib = 350.0

    # Non-interleaved snapshot modes (slot cannot advance until full snapshot finishes)
    # (label, read_mib_s, wal_rates)
    snap_modes = [
        ("单线程全量快照 (60 MiB/s)", 60.0),
        ("4 并发分段非交错 (200 MiB/s)", 200.0),
        ("8 并发分段非交错 (320 MiB/s)", 320.0),
        ("16 并发分段非交错 (420 MiB/s)", 420.0),
    ]
    wal_rates = [40.0, 80.0, 120.0, 200.0]  # MiB/s

    blocking_rows = []
    for label, read_mib_s in snap_modes:
        dur_s = table_mib / read_mib_s
        dur_h = dur_s / 3600.0
        # Critical WAL rate that hits 350 GiB guard
        r_crit_mib_s = (wal_guard_gib * 1024.0) / dur_s
        per_rate = {}
        for r_wal in wal_rates:
            pinned_gib = (r_wal * dur_s) / 1024.0
            t_full_h = (wal_disk_gib * 1024.0 / r_wal) / 3600.0
            if pinned_gib >= wal_disk_gib:
                status = f"disk_full@{t_full_h:.2f}h"
            elif pinned_gib >= wal_guard_gib:
                status = "slot_invalidated"
            else:
                status = "safe"
            per_rate[r_wal] = {
                "pinned_gib": pinned_gib,
                "ratio_to_disk": pinned_gib / wal_disk_gib,
                "status": status,
                "time_to_disk_full_h": t_full_h,
            }
        blocking_rows.append(
            {
                "label": label,
                "read_mib_s": read_mib_s,
                "dur_s": dur_s,
                "dur_h": dur_h,
                "r_crit_mib_s": r_crit_mib_s,
                "per_rate": per_rate,
            }
        )

    # DBLog / Debezium Watermark Incremental Snapshot:
    # Chunk = 128 MiB read at 80 MiB/s (1.60 s) + 0.40 s low/high watermark & merge = 2.00 s window.
    # Live log streaming advances confirmed_flush_lsn after every chunk window!
    chunk_mib = 128.0
    chunk_read_mib_s = 80.0
    window_overhead_s = 0.40
    window_s = (chunk_mib / chunk_read_mib_s) + window_overhead_s  # 2.00 s
    total_chunks = int(math.ceil(table_mib / chunk_mib))
    # Interleaved throughput = 128 MiB / (2.00 s + 0.50 s live-tail slice) = 51.2 MiB/s -> 6.83 h total wall time
    interleave_cycle_s = window_s + 0.50
    inc_total_h = (total_chunks * interleave_cycle_s) / 3600.0
    inc_per_rate = {}
    for r_wal in wal_rates:
        max_pinned_gib = (r_wal * window_s) / 1024.0
        inc_per_rate[r_wal] = {
            "max_pinned_gib": max_pinned_gib,
            "max_pinned_mib": r_wal * window_s,
            "status": "safe",
        }

    return {
        "table_gib": table_gib,
        "wal_disk_gib": wal_disk_gib,
        "wal_guard_gib": wal_guard_gib,
        "wal_rates": wal_rates,
        "blocking_rows": blocking_rows,
        "incremental": {
            "chunk_mib": chunk_mib,
            "window_s": window_s,
            "total_chunks": total_chunks,
            "total_h": inc_total_h,
            "per_rate": inc_per_rate,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Flink RocksDB Stream-Stream Join State & Checkpoint Arithmetic
# ---------------------------------------------------------------------------


def model2_rocksdb_state_checkpoint() -> Dict[str, object]:
    """Stream-stream join state volume, full vs incremental CP, and cold recovery.

    Stream 1 (Orders):   30,000 events/s * 512 B = 15.36 MB/s
    Stream 2 (Payments): 20,000 events/s * 384 B =  7.68 MB/s
    Total raw ingress:   50,000 events/s, 23.04 MB/s = 21.9727 MiB/s.
    RocksDB on-disk multiplier: LSM space amp 1.65 * Snappy/LZ4 ratio 0.70 = 1.155.
    Checkpoint interval: 60 s; 64 slots; aggregate S3/GCS upload 1.60 GiB/s, download 2.40 GiB/s.
    Incremental delta per 60 s: new L0/L1 SSTs (WA_inc=2.2 * 0.70 comp) + 0.8% existing state compaction churn.
    """
    lambda1, sz1 = 30000.0, 512.0
    lambda2, sz2 = 20000.0, 384.0
    raw_bytes_s = lambda1 * sz1 + lambda2 * sz2
    raw_mib_s = raw_bytes_s / (1024.0 * 1024.0)
    lsm_space_amp = 1.65
    comp_ratio = 0.70
    disk_mult = lsm_space_amp * comp_ratio  # 1.155

    cp_interval_s = 60.0
    upload_gib_s = 1.60
    download_gib_s = 2.40
    wa_inc = 2.20
    compaction_churn_per_cp = 0.008  # 0.8% of live SSTs rewritten per 60 s

    new_delta_gib = (raw_mib_s * cp_interval_s * wa_inc * comp_ratio) / 1024.0

    windows = [
        ("15 min (0.25 h)", 0.25),
        ("1 h", 1.0),
        ("6 h", 6.0),
        ("24 h (推荐上限)", 24.0),
        ("7 d (168 h)", 168.0),
        ("30 d (720 h 无 TTL)", 720.0),
    ]
    rows = []
    for label, hours in windows:
        sec = hours * 3600.0
        state_gib = (raw_mib_s * sec * disk_mult) / 1024.0
        state_tib = state_gib / 1024.0
        full_cp_s = state_gib / upload_gib_s
        inc_delta_gib = new_delta_gib + compaction_churn_per_cp * state_gib
        inc_cp_s = inc_delta_gib / upload_gib_s
        cold_rec_s = state_gib / download_gib_s
        cold_rec_min = cold_rec_s / 60.0
        rows.append(
            {
                "label": label,
                "hours": hours,
                "state_gib": state_gib,
                "state_tib": state_tib,
                "full_cp_s": full_cp_s,
                "inc_delta_gib": inc_delta_gib,
                "inc_cp_s": inc_cp_s,
                "inc_fits_interval": inc_cp_s < cp_interval_s,
                "cold_rec_s": cold_rec_s,
                "cold_rec_min": cold_rec_min,
            }
        )

    return {
        "events_s": lambda1 + lambda2,
        "raw_mib_s": raw_mib_s,
        "disk_mult": disk_mult,
        "cp_interval_s": cp_interval_s,
        "upload_gib_s": upload_gib_s,
        "download_gib_s": download_gib_s,
        "new_delta_gib": new_delta_gib,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 3: Aligned vs Unaligned Checkpoint Under Backpressure
# ---------------------------------------------------------------------------


def model3_checkpoint_backpressure() -> Dict[str, object]:
    """Chandy-Lamport Aligned barrier alignment vs FLIP-76 Unaligned Checkpoint.

    Topology: 3 shuffle boundaries (K=3), parallelism P=32.
    Per-subtask per-stage network buffer cap: B_sub = 32.0 MiB (total across 32 subtasks * 3 stages = 3.00 GiB).
    Base async RocksDB state upload: T_state = 12.0 s (for ~19.20 GiB @ 1.6 GiB/s; Model 2 24h incremental is 19.11 GiB / 11.95 s).
    Checkpoint timeout: T_timeout = 180.0 s; interval = 60.0 s.
    Unaligned buffer snapshot upload bandwidth: 0.80 GiB/s (shared with RocksDB); active-record finish overhead: 0.50 s.
    With Buffer Debloating (target = 1.0 s), buffer cap shrinks dynamically to min(B_sub, 1.0 s * mu) -> max 0.30 GiB cluster-wide.
    """
    k_stages = 3
    parallelism = 32
    b_sub_mib = 32.0
    cluster_buf_cap_gib = (k_stages * parallelism * b_sub_mib) / 1024.0  # 3.00 GiB
    t_state_s = 12.0
    t_timeout_s = 180.0
    unaligned_up_gib_s = 0.80
    active_rec_s = 0.50

    # (label, effective_drain_mib_s, buffer_fill_ratio)
    scenarios = [
        ("健康稳态 (100%)", 20.0, 0.05),
        ("轻度抖动 (50%)", 10.0, 0.25),
        ("中度背压 (20%)", 4.0, 0.80),
        ("重度倾斜 (5%)", 1.0, 1.00),
        ("极度背压 (2.5%)", 0.50, 1.00),
        ("Sink 濒停 (1.25%)", 0.25, 1.00),
    ]

    rows = []
    for label, mu_mib_s, fill in scenarios:
        crit_queued_mib = k_stages * b_sub_mib * fill
        t_align_s = crit_queued_mib / mu_mib_s
        t_aligned_total_s = t_align_s + t_state_s
        aligned_timeout = t_aligned_total_s > t_timeout_s

        inflight_gib = cluster_buf_cap_gib * fill
        t_unaligned_total_s = t_state_s + active_rec_s + (inflight_gib / unaligned_up_gib_s)

        # With Buffer Debloating (target 1.0 s per stage, bounded by 10% cap = 0.30 GiB cluster-wide)
        debloat_sub_mib = min(b_sub_mib * fill, mu_mib_s * 1.0)
        debloat_cluster_gib = min(
            0.30, (k_stages * parallelism * debloat_sub_mib) / 1024.0
        )
        t_debloat_unaligned_s = (
            t_state_s + active_rec_s + (debloat_cluster_gib / unaligned_up_gib_s)
        )

        # Extra recovery replay time at nominal cluster drain rate (P * 8 MiB/s = 256 MiB/s)
        rec_replay_unaligned_s = (inflight_gib * 1024.0) / 256.0
        rec_replay_debloat_s = (debloat_cluster_gib * 1024.0) / 256.0

        rows.append(
            {
                "label": label,
                "mu_mib_s": mu_mib_s,
                "fill": fill,
                "t_align_s": t_align_s,
                "t_aligned_total_s": t_aligned_total_s,
                "aligned_timeout": aligned_timeout,
                "inflight_gib": inflight_gib,
                "t_unaligned_total_s": t_unaligned_total_s,
                "debloat_cluster_gib": debloat_cluster_gib,
                "t_debloat_unaligned_s": t_debloat_unaligned_s,
                "rec_replay_unaligned_s": rec_replay_unaligned_s,
                "rec_replay_debloat_s": rec_replay_debloat_s,
            }
        )

    return {
        "k_stages": k_stages,
        "parallelism": parallelism,
        "cluster_buf_cap_gib": cluster_buf_cap_gib,
        "t_state_s": t_state_s,
        "t_timeout_s": t_timeout_s,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 4: Watermark Late-Event Drop Rate & 2PC Sink Commit Timeout Window
# ---------------------------------------------------------------------------


def model4_watermark_and_eos() -> Dict[str, object]:
    """Model 4a: Heavy-tailed out-of-orderness vs Watermark delay & state multiplier.
    Model 4b: Kafka 2PC Sink transaction.timeout.ms vs failover recovery data loss.

    Out-of-orderness mixture:
      - 95% normal network/ingest: log-normal(median=0.8 s, p99=6.0 s)
      -  5% mobile offline/retry:  log-normal(median=18.0 s, p99=180.0 s)
    Base 60 s tumbling window at 50,000 events/s * 512 B * 1.155 RocksDB mult = 1.65 GiB per 60 s window.
    """
    mu1, sig1 = lognormal_params(0.8, 6.0)
    mu2, sig2 = lognormal_params(18.0, 180.0)
    w_norm, w_tail = 0.95, 0.05

    win_s = 60.0
    events_s = 50000.0
    base_win_gib = (events_s * 512.0 * win_s * 1.155) / (1024.0**3)

    deltas = [2.0, 5.0, 10.0, 30.0, 60.0, 180.0, 300.0]
    wm_rows = []
    for d in deltas:
        p_late = w_norm * lognormal_sf(d, mu1, sig1) + w_tail * lognormal_sf(d, mu2, sig2)
        late_pct = 100.0 * p_late
        late_events_min = events_s * 60.0 * p_late
        state_mult = (win_s + d) / win_s
        open_state_gib = base_win_gib * state_mult
        wm_rows.append(
            {
                "delta_s": d,
                "late_pct": late_pct,
                "late_events_min": late_events_min,
                "state_mult": state_mult,
                "open_state_gib": open_state_gib,
            }
        )

    # Model 4b: 2PC KafkaSink transaction timeout vs downtime
    # Safe bound: transaction.timeout.ms > T_cp_max (120 s) + T_down
    t_cp_interval_s = 60.0
    t_cp_max_s = 120.0
    records_per_cp = int(events_s * t_cp_interval_s)  # 3,000,000 records/checkpoint

    eos_scenarios = [
        ("Pod 秒级重启", 45.0, 300.0),
        ("JobManager 切主 + 2 TiB 重载", 420.0, 300.0),
        ("JobManager 切主 + 2 TiB 重载", 420.0, 900.0),
        ("Broker 滚动重启 + 人工介入", 1200.0, 900.0),
        ("Broker 滚动重启 + 人工介入", 1200.0, 1800.0),
    ]
    eos_rows = []
    for label, t_down_s, tx_timeout_s in eos_scenarios:
        needed_s = t_cp_max_s + t_down_s
        safe = tx_timeout_s > needed_s
        lost_records = 0 if safe else records_per_cp
        eos_rows.append(
            {
                "label": label,
                "t_down_s": t_down_s,
                "tx_timeout_s": tx_timeout_s,
                "needed_s": needed_s,
                "safe": safe,
                "lost_records": lost_records,
            }
        )

    return {
        "base_win_gib": base_win_gib,
        "records_per_cp": records_per_cp,
        "t_cp_max_s": t_cp_max_s,
        "wm_rows": wm_rows,
        "eos_rows": eos_rows,
    }


# ---------------------------------------------------------------------------
# Model 5: Illustrative Composite Governance Scenario (50,000 events/s)
# ---------------------------------------------------------------------------


def model5_composite_scenario(
    m1: Dict[str, object],
    m2: Dict[str, object],
    m3: Dict[str, object],
    m4: Dict[str, object],
) -> Dict[str, object]:
    """Summarize before/after metrics for the 50,000 events/s derived-view pipeline."""
    # M1: 80 MiB/s WAL rate
    m1_before_wal = m1["blocking_rows"][0]["per_rate"][80.0]["pinned_gib"]  # 1638.40 GiB
    m1_after_wal = m1["incremental"]["per_rate"][80.0]["max_pinned_gib"]    # 0.16 GiB
    # M2: 7d no-TTL vs 24h TTL
    m2_before = m2["rows"][4]  # 7 d (168 h)
    m2_after = m2["rows"][3]   # 24 h
    # M3: 0.50 MiB/s severe backpressure (index 4)
    m3_before = m3["rows"][4]
    # M4a: 5 s tight watermark vs 30 s watermark + 300 s allowed lateness + side output
    m4_tight = m4["wm_rows"][1]  # delta=5 s
    m4_bal = m4["wm_rows"][3]    # delta=30 s
    m4_late = m4["wm_rows"][6]   # delta=300 s
    # M4b: 420 s failover under 300 s tx timeout vs idempotent PK upsert
    m4_eos_fail = m4["eos_rows"][1]

    return {
        "m1_before_wal_gib": m1_before_wal,
        "m1_after_wal_gib": m1_after_wal,
        "m1_wal_reduction_x": m1_before_wal / m1_after_wal,
        "m2_before_state_tib": m2_before["state_tib"],
        "m2_after_state_tib": m2_after["state_tib"],
        "m2_before_inc_cp_s": m2_before["inc_cp_s"],
        "m2_after_inc_cp_s": m2_after["inc_cp_s"],
        "m2_before_rec_min": m2_before["cold_rec_min"],
        "m2_after_rec_min": m2_after["cold_rec_min"],
        "m3_before_aligned_s": m3_before["t_aligned_total_s"],
        "m3_after_debloat_s": m3_before["t_debloat_unaligned_s"],
        "m3_after_buf_gib": m3_before["debloat_cluster_gib"],
        "m4_tight_drop_pct": m4_tight["late_pct"],
        "m4_bal_drop_pct": m4_bal["late_pct"],
        "m4_300s_tail_pct": m4_late["late_pct"],
        "m4_eos_lost_records": m4_eos_fail["lost_records"],
    }


# ---------------------------------------------------------------------------
# Pretty Printer & Self-Test
# ---------------------------------------------------------------------------


def print_report() -> None:
    m1 = model1_cdc_wal_retention()
    m2 = model2_rocksdb_state_checkpoint()
    m3 = model3_checkpoint_backpressure()
    m4 = model4_watermark_and_eos()
    m5 = model5_composite_scenario(m1, m2, m3, m4)

    print("=== MODEL 1: CDC Snapshot PostgreSQL WAL Retention (1.2 TiB table, 500 GiB WAL disk, 350 GiB guard) ===")
    for r in m1["blocking_rows"]:
        p80 = r["per_rate"][80.0]
        p120 = r["per_rate"][120.0]
        p200 = r["per_rate"][200.0]
        print(
            f"  {r['label']:28s} | dur={r['dur_h']:5.2f} h | r_crit={r['r_crit_mib_s']:6.2f} MiB/s | "
            f"@80MiB/s={p80['pinned_gib']:7.2f} GiB ({p80['status']:16s}) | "
            f"@120MiB/s={p120['pinned_gib']:7.2f} GiB | @200MiB/s={p200['pinned_gib']:7.2f} GiB"
        )
    inc = m1["incremental"]
    print(
        f"  DBLog Watermark Incremental  | chunk={inc['chunk_mib']:.0f} MiB | win={inc['window_s']:.2f} s | "
        f"chunks={inc['total_chunks']} | wall={inc['total_h']:.2f} h | "
        f"@80MiB/s={inc['per_rate'][80.0]['max_pinned_gib']:.2f} GiB ({inc['per_rate'][80.0]['max_pinned_mib']:.0f} MiB) | "
        f"@200MiB/s={inc['per_rate'][200.0]['max_pinned_gib']:.2f} GiB ({inc['per_rate'][200.0]['max_pinned_mib']:.0f} MiB)"
    )

    print("\n=== MODEL 2: Flink RocksDB Stream-Stream Join State & Checkpoint (50k ev/s, 21.97 MiB/s raw, mult=1.155) ===")
    print(f"  Base new-ingest delta per 60 s CP (WA=2.2, comp=0.70): {m2['new_delta_gib']:.2f} GiB")
    for r in m2["rows"]:
        fit = "OK" if r["inc_fits_interval"] else "EXCEEDS_60s"
        print(
            f"  {r['label']:20s} | state={r['state_gib']:8.2f} GiB ({r['state_tib']:5.2f} TiB) | "
            f"full_cp={r['full_cp_s']:8.1f} s | inc_delta={r['inc_delta_gib']:6.2f} GiB "
            f"({r['inc_cp_s']:5.2f} s, {fit:11s}) | cold_rec={r['cold_rec_min']:6.2f} min"
        )

    print("\n=== MODEL 3: Aligned vs Unaligned Checkpoint Under Backpressure (K=3 stages, P=32, 3.00 GiB buf cap, timeout=180 s) ===")
    for r in m3["rows"]:
        st = "TIMEOUT" if r["aligned_timeout"] else "OK"
        print(
            f"  {r['label']:18s} | mu={r['mu_mib_s']:5.2f} MiB/s | fill={r['fill']*100:4.0f}% | "
            f"aligned={r['t_aligned_total_s']:6.2f} s (align={r['t_align_s']:6.2f} s, {st:7s}) | "
            f"unaligned={r['t_unaligned_total_s']:5.2f} s (+{r['inflight_gib']:4.2f} GiB, rec+{r['rec_replay_unaligned_s']:4.1f} s) | "
            f"debloat={r['t_debloat_unaligned_s']:5.2f} s (+{r['debloat_cluster_gib']:4.2f} GiB)"
        )

    print("\n=== MODEL 4a: Heavy-Tailed Out-of-Orderness Watermark Trade-off (95% med=0.8s/p99=6s + 5% med=18s/p99=180s) ===")
    print(f"  Base 60 s tumbling window RocksDB state: {m4['base_win_gib']:.2f} GiB")
    for r in m4["wm_rows"]:
        print(
            f"  delta={r['delta_s']:5.0f} s | late_drop={r['late_pct']:6.3f}% ({r['late_events_min']:9.0f} ev/min) | "
            f"state_mult={r['state_mult']:4.2f}x | open_state={r['open_state_gib']:5.2f} GiB"
        )

    print("\n=== MODEL 4b: 2PC KafkaSink transaction.timeout.ms vs Failover Downtime (T_cp_max=120 s, 3,000,000 rec/CP) ===")
    for r in m4["eos_rows"]:
        st = "SAFE" if r["safe"] else f"DATA_LOSS({r['lost_records']:,})"
        print(
            f"  {r['label']:30s} | down={r['t_down_s']:6.0f} s | need>{r['needed_s']:6.0f} s | "
            f"tx_timeout={r['tx_timeout_s']:6.0f} s | {st}"
        )

    print("\n=== MODEL 5: Illustrative 50,000 events/s Derived-View Pipeline Before vs After Governance ===")
    print(
        f"  WAL pinned (@80 MiB/s)  : {m5['m1_before_wal_gib']:.2f} GiB -> {m5['m1_after_wal_gib']:.2f} GiB "
        f"({m5['m1_wal_reduction_x']:.0f}x reduction)"
    )
    print(
        f"  RocksDB Join state      : {m5['m2_before_state_tib']:.2f} TiB -> {m5['m2_after_state_tib']:.2f} TiB "
        f"| inc CP {m5['m2_before_inc_cp_s']:.2f} s -> {m5['m2_after_inc_cp_s']:.2f} s "
        f"| rec {m5['m2_before_rec_min']:.1f} min -> {m5['m2_after_rec_min']:.1f} min"
    )
    print(
        f"  Backpressure CP (0.5M/s): {m5['m3_before_aligned_s']:.2f} s (TIMEOUT) -> "
        f"{m5['m3_after_debloat_s']:.2f} s (debloat +{m5['m3_after_buf_gib']:.2f} GiB)"
    )
    print(
        f"  Late drop (5s -> 30s+AL): {m5['m4_tight_drop_pct']:.3f}% -> {m5['m4_bal_drop_pct']:.3f}% "
        f"(300s AL tail={m4['wm_rows'][6]['late_pct']:.3f}% + Side Output = 0.000% unrecovered)"
    )
    print(
        f"  Failover 2PC loss       : {m5['m4_eos_lost_records']:,} rec lost (@300s timeout) -> 0 (Idempotent PK Upsert)"
    )


def selftest() -> None:
    m1 = model1_cdc_wal_retention()
    assert abs(m1["blocking_rows"][0]["dur_h"] - 5.8254) < 0.01
    assert abs(m1["blocking_rows"][0]["per_rate"][80.0]["pinned_gib"] - 1638.40) < 0.1
    assert m1["blocking_rows"][0]["per_rate"][80.0]["status"].startswith("disk_full")
    assert m1["incremental"]["per_rate"][200.0]["max_pinned_gib"] < 0.50

    m2 = model2_rocksdb_state_checkpoint()
    assert abs(m2["rows"][3]["state_gib"] - 2141.30) < 0.1
    assert m2["rows"][3]["inc_fits_interval"] is True
    assert m2["rows"][4]["inc_fits_interval"] is False

    m3 = model3_checkpoint_backpressure()
    assert m3["rows"][0]["aligned_timeout"] is False
    assert m3["rows"][4]["aligned_timeout"] is True
    assert m3["rows"][5]["t_unaligned_total_s"] < 30.0
    assert m3["rows"][5]["debloat_cluster_gib"] <= 0.30

    m4 = model4_watermark_and_eos()
    drops = [r["late_pct"] for r in m4["wm_rows"]]
    assert drops == sorted(drops, reverse=True)
    assert drops[0] > 10.0 and drops[-1] < 0.5
    assert m4["eos_rows"][1]["safe"] is False
    assert m4["eos_rows"][1]["lost_records"] == 3000000
    assert m4["eos_rows"][2]["safe"] is True

    m5 = model5_composite_scenario(m1, m2, m3, m4)
    assert m5["m1_wal_reduction_x"] > 10000.0
    print("calc/24.py selftest: ALL PASS")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    elif "--json" in sys.argv:
        m1 = model1_cdc_wal_retention()
        m2 = model2_rocksdb_state_checkpoint()
        m3 = model3_checkpoint_backpressure()
        m4 = model4_watermark_and_eos()
        m5 = model5_composite_scenario(m1, m2, m3, m4)
        payload = {
            "chapter": "DATA-24",
            "model1_cdc_wal_retention": m1,
            "model2_rocksdb_state_checkpoint": m2,
            "model3_checkpoint_backpressure": m3,
            "model4_watermark_and_eos": m4,
            "model5_composite_scenario": m5,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print_report()
