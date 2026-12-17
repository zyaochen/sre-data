#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-13: Multi-Region Active-Active Data Plane & Cross-Region Reconciliation.

Covers three quantitative models cited in book/13-multi-region-data-reconcile.md:
  1. Fiber-optic speed-of-light RTT (1,000-3,000 km -> 30-150 ms) and Little's Law
     lock/connection amplification (4-round tx: 2 ms local -> 120-600 ms = 60x-300x),
     plus 16-cell blast-radius isolation (6.25% vs 100%).
  2. CDC replication lag scaling across 2, 4, 6, 8, 10 min write bursts (8,000 TPS
     primary, 2,000 TPS apply, 1,000 TPS post -> 6x catch-up multiplier, 60 min at 10 min).
  3. Physical-clock LWW silent overwrite (+80 ms skew), PN-Counter negative overdraft
     counterexample (100 - 80 - 80 = -60), Merkle chunk digest (10,000 x 16 B = 156.25 KiB),
     and 270 s Dirty Switch timeline.

Standard library only. Run directly:
  python3 calc/13.py
  python3 calc/13.py --selftest
  python3 calc/13.py --json
"""

from __future__ import annotations

import json
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Speed-of-Light RTT & Cell Isolation
# ---------------------------------------------------------------------------


def model1_wan_rtt_and_cells() -> Dict[str, object]:
    fiber_speed_km_ms = 200.0  # c / 1.47 approx 200 km/ms
    local_tx_ms = 2.0
    sql_round_trips = 4
    rtt_low_ms, rtt_high_ms = 30.0, 150.0

    remote_low_ms = sql_round_trips * rtt_low_ms
    remote_high_ms = sql_round_trips * rtt_high_ms
    amp_low_x = remote_low_ms / local_tx_ms
    amp_high_x = remote_high_ms / local_tx_ms

    cells = 16
    return {
        "fiber_speed_km_ms": fiber_speed_km_ms,
        "one_way_prop_1200km_ms": 1200.0 / fiber_speed_km_ms,
        "local_tx_ms": local_tx_ms,
        "sql_round_trips": sql_round_trips,
        "remote_tx_ms_range": [remote_low_ms, remote_high_ms],
        "lock_pool_amp_x_range": [amp_low_x, amp_high_x],
        "cells": cells,
        "cell_blast_radius_pct": 100.0 / cells,
    }


# ---------------------------------------------------------------------------
# Model 2: CDC Replication Lag Scaling Across 2..10 min Bursts
# ---------------------------------------------------------------------------


def model2_cdc_burst_scaling() -> Dict[str, object]:
    pri_tps, apply_tps, post_tps = 8000.0, 2000.0, 1000.0
    catchup_multiplier = (pri_tps - apply_tps) / (apply_tps - post_tps)  # 6.0x
    rows = []
    for burst_min in [2.0, 4.0, 6.0, 8.0, 10.0]:
        burst_s = burst_min * 60.0
        backlog_tx = (pri_tps - apply_tps) * burst_s
        end_lag_s = burst_s * (1.0 - apply_tps / pri_tps)
        peak_lag_s = burst_s * (pri_tps / apply_tps - 1.0)
        peak_min = burst_min * (pri_tps / apply_tps)
        catchup_min = (backlog_tx / (apply_tps - post_tps)) / 60.0
        rows.append(
            {
                "burst_min": burst_min,
                "backlog_tx": backlog_tx,
                "end_lag_s": end_lag_s,
                "peak_lag_s": peak_lag_s,
                "peak_min": peak_min,
                "catchup_min": catchup_min,
            }
        )
    return {
        "primary_tps": pri_tps,
        "apply_tps": apply_tps,
        "post_tps": post_tps,
        "catchup_multiplier_x": catchup_multiplier,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 3: LWW Skew, PN-Counter Overdraft, Merkle Chunks & 270 s Dirty Switch
# ---------------------------------------------------------------------------


def model3_conflict_reconcile_and_dirty_switch() -> Dict[str, object]:
    # LWW skew: Region A clock +80 ms fast writes v=100 at real t=1000 ms (ts=1080);
    # Region B accurate clock writes v=200 at real t=1030 ms (ts=1030).
    ts_a, val_a = 1000 + 80, 100
    ts_b, val_b = 1030, 200
    lww_winner = val_a if ts_a >= ts_b else val_b

    # PN-Counter merge on 100 initial balance: A deducts 80, B deducts 80 concurrently
    p_a, n_a = [100, 0], [80, 0]
    p_b, n_b = [100, 0], [0, 80]
    p_merged = [max(p_a[i], p_b[i]) for i in range(2)]
    n_merged = [max(n_a[i], n_b[i]) for i in range(2)]
    pn_value = sum(p_merged[i] - n_merged[i] for i in range(2))

    # Merkle tree chunk digest for 100M rows (10,000 rows/chunk, 16 B digest)
    total_rows = 100_000_000
    chunk_rows = 10_000
    chunks = total_rows // chunk_rows
    digest_bytes = chunks * 16
    digest_kib = digest_bytes / 1024.0

    # Dirty Switch 270 s timeline within 300 s emergency budget
    dirty_switch = {
        "decide_s": 60,
        "epoch_fence_end_s": 90,
        "target_writable_s": 150,
        "full_recovery_s": 270,
        "budget_s": 300,
    }

    return {
        "lww_skew_case": {
            "ts_a_ms": ts_a,
            "ts_b_ms": ts_b,
            "true_newer_val": val_b,
            "lww_winner": lww_winner,
            "silent_overwrite": lww_winner != val_b,
        },
        "pn_counter_overdraft": {
            "initial": 100,
            "concurrent_debits": [80, 80],
            "merged_value": pn_value,
            "violates_non_negative": pn_value < 0,
        },
        "merkle_reconcile": {
            "total_rows": total_rows,
            "chunk_rows": chunk_rows,
            "chunks": chunks,
            "leaf_digest_bytes": digest_bytes,
            "leaf_digest_kib": digest_kib,
            "streaming_wait_s": 5,
        },
        "dirty_switch": dirty_switch,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-13",
        "model1_wan_rtt_and_cells": model1_wan_rtt_and_cells(),
        "model2_cdc_burst_scaling": model2_cdc_burst_scaling(),
        "model3_conflict_reconcile_and_dirty_switch": model3_conflict_reconcile_and_dirty_switch(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_wan_rtt_and_cells"]
    print("=== MODEL 1: Speed-of-Light RTT & Cell Blast-Radius Isolation ===")
    print(
        f"  4-round remote tx: {m1['remote_tx_ms_range'][0]:.0f}-{m1['remote_tx_ms_range'][1]:.0f} ms "
        f"({m1['lock_pool_amp_x_range'][0]:.0f}x-{m1['lock_pool_amp_x_range'][1]:.0f}x vs {m1['local_tx_ms']:.0f} ms local) | "
        f"{m1['cells']} cells -> {m1['cell_blast_radius_pct']:.2f}% blast radius"
    )

    m2 = data["model2_cdc_burst_scaling"]
    print(
        f"\n=== MODEL 2: CDC Burst Lag Scaling (8k->2k/1k TPS, {m2['catchup_multiplier_x']:.0f}x drain multiplier) ==="
    )
    for r in m2["rows"]:
        print(
            f"  burst={r['burst_min']:4.0f} min | backlog={r['backlog_tx']:9,.0f} tx | "
            f"end={r['end_lag_s']:3.0f} s | peak={r['peak_lag_s']:4.0f} s @{r['peak_min']:4.1f} min | "
            f"catchup={r['catchup_min']:4.1f} min"
        )

    m3 = data["model3_conflict_reconcile_and_dirty_switch"]
    mk = m3["merkle_reconcile"]
    ds = m3["dirty_switch"]
    print("\n=== MODEL 3: LWW Skew, PN-Counter Overdraft, Merkle Chunks & Dirty Switch ===")
    print(
        f"  LWW +80 ms skew winner={m3['lww_skew_case']['lww_winner']} (true newer={m3['lww_skew_case']['true_newer_val']}) | "
        f"PN-Counter 100-80-80={m3['pn_counter_overdraft']['merged_value']} (overdraft)"
    )
    print(
        f"  Merkle 100M rows: {mk['chunks']:,} chunks x 16 B = {mk['leaf_digest_bytes']:,} B ({mk['leaf_digest_kib']:.2f} KiB) | "
        f"Dirty Switch recovery={ds['full_recovery_s']} s (decide={ds['decide_s']} s, writable={ds['target_writable_s']} s)"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_wan_rtt_and_cells"]
    assert m1["remote_tx_ms_range"] == [120.0, 600.0]
    assert m1["lock_pool_amp_x_range"] == [60.0, 300.0]
    assert abs(m1["cell_blast_radius_pct"] - 6.25) < 1e-9

    m2 = data["model2_cdc_burst_scaling"]
    assert abs(m2["catchup_multiplier_x"] - 6.0) < 1e-9
    by_b = {r["burst_min"]: r for r in m2["rows"]}
    assert by_b[2.0]["backlog_tx"] == 720_000 and by_b[2.0]["peak_lag_s"] == 360.0 and by_b[2.0]["catchup_min"] == 12.0
    assert by_b[4.0]["backlog_tx"] == 1_440_000 and by_b[4.0]["peak_lag_s"] == 720.0 and by_b[4.0]["catchup_min"] == 24.0
    assert by_b[6.0]["backlog_tx"] == 2_160_000 and by_b[6.0]["peak_lag_s"] == 1080.0 and by_b[6.0]["catchup_min"] == 36.0
    assert by_b[8.0]["backlog_tx"] == 2_880_000 and by_b[8.0]["peak_lag_s"] == 1440.0 and by_b[8.0]["catchup_min"] == 48.0
    assert by_b[10.0]["backlog_tx"] == 3_600_000 and by_b[10.0]["end_lag_s"] == 450.0 and by_b[10.0]["peak_lag_s"] == 1800.0 and by_b[10.0]["catchup_min"] == 60.0

    m3 = data["model3_conflict_reconcile_and_dirty_switch"]
    assert m3["lww_skew_case"]["silent_overwrite"] is True
    assert m3["pn_counter_overdraft"]["merged_value"] == -60
    assert m3["merkle_reconcile"]["leaf_digest_bytes"] == 160_000
    assert abs(m3["merkle_reconcile"]["leaf_digest_kib"] - 156.25) < 1e-6
    assert m3["dirty_switch"]["full_recovery_s"] == 270

    print("calc/13.py selftest: ALL PASS")


def main(argv: List[str]) -> int:
    if "--selftest" in argv:
        selftest()
        return 0
    data = compute_all()
    if "--json" in argv:
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0
    print_report(data)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
