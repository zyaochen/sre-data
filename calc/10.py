#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-10: Primary-Replica Replication & HA Failover.

Covers three quantitative models cited in book/10-mysql-pg-replication-ha.md:
  1. Primary write-burst replication lag trajectory (8,000 TPS for 10 min vs
     2,000 TPS single-thread applier, post=1,000 TPS -> 3.6M backlog, 450 s end lag,
     1,800 s peak lag at 40 min, 60 min catch-up to zero at 70 min) vs WRITESET 8 workers.
  2. Semi-sync 10,000 ms timeout pool exhaustion (2,000 TPS fills 64-conn pool in 32 ms)
     and zombie PostgreSQL replication slot WAL accumulation (50 MiB/s x 6 h > 1 TiB).
  3. No-PK ROW-format full-table scan amplification (100k deletes x 5M rows = 5e11
     comparisons) and GTID set-difference alignment.

Standard library only. Run directly:
  python3 calc/10.py
  python3 calc/10.py --selftest
  python3 calc/10.py --json
"""

from __future__ import annotations

import json
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Replication Lag Backlog, Peak & Trajectory
# ---------------------------------------------------------------------------


def repl_lag_calc(
    pri_tps: float, apply_tps: float, burst_min: float, post_tps: float
) -> Dict[str, object]:
    if pri_tps <= apply_tps:
        return {
            "apply_tps": apply_tps,
            "backlog_tx": 0.0,
            "end_lag_s": 0.0,
            "peak_lag_s": 0.0,
            "peak_min": 0.0,
            "catchup_min": 0.0,
            "zero_min": 0.0,
            "timeline": [],
        }
    burst_s = burst_min * 60.0
    backlog_tx = (pri_tps - apply_tps) * burst_s
    end_lag_s = burst_s * (1.0 - apply_tps / pri_tps)
    peak_lag_s = burst_s * (pri_tps / apply_tps - 1.0)
    peak_min = burst_min * (pri_tps / apply_tps)
    catchup_min = (backlog_tx / (apply_tps - post_tps)) / 60.0
    zero_min = burst_min + catchup_min

    # Piecewise commit-time lag at key minute marks (0..70 min)
    timeline = []
    for t_min in [0, 2, 6, 10, 20, 30, 40, 50, 60, 70]:
        t_s = t_min * 60.0
        applied_tx = apply_tps * t_s
        if applied_tx <= pri_tps * burst_s:
            ev_s = applied_tx / pri_tps
        else:
            ev_s = burst_s + (applied_tx - pri_tps * burst_s) / post_tps
        lag_s = max(0.0, t_s - ev_s)
        timeline.append({"t_min": t_min, "lag_s": lag_s})

    return {
        "apply_tps": apply_tps,
        "backlog_tx": backlog_tx,
        "end_lag_s": end_lag_s,
        "peak_lag_s": peak_lag_s,
        "peak_min": peak_min,
        "catchup_min": catchup_min,
        "zero_min": zero_min,
        "timeline": timeline,
    }


def model1_replication_lag() -> Dict[str, object]:
    return {
        "primary_burst_tps": 8000.0,
        "burst_min": 10.0,
        "post_tps": 1000.0,
        "single_thread_2000": repl_lag_calc(8000.0, 2000.0, 10.0, 1000.0),
        "writeset_8w_10000": repl_lag_calc(8000.0, 10000.0, 10.0, 1000.0),
    }


# ---------------------------------------------------------------------------
# Model 2: Semi-Sync Blocking Horizon & Zombie Slot WAL Accumulation
# ---------------------------------------------------------------------------


def model2_semisync_and_slot() -> Dict[str, object]:
    # Semi-sync timeout=10,000 ms; 2,000 TPS fills 64-conn pool in 32 ms
    tps = 2000.0
    pool_size = 64
    semisync_timeout_ms = 10000.0
    pool_fill_ms = (pool_size / tps) * 1000.0

    # Zombie replication slot at 50 MiB/s over 6 h
    wal_mib_s = 50.0
    hold_hours = 6.0
    retained_gib = (wal_mib_s * hold_hours * 3600.0) / 1024.0
    retained_tib = retained_gib / 1024.0

    return {
        "semisync_timeout_ms": semisync_timeout_ms,
        "pool_size": pool_size,
        "tps": tps,
        "pool_fill_ms": pool_fill_ms,
        "zombie_slot": {
            "wal_mib_s": wal_mib_s,
            "hold_hours": hold_hours,
            "retained_gib": retained_gib,
            "retained_tib": retained_tib,
        },
    }


# ---------------------------------------------------------------------------
# Model 3: No-PK ROW Scan Amplification & GTID Set Alignment
# ---------------------------------------------------------------------------


def model3_nopk_and_gtid() -> Dict[str, object]:
    deleted_rows = 100_000
    table_rows = 5_000_000
    comparisons = deleted_rows * table_rows  # 5e11

    # GTID difference Delta = Executed_new \ (Executed_rep U Retrieved_rep)
    executed_new = set(range(1, 101))
    executed_rep = set(range(1, 93))
    retrieved_rep = set(range(93, 97))
    delta_send = sorted(executed_new - (executed_rep | retrieved_rep))

    return {
        "nopk_deleted_rows": deleted_rows,
        "nopk_table_rows": table_rows,
        "nopk_row_comparisons": comparisons,
        "gtid_delta_count": len(delta_send),
        "gtid_delta_range": [delta_send[0], delta_send[-1]],
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-10",
        "model1_replication_lag": model1_replication_lag(),
        "model2_semisync_and_slot": model2_semisync_and_slot(),
        "model3_nopk_and_gtid": model3_nopk_and_gtid(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_replication_lag"]
    st = m1["single_thread_2000"]
    ws = m1["writeset_8w_10000"]
    print("=== MODEL 1: Replication Lag Burst & Catch-Up (8000 TPS x 10 min, post=1000 TPS) ===")
    print(
        f"  Single-thread (2k TPS): backlog={st['backlog_tx']:,.0f} tx | end_lag={st['end_lag_s']:.0f} s | "
        f"peak={st['peak_lag_s']:.0f} s @{st['peak_min']:.0f} min | catchup={st['catchup_min']:.1f} min (zero@{st['zero_min']:.0f} min)"
    )
    print(
        "  Trajectory: "
        + ", ".join(f"{p['t_min']}m={p['lag_s']:.0f}s" for p in st["timeline"])
    )
    print(
        f"  WRITESET 8w (10k TPS) : backlog={ws['backlog_tx']:,.0f} tx | peak={ws['peak_lag_s']:.0f} s"
    )

    m2 = data["model2_semisync_and_slot"]
    zs = m2["zombie_slot"]
    print("\n=== MODEL 2: Semi-Sync Pool Fill & Zombie Replication Slot WAL Bloat ===")
    print(
        f"  Semi-sync block ({m2['tps']:.0f} TPS, c={m2['pool_size']}): pool full in {m2['pool_fill_ms']:.1f} ms "
        f"(vs {m2['semisync_timeout_ms']:.0f} ms timeout)"
    )
    print(
        f"  Zombie slot ({zs['wal_mib_s']:.0f} MiB/s x {zs['hold_hours']:.0f} h): "
        f"{zs['retained_gib']:.1f} GiB ({zs['retained_tib']:.2f} TiB)"
    )

    m3 = data["model3_nopk_and_gtid"]
    print("\n=== MODEL 3: No-PK ROW Scan Amplification & GTID Set Alignment ===")
    print(
        f"  No-PK DELETE {m3['nopk_deleted_rows']:,} on {m3['nopk_table_rows']:,} rows = "
        f"{m3['nopk_row_comparisons']:.1e} comparisons | GTID delta={m3['gtid_delta_count']} tx ({m3['gtid_delta_range']})"
    )


def selftest() -> None:
    data = compute_all()

    st = data["model1_replication_lag"]["single_thread_2000"]
    assert abs(st["backlog_tx"] - 3_600_000.0) < 1e-6
    assert abs(st["end_lag_s"] - 450.0) < 1e-6
    assert abs(st["peak_lag_s"] - 1800.0) < 1e-6
    assert abs(st["peak_min"] - 40.0) < 1e-6
    assert abs(st["catchup_min"] - 60.0) < 1e-6
    assert abs(st["zero_min"] - 70.0) < 1e-6
    tl = {p["t_min"]: p["lag_s"] for p in st["timeline"]}
    assert tl == {0: 0.0, 2: 90.0, 6: 270.0, 10: 450.0, 20: 900.0, 30: 1350.0, 40: 1800.0, 50: 1200.0, 60: 600.0, 70: 0.0}
    assert data["model1_replication_lag"]["writeset_8w_10000"]["peak_lag_s"] == 0.0

    m2 = data["model2_semisync_and_slot"]
    assert abs(m2["pool_fill_ms"] - 32.0) < 1e-9
    assert m2["zombie_slot"]["retained_tib"] > 1.0

    m3 = data["model3_nopk_and_gtid"]
    assert m3["nopk_row_comparisons"] == 500_000_000_000
    assert m3["gtid_delta_count"] == 4

    print("calc/10.py selftest: ALL PASS")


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
