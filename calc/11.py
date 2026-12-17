#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-11: Horizontal Sharding & Lock-Free Online DDL.

Covers three quantitative models cited in book/11-sharding-online-ddl.md:
  1. Zipfian hotspot skew across 64 shards at 128,000 QPS and 100,000 active keys
     (s = 0.0, 0.8, 1.0, 1.2, 1.4 -> 1.06x..21.45x skew).
  2. 64-way Scatter-Gather tail probability (1 - 0.99^64 = 47.4%) vs 2-hop Lookup
     Vindex, plus MDL exclusive-lock queue jump (1,000 QPS x 3 s = 3,000 threads)
     and consistent-hashing migration lower bound (64 -> 80 shards = 20%).
  3. gh-ost online DDL hyperbolic catch-up divergence for 200M rows (20k copy/s,
     15k apply/s) across 0..13,500 rows/s DML (166.7..1666.7 min vs 360 min window).

Standard library only. Run directly:
  python3 calc/11.py
  python3 calc/11.py --selftest
  python3 calc/11.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def harmonic_generalized(n: int, s: float) -> float:
    m = min(n, 4096)
    head = sum(k ** (-s) for k in range(1, m + 1))
    if n <= m:
        return head
    kf, mf = float(n), float(m)
    if abs(s - 1.0) < 1e-12:
        tail = (
            math.log(kf / mf)
            + 0.5 * (1.0 / kf - 1.0 / mf)
            - (1.0 / 12.0) * (1.0 / (kf**2) - 1.0 / (mf**2))
        )
    else:
        tail = (
            (kf ** (1.0 - s) - mf ** (1.0 - s)) / (1.0 - s)
            + 0.5 * (kf ** (-s) - mf ** (-s))
            - (s / 12.0) * (kf ** (-s - 1.0) - mf ** (-s - 1.0))
        )
    return head + tail


# ---------------------------------------------------------------------------
# Model 1: Zipf Key Skew Across 64 Shards
# ---------------------------------------------------------------------------


def model1_zipf_skew() -> Dict[str, object]:
    shards = 64
    total_qps = 128000.0
    num_keys = 100000
    mean_qps = total_qps / shards

    rows = []
    for s in [0.0, 0.8, 1.0, 1.2, 1.4]:
        if s == 0.0:
            hot_qps = mean_qps + math.sqrt(2.0 * mean_qps * math.log(shards))
        else:
            top_share = 1.0 / harmonic_generalized(num_keys, s)
            top_qps = total_qps * top_share
            hot_qps = top_qps + (total_qps - top_qps) / shards
        rows.append(
            {
                "zipf_s": s,
                "mean_qps": mean_qps,
                "hottest_qps": hot_qps,
                "skew_ratio": hot_qps / mean_qps,
            }
        )
    return {"shards": shards, "total_qps": total_qps, "num_keys": num_keys, "rows": rows}


# ---------------------------------------------------------------------------
# Model 2: 64-Way Scatter-Gather Tail, MDL Pile-Up & Modulo vs Consistent Hash
# ---------------------------------------------------------------------------


def model2_fanout_and_mdl() -> Dict[str, object]:
    p_slow_single = 0.01
    prob_64_fanout_pct = (1.0 - (1.0 - p_slow_single) ** 64) * 100.0
    prob_2hop_lookup_pct = (1.0 - (1.0 - p_slow_single) ** 2) * 100.0

    # MDL exclusive-lock queue jump: 1,000 QPS queued for 3 s = 3,000 blocked threads
    mdl_qps = 1000
    mdl_wait_s = 3
    mdl_blocked_conns = mdl_qps * mdl_wait_s

    # Remap ratio when scaling 64 -> 80 shards:
    # static mod M -> M': exact keys remapped fraction over LCM(64,80)=320
    lcm_n = math.lcm(64, 80)
    static_mod_remapped_pct = (
        sum(1 for k in range(lcm_n) if (k % 64) != (k % 80)) / lcm_n
    ) * 100.0
    consistent_hash_lower_bound_pct = (1.0 - 64.0 / 80.0) * 100.0

    return {
        "scatter_64_slow_prob_pct": prob_64_fanout_pct,
        "lookup_2hop_slow_prob_pct": prob_2hop_lookup_pct,
        "mdl_blocked_conns_3s": mdl_blocked_conns,
        "scale_64_to_80_static_mod_remap_pct": static_mod_remapped_pct,
        "scale_64_to_80_consistent_hash_pct": consistent_hash_lower_bound_pct,
    }


# ---------------------------------------------------------------------------
# Model 3: gh-ost Online DDL Catch-Up Divergence
# ---------------------------------------------------------------------------


def model3_ghost_ddl() -> Dict[str, object]:
    rows_total = 200_000_000
    copy_rate = 20000.0
    apply_rate = 15000.0
    window_limit_min = 360.0  # 6-hour low-traffic change window

    copy_s = rows_total / copy_rate
    rows = []
    for dml in [0.0, 3000.0, 6000.0, 9000.0, 12000.0, 13500.0]:
        catchup_s = (dml * copy_s) / (apply_rate - dml)
        total_min = (copy_s + catchup_s) / 60.0
        rows.append(
            {
                "dml_rows_s": dml,
                "copy_s": copy_s,
                "catchup_s": catchup_s,
                "total_min": total_min,
                "total_hours": total_min / 60.0,
                "fits_6h_window": total_min <= window_limit_min,
            }
        )
    return {
        "rows_total": rows_total,
        "copy_rate_rows_s": copy_rate,
        "apply_rate_rows_s": apply_rate,
        "window_limit_min": window_limit_min,
        "rows": rows,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-11",
        "model1_zipf_skew": model1_zipf_skew(),
        "model2_fanout_and_mdl": model2_fanout_and_mdl(),
        "model3_ghost_ddl": model3_ghost_ddl(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: Zipf Key Skew Across 64 Shards (128,000 QPS, 100k keys, mean=2,000 QPS) ===")
    for r in data["model1_zipf_skew"]["rows"]:
        print(
            f"  s={r['zipf_s']:3.1f} | mean={r['mean_qps']:6.1f} QPS | "
            f"hottest={r['hottest_qps']:7.1f} QPS ({r['skew_ratio']:5.2f}x skew)"
        )

    m2 = data["model2_fanout_and_mdl"]
    print("\n=== MODEL 2: Scatter-Gather Tail, MDL Pile-Up & Reshard Remap ===")
    print(
        f"  64-way fanout P(>p99)={m2['scatter_64_slow_prob_pct']:.1f}% vs 2-hop Lookup={m2['lookup_2hop_slow_prob_pct']:.2f}% | "
        f"MDL 3 s @1k QPS={m2['mdl_blocked_conns_3s']:,} blocked conns"
    )
    print(
        f"  64->80 remap: static mod={m2['scale_64_to_80_static_mod_remap_pct']:.1f}% vs "
        f"consistent hash lower bound={m2['scale_64_to_80_consistent_hash_pct']:.1f}%"
    )

    print("\n=== MODEL 3: gh-ost Online DDL Convergence (200M rows, copy=20k/s, apply=15k/s, limit=360 min) ===")
    for r in data["model3_ghost_ddl"]["rows"]:
        tag = "OK" if r["fits_6h_window"] else "EXCEEDS_6H"
        print(
            f"  dml={r['dml_rows_s']:5.0f} rows/s | copy={r['copy_s']:5.0f} s + catchup={r['catchup_s']:5.0f} s "
            f"= {r['total_min']:6.1f} min ({r['total_hours']:4.1f} h) [{tag}]"
        )


def selftest() -> None:
    data = compute_all()

    z_by_s = {r["zipf_s"]: r for r in data["model1_zipf_skew"]["rows"]}
    assert abs(z_by_s[0.0]["hottest_qps"] - 2129.0) < 0.1
    assert abs(z_by_s[0.8]["hottest_qps"] - 4765.4) < 0.1
    assert abs(z_by_s[1.0]["hottest_qps"] - 12421.7) < 0.1
    assert abs(z_by_s[1.2]["hottest_qps"] - 26746.7) < 0.1
    assert abs(z_by_s[1.2]["skew_ratio"] - 13.37) < 0.01
    assert abs(z_by_s[1.4]["hottest_qps"] - 42901.8) < 0.1

    m2 = data["model2_fanout_and_mdl"]
    assert abs(m2["scatter_64_slow_prob_pct"] - 47.44) < 0.05
    assert m2["mdl_blocked_conns_3s"] == 3000
    assert abs(m2["scale_64_to_80_static_mod_remap_pct"] - 80.0) < 1e-6
    assert abs(m2["scale_64_to_80_consistent_hash_pct"] - 20.0) < 1e-6

    d_by_dml = {r["dml_rows_s"]: r for r in data["model3_ghost_ddl"]["rows"]}
    assert abs(d_by_dml[0.0]["total_min"] - 166.7) < 0.1
    assert abs(d_by_dml[3000.0]["total_min"] - 208.3) < 0.1
    assert abs(d_by_dml[6000.0]["total_min"] - 277.8) < 0.1
    assert abs(d_by_dml[9000.0]["total_min"] - 416.7) < 0.1
    assert abs(d_by_dml[12000.0]["total_min"] - 833.3) < 0.1
    assert abs(d_by_dml[13500.0]["total_min"] - 1666.7) < 0.1
    assert d_by_dml[6000.0]["fits_6h_window"] is True
    assert d_by_dml[9000.0]["fits_6h_window"] is False

    print("calc/11.py selftest: ALL PASS")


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
