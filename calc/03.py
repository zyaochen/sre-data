#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-03: Compaction Write Stalls, PostgreSQL XID Wraparound & InnoDB Purge.

Covers four quantitative models cited in book/03-compaction-gc-stall.md:
  1. RocksDB Write Stall thresholds, delayed write backoff (16 MiB/s * 0.8^k), and
     Leveled vs Tiered compaction bandwidth (100 MB/s foreground -> 3.2 GB/s disk write).
  2. LSM 1-Billion-key Bloom Filter + Block Index memory footprint (1.38 GiB monolithic
     vs <64 MiB pinned top-level partitioned index/filters).
  3. PostgreSQL 32-bit XID wraparound half-ring (2^31) & Autovacuum cost-limit
     throughput on a 2 TiB table (20ms/200 vs 2ms/200 vs 2ms/2000 NVMe tuned).
  4. Long-snapshot MVCC bloat progression (600 s .. 43,200 s at 5,000 TPS, 256 B/tuple).

Standard library only. Run directly:
  python3 calc/03.py
  python3 calc/03.py --selftest
  python3 calc/03.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: RocksDB Write Stall Backoff & Compaction Bandwidth
# ---------------------------------------------------------------------------


def model1_rocksdb_stall() -> Dict[str, object]:
    levels, t, wal = 4, 10.0, 1.0
    waf_leveled = wal + 1.0 + (levels - 1) * t
    saf_leveled = 1.0 + 1.0 / (t - 1.0)
    waf_tiered = wal + float(levels)
    saf_tiered = t

    fg_mb_s = 100.0
    leveled_gb_s = (fg_mb_s * waf_leveled) / 1000.0

    # Delayed write rate backoff: starts at 16 MiB/s, decays by 0.8 per congested window
    base_mib_s = 16.0
    decay = 0.8
    backoff_steps = []
    for step in range(6):
        rate_mib_s = base_mib_s * (decay**step)
        backoff_steps.append(
            {
                "step": step,
                "rate_mib_s": rate_mib_s,
                "rate_bytes_s": int(rate_mib_s * 1024 * 1024),
            }
        )

    return {
        "thresholds": {
            "l0_slowdown": 20,
            "l0_stop": 36,
            "pending_soft_gib": 64,
            "pending_hard_gib": 256,
            "default_max_write_buffer_number": 2,
        },
        "waf_leveled": waf_leveled,
        "saf_leveled": saf_leveled,
        "waf_tiered": waf_tiered,
        "saf_tiered": saf_tiered,
        "fg_mb_s": fg_mb_s,
        "leveled_disk_gb_s": leveled_gb_s,
        "backoff_steps": backoff_steps,
    }


# ---------------------------------------------------------------------------
# Model 2: 1-Billion-Key Metadata Footprint & Partitioned Filters
# ---------------------------------------------------------------------------


def model2_partitioned_metadata() -> Dict[str, object]:
    ln2 = math.log(2.0)
    target_fp = 0.01
    bpk = -math.log(target_fp) / (ln2 * ln2)
    hash_k = round(bpk * ln2)
    actual_fp_pct = ((1.0 - math.exp(-hash_k / bpk)) ** hash_k) * 100.0

    bloom_100m_mib = (100_000_000 * bpk) / (8.0 * 1024.0 * 1024.0)
    bloom_1b_mib = bloom_100m_mib * 10.0
    bloom_1b_gib = bloom_1b_mib / 1024.0
    index_1b_gib = 0.26  # 4 KiB data block index overhead for 1B keys
    monolithic_gib = bloom_1b_gib + index_1b_gib
    # Top-level partitioned index occupies 0.1% - 1.0% of total index+filter footprint
    top_level_low_mib = monolithic_gib * 1024.0 * 0.001
    top_level_high_mib = monolithic_gib * 1024.0 * 0.010

    return {
        "bits_per_key": bpk,
        "hash_k": hash_k,
        "actual_fp_pct": actual_fp_pct,
        "bloom_100m_mib": bloom_100m_mib,
        "bloom_1b_mib": bloom_1b_mib,
        "bloom_1b_gib": bloom_1b_gib,
        "index_1b_gib": index_1b_gib,
        "monolithic_gib": monolithic_gib,
        "partitioned_top_mib_range": [top_level_low_mib, top_level_high_mib],
    }


# ---------------------------------------------------------------------------
# Model 3: PostgreSQL XID Wraparound & Autovacuum Cost-Limit Throughput
# ---------------------------------------------------------------------------


def model3_pg_vacuum_cost() -> Dict[str, object]:
    table_tib = 2.0
    table_mib = table_tib * 1024.0 * 1024.0
    page_kib = 8.0
    workers = 3
    target_6h_mib_s = table_mib / (6.0 * 3600.0)

    configs = [
        ("PG<=11 old (20ms/200, miss=10)", 20.0, 200.0, 30.0),
        ("Old delay (20ms/200, miss=2)", 20.0, 200.0, 22.0),
        ("PG 14+ default (2ms/200, miss=2)", 2.0, 200.0, 22.0),
        ("NVMe tuned (2ms/2000, miss=2)", 2.0, 2000.0, 22.0),
    ]
    rows = []
    for label, delay_ms, cost_limit, page_cost in configs:
        total_kib_s = (cost_limit / page_cost) * (1000.0 / delay_ms) * page_kib
        total_mib_s = total_kib_s / 1024.0
        worker_mib_s = total_mib_s / workers
        scan_hours = (table_mib / worker_mib_s) / 3600.0
        rows.append(
            {
                "label": label,
                "delay_ms": delay_ms,
                "cost_limit": cost_limit,
                "page_cost": page_cost,
                "total_mib_s": total_mib_s,
                "worker_mib_s": worker_mib_s,
                "scan_2tib_hours": scan_hours,
                "scan_2tib_days": scan_hours / 24.0,
                "meets_6h_target": worker_mib_s >= target_6h_mib_s,
            }
        )

    return {
        "xid_half_ring": 1 << 31,
        "freeze_max_age": 200_000_000,
        "failsafe_age": 1_600_000_000,
        "xid_warn_remaining": 40_000_000,
        "xid_stop_remaining": 3_000_000,
        "table_tib": table_tib,
        "workers": workers,
        "target_6h_mib_s": target_6h_mib_s,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 4: Long-Snapshot MVCC Bloat Progression (5,000 TPS)
# ---------------------------------------------------------------------------


def model4_mvcc_progression() -> Dict[str, object]:
    tps, tuple_bytes, live_gib = 5000.0, 256.0, 50.0
    rows = []
    for hold_s in [600, 1800, 3600, 14400, 43200]:
        dead = int(tps * hold_s)
        bloat_gib = (dead * tuple_bytes) / (1024.0**3)
        ratio = (live_gib + bloat_gib) / live_gib
        rows.append(
            {
                "hold_sec": hold_s,
                "dead_tuples": dead,
                "bloat_gib": bloat_gib,
                "size_ratio": ratio,
            }
        )
    return {"tps": tps, "tuple_bytes": tuple_bytes, "live_gib": live_gib, "rows": rows}


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-03",
        "model1_rocksdb_stall": model1_rocksdb_stall(),
        "model2_partitioned_metadata": model2_partitioned_metadata(),
        "model3_pg_vacuum_cost": model3_pg_vacuum_cost(),
        "model4_mvcc_progression": model4_mvcc_progression(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_rocksdb_stall"]
    print("=== MODEL 1: RocksDB Write Stall & Compaction Bandwidth (L=4, T=10) ===")
    print(
        f"  Leveled WAF={m1['waf_leveled']:.1f}x / SAF={m1['saf_leveled']:.2f}x "
        f"(@{m1['fg_mb_s']:.0f} MB/s fg -> {m1['leveled_disk_gb_s']:.2f} GB/s disk) | "
        f"Tiered WAF={m1['waf_tiered']:.1f}x / SAF={m1['saf_tiered']:.1f}x"
    )
    print(
        "  Delayed write backoff: "
        + ", ".join(f"step{s['step']}={s['rate_mib_s']:.2f} MiB/s" for s in m1["backoff_steps"][:4])
    )

    m2 = data["model2_partitioned_metadata"]
    print("\n=== MODEL 2: 1B-Key LSM Metadata Footprint (p=0.01) ===")
    print(
        f"  100M Bloom={m2['bloom_100m_mib']:.1f} MiB ({m2['bits_per_key']:.2f} b/k, k={m2['hash_k']}) | "
        f"1B Bloom={m2['bloom_1b_gib']:.2f} GiB + Index={m2['index_1b_gib']:.2f} GiB = "
        f"{m2['monolithic_gib']:.2f} GiB -> Partitioned top={m2['partitioned_top_mib_range'][0]:.1f}..{m2['partitioned_top_mib_range'][1]:.1f} MiB"
    )

    m3 = data["model3_pg_vacuum_cost"]
    print(
        f"\n=== MODEL 3: PostgreSQL Autovacuum Cost Limit on 2 TiB Table "
        f"(W={m3['workers']}, 6h target={m3['target_6h_mib_s']:.2f} MiB/s) ==="
    )
    for r in m3["rows"]:
        tag = "OK" if r["meets_6h_target"] else "STARVED"
        print(
            f"  {r['label']:34s} | total={r['total_mib_s']:6.2f} MiB/s | "
            f"worker={r['worker_mib_s']:6.2f} MiB/s | 2TiB={r['scan_2tib_hours']:6.1f}h "
            f"({r['scan_2tib_days']:4.1f}d) [{tag}]"
        )

    print("\n=== MODEL 4: Long-Snapshot MVCC Bloat (5000 TPS, 256 B/tuple, 50 GiB live) ===")
    for r in data["model4_mvcc_progression"]["rows"]:
        print(
            f"  hold={r['hold_sec']:5d}s | dead={r['dead_tuples']:11,d} | "
            f"bloat={r['bloat_gib']:5.2f} GiB | table={r['size_ratio']:.2f}x"
        )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_rocksdb_stall"]
    assert abs(m1["waf_leveled"] - 32.0) < 1e-9
    assert abs(m1["leveled_disk_gb_s"] - 3.2) < 1e-9
    assert abs(m1["backoff_steps"][1]["rate_mib_s"] - 12.8) < 1e-9
    assert m1["backoff_steps"][1]["rate_bytes_s"] == 13_421_772

    m2 = data["model2_partitioned_metadata"]
    assert abs(m2["bloom_100m_mib"] - 114.3) < 0.1
    assert abs(m2["bloom_1b_gib"] - 1.12) < 0.01
    assert abs(m2["monolithic_gib"] - 1.38) < 0.01
    assert m2["partitioned_top_mib_range"][1] < 64.0

    m3 = data["model3_pg_vacuum_cost"]
    assert abs(m3["target_6h_mib_s"] - 97.09) < 0.01
    r_pg11, r_old, r_def, r_nvme = m3["rows"]
    assert abs(r_pg11["worker_mib_s"] - 0.87) < 0.01
    assert abs(r_old["total_mib_s"] - 3.55) < 0.01
    assert abs(r_old["worker_mib_s"] - 1.18) < 0.01
    assert abs(r_def["total_mib_s"] - 35.51) < 0.01
    assert abs(r_def["worker_mib_s"] - 11.84) < 0.01
    assert abs(r_nvme["total_mib_s"] - 355.11) < 0.01
    assert abs(r_nvme["worker_mib_s"] - 118.37) < 0.01
    assert r_nvme["meets_6h_target"] is True
    assert r_def["meets_6h_target"] is False

    m4 = data["model4_mvcc_progression"]["rows"]
    assert abs(m4[0]["bloat_gib"] - 0.72) < 0.01
    assert abs(m4[1]["bloat_gib"] - 2.15) < 0.01
    assert abs(m4[4]["bloat_gib"] - 51.50) < 0.01
    assert abs(m4[4]["size_ratio"] - 2.03) < 0.01

    print("calc/03.py selftest: ALL PASS")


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
