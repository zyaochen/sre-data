#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-14: Memory Cache HA (Big/Hot Keys, Bloom, Stampede & Fork CoW).

Covers three quantitative models cited in book/14-redis-cache-anomalies.md:
  1. Big Key 10 Gbps NIC saturation (5 MiB String @ 250 QPS = 10.49 Gbps) and
     100-shard Zipf s=1.2 hot-key skew (1M QPS -> 204,438.5 QPS/shard = 20.44x).
  2. Optimal Bloom Filter (100M keys @ 1% -> 114.3 MiB, 0.1% -> 171.4 MiB, 64 buckets)
     and cache-miss origin amplification (99.5% -> 95.0%: 10.00x unjittered vs 2.80x
     at jitter=5 across 99.5%..80.0%).
  3. BGSAVE fork() CoW peak RSS for 32 GiB over 60 s across 200..100,000 ops/s:
     4 KiB pages (32.05..48.35 GiB; 30.1% / 41.62 GiB @ 50k) vs pre-5.8 2 MiB THP
     (48.62..64.00 GiB; 100.0% / 64.00 GiB @ 5k).

Standard library only. Run directly:
  python3 calc/14.py
  python3 calc/14.py --selftest
  python3 calc/14.py --json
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
    return (
        head
        + (kf ** (1.0 - s) - mf ** (1.0 - s)) / (1.0 - s)
        + 0.5 * (kf ** (-s) - mf ** (-s))
        - (s / 12.0) * (kf ** (-s - 1.0) - mf ** (-s - 1.0))
    )


# ---------------------------------------------------------------------------
# Model 1: Big Key NIC Saturation & 100-Shard Zipf Hot-Key Skew
# ---------------------------------------------------------------------------


def model1_bigkey_and_hotkey() -> Dict[str, object]:
    bigkey_mib = 5.0
    bigkey_qps = 250.0
    nic_gbps = (bigkey_qps * bigkey_mib * 1024.0 * 1024.0 * 8.0) / 1e9

    shards = 100
    total_qps = 1_000_000.0
    zipf_s = 1.2
    num_keys = 100_000
    mean_qps = total_qps / shards
    top_qps = total_qps / harmonic_generalized(num_keys, zipf_s)
    hot_qps = top_qps + (total_qps - top_qps) / shards

    return {
        "bigkey_5mib_250qps_gbps": nic_gbps,
        "saturates_10gbps_nic": nic_gbps > 10.0,
        "hotkey_100_shards": {
            "shards": shards,
            "total_qps": total_qps,
            "zipf_s": zipf_s,
            "mean_qps": mean_qps,
            "hottest_qps": hot_qps,
            "skew_ratio": hot_qps / mean_qps,
            "salted_16_per_shard_qps": 500_000.0 / 16.0,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Optimal Bloom Filter & Cache-Miss Origin Load Multiplier
# ---------------------------------------------------------------------------


def bloom_stats(n_keys: int, fp: float) -> Dict[str, object]:
    ln2 = math.log(2.0)
    bpk = -math.log(fp) / (ln2 * ln2)
    k = round(bpk * ln2)
    mem_mib = (n_keys * bpk) / (8.0 * 1024.0 * 1024.0)
    actual_fp_pct = ((1.0 - math.exp(-k / bpk)) ** k) * 100.0
    return {
        "num_keys": n_keys,
        "target_fp": fp,
        "bits_per_key": bpk,
        "hash_k": k,
        "mem_mib": mem_mib,
        "actual_fp_pct": actual_fp_pct,
    }


def model2_bloom_and_cache_miss() -> Dict[str, object]:
    b_1pct = bloom_stats(100_000_000, 0.01)
    b_01pct = bloom_stats(100_000_000, 0.001)
    b_bucket_160w = bloom_stats(1_600_000, 0.01)

    total_qps = 100_000.0
    h0 = 0.995
    base_db = total_qps * (1.0 - h0)
    miss_rows = []
    for h1_pct in [99.5, 99.0, 98.0, 95.0, 90.0, 80.0]:
        h1 = h1_pct / 100.0
        drop = max(0.0, h0 - h1)
        q_j1 = base_db + total_qps * drop
        q_j5 = base_db + total_qps * drop / 5.0
        miss_rows.append(
            {
                "hit_pct": h1_pct,
                "origin_qps_j1": q_j1,
                "mult_j1": q_j1 / base_db,
                "origin_qps_j5": q_j5,
                "mult_j5": q_j5 / base_db,
            }
        )
    return {
        "bloom_100m_1pct": b_1pct,
        "bloom_100m_01pct": b_01pct,
        "bloom_64_bucket_theory_mib": b_1pct["mem_mib"] / 64.0,
        "bloom_bucket_1_6m_mib": b_bucket_160w["mem_mib"],
        "cache_miss_sweep": {
            "total_qps": total_qps,
            "baseline_hit_pct": 99.5,
            "baseline_origin_qps": base_db,
            "rows": miss_rows,
        },
    }


# ---------------------------------------------------------------------------
# Model 3: BGSAVE fork() CoW Peak RSS (4 KiB vs 2048 KiB THP)
# ---------------------------------------------------------------------------


def cow_peak(dataset_gib: float, write_ops_s: float, save_s: float, page_kib: float) -> Dict[str, object]:
    pages = (dataset_gib * (1024.0**3)) / (page_kib * 1024.0)
    dirty_frac = 1.0 - math.exp(-(write_ops_s * save_s) / pages)
    cow_gib = dataset_gib * dirty_frac
    return {
        "write_ops_s": write_ops_s,
        "page_kib": page_kib,
        "total_pages": int(round(pages)),
        "dirty_pct": dirty_frac * 100.0,
        "cow_gib": cow_gib,
        "peak_rss_gib": dataset_gib + cow_gib,
    }


def model3_fork_cow() -> Dict[str, object]:
    dataset_gib, save_s = 32.0, 60.0
    ops_grid = [200.0, 1000.0, 5000.0, 20000.0, 50000.0, 100000.0]
    rows_4k = [cow_peak(dataset_gib, w, save_s, 4.0) for w in ops_grid]
    rows_thp = [cow_peak(dataset_gib, w, save_s, 2048.0) for w in ops_grid]
    return {
        "dataset_gib": dataset_gib,
        "save_s": save_s,
        "pages_4k": rows_4k[0]["total_pages"],
        "pages_2m_thp": rows_thp[0]["total_pages"],
        "rows_4k": rows_4k,
        "rows_2m_thp": rows_thp,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-14",
        "model1_bigkey_and_hotkey": model1_bigkey_and_hotkey(),
        "model2_bloom_and_cache_miss": model2_bloom_and_cache_miss(),
        "model3_fork_cow": model3_fork_cow(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_bigkey_and_hotkey"]
    hk = m1["hotkey_100_shards"]
    print("=== MODEL 1: Big Key NIC Saturation & 100-Shard Zipf Hot-Key Skew ===")
    print(
        f"  5 MiB String @ 250 QPS = {m1['bigkey_5mib_250qps_gbps']:.2f} Gbps (>10 Gbps={m1['saturates_10gbps_nic']})"
    )
    print(
        f"  100 shards @ 1M QPS (s=1.2): mean={hk['mean_qps']:,.1f} | "
        f"hottest={hk['hottest_qps']:,.1f} QPS ({hk['skew_ratio']:.2f}x skew)"
    )

    m2 = data["model2_bloom_and_cache_miss"]
    b1, b01 = m2["bloom_100m_1pct"], m2["bloom_100m_01pct"]
    print("\n=== MODEL 2: Optimal Bloom Filter & Cache-Miss Origin Load Multiplier ===")
    print(
        f"  Bloom 100M @1%: {b1['bits_per_key']:.2f} b/k, k={b1['hash_k']}, {b1['mem_mib']:.1f} MiB (actual {b1['actual_fp_pct']:.3f}%) | "
        f"@0.1%: {b01['mem_mib']:.1f} MiB (k={b01['hash_k']}) | 64-bucket={m2['bloom_64_bucket_theory_mib']:.2f} MiB"
    )
    for r in m2["cache_miss_sweep"]["rows"]:
        print(
            f"  hit={r['hit_pct']:4.1f}% | J=1: {r['origin_qps_j1']:6.0f} QPS ({r['mult_j1']:5.2f}x) | "
            f"J=5: {r['origin_qps_j5']:5.0f} QPS ({r['mult_j5']:4.2f}x)"
        )

    m3 = data["model3_fork_cow"]
    print(
        f"\n=== MODEL 3: BGSAVE fork() CoW Peak RSS (32 GiB, 60 s: 4 KiB={m3['pages_4k']:,} vs THP={m3['pages_2m_thp']:,}) ==="
    )
    for r4, rt in zip(m3["rows_4k"], m3["rows_2m_thp"]):
        print(
            f"  write={r4['write_ops_s']:7.0f} ops/s | 4 KiB: {r4['dirty_pct']:5.1f}% -> {r4['peak_rss_gib']:5.2f} GiB | "
            f"2 MiB THP: {rt['dirty_pct']:5.1f}% -> {rt['peak_rss_gib']:5.2f} GiB"
        )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_bigkey_and_hotkey"]
    assert abs(m1["bigkey_5mib_250qps_gbps"] - 10.49) < 0.01
    assert abs(m1["hotkey_100_shards"]["hottest_qps"] - 204438.5) < 0.1
    assert abs(m1["hotkey_100_shards"]["skew_ratio"] - 20.44) < 0.01

    m2 = data["model2_bloom_and_cache_miss"]
    assert abs(m2["bloom_100m_1pct"]["mem_mib"] - 114.3) < 0.1
    assert abs(m2["bloom_100m_1pct"]["actual_fp_pct"] - 1.004) < 0.005
    assert abs(m2["bloom_100m_01pct"]["mem_mib"] - 171.4) < 0.1
    assert abs(m2["bloom_64_bucket_theory_mib"] - 1.79) < 0.01
    assert abs(m2["bloom_bucket_1_6m_mib"] - 1.83) < 0.01
    by_h = {r["hit_pct"]: r for r in m2["cache_miss_sweep"]["rows"]}
    assert abs(by_h[95.0]["origin_qps_j1"] - 5000.0) < 1e-6 and abs(by_h[95.0]["mult_j1"] - 10.0) < 1e-6
    assert abs(by_h[95.0]["origin_qps_j5"] - 1400.0) < 1e-6 and abs(by_h[95.0]["mult_j5"] - 2.8) < 1e-6
    assert abs(by_h[80.0]["origin_qps_j1"] - 20000.0) < 1e-6 and abs(by_h[80.0]["origin_qps_j5"] - 4400.0) < 1e-6

    m3 = data["model3_fork_cow"]
    assert m3["pages_4k"] == 8_388_608 and m3["pages_2m_thp"] == 16_384
    r4_by_w = {r["write_ops_s"]: r for r in m3["rows_4k"]}
    rt_by_w = {r["write_ops_s"]: r for r in m3["rows_2m_thp"]}
    assert abs(r4_by_w[50000.0]["dirty_pct"] - 30.1) < 0.1
    assert abs(r4_by_w[50000.0]["cow_gib"] - 9.62) < 0.01
    assert abs(r4_by_w[50000.0]["peak_rss_gib"] - 41.62) < 0.01
    assert abs(r4_by_w[100000.0]["peak_rss_gib"] - 48.35) < 0.01
    assert abs(rt_by_w[200.0]["peak_rss_gib"] - 48.62) < 0.01
    assert abs(rt_by_w[1000.0]["peak_rss_gib"] - 63.18) < 0.01
    assert abs(rt_by_w[5000.0]["dirty_pct"] - 100.0) < 0.01
    assert abs(rt_by_w[5000.0]["peak_rss_gib"] - 64.00) < 0.01

    print("calc/14.py selftest: ALL PASS")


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
