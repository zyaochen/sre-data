#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-18: Hyperscale Object Storage (EC Rebuild, Prefix Salt & Cache Thrashing).

Covers three quantitative models cited in book/18-object-storage-ec-cache.md:
  1. Erasure Coding overhead, cross-rack rebuild bandwidth, CTMC durability nines,
     and sector URE bitrot (RS(8+4) 4h -> 71.11 Gbps / 18.9 nines vs 24h -> 11.85 Gbps
     / 15.8 nines; 3-rep -> 8.89 Gbps / 11.7 nines; RS(6+3) -> 53.33 Gbps; RS(12+4)
     20 TB 6h -> 240 TB / 88.89 Gbps; 128 TB URE=10.240, 240 TB URE=19.200).
  2. 4,096-GPU checkpoint prefix throttling (3,500 PUT/s single prefix vs 256-bucket
     2-hex salt -> 896,000 PUT/s, 16 PUT/s/bucket; 8 TiB / 512 nodes @ 1.5 GB/s = 11.5 s).
  3. Multi-epoch NVMe cache cyclic LRU thrashing (14.0 TiB dataset in 10.0 TiB cache:
     Epoch 1 = 71.4%, Epoch 2+ = 0.0%; vs 64-node 640 TiB shared ring >= 1.2x).

Standard library only. Run directly:
  python3 calc/18.py
  python3 calc/18.py --selftest
  python3 calc/18.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Erasure Coding Rebuild, CTMC Durability & Bitrot URE
# ---------------------------------------------------------------------------


def ec_rebuild_case(
    label: str, k: int, m: int, drive_tb: float, repair_h: float, afr_pct: float = 1.5
) -> Dict[str, object]:
    n = k + m
    overhead = n / k
    repair_read_tb = k * drive_tb
    bw_gbps = (repair_read_tb * 1000.0 * 8.0) / (repair_h * 3600.0)
    lam = afr_pct / 100.0
    mu = 8760.0 / repair_h
    lam_stripe = (m + 1) * math.comb(n, m + 1) * (lam ** (m + 1)) / (mu**m)
    nines = -math.log10(lam_stripe)
    # Sector URE at BER = 10^-14
    exp_ure = repair_read_tb * 8e12 * (10.0**-14)
    p_ure_pct = (1.0 - math.exp(-exp_ure)) * 100.0
    return {
        "label": label,
        "k": k,
        "m": m,
        "drive_tb": drive_tb,
        "repair_h": repair_h,
        "overhead_x": overhead,
        "repair_read_tb": repair_read_tb,
        "rebuild_bw_gbps": bw_gbps,
        "under_25gbps_cap": bw_gbps < 25.0,
        "durability_nines": nines,
        "expected_ure_1e14": exp_ure,
        "p_ure_pct": p_ure_pct,
    }


def model1_ec_rebuild() -> Dict[str, object]:
    rows = [
        ec_rebuild_case("RS(8+4) 16TB 4h", 8, 4, 16.0, 4.0),
        ec_rebuild_case("RS(8+4) 16TB 24h", 8, 4, 16.0, 24.0),
        ec_rebuild_case("3-rep(1+2) 16TB 4h", 1, 2, 16.0, 4.0),
        ec_rebuild_case("RS(6+3)/LRC-local 16TB 4h", 6, 3, 16.0, 4.0),
        ec_rebuild_case("RS(12+4) 20TB 6h", 12, 4, 20.0, 6.0),
    ]
    return {"rack_bg_cap_gbps": 25.0, "rows": rows}


# ---------------------------------------------------------------------------
# Model 2: 4,096-GPU Checkpoint Prefix Salting & Async Upload
# ---------------------------------------------------------------------------


def model2_prefix_salting() -> Dict[str, object]:
    gpus = 4096
    prefix_put_limit = 3500
    buckets = 256  # 2-hex-char salt 00..ff
    agg_put_limit = buckets * prefix_put_limit
    puts_per_bucket = gpus / buckets

    # 8.0 TiB total across 512 8-GPU nodes = 16 GiB = 17.179869 GB/node
    nodes = gpus // 8
    total_tib = 8.0
    per_node_gb = (total_tib * (1024.0**4) / nodes) / 1e9
    upload_gb_s = 1.5
    async_upload_s = per_node_gb / upload_gb_s

    return {
        "gpus": gpus,
        "single_prefix_put_limit": prefix_put_limit,
        "single_prefix_throttled": gpus > prefix_put_limit,
        "salt_buckets": buckets,
        "aggregate_put_limit": agg_put_limit,
        "puts_per_bucket": puts_per_bucket,
        "nodes": nodes,
        "per_node_ckpt_gb": per_node_gb,
        "async_upload_s_at_1_5gbs": async_upload_s,
    }


# ---------------------------------------------------------------------------
# Model 3: Multi-Epoch NVMe Cache Cyclic LRU Thrashing
# ---------------------------------------------------------------------------


def model3_cache_thrashing() -> Dict[str, object]:
    dataset_tib = 14.0
    local_cache_tib = 10.0
    epoch1_hit_pct = (local_cache_tib / dataset_tib) * 100.0
    epoch2_lru_hit_pct = 0.0  # sequential scan with D > C evicts next-needed block
    static_pin_hit_pct = 70.0  # 70% pinned, 30% direct stream (ceiling 71.4%)

    nodes = 64
    ring_tib = nodes * local_cache_tib
    min_safe_ring_tib = 1.2 * dataset_tib

    return {
        "dataset_tib": dataset_tib,
        "local_cache_tib": local_cache_tib,
        "epoch1_hit_pct": epoch1_hit_pct,
        "epoch2_lru_hit_pct": epoch2_lru_hit_pct,
        "static_pin_hit_pct": static_pin_hit_pct,
        "shared_ring_64nodes_tib": ring_tib,
        "min_safe_1_2x_tib": min_safe_ring_tib,
        "ring_exceeds_safe_floor": ring_tib >= min_safe_ring_tib,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-18",
        "model1_ec_rebuild": model1_ec_rebuild(),
        "model2_prefix_salting": model2_prefix_salting(),
        "model3_cache_thrashing": model3_cache_thrashing(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: Erasure Coding Rebuild, CTMC Durability & Bitrot URE (AFR=1.5%) ===")
    for r in data["model1_ec_rebuild"]["rows"]:
        tag = "OK<25G" if r["under_25gbps_cap"] else "OVER25G"
        print(
            f"  {r['label']:26s} | {r['overhead_x']:.2f}x | read={r['repair_read_tb']:5.1f} TB | "
            f"bw={r['rebuild_bw_gbps']:5.2f} Gbps [{tag:7s}] | {r['durability_nines']:4.1f} nines | "
            f"URE={r['expected_ure_1e14']:6.3f}"
        )

    m2 = data["model2_prefix_salting"]
    print("\n=== MODEL 2: 4,096-GPU Checkpoint Prefix Salting & Async Upload ===")
    print(
        f"  Single prefix: {m2['gpus']} > {m2['single_prefix_put_limit']} PUT/s (503={m2['single_prefix_throttled']}) | "
        f"256-bucket salt: {m2['aggregate_put_limit']:,} PUT/s ({m2['puts_per_bucket']:.0f} PUT/s/bucket)"
    )
    print(
        f"  8.0 TiB / {m2['nodes']} nodes = {m2['per_node_ckpt_gb']:.2f} GB/node -> "
        f"{m2['async_upload_s_at_1_5gbs']:.1f} s @ 1.5 GB/s"
    )

    m3 = data["model3_cache_thrashing"]
    print("\n=== MODEL 3: Multi-Epoch NVMe Cyclic LRU Thrashing (14.0 TiB in 10.0 TiB) ===")
    print(
        f"  Local LRU: Epoch1={m3['epoch1_hit_pct']:.1f}% -> Epoch2+={m3['epoch2_lru_hit_pct']:.1f}% | "
        f"Static pin={m3['static_pin_hit_pct']:.1f}% | 64-node ring={m3['shared_ring_64nodes_tib']:.0f} TiB "
        f"(>= 1.2x={m3['min_safe_1_2x_tib']:.1f} TiB)"
    )


def selftest() -> None:
    data = compute_all()

    by_lbl = {r["label"]: r for r in data["model1_ec_rebuild"]["rows"]}
    r84_4 = by_lbl["RS(8+4) 16TB 4h"]
    assert abs(r84_4["repair_read_tb"] - 128.0) < 1e-6
    assert abs(r84_4["rebuild_bw_gbps"] - 71.11) < 0.01
    assert abs(r84_4["durability_nines"] - 18.9) < 0.1
    assert abs(r84_4["expected_ure_1e14"] - 10.240) < 0.001

    r84_24 = by_lbl["RS(8+4) 16TB 24h"]
    assert abs(r84_24["rebuild_bw_gbps"] - 11.85) < 0.01
    assert abs(r84_24["durability_nines"] - 15.8) < 0.1
    assert r84_24["under_25gbps_cap"] is True

    r3 = by_lbl["3-rep(1+2) 16TB 4h"]
    assert abs(r3["rebuild_bw_gbps"] - 8.89) < 0.01 and abs(r3["durability_nines"] - 11.7) < 0.1
    r63 = by_lbl["RS(6+3)/LRC-local 16TB 4h"]
    assert abs(r63["rebuild_bw_gbps"] - 53.33) < 0.01 and abs(r63["durability_nines"] - 14.6) < 0.1
    r124 = by_lbl["RS(12+4) 20TB 6h"]
    assert abs(r124["rebuild_bw_gbps"] - 88.89) < 0.01 and abs(r124["expected_ure_1e14"] - 19.200) < 0.001

    m2 = data["model2_prefix_salting"]
    assert m2["aggregate_put_limit"] == 896_000
    assert abs(m2["puts_per_bucket"] - 16.0) < 1e-9
    assert abs(m2["per_node_ckpt_gb"] - 17.18) < 0.01
    assert abs(m2["async_upload_s_at_1_5gbs"] - 11.45) < 0.1

    m3 = data["model3_cache_thrashing"]
    assert abs(m3["epoch1_hit_pct"] - 71.43) < 0.05
    assert m3["epoch2_lru_hit_pct"] == 0.0
    assert m3["shared_ring_64nodes_tib"] == 640.0

    print("calc/18.py selftest: ALL PASS")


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
