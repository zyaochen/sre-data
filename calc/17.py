#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-17: Columnar OLAP & Search (ClickHouse MergeTree & Elasticsearch Shards/Heap).

Covers three quantitative models cited in book/17-olap-search-engines.md:
  1. ClickHouse MergeTree sparse primary.idx memory (10^11 rows / 8192 = 93.13 MiB
     vs 2.08 TiB dense B+Tree, >22,000x savings) and micro-batch Part accumulation
     rate (200 ins/s vs 140 drain/s -> +60 Parts/s hitting 1000/3000 limits).
  2. Elasticsearch shard oversharding metadata cost for 1,800 GiB across 20,000 /
     3,600 / 300 / 60 shards (78.12 GiB -> 0.23 GiB at 4 MiB/shard, rec 60 shards).
  3. JVM 31 GiB Compressed OOPs inversion curve (18% pointer overhead above 31 GiB:
     31 GiB -> 31.0 GiB vs 32 GiB -> 26.2 GiB, break-even at 38 GiB).

Standard library only. Run directly:
  python3 calc/17.py
  python3 calc/17.py --selftest
  python3 calc/17.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: ClickHouse Sparse Index & MergeTree Part Drain
# ---------------------------------------------------------------------------


def model1_clickhouse_mergetree() -> Dict[str, object]:
    rows = 100_000_000_000  # 10^11 rows
    granularity = 8192
    granules = math.ceil(rows / granularity)
    sparse_idx_mib = (granules * 8.0) / (1024.0**2)
    dense_btree_tib = (rows * 16.0 / 0.7) / (1024.0**4)
    savings_x = (dense_btree_tib * (1024.0**2)) / sparse_idx_mib

    # Part accumulation: 200 inserts/s vs C_merge=8, k=8, T_merge=0.4 s
    lambda_ins = 200.0
    c_merge, k_merge, t_merge = 8, 8, 0.4
    r_drain = c_merge * (k_merge - 1) / t_merge  # 140 Parts/s
    net_backlog_s = lambda_ins - r_drain  # +60 Parts/s
    return {
        "rows": rows,
        "granularity": granularity,
        "granules": granules,
        "sparse_idx_mib": sparse_idx_mib,
        "dense_btree_tib": dense_btree_tib,
        "memory_savings_x": savings_x,
        "part_drain": {
            "lambda_ins_s": lambda_ins,
            "r_drain_s": r_drain,
            "net_backlog_parts_s": net_backlog_s,
            "time_to_1000_delay_s": 1000.0 / net_backlog_s,
            "time_to_3000_throw_s": 3000.0 / net_backlog_s,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Elasticsearch Oversharding Heap Cost (es_shards)
# ---------------------------------------------------------------------------


def es_shards_calc(
    total_gib: float, shards: int, heap_gib: float, target_gib: float = 30.0, meta_mib: float = 4.0
) -> Dict[str, object]:
    return {
        "shards": shards,
        "heap_gib": heap_gib,
        "avg_shard_gib": total_gib / shards,
        "shards_per_gib_heap": shards / heap_gib,
        "metadata_gib": (shards * meta_mib) / 1024.0,
        "recommended_shards": math.ceil(total_gib / target_gib),
    }


def model2_es_oversharding() -> Dict[str, object]:
    total_gib = 1800.0
    cases = [(20000, 124.0), (3600, 64.0), (300, 64.0), (60, 64.0)]
    return {
        "total_gib": total_gib,
        "target_shard_gib": 30.0,
        "meta_mib_per_shard": 4.0,
        "rows": [es_shards_calc(total_gib, s, h) for s, h in cases],
    }


# ---------------------------------------------------------------------------
# Model 3: JVM 31 GiB Compressed OOPs Inversion Curve
# ---------------------------------------------------------------------------


def model3_compressed_oops() -> Dict[str, object]:
    overhead = 0.18
    rows = []
    for xmx in [16, 24, 30, 31, 32, 36, 38, 48]:
        compressed = xmx <= 31
        eff = float(xmx) if compressed else xmx * (1.0 - overhead)
        rows.append(
            {
                "xmx_gib": xmx,
                "compressed_oops": compressed,
                "effective_gib": eff,
            }
        )
    by_x = {r["xmx_gib"]: r["effective_gib"] for r in rows}
    return {
        "pointer_overhead_pct": overhead * 100.0,
        "loss_31_to_32_gib": by_x[31] - by_x[32],
        "loss_30_to_32_gib": by_x[30] - by_x[32],
        "breakeven_xmx_gib": 38,
        "rows": rows,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-17",
        "model1_clickhouse_mergetree": model1_clickhouse_mergetree(),
        "model2_es_oversharding": model2_es_oversharding(),
        "model3_compressed_oops": model3_compressed_oops(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_clickhouse_mergetree"]
    pd = m1["part_drain"]
    print("=== MODEL 1: ClickHouse Sparse primary.idx & MergeTree Part Drain ===")
    print(
        f"  10^11 rows / 8192 = {m1['granules']:,} granules -> primary.idx={m1['sparse_idx_mib']:.2f} MiB "
        f"vs dense B+Tree={m1['dense_btree_tib']:.2f} TiB ({m1['memory_savings_x']:,.0f}x smaller)"
    )
    print(
        f"  Insert {pd['lambda_ins_s']:.0f}/s vs drain {pd['r_drain_s']:.0f}/s -> +{pd['net_backlog_parts_s']:.0f} Parts/s "
        f"(1000 delay in {pd['time_to_1000_delay_s']:.1f} s, 3000 Code 252 in {pd['time_to_3000_throw_s']:.1f} s)"
    )

    print("\n=== MODEL 2: Elasticsearch Shard Metadata Overhead (1,800 GiB, 4 MiB/shard, rec=60) ===")
    for r in data["model2_es_oversharding"]["rows"]:
        print(
            f"  shards={r['shards']:5d} | heap={r['heap_gib']:5.0f} GiB | avg={r['avg_shard_gib']:5.2f} GiB/sh | "
            f"{r['shards_per_gib_heap']:5.1f} sh/GiB | meta={r['metadata_gib']:5.2f} GiB"
        )

    m3 = data["model3_compressed_oops"]
    print("\n=== MODEL 3: JVM 31 GiB Compressed OOPs Inversion (18% overhead above 31 GiB) ===")
    for r in m3["rows"]:
        mode = "COOP=ON " if r["compressed_oops"] else "COOP=OFF"
        print(f"  Xmx={r['xmx_gib']:2d} GiB | {mode} | effective={r['effective_gib']:5.2f} GiB")
    print(
        f"  31 -> 32 GiB loss={m3['loss_31_to_32_gib']:.2f} GiB | break-even Xmx={m3['breakeven_xmx_gib']} GiB"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_clickhouse_mergetree"]
    assert m1["granules"] == 12_207_032
    assert abs(m1["sparse_idx_mib"] - 93.13) < 0.01
    assert abs(m1["dense_btree_tib"] - 2.08) < 0.01
    assert m1["memory_savings_x"] > 22000.0
    assert abs(m1["part_drain"]["r_drain_s"] - 140.0) < 1e-9
    assert abs(m1["part_drain"]["net_backlog_parts_s"] - 60.0) < 1e-9

    by_s = {r["shards"]: r for r in data["model2_es_oversharding"]["rows"]}
    assert abs(by_s[20000]["metadata_gib"] - 78.125) < 0.01
    assert abs(by_s[20000]["shards_per_gib_heap"] - 161.3) < 0.1
    assert abs(by_s[3600]["metadata_gib"] - 14.0625) < 0.01
    assert abs(by_s[300]["metadata_gib"] - 1.171875) < 0.01
    assert abs(by_s[60]["metadata_gib"] - 0.234375) < 0.01
    assert by_s[60]["recommended_shards"] == 60

    m3 = data["model3_compressed_oops"]
    by_x = {r["xmx_gib"]: r["effective_gib"] for r in m3["rows"]}
    assert abs(by_x[32] - 26.24) < 0.01
    assert abs(by_x[38] - 31.16) < 0.01
    assert by_x[38] > by_x[31] > by_x[36] > by_x[32]

    print("calc/17.py selftest: ALL PASS")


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
