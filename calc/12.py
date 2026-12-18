#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-12: Distributed SQL (Multi-Raft Splits, 2PC Latency & Hotspot Scattering).

Covers three quantitative models cited in book/12-newsql-distributed-sql.md:
  1. Range-shard hotspot scattering via AUTO_RANDOM / prefix hashing at 64,000 QPS
     (M=1 tail shard 64,000 QPS vs SHARD_BITS=4 -> 4,148.9 QPS, 15.4x reduction,
     SHARD_BITS=6 -> 1,091.2 QPS, and single-key Zipf s=1.2 -> 12,940.6 QPS).
  2. Distributed 2PC critical-path latency breakdown (classic Percolator 8 ms vs
     Parallel/Async Commit 4 ms vs Spanner 2*eps Commit-Wait 11 ms) & 30 ms WAN reads.
  3. Multi-Raft 3-replica vs 5-replica quorum availability (99.9% node) and
     node-drain snapshot rebalance bandwidth throttling against NVMe budget.

Standard library only. Run directly:
  python3 calc/12.py
  python3 calc/12.py --selftest
  python3 calc/12.py --json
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
# Model 1: Prefix-Hash Hotspot Scattering (64,000 QPS)
# ---------------------------------------------------------------------------


def shard_peak(shards: int, total_qps: float, zipf_s: float, num_keys: int) -> Dict[str, object]:
    mean_qps = total_qps / shards
    if shards == 1:
        hot_qps = total_qps
    elif zipf_s == 0.0:
        hot_qps = mean_qps + math.sqrt(2.0 * mean_qps * math.log(shards))
    else:
        top_qps = total_qps / harmonic_generalized(num_keys, zipf_s)
        hot_qps = top_qps + (total_qps - top_qps) / shards
    return {
        "shards": shards,
        "zipf_s": zipf_s,
        "mean_qps": mean_qps,
        "hottest_qps": hot_qps,
        "skew_ratio": hot_qps / mean_qps,
        "below_15k_ceiling": hot_qps <= 15000.0,
    }


def model1_hotspot_scattering() -> Dict[str, object]:
    total_qps = 64000.0
    num_keys = 1_000_000
    cases = [
        ("AUTO_INCREMENT (1 tail shard)", 1, 0.0),
        ("AUTO_RANDOM(4) / 16 pre-split", 16, 0.0),
        ("AUTO_RANDOM(6) / 64 pre-split", 64, 0.0),
        ("64 shards + single-key Zipf s=1.2", 64, 1.2),
    ]
    rows = []
    for label, m, s in cases:
        r = shard_peak(m, total_qps, s, num_keys)
        r["label"] = label
        rows.append(r)
    peak_reduction_4bit = rows[0]["hottest_qps"] / rows[1]["hottest_qps"]
    return {
        "total_qps": total_qps,
        "single_shard_safe_qps": 15000.0,
        "peak_reduction_4bit_x": peak_reduction_4bit,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 2: 2PC Critical-Path Latency & Cross-Region Read Routing
# ---------------------------------------------------------------------------


def model2_commit_and_reads() -> Dict[str, object]:
    tso_ms = 1.0
    az_rtt_ms = 2.0
    local_fsync_ms = 1.0
    one_consensus_ms = az_rtt_ms + local_fsync_ms  # 3.0 ms
    spanner_2eps_ms = 7.0  # eps ~ 3.5 ms in §1.2 / §3.2

    classic_2pc_ms = tso_ms + one_consensus_ms + tso_ms + one_consensus_ms  # 8.0 ms
    parallel_async_ms = tso_ms + one_consensus_ms  # 4.0 ms
    spanner_cw_ms = (tso_ms + one_consensus_ms) + spanner_2eps_ms  # 11.0 ms

    wan_rtt_ms = 30.0
    return {
        "one_consensus_ms": one_consensus_ms,
        "classic_percolator_2pc_ms": classic_2pc_ms,
        "parallel_async_1pc_ms": parallel_async_ms,
        "parallel_speedup_x": classic_2pc_ms / parallel_async_ms,
        "spanner_commit_wait_total_ms": spanner_cw_ms,
        "wan_reads_ms": {
            "leader_read": wan_rtt_ms,
            "follower_read_handshake": wan_rtt_ms,
            "stale_read_minus_5s": 0.0,
        },
    }


# ---------------------------------------------------------------------------
# Model 3: Multi-Raft Quorum Availability & Snapshot Rebalance Throttling
# ---------------------------------------------------------------------------


def quorum_avail(n: int, w: int, p: float = 0.999) -> float:
    q = 1.0 - p
    unavail = sum(math.comb(n, k) * (p**k) * (q ** (n - k)) for k in range(w))
    return (1.0 - unavail) * 100.0


def model3_quorum_and_rebalance() -> Dict[str, object]:
    avail_3 = quorum_avail(3, 2, 0.999)
    avail_5 = quorum_avail(5, 3, 0.999)

    # PD store limit: 5 peers/min on 256 MiB Region (or 96 MiB legacy) vs 15% of 1.5 GB/s NVMe
    nvme_bw_mb_s = 1500.0
    safe_snap_cap_mb_s = 0.15 * nvme_bw_mb_s  # 225.0 MB/s
    limit_5_256mib_s = (5 * 256.0) / 60.0  # 21.33 MiB/s
    limit_5_96mib_s = (5 * 96.0) / 60.0  # 8.00 MiB/s

    return {
        "quorum_3_avail_pct": avail_3,
        "quorum_5_avail_pct": avail_5,
        "nvme_bw_mb_s": nvme_bw_mb_s,
        "safe_snap_cap_15pct_mb_s": safe_snap_cap_mb_s,
        "pd_limit_5_region256_mib_s": limit_5_256mib_s,
        "pd_limit_5_region96_mib_s": limit_5_96mib_s,
        "crdb_hlc_exit_ms": 0.80 * 500.0,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-12",
        "model1_hotspot_scattering": model1_hotspot_scattering(),
        "model2_commit_and_reads": model2_commit_and_reads(),
        "model3_quorum_and_rebalance": model3_quorum_and_rebalance(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_hotspot_scattering"]
    print("=== MODEL 1: Prefix-Hash Hotspot Scattering (64,000 QPS, safe line=15,000 QPS/shard) ===")
    for r in m1["rows"]:
        st = "SAFE" if r["below_15k_ceiling"] else "OVERLOAD"
        print(
            f"  {r['label']:34s} | mean={r['mean_qps']:7.1f} | hottest={r['hottest_qps']:7.1f} QPS "
            f"({r['skew_ratio']:5.2f}x) [{st}]"
        )
    print(f"  AUTO_RANDOM(4) peak reduction = {m1['peak_reduction_4bit_x']:.2f}x")

    m2 = data["model2_commit_and_reads"]
    print("\n=== MODEL 2: Distributed 2PC Latency & Cross-Region Read Routing ===")
    print(
        f"  Classic 2PC={m2['classic_percolator_2pc_ms']:.0f} ms | Parallel/Async={m2['parallel_async_1pc_ms']:.0f} ms "
        f"({m2['parallel_speedup_x']:.1f}x faster) | Spanner Commit-Wait={m2['spanner_commit_wait_total_ms']:.0f} ms"
    )
    print(
        f"  WAN 30 ms reads: Leader={m2['wan_reads_ms']['leader_read']:.0f} ms | "
        f"Stale(-5s)={m2['wan_reads_ms']['stale_read_minus_5s']:.0f} ms"
    )

    m3 = data["model3_quorum_and_rebalance"]
    print("\n=== MODEL 3: Multi-Raft Quorum & Snapshot Rebalance Throttling ===")
    print(
        f"  3-replica avail={m3['quorum_3_avail_pct']:.6f}% | 5-replica avail={m3['quorum_5_avail_pct']:.6f}%"
    )
    print(
        f"  PD limit 5/min: {m3['pd_limit_5_region256_mib_s']:.2f} MiB/s (256 MiB Region) vs "
        f"15% NVMe cap {m3['safe_snap_cap_15pct_mb_s']:.0f} MB/s | CRDB HLC exit={m3['crdb_hlc_exit_ms']:.0f} ms"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_hotspot_scattering"]
    r1, r16, r64, rzipf = m1["rows"]
    assert abs(r1["hottest_qps"] - 64000.0) < 1e-6
    assert abs(r16["hottest_qps"] - 4148.9) < 0.1
    assert abs(r16["skew_ratio"] - 1.04) < 0.01
    assert abs(m1["peak_reduction_4bit_x"] - 15.43) < 0.05
    assert abs(r64["hottest_qps"] - 1091.2) < 0.1
    assert abs(rzipf["hottest_qps"] - 12940.6) < 0.1

    m2 = data["model2_commit_and_reads"]
    assert abs(m2["classic_percolator_2pc_ms"] - 8.0) < 1e-9
    assert abs(m2["parallel_async_1pc_ms"] - 4.0) < 1e-9
    assert abs(m2["spanner_commit_wait_total_ms"] - 11.0) < 1e-9
    assert m2["wan_reads_ms"]["stale_read_minus_5s"] == 0.0

    m3 = data["model3_quorum_and_rebalance"]
    assert abs(m3["quorum_3_avail_pct"] - 99.999700) < 1e-5
    assert abs(m3["quorum_5_avail_pct"] - 99.999999) < 1e-5
    assert m3["pd_limit_5_region256_mib_s"] < m3["safe_snap_cap_15pct_mb_s"]

    print("calc/12.py selftest: ALL PASS")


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
