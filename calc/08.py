#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-08: Control Plane HA — etcd Quota, Watch LIST Storm & ZooKeeper Herd.

Covers three quantitative models cited in book/08-etcd-zk-controlplane.md:
  1. etcd bbolt MVCC NOSPACE quota exhaustion time across five workload & quota
     profiles (500..5,000 QPS, 1,024..2,048 B, 2..8 GiB quota, 1.25x..1.50x overhead).
  2. Concurrent direct LIST memory amplification (200 MiB raw Pod state x 2.5x serde
     = 0.49 GiB/stream across 1..500 concurrency) vs Watch Cache reuse.
  3. ZooKeeper O(N^2) one-shot Watcher thundering herd (N=1,000 -> 1,999,000 entries,
     122.0 MiB burst; 32-bucket sharding -> 1/1024), 32-bit zxid rollover (49.7 d),
     and jute.maxbuffer 1 MiB overflow.

Standard library only. Run directly:
  python3 calc/08.py
  python3 calc/08.py --selftest
  python3 calc/08.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: etcd BoltDB NOSPACE Quota Exhaustion
# ---------------------------------------------------------------------------


def model1_etcd_quota() -> Dict[str, object]:
    cases = [
        ("Normal 500 QPS x 1 KiB (8 GiB)", 500.0, 1024.0, 8.0, 1.25),
        ("Double payload 500 QPS x 2 KiB (8 GiB)", 500.0, 2048.0, 8.0, 1.25),
        ("High status write 2000 QPS x 1 KiB (8 GiB)", 2000.0, 1024.0, 8.0, 1.25),
        ("Write storm 5000 QPS x 1 KiB (8 GiB, 1.5x)", 5000.0, 1024.0, 8.0, 1.50),
        ("Default 2 GiB quota @ 2000 QPS", 2000.0, 1024.0, 2.0, 1.25),
    ]
    rows = []
    for label, qps, entry_b, quota_gib, ovh in cases:
        eff_b = entry_b * ovh
        bytes_s = qps * eff_b
        growth_mib_min = (bytes_s * 60.0) / (1024.0**2)
        quota_b = quota_gib * (1024.0**3)
        max_revs = math.floor(quota_b / eff_b)
        tte_h = (quota_b / bytes_s) / 3600.0
        rows.append(
            {
                "label": label,
                "write_qps": qps,
                "entry_bytes": entry_b,
                "quota_gib": quota_gib,
                "page_overhead": ovh,
                "growth_mib_min": growth_mib_min,
                "max_revisions": max_revs,
                "tte_hours": tte_h,
                "tte_minutes": tte_h * 60.0,
            }
        )
    return {"rows": rows}


# ---------------------------------------------------------------------------
# Model 2: Concurrent Full LIST Memory Amplification
# ---------------------------------------------------------------------------


def model2_list_memory_storm() -> Dict[str, object]:
    pods = 100_000
    pod_kib = 2.0
    raw_exact_mib = (pods * pod_kib) / 1024.0  # 195.3125 MiB
    raw_model_mib = 200.0  # rounded modeling baseline in §2.2
    serde_mult = 2.5
    per_stream_gib = (raw_model_mib * serde_mult) / 1024.0  # 0.48828125 GiB

    # Illustrative Watch Cache reuse values from §2.2
    cache_reuse_gib = {1: 0.35, 10: 0.80, 50: 2.20, 100: 3.90, 250: 8.50, 500: 16.00}
    rows = []
    for c in [1, 10, 50, 100, 250, 500]:
        direct_gib = c * per_stream_gib
        cached = cache_reuse_gib[c]
        rows.append(
            {
                "concurrency": c,
                "direct_etcd_gib": direct_gib,
                "watch_cache_gib": cached,
                "reduction_pct": (1.0 - cached / direct_gib) * 100.0,
            }
        )
    return {
        "pods": pods,
        "raw_exact_mib": raw_exact_mib,
        "raw_model_mib": raw_model_mib,
        "serde_mult": serde_mult,
        "per_stream_gib": per_stream_gib,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 3: ZooKeeper O(N^2) Herd, zxid 32-bit Rollover & jute.maxbuffer
# ---------------------------------------------------------------------------


def model3_zookeeper_limits() -> Dict[str, object]:
    n = 1000
    name_bytes = 64
    # Two waves: disconnect deletes 1 -> N*(N-1) items; reconnect adds 1 -> N*N items
    herd_entries = n * (2 * n - 1)
    herd_mib = (herd_entries * name_bytes) / (1024.0**2)
    herd_gbit = (herd_entries * name_bytes * 8.0) / 1e9
    buckets = 32
    sharded_fanout_divisor = buckets * buckets  # 1024

    # 32-bit low zxid counter rollover
    zxid_low_max = 0xFFFFFFFF  # 4,294,967,295
    tps = 1000.0
    rollover_days = (zxid_low_max / tps) / 86400.0

    # jute.maxbuffer default 0xfffff (~1 MiB) vs 20,000 x 64 B children
    jute_maxbuffer = 0xFFFFF
    packet_20k_bytes = 20_000 * name_bytes

    return {
        "thundering_herd": {
            "subscribers": n,
            "name_bytes": name_bytes,
            "total_entries": herd_entries,
            "burst_mib": herd_mib,
            "burst_gbit": herd_gbit,
            "buckets": buckets,
            "sharded_fanout_divisor": sharded_fanout_divisor,
        },
        "zxid_rollover": {
            "low_32bit_max": zxid_low_max,
            "tps": tps,
            "rollover_days": rollover_days,
        },
        "jute_maxbuffer": {
            "default_bytes": jute_maxbuffer,
            "children_20k_bytes": packet_20k_bytes,
            "overflows_default": packet_20k_bytes > jute_maxbuffer,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-08",
        "model1_etcd_quota": model1_etcd_quota(),
        "model2_list_memory_storm": model2_list_memory_storm(),
        "model3_zookeeper_limits": model3_zookeeper_limits(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: etcd BoltDB NOSPACE Quota Exhaustion ===")
    for r in data["model1_etcd_quota"]["rows"]:
        print(
            f"  {r['label']:44s} | {r['growth_mib_min']:5.1f} MiB/min | "
            f"max_revs={r['max_revisions']:9,d} | NOSPACE in {r['tte_hours']:4.2f} h ({r['tte_minutes']:5.1f} min)"
        )

    print("\n=== MODEL 2: Concurrent Full LIST Memory Amplification (200 MiB x 2.5x = 0.49 GiB/stream) ===")
    for r in data["model2_list_memory_storm"]["rows"]:
        print(
            f"  C={r['concurrency']:3d} | direct etcd={r['direct_etcd_gib']:6.2f} GiB | "
            f"Watch Cache={r['watch_cache_gib']:5.2f} GiB | saved={r['reduction_pct']:4.1f}%"
        )

    m3 = data["model3_zookeeper_limits"]
    th = m3["thundering_herd"]
    zx = m3["zxid_rollover"]
    jt = m3["jute_maxbuffer"]
    print("\n=== MODEL 3: ZooKeeper O(N^2) Herd, zxid Rollover & jute.maxbuffer ===")
    print(
        f"  N={th['subscribers']} herd: {th['total_entries']:,} items = {th['burst_mib']:.1f} MiB "
        f"({th['burst_gbit']:.2f} Gbit) | {th['buckets']} buckets -> 1/{th['sharded_fanout_divisor']}"
    )
    print(
        f"  zxid 0xFFFFFFFF ({zx['low_32bit_max']:,}) @ {zx['tps']:.0f} TPS = {zx['rollover_days']:.1f} days | "
        f"20k children = {jt['children_20k_bytes']:,} B > {jt['default_bytes']:,} B (overflow={jt['overflows_default']})"
    )


def selftest() -> None:
    data = compute_all()

    q_rows = data["model1_etcd_quota"]["rows"]
    assert abs(q_rows[0]["growth_mib_min"] - 36.6) < 0.1
    assert abs(q_rows[0]["tte_hours"] - 3.73) < 0.01
    assert abs(q_rows[1]["tte_hours"] - 1.86) < 0.01
    assert abs(q_rows[2]["growth_mib_min"] - 146.5) < 0.1
    assert q_rows[2]["max_revisions"] == 6_710_886
    assert abs(q_rows[2]["tte_hours"] - 0.93) < 0.01
    assert abs(q_rows[3]["growth_mib_min"] - 439.5) < 0.1
    assert abs(q_rows[3]["tte_hours"] - 0.31) < 0.01
    assert abs(q_rows[4]["tte_hours"] - 0.23) < 0.01
    assert abs(q_rows[4]["tte_minutes"] - 14.0) < 0.1

    l_by_c = {r["concurrency"]: r for r in data["model2_list_memory_storm"]["rows"]}
    assert abs(l_by_c[1]["direct_etcd_gib"] - 0.49) < 0.01
    assert abs(l_by_c[10]["direct_etcd_gib"] - 4.88) < 0.01
    assert abs(l_by_c[50]["direct_etcd_gib"] - 24.41) < 0.01
    assert abs(l_by_c[100]["direct_etcd_gib"] - 48.83) < 0.01
    assert abs(l_by_c[250]["direct_etcd_gib"] - 122.07) < 0.01
    assert abs(l_by_c[500]["direct_etcd_gib"] - 244.14) < 0.01
    assert abs(l_by_c[100]["reduction_pct"] - 92.0) < 0.1

    m3 = data["model3_zookeeper_limits"]
    assert m3["thundering_herd"]["total_entries"] == 1_999_000
    assert abs(m3["thundering_herd"]["burst_mib"] - 122.0) < 0.1
    assert m3["thundering_herd"]["sharded_fanout_divisor"] == 1024
    assert abs(m3["zxid_rollover"]["rollover_days"] - 49.7) < 0.1
    assert m3["jute_maxbuffer"]["overflows_default"] is True

    print("calc/08.py selftest: ALL PASS")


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
