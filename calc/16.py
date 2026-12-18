#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-16: Distributed Log & Stream (ISR Contract, Page-Cache Window & Rebalance Livelock).

Covers three quantitative models cited in book/16-kafka-pulsar-log-stream.md:
  1. RF=3 durability contract matrix (acks, min.insync.replicas, unclean election)
     and KIP-101 Leader Epoch truncation vs pure-HW truncation (retaining offset 10).
  2. OS page-cache hot-tail window and cold-backlog catch-up time (64 GiB cache,
     200 MiB/s produce -> 328 s window; 120 GiB @ 500 MiB/s = 410 s cold read;
     32 GiB @ 500 MiB/s = 109 s in cache; 120 GiB @ 280 MiB/s = 1536 s throttled).
  3. KIP-62 max.poll.interval livelock budget (500 x 800 ms = 400 s > 300 s vs
     50 x 800 ms = 40 s < 60 s) and 12-partition Zipf s=1.2 hot-key skew
     (60,000 QPS -> 15,802.1 QPS = 3.16x vs salted 5,157.6 QPS = 1.03x).

Standard library only. Run directly:
  python3 calc/16.py
  python3 calc/16.py --selftest
  python3 calc/16.py --json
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
# Model 1: RF=3 Durability Contract Matrix & KIP-101 Leader Epoch Check
# ---------------------------------------------------------------------------


def model1_isr_and_leader_epoch() -> Dict[str, object]:
    contracts = [
        {"name": "acks=0", "acks": "0", "min_isr": 1, "unclean": False, "rpo_zero_1fail": False},
        {"name": "acks=1", "acks": "1", "min_isr": 1, "unclean": False, "rpo_zero_1fail": False},
        {"name": "acks=all, min.isr=1", "acks": "all", "min_isr": 1, "unclean": False, "rpo_zero_1fail": False},
        {"name": "acks=all, min.isr=2, unclean=true", "acks": "all", "min_isr": 2, "unclean": True, "rpo_zero_1fail": False},
        {"name": "acks=all, min.isr=2, unclean=false", "acks": "all", "min_isr": 2, "unclean": False, "rpo_zero_1fail": True},
    ]

    # KIP-101 vs pure HW truncation: Broker A (Leader, Epoch=1) has LEO=11, HW=11;
    # Broker B (Follower) appended m1 at offset=10 (LEO=11) but local HW still lags at 10.
    hw_truncation_leo = 10  # m1 at offset 10 wrongly truncated
    epoch_truncation_leo = 11  # OffsetsForLeaderEpoch(Epoch=1) returns authoritative LEO=11

    return {
        "rf": 3,
        "contracts": contracts,
        "kip101_check": {
            "leader_leo": 11,
            "follower_stale_hw": 10,
            "pure_hw_retained_leo": hw_truncation_leo,
            "kip101_retained_leo": epoch_truncation_leo,
            "m1_preserved_with_kip101": epoch_truncation_leo > 10,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Page-Cache Hot-Tail Window & Cold-Read Catch-Up
# ---------------------------------------------------------------------------


def kafka_lag_case(
    label: str, lag_gib: float, prod_mib_s: float, cons_mib_s: float, pagecache_gib: float
) -> Dict[str, object]:
    pc_window_s = (pagecache_gib * 1024.0) / prod_mib_s
    catchup_s = (lag_gib * 1024.0) / (cons_mib_s - prod_mib_s)
    cold = lag_gib > pagecache_gib
    return {
        "label": label,
        "lag_gib": lag_gib,
        "prod_mib_s": prod_mib_s,
        "cons_mib_s": cons_mib_s,
        "pagecache_gib": pagecache_gib,
        "pagecache_window_s": pc_window_s,
        "catchup_s": catchup_s,
        "cold_disk_read": cold,
    }


def model2_pagecache_and_lag() -> Dict[str, object]:
    rows = [
        kafka_lag_case("120 GiB full-speed 500 MiB/s", 120.0, 200.0, 500.0, 64.0),
        kafka_lag_case("32 GiB hot-tail 500 MiB/s", 32.0, 200.0, 500.0, 64.0),
        kafka_lag_case("120 GiB throttled 280 MiB/s", 120.0, 200.0, 280.0, 64.0),
    ]
    return {"rows": rows}


# ---------------------------------------------------------------------------
# Model 3: KIP-62 Poll Livelock Budget & 12-Partition Hot-Key Skew
# ---------------------------------------------------------------------------


def model3_poll_livelock_and_skew() -> Dict[str, object]:
    max_poll_interval_s = 300.0
    rpc_s = 0.800
    default_batch_s = 500 * rpc_s  # 400 s > 300 s
    safe_batch_s = 50 * rpc_s  # 40 s < 60 s

    shards, total_qps, num_keys = 12, 60_000.0, 100_000
    mean_qps = total_qps / shards
    top_qps = total_qps / harmonic_generalized(num_keys, 1.2)
    hot_zipf = top_qps + (total_qps - top_qps) / shards
    hot_salted = mean_qps + math.sqrt(2.0 * mean_qps * math.log(shards))

    return {
        "max_poll_interval_s": max_poll_interval_s,
        "default_500_records_s": default_batch_s,
        "default_triggers_livelock": default_batch_s > max_poll_interval_s,
        "capped_50_records_s": safe_batch_s,
        "capped_under_60s": safe_batch_s < 60.0,
        "partition_skew": {
            "partitions": shards,
            "total_qps": total_qps,
            "mean_qps": mean_qps,
            "zipf_1_2_hottest_qps": hot_zipf,
            "zipf_1_2_skew_x": hot_zipf / mean_qps,
            "salted_hottest_qps": hot_salted,
            "salted_skew_x": hot_salted / mean_qps,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-16",
        "model1_isr_and_leader_epoch": model1_isr_and_leader_epoch(),
        "model2_pagecache_and_lag": model2_pagecache_and_lag(),
        "model3_poll_livelock_and_skew": model3_poll_livelock_and_skew(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_isr_and_leader_epoch"]
    print("=== MODEL 1: RF=3 Durability Contract Matrix & KIP-101 Leader Epoch ===")
    for c in m1["contracts"]:
        print(f"  {c['name']:36s} | RPO=0 under 1-fail (no dirty trunc): {c['rpo_zero_1fail']}")
    k = m1["kip101_check"]
    print(
        f"  KIP-101 vs HW: pure-HW retains LEO={k['pure_hw_retained_leo']} (drops m1) | "
        f"KIP-101 retains LEO={k['kip101_retained_leo']} (preserves m1)"
    )

    print("\n=== MODEL 2: Page-Cache Hot-Tail Window & Cold-Read Catch-Up ===")
    for r in data["model2_pagecache_and_lag"]["rows"]:
        tag = "COLD DISK READ" if r["cold_disk_read"] else "in pagecache"
        print(
            f"  {r['label']:30s} | pc_win={r['pagecache_window_s']:5.0f} s | "
            f"catchup={r['catchup_s']:6.0f} s [{tag}]"
        )

    m3 = data["model3_poll_livelock_and_skew"]
    ps = m3["partition_skew"]
    print("\n=== MODEL 3: KIP-62 Poll Livelock & 12-Partition Hot-Key Skew ===")
    print(
        f"  500 x 800 ms={m3['default_500_records_s']:.0f} s (>300 s livelock={m3['default_triggers_livelock']}) | "
        f"50 x 800 ms={m3['capped_50_records_s']:.0f} s (<60 s safe={m3['capped_under_60s']})"
    )
    print(
        f"  12 parts @ 60k QPS: Zipf s=1.2 hottest={ps['zipf_1_2_hottest_qps']:,.1f} ({ps['zipf_1_2_skew_x']:.2f}x) | "
        f"Salted hottest={ps['salted_hottest_qps']:,.1f} ({ps['salted_skew_x']:.2f}x)"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_isr_and_leader_epoch"]
    rpo_zero = [c["name"] for c in m1["contracts"] if c["rpo_zero_1fail"]]
    assert rpo_zero == ["acks=all, min.isr=2, unclean=false"]
    assert m1["kip101_check"]["m1_preserved_with_kip101"] is True

    m2_rows = data["model2_pagecache_and_lag"]["rows"]
    assert round(m2_rows[0]["pagecache_window_s"]) == 328
    assert round(m2_rows[0]["catchup_s"]) == 410 and m2_rows[0]["cold_disk_read"] is True
    assert round(m2_rows[1]["catchup_s"]) == 109 and m2_rows[1]["cold_disk_read"] is False
    assert round(m2_rows[2]["catchup_s"]) == 1536 and m2_rows[2]["cold_disk_read"] is True

    m3 = data["model3_poll_livelock_and_skew"]
    assert m3["default_triggers_livelock"] is True and m3["capped_under_60s"] is True
    ps = m3["partition_skew"]
    assert abs(ps["zipf_1_2_hottest_qps"] - 15802.1) < 0.1
    assert abs(ps["zipf_1_2_skew_x"] - 3.16) < 0.01
    assert abs(ps["salted_hottest_qps"] - 5157.6) < 0.1
    assert abs(ps["salted_skew_x"] - 1.03) < 0.01

    print("calc/16.py selftest: ALL PASS")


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
